// Mochi server: the names kept for a world server under its own account, and
// the certificates' copies it is given.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// share_test_group points share_group at group for one test: the test's own
// primary group stands in for mochi-world, since a process may give a file a
// group it is in.
func share_test_group(t *testing.T, group int, found bool) {
	t.Helper()
	original := share_group
	share_group = func() (int, bool) { return group, found }
	t.Cleanup(func() { share_group = original })
}

// share_test_account has the world server's own account exist, or not, for one
// test.
func share_test_account(t *testing.T, found bool) {
	t.Helper()
	share_test_lookup(t, func() (bool, error) { return found, nil })
}

// share_test_lookup has lookup answer for the account for one test, which
// nothing has looked up before.
func share_test_lookup(t *testing.T, lookup func() (bool, error)) {
	t.Helper()
	original, looked, found, warned := share_account, share_looked.Load(), share_found.Load(), share_warned
	share_account, share_warned = lookup, false
	share_looked.Store(false)
	share_found.Store(false)
	t.Cleanup(func() {
		share_account, share_warned = original, warned
		share_looked.Store(looked)
		share_found.Store(found)
	})
}

// share_test_another is a group this process is in beside its own.
func share_test_another(t *testing.T) int {
	t.Helper()
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	other := slices.IndexFunc(groups, func(group int) bool { return group != os.Getgid() })
	if other < 0 {
		t.Skip("this process is in one group")
	}
	return groups[other]
}

// share_test_share names domains in [web] share for one test, judged as at
// start (share_judge), with the managers as they were restored after it.
func share_test_share(t *testing.T, domains ...string) {
	t.Helper()
	t.Setenv("MOCHI_WEB_SHARE", strings.Join(domains, ", "))
	// The manager's daily load asks the certificate authority: no test does.
	saved, kept, held, managers, roots := share_loader, share_kept.Load(), share_held.Load(), [2]*autocert.Manager{domains_acme_manager, share_acme_manager}, share_roots
	share_loader = func(string) error { return nil }
	// The certificates the tests make are issued by an authority of their
	// own, trusted here as a browser trusts a real one.
	share_roots = x509.NewCertPool()
	share_roots.AddCert(share_test_authority(t).certificate)
	t.Cleanup(func() {
		share_loader, share_roots = saved, roots
		share_kept.Store(kept)
		share_held.Store(held)
		domains_acme_manager, share_acme_manager = managers[0], managers[1]
	})
	share_judge()
}

// share_test_world gives the test a world directory of its own, not yet made,
// as the service manager names one, and returns it.
func share_test_world(t *testing.T) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "world")
	t.Setenv("MOCHI_DIRECTORIES_WORLD", "")
	t.Setenv("RUNTIME_DIRECTORY", directory)
	return directory
}

// share_test_cache is the cache of the names shared, as share_start makes it.
func share_test_cache() share_cache {
	return share_cache{domains_cache{autocert.DirCache(share_certificates())}}
}

// share_test_umask has the process make what it makes with umask, for one
// test.
func share_test_umask(t *testing.T, umask int) {
	t.Helper()
	original := syscall.Umask(umask)
	t.Cleanup(func() { syscall.Umask(original) })
}

// share_test_outside is a group this process is not in.
func share_test_outside(t *testing.T) int {
	t.Helper()
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	outside := 60000
	for outside == os.Getgid() || slices.Contains(groups, outside) {
		outside++
	}
	return outside
}

// share_test_mode is the permissions path has.
func share_test_mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	information, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return information.Mode().Perm()
}

// share_test_entry is a cache entry as autocert stores a certificate for host:
// its private key, then the chain.
func share_test_entry(t *testing.T, host string) []byte {
	t.Helper()
	return share_test_expiring(t, host, time.Now().Add(90*24*time.Hour))
}

// share_test_issuer is an authority the tests issue certificates from.
type share_test_issuer struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
}

var (
	share_test_issuers sync.Mutex
	share_test_trusted *share_test_issuer
)

// share_test_authority is the authority the tests' certificates are issued
// by, which share_test_share has the share trust.
func share_test_authority(t *testing.T) *share_test_issuer {
	t.Helper()
	share_test_issuers.Lock()
	defer share_test_issuers.Unlock()
	if share_test_trusted == nil {
		share_test_trusted = share_test_new_authority(t, "Mochi test authority")
	}
	return share_test_trusted
}

// share_test_new_authority is a new authority named name, which nothing
// trusts until a test adds it.
func share_test_new_authority(t *testing.T, name string) *share_test_issuer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-365 * 24 * time.Hour),
		NotAfter:              time.Now().Add(10 * 365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return &share_test_issuer{certificate: certificate, key: key}
}

// share_test_expiring is share_test_entry for a certificate that expires at
// expiry.
func share_test_expiring(t *testing.T, host string, expiry time.Time) []byte {
	t.Helper()
	return share_test_issued(t, host, expiry, share_test_authority(t))
}

// share_test_issued is a cache entry for host, its certificate issued by
// issuer and expiring at expiry.
func share_test_issued(t *testing.T, host string, expiry time.Time, issuer *share_test_issuer) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: host},
		DNSNames:     []string{host},
		NotBefore:    expiry.Add(-90 * 24 * time.Hour).Add(-time.Minute),
		NotAfter:     expiry,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, issuer.certificate, &key.PublicKey, issuer.key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	var buffer bytes.Buffer
	_ = pem.Encode(&buffer, &pem.Block{Type: "EC PRIVATE KEY", Bytes: private})
	_ = pem.Encode(&buffer, &pem.Block{Type: "CERTIFICATE", Bytes: certificate})
	return buffer.Bytes()
}

// share_test_key is a cache entry holding a private key alone, as the account
// key is stored.
func share_test_key(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private})
}

// share_test_names is what the copies' directory holds.
func share_test_names(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(share_directory())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// share_test_group_of is the group path has.
func share_test_group_of(t *testing.T, path string) int {
	t.Helper()
	information, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return int(information.Sys().(*syscall.Stat_t).Gid)
}

// share_test_recorder is a directory cache that notes each entry asked of it.
type share_test_recorder struct {
	autocert.DirCache
	lock  sync.Mutex
	asked []string
}

func (c *share_test_recorder) Get(ctx context.Context, name string) ([]byte, error) {
	c.lock.Lock()
	c.asked = append(c.asked, name)
	c.lock.Unlock()
	return c.DirCache.Get(ctx, name)
}

// names is what was asked of the cache.
func (c *share_test_recorder) names() []string {
	c.lock.Lock()
	defer c.lock.Unlock()
	return slices.Clone(c.asked)
}

// share_test_misdirected is the status the router every listener serves would
// answer a request for host with: a page served is 200.
func share_test_misdirected(host string) int {
	router := gin.New()
	router.Use(share_middleware)
	router.GET("/", func(c *gin.Context) { c.String(http.StatusOK, "served") })
	request := httptest.NewRequest("GET", "/", nil)
	request.Host = host
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return recorder.Code
}

// TestShareCopiesANamedCertificate: the world server, under an account of its
// own, cannot read the autocert cache, which is the mochi account's alone.
// The certificate of a name [web] share keeps is copied, as the cache of the
// names shared holds it, to certificates/<name>.pem in the world directory,
// 0640 in the world group, in a directory 0710 in that group, and the copy
// loads as world.conf's [tls] loads it, with certificate and key both naming
// it. The data directory stays closed to other accounts.
func TestShareCopiesANamedCertificate(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	world := share_test_world(t)
	share_test_share(t, "alice.example.com")
	share_test_umask(t, 0o077)
	// As the package's chmod -R go-rwx leaves it.
	if err := os.Chmod(data_dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	cache := share_test_cache()
	entry := share_test_entry(t, "alice.example.com")
	if err := cache.Put(context.Background(), "alice.example.com", entry); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(world, "certificates", "alice.example.com.pem")
	held, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("no copy: %v", err)
	}
	if !bytes.Equal(held, entry) {
		t.Error("the copy does not hold what the cache stored")
	}
	pair, err := tls.LoadX509KeyPair(path, path)
	if err != nil {
		t.Fatalf("the copy does not load as a [tls] pair naming it twice: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.Subject.CommonName != "alice.example.com" {
		t.Errorf("the copy's certificate is %v, %v", leaf, err)
	}
	if mode := share_test_mode(t, path); mode != 0o640 {
		t.Errorf("the copy is %04o, want 0640", mode)
	}
	if group := share_test_group_of(t, path); group != os.Getgid() {
		t.Errorf("the copy's group is %d, want %d", group, os.Getgid())
	}
	// The way to it: the world directory and the copies' directory let the
	// group through to a name it knows and list for nobody but their owner;
	// the data directory and run/ let other accounts through to nothing.
	for directory, want := range map[string]os.FileMode{world: 0o710, share_directory(): 0o710, data_dir: 0o710, run_dir(): 0o751} {
		if mode := share_test_mode(t, directory); mode != want {
			t.Errorf("%s is %04o, want %04o", directory, mode, want)
		}
	}
	for _, directory := range []string{world, share_directory()} {
		if group := share_test_group_of(t, directory); group != os.Getgid() {
			t.Errorf("%s's group is %d, want %d", directory, group, os.Getgid())
		}
	}
	// The RSA certificate served to clients without ECDSA has its own copy.
	rsa := share_test_entry(t, "alice.example.com")
	if err := cache.Put(context.Background(), "alice.example.com+rsa", rsa); err != nil {
		t.Fatal(err)
	}
	if held, err := os.ReadFile(filepath.Join(share_directory(), "alice.example.com+rsa.pem")); err != nil || !bytes.Equal(held, rsa) {
		t.Errorf("the RSA certificate's copy: %v", err)
	}
}

// TestShareCopiesOnlyTheDomainsNamed: every certificate the server held was
// copied, so a compromised world server could be any domain it hosts. Only the
// names [web] share keeps are, in any case, with a closing dot, or spelled in
// their own script; none by default. The same holds for what the cache holds
// already at start.
func TestShareCopiesOnlyTheDomainsNamed(t *testing.T) {
	for _, c := range []struct {
		share []string
		want  string
	}{
		{nil, ""},
		{[]string{"alice.example.com"}, "alice.example.com+rsa.pem alice.example.com.pem"},
		{[]string{"ALICE.Example.com.", "bücher.example"}, "alice.example.com+rsa.pem alice.example.com.pem xn--bcher-kva.example.pem"},
		{[]string{"example.com", "*.example.com", "ice.example.com"}, ""},
		{[]string{"alice.example.com+rsa", "acme_account.key"}, ""},
	} {
		t.Run(strings.Join(c.share, " "), func(t *testing.T) {
			create_handles_test_env(t)
			share_test_group(t, os.Getgid(), true)
			share_test_account(t, true)
			share_test_world(t)
			share_test_share(t, c.share...)
			if err := run_dir_create(); err != nil {
				t.Fatal(err)
			}
			cache := share_test_cache()
			for _, name := range []string{"alice.example.com", "alice.example.com+rsa", "bob.example.com", "xn--bcher-kva.example"} {
				if err := cache.Put(context.Background(), name, share_test_entry(t, strings.TrimSuffix(name, "+rsa"))); err != nil {
					t.Fatal(err)
				}
			}
			if got := strings.Join(share_test_names(t), " "); got != c.want {
				t.Errorf("as they are stored: copied %q, want %q", got, c.want)
			}
			if err := os.RemoveAll(share_directory()); err != nil {
				t.Fatal(err)
			}
			domains_init_acme()
			if got := strings.Join(share_test_names(t), " "); got != c.want {
				t.Errorf("at start: copied %q, want %q", got, c.want)
			}
		})
	}
}

// TestShareSkipsWhatIsNotACertificate: the account key, the HTTP-01 tokens,
// the TLS-ALPN-01 challenge certificates (a key and a certificate under
// "+token"), the legacy account key, an entry that does not load as a pair and
// one that has expired are never copied, whatever [web] share names.
func TestShareSkipsWhatIsNotACertificate(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "acme_account", "acme_account.key", "abcdef", "bob.example.com", "carol.example.com", ".hidden.example.com", "dave.example.com", "dave.example.com+rsa", "erin.example.com", "frank.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	cache := share_test_cache()
	for name, data := range map[string][]byte{
		"acme_account+key":        share_test_key(t),
		"acme_account.key":        share_test_key(t),
		"abcdef+http-01":          []byte("token"),
		"bob.example.com+token":   share_test_entry(t, "bob.example.com"),
		"carol.example.com":       []byte("pem"),
		".hidden.example.com":     share_test_entry(t, "hidden.example.com"),
		"dave.example.com+rsa+x":  share_test_entry(t, "dave.example.com"),
		"+rsa":                    share_test_entry(t, "empty.example.com"),
		"erin.example.com+http-1": share_test_entry(t, "erin.example.com"),
		"frank.example.com":       share_test_expiring(t, "frank.example.com", time.Now().Add(-time.Minute)),
	} {
		if err := cache.Put(context.Background(), name, data); err != nil {
			t.Fatal(err)
		}
	}
	if names := share_test_names(t); len(names) != 0 {
		t.Errorf("copied what is not a certificate: %q", names)
	}
}

// TestShareReplacesTheCopyWhole: a renewal's copy replaces the one before by a
// rename, so a world server reloading it never reads part of one, and leaves
// nothing beside it.
func TestShareReplacesTheCopyWhole(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	share_write("alice.example.com", share_test_entry(t, "alice.example.com"))
	path := filepath.Join(share_directory(), "alice.example.com.pem")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	renewed := share_test_entry(t, "alice.example.com")
	share_write("alice.example.com", renewed)
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(before, after) {
		t.Error("the renewal was written into the copy in place, not renamed over it")
	}
	if held, _ := os.ReadFile(path); !bytes.Equal(held, renewed) {
		t.Error("the copy does not hold the renewal")
	}
	if names := share_test_names(t); len(names) != 1 {
		t.Errorf("the copies' directory holds %q, want the copy alone", names)
	}
}

// TestShareDeleteRemovesTheCopy: an entry the cache deletes takes its copy.
func TestShareDeleteRemovesTheCopy(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	cache := share_test_cache()
	if err := cache.Put(context.Background(), "alice.example.com", share_test_entry(t, "alice.example.com")); err != nil {
		t.Fatal(err)
	}
	if names := share_test_names(t); len(names) != 1 {
		t.Fatalf("before the delete: %q", names)
	}
	if err := cache.Delete(context.Background(), "alice.example.com"); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), "alice.example.com"); err != autocert.ErrCacheMiss {
		t.Errorf("the entry is still there: %v", err)
	}
	if names := share_test_names(t); len(names) != 0 {
		t.Errorf("the copy outlived its entry: %q", names)
	}
}

// TestShareNeedsTheGroup: with no world group nothing is copied, and copies
// left from when there was one are removed at start, since the group's number
// could be given to another.
func TestShareNeedsTheGroup(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com", "bob.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	share_write("alice.example.com", share_test_entry(t, "alice.example.com"))
	if names := share_test_names(t); len(names) != 1 {
		t.Fatalf("with the group: %q", names)
	}
	share_test_group(t, 0, false)
	share_write("bob.example.com", share_test_entry(t, "bob.example.com"))
	if _, err := os.Stat(filepath.Join(share_directory(), "bob.example.com.pem")); err == nil {
		t.Error("copied with no group")
	}
	share_refresh(share_certificates())
	if _, err := os.Stat(share_directory()); !os.IsNotExist(err) {
		t.Errorf("the copies outlived the group: %v", err)
	}
}

// TestShareKeepsTheCopyWhenTheGroupIsRefused: a process may give a file only
// a group it is in, and the mochi account takes mochi-world only at the
// server's next start. A refused group leaves no copy in another group, and
// the one before in place until then; at a start that is refused it, the copy
// is in an earlier group's number, which another may be given, and goes.
func TestShareKeepsTheCopyWhenTheGroupIsRefused(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may give a file any group")
	}
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com", "bob.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	entry := share_test_entry(t, "alice.example.com")
	share_write("alice.example.com", entry)
	share_test_group(t, share_test_outside(t), true)
	share_write("alice.example.com", share_test_entry(t, "alice.example.com"))
	share_write("bob.example.com", share_test_entry(t, "bob.example.com"))
	if held, _ := os.ReadFile(filepath.Join(share_directory(), "alice.example.com.pem")); !bytes.Equal(held, entry) {
		t.Error("a refused group replaced the copy before")
	}
	if names := share_test_names(t); len(names) != 1 {
		t.Errorf("a refused group left %q", names)
	}
	cache := share_certificates()
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache, "alice.example.com"), entry, 0o600); err != nil {
		t.Fatal(err)
	}
	share_refresh(cache)
	if names := share_test_names(t); len(names) != 0 {
		t.Errorf("a start refused the group left copies in an earlier one: %q", names)
	}
}

// TestShareKeepsACopyItCannotRead: a certificate the cache could not read at a
// start, for an EIO or too many open files, lost the copy it had. It keeps it,
// and so does every name kept when the cache itself cannot be read, while a
// name no longer kept still loses its own, and so does an expired copy.
func TestShareKeepsACopyItCannotRead(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may read anything")
	}
	for _, unreadable := range []string{"the entry", "the cache"} {
		t.Run(unreadable, func(t *testing.T) {
			create_domains_test_env(t)
			share_test_group(t, os.Getgid(), true)
			share_test_account(t, true)
			share_test_world(t)
			share_test_share(t, "alice.example.com", "bob.example.com")
			if err := run_dir_create(); err != nil {
				t.Fatal(err)
			}
			cache := share_certificates()
			if err := os.MkdirAll(cache, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, host := range []string{"alice.example.com", "bob.example.com"} {
				entry := share_test_entry(t, host)
				if err := os.WriteFile(filepath.Join(cache, host), entry, 0o600); err != nil {
					t.Fatal(err)
				}
				share_write(host, entry)
			}
			path := cache
			if unreadable == "the entry" {
				path = filepath.Join(cache, "alice.example.com")
			}
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o700) })
			// A copy that has expired since goes, whatever can be read.
			expired := filepath.Join(share_directory(), "expired.example.com.pem")
			if err := os.WriteFile(expired, share_test_expiring(t, "expired.example.com", time.Now().Add(-time.Minute)), 0o600); err != nil {
				t.Fatal(err)
			}
			share_test_share(t, "alice.example.com", "expired.example.com")
			share_refresh(cache)
			if names := strings.Join(share_test_names(t), " "); names != "alice.example.com.pem" {
				t.Errorf("left %q, want the kept name's current copy alone", names)
			}
		})
	}
}

// TestShareKeepsACopyAStartRegroups: systemd gives the runtime directory and
// what is in it to the unit's own group at a start, so a first start after
// one that could not read a cache entry dropped the copy for its group. It is
// given its group and mode again.
func TestShareKeepsACopyAStartRegroups(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may read anything")
	}
	another := share_test_another(t)
	create_domains_test_env(t)
	share_test_group(t, another, true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	cache := share_certificates()
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	entry := share_test_entry(t, "alice.example.com")
	held, path := filepath.Join(cache, "alice.example.com"), filepath.Join(share_directory(), "alice.example.com.pem")
	if err := os.WriteFile(held, entry, 0o600); err != nil {
		t.Fatal(err)
	}
	share_write("alice.example.com", entry)
	// As the start leaves it, and the entry unreadable.
	if err := os.Chown(path, -1, os.Getgid()); err != nil {
		t.Fatal(err)
	}
	for name, mode := range map[string]os.FileMode{path: 0o600, held: 0} {
		if err := os.Chmod(name, mode); err != nil {
			t.Fatal(err)
		}
	}
	share_refresh(cache)
	if kept, err := os.ReadFile(path); err != nil || !bytes.Equal(kept, entry) {
		t.Fatalf("the copy is gone: %v", err)
	}
	if mode, group := share_test_mode(t, path), share_test_group_of(t, path); mode != 0o640 || group != another {
		t.Errorf("the copy is %04o in group %d, want 0640 in %d", mode, group, another)
	}
}

// TestShareManagerIsStarted: the world listener binds its socket in the world
// directory and starts the manager, which makes the copies at the tick that
// finds the account there, removes them at the one that finds it gone, and
// looks it up once a tick.
func TestShareManagerIsStarted(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	world := share_test_world(t)
	share_test_share(t, "alice.example.com")
	var found atomic.Bool
	var lookups atomic.Int64
	share_test_lookup(t, func() (bool, error) {
		defer lookups.Add(1)
		return found.Load(), nil
	})
	ticks, original := make(chan time.Time), share_ticks
	share_ticks = func() <-chan time.Time { return ticks }
	t.Cleanup(func() { share_ticks = original })
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(share_certificates(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(share_certificates(), "alice.example.com"), share_test_entry(t, "alice.example.com"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := world_start(); err != nil {
		t.Fatal(err)
	}
	if information, err := os.Lstat(filepath.Join(world, "world.sock")); err != nil || information.Mode()&os.ModeSocket == 0 {
		t.Errorf("the world socket is not in the world directory: %v, %v", information, err)
	}
	// A tick is taken once what the one before it asked for is done.
	tick := func() {
		t.Helper()
		select {
		case ticks <- time.Now():
		case <-time.After(10 * time.Second):
			t.Fatal("no manager took the tick")
		}
	}
	copied := filepath.Join(world, "certificates", "alice.example.com.pem")
	for _, present := range []bool{true, false, true} {
		found.Store(present)
		tick()
		tick()
		if _, err := os.Lstat(copied); (err == nil) != present {
			t.Errorf("found %v: copied %v", present, err == nil)
		}
	}
	close(ticks)
	for deadline := time.Now().Add(10 * time.Second); lookups.Load() < 6 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if looked := lookups.Load(); looked != 6 {
		t.Errorf("looked the account up %d times, want 6, once a tick", looked)
	}
}

// TestShareTicksEachMinute: the manager's ticks are a minute apart, and the
// account they have it look up is one that is there or is not.
func TestShareTicksEachMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ticks, start := share_ticks(), time.Now()
		for minutes := 1; minutes <= 3; minutes++ {
			<-ticks
			if passed := time.Since(start); passed != time.Duration(minutes)*time.Minute {
				t.Errorf("tick %d came after %v", minutes, passed)
			}
		}
	})
	if _, err := share_account(); err != nil {
		t.Errorf("the account cannot be looked up: %v", err)
	}
}

// share_test_manage runs the manager over ticks, in hours since the copies
// were last brought into line.
func share_test_manage(hours ...float64) {
	start := time.Now()
	ticks := make(chan time.Time, len(hours))
	for _, hour := range hours {
		ticks <- start.Add(time.Duration(hour * float64(time.Hour)))
	}
	close(ticks)
	share_manage(start, ticks)
}

// TestShareIsBroughtIntoLineEachDay: a copy that could not be made when its
// certificate was stored waited for the renewal, some sixty days on. They are
// all brought into line each day, counted from the day before.
func TestShareIsBroughtIntoLineEachDay(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(share_certificates(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(share_certificates(), "alice.example.com"), share_test_entry(t, "alice.example.com"), 0o600); err != nil {
		t.Fatal(err)
	}
	// As at start: the account is there, and has been looked up.
	share_watch()
	for _, c := range []struct {
		hours []float64
		want  int
	}{
		{[]float64{0.5, 12, 23.9}, 0},
		{[]float64{0.5, 12, 24}, 1},
		{[]float64{24, 47.9}, 1},
		{[]float64{24, 25, 48}, 2},
		{[]float64{30, 49, 53.9}, 1},
		{[]float64{30, 49, 54}, 2},
	} {
		// Each tick looks the account up first, which finds a copy made since.
		made := 0
		take := func() {
			if os.Remove(filepath.Join(share_directory(), "alice.example.com.pem")) == nil {
				made++
			}
		}
		share_account = func() (bool, error) { take(); return true, nil }
		share_test_manage(c.hours...)
		take()
		if made != c.want {
			t.Errorf("ticks at %v hours brought the copies into line %d times, want %d", c.hours, made, c.want)
		}
	}
}

// TestShareWatchesTheAccount: the world package makes the account, and
// removes it with its group, whose number another group may be given. Within a
// minute of the account's coming the copies are made, and within one of its
// going they are removed. Where it has neither come nor gone, or cannot be
// looked up, it is only looked up.
func TestShareWatchesTheAccount(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	found, lookups := false, 0
	var failure error
	share_test_lookup(t, func() (bool, error) { lookups++; return found, failure })
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(share_certificates(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(share_certificates(), "alice.example.com"), share_test_entry(t, "alice.example.com"), 0o600); err != nil {
		t.Fatal(err)
	}
	// At start, with no account: no copy.
	share_watch()
	share_refresh(share_certificates())
	copied := filepath.Join(share_directory(), "alice.example.com.pem")
	for _, c := range []struct {
		name    string
		found   bool
		failure error
		before  bool // a copy is there before the tick
		want    bool // and after it
	}{
		{"none, as at start", false, nil, false, false},
		{"it has come", true, nil, false, true},
		{"it is still there", true, nil, false, false},
		{"it cannot be looked up", false, syscall.EMFILE, true, true},
		{"it has gone", false, nil, true, false},
		{"it is still gone", false, nil, false, false},
		{"it cannot be looked up, gone", true, syscall.EMFILE, false, false},
		{"it has come again", true, nil, false, true},
	} {
		if c.before {
			share_test_account_copy(t, copied)
		} else {
			_ = os.Remove(copied)
		}
		found, failure, lookups = c.found, c.failure, 0
		share_test_manage(1.0 / 60)
		if _, err := os.Lstat(copied); (err == nil) != c.want {
			t.Errorf("%s: copied %v, want %v", c.name, err == nil, c.want)
		}
		if lookups != 1 {
			t.Errorf("%s: looked the account up %d times, want 1", c.name, lookups)
		}
	}
	// A certificate stored while the account is gone is not copied.
	found = false
	share_test_manage(1.0 / 60)
	share_write("alice.example.com", share_test_entry(t, "alice.example.com"))
	if _, err := os.Lstat(copied); err == nil {
		t.Error("a certificate stored with the account gone was copied")
	}
}

// share_test_account_copy puts a copy at path, as a refresh leaves it.
func share_test_account_copy(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o710); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, share_test_entry(t, "alice.example.com"), 0o640); err != nil {
		t.Fatal(err)
	}
}

// TestShareSaysTheWorldServerCannotReach: with no world directory of its own,
// the world socket and the copies are in run/ in the data directory, which is
// never opened to other accounts. Where the world server's own account exists
// the log says so, once, naming the setting; where it does not, or the world
// directory is its own, it says nothing.
func TestShareSaysTheWorldServerCannotReach(t *testing.T) {
	for _, c := range []struct {
		name   string
		own    bool
		found  bool
		warned int
	}{
		{"run/, and the account", false, true, 1},
		{"run/, and no account", false, false, 0},
		{"a directory of its own, and the account", true, true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			create_domains_test_env(t)
			share_test_account(t, c.found)
			share_test_world(t)
			if !c.own {
				t.Setenv("RUNTIME_DIRECTORY", "")
			}
			captured := capture_log(t)
			share_watch()
			share_watch()
			if said := strings.Count(captured.String(), "set [directories] world"); said != c.warned {
				t.Errorf("the log says it %d times, want %d: %q", said, c.warned, captured)
			}
		})
	}
}

// TestShareKeepsToNamesThisServerDoesNotServe: a browser sends a host's
// sign-in cookies to every port of it, so a name this server serves - its
// [web] domain, a domain it holds, a name under a wildcard it holds - is never
// shared, and the log says why; nor is one a user holds a handle under, whose
// host a Bluesky account claims, nor one a certificate in [files] domains
// serves, by its section or by the names it carries, over whose connections a
// browser sends a request for any of them. A name it serves nothing on is.
func TestShareKeepsToNamesThisServerDoesNotServe(t *testing.T) {
	create_handles_test_env(t)
	route_normalise_domain(t, "blog.example.org")
	route_normalise_domain(t, "*.example.net")
	db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'carol_news', 'u-alice', 'carol', 'handle', 1)")
	manual := share_test_entry(t, "*.example.info")
	pair, err := tls.X509KeyPair(manual, manual)
	if err != nil {
		t.Fatal(err)
	}
	// Leaf as a pair loaded otherwise leaves it: parsed again where needed.
	pair.Leaf = nil
	saved := domains_certs
	domains_certs = map[string]*tls.Certificate{"manual.example.info": &pair, "section.example.biz": {}}
	t.Cleanup(func() { domains_certs = saved })
	captured := capture_log(t)
	share_test_share(t, "example.com", "Blog.Example.org", "rooms.example.net", "carol-news.example.com", "world.example.info", "section.example.biz", "world.example.com", "world.example.com")
	if hosts := share_hosts(); len(hosts) != 1 || !hosts["world.example.com"] {
		t.Errorf("shared %v; want world.example.com alone", hosts)
	}
	for _, host := range []string{"example.com", "blog.example.org", "rooms.example.net", "carol-news.example.com", "world.example.info", "section.example.biz"} {
		if strings.Count(captured.String(), "[web] share names "+host+", which this server serves") != 1 {
			t.Errorf("the log does not say once that %s is not shared: %q", host, captured)
		}
	}
	if strings.Contains(captured.String(), "names world.example.com, which this server serves") {
		t.Errorf("the log refuses the name this server serves nothing on: %q", captured)
	}
}

// TestShareStaysKeptForTheRun: a name was judged on every handshake, so a
// domain row or a handle added under it once it was shared had this server
// serve sign-in there, and renew a certificate whose key the world server
// holds. A name kept at start stays kept, and refused by this server, for the
// whole run, without a database asked again; the next start judges what was
// added.
func TestShareStaysKeptForTheRun(t *testing.T) {
	create_handles_test_env(t)
	share_test_share(t, "world.example.com", "carol.example.com")
	// What a later start would judge served, put there past the refusals.
	db_open("db/domains.db").exec("insert into domains (domain, verified, token, tls, created, updated) values ('world.example.com', 1, '', 1, 1, 1)")
	db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'carol', 'u-alice', '', 'handle', 1)")
	hosts := share_hosts()
	if !hosts["world.example.com"] || !hosts["carol.example.com"] {
		t.Errorf("THE POINT: a name kept at start stopped being kept: %v", hosts)
	}
	browser := &tls.ClientHelloInfo{ServerName: "world.example.com", SupportedProtos: []string{"h2", "http/1.1"}}
	if _, err := domains_get_certificate(browser); err == nil || !strings.Contains(err.Error(), "kept for a world server") {
		t.Errorf("a browser's handshake under a kept name with a row added: %v; want it refused", err)
	}
	if err := domains_host_policy(context.Background(), "world.example.com"); err == nil {
		t.Error("the server's own manager may obtain a kept name's certificate once a row is added")
	}
	if status := share_test_misdirected("carol.example.com"); status != http.StatusMisdirectedRequest {
		t.Errorf("a request under a kept name with a handle added: %d", status)
	}
	// CONTROL: the next start judges them served.
	share_judge()
	if hosts := share_hosts(); len(hosts) != 0 {
		t.Errorf("CONTROL: a start judges what was added: %v", hosts)
	}
}

// TestShareRefusesADomainUnderAKeptName: a domain row whose name is kept, or a
// wildcard over it, would have the next start stop sharing the name while the
// world server holds its key. It is refused, in the reader's language; any
// other is registered.
func TestShareRefusesADomainUnderAKeptName(t *testing.T) {
	create_handles_test_env(t)
	load_core_labels()
	share_test_share(t, "world.example.com", "bücher.example")
	for name, kept := range map[string]string{"World.Example.com.": "world.example.com", "*.example.com": "world.example.com", "xn--bcher-kva.example": "xn--bcher-kva.example"} {
		_, err := domain_register(name)
		var refusal *Refusal
		if !errors.As(err, &refusal) || refusal.Key != "errors.name_kept" || refusal.Args["name"] != kept || refusal.Status != http.StatusConflict {
			t.Errorf("THE POINT: %s registered over a kept name: %v", name, err)
		}
		if domain_get(domain_normalise(name)) != nil {
			t.Errorf("%s was stored", name)
		}
	}
	if _, err := domain_register("world.example.com"); err == nil || err.Error() != "world.example.com is kept for a world server" {
		t.Errorf("the refusal reads %v", err)
	}
	for _, name := range []string{"other.example.com", "*.example.org", "example.org"} {
		if _, err := domain_register(name); err != nil {
			t.Errorf("CONTROL: %s is refused: %v", name, err)
		}
	}
}

// TestShareWithholdsANameTakenOff: a name taken off [web] share lost its copy
// at the next start, but the world server keeps the certificate and key it was
// given until they expire, and this server then let the name be registered as
// a domain or a handle's host and served sign-in under it. While the names'
// cache holds an unexpired certificate for it, it is refused as a kept name
// is, and the log warns at start where this server serves it already; one
// whose certificate has expired, or that is shared again, is not withheld.
func TestShareWithholdsANameTakenOff(t *testing.T) {
	create_handles_test_env(t)
	load_core_labels()
	route_normalise_domain(t, "served.example.org")
	cache := share_certificates()
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"world.example.com":     share_test_entry(t, "world.example.com"),
		"world.example.com+rsa": share_test_entry(t, "world.example.com"),
		"old.example.com":       share_test_expiring(t, "old.example.com", time.Now().Add(-time.Hour)),
		"served.example.org":    share_test_entry(t, "served.example.org"),
		"acme_account+key":      share_test_key(t),
		// A staging authority's certificate, which no browser accepts.
		"staged.example.com": share_test_issued(t, "staged.example.com", time.Now().Add(90*24*time.Hour), share_test_new_authority(t, "Staging authority")),
	} {
		if err := os.WriteFile(filepath.Join(cache, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Another authority's cache of the names shared, as one named in an [acme]
	// directory used before this start keeps it.
	other := filepath.Join(domains_certificates_base(), "staging.example_shared")
	if err := os.MkdirAll(other, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"elsewhere.example.net", "served.example.org"} {
		if err := os.WriteFile(filepath.Join(other, host), share_test_entry(t, host), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	captured := capture_log(t)
	share_test_share(t)
	if withheld := share_withheld(); len(withheld) != 3 || !withheld["world.example.com"] || !withheld["served.example.org"] || !withheld["elsewhere.example.net"] {
		t.Errorf("THE POINT: withheld %v; want world.example.com, served.example.org and, from another authority's cache, elsewhere.example.net, not staged.example.com, whose certificate no browser accepts", withheld)
	}
	// Nothing of this server is served under a name withheld: no handshake,
	// no certificate of its own, no request (#553), served.example.org
	// included, which this server would serve under its domain row and a
	// certificate in [files] domains.
	certificates := domains_certs
	t.Cleanup(func() { domains_certs = certificates })
	domains_certs = map[string]*tls.Certificate{"served.example.org": {}}
	for _, host := range []string{"world.example.com", "elsewhere.example.net", "served.example.org"} {
		if _, err := domains_get_certificate(&tls.ClientHelloInfo{ServerName: host}); err == nil || !strings.Contains(err.Error(), "may still hold its certificate") {
			t.Errorf("THE POINT: a handshake for %s, withheld, is answered: %v", host, err)
		}
		if err := domains_host_policy(context.Background(), host); err == nil {
			t.Errorf("THE POINT: this server would obtain a certificate of its own for %s, withheld", host)
		}
		if web_https_serves(host) {
			t.Errorf("THE POINT: %s, withheld, is said to be served over HTTPS", host)
		}
		if status := share_test_misdirected(host); status != http.StatusMisdirectedRequest {
			t.Errorf("THE POINT: a request for %s, withheld, is answered %d", host, status)
		}
	}
	if status := share_test_misdirected("other.example.com"); status != http.StatusOK {
		t.Errorf("CONTROL: a request for a name not withheld is answered %d", status)
	}
	said := captured.String()
	if !strings.Contains(said, "served.example.org was shared with a world server") || strings.Contains(said, "world.example.com was shared") {
		t.Errorf("the log does not warn of the name served alone: %q", said)
	}
	if !strings.Contains(said, "served.example.org+rsa from "+cache+" and "+other+" to serve") {
		t.Errorf("THE POINT: the warning does not name both caches holding served.example.org: %q", said)
	}
	for name, kept := range map[string]string{"World.Example.com": "world.example.com", "*.example.com": "world.example.com"} {
		_, err := domain_register(name)
		var refusal *Refusal
		if !errors.As(err, &refusal) || refusal.Key != "errors.name_kept" || refusal.Args["name"] != kept || refusal.Status != http.StatusConflict {
			t.Errorf("THE POINT: %s registered over a name the world server may hold: %v", name, err)
		}
	}
	if kept := handle_shared("example.com", "world"); kept != "world.example.com" {
		t.Errorf("THE POINT: a handle on world.example.com is not refused: %q", kept)
	}
	if _, err := domain_register("old.example.com"); err != nil {
		t.Errorf("a name whose certificate has expired is refused: %v", err)
	}
	if _, err := domain_register("staged.example.com"); err != nil {
		t.Errorf("THE POINT: a name whose certificate no browser accepts is refused: %v", err)
	}
	share_test_share(t, "world.example.com")
	if withheld := share_withheld(); withheld["world.example.com"] {
		t.Errorf("a name shared again is withheld as well as kept: %v", withheld)
	}
}

// TestShareTrustsAnyCertificateWithoutTheSystemsAuthorities: where the
// system's authorities cannot be read, no certificate can be judged, so every
// one not yet expired is taken as one a browser accepts and its name is
// withheld, not served while a world server may hold it.
func TestShareTrustsAnyCertificateWithoutTheSystemsAuthorities(t *testing.T) {
	original := share_verify
	t.Cleanup(func() { share_verify = original })
	share_verify = func(*x509.Certificate, x509.VerifyOptions) error {
		return x509.SystemRootsError{Err: errors.New("no authorities")}
	}
	staging := share_test_new_authority(t, "Staging authority")
	if !share_trusted("world.example.com", share_test_issued(t, "world.example.com", time.Now().Add(time.Hour), staging)) {
		t.Error("THE POINT: a certificate is taken as unaccepted where the system's authorities cannot be read")
	}
	if share_trusted("world.example.com", share_test_issued(t, "world.example.com", time.Now().Add(-time.Hour), staging)) {
		t.Error("an expired certificate is taken as accepted where the system's authorities cannot be read")
	}
	// CONTROL: any other refusal is a refusal.
	share_verify = func(*x509.Certificate, x509.VerifyOptions) error { return x509.UnknownAuthorityError{} }
	if share_trusted("world.example.com", share_test_issued(t, "world.example.com", time.Now().Add(time.Hour), staging)) {
		t.Error("CONTROL: a certificate of an unknown authority is taken as accepted")
	}
}

// TestShareRefusesANameOfOneLabel: a copy is known by the dot in its name
// (share_made), so the copy of a name of one label was never removed, not
// when the name was taken off the list nor when the world group was refused.
// Such a name is never shared, and the log says so.
func TestShareRefusesANameOfOneLabel(t *testing.T) {
	create_handles_test_env(t)
	captured := capture_log(t)
	share_test_share(t, "world", "world.", "world.example.com")
	if hosts := share_hosts(); len(hosts) != 1 || !hosts["world.example.com"] {
		t.Errorf("THE POINT: shared %v; want world.example.com alone", hosts)
	}
	if said := captured.String(); !strings.Contains(said, "share names world, a name of one label, which is never shared") {
		t.Errorf("the log does not say why: %q", said)
	}
}

// TestShareRefusesAHandleOnAKeptName: a handle is a host under its domain on
// Bluesky, so one whose host is kept would have the next start stop sharing
// the name. It is blocked and reserved by no one, a name under a handle as a
// handle is, in the reader's language.
func TestShareRefusesAHandleOnAKeptName(t *testing.T) {
	_, root := create_handles_test_env(t)
	share_test_share(t, "world.example.com", "ann-blog.example.com")
	if _, err := handle_reserve(root, "", "ann", "handle"); err != nil {
		t.Fatalf("CONTROL: %v", err)
	}
	for _, c := range []struct{ name, kept string }{{"World", "world.example.com"}, {"ann-blog", "ann-blog.example.com"}, {"ann_blog", "ann-blog.example.com"}} {
		if _, _, reason := handle_available(root, "", c.name, "handle"); reason != "blocked" {
			t.Errorf("THE POINT: %s is available: %q", c.name, reason)
		}
		_, err := handle_reserve(root, "", c.name, "handle")
		var refusal *Refusal
		if !errors.As(err, &refusal) || refusal.Key != "errors.name_kept" || refusal.Args["name"] != c.kept {
			t.Errorf("THE POINT: %s is reserved, or refused otherwise: %v", c.name, err)
		}
	}
	if handle_get("example.com", "world") != nil || handle_get("example.com", "ann_blog") != nil {
		t.Error("a kept name was stored")
	}
	if _, err := handle_reserve(root, "", "ann_news", "handle"); err != nil {
		t.Errorf("CONTROL: a name not kept is refused: %v", err)
	}
}

// TestShareRefusesAMatrixRegistrationOnAKeptName: a development server's
// Matrix registration reserves its name as a handle without asking
// handle_available. A name whose host is kept is taken, and said to be.
func TestShareRefusesAMatrixRegistrationOnAKeptName(t *testing.T) {
	create_clients_test_env(t)
	db_create()
	saved, domain := clients_registration, server_domain_name
	clients_registration, server_domain_name = true, "example.com"
	t.Cleanup(func() { clients_registration, server_domain_name = saved, domain })
	share_test_share(t, "world.example.com")
	asked := map[string]any{"username": "world", "password": "secret-world-1", "auth": map[string]any{"type": "m.login.dummy"}}
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", asked); status != http.StatusBadRequest || answer["errcode"] != "M_USER_IN_USE" {
		t.Errorf("THE POINT: a Matrix registration took a kept name: %d %v", status, answer)
	}
	if handle_get("example.com", "world") != nil {
		t.Error("a kept name was stored")
	}
	if status, answer := clients_request(t, nil, "GET", "/_matrix/client/v3/register/available?username=world", nil); status != http.StatusBadRequest || answer["errcode"] != "M_USER_IN_USE" {
		t.Errorf("THE POINT: a kept name is said to be available: %d %v", status, answer)
	}
	if status, answer := clients_request(t, nil, "GET", "/_matrix/client/v3/register/available?username=dave", nil); status != http.StatusOK || answer["available"] != true {
		t.Errorf("CONTROL: a name not kept is said to be taken: %d %v", status, answer)
	}
	asked["username"] = "dave"
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", asked); status != http.StatusOK || answer["user_id"] != "@dave:example.com" {
		t.Errorf("CONTROL: a name not kept is refused: %d %v", status, answer)
	}
}

// TestShareAnswersMisdirected: the handshake gate does not see a request sent
// over an HTTP/2 connection a browser opened under another name a certificate
// covers, nor one in plain HTTP. Every request whose Host is a kept name, in
// any case, with a closing dot, a port, or spelled in its own script, is
// answered 421 on the router every listener serves.
func TestShareAnswersMisdirected(t *testing.T) {
	create_handles_test_env(t)
	share_test_share(t, "world.example.com", "bücher.example")
	for host, want := range map[string]int{
		"world.example.com":      http.StatusMisdirectedRequest,
		"WORLD.Example.com":      http.StatusMisdirectedRequest,
		"world.example.com.":     http.StatusMisdirectedRequest,
		"world.example.com:8443": http.StatusMisdirectedRequest,
		"xn--bcher-kva.example":  http.StatusMisdirectedRequest,
		"Bücher.example:443":     http.StatusMisdirectedRequest,
		"example.org":            http.StatusOK,
		"other.example.com:443":  http.StatusOK,
		"[::1]:8080":             http.StatusOK,
	} {
		if status := share_test_misdirected(host); status != want {
			t.Errorf("%s: answered %d, want %d", host, status, want)
		}
	}
	if body := function_body(t, "web.go", "func web_start()"); !strings.Contains(body, "r.Use(share_middleware)") {
		t.Error("THE POINT: the router web_start serves every listener with does not use share_middleware")
	}
}

// TestShareWarnsOfANameServedBefore: sharing a name this server served hands
// the world server the cookies browsers keep for it. The log says so where the
// server's own cache holds a certificate for the name, and that certificate is
// never copied, nor its key carried to the names' own cache.
func TestShareWarnsOfANameServedBefore(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(domains_certificates(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(domains_certificates(), "world.example.com"), share_test_entry(t, "world.example.com"), 0o600); err != nil {
		t.Fatal(err)
	}
	captured := capture_log(t)
	share_test_share(t, "world.example.com", "fresh.example.com")
	if hosts := share_hosts(); !hosts["world.example.com"] || !hosts["fresh.example.com"] {
		t.Errorf("shared %v", hosts)
	}
	if said := captured.String(); strings.Count(said, "share names world.example.com, which this server served before") != 1 || strings.Contains(said, "fresh.example.com, which this server served before") {
		t.Errorf("THE POINT: the log says %q", said)
	}
	share_start(nil)
	if names := share_test_names(t); len(names) != 0 {
		t.Errorf("THE POINT: the server's own certificate was copied: %q", names)
	}
	if _, err := os.Stat(filepath.Join(share_certificates(), "world.example.com")); err == nil {
		t.Error("the server's own certificate was carried to the names' cache")
	}
}

// TestWorldDirectoryRefusesTheDataDirectory: a world directory naming the
// data directory had certificates/ in it swept as the copies' directory - the
// server's own certificates' cache, account key and all - at every start, and
// the data directory given the world account's group. One that is the data
// directory, however written, lies in it or holds it is refused for run/, and
// the log says why; run/ itself, and a directory beside the data directory,
// stand.
func TestWorldDirectoryRefusesTheDataDirectory(t *testing.T) {
	test_bare_directory(t)
	parent := filepath.Dir(data_dir)
	beside := filepath.Join(t.TempDir(), "world")
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(data_dir, link); err != nil {
		t.Fatal(err)
	}
	before := share_test_mode(t, data_dir)
	for _, c := range []struct {
		name, setting, runtime, want, said string
	}{
		{"the data directory", data_dir, "", run_dir(), "it is the data directory"},
		{"the data directory written another way", data_dir + "/./", "", run_dir(), "it is the data directory"},
		{"a link to the data directory", link, "", run_dir(), "it is the data directory"},
		{"in the data directory", filepath.Join(data_dir, "certificates"), "", run_dir(), "or in it"},
		{"holding the data directory", parent, "", run_dir(), "it holds the data directory"},
		{"the runtime directory", "", data_dir, run_dir(), "the service manager's runtime directory names"},
		{"run/", run_dir(), "", run_dir(), ""},
		{"run/ through a link to the data directory", filepath.Join(link, "run"), "", run_dir(), ""},
		{"run/ written another way", run_dir() + "/./", "", run_dir(), ""},
		{"beside the data directory", beside, "", beside, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("MOCHI_DIRECTORIES_WORLD", c.setting)
			t.Setenv("RUNTIME_DIRECTORY", c.runtime)
			captured := capture_log(t)
			if got := world_directory(); got != c.want {
				t.Errorf("THE POINT: the world directory is %s, want %s", got, c.want)
			}
			if got, want := share_directory(), filepath.Join(c.want, "certificates"); got != want {
				t.Errorf("the copies are in %s, want %s", got, want)
			}
			if got, want := world_fallback(), c.want == run_dir(); got != want {
				t.Errorf("THE POINT: world_fallback says %v for %s, want %v", got, c.want, want)
			}
			world_prepare()
			said := captured.String()
			if c.said == "" && strings.Contains(said, "for the world socket") {
				t.Errorf("refused: %q", said)
			}
			if c.said != "" && (!strings.Contains(said, c.said) || !strings.Contains(said, "so they are kept in "+run_dir())) {
				t.Errorf("the log does not say why: %q", said)
			}
		})
	}
	if mode := share_test_mode(t, data_dir); mode != before {
		t.Errorf("the data directory was made %04o, from %04o", mode, before)
	}
}

// TestShareRemovesOnlyItsOwnCopies: the copies' directory was removed whole
// when nothing was shared, and swept of every entry not kept otherwise, so a
// directory named for the copies that held anything else lost it. Only a copy
// the server made, or an unfinished write of one, is removed; anything else,
// a directory named as a copy is included, stays, and so does the directory
// while it holds any.
func TestShareRemovesOnlyItsOwnCopies(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	world := share_test_world(t)
	directory := filepath.Join(world, "certificates")
	if err := os.MkdirAll(directory, 0o710); err != nil {
		t.Fatal(err)
	}
	others := []string{"acme_account+key", "example.com", "example.com+rsa", "server.pem", "notes", ".hidden", ".gone.example.org.tmp"}
	made := []string{"gone.example.org.pem", "gone.example.org+rsa.pem", ".gone.example.org.123456"}
	for _, name := range append(append([]string{}, others...), made...) {
		if err := os.WriteFile(filepath.Join(directory, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(directory, "kept.example.org.pem"), 0o700); err != nil {
		t.Fatal(err)
	}
	others = append(others, "kept.example.org.pem")
	check := func(what string) {
		t.Helper()
		for _, name := range made {
			if _, err := os.Lstat(filepath.Join(directory, name)); err == nil {
				t.Errorf("%s: the server's own %s was kept", what, name)
			}
		}
		for _, name := range others {
			if _, err := os.Lstat(filepath.Join(directory, name)); err != nil {
				t.Errorf("THE POINT: %s: %s, which the server did not make, was removed: %v", what, name, err)
			}
		}
	}
	share_test_share(t, "world.example.org")
	share_refresh(t.TempDir())
	check("names shared")
	for _, name := range made {
		if err := os.WriteFile(filepath.Join(directory, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	share_test_share(t)
	share_refresh(t.TempDir())
	check("nothing shared")
	if _, err := os.Stat(directory); err != nil {
		t.Errorf("the directory holding other files was removed: %v", err)
	}
	for _, name := range others {
		if err := os.RemoveAll(filepath.Join(directory, name)); err != nil {
			t.Fatal(err)
		}
	}
	share_refresh(t.TempDir())
	if _, err := os.Stat(directory); err == nil {
		t.Error("the emptied copies' directory was kept")
	}
}

// TestShareSaysNoCertificateWithoutHTTPS: the authority proves a shared name
// by a handshake on port 443, which is served only when a domain is registered
// and 443 is one of the ports, so a server with names shared and no HTTPS
// obtained no certificate for them and said nothing. It names them at start;
// with HTTPS served, or nothing shared, it says nothing.
func TestShareSaysNoCertificateWithoutHTTPS(t *testing.T) {
	create_handles_test_env(t)
	captured := capture_log(t)
	share_test_share(t, "world.example.com", "games.example.com")
	web_share_unserved(false)
	if said := captured.String(); strings.Count(said, "[web] share names games.example.com, world.example.com, but HTTPS is served on port 443 only when") != 1 {
		t.Errorf("THE POINT: the log does not name the shared names once: %q", said)
	}
	captured.Reset()
	web_share_unserved(true)
	if said := captured.String(); strings.Contains(said, "[web] share names") {
		t.Errorf("warned with HTTPS served: %q", said)
	}
	share_test_share(t)
	web_share_unserved(false)
	if said := captured.String(); strings.Contains(said, "[web] share names") {
		t.Errorf("warned with nothing shared: %q", said)
	}
}

// TestShareHasAManagerOfItsOwn: the server's own manager obtained the kept
// names' certificates, so it held keys the world server was given, and would
// renew them under a name it later served. The kept names have a manager of
// their own, with a cache beside the server's for each authority and a client
// of its own; the server's own manager refuses them, and its cache copies
// nothing.
func TestShareHasAManagerOfItsOwn(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "world.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	staging := "https://acme-staging-v02.api.letsencrypt.org/directory"
	for directory, cache := range map[string]string{"": filepath.Join(data_dir, "certificates_shared"), staging: filepath.Join(data_dir, "certificates", domains_authority(staging)+"_shared")} {
		ini_acme_for_test(t, directory)
		domains_init_acme()
		if share_acme_manager == nil || share_acme_manager == domains_acme_manager {
			t.Fatalf("%q: the kept names have no manager of their own", directory)
		}
		held, ok := share_acme_manager.Cache.(share_cache)
		if !ok || string(held.DirCache) != cache {
			t.Errorf("%q: the kept names' cache is %v, want %s", directory, share_acme_manager.Cache, cache)
		}
		switch {
		case directory == "" && share_acme_manager.Client != nil:
			t.Errorf("a client was configured by default: %+v", share_acme_manager.Client)
		case directory != "" && (share_acme_manager.Client == nil || share_acme_manager.Client == domains_acme_manager.Client || share_acme_manager.Client.DirectoryURL != staging):
			t.Errorf("the kept names' client is %+v, the server's %+v: want one of its own, of %s", share_acme_manager.Client, domains_acme_manager.Client, staging)
		}
	}
	if err := domains_host_policy(context.Background(), "world.example.com"); err == nil {
		t.Error("THE POINT: the server's own manager may obtain a kept name's certificate")
	}
	if err := share_policy(context.Background(), "World.Example.com"); err != nil {
		t.Errorf("the kept names' manager may not obtain theirs: %v", err)
	}
	if err := share_policy(context.Background(), "example.com"); err == nil {
		t.Error("the kept names' manager may obtain a name not kept")
	}
	own := domains_acme_manager.Cache.(domains_cache)
	if err := own.Put(context.Background(), "world.example.com", share_test_entry(t, "world.example.com")); err != nil {
		t.Fatal(err)
	}
	if names := share_test_names(t); len(names) != 0 {
		t.Errorf("THE POINT: the server's own cache copied %q", names)
	}
}

// TestShareNameAnswersOnlyTheAuthority: this server obtains the certificate of
// a name kept for a world server, which it holds no domain for, through the
// manager of the kept names, and answers the authority's challenge under it
// through that manager and nothing else: no page of it is served there, over
// HTTPS or by a redirect to it, so no sign-in cookie is ever set for a name
// whose key another account holds. The server's own manager is never asked.
func TestShareNameAnswersOnlyTheAuthority(t *testing.T) {
	create_handles_test_env(t)
	route_normalise_domain(t, "example.org")
	// The loader the manager loads with, which share_test_share stands in for.
	load := share_loader
	share_test_share(t, "world.example.com")
	own, kept := &share_test_recorder{DirCache: autocert.DirCache(t.TempDir())}, &share_test_recorder{DirCache: autocert.DirCache(t.TempDir())}
	if err := kept.Put(context.Background(), "world.example.com", share_test_entry(t, "world.example.com")); err != nil {
		t.Fatal(err)
	}
	domains_acme_manager = &autocert.Manager{Prompt: autocert.AcceptTOS, HostPolicy: domains_host_policy, Cache: own}
	share_acme_manager = &autocert.Manager{Prompt: autocert.AcceptTOS, HostPolicy: share_policy, Cache: kept}
	if err := domains_host_policy(context.Background(), "other.example.com"); err == nil {
		t.Error("a name neither held nor kept may be certified")
	}
	browser := &tls.ClientHelloInfo{ServerName: "world.example.com", SupportedProtos: []string{"h2", "http/1.1"}}
	if _, err := domains_get_certificate(browser); err == nil || !strings.Contains(err.Error(), "kept for a world server") {
		t.Errorf("a browser's handshake under a kept name: %v; want it refused as kept for a world server", err)
	}
	challenge := &tls.ClientHelloInfo{ServerName: "world.example.com", SupportedProtos: []string{acme.ALPNProto}}
	if _, err := domains_get_certificate(challenge); err == nil || strings.Contains(err.Error(), "kept for a world server") {
		t.Errorf("the authority's challenge under a kept name: %v; want it handed to the manager, which holds no token", err)
	}
	if asked := kept.names(); !slices.Contains(asked, "world.example.com+token") {
		t.Errorf("THE POINT: the challenge was not answered by the kept names' manager, which was asked %q", asked)
	}
	if err := load("world.example.com"); err != nil {
		t.Errorf("the kept names' manager does not load the certificate its cache holds: %v", err)
	}
	if asked := kept.names(); !slices.Contains(asked, "world.example.com") {
		t.Errorf("THE POINT: the daily load did not go to the kept names' manager, which was asked %q", asked)
	}
	if asked := own.names(); len(asked) != 0 {
		t.Errorf("THE POINT: the server's own manager was asked %q", asked)
	}
	if web_https_serves("world.example.com") {
		t.Error("plain HTTP under a kept name is redirected to a page this server will not serve")
	}
	if !web_https_serves("example.org") {
		t.Error("a domain this server holds is not redirected to HTTPS")
	}
}

// TestShareLoadsEachNameEachDay: nothing but the manager asks for a kept
// name's certificate, since this server answers no handshake under it but the
// authority's, so the manager loads each a minute after start, when this
// server listens for the challenge, and each day after: from the cache, which
// sets the renewal going, or from the authority. A name this server serves is
// not loaded for sharing.
func TestShareLoadsEachNameEachDay(t *testing.T) {
	create_handles_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "example.com", "world.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	var loads []string
	share_loader = func(host string) error {
		loads = append(loads, host)
		return nil
	}
	share_test_manage(1.0/60, 2.0/60, 12, 24+1.0/60)
	if want := []string{"world.example.com", "world.example.com"}; !slices.Equal(loads, want) {
		t.Errorf("loaded %v; want %v, at the first tick and a day on", loads, want)
	}
	share_loader = func(host string) error { return errors.New("the authority refused") }
	captured := capture_log(t)
	share_test_manage(1.0 / 60)
	if !strings.Contains(captured.String(), "unable to obtain the certificate of world.example.com") {
		t.Errorf("a refused load is not logged: %q", captured)
	}
}

// TestShareOneAtATime: a certificate stored while the copies are brought into
// line was swept as one the cache no longer holds. Each waits for the other.
func TestShareOneAtATime(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	entry := share_test_entry(t, "alice.example.com")
	for name, act := range map[string]func(){
		"a write":   func() { share_write("alice.example.com", entry) },
		"a removal": func() { share_remove("alice.example.com") },
		"a refresh": func() { share_refresh(share_certificates()) },
	} {
		done := make(chan struct{})
		share_lock.Lock()
		go func() { act(); close(done) }()
		select {
		case <-done:
			t.Errorf("%s did not wait", name)
		case <-time.After(100 * time.Millisecond):
		}
		share_lock.Unlock()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not go on", name)
		}
	}
}

// TestShareRefreshAtStart: at start, domains_init_acme copies the certificate
// the kept names' cache holds already of each, leaves a copy that is current
// as it is, so the world server does not reload it for nothing, and removes
// the copy of a name no longer kept, of a certificate the cache no longer
// holds, and of one that has expired, and a write a run left unfinished.
func TestShareRefreshAtStart(t *testing.T) {
	create_domains_test_env(t)
	share_test_group(t, os.Getgid(), true)
	share_test_account(t, true)
	share_test_world(t)
	share_test_share(t, "alice.example.com", "bob.example.com", "carol.example.com", "gone.example.com", "expired.example.com")
	if err := run_dir_create(); err != nil {
		t.Fatal(err)
	}
	cache := share_certificates()
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	alice, bob := share_test_entry(t, "alice.example.com"), share_test_entry(t, "bob.example.com")
	unnamed, expired := share_test_entry(t, "unnamed.example.com"), share_test_expiring(t, "expired.example.com", time.Now().Add(-time.Minute))
	for name, data := range map[string][]byte{
		"alice.example.com":       alice,
		"bob.example.com":         bob,
		"unnamed.example.com":     unnamed,
		"expired.example.com":     expired,
		"acme_account+key":        share_test_key(t),
		"carol.example.com+token": share_test_entry(t, "carol.example.com"),
	} {
		if err := os.WriteFile(filepath.Join(cache, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	share_write("bob.example.com", bob)
	current, err := os.Stat(filepath.Join(share_directory(), "bob.example.com.pem"))
	if err != nil {
		t.Fatal(err)
	}
	// What earlier runs left: the copy of a name no longer kept, of a
	// certificate the cache no longer holds, and of one that has expired
	// since, each with the mode and group of a copy, and an unfinished write.
	for name, data := range map[string][]byte{
		"unnamed.example.com.pem":   unnamed,
		"gone.example.com.pem":      share_test_entry(t, "gone.example.com"),
		"expired.example.com.pem":   expired,
		".alice.example.com.123456": []byte("left"),
	} {
		path := filepath.Join(share_directory(), name)
		if err := os.WriteFile(path, data, 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o640); err != nil {
			t.Fatal(err)
		}
	}

	domains_init_acme()

	names := share_test_names(t)
	if strings.Join(names, " ") != "alice.example.com.pem bob.example.com.pem" {
		t.Errorf("the copies' directory holds %q, want alice's and bob's copies alone", names)
	}
	if held, _ := os.ReadFile(filepath.Join(share_directory(), "alice.example.com.pem")); !bytes.Equal(held, alice) {
		t.Error("the certificate held at start was not copied")
	}
	again, err := os.Stat(filepath.Join(share_directory(), "bob.example.com.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(current, again) {
		t.Error("a current copy was written again")
	}
}

// TestWorldDirectoryIsResolved: the world socket and the copies were kept in
// run/, which a world server under its own account reached only through a
// data directory opened to every account. They are kept in [directories]
// world, else in the runtime directory the service manager names, else, where
// there is neither, in run/.
func TestWorldDirectoryIsResolved(t *testing.T) {
	test_bare_directory(t)
	for _, c := range []struct {
		setting, runtime, want string
		fallback               bool
	}{
		{"/srv/world/", "/run/mochi", "/srv/world", false},
		{"", "/run/mochi", "/run/mochi", false},
		{"", "/run/mochi:/run/other", "/run/mochi", false},
		{"", "", run_dir(), true},
		{run_dir() + "/", "", run_dir(), true},
	} {
		t.Setenv("MOCHI_DIRECTORIES_WORLD", c.setting)
		t.Setenv("RUNTIME_DIRECTORY", c.runtime)
		if got := world_directory(); got != c.want || world_fallback() != c.fallback {
			t.Errorf("[directories] world %q, RUNTIME_DIRECTORY %q: %s, run/ %v; want %s, %v", c.setting, c.runtime, got, world_fallback(), c.want, c.fallback)
		}
		if got, want := world_socket_path(), filepath.Join(c.want, "world.sock"); got != want {
			t.Errorf("the world socket is %s, want %s", got, want)
		}
		if got, want := share_directory(), filepath.Join(c.want, "certificates"); got != want {
			t.Errorf("the copies are in %s, want %s", got, want)
		}
	}
}

// TestWorldDirectoryIsPrepared: the world directory is made 0710 in the world
// group, so the group reaches its socket and copies by name and lists
// nothing, and one systemd made in the server's own group, or another mode, is
// given them. With no world group it is the server's own group's. run/, as
// the world directory, keeps its mode and group, which the admin socket needs.
func TestWorldDirectoryIsPrepared(t *testing.T) {
	another := share_test_another(t)
	for _, c := range []struct {
		name   string
		exists bool
		found  bool
		want   int
	}{
		{"made", false, true, another},
		{"as systemd leaves it", true, true, another},
		{"no group", true, false, os.Getegid()},
	} {
		t.Run(c.name, func(t *testing.T) {
			test_bare_directory(t)
			share_test_group(t, another, c.found)
			world := share_test_world(t)
			if c.exists {
				if err := os.Mkdir(world, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(world, 0o755); err != nil {
					t.Fatal(err)
				}
				if c.found {
					if err := os.Chown(world, -1, os.Getgid()); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Chown(world, -1, another); err != nil {
					t.Fatal(err)
				}
			}
			world_prepare()
			if mode, group := share_test_mode(t, world), share_test_group_of(t, world); mode != 0o710 || group != c.want {
				t.Errorf("the world directory is %04o in group %d, want 0710 in %d", mode, group, c.want)
			}
		})
	}
	t.Run("run/", func(t *testing.T) {
		test_bare_directory(t)
		share_test_group(t, another, true)
		share_test_world(t)
		t.Setenv("RUNTIME_DIRECTORY", "")
		if err := run_dir_create(); err != nil {
			t.Fatal(err)
		}
		world_prepare()
		if mode, group := share_test_mode(t, run_dir()), share_test_group_of(t, run_dir()); mode != 0o751 || group == another {
			t.Errorf("run/ is %04o in group %d, want 0751 in its own", mode, group)
		}
	})
}
