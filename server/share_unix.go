// Mochi server: the names [web] share keeps for a mochi-world server on the
// same machine that runs under an account of its own, and the copies of their
// certificates it is given.
//
// Each name is judged once, at start (share_judge): one this server answers
// for itself is not shared, and one shared stays refused by this server for
// the whole run, whatever domain or handle is added under it later. Under a
// name shared this server answers the certificate authority's TLS-ALPN-01
// challenge and nothing else, and a request that reaches it by any other way
// is answered 421 (share_middleware).
//
// The certificates of the names shared are obtained and renewed by a manager
// of their own, in a cache of their own beside the server's
// (share_certificates), so the server's own manager never holds a key the
// world server is given. Each is copied as that cache stores it, its private
// key and chain in one PEM file, to <world>/certificates/<name>.pem, mode 0640
// in the group the world socket is given (mochi-world, _mochi-world on
// macOS), where <world> is the world directory (world_directory), and
// world.conf's [tls] certificate and key both name that file. The directory is
// 0710 in the same group: the group reaches a copy whose name it knows and
// lists nothing, and no other account reaches anything. Nothing is copied by
// default, since whoever holds a copy can be that name, and nothing with no
// such group.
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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// share_suffix is the extension a copy carries.
const share_suffix = ".pem"

// share_directory is where the copies are kept.
func share_directory() string {
	return filepath.Join(world_directory(), "certificates")
}

// share_certificates is the autocert cache of the names shared, beside the
// server's own (domains_certificates) with "_shared" after its name, which
// neither a host name nor an authority's directory can carry. It has an
// account key of its own.
func share_certificates() string {
	return domains_certificates() + "_shared"
}

// share_acme_manager obtains and renews the certificates of the names shared,
// in their own cache, and answers the authority's challenge for them
// (share_challenge). share_start makes it.
var share_acme_manager *autocert.Manager

// share_kept is the names shared for this run, as share_judge decided them.
var share_kept atomic.Pointer[map[string]bool]

// share_held is the names taken off [web] share whose certificate the names'
// cache still holds unexpired, as share_judge found them at start
// (share_withheld).
var share_held atomic.Pointer[map[string]bool]

// share_group is the group the copies are given, and false when there is none:
// the world socket's (world_resolve_creds), looked up once, so a group made,
// removed or made again with another number while the server runs is the next
// start's. A variable, so a test can give its own.
var share_group = func() (int, bool) {
	world_resolve_creds()
	return int(world_gid), world_gid != 0
}

// share_account reports whether the world server's own account exists, which
// has its group's name, or why that cannot be told. A variable, so a test can
// give its own.
var share_account = func() (bool, error) {
	_, err := user.Lookup(world_account_group)
	var unknown user.UnknownUserError
	if errors.As(err, &unknown) {
		return false, nil
	}
	return err == nil, err
}

// share_looked is whether the account has been looked up (share_watch), and
// share_found whether it existed then, read as a certificate is stored
// (share_write); share_warned is whether the log has said that it cannot
// reach the world directory. Written at start, then by share_manager alone.
var (
	share_looked, share_found atomic.Bool
	share_warned              bool
)

// share_ticks is when share_manager looks: each minute. A variable, so a test
// can give its own.
var share_ticks = func() <-chan time.Time { return time.Tick(time.Minute) }

// share_lock keeps a certificate stored while the copies are brought into line
// from being taken for one the cache no longer holds.
var share_lock sync.Mutex

// share_names is every host [web] share names, written as autocert names the
// entries of its cache.
func share_names() []string {
	var names []string
	seen := map[string]bool{}
	for _, name := range ini_strings_commas("web", "share") {
		if host := url_host(name); host != "" && !seen[host] {
			seen[host] = true
			names = append(names, host)
		}
	}
	return names
}

// share_hosts is the hosts shared for this run (share_judge): this server
// obtains and renews a certificate for each (share_policy, share_load) and
// answers no handshake for one but the certificate authority's
// (domains_get_certificate) and no request naming one (share_middleware), so
// no page of it is served under such a name and no sign-in cookie is ever set
// for it. Judged once, so a handshake asks no database.
func share_hosts() map[string]bool {
	if kept := share_kept.Load(); kept != nil {
		return *kept
	}
	return nil
}

// share_withheld is the names no longer shared whose certificate, and key, the
// world server may still hold: the names' cache keeps the certificate it was
// given until it expires. Like a name kept, such a name is refused as a
// domain, a wildcard's or a handle's host until then (domain_withheld), since
// a browser would send this server's sign-in cookies for it to every port of
// it. Removing its entry from the names' cache lifts that.
func share_withheld() map[string]bool {
	if held := share_held.Load(); held != nil {
		return *held
	}
	return nil
}

// share_caches is every cache of the names shared in the data directory: the
// current authority's (share_certificates) first, then the default
// authority's and each other authority's, <name>_shared beside its own cache.
// A name taken off [web] share in the restart that also changed [acme]
// directory has its certificate in the authority used before.
func share_caches() []string {
	base := domains_certificates_base()
	caches := []string{share_certificates()}
	others := []string{base + "_shared"}
	if entries, err := os.ReadDir(base); err == nil {
		for _, entry := range entries {
			if entry.IsDir() && strings.HasSuffix(entry.Name(), "_shared") {
				others = append(others, filepath.Join(base, entry.Name()))
			}
		}
	}
	for _, cache := range others {
		if !slices.Contains(caches, cache) {
			caches = append(caches, cache)
		}
	}
	return caches
}

// share_former finds, at start, the names in any cache of the names shared
// (share_caches) that are not kept this run and hold a certificate a browser
// would accept (share_trusted), warning of each this server serves already
// and naming every cache that holds it.
func share_former(kept map[string]bool) map[string]bool {
	holders := map[string][]string{}
	for _, cache := range share_caches() {
		entries, err := os.ReadDir(cache)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				warn("Certificates: unable to read %s to find the names shared before: %v", cache, err)
			}
			continue
		}
		for _, entry := range entries {
			host, eligible := share_eligible(entry.Name())
			if !eligible || !entry.Type().IsRegular() || kept[host] || slices.Contains(holders[host], cache) {
				continue
			}
			data, err := os.ReadFile(filepath.Join(cache, entry.Name()))
			if err != nil || !share_trusted(host, data) {
				continue
			}
			holders[host] = append(holders[host], cache)
		}
	}
	held := map[string]bool{}
	for _, host := range slices.Sorted(maps.Keys(holders)) {
		held[host] = true
		if reason := share_served(host); reason != "" {
			caches := holders[host]
			where := caches[len(caches)-1]
			if len(caches) > 1 {
				where = strings.Join(caches[:len(caches)-1], ", ") + " and " + where
			}
			warn("Certificates: %s was shared with a world server, whose copy of its certificate and key may still be valid, and this server would serve it (%s): a browser that signs in there sends its cookies to every port of the name, so this server answers nothing for it until that certificate expires. Revoke it and remove %s and %s+rsa from %s to serve the name sooner", host, reason, host, host, where)
		}
	}
	return held
}

// share_roots is the authorities a browser is taken to trust: nil for the
// system's own. A test names its own.
var share_roots *x509.CertPool

// share_verify verifies leaf as options say; a test stands in for a system
// whose authorities cannot be read.
var share_verify = func(leaf *x509.Certificate, options x509.VerifyOptions) error {
	_, err := leaf.Verify(options)
	return err
}

// share_trusted reports whether data, a cache entry for host, holds a
// certificate a browser would accept for host now: its chain verifies to an
// authority the system trusts, for host, and has not expired. One a staging
// authority issued is accepted by no browser, so a world server holding it
// can read none of host's cookies, and withholding the name would take it off
// the air for the certificate's life and protect nothing. Where the system's
// authorities cannot be read, nothing can be judged, and every certificate
// counts as accepted.
func share_trusted(host string, data []byte) bool {
	pair, err := tls.X509KeyPair(data, data)
	if err != nil {
		return false
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false
	}
	intermediates := x509.NewCertPool()
	for _, raw := range pair.Certificate[1:] {
		if certificate, err := x509.ParseCertificate(raw); err == nil {
			intermediates.AddCert(certificate)
		}
	}
	err = share_verify(leaf, x509.VerifyOptions{DNSName: host, Roots: share_roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	var unread x509.SystemRootsError
	if errors.As(err, &unread) {
		return time.Now().Before(leaf.NotAfter)
	}
	return err == nil
}

// share_judge decides, at start, which hosts [web] share names are shared for
// the run: each this server does not answer for itself (share_served). A name
// it does is not shared, and the log says why. One shared stays so until the
// next start, whatever domain, handle or certificate is added under it, since
// the world server holds its key; domain_register and handle_available refuse
// what would be added. One this server's own cache holds a certificate for,
// which it served before, is shared with a warning: browsers keep the cookies
// it set there, and send them to the world server.
func share_judge() {
	kept := map[string]bool{}
	for _, host := range share_names() {
		// A copy is known by the dot in its name (share_made), which a name of
		// one label lacks: it would never be removed, not even when the world
		// group is refused.
		if !strings.Contains(strings.Trim(host, "."), ".") {
			warn("Certificates: [web] share names %s, a name of one label, which is never shared: name the host in full, as world.example.org", host)
			continue
		}
		if reason := share_served(host); reason != "" {
			warn("Certificates: [web] share names %s, which this server serves (%s): a browser sends its sign-in cookies to every port of a name, so it is not shared. Name one this server serves nothing on, as world.%s", host, reason, host)
			continue
		}
		if share_previous(host) {
			warn("Certificates: [web] share names %s, which this server served before, its own certificate cache %s holding a certificate for it: a browser that signed in there sends that session's cookies to the world server", host, domains_certificates())
		}
		kept[host] = true
	}
	share_kept.Store(&kept)
	held := share_former(kept)
	share_held.Store(&held)
}

// share_served says why this server answers for host itself, and is empty
// where it does not: its [web] domain, a domain it holds, exactly or under a
// wildcard, or a name a service claims under one (domain_certified), a handle
// reserved as host's first label on the rest of it, which a Bluesky account
// would claim, or a name a certificate in [files] domains covers, over whose
// connections a browser may send a request for host (share_covered). A
// browser sends a host's cookies to every port of it, so a world server given
// the certificate of a name users sign in at could serve that name on its own
// port and be handed their sessions; such a name is never shared.
func share_served(host string) string {
	switch {
	case server_domain_name != "" && domain_normalise(server_domain_name) == host:
		return "its [web] domain"
	case domain_certified(host) != nil:
		return "a domain it holds"
	case share_handled(host):
		return "a handle reserved under it"
	case share_covered(host):
		return "a certificate in [files] domains covers it"
	}
	return ""
}

// share_handled reports whether host is a reserved handle's host on Bluesky:
// the handle, as its first label, on the domain the rest names.
func share_handled(host string) bool {
	label, domain, found := strings.Cut(host, ".")
	return found && label != "" && handle_lookup(domain, label) != nil
}

// share_covered reports whether a certificate loaded from [files] domains
// serves host: by its section's name (domains_manual_cert), or by the names
// the certificate itself carries. A browser that holds a connection to this
// server under one of those names may send a request for host over it, with
// no handshake naming host.
func share_covered(host string) bool {
	if domains_manual_cert(host) != nil {
		return true
	}
	for _, certificate := range domains_certs {
		if certificate == nil || len(certificate.Certificate) == 0 {
			continue
		}
		leaf := certificate.Leaf
		if leaf == nil {
			parsed, err := x509.ParseCertificate(certificate.Certificate[0])
			if err != nil {
				continue
			}
			leaf = parsed
		}
		if leaf.VerifyHostname(host) == nil {
			return true
		}
	}
	return false
}

// share_previous reports whether the server's own certificate cache holds a
// certificate for host, which it obtained to serve the name itself.
func share_previous(host string) bool {
	for _, name := range []string{host, host + "+rsa"} {
		if information, err := os.Lstat(filepath.Join(domains_certificates(), name)); err == nil && information.Mode().IsRegular() {
			return true
		}
	}
	return false
}

// share_policy is the host policy of the manager of the names shared: those,
// and nothing else.
func share_policy(_ context.Context, host string) error {
	if share_hosts()[domain_normalise(host)] {
		return nil
	}
	return fmt.Errorf("%s is not kept for a world server by [web] share", host)
}

// share_start decides which names are shared for the run (share_judge), makes
// the manager that obtains and renews their certificates, in their own cache,
// from the authority client gives, a client of its own beside the server's,
// since autocert gives a client its account's key, and brings the copies into
// line with that cache (share_refresh), the account looked up first
// (share_watch). A certificate the server's own cache holds for a name shared
// is never copied or moved to it: a world server may have been given its key
// before, or a browser its cookies. domains_init_acme calls it, once the
// certificates in [files] domains are loaded.
func share_start(client *acme.Client) {
	share_judge()
	share_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: share_policy,
		Cache:      share_cache{domains_cache{autocert.DirCache(share_certificates())}},
		Client:     client,
	}
	share_watch()
	share_refresh(share_certificates())
}

// share_cache is the cache of the names shared: a certificate stored is noted
// against the authority's allowance as the server's own are (domains_cache),
// and copied for the world server (share_write); a deleted entry takes its
// copy (share_remove).
type share_cache struct {
	domains_cache
}

func (c share_cache) Put(ctx context.Context, name string, data []byte) error {
	if err := c.domains_cache.Put(ctx, name, data); err != nil {
		return err
	}
	share_write(name, data)
	return nil
}

func (c share_cache) Delete(ctx context.Context, name string) error {
	if err := c.domains_cache.Delete(ctx, name); err != nil {
		return err
	}
	share_remove(name)
	return nil
}

// share_challenge answers a handshake naming a host shared: the certificate
// authority's TLS-ALPN-01 challenge, through the manager that asked for it,
// and nothing else.
func share_challenge(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if share_acme_manager != nil && domains_challenge(hello) {
		return share_acme_manager.GetCertificate(hello)
	}
	return nil, fmt.Errorf("%s is kept for a world server by [web] share, and this server serves nothing under it", hello.ServerName)
}

// share_middleware answers 421 to a request whose Host is a name shared,
// written as domain_normalise writes a domain, without its port: one that
// reaches a listener with no handshake naming it, as over an HTTP/2
// connection a browser opened under another name a certificate covers, or in
// plain HTTP. A browser asked so tries again on a connection of its own, whose
// handshake is refused (domains_get_certificate).
func share_middleware(c *gin.Context) {
	if len(share_hosts()) == 0 && len(share_withheld()) == 0 {
		return
	}
	host := c.Request.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	if domain_withholds(domain_normalise(host)) {
		c.AbortWithStatus(http.StatusMisdirectedRequest)
	}
}

// share_loader has the manager of the names shared load host's certificate as
// a handshake naming it would: from its cache, which sets the renewal going,
// or from the authority when it holds none. Without a manager there is nothing
// to load from. A variable, so a test can give its own.
var share_loader = func(host string) error {
	if share_acme_manager == nil {
		return nil
	}
	_, err := share_acme_manager.GetCertificate(&tls.ClientHelloInfo{ServerName: host, CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}})
	return err
}

// share_load loads the certificate of each host shared (share_hosts), as
// share_manager has it: a minute after start, once this server listens for the
// authority's challenge, and each day. Nothing else asks for such a
// certificate, since this server answers no other handshake for its name, so
// without it one the cache holds would never be renewed after a restart.
func share_load() {
	for host := range share_hosts() {
		if err := share_loader(host); err != nil {
			warn("Certificates: unable to obtain the certificate of %s for a world server: %v", host, err)
		}
	}
}

// share_eligible reports whether name, an autocert cache entry, names an
// issued certificate, and the host it is for: a host, or a host and "+rsa" for
// the RSA certificate served to clients without ECDSA. The account key and the
// challenge entries carry another "+" or none of a host's shape. A name
// starting with a dot is never one, so the unfinished writes below, which do,
// are never taken for copies.
func share_eligible(name string) (string, bool) {
	host := strings.TrimSuffix(name, "+rsa")
	return host, host != "" && !strings.HasPrefix(host, ".") && !strings.ContainsAny(host, "+/\\\x00")
}

// share_made reports whether name, an entry of the copies' directory, is one
// this server makes there: a copy, a certificate's cache name and
// share_suffix, or an unfinished write of one (share_place), a dot, the cache
// name, a dot and digits; the host in either has a dot of its own, as a
// name [web] share can share does. Nothing else there is ever removed, so a
// directory named for the copies that holds other files keeps them.
func share_made(name string) bool {
	stem, copied := strings.CutSuffix(name, share_suffix)
	if !copied {
		unfinished, found := strings.CutPrefix(name, ".")
		cut := strings.LastIndex(unfinished, ".")
		if !found || cut < 0 || strings.Trim(unfinished[cut+1:], "0123456789") != "" || cut == len(unfinished)-1 {
			return false
		}
		stem = unfinished[:cut]
	}
	host, eligible := share_eligible(stem)
	return eligible && strings.Contains(strings.Trim(host, "."), ".")
}

// share_named reports whether name, an autocert cache entry, is the
// certificate of one of hosts.
func share_named(name string, hosts map[string]bool) bool {
	host, eligible := share_eligible(name)
	return eligible && hosts[host]
}

// share_valid reports whether data is a certificate to copy: a private key and
// a chain that load as one pair, as world.conf's [tls] loads the copy, and a
// certificate that has not expired. The legacy account key, acme_account.key,
// has a host's shape and no certificate.
func share_valid(data []byte) bool {
	pair, err := tls.X509KeyPair(data, data)
	if err != nil {
		return false
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	return err == nil && time.Now().Before(leaf.NotAfter)
}

// share_absent reports whether the world server's account was found missing
// when it was last looked up (share_watch). Without it no copy is kept, so
// copies in a group whose account has gone, and whose number may be given to
// another group, go within a minute.
func share_absent() bool {
	return share_looked.Load() && !share_found.Load()
}

// share_write copies data, the cache entry name, when it is the certificate of
// a host shared and a certificate to copy (share_valid), and the group exists
// and its account is not missing. A failure is warned of and leaves the copy
// before, if any, in place: the cache is never failed for it.
func share_write(name string, data []byte) {
	group, found := share_group()
	if !found || share_absent() || !share_named(name, share_hosts()) || !share_valid(data) {
		return
	}
	share_lock.Lock()
	defer share_lock.Unlock()
	if err := share_prepare(group); err != nil {
		warn("Certificates: unable to share %s with group %s: %v", name, world_account_group, err)
		return
	}
	if err := share_place(name, data, group); err != nil {
		warn("Certificates: unable to share %s with group %s: %v", name, world_account_group, err)
	}
}

// share_prepare makes the copies' directory, 0710 in group, or gives an
// existing one that mode and group. The group is given first, and a process
// may give a file only a group it is in: the mochi account joins mochi-world
// when the world package is installed, and takes the group at its next start.
func share_prepare(group int) error {
	directory := share_directory()
	if err := os.Mkdir(directory, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	information, err := os.Lstat(directory)
	if err != nil {
		return err
	}
	if !information.IsDir() {
		return fmt.Errorf("%s is not a directory", directory)
	}
	if err := os.Lchown(directory, -1, group); err != nil {
		return fmt.Errorf("give %s the group: %w; the server's account must be a member of it, which takes effect at the server's next start", directory, err)
	}
	return os.Chmod(directory, 0o710)
}

// share_place writes data as name's copy, whole or not at all: to a new file
// beside it, given its group and then its mode, and renamed over the copy
// before, so a world server reloading it never reads part of one.
func share_place(name string, data []byte, group int) error {
	directory := share_directory()
	file, err := os.CreateTemp(directory, "."+name+".*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	placed := false
	defer func() {
		if !placed {
			_ = os.Remove(temporary)
		}
	}()
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Chown(-1, group); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Chmod(0o640); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, filepath.Join(directory, name+share_suffix)); err != nil {
		return err
	}
	placed = true
	return nil
}

// share_grouped reports whether information is a file's in group.
func share_grouped(information os.FileInfo, group int) bool {
	status, ok := information.Sys().(*syscall.Stat_t)
	return ok && int(status.Gid) == group
}

// share_current reports whether name's copy already holds data with the mode
// and group a copy is given, so a start need not write it again: a rewrite
// changes its modification time, and the world server reloads its pair on
// each change.
func share_current(name string, data []byte, group int) bool {
	path := filepath.Join(share_directory(), name+share_suffix)
	information, err := os.Lstat(path)
	if err != nil || !information.Mode().IsRegular() || information.Mode().Perm() != 0o640 || !share_grouped(information, group) {
		return false
	}
	held, err := os.ReadFile(path)
	return err == nil && bytes.Equal(held, data)
}

// share_remove removes name's copy, as the cache removes the entry. autocert
// removes only challenge entries, which are never copied: a certificate's copy
// goes when the copies are next brought into line (share_refresh).
func share_remove(name string) {
	if _, eligible := share_eligible(name); !eligible {
		return
	}
	share_lock.Lock()
	defer share_lock.Unlock()
	if err := os.Remove(filepath.Join(share_directory(), name+share_suffix)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		warn("Certificates: unable to remove the shared copy of %s: %v", name, err)
	}
}

// share_manager looks the account up each minute (share_watch), and brings the
// copies into line again when it has come or gone, and each day. world_start
// starts it.
func share_manager() {
	share_manage(time.Now(), share_ticks())
}

// share_manage is share_manager from refreshed, when the copies were last
// brought into line, at each of ticks. Each day, so that a copy which could
// not be made or put right when its certificate was stored, or at start, is
// not left until the certificate is renewed. The certificates shared are
// loaded at the first tick and each day after (share_load).
func share_manage(refreshed time.Time, ticks <-chan time.Time) {
	var loaded time.Time
	for now := range ticks {
		watched := share_watch()
		if now.Sub(loaded) >= 24*time.Hour {
			share_load()
			loaded = now
		}
		if watched || now.Sub(refreshed) >= 24*time.Hour {
			share_refresh(share_certificates())
			refreshed = now
		}
	}
}

// share_watch looks the world server's account up, and reports whether it has
// come or gone since it was last looked up: the world package makes it, so
// copies are made for a world server installed beside a running server, if
// that one is in its group already, and go with an account removed. Where it
// cannot be looked up nothing is known to have changed. Where it exists and
// the world directory is run/ in the data directory, which that account
// cannot reach, the log says so, once.
func share_watch() bool {
	found, err := share_account()
	if err != nil {
		return false
	}
	changed := !share_looked.Load() || found != share_found.Load()
	share_found.Store(found)
	share_looked.Store(true)
	if found && !share_warned && world_fallback() {
		share_warned = true
		warn("World: the world server's account %s cannot reach its socket and certificates in %s, inside the data directory: set [directories] world to a directory of their own, as /run/mochi", world_account_group, world_directory())
	}
	return changed
}

// share_refresh brings the copies into line with the names shared and with
// cache, their autocert directory, at start and as share_manager has it: the
// certificate of each name is copied, unless its copy is current already
// (share_current), and every other copy is removed (share_sweep). With no name
// shared, no group when the server started (share_group), or no account, every
// copy goes (share_sweep), and the directory with them when nothing else is in
// it. A certificate that cannot be read keeps the copy it has, and so does
// every name shared when the cache itself cannot be read.
func share_refresh(cache string) {
	share_lock.Lock()
	defer share_lock.Unlock()
	group, found := share_group()
	hosts := share_hosts()
	if !found || len(hosts) == 0 || share_absent() {
		share_sweep(map[string]bool{}, group, true)
		if entries, err := os.ReadDir(share_directory()); err == nil && len(entries) == 0 {
			if err := os.Remove(share_directory()); err != nil {
				warn("Certificates: unable to remove %s: %v", share_directory(), err)
			}
		}
		return
	}
	refused := share_prepare(group)
	if refused != nil {
		warn("Certificates: unable to share certificates with group %s: %v", world_account_group, refused)
	}
	kept := map[string]bool{}
	entries, err := os.ReadDir(cache)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		warn("Certificates: unable to read %s to share its certificates: %v", cache, err)
		for host := range hosts {
			kept[host+share_suffix] = true
			kept[host+"+rsa"+share_suffix] = true
		}
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !share_named(name, hosts) {
			continue
		}
		kept[name+share_suffix] = true
		data, err := os.ReadFile(filepath.Join(cache, name))
		if err != nil {
			warn("Certificates: unable to read %s to share it: %v", name, err)
			continue
		}
		if !share_valid(data) {
			delete(kept, name+share_suffix)
			continue
		}
		if refused != nil || share_current(name, data, group) {
			continue
		}
		if err := share_place(name, data, group); err != nil {
			warn("Certificates: unable to share %s with group %s: %v", name, world_account_group, err)
		}
	}
	for host := range hosts {
		if !kept[host+share_suffix] {
			info("Certificates: [web] share names %s, which this server holds no current certificate for", host)
		}
	}
	share_sweep(kept, group, refused != nil)
}

// share_sweep removes what the server made in the copies' directory
// (share_made) but the copies kept names that have not expired: a copy of a
// name no longer shared or a certificate no longer held, one that has expired,
// and a write an earlier run left unfinished. What it did not make is left. A copy kept is given group and its mode again where they
// are not its own (share_regroup), as systemd's chown of the runtime directory
// at a start leaves it; one that cannot be, the group being refused, is
// removed with the rest, since the number it has may be another group's.
func share_sweep(kept map[string]bool, group int, refused bool) {
	shared, err := os.ReadDir(share_directory())
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			warn("Certificates: unable to read %s: %v", share_directory(), err)
		}
		return
	}
	for _, entry := range shared {
		path := filepath.Join(share_directory(), entry.Name())
		if kept[entry.Name()] {
			information, err := os.Lstat(path)
			if err == nil && information.Mode().IsRegular() {
				data, err := os.ReadFile(path)
				if (err != nil || share_valid(data)) && share_regroup(path, information, group, refused) {
					continue
				}
			}
		}
		if entry.IsDir() || !share_made(entry.Name()) {
			continue
		}
		if err := os.Remove(path); err != nil {
			warn("Certificates: unable to remove %s from %s: %v", entry.Name(), share_directory(), err)
		}
	}
}

// share_regroup reports whether path, a copy information was read of, has the
// group and mode a copy is given, giving it them where it has not, unless the
// group is refused.
func share_regroup(path string, information os.FileInfo, group int, refused bool) bool {
	if share_grouped(information, group) && information.Mode().Perm() == 0o640 {
		return true
	}
	if refused {
		return false
	}
	if err := os.Lchown(path, -1, group); err != nil {
		warn("Certificates: unable to give %s to group %s: %v", path, world_account_group, err)
		return false
	}
	if err := os.Chmod(path, 0o640); err != nil {
		warn("Certificates: unable to set the permissions of %s: %v", path, err)
		return false
	}
	return true
}

// web_held reports whether a listen failed because another socket holds the
// address.
func web_held(err error) bool { return errors.Is(err, syscall.EADDRINUSE) }
