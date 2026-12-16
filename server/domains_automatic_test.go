// Mochi server: automatic HTTPS tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	multiaddr "github.com/multiformats/go-multiaddr"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// automatic_machine is this machine's public address in the tests, and
// automatic_elsewhere another machine's.
const (
	automatic_machine   = "203.0.113.5"
	automatic_elsewhere = "198.51.100.9"
)

// create_automatic_test_env stands in for the resolver, the machine's
// interfaces and the clock: a name under here.example.com or duckdns.org, or
// under a registrable domain whose name starts with "here", resolves to this
// machine's public address; one under hosts.example.net to the loopback
// address a hosts file gives the machine's own name, box.hosts.example.net
// (box for short), one under loop.example.org to loopback as public DNS may
// answer, ones under
// private, cgnat and local6.example.org to the machine's own private,
// carrier-grade NAT and unique local addresses, one under mixed.example.org
// to a private and the public address, one under nowhere.example.com not at
// all, and any other elsewhere. Every lookup is counted. The window and the
// lookups kept start empty, the lookup budget is past what a test spends, and
// the clock is the test's to move.
func create_automatic_test_env(t *testing.T) (*time.Time, *int) {
	t.Helper()
	create_domains_test_env(t)
	saved_lookups, saved_share := domains_automatic_lookups, domains_automatic_share
	domains_automatic_lookups = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100000, window: 60}
	domains_automatic_share = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100000, window: 60}
	t.Cleanup(func() { domains_automatic_lookups, domains_automatic_share = saved_lookups, saved_share })
	clock := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	lookups := 0
	saved_lookup, saved_interfaces, saved_now, saved_machine := domains_automatic_lookup, domain_interfaces, domains_automatic_now, domains_machine_names
	domains_machine_names = func() []string { return []string{"box", "box.hosts.example.net"} }
	domains_automatic_lookup = func(ctx context.Context, name string) ([]string, error) {
		lookups++
		switch {
		// As the system resolver answers: an address as itself, localhost
		// as loopback, and a local name as the machine on its network.
		case net.ParseIP(name) != nil:
			return []string{name}, nil
		case name == "localhost" || strings.HasSuffix(name, ".localhost"):
			return []string{"127.0.0.1"}, nil
		case strings.HasSuffix(name, ".lan") || !strings.Contains(name, "."):
			return []string{automatic_machine}, nil
		case strings.HasSuffix(name, ".here.example.com") || strings.HasSuffix(name, ".duckdns.org") || strings.HasPrefix(domains_automatic_site(name), "here"):
			return []string{automatic_machine}, nil
		case strings.HasSuffix(name, ".hosts.example.net"):
			return []string{"127.0.1.1"}, nil
		case strings.HasSuffix(name, ".loop.example.org"):
			return []string{"127.0.0.1", "::1"}, nil
		case strings.HasSuffix(name, ".private.example.org"):
			return []string{"10.0.0.5"}, nil
		case strings.HasSuffix(name, ".cgnat.example.org"):
			return []string{"100.64.0.7"}, nil
		case strings.HasSuffix(name, ".local6.example.org"):
			return []string{"fd00::5", "fe80::5"}, nil
		case strings.HasSuffix(name, ".mixed.example.org"):
			return []string{"10.0.0.5", automatic_machine}, nil
		case strings.HasSuffix(name, ".nowhere.example.com"):
			return nil, fmt.Errorf("no such host")
		}
		return []string{automatic_elsewhere}, nil
	}
	domain_interfaces = func() []string {
		return []string{automatic_machine, "10.0.0.5", "100.64.0.7", "fd00::5", "fe80::5", "127.0.1.1"}
	}
	domains_automatic_now = func() time.Time { return clock }
	domains_automatic_lock.Lock()
	saved_names := domains_automatic_names
	domains_automatic_names = map[string]domains_automatic_entry{}
	domains_automatic_lock.Unlock()
	domains_automatic_outcomes_lock.Lock()
	saved_outcomes := domains_automatic_outcomes
	domains_automatic_outcomes = map[string]domains_automatic_outcome{}
	domains_automatic_outcomes_lock.Unlock()
	t.Cleanup(func() {
		domains_automatic_lookup, domain_interfaces, domains_automatic_now, domains_machine_names = saved_lookup, saved_interfaces, saved_now, saved_machine
		domains_automatic_lock.Lock()
		domains_automatic_names = saved_names
		domains_automatic_lock.Unlock()
		domains_automatic_outcomes_lock.Lock()
		domains_automatic_outcomes = saved_outcomes
		domains_automatic_outcomes_lock.Unlock()
	})
	return &clock, &lookups
}

// automatic_taken is how many names the window holds.
func automatic_taken() int {
	domains_automatic_lock.Lock()
	defer domains_automatic_lock.Unlock()
	return len(domains_automatic_names)
}

// automatic_take is the check a handshake makes of a name with no row,
// taking a place where it passes.
func automatic_take(host string) error {
	return domains_host_allowed(context.Background(), host, true)
}

// TestAutomaticHTTPSPolicy: a name with no row is taken up for HTTPS where it
// resolves to a public address of this machine, a name under a public suffix
// of the private list (a dynamic DNS service) included, and the machine's
// own name, in any case and with a trailing dot, where a hosts file maps it
// to loopback; one resolving elsewhere or not at all, or only to loopback or
// private addresses - the machine's own private ones included, and loopback
// for any other name, as public DNS may answer it - an address, localhost, a
// name under a local top-level domain or none, a public suffix itself and
// one under a wildcard row are refused, and none of those takes a place.
func TestAutomaticHTTPSPolicy(t *testing.T) {
	create_automatic_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.wild.example.edu', 1, 1, 1)")

	for _, host := range []string{
		"www.elsewhere.example.com", "www.nowhere.example.com", automatic_machine, "[2001:db8::1]:443", "::1",
		"localhost", "app.localhost", "server", "printer.lan", "box.here.example", "duckdns.org", "co.uk",
		"x.wild.example.edu", "*.here.example.com", "bad_name.here.example.com", "",
		"other.hosts.example.net", "a1.loop.example.org", "box.private.example.org", "box.cgnat.example.org", "box.local6.example.org",
	} {
		if err := automatic_take(host); err == nil {
			t.Errorf("THE POINT: %q was taken up for HTTPS", host)
		}
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: the names refused took places: %d taken", n)
	}

	for _, host := range []string{"www.here.example.com", "WWW.Here.Example.COM.", "me.duckdns.org", "here2.net:443", "box.mixed.example.org", "BOX.Hosts.Example.NET."} {
		if err := automatic_take(host); err != nil {
			t.Errorf("THE POINT: %s, resolving to this machine's public address or its own name, was refused: %v", host, err)
		}
	}
	if n := automatic_taken(); n != 5 {
		t.Errorf("%d names taken, want 5: one name in two spellings is one", n)
	}

	// A registered domain keeps its own rules: one with TLS off is refused
	// however it resolves.
	db_open("db/domains.db").exec("insert into domains (domain, verified, tls, created, updated) values ('off.here9.com', 1, 0, 1, 1)")
	if err := domains_host_policy(context.Background(), "off.here9.com"); err == nil {
		t.Error("a registered domain with TLS off was given a certificate")
	}
}

// TestAutomaticHTTPSMachineAddresses: a relay circuit the P2P layer listens
// through is the relay's address, never this machine's, so a name resolving
// to the relay is not taken for one of the machine's.
func TestAutomaticHTTPSMachineAddresses(t *testing.T) {
	var addresses []multiaddr.Multiaddr
	for _, text := range []string{
		"/ip4/198.51.100.20/tcp/4001",
		"/ip6/2001:db8::20/udp/4001/quic-v1",
		"/ip4/192.0.2.7/tcp/4001/p2p/QmcgpsyWgH8Y8ajJz1Cu72KnS5uo2Aa2LpzU7kinSupNKC/p2p-circuit",
	} {
		address, err := multiaddr.NewMultiaddr(text)
		if err != nil {
			t.Fatalf("CONTROL: %s: %v", text, err)
		}
		addresses = append(addresses, address)
	}
	if got := domains_listened(addresses); !slices.Equal(got, []string{"198.51.100.20", "2001:db8::20"}) {
		t.Errorf("THE POINT: the machine's P2P addresses are %v, want the relay circuit's left out", got)
	}
}

// TestAutomaticHTTPSRateGuard: no more than domains_automatic_maximum names
// are taken up in a window, a name taken already passing again within it;
// the next is refused, with no lookup, until the window has passed. Asking
// whether HTTPS could be served, as the plain-HTTP redirect does, takes no
// place.
func TestAutomaticHTTPSRateGuard(t *testing.T) {
	clock, lookups := create_automatic_test_env(t)
	ctx := context.Background()

	for i := 0; i < 3*domains_automatic_maximum; i++ {
		if !automatic_could_serve(ctx, fmt.Sprintf("asked.here%d.com", i)) {
			t.Fatalf("asked.here%d.com could not be served", i)
		}
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: asking whether HTTPS could be served took %d places", n)
	}

	for i := 0; i < domains_automatic_maximum; i++ {
		if err := automatic_take(fmt.Sprintf("site.here%d.com", i)); err != nil {
			t.Fatalf("site.here%d.com within the window was refused: %v", i, err)
		}
	}
	if err := automatic_take("site.here0.com"); err != nil {
		t.Errorf("THE POINT: a name taken already was refused on its next handshake: %v", err)
	}
	before := *lookups
	if err := automatic_take("www.heremore.com"); err == nil {
		t.Errorf("THE POINT: a name past the %d of the window was taken up", domains_automatic_maximum)
	}
	if automatic_could_serve(ctx, "www.heremore.com") {
		t.Error("the redirect would send a name past the window to HTTPS it cannot have")
	}
	if *lookups != before {
		t.Errorf("a name refused by the full window was looked up %d times", *lookups-before)
	}

	*clock = clock.Add(domains_automatic_window - time.Second)
	if err := automatic_take("www.heremore.com"); err == nil {
		t.Error("THE POINT: a name was taken up before the window passed")
	}
	*clock = clock.Add(time.Second)
	if err := automatic_take("www.heremore.com"); err != nil {
		t.Errorf("THE POINT: once the window passed, a new name was refused: %v", err)
	}
}

// TestAutomaticHTTPSOneNamePerSite: automatic HTTPS sets up one name in each
// registrable domain: none under a registrable domain a domain or a wildcard
// is registered under, nor a second while a first is taken up in the
// window, nor one registered once another is; names under one public suffix
// of the private list are each their own.
func TestAutomaticHTTPSOneNamePerSite(t *testing.T) {
	create_automatic_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('here4.com', 1, 1, 1), ('*.shop.here5.com', 1, 1, 1), ('here6.com', 1, 1, 1)")
	for _, host := range []string{"www.here4.com", "blog.here4.com", "here5.com", "www.here5.com"} {
		if err := automatic_take(host); err == nil {
			t.Errorf("THE POINT: %s, sharing its registrable domain with a domain registered, was taken up", host)
		}
	}
	if err := automatic_take("www.here6.net"); err != nil {
		t.Errorf("a name under another registrable domain was refused: %v", err)
	}

	if err := automatic_take("a.here7.com"); err != nil {
		t.Fatalf("CONTROL: the first name under here7.com was refused: %v", err)
	}
	for _, host := range []string{"b.here7.com", "here7.com"} {
		if err := automatic_take(host); err == nil {
			t.Errorf("THE POINT: %s was taken up while another name under here7.com is", host)
		}
	}
	if err := automatic_take("a.duckdns.org"); err != nil {
		t.Errorf("a name under a dynamic DNS service was refused: %v", err)
	}
	if err := automatic_take("b.duckdns.org"); err != nil {
		t.Errorf("THE POINT: a second name under a public suffix, its own registrable domain, was refused: %v", err)
	}

	// Two names' certificates issued at once: the first registered stands
	// for the registrable domain, and the second is not registered.
	domains_automatic_register("a.here8.com")
	domains_automatic_register("b.here8.com")
	if d := domain_get("a.here8.com"); d == nil || d.Automatic != 1 || d.Verified != 1 {
		t.Errorf("THE POINT: the first name issued is %+v, want a verified automatic domain", d)
	}
	if d := domain_get("b.here8.com"); d != nil {
		t.Errorf("THE POINT: a second name under here8.com was registered: %+v", d)
	}

	// The row is written verified and automatic in one statement: no reader,
	// and no stop between two writes, ever finds it open. Here a row written
	// open is refused, as a reader would have seen it.
	domains := db_open("db/domains.db")
	domains.exec("create trigger refuse before insert on domains when new.automatic=0 begin select raise(fail, 'open'); end")
	domains_automatic_register("a.here10.com")
	domains.exec("drop trigger refuse")
	if d := domain_get("a.here10.com"); d == nil || d.Automatic != 1 || d.Verified != 1 {
		t.Errorf("THE POINT: an automatic domain was written open before it was marked automatic: %+v", d)
	}
}

// TestAutomaticHTTPSRedirect: port 80 answers any Host anyone sends, so it
// looks no name with no row up and takes no place: such a name is answered
// 404 until a handshake naming it has taken it up, and sent on to HTTPS
// after; a name resolving elsewhere is not redirected.
func TestAutomaticHTTPSRedirect(t *testing.T) {
	_, lookups := create_automatic_test_env(t)
	acme_manager(t)
	redirect := func(host string) string {
		request := httptest.NewRequest("GET", "/some/path?x=1", nil)
		request.Host = host
		recorder := httptest.NewRecorder()
		web_redirect_https(recorder, request)
		return recorder.Header().Get("Location")
	}
	for _, host := range []string{"www.here.example.com", "www.elsewhere.example.com", "box.private.example.org"} {
		if got := redirect(host); got != "" {
			t.Errorf("THE POINT: %s on port 80, not taken up, was sent to %q", host, got)
		}
	}
	if *lookups != 0 {
		t.Errorf("THE POINT: port 80 looked up %d names", *lookups)
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: the redirect took %d places", n)
	}
	if err := automatic_take("www.here.example.com"); err != nil {
		t.Fatalf("CONTROL: the name was not taken up: %v", err)
	}
	if got := redirect("www.here.example.com"); got != "https://www.here.example.com/some/path?x=1" {
		t.Errorf("THE POINT: a name taken up was sent to %q on port 80", got)
	}
}

// TestAutomaticHTTPSBoundsLookups: the names with no row anyone may name in a
// handshake are looked up within a budget for the server and a share of it
// for each address, past which a name is refused without a lookup, a name
// taken up already spending neither; and a burst of handshakes naming one
// name waits on one lookup.
func TestAutomaticHTTPSBoundsLookups(t *testing.T) {
	_, lookups := create_automatic_test_env(t)
	domains_automatic_lookups = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	domains_automatic_share = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	ctx := context.Background()
	reach := func(name string, source string) error {
		_, err := domains_automatic_reaches(ctx, name, source)
		return err
	}
	for i := range 3 {
		err := reach(fmt.Sprintf("www.elsewhere%d.example.com", i), "192.0.2.1")
		if (i < 2) != (err == nil) {
			t.Errorf("THE POINT: the first address's lookup %d: %v, want its share of two", i+1, err)
		}
	}
	for i := range 3 {
		err := reach(fmt.Sprintf("www.other%d.example.com", i), "192.0.2.2")
		if (i < 2) != (err == nil) {
			t.Errorf("THE POINT: the second address's lookup %d: %v, want the server's four spent after two", i+1, err)
		}
	}
	if *lookups != 4 {
		t.Errorf("THE POINT: %d lookups made, want the budget's four", *lookups)
	}
	if err := reach("www.elsewhere0.example.com", "192.0.2.3"); err != nil {
		t.Errorf("a name whose outcome is kept was refused with the budget spent: %v", err)
	}
	if err := automatic_take("www.here.example.com"); err == nil {
		t.Error("CONTROL: a name was taken up with the budget spent")
	}
	domains_automatic_lock.Lock()
	domains_automatic_names["www.here4.com"] = domains_automatic_entry{taken: domains_automatic_now()}
	domains_automatic_lock.Unlock()
	if err := reach("www.here4.com", "192.0.2.1"); err != nil {
		t.Errorf("THE POINT: a name taken up was refused a lookup with the budget spent: %v", err)
	}

	// A burst naming one name: one lookup, every handshake answered by it.
	domains_automatic_lookups = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	domains_automatic_share = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	var made atomic.Int32
	release := make(chan struct{})
	domains_automatic_lookup = func(ctx context.Context, name string) ([]string, error) {
		made.Add(1)
		<-release
		return []string{automatic_machine}, nil
	}
	var wait sync.WaitGroup
	var reached atomic.Int32
	for range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if found, err := domains_automatic_reaches(ctx, "www.burst.here5.com", "192.0.2.4"); found && err == nil {
				reached.Add(1)
			}
		}()
	}
	for made.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wait.Wait()
	if made.Load() != 1 || reached.Load() != 8 {
		t.Errorf("THE POINT: a burst of eight handshakes naming one name made %d lookups, %d answered as reaching here; want one lookup, all eight", made.Load(), reached.Load())
	}
}

// TestAutomaticHTTPSChallengeTakesNoPlace: port 80's certificate validation
// requests, which any client may send naming any host, take no place, nor
// does the authority's TLS-ALPN validation handshake; a browser's handshake
// does.
func TestAutomaticHTTPSChallengeTakesNoPlace(t *testing.T) {
	create_automatic_test_env(t)
	saved := domains_acme_manager
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      domains_cache{autocert.DirCache(t.TempDir())},
	}
	t.Cleanup(func() { domains_acme_manager = saved })
	handler := domains_acme_manager.HTTPHandler(http.HandlerFunc(web_redirect_https))
	for i := 0; i < 2*domains_automatic_maximum; i++ {
		request := httptest.NewRequest("GET", "/.well-known/acme-challenge/token", nil)
		request.Host = fmt.Sprintf("www.here%d.com", i)
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: challenge requests on port 80 took %d places", n)
	}
	challenge := automatic_hello("www.here0.com")
	challenge.SupportedProtos = []string{acme.ALPNProto}
	domains_get_certificate(challenge)
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: the authority's validation handshake took %d places", n)
	}
	// The authority refuses, so the order fails; the place is taken first.
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "refused", http.StatusBadRequest)
	}))
	t.Cleanup(failing.Close)
	domains_acme_manager.Client = &acme.Client{DirectoryURL: failing.URL}
	if _, err := domains_get_certificate(automatic_hello("www.here0.com")); err == nil {
		t.Fatal("CONTROL: an order with no authority gave a certificate")
	}
	if n := automatic_taken(); n != 1 {
		t.Errorf("THE POINT: a browser's handshake took %d places, want 1", n)
	}
}

// TestAutomaticHTTPSKeepsLookups: a name's lookup outcome, either way, is
// kept for domains_automatic_kept where the resolver answered, and for
// domains_automatic_retry where the lookup failed, so a handshake and a plain
// request wait on it once, and looked up again after; a lookup is given at
// most domains_automatic_timeout, and no more names are kept than
// domains_automatic_capacity.
func TestAutomaticHTTPSKeepsLookups(t *testing.T) {
	clock, lookups := create_automatic_test_env(t)
	ctx := context.Background()
	for range 3 {
		automatic_could_serve(ctx, "www.here.example.com")
		automatic_could_serve(ctx, "www.elsewhere.example.com")
		automatic_could_serve(ctx, "www.nowhere.example.com")
	}
	if *lookups != 3 {
		t.Errorf("THE POINT: three names asked three times each were looked up %d times, want 3", *lookups)
	}
	*clock = clock.Add(domains_automatic_retry - time.Second)
	automatic_could_serve(ctx, "www.nowhere.example.com")
	if *lookups != 3 {
		t.Errorf("THE POINT: a failed lookup was made again within %v: %d lookups", domains_automatic_retry, *lookups)
	}
	*clock = clock.Add(time.Second)
	automatic_could_serve(ctx, "www.nowhere.example.com")
	automatic_could_serve(ctx, "www.elsewhere.example.com")
	if *lookups != 4 {
		t.Errorf("THE POINT: once %v passed, the failed lookup alone should be made again: %d lookups, want 4", domains_automatic_retry, *lookups)
	}
	*clock = clock.Add(domains_automatic_kept - domains_automatic_retry)
	if !automatic_could_serve(ctx, "www.here.example.com") || *lookups != 5 {
		t.Errorf("THE POINT: once kept long enough, the name was not looked up again: %d lookups", *lookups)
	}

	saved := domains_automatic_lookup
	var allowed time.Duration
	domains_automatic_lookup = func(ctx context.Context, name string) ([]string, error) {
		if deadline, ok := ctx.Deadline(); ok {
			allowed = time.Until(deadline)
		}
		return nil, fmt.Errorf("no such host")
	}
	automatic_could_serve(ctx, "www.timed.example.com")
	if allowed <= 0 || allowed > domains_automatic_timeout || domains_automatic_timeout > 5*time.Second {
		t.Errorf("THE POINT: a lookup a handshake waits on was given %v", allowed)
	}
	for i := 0; i < domains_automatic_capacity+10; i++ {
		automatic_could_serve(ctx, fmt.Sprintf("www.many%d.example.com", i))
	}
	domains_automatic_lookup = saved
	domains_automatic_outcomes_lock.Lock()
	kept := len(domains_automatic_outcomes)
	domains_automatic_outcomes_lock.Unlock()
	if kept > domains_automatic_capacity {
		t.Errorf("THE POINT: %d names' lookups kept, more than %d", kept, domains_automatic_capacity)
	}
}

// automatic_could_serve is the check the plain-HTTP redirect makes of a name
// with no row (web_https_serves), with no manager needed.
func automatic_could_serve(ctx context.Context, host string) bool {
	return domains_host_allowed(ctx, host, false) == nil
}

// automatic_certificate writes a certificate for name into a certificate
// cache directory under the entry given, as autocert stores one it has had
// issued (the name itself) or the one it answers a TLS-ALPN challenge with
// (the name and "+token").
func automatic_certificate(t *testing.T, directory string, entry string, name string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private})
	data = append(data, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	if err := os.WriteFile(filepath.Join(directory, entry), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// automatic_hello is a browser's handshake naming a host.
func automatic_hello(host string) *tls.ClientHelloInfo {
	return &tls.ClientHelloInfo{
		ServerName:       host,
		SignatureSchemes: []tls.SignatureScheme{tls.ECDSAWithP256AndSHA256},
		SupportedCurves:  []tls.CurveID{tls.CurveP256},
		CipherSuites:     []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
		SupportedProtos:  []string{"h2", "http/1.1"},
	}
}

// TestAutomaticHTTPSRegistersOnIssue: a name automatic HTTPS takes up is
// registered as a verified domain with TLS on, marked automatic, once its
// certificate is presented, and not before; an order that fails leaves no
// row, and refuses the name for the rest of its window rather than ordering
// again at each handshake. The authority's TLS-ALPN validation handshake
// settles nothing.
func TestAutomaticHTTPSRegistersOnIssue(t *testing.T) {
	clock, _ := create_automatic_test_env(t)
	db_open("db/settings.db").exec("insert or replace into settings (name, value) values ('domains_verification', 'true')")
	directory := t.TempDir()
	// An authority that refuses every request, as one the client does not
	// retry: an order for a name with no certificate cached fails.
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "refused", http.StatusBadRequest)
	}))
	t.Cleanup(failing.Close)
	saved := domains_acme_manager
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      domains_cache{autocert.DirCache(directory)},
		Client:     &acme.Client{DirectoryURL: failing.URL},
	}
	t.Cleanup(func() { domains_acme_manager = saved })

	// The authority validating an order, which a browser's handshake taking
	// up the name began: the challenge's certificate is presented, and the
	// name is not registered on it.
	if err := automatic_take("www.here.example.com"); err != nil {
		t.Fatalf("CONTROL: the name was not taken up: %v", err)
	}
	automatic_certificate(t, directory, "www.here.example.com+token", "www.here.example.com")
	challenge := automatic_hello("www.here.example.com")
	challenge.SupportedProtos = []string{acme.ALPNProto}
	if certificate, err := domains_get_certificate(challenge); err != nil || certificate == nil {
		t.Fatalf("CONTROL: the challenge's certificate was not presented: %v", err)
	}
	if d := domain_get("www.here.example.com"); d != nil {
		t.Errorf("THE POINT: the authority's validation handshake registered the name: %+v", d)
	}

	// Issued: the certificate is in the cache, as one autocert has just
	// stored.
	automatic_certificate(t, directory, "www.here.example.com", "www.here.example.com")
	if d := domain_get("www.here.example.com"); d != nil {
		t.Fatalf("CONTROL: a row before the handshake: %+v", d)
	}
	certificate, err := domains_get_certificate(automatic_hello("www.here.example.com"))
	if err != nil || certificate == nil {
		t.Fatalf("the certificate issued was not presented: %v", err)
	}
	d := domain_get("www.here.example.com")
	if d == nil || d.Verified != 1 || d.TLS != 1 || d.Automatic != 1 {
		t.Fatalf("THE POINT: once its certificate was presented the name is %+v, want a verified automatic domain with TLS on", d)
	}
	if !domain_served("www.here.example.com") {
		t.Error("the name registered is not served")
	}
	if _, err := domains_get_certificate(automatic_hello("www.here.example.com")); err != nil {
		t.Errorf("the registered name's next handshake failed: %v", err)
	}

	// The order fails: no row, and no order again within the window.
	if _, err := domains_get_certificate(automatic_hello("shop.here1.com")); err == nil {
		t.Fatal("CONTROL: an order the authority refused gave a certificate")
	}
	if d := domain_get("shop.here1.com"); d != nil {
		t.Errorf("THE POINT: a failed order left a row: %+v", d)
	}
	if err := domains_host_policy(context.Background(), "shop.here1.com"); err == nil || !strings.Contains(err.Error(), "failed") {
		t.Errorf("THE POINT: a name whose order failed is ordered again within the window: %v", err)
	}
	*clock = clock.Add(domains_automatic_window)
	if err := domains_host_allowed(context.Background(), "shop.here1.com", false); err != nil {
		t.Errorf("once its window passed, the name may be ordered again: %v", err)
	}

	// A name refused by the policy is never ordered, and leaves no row.
	if _, err := domains_get_certificate(automatic_hello("www.elsewhere.example.com")); err == nil {
		t.Error("a name resolving elsewhere was given a certificate")
	}
	if d := domain_get("www.elsewhere.example.com"); d != nil {
		t.Errorf("a name resolving elsewhere left a row: %+v", d)
	}
}

// TestAutomaticHTTPSDeletedStaysDeleted: once an administrator deletes a
// domain, neither it nor a sibling under the same registrable domain is set
// up by the next handshake naming it, though each still resolves here, until
// a name under it is registered by hand; deleted again, they are refused
// again. Names under another registrable domain are not.
func TestAutomaticHTTPSDeletedStaysDeleted(t *testing.T) {
	create_automatic_test_env(t)
	thread := domains_names_thread(t)
	remove := sl.NewBuiltin("mochi.domain.delete", api_domain_delete)
	register := sl.NewBuiltin("mochi.domain.register", api_domain_register)

	domains_automatic_register("www.here.example.com")
	if domain_get("www.here.example.com") == nil {
		t.Fatal("CONTROL: the name was not set up")
	}
	if _, err := api_domain_delete(thread, remove, sl.Tuple{sl.String("www.here.example.com")}, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"www.here.example.com", "shop.here.example.com"} {
		if err := automatic_take(name); err == nil {
			t.Errorf("THE POINT: %s, under the registrable domain of a domain deleted, was taken up for HTTPS", name)
		}
		domains_automatic_register(name)
		if d := domain_get(name); d != nil {
			t.Errorf("THE POINT: %s, under the registrable domain of a domain deleted, was registered on its certificate: %+v", name, d)
		}
	}
	if err := automatic_take("www.here3.com"); err != nil {
		t.Errorf("a name under another registrable domain was refused: %v", err)
	}

	// A sibling registered by hand clears the refusal.
	value, err := api_domain_register(thread, register, sl.Tuple{sl.String("Shop.Here.Example.COM")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if row, _ := sl_decode(value).(map[string]any); row == nil || row["automatic"] != false {
		t.Errorf("a domain registered by hand answered %v, want automatic false", value)
	}
	for _, name := range []string{"www.here.example.com", "shop.here.example.com"} {
		if domains_automatic_refused(name) {
			t.Errorf("THE POINT: once a name under its registrable domain was registered by hand, %s is still refused", name)
		}
	}
	if _, err := api_domain_delete(thread, remove, sl.Tuple{sl.String("shop.here.example.com")}, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"www.here.example.com", "blog.here.example.com"} {
		if !domains_automatic_refused(name) {
			t.Errorf("THE POINT: %s is not refused once a domain under its registrable domain was deleted again", name)
		}
	}
	if domains_automatic_refused("www.here3.com") {
		t.Error("a name under another registrable domain is refused")
	}
}

// TestDomainDeleteForgetsCertificates: deleting a domain removes from the
// certificate cache its certificates and its challenge's, and those of the
// names under it no row covers now, keeping a name under it with a row of its
// own, one automatic HTTPS has taken up in the window, a name merely ending
// in it, another domain's and the account key. The cache then stores no
// certificate for the name, nor for any other no row covers, while it stores
// one for a name automatic HTTPS has taken up, as its first issue is, before
// its row; and the authority's validation of the name is not answered, so a
// renewal the manager has under way for it issues nothing.
func TestDomainDeleteForgetsCertificates(t *testing.T) {
	create_automatic_test_env(t)
	directory := t.TempDir()
	saved := domains_acme_manager
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      domains_cache{autocert.DirCache(directory)},
	}
	t.Cleanup(func() { domains_acme_manager = saved })
	thread := domains_names_thread(t)
	remove := sl.NewBuiltin("mochi.domain.delete", api_domain_delete)
	if err := automatic_take("www.here7.com"); err != nil {
		t.Fatalf("CONTROL: the name was not taken up: %v", err)
	}
	for _, name := range []string{"shop.example.com", "blog.shop.example.com", "other.example.org", "here7.com"} {
		if _, err := domain_register(name); err != nil {
			t.Fatal(err)
		}
	}
	entries := []string{"shop.example.com", "shop.example.com+rsa", "shop.example.com+token", "www.shop.example.com",
		"blog.shop.example.com", "notshop.example.com", "other.example.org", "acme_account+key", "here7.com", "www.here7.com"}
	for _, entry := range entries {
		if err := os.WriteFile(filepath.Join(directory, entry), []byte("pem"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"shop.example.com", "here7.com"} {
		if _, err := api_domain_delete(thread, remove, sl.Tuple{sl.String(name)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	gone := map[string]bool{"shop.example.com": true, "shop.example.com+rsa": true, "shop.example.com+token": true, "www.shop.example.com": true, "here7.com": true}
	for _, entry := range entries {
		_, err := os.Stat(filepath.Join(directory, entry))
		if gone[entry] && err == nil {
			t.Errorf("THE POINT: %s is still in the cache once its domain was deleted", entry)
		}
		if !gone[entry] && err != nil {
			t.Errorf("%s was removed from the cache with another domain: %v", entry, err)
		}
	}

	cache := domains_acme_manager.Cache
	ctx := context.Background()
	for _, entry := range []string{"shop.example.com", "shop.example.com+rsa", "www.here9.com"} {
		if err := cache.Put(ctx, entry, []byte("pem")); err == nil {
			t.Errorf("THE POINT: a certificate for %s, which no row covers, was stored", entry)
		}
		if _, err := os.Stat(filepath.Join(directory, entry)); err == nil {
			t.Errorf("THE POINT: %s is in the cache", entry)
		}
	}
	if err := automatic_take("www.here8.com"); err != nil {
		t.Fatalf("CONTROL: the name was not taken up: %v", err)
	}
	for _, entry := range []string{"www.here8.com", "blog.shop.example.com", "acme_account+key"} {
		if err := cache.Put(ctx, entry, []byte("pem")); err != nil {
			t.Errorf("THE POINT: %s was not stored: %v", entry, err)
		}
	}

	// The authority validating an order for the deleted domain, as a renewal
	// under way makes one: not answered. One for a name taken up is.
	for _, name := range []string{"shop.example.com", "www.here8.com"} {
		automatic_certificate(t, directory, name+"+token", name)
		challenge := automatic_hello(name)
		challenge.SupportedProtos = []string{acme.ALPNProto}
		certificate, err := domains_get_certificate(challenge)
		if name == "shop.example.com" && (err == nil || certificate != nil) {
			t.Error("THE POINT: the authority's validation of a deleted domain was answered")
		}
		if name == "www.here8.com" && (err != nil || certificate == nil) {
			t.Errorf("the authority's validation of a name taken up was not answered: %v", err)
		}
	}
}

// TestDomainAutomaticAPI: mochi.domain.list and get answer automatic as a
// bool, and an administrator's mochi.domain.update(automatic=False) opens a
// domain automatic HTTPS set up to every user's handles, automatic=True
// closing it again; another manager of the domain cannot change it.
func TestDomainAutomaticAPI(t *testing.T) {
	create_handles_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated, automatic) values ('auto.example', 1, 1, 1, 1)")
	thread := domains_names_thread(t)
	bob := &User{UID: "u-bob", Username: "bob@example.com", Role: "user"}
	if slices.Contains(handle_domains(bob), "auto.example") {
		t.Fatal("CONTROL: a domain automatic HTTPS set up offers handles")
	}

	get := sl.NewBuiltin("mochi.domain.get", api_domain_get)
	value, err := api_domain_get(thread, get, sl.Tuple{sl.String("auto.example")}, nil)
	if row, _ := sl_decode(value).(map[string]any); err != nil || row["automatic"] != true {
		t.Errorf("THE POINT: mochi.domain.get answered %v, %v; want automatic true", value, err)
	}
	// mochi.domain.lookup answers the row as get does.
	lookup := sl.NewBuiltin("mochi.domain.lookup", api_domain_lookup)
	value, err = api_domain_lookup(thread, lookup, sl.Tuple{sl.String("auto.example")}, nil)
	if row, _ := sl_decode(value).(map[string]any); err != nil || row["automatic"] != true || row["certificate"] != false || row["https"] == nil {
		t.Errorf("THE POINT: mochi.domain.lookup answered %v, %v; want automatic true, certificate false and https, as get answers", value, err)
	}
	list := sl.NewBuiltin("mochi.domain.list", api_domain_list)
	value, err = api_domain_list(thread, list, nil, nil)
	rows, _ := sl_decode(value).([]any)
	answered := map[string]any{}
	for _, row := range rows {
		r, _ := row.(map[string]any)
		answered[fmt.Sprint(r["domain"])] = r["automatic"]
	}
	if err != nil || answered["auto.example"] != true || answered["example.com"] != false {
		t.Errorf("THE POINT: mochi.domain.list answered automatic %v, %v", answered, err)
	}

	update := sl.NewBuiltin("mochi.domain.update", api_domain_update)
	delegated := create_test_thread(&User{UID: "u-delegate", Username: "delegate@example.com", Role: "user"}, create_internal_app("domainstest"))
	db_open("db/domains.db").exec("insert into delegations (domain, path, owner, created, updated) values ('auto.example', '', 'u-delegate', 1, 1)")
	if _, err := api_domain_update(delegated, update, sl.Tuple{sl.String("auto.example")}, []sl.Tuple{{sl.String("automatic"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if d := domain_get("auto.example"); d == nil || d.Automatic != 1 {
		t.Errorf("THE POINT: a manager who is no administrator opened the domain: %+v", d)
	}
	value, err = api_domain_update(thread, update, sl.Tuple{sl.String("auto.example")}, []sl.Tuple{{sl.String("automatic"), sl.False}})
	if row, _ := sl_decode(value).(map[string]any); err != nil || row["automatic"] != false {
		t.Errorf("THE POINT: opening the domain answered %v, %v", value, err)
	}
	if !slices.Contains(handle_domains(bob), "auto.example") {
		t.Error("THE POINT: the domain opened offers no handles")
	}
	if _, err := api_domain_update(thread, update, sl.Tuple{sl.String("auto.example")}, []sl.Tuple{{sl.String("automatic"), sl.True}}); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(handle_domains(bob), "auto.example") {
		t.Error("THE POINT: the domain closed again offers handles")
	}
}

// TestWebRedirectNotice: while HTTPS is served the log says at startup that
// port 80 answers certificate validation and redirects only, and with no
// domain registered yet, that a visit by address finds nothing there.
func TestWebRedirectNotice(t *testing.T) {
	if notice := web_redirect_notice([]int{80}, false); notice != "" {
		t.Errorf("with no HTTPS: %q", notice)
	}
	if notice := web_redirect_notice([]int{80, 443}, false); !strings.Contains(notice, "no domain is registered") || !strings.Contains(notice, "404") {
		t.Errorf("THE POINT: with no domain registered: %q", notice)
	}
	if notice := web_redirect_notice([]int{443}, false); !strings.Contains(notice, "no domain is registered") {
		t.Errorf("THE POINT: with 443 alone and no domain registered: %q", notice)
	}
	if notice := web_redirect_notice([]int{80, 443}, true); !strings.Contains(notice, "redirects to HTTPS") {
		t.Errorf("with domains registered: %q", notice)
	}
}
