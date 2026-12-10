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
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// automatic_machine is this machine's address in the tests, and
// automatic_elsewhere another machine's.
const (
	automatic_machine   = "203.0.113.5"
	automatic_elsewhere = "198.51.100.9"
)

// create_automatic_test_env stands in for the resolver, the machine's
// interfaces and the clock: a name under here.example.com or duckdns.org
// resolves to this machine, one under hosts.example.com to the loopback
// address the hosts file gives the machine's own name, one under
// nowhere.example.com not at all, and any other elsewhere. Every lookup is
// counted. The window starts empty, and the clock is the test's to move.
func create_automatic_test_env(t *testing.T) (*time.Time, *int) {
	t.Helper()
	create_domains_test_env(t)
	clock := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	lookups := 0
	saved_lookup, saved_interfaces, saved_now := domains_automatic_lookup, domain_interfaces, domains_automatic_now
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
		case strings.HasSuffix(name, ".here.example.com") || strings.HasSuffix(name, ".duckdns.org"):
			return []string{automatic_machine}, nil
		case strings.HasSuffix(name, ".hosts.example.com"):
			return []string{"127.0.1.1"}, nil
		case strings.HasSuffix(name, ".nowhere.example.com"):
			return nil, fmt.Errorf("no such host")
		}
		return []string{automatic_elsewhere}, nil
	}
	domain_interfaces = func() []string { return []string{automatic_machine, "10.0.0.5"} }
	domains_automatic_now = func() time.Time { return clock }
	domains_automatic_lock.Lock()
	saved_names := domains_automatic_names
	domains_automatic_names = map[string]domains_automatic_entry{}
	domains_automatic_lock.Unlock()
	t.Cleanup(func() {
		domains_automatic_lookup, domain_interfaces, domains_automatic_now = saved_lookup, saved_interfaces, saved_now
		domains_automatic_lock.Lock()
		domains_automatic_names = saved_names
		domains_automatic_lock.Unlock()
	})
	return &clock, &lookups
}

// automatic_taken is how many names the window holds.
func automatic_taken() int {
	domains_automatic_lock.Lock()
	defer domains_automatic_lock.Unlock()
	return len(domains_automatic_names)
}

// TestAutomaticHTTPSPolicy: a name with no row is taken up for HTTPS where it
// resolves to an address of this machine, a loopback answer from the hosts
// file standing for the machine's own, a name under a public suffix of the
// private list (a dynamic DNS service) included; one resolving elsewhere or
// not at all, an address, localhost, a name under a local top-level domain or
// none, a public suffix itself and one under a wildcard row are refused, and
// none of those takes a place.
func TestAutomaticHTTPSPolicy(t *testing.T) {
	create_automatic_test_env(t)
	ctx := context.Background()
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.wild.here.example.com', 1, 1, 1)")

	for _, host := range []string{"www.here.example.com", "WWW.Here.Example.COM.", "mail.here.example.com:443", "box.hosts.example.com", "me.duckdns.org"} {
		if err := domains_host_policy(ctx, host); err != nil {
			t.Errorf("THE POINT: %s, resolving to this machine, was refused: %v", host, err)
		}
	}
	if n := automatic_taken(); n != 4 {
		t.Errorf("%d names taken, want 4: one name in two spellings is one", n)
	}
	for _, host := range []string{
		"www.elsewhere.example.com", "www.nowhere.example.com", automatic_machine, "[2001:db8::1]:443", "::1",
		"localhost", "app.localhost", "server", "printer.lan", "box.here.example", "duckdns.org", "co.uk",
		"x.wild.here.example.com", "*.here.example.com", "bad_name.here.example.com", "",
	} {
		if err := domains_host_policy(ctx, host); err == nil {
			t.Errorf("THE POINT: %q was taken up for HTTPS", host)
		}
	}
	if n := automatic_taken(); n != 4 {
		t.Errorf("THE POINT: the names refused took places: %d taken, want 4", n)
	}

	// A registered domain keeps its own rules: one with TLS off is refused
	// however it resolves.
	db_open("db/domains.db").exec("insert into domains (domain, verified, tls, created, updated) values ('off.here.example.com', 1, 0, 1, 1)")
	if err := domains_host_policy(ctx, "off.here.example.com"); err == nil {
		t.Error("a registered domain with TLS off was given a certificate")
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
		if !automatic_could_serve(ctx, fmt.Sprintf("asked%d.here.example.com", i)) {
			t.Fatalf("asked%d.here.example.com could not be served", i)
		}
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: asking whether HTTPS could be served took %d places", n)
	}

	for i := 0; i < domains_automatic_maximum; i++ {
		if err := domains_host_policy(ctx, fmt.Sprintf("site%d.here.example.com", i)); err != nil {
			t.Fatalf("site%d within the window was refused: %v", i, err)
		}
	}
	if err := domains_host_policy(ctx, "site0.here.example.com"); err != nil {
		t.Errorf("THE POINT: a name taken already was refused on its next handshake: %v", err)
	}
	before := *lookups
	if err := domains_host_policy(ctx, "one-more.here.example.com"); err == nil {
		t.Errorf("THE POINT: a name past the %d of the window was taken up", domains_automatic_maximum)
	}
	if automatic_could_serve(ctx, "one-more.here.example.com") {
		t.Error("the redirect would send a name past the window to HTTPS it cannot have")
	}
	if *lookups != before {
		t.Errorf("a name refused by the full window was looked up %d times", *lookups-before)
	}

	*clock = clock.Add(domains_automatic_window - time.Second)
	if err := domains_host_policy(ctx, "one-more.here.example.com"); err == nil {
		t.Error("THE POINT: a name was taken up before the window passed")
	}
	*clock = clock.Add(time.Second)
	if err := domains_host_policy(ctx, "one-more.here.example.com"); err != nil {
		t.Errorf("THE POINT: once the window passed, a new name was refused: %v", err)
	}
}

// TestAutomaticHTTPSRedirect: port 80 sends a name with no row that resolves
// here on to HTTPS, where its first handshake sets it up, taking no place by
// the redirect itself; a name resolving elsewhere is not redirected.
func TestAutomaticHTTPSRedirect(t *testing.T) {
	create_automatic_test_env(t)
	acme_manager(t)
	for host, want := range map[string]string{
		"www.here.example.com":      "https://www.here.example.com/some/path?x=1",
		"www.elsewhere.example.com": "",
	} {
		request := httptest.NewRequest("GET", "/some/path?x=1", nil)
		request.Host = host
		recorder := httptest.NewRecorder()
		web_redirect_https(recorder, request)
		if got := recorder.Header().Get("Location"); got != want {
			t.Errorf("THE POINT: %s on port 80: %d to %q, want %q", host, recorder.Code, got, want)
		}
	}
	if n := automatic_taken(); n != 0 {
		t.Errorf("THE POINT: the redirect took %d places", n)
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
// registered as a verified domain with TLS on once its certificate is
// presented, and not before; an order that fails leaves no row, and refuses
// the name for the rest of its window rather than ordering again at each
// handshake. The authority's TLS-ALPN validation handshake settles nothing.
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

	// The authority validating an order: the challenge's certificate is
	// presented, and the name is not registered on it.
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
	if d == nil || d.Verified != 1 || d.TLS != 1 {
		t.Fatalf("THE POINT: once its certificate was presented the name is %+v, want a verified domain with TLS on", d)
	}
	if !domain_served("www.here.example.com") {
		t.Error("the name registered is not served")
	}
	if _, err := domains_get_certificate(automatic_hello("www.here.example.com")); err != nil {
		t.Errorf("the registered name's next handshake failed: %v", err)
	}

	// The order fails: no row, and no order again within the window.
	if _, err := domains_get_certificate(automatic_hello("shop.here.example.com")); err == nil {
		t.Fatal("CONTROL: an order the authority refused gave a certificate")
	}
	if d := domain_get("shop.here.example.com"); d != nil {
		t.Errorf("THE POINT: a failed order left a row: %+v", d)
	}
	if err := domains_host_policy(context.Background(), "shop.here.example.com"); err == nil || !strings.Contains(err.Error(), "failed") {
		t.Errorf("THE POINT: a name whose order failed is ordered again within the window: %v", err)
	}
	*clock = clock.Add(domains_automatic_window)
	if err := domains_host_policy(context.Background(), "shop.here.example.com"); err != nil {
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
