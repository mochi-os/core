// Mochi server: Domain routing unit tests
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
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// route_list returns all routes for a domain (test helper)
func route_list(domain_name string) []route {
	db := db_open("db/domains.db")
	var routes []route
	db.scans(&routes, "select * from routes where domain=? order by priority desc, length(path) desc", domain_name)
	return routes
}

// create_domains_test_env sets up a test environment for domains testing
func create_domains_test_env(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Create settings database for domains_verification setting
	settings_db := db_open("db/settings.db")
	settings_db.exec("create table if not exists settings (name text primary key, value text not null)")

	// The handle registry answers for names under a wildcard domain.
	users := db_open("db/users.db")
	users.exec("create table if not exists handles (domain text not null, name text not null, user text not null, parent text not null default '', kind text not null default 'handle', created integer not null, primary key (domain, name))")

	// Create domains database
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null, automatic integer not null default 0)")
	domains.exec("create table if not exists refusals (domain text not null primary key, created integer not null)")
	domains.exec("create table if not exists routes (domain text not null, path text not null default '', method text not null default 'app', target text not null, context text not null default '', owner integer not null default 0, priority integer not null default 0, enabled integer not null default 1, created integer not null, updated integer not null, primary key (domain, path), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index if not exists routes_domain on routes(domain)")
	domains.exec("create table if not exists delegations (id integer primary key, domain text not null, path text not null, owner integer not null, created integer not null, updated integer not null, unique(domain, path, owner), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index if not exists delegations_domain on delegations(domain)")
	domains.exec("create index if not exists delegations_owner on delegations(owner)")

}

// Test domains_init creates tables
func TestDomainsInit(t *testing.T) {
	create_domains_test_env(t)

	db := db_open("db/domains.db")

	// Check domains table exists
	exists, err := db.exists("select name from sqlite_master where type='table' and name='domains'")
	if err != nil {
		t.Fatalf("exists query failed: %v", err)
	}
	if !exists {
		t.Error("domains table should exist")
	}

	// Check routes table exists
	exists, err = db.exists("select name from sqlite_master where type='table' and name='routes'")
	if err != nil {
		t.Fatalf("exists query failed: %v", err)
	}
	if !exists {
		t.Error("routes table should exist")
	}

	// Check routes_domain index exists
	exists, err = db.exists("select name from sqlite_master where type='index' and name='routes_domain'")
	if err != nil {
		t.Fatalf("exists query failed: %v", err)
	}
	if !exists {
		t.Error("routes_domain index should exist")
	}
}

// Test domain_register creates a new domain
func TestDomainRegister(t *testing.T) {
	create_domains_test_env(t)

	d, err := domain_register("example.com")
	if err != nil {
		t.Fatalf("domain_register failed: %v", err)
	}

	if d.Domain != "example.com" {
		t.Errorf("Domain = %q, want 'example.com'", d.Domain)
	}
	if d.Verified != 0 {
		t.Errorf("Verified = %d, want 0", d.Verified)
	}
	if d.TLS != 1 {
		t.Errorf("TLS = %d, want 1", d.TLS)
	}
	if d.Token == "" {
		t.Error("Token should be generated")
	}
	if d.Created == 0 {
		t.Error("Created should be set")
	}
}

// Test domain_register fails for duplicate domain
func TestDomainRegisterDuplicate(t *testing.T) {
	create_domains_test_env(t)

	_, err := domain_register("example.com")
	if err != nil {
		t.Fatalf("first domain_register failed: %v", err)
	}

	_, err = domain_register("example.com")
	if err == nil {
		t.Error("duplicate domain_register should fail")
	}
}

// Test domain_get retrieves a domain
func TestDomainGet(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	d := domain_get("example.com")
	if d == nil {
		t.Fatal("domain_get should return a domain")
	}
	if d.Domain != "example.com" {
		t.Errorf("Domain = %q, want 'example.com'", d.Domain)
	}

	// Non-existent domain
	d = domain_get("nonexistent.com")
	if d != nil {
		t.Error("domain_get for nonexistent domain should return nil")
	}
}

// Test domain_list returns all domains
func TestDomainList(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_register("test.com")
	domain_register("other.com")

	// List all
	domains := domain_list()
	if len(domains) != 3 {
		t.Errorf("domain_list() returned %d domains, want 3", len(domains))
	}
}

// TestDomainListAdministratorsOnly: mochi.domain.list answers every domain to
// an administrator, and refuses anyone else as register and delete do,
// whatever permission the app holds.
func TestDomainListAdministratorsOnly(t *testing.T) {
	create_domains_test_env(t)
	domain_register("example.com")
	list := sl.NewBuiltin("mochi.domain.list", api_domain_list)
	user := create_test_thread(&User{UID: "u-bob", Username: "bob@example.com", Role: "user"}, create_internal_app("domainstest"))
	if value, err := api_domain_list(user, list, nil, nil); err == nil || !strings.Contains(err.Error(), "not administrator") {
		t.Errorf("THE POINT: a user who is no administrator was answered %v, %v", value, err)
	}
	value, err := api_domain_list(domains_names_thread(t), list, nil, nil)
	if rows, _ := sl_decode(value).([]any); err != nil || len(rows) != 1 {
		t.Errorf("an administrator was answered %v, %v", value, err)
	}
}

// Test domain_update modifies a domain
func TestDomainUpdate(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	err := domain_update("example.com", map[string]any{
		"verified": 1,
		"tls":      0,
	})
	if err != nil {
		t.Fatalf("domain_update failed: %v", err)
	}

	d := domain_get("example.com")
	if d.Verified != 1 {
		t.Errorf("Verified = %d, want 1", d.Verified)
	}
	if d.TLS != 0 {
		t.Errorf("TLS = %d, want 0", d.TLS)
	}
}

// Test domain_delete removes a domain
func TestDomainDelete(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	err := domain_delete("example.com")
	if err != nil {
		t.Fatalf("domain_delete failed: %v", err)
	}

	d := domain_get("example.com")
	if d != nil {
		t.Error("domain should be deleted")
	}

	// Its delegations go with it: the same name registered again has no
	// delegate the deleted one had.
	domain_register("example.org")
	if _, err := delegation_create("example.org", "", "u-delegate"); err != nil {
		t.Fatal(err)
	}
	if !delegation_check("example.org", "/anything", "u-delegate") {
		t.Fatal("CONTROL: the delegation does not hold before the delete")
	}
	if err := domain_delete("example.org"); err != nil {
		t.Fatal(err)
	}
	domain_register("example.org")
	if delegation_check("example.org", "/anything", "u-delegate") {
		t.Error("THE POINT: a delegate of a deleted domain manages the name registered again")
	}
}

// TestDomainDeleteBySpelling: mochi.domain.delete deleted by the caller's
// spelling while it recorded the refusal under the normalised name, so a
// spelling other than the stored one - another case, a trailing dot - deleted
// nothing and answered True. The stored row goes now, with its routes, and a
// row stored in another case before names were normalised too; a name with no
// row is answered not found, with no refusal recorded.
func TestDomainDeleteBySpelling(t *testing.T) {
	create_domains_test_env(t)
	thread := domains_names_thread(t)
	remove := sl.NewBuiltin("mochi.domain.delete", api_domain_delete)
	domains := db_open("db/domains.db")
	for _, c := range []struct{ stored, spelling string }{
		{"example.com", "Example.COM"}, {"example.com", "example.com."}, {"example.com", " EXAMPLE.com. "},
		{"Legacy.Example", "legacy.example"},
	} {
		domains.exec("insert into domains (domain, verified, token, tls, created, updated) values (?, 1, 'token', 1, 1, 1)", c.stored)
		domains.exec("insert into routes (domain, path, method, target, created, updated) values (?, '/blog', 'app', 'blog', 1, 1)", c.stored)
		value, err := api_domain_delete(thread, remove, sl.Tuple{sl.String(c.spelling)}, nil)
		if err != nil || value != sl.True {
			t.Errorf("deleting %q answered %v, %v", c.spelling, value, err)
		}
		if remaining, _ := domains.exists("select 1 from domains where domain=?", c.stored); remaining {
			t.Errorf("THE POINT: deleting %q left the domain stored as %q", c.spelling, c.stored)
		}
		if remaining, _ := domains.exists("select 1 from routes where domain=?", c.stored); remaining {
			t.Errorf("THE POINT: deleting %q left the routes of the domain stored as %q", c.spelling, c.stored)
		}
		domains.exec("delete from domains where domain=?", c.stored)
	}

	domains.exec("delete from refusals")
	if value, err := api_domain_delete(thread, remove, sl.Tuple{sl.String("Missing.Example.")}, nil); err != nil || value != sl.False {
		t.Errorf("deleting a domain with no row answered %v, %v; want False with no error, so a cleanup of an absent name goes on", value, err)
	}
	if refused, _ := domains.exists("select 1 from refusals"); refused {
		t.Error("deleting a domain with no row recorded a refusal")
	}
	if err := domain_delete("missing.example"); err == nil || err.Error() != "domain not found" {
		t.Errorf("domain_delete of a domain with no row answered %v; want domain not found", err)
	}
}

// Test domain_lookup with exact match
func TestDomainLookupExact(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	d := domain_lookup("example.com")
	if d == nil {
		t.Fatal("domain_lookup should find exact match")
	}
	if d.Domain != "example.com" {
		t.Errorf("Domain = %q, want 'example.com'", d.Domain)
	}
}

// Test domain_lookup with wildcard match
func TestDomainLookupWildcard(t *testing.T) {
	create_domains_test_env(t)

	domain_register("*.example.com")

	// Subdomain should match wildcard
	d := domain_lookup("blog.example.com")
	if d == nil {
		t.Fatal("domain_lookup should match wildcard")
	}
	if d.Domain != "*.example.com" {
		t.Errorf("Domain = %q, want '*.example.com'", d.Domain)
	}

	// Different domain should not match
	d = domain_lookup("other.com")
	if d != nil {
		t.Error("domain_lookup should not match different domain")
	}
}

// TestDomainHostPolicyWildcard: a name that only a wildcard row matches gets no
// certificate on demand, while an exactly registered domain still does.
func TestDomainHostPolicyWildcard(t *testing.T) {
	create_domains_test_env(t)

	route_normalise_domain(t, "*.example.com")
	route_normalise_domain(t, "example.org")

	if err := domains_host_policy(context.Background(), "blog.example.com"); err == nil {
		t.Error("domains_host_policy should refuse a name matched only by a wildcard row")
	}
	if err := domains_host_policy(context.Background(), "example.org"); err != nil {
		t.Errorf("domains_host_policy should allow an exactly registered domain: %v", err)
	}

	// An answerer - the handle registry, an engine, the routed app - claims a
	// name under the wildcard, and that name alone gets a certificate.
	saved := certificate_answerers
	t.Cleanup(func() { certificate_answerers = saved })
	certificate_answer(func(host string) bool { return host == "rooms.example.com" })
	if err := domains_host_policy(context.Background(), "rooms.example.com"); err != nil {
		t.Errorf("an answered name under a wildcard should be allowed: %v", err)
	}
	if err := domains_host_policy(context.Background(), "blog.example.com"); err == nil {
		t.Error("an unanswered name under a wildcard is still refused")
	}
}

// demand_test_env is the handles' test environment with the wildcard rows
// *.here.com and *.there.org, under which names beginning with one of the
// words given are answered, and a manager whose certificate cache, which it
// returns, is a directory of the test's own; no place is held and no refusal
// told.
func demand_test_env(t *testing.T, answered ...string) autocert.DirCache {
	t.Helper()
	create_handles_test_env(t)
	route_normalise_domain(t, "*.here.com")
	route_normalise_domain(t, "*.there.org")
	saved := certificate_answerers
	manager := domains_acme_manager
	t.Cleanup(func() {
		certificate_answerers = saved
		domains_acme_manager = manager
		demand_reset()
	})
	demand_reset()
	certificate_answer(func(host string) bool {
		for _, word := range answered {
			if strings.HasPrefix(host, word+".") {
				return true
			}
		}
		return false
	})
	cache := autocert.DirCache(t.TempDir())
	domains_acme_manager = &autocert.Manager{Cache: cache}
	return cache
}

// demand_reset gives back every place for an order on demand and forgets the
// refusals told.
func demand_reset() {
	domains_demand_lock.Lock()
	domains_demand_orders = map[string]chan struct{}{}
	domains_demand_told = map[string]time.Time{}
	domains_demand_lock.Unlock()
	domains_held.Lock()
	domains_held.until = map[string]time.Time{}
	domains_held.Unlock()
	certificates_forget()
}

// certificates_forget has the record of certificates issued read again, after
// a test has written its table itself.
func certificates_forget() {
	certificates_known.Lock()
	defer certificates_known.Unlock()
	certificates_known.database = nil
}

// demand_holding says whether a name holds a place for an order on demand.
func demand_holding(name string) bool {
	domains_demand_lock.Lock()
	defer domains_demand_lock.Unlock()
	_, holding := domains_demand_orders[name]
	return holding
}

// demand_issue records count certificates issued at a time, for names under
// a registered domain.
func demand_issue(site string, count int, issued int64) {
	for i := range count {
		networks_database().exec("insert into certificates (host, issued) values (?, ?)", fmt.Sprintf("h%d-%d.%s", issued, i, site), issued)
	}
	certificates_forget()
}

// demand_certificate_rsa writes an RSA certificate for name into a
// certificate cache's directory under entry, as autocert stores one.
func demand_certificate_rsa(t *testing.T, directory string, entry string, name string) {
	t.Helper()
	demand_certificate_write(t, directory, entry, demand_certificate(t, name, "rsa", time.Now().Add(-time.Hour), time.Now().Add(365*24*time.Hour)))
}

// demand_certificate makes a certificate for name as autocert stores one, its
// key of kind "rsa" or "ecdsa", valid from before until after.
func demand_certificate(t *testing.T, name string, kind string, before time.Time, after time.Time) []byte {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    before,
		NotAfter:     after,
	}
	var block *pem.Block
	var der []byte
	if kind == "rsa" {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		if der, err = x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key); err != nil {
			t.Fatal(err)
		}
		block = &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}
	} else {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if der, err = x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key); err != nil {
			t.Fatal(err)
		}
		private, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		block = &pem.Block{Type: "EC PRIVATE KEY", Bytes: private}
	}
	data := pem.EncodeToMemory(block)
	return append(data, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
}

// demand_certificate_write writes a certificate into a certificate cache's
// directory under entry.
func demand_certificate_write(t *testing.T, directory string, entry string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(directory, entry), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestDomainHostPolicyDemand: names asked for on demand under a wildcard row
// stop at certificates_demand of their registered domain's certificates in
// the week, while a name already holding a certificate of either kind, one
// registered by hand and one under another registered domain are still
// served.
func TestDomainHostPolicyDemand(t *testing.T) {
	cache := demand_test_env(t, "new", "held", "rsa")
	ctx := context.Background()
	route_normalise_domain(t, "shop.here.com")
	demand_certificate_write(t, string(cache), "held.here.com", demand_certificate(t, "held.here.com", "ecdsa", time.Now().Add(-time.Hour), time.Now().Add(80*24*time.Hour)))
	demand_certificate_rsa(t, string(cache), "rsa.here.com+rsa", "rsa.here.com")
	for i := 1; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	if err := domains_host_policy(ctx, "new.here.com"); err != nil {
		t.Fatalf("CONTROL: an answered name with %d of the registered domain's certificates issued was refused: %v", certificates_demand-1, err)
	}

	certificates_record("last.here.com")
	certificates_record("other.there.org")
	for range 2 {
		if err := domains_host_policy(ctx, "new.here.com"); err == nil {
			t.Errorf("THE POINT: an answered name with %d of the registered domain's certificates issued was given one", certificates_demand)
		}
	}
	if err := domains_host_policy(ctx, "held.here.com"); err != nil {
		t.Errorf("THE POINT (held): a name already holding a certificate was refused: %v", err)
	}
	// An RSA-only client's handshake, served the RSA certificate the name
	// holds.
	hello := &tls.ClientHelloInfo{
		ServerName:       "rsa.here.com",
		SignatureSchemes: []tls.SignatureScheme{tls.PKCS1WithSHA256},
		CipherSuites:     []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
		SupportedProtos:  []string{"h2", "http/1.1"},
	}
	if certificate, err := domains_get_certificate(hello); err != nil || certificate == nil {
		t.Errorf("THE POINT (held RSA): a name holding an RSA certificate was not served it: %v", err)
	}
	if err := domains_host_policy(ctx, "shop.here.com"); err != nil {
		t.Errorf("a name registered by hand under the same registered domain was refused: %v", err)
	}
	if err := domains_host_policy(ctx, "new.there.org"); err != nil {
		t.Errorf("THE POINT (registered domain): a name under another registered domain was refused: %v", err)
	}
}

// TestCertificateCacheCountsEitherKind: a certificate first issued as RSA is
// counted, under its name's registered domain, and one issued as ECDSA for
// the same name after it is not, the authority counting it as a renewal.
func TestCertificateCacheCountsEitherKind(t *testing.T) {
	demand_test_env(t)
	cache := domains_cache{autocert.DirCache(t.TempDir())}
	ctx := context.Background()
	put := func(name string) {
		if err := cache.Put(ctx, name, []byte("pem")); err != nil {
			t.Fatal(err)
		}
	}
	put("carol.here.com+rsa")
	if n := certificates_recent(); n != 1 {
		t.Errorf("THE POINT (RSA): a certificate first issued as RSA counted %d times, want once", n)
	}
	if n := certificates_spent("here.com"); n != 1 {
		t.Errorf("THE POINT (its name): the RSA certificate spent %d of its registered domain's allowance, want 1", n)
	}
	put("carol.here.com")
	if n := certificates_recent(); n != 1 {
		t.Errorf("THE POINT (renewal): an ECDSA certificate after an RSA one for the same name counted: %d, want 1", n)
	}
}

// TestDomainHostPolicyDemandBucket: the allowance is spent as the authority
// keeps it, each certificate coming back certificates_interval after the one
// before, a part counting whole, and what the week before spent kept while
// the week's issuances hold it.
func TestDomainHostPolicyDemandBucket(t *testing.T) {
	demand_test_env(t, "new")
	ctx := context.Background()
	interval := int64(certificates_interval / time.Second)
	week := int64(certificates_window / time.Second)
	now := time.Now().Unix()
	refused := func() bool {
		return domains_host_policy(ctx, "new.here.com") != nil
	}
	forget := func() {
		networks_database().exec("delete from certificates")
		certificates_forget()
	}

	demand_issue("here.com", certificates_demand, now)
	if !refused() {
		t.Fatalf("CONTROL: an answered name with %d certificates issued now was given one", certificates_demand)
	}
	forget()
	// Six days on, the week's count still holds all of them, and the
	// authority has given every one back.
	demand_issue("here.com", certificates_demand, now-6*24*3600)
	if refused() {
		t.Errorf("THE POINT (bucket): an answered name was refused with %d certificates issued six days ago", certificates_demand)
	}
	forget()
	demand_issue("here.com", certificates_demand, now-interval-60)
	if refused() {
		t.Errorf("CONTROL: an answered name was refused with %d certificates issued one interval and a minute ago", certificates_demand)
	}
	forget()
	demand_issue("here.com", certificates_demand, now-interval+60)
	if !refused() {
		t.Errorf("THE POINT (round up): an answered name was given one with %d certificates issued a minute short of one interval ago, a part of one back", certificates_demand)
	}
	forget()
	// The week before's burst, held spent by one issued every interval
	// through the week: the authority has given back as many as it took.
	demand_issue("here.com", certificates_demand, now-week-3600)
	for k := int64(1); k <= certificates_limit; k++ {
		demand_issue("here.com", 1, now-week+k*interval-60)
	}
	if !refused() {
		t.Errorf("THE POINT (the week before): an answered name was given one while the week before's %d certificates are still spent", certificates_demand)
	}
}

// TestDomainHostPolicyDemandHandle: a handle's host under an exact row,
// certified through its base row, stops at certificates_demand as a name
// under a wildcard does, while the row's own name is served.
func TestDomainHostPolicyDemandHandle(t *testing.T) {
	demand_test_env(t)
	ctx := context.Background()
	alice := user_by_uid("u-alice")
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if d := domain_certified("alice.example.com"); d == nil || d.Domain != "example.com" {
		t.Fatalf("CONTROL: the handle's host certified under %v, want its base row", d)
	}
	for i := 1; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.example.com", i))
	}
	if err := domains_host_policy(ctx, "alice.example.com"); err != nil {
		t.Fatalf("CONTROL: the handle's host with %d of the registered domain's certificates issued was refused: %v", certificates_demand-1, err)
	}
	certificates_record("last.example.com")
	if err := domains_host_policy(ctx, "alice.example.com"); err == nil {
		t.Errorf("THE POINT: the handle's host under an exact row with %d of the registered domain's certificates issued was given one", certificates_demand)
	}
	if err := domains_host_policy(ctx, "example.com"); err != nil {
		t.Errorf("the row's own name was refused: %v", err)
	}
}

// TestDomainHostPolicyDemandOrders: an order under way holds its place, so
// with one short of certificates_demand issued and an order under way for
// another name, a third name's handshake is refused, and the place is given
// back when the order's handshake ends.
func TestDomainHostPolicyDemandOrders(t *testing.T) {
	cache := demand_test_env(t, "first", "third")
	ctx := context.Background()
	// An authority that answers nothing until the test lets it, then refuses
	// as one the client does not retry: the first name's order is under way
	// until then.
	hold := make(chan struct{})
	var once sync.Once
	let := func() { once.Do(func() { close(hold) }) }
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hold:
		case <-r.Context().Done():
		}
		http.Error(w, "refused", http.StatusBadRequest)
	}))
	t.Cleanup(authority.Close)
	t.Cleanup(let)
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      cache,
		Client:     &acme.Client{DirectoryURL: authority.URL},
	}
	for i := 1; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	if err := domains_host_policy(ctx, "third.here.com"); err != nil {
		t.Fatalf("CONTROL: an answered name with %d of the registered domain's certificates issued was refused: %v", certificates_demand-1, err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := domains_get_certificate(automatic_hello("first.here.com"))
		done <- err
	}()
	deadline := time.Now().Add(30 * time.Second)
	for !demand_holding("first.here.com") {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the first name's handshake took no place for its order")
		}
		time.Sleep(time.Millisecond)
	}
	// Refused at once; a handshake let through would wait on the authority
	// with the first.
	third := make(chan error, 1)
	go func() {
		_, err := domains_get_certificate(automatic_hello("third.here.com"))
		third <- err
	}()
	select {
	case err := <-third:
		var refusal *domains_spent
		if !errors.As(err, &refusal) {
			t.Errorf("THE POINT: with %d issued and an order under way for another name, a third name's handshake was not refused as spent: %v", certificates_demand-1, err)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("THE POINT: with %d issued and an order under way for another name, a third name's handshake went on to order", certificates_demand-1)
		defer func() { <-third }()
	}

	let()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("CONTROL: an order the authority refused gave a certificate")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("CONTROL: the first name's handshake did not end once the authority answered")
	}
	if demand_holding("first.here.com") {
		t.Error("THE POINT (given back): the first name still holds its place once its handshake ended")
	}
	if err := domains_host_policy(ctx, "third.here.com"); err != nil {
		t.Errorf("THE POINT (given back): the third name was refused once the other order ended: %v", err)
	}
}

// TestDomainHostPolicyDemandTold: a handshake refused because the allowance on
// demand is spent is told once an hour for each registered domain, with the
// figure spent there; a check of whether a certificate could be had, as port
// 80's redirect makes for anyone, tells nothing.
func TestDomainHostPolicyDemandTold(t *testing.T) {
	demand_test_env(t, "new")
	for i := 0; i <= certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	for i := 0; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.there.org", i))
	}
	captured := log_captured(t)
	told := func(site string) []string {
		var lines []string
		for _, line := range captured.copied() {
			if strings.Contains(line, "under "+site+" are refused") {
				lines = append(lines, line)
			}
		}
		return lines
	}

	if web_https_serves("new.here.com") {
		t.Fatal("CONTROL: port 80 would redirect a name whose allowance is spent")
	}
	if lines := told("here.com"); len(lines) != 0 {
		t.Errorf("THE POINT (port 80): a check whether a certificate could be had told the owner: %q", lines)
	}

	for range 2 {
		if _, err := domains_get_certificate(automatic_hello("new.here.com")); err == nil {
			t.Fatal("CONTROL: a handshake was given a certificate with the allowance spent")
		}
	}
	if _, err := domains_get_certificate(automatic_hello("new.there.org")); err == nil {
		t.Fatal("CONTROL: a handshake was given a certificate with the allowance spent")
	}
	here := told("here.com")
	if len(here) != 1 {
		t.Errorf("THE POINT (once): two refusals under one registered domain were told %d times, want once", len(here))
	}
	if len(here) > 0 && !strings.Contains(here[0], fmt.Sprintf("%d of the %d", certificates_demand+1, certificates_limit)) {
		t.Errorf("THE POINT (figure): the refusal told %q, want the %d spent", here[0], certificates_demand+1)
	}
	if there := told("there.org"); len(there) != 1 {
		t.Errorf("THE POINT (each registered domain): a refusal under another registered domain was told %d times, want once", len(there))
	}
}

// TestDomainDemandStaleCertificate: a name whose certificate in the cache
// has expired is not taken as holding one: one issued before the authority's
// renewal window stops at the allowance and, once ordered, is counted, while
// one issued within it is ordered as the renewal the authority takes it for,
// and the certificate that replaces it is not counted, the earlier one being
// recorded first as the record kept none of those issued before it kept them
// all.
func TestDomainDemandStaleCertificate(t *testing.T) {
	cache := demand_test_env(t, "stale", "recent", "live")
	ctx := context.Background()
	day := 24 * time.Hour
	now := time.Now()
	demand_certificate_write(t, string(cache), "stale.here.com", demand_certificate(t, "stale.here.com", "ecdsa", now.Add(-150*day), now.Add(-60*day)))
	demand_certificate_write(t, string(cache), "recent.here.com", demand_certificate(t, "recent.here.com", "ecdsa", now.Add(-100*day), now.Add(-10*day)))
	demand_certificate_write(t, string(cache), "live.here.com", demand_certificate(t, "live.here.com", "ecdsa", now.Add(-10*day), now.Add(80*day)))
	for i := 0; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	if err := domains_host_policy(ctx, "live.here.com"); err != nil {
		t.Fatalf("CONTROL: a name holding a live certificate was refused with the allowance spent: %v", err)
	}
	if err := domains_host_policy(ctx, "stale.here.com"); err == nil {
		t.Errorf("THE POINT (expired): a name whose certificate expired, issued before the renewal window, was taken as holding one and ordered outside the cap")
	}
	if err := domains_host_policy(ctx, "recent.here.com"); err != nil {
		t.Errorf("THE POINT (renewal): a name whose expired certificate was issued within the renewal window was refused an order the authority takes for a renewal: %v", err)
	}

	stored := domains_cache{cache}
	if err := stored.Put(ctx, "recent.here.com", demand_certificate(t, "recent.here.com", "ecdsa", now, now.Add(90*day))); err != nil {
		t.Fatal(err)
	}
	if n := certificates_spent("here.com"); n != certificates_demand {
		t.Errorf("THE POINT (earlier first): the renewal of a certificate issued before the record kept every one spent the allowance: %d spent, want %d", n, certificates_demand)
	}
	if err := stored.Put(ctx, "stale.here.com", demand_certificate(t, "stale.here.com", "ecdsa", now, now.Add(90*day))); err != nil {
		t.Fatal(err)
	}
	if n := certificates_spent("here.com"); n != certificates_demand+1 {
		t.Errorf("THE POINT (counted): a certificate replacing an expired one issued before the renewal window was not counted: %d spent, want %d", n, certificates_demand+1)
	}
}

// TestCertificatesRenewalWindow: a certificate counts against the allowance
// unless one was issued for the same host within certificates_renewal before
// it, as the authority decides, and the record answers whether an order now
// would be a renewal.
func TestCertificatesRenewalWindow(t *testing.T) {
	demand_test_env(t)
	day := int64(24 * 3600)
	certificates_note("near.here.com", now()-100*day)
	certificates_note("near.here.com", now())
	certificates_note("far.there.org", now()-130*day)
	certificates_note("far.there.org", now())
	if n := certificates_spent("here.com"); n != 0 {
		t.Errorf("THE POINT (renewal): a certificate for a host issued one 100 days before spent %d of the allowance, want none", n)
	}
	if n := certificates_spent("there.org"); n != 1 {
		t.Errorf("THE POINT (new): a certificate for a host last issued one 130 days before spent %d of the allowance, want 1", n)
	}
	if !certificates_renewing("near.here.com") || certificates_renewing("other.here.com") {
		t.Errorf("THE POINT (renewing): an order now for a host the record holds one for, and for one it holds none for, answered %v and %v", certificates_renewing("near.here.com"), certificates_renewing("other.here.com"))
	}
}

// TestCertificateCacheCountsRefused: a certificate the authority has issued is
// counted though the cache then refuses to store it, its name no longer
// served: the authority counted it when it issued it.
func TestCertificateCacheCountsRefused(t *testing.T) {
	demand_test_env(t)
	cache := domains_cache{autocert.DirCache(t.TempDir())}
	now := time.Now()
	if err := cache.Put(context.Background(), "gone.nowhere.net", demand_certificate(t, "gone.nowhere.net", "ecdsa", now, now.Add(90*24*time.Hour))); err == nil {
		t.Fatal("CONTROL: a certificate for a name no row covers was stored")
	}
	if n := certificates_spent("nowhere.net"); n != 1 {
		t.Errorf("THE POINT: a certificate issued for a name gone during its order spent %d of the allowance here, want 1", n)
	}
}

// TestDomainDemandOrderAtATime: a name has one order at a time. A handshake
// for it while one is under way waits for that order's handshake to end, then
// goes on without a place where the order brought a certificate, its own
// order being the renewal of it, and takes the place where it did not.
func TestDomainDemandOrderAtATime(t *testing.T) {
	cache := demand_test_env(t, "pair", "lone")
	ctx := context.Background()
	now := time.Now()
	for _, name := range []string{"pair.here.com", "lone.here.com"} {
		release, err := domains_demand_reserve(ctx, name)
		if err != nil || !demand_holding(name) {
			t.Fatalf("CONTROL: the first handshake for %s took no place: %v", name, err)
		}
		second := make(chan error, 1)
		var other func()
		go func() {
			r, err := domains_demand_reserve(ctx, name)
			other = r
			second <- err
		}()
		select {
		case <-second:
			t.Errorf("THE POINT (one at a time): a second handshake for %s went on while its first order was under way", name)
			if other != nil {
				other()
			}
			release()
			continue
		case <-time.After(300 * time.Millisecond):
		}
		if name == "pair.here.com" {
			demand_certificate_write(t, string(cache), name, demand_certificate(t, name, "ecdsa", now.Add(-time.Minute), now.Add(90*24*time.Hour)))
		}
		release()
		select {
		case err := <-second:
			if err != nil {
				t.Fatalf("the second handshake for %s was refused: %v", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("the second handshake for %s did not go on once the first order's ended", name)
		}
		if held := demand_holding(name); held != (name == "lone.here.com") {
			t.Errorf("THE POINT (after): the second handshake for %s holds a place: %v", name, held)
		}
		other()
	}
}

// TestCertificatesReadOnce: the record of certificates issued is read once
// and again only after a certificate is noted, so a check made for every
// anonymous request does not scan it each time.
func TestCertificatesReadOnce(t *testing.T) {
	demand_test_env(t)
	for i := 0; i < 3; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	if n := certificates_spent("here.com"); n != 3 {
		t.Fatalf("CONTROL: three certificates issued spent %d", n)
	}
	networks_database().exec("delete from certificates")
	if n := certificates_spent("here.com"); n != 3 {
		t.Errorf("THE POINT (read once): the record was read again for a figure already read: %d spent, want 3", n)
	}
	certificates_record("last.here.com")
	if n := certificates_spent("here.com"); n != 1 {
		t.Errorf("THE POINT (noted): the record was not read again after a certificate was noted: %d spent, want 1", n)
	}
}

// TestDomainDemandHeldRemembered: a name found holding a certificate the
// manager serves is remembered, so later handshakes read no file, until its
// domain is deleted and its certificates removed with it.
func TestDomainDemandHeldRemembered(t *testing.T) {
	cache := demand_test_env(t, "kept")
	domains_acme_manager.Cache = domains_cache{cache}
	ctx := context.Background()
	now := time.Now()
	data := demand_certificate(t, "kept.there.org", "ecdsa", now.Add(-time.Minute), now.Add(90*24*time.Hour))
	demand_certificate_write(t, string(cache), "kept.there.org", data)
	if !domains_demand_renewal(ctx, "kept.there.org") {
		t.Fatal("CONTROL: a name holding a live certificate was not taken as holding one")
	}
	if err := os.Remove(filepath.Join(string(cache), "kept.there.org")); err != nil {
		t.Fatal(err)
	}
	if !domains_demand_renewal(ctx, "kept.there.org") {
		t.Error("THE POINT (remembered): a name found holding a certificate was read from the cache again")
	}
	demand_certificate_write(t, string(cache), "kept.there.org", data)
	if err := domain_delete("*.there.org"); err != nil {
		t.Fatal(err)
	}
	if domains_demand_renewal(ctx, "kept.there.org") {
		t.Error("THE POINT (forgotten): a name whose domain was deleted, its certificate removed, is still taken as holding one")
	}
}

// TestDomainDemandCapDefaultAuthority: the cap on names asked for on demand,
// and the record of certificates issued, are kept for the default authority
// alone: another keeps limits of its own.
func TestDomainDemandCapDefaultAuthority(t *testing.T) {
	demand_test_env(t, "new")
	ctx := context.Background()
	for i := 0; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	if err := domains_host_policy(ctx, "new.here.com"); err == nil {
		t.Fatal("CONTROL: an answered name was given a certificate with the allowance spent")
	}
	original := domains_acme_directory_override
	domains_acme_directory_override = "https://acme.example/directory"
	t.Cleanup(func() { domains_acme_directory_override = original })
	if err := domains_host_policy(ctx, "new.here.com"); err != nil {
		t.Errorf("THE POINT (authority): another authority's order was held to the default authority's allowance: %v", err)
	}
	now := time.Now()
	cache := domains_cache{autocert.DirCache(t.TempDir())}
	if err := cache.Put(ctx, "new.here.com", demand_certificate(t, "new.here.com", "ecdsa", now, now.Add(90*24*time.Hour))); err != nil {
		t.Fatal(err)
	}
	row, _ := networks_database().row("select count(*) as n from certificates")
	if n := row_int(row, "n"); n != certificates_demand {
		t.Errorf("THE POINT (record): another authority's certificate was recorded against the default authority's allowance: %d rows, want %d", n, certificates_demand)
	}
}

// TestDomainDemandCapDefaultNamed: the default authority's own directory
// named in [web] acme is the default authority, in any spelling: its
// allowance is held to the cap, and its certificates and account are kept
// where they are kept with none named. Another authority's stays its own.
func TestDomainDemandCapDefaultNamed(t *testing.T) {
	demand_test_env(t, "new")
	ctx := context.Background()
	for i := 0; i < certificates_demand; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	for _, named := range []string{autocert.DefaultACMEDirectory, "https://ACME-V02.api.letsencrypt.org/directory/", "https://acme-v02.api.letsencrypt.org:443/directory"} {
		ini_acme_for_test(t, named)
		if directory := domains_acme_directory(); directory != "" {
			t.Errorf("THE POINT (named): %q is read as another authority, %q", named, directory)
		}
		if err := domains_host_policy(ctx, "new.here.com"); err == nil {
			t.Errorf("THE POINT (cap): with %q named the default authority's spent allowance was passed", named)
		}
		if got := domains_certificates(); got != domains_certificates_base() {
			t.Errorf("THE POINT (cache): with %q named certificates are kept in %q, not the default authority's %q", named, got, domains_certificates_base())
		}
	}
	ini_acme_for_test(t, "https://acme-staging-v02.api.letsencrypt.org/directory")
	if domains_acme_directory() == "" || domains_capped() {
		t.Error("CONTROL: the staging authority was read as the default one")
	}
}

// TestCertificatesRecordWriteFails: a write of the record that fails is
// logged, not raised, the cache's Put reaching it on the manager's renewal
// goroutine, where nothing recovers.
func TestCertificatesRecordWriteFails(t *testing.T) {
	demand_test_env(t)
	networks_database().exec("drop table certificates") // schema-ok: the test breaks the table so the record's write fails
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("THE POINT: a failed write of the record panicked: %v", r)
		}
	}()
	certificates_record("lost.here.com")
}

// TestCertificatesPruned: a certificate issued too long ago to say anything
// of the allowance (certificates_kept) is forgotten as another is recorded.
func TestCertificatesPruned(t *testing.T) {
	demand_test_env(t)
	networks_database().exec("insert into certificates (host, issued) values ('old.here.com', ?)", now()-int64(certificates_kept/time.Second)-3600)
	networks_database().exec("insert into certificates (host, issued) values ('kept.here.com', ?)", now()-int64(certificates_kept/time.Second)+3600)
	certificates_record("new.here.com")
	if row, _ := networks_database().row("select count(*) as n from certificates where host='old.here.com'"); row_int(row, "n") != 0 {
		t.Error("THE POINT: a certificate issued before anything reads the record was kept")
	}
	if row, _ := networks_database().row("select count(*) as n from certificates where host='kept.here.com'"); row_int(row, "n") != 1 {
		t.Error("CONTROL: a certificate the record can still read was forgotten")
	}
}

// TestCertificatesRecentPerRegisteredDomain: the Status page's figure is the
// most certificates counted under one registered domain in the week, the
// figure the authority's per-domain limit is set against.
func TestCertificatesRecentPerRegisteredDomain(t *testing.T) {
	demand_test_env(t)
	for i := 0; i < 3; i++ {
		certificates_record(fmt.Sprintf("h%d.here.com", i))
	}
	for i := 0; i < 2; i++ {
		certificates_record(fmt.Sprintf("h%d.there.org", i))
	}
	if n := certificates_recent(); n != 3 {
		t.Errorf("THE POINT: the week's figure under the busiest registered domain = %d, want 3", n)
	}
}

// Test domain_lookup prefers exact match over wildcard
func TestDomainLookupExactOverWildcard(t *testing.T) {
	create_domains_test_env(t)

	domain_register("*.example.com")
	domain_register("blog.example.com")

	d := domain_lookup("blog.example.com")
	if d == nil {
		t.Fatal("domain_lookup should find domain")
	}
	if d.Domain != "blog.example.com" {
		t.Errorf("Domain = %q, want 'blog.example.com' (exact match)", d.Domain)
	}
}

// Test domain_lookup strips port
func TestDomainLookupStripsPort(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	d := domain_lookup("example.com:8080")
	if d == nil {
		t.Fatal("domain_lookup should find domain when port is present")
	}
	if d.Domain != "example.com" {
		t.Errorf("Domain = %q, want 'example.com'", d.Domain)
	}
}

// Test delegation_check for full domain access
func TestDelegationFullDomain(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	delegation_create("example.com", "", "u123") // Full domain delegation

	// User 123 should have access to any path
	if !delegation_check("example.com", "/blog", "u123") {
		t.Error("user with full domain delegation should have access to /blog")
	}
	if !delegation_check("example.com", "/shop", "u123") {
		t.Error("user with full domain delegation should have access to /shop")
	}
	if !delegation_check("example.com", "", "u123") {
		t.Error("user with full domain delegation should have access to root")
	}
	// User 456 should not have access
	if delegation_check("example.com", "/blog", "u456") {
		t.Error("user without delegation should not have access")
	}
}

// Test delegation_check for path delegation
func TestDelegationPath(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	delegation_create("example.com", "/blog", "u123") // Path delegation

	// User 123 should have access to /blog and subpaths
	if !delegation_check("example.com", "/blog", "u123") {
		t.Error("user with path delegation should have access to /blog")
	}
	if !delegation_check("example.com", "/blog/posts", "u123") {
		t.Error("user with path delegation should have access to /blog/posts")
	}
	// User 123 should not have access to other paths
	if delegation_check("example.com", "/shop", "u123") {
		t.Error("user with /blog delegation should not have access to /shop")
	}
}

// Test delegation_check stops at path segment boundaries
func TestDelegationPathBoundary(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	delegation_create("example.com", "/blog", "u123")

	// A /blog delegation must not cover sibling paths that merely share the
	// prefix string
	if delegation_check("example.com", "/blogger", "u123") {
		t.Error("/blog delegation should not cover /blogger")
	}
	if delegation_check("example.com", "/blog-admin", "u123") {
		t.Error("/blog delegation should not cover /blog-admin")
	}

	// A root delegation covers every path
	delegation_create("example.com", "/", "u456")
	if !delegation_check("example.com", "/anything", "u456") {
		t.Error("/ delegation should cover /anything")
	}

	// New delegations are stored in canonical form, without a trailing slash
	created, err := delegation_create("example.com", "/wiki/", "u999")
	if err != nil || created == nil || created.Path != "/wiki" {
		t.Errorf("delegation_create should store /wiki/ as /wiki, got %+v (%v)", created, err)
	}

	// A trailing slash on a legacy row does not change its scope
	db := db_open("db/domains.db")
	db.exec("insert into delegations (domain, path, owner, created, updated) values ('example.com', '/shop/', 'u789', 1, 1)")
	if !delegation_check("example.com", "/shop", "u789") {
		t.Error("/shop/ delegation should cover /shop")
	}
	if !delegation_check("example.com", "/shop/items", "u789") {
		t.Error("/shop/ delegation should cover /shop/items")
	}
	if delegation_check("example.com", "/shopping", "u789") {
		t.Error("/shop/ delegation should not cover /shopping")
	}
}

// Test route_create creates a new route
func TestRouteCreate(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	r, err := route_create("example.com", "/blog", "app", "myapp", "", "", 10)
	if err != nil {
		t.Fatalf("route_create failed: %v", err)
	}

	if r.Domain != "example.com" {
		t.Errorf("Domain = %q, want 'example.com'", r.Domain)
	}
	if r.Path != "/blog" {
		t.Errorf("Path = %q, want '/blog'", r.Path)
	}
	if r.Method != "app" {
		t.Errorf("Method = %q, want 'app'", r.Method)
	}
	if r.Target != "myapp" {
		t.Errorf("Target = %q, want 'myapp'", r.Target)
	}
	if r.Priority != 10 {
		t.Errorf("Priority = %d, want 10", r.Priority)
	}
	if r.Enabled != 1 {
		t.Errorf("Enabled = %d, want 1", r.Enabled)
	}
}

// Test route_create fails for nonexistent domain
func TestRouteCreateNoDomain(t *testing.T) {
	create_domains_test_env(t)

	_, err := route_create("nonexistent.com", "/", "app", "myapp", "", "", 0)
	if err == nil {
		t.Error("route_create should fail for nonexistent domain")
	}
}

// Test route_create fails for duplicate route
func TestRouteCreateDuplicate(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)

	_, err := route_create("example.com", "/blog", "app", "other", "", "", 0)
	if err == nil {
		t.Error("duplicate route_create should fail")
	}
}

// Test route_get retrieves a route
func TestRouteGet(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)

	r := route_get("example.com", "/blog")
	if r == nil {
		t.Fatal("route_get should return a route")
	}
	if r.Target != "myapp" {
		t.Errorf("Target = %q, want 'myapp'", r.Target)
	}

	// Non-existent route
	r = route_get("example.com", "/other")
	if r != nil {
		t.Error("route_get for nonexistent route should return nil")
	}
}

// Test route_list returns all routes for a domain
func TestRouteList(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "blog", "", "", 10)
	route_create("example.com", "/shop", "app", "shop", "", "", 5)
	route_create("example.com", "/", "app", "home", "", "", 0)

	routes := route_list("example.com")
	if len(routes) != 3 {
		t.Errorf("route_list returned %d routes, want 3", len(routes))
	}

	// Should be ordered by priority desc
	if routes[0].Path != "/blog" {
		t.Errorf("First route should be '/blog' (priority 10), got '%s'", routes[0].Path)
	}
}

// Test route_update modifies a route
func TestRouteUpdate(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)

	err := route_update("example.com", "/blog", map[string]any{
		"target":   "other",
		"priority": 100,
		"enabled":  0,
	})
	if err != nil {
		t.Fatalf("route_update failed: %v", err)
	}

	r := route_get("example.com", "/blog")
	if r.Target != "other" {
		t.Errorf("Target = %q, want 'other'", r.Target)
	}
	if r.Priority != 100 {
		t.Errorf("Priority = %d, want 100", r.Priority)
	}
	if r.Enabled != 0 {
		t.Errorf("Enabled = %d, want 0", r.Enabled)
	}
}

// Test route_delete removes a route
func TestRouteDelete(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)

	err := route_delete("example.com", "/blog")
	if err != nil {
		t.Fatalf("route_delete failed: %v", err)
	}

	r := route_get("example.com", "/blog")
	if r != nil {
		t.Error("route should be deleted")
	}
}

// Test domain_match finds matching route
func TestDomainMatch(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)

	match := domain_match_path("example.com", "/blog/123")
	if match == nil {
		t.Fatal("domain_match should find a match")
	}
	if match.route.Target != "myapp" {
		t.Errorf("Target = %q, want 'myapp'", match.route.Target)
	}
	if match.remaining != "/123" {
		t.Errorf("Remaining = %q, want '/123'", match.remaining)
	}
}

// Test domain_match returns nil for unverified domain when verification is required
func TestDomainMatchVerificationRequired(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/", "app", "myapp", "", "", 0)

	// Enable verification requirement
	setting_set("domains_verification", "true")

	match := domain_match_path("example.com", "/")
	if match != nil {
		t.Error("domain_match should return nil for unverified domain when verification is required")
	}

	// Verify the domain
	domain_update("example.com", map[string]any{"verified": 1})

	match = domain_match_path("example.com", "/")
	if match == nil {
		t.Error("domain_match should find match for verified domain")
	}
}

// Test domain_match with longest path prefix
func TestDomainMatchLongestPrefix(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "/", "app", "root", "", "", 0)
	route_create("example.com", "/blog", "app", "blog", "", "", 0)
	route_create("example.com", "/blog/posts", "app", "posts", "", "", 0)

	// Should match /blog/posts (longest prefix)
	match := domain_match_path("example.com", "/blog/posts/123")
	if match == nil {
		t.Fatal("domain_match should find a match")
	}
	if match.route.Target != "posts" {
		t.Errorf("Target = %q, want 'posts'", match.route.Target)
	}
	if match.remaining != "/123" {
		t.Errorf("Remaining = %q, want '/123'", match.remaining)
	}
}

// Test domain_match with priority
func TestDomainMatchPriority(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "low", "", "", 1)
	route_create("example.com", "/blog", "app", "high", "", "", 10) // This will fail due to duplicate

	// Since we can't create duplicate paths, test priority with different paths
	route_create("example.com", "/", "app", "root", "", "", 1)

	// Update the /blog route to have higher priority (simulating what we'd want)
	// Actually, routes with same path can't exist, so priority matters when paths are different
	// Let's test that priority ordering works
	routes := route_list("example.com")
	if len(routes) < 1 {
		t.Fatal("should have at least 1 route")
	}
}

// Test domain_match skips disabled routes
func TestDomainMatchSkipsDisabled(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "/blog", "app", "myapp", "", "", 0)
	route_update("example.com", "/blog", map[string]any{"enabled": 0})

	match := domain_match_path("example.com", "/blog")
	if match != nil {
		t.Error("domain_match should skip disabled routes")
	}
}

// Test domain_match with wildcard domain
func TestDomainMatchWildcard(t *testing.T) {
	create_domains_test_env(t)

	domain_register("*.example.com")
	domain_update("*.example.com", map[string]any{"verified": 1})
	route_create("*.example.com", "/", "app", "wildcard", "", "", 0)

	match := domain_match_path("blog.example.com", "/test")
	if match == nil {
		t.Fatal("domain_match should match wildcard domain")
	}
	if match.route.Target != "wildcard" {
		t.Errorf("Target = %q, want 'wildcard'", match.route.Target)
	}
}

// Test domain_match returns nil for no matching route
func TestDomainMatchNoRoute(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	// No routes created

	match := domain_match_path("example.com", "/blog")
	if match != nil {
		t.Error("domain_match should return nil when no routes match")
	}
}

// Test domain_match returns nil for unknown domain
func TestDomainMatchUnknownDomain(t *testing.T) {
	create_domains_test_env(t)

	match := domain_match_path("unknown.com", "/")
	if match != nil {
		t.Error("domain_match should return nil for unknown domain")
	}
}

// Test cascade delete of routes when domain is deleted
func TestDomainDeleteCascade(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/blog", "app", "blog", "", "", 0)
	route_create("example.com", "/shop", "app", "shop", "", "", 0)
	delegation_create("example.com", "/blog", "u1")

	// Verify routes exist
	routes := route_list("example.com")
	if len(routes) != 2 {
		t.Fatalf("Expected 2 routes, got %d", len(routes))
	}

	// Delegations go with the domain too, and by a different mechanism: routes
	// are deleted explicitly by domain_delete, delegations only by the schema's
	// "on delete cascade". A delegation left behind is invisible while the
	// domain is gone - domain_can_manage_route needs a resolved domain - and
	// comes back the moment an administrator registers the name again, handing
	// route management to a delegate nobody re-authorised.
	db := db_open("db/domains.db")
	if rows := db.integer("select count(*) from delegations where domain='example.com'"); rows != 1 {
		t.Fatalf("fixture stored %d delegations, want 1 - the assertion below cannot bite without one", rows)
	}

	// Delete domain
	domain_delete("example.com")

	// Routes should be cascade deleted
	routes = route_list("example.com")
	if len(routes) != 0 {
		t.Errorf("Routes should be cascade deleted, got %d routes", len(routes))
	}
	if rows := db.integer("select count(*) from delegations where domain='example.com'"); rows != 0 {
		t.Errorf("%d delegation(s) survived the domain, want 0", rows)
	}
}

// Test path boundary matching
func TestDomainMatchPathBoundary(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "/blog", "app", "blog", "", "", 0)

	// Should match /blog/anything
	match := domain_match_path("example.com", "/blog/post")
	if match == nil {
		t.Fatal("Should match /blog/post")
	}

	// Should match /blog exactly
	match = domain_match_path("example.com", "/blog")
	if match == nil {
		t.Fatal("Should match /blog exactly")
	}

	// Should NOT match /blogger (not a path boundary)
	match = domain_match_path("example.com", "/blogger")
	if match != nil {
		t.Error("Should NOT match /blogger (not at path boundary)")
	}
}

// domain_match_path is domain_match for a request path as a client sends it,
// escaped.
func domain_match_path(host, path string) *route_match {
	address, err := url.Parse(path)
	if err != nil {
		panic(err)
	}
	return domain_match(host, address)
}

// TestDomainMatchReadsTheRoutedSegments: a route matched on the decoded path,
// so with nested routes /a and /a/b a first segment "b%2Fzzz" under /a - an id
// path() encoded - was served by /a/b, and the rest of the id routed there as
// an action. A route serves a request only when the segments routing reads
// begin with its own.
func TestDomainMatchReadsTheRoutedSegments(t *testing.T) {
	create_domains_test_env(t)
	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "/a", "app", "outer", "", "", 0)
	route_create("example.com", "/a/b", "app", "inner", "", "", 0)

	target := func(path string) string {
		if match := domain_match_path("example.com", path); match != nil {
			return match.route.Target
		}
		return ""
	}
	if got := target("/a/b%2Fzzz/-/view"); got != "outer" {
		t.Errorf("THE POINT: an encoded / in the id under /a was served by %q; want the route /a", got)
	}
	if got := target("/a%2Fb/-/view"); got != "" {
		t.Errorf("THE POINT: the one segment \"a/b\" was served by %q; no route is named so", got)
	}
	// Controls: the paths as routes name them.
	if got := target("/a/b/-/view"); got != "inner" {
		t.Errorf("/a/b/-/view was served by %q; want /a/b", got)
	}
	if got := target("/a/c"); got != "outer" {
		t.Errorf("/a/c was served by %q; want /a", got)
	}
}

// TestRouteActionIsTheSegmentsAfterTheRoute: the action a request on a route
// names is its segments after the route's own, with an encoded / kept in its
// segment.
func TestRouteActionIsTheSegmentsAfterTheRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("domain_route", &route{Path: "/a"})
	address, _ := url.Parse("/a/b%2Fzzz/-/view")
	if got := web_route_action(c, web_segments(address)); got != "b%2Fzzz/-/view" {
		t.Errorf("the action is %q; want b%%2Fzzz/-/view", got)
	}
	c.Set("domain_route", &route{Path: "/"})
	if got := web_route_action(c, web_segments(address)); got != "a/b%2Fzzz/-/view" {
		t.Errorf("the whole-domain route's action is %q", got)
	}
}

// Test empty path route matches all paths
func TestDomainMatchEmptyPath(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")
	domain_update("example.com", map[string]any{"verified": 1})
	route_create("example.com", "", "app", "root", "", "", 0)

	match := domain_match_path("example.com", "/anything/here")
	if match == nil {
		t.Fatal("Empty path route should match any path")
	}
	if match.remaining != "/anything/here" {
		t.Errorf("Remaining = %q, want '/anything/here'", match.remaining)
	}
}

// TestRouteMethodValidation covers the routing-method allowlist. A method
// outside the set domains_middleware dispatches on stores a route that answers
// every request to its path with unknown_route_method, so it is refused at
// write time rather than at request time.
func TestRouteMethodValidation(t *testing.T) {
	create_domains_test_env(t)

	domain_register("example.com")

	for _, method := range []string{"app", "redirect", "entity"} {
		if _, err := route_create("example.com", "/"+method, method, "target", "", "", 0); err != nil {
			t.Errorf("route_create with method %q failed: %v", method, err)
		}
	}

	if _, err := route_create("example.com", "/bad", "proxy", "target", "", "", 0); err == nil {
		t.Error("route_create should reject an unknown method")
	}
	if route_get("example.com", "/bad") != nil {
		t.Error("a rejected method must not leave a route behind")
	}

	// The same guard applies to changing an existing route's method, which
	// route_update_columns otherwise permits.
	if err := route_update("example.com", "/app", map[string]any{"method": "proxy"}); err == nil {
		t.Error("route_update should reject an unknown method")
	}
	if r := route_get("example.com", "/app"); r == nil || r.Method != "app" {
		t.Error("a rejected update must leave the stored method unchanged")
	}
	if err := route_update("example.com", "/app", map[string]any{"method": "redirect"}); err != nil {
		t.Errorf("route_update with a valid method failed: %v", err)
	}
}

// TestRouteCreateRejectsInvalidContext checks the helper itself, not only the
// Starlark API above it. A context the serving side cannot use stores a route
// that fails every request to it, so it is refused at write time whichever way
// it arrives - the same reason the method is checked here.
func TestRouteCreateRejectsInvalidContext(t *testing.T) {
	create_domains_test_env(t)

	domain_register("context.example.com")

	if _, err := route_create("context.example.com", "/bad", "app", "files", "café", "owner", 0); err == nil {
		t.Error("route_create accepted a non-ASCII context")
	}
	if _, err := route_create("context.example.com", "/sep", "app", "files", "a/b", "owner", 0); err == nil {
		t.Error("route_create accepted a context containing a separator")
	}
	if _, err := route_create("context.example.com", "/ok", "app", "files", "docs", "owner", 0); err != nil {
		t.Errorf("route_create rejected a valid context: %v", err)
	}

	// An empty context stays legal: it means the route is scoped to the
	// domain's root, which is what production uses.
	if _, err := route_create("context.example.com", "/root", "app", "files", "", "owner", 0); err != nil {
		t.Errorf("route_create rejected an empty context: %v", err)
	}
}

// TestRouteUpdateRejectsInvalidContext is the same guard on the update path,
// which could otherwise walk a valid route into an unusable one.
func TestRouteUpdateRejectsInvalidContext(t *testing.T) {
	create_domains_test_env(t)

	domain_register("update.example.com")
	if _, err := route_create("update.example.com", "", "app", "files", "docs", "owner", 0); err != nil {
		t.Fatalf("route_create: %v", err)
	}

	if err := route_update("update.example.com", "", map[string]any{"context": "café"}); err == nil {
		t.Error("route_update accepted a non-ASCII context")
	}
	if err := route_update("update.example.com", "", map[string]any{"context": "guides"}); err != nil {
		t.Errorf("route_update rejected a valid context: %v", err)
	}

	if r := route_get("update.example.com", ""); r == nil || r.Context != "guides" {
		t.Errorf("context = %v, want guides", r)
	}
}

// route_normalise_domain registers a verified domain. domains_verification
// defaults to "true" and domain_register writes verified=0, so a fixture that
// skips this makes every domain_match assertion below pass for the wrong reason.
func route_normalise_domain(t *testing.T, name string) {
	t.Helper()
	domain_register(name)
	domain_update(name, map[string]any{"verified": 1})
	if d := domain_get(name); d == nil || d.Verified != 1 {
		t.Fatalf("fixture domain %s is not verified, so domain_match would answer nil whatever the route says", name)
	}
}

// route_normalise_target reports which route answers a request, by target, or ""
// for no match.
func route_normalise_target(name, path string) string {
	match := domain_match_path(name, path)
	if match == nil {
		return ""
	}
	return match.route.Target
}

// TestRouteNormalisesStoredPaths pins the canonical form itself. The end-to-end
// assertions below would pass for the wrong reason if the shapes ever stopped
// differing, so this measures the mapping directly.
func TestRouteNormalisesStoredPaths(t *testing.T) {
	cases := []struct{ given, want string }{
		{"/blog", "/blog"},
		{"/blog/", "/blog"},
		{"/blog//", "/blog"},
		{"blog", "/blog"},
		{"blog/", "/blog"},
		{"", "/"},
		{"/", "/"},
		{"///", "/"},
		{"/a/b/", "/a/b"},
	}
	for _, c := range cases {
		if got := route_normalise(c.given); got != c.want {
			t.Errorf("route_normalise(%q) = %q, want %q", c.given, got, c.want)
		}
	}
}

// TestRouteWithTrailingSlashServesItsSubtree is the headline. domain_match
// requires the remainder to start at a segment boundary, so a route stored as
// "/blog/" leaves "post" as the remainder and matches nothing beneath itself.
func TestRouteWithTrailingSlashServesItsSubtree(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	if _, err := route_create("example.com", "/blog/", "app", "blog", "", "u1", 0); err != nil {
		t.Fatalf("route_create refused a trailing-slash path: %v", err)
	}

	for _, request := range []string{"/blog", "/blog/", "/blog/post", "/blog/post/comments"} {
		if got := route_normalise_target("example.com", request); got != "blog" {
			t.Errorf("request %q resolved target %q, want \"blog\" - a route entered with a "+
				"trailing slash must serve its subtree like any other", request, got)
		}
	}
	// The boundary still holds: a sibling whose name merely starts the same way
	// is not this route's subtree.
	if got := route_normalise_target("example.com", "/blogger"); got != "" {
		t.Errorf("request \"/blogger\" resolved target %q, want no match", got)
	}
}

// TestRouteWithoutLeadingSlashServesItsPath. The request path always carries a
// leading slash, so a route stored without one can never match at all.
func TestRouteWithoutLeadingSlashServesItsPath(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	if _, err := route_create("example.com", "shop", "app", "shop", "", "u1", 0); err != nil {
		t.Fatalf("route_create refused a path with no leading slash: %v", err)
	}

	for _, request := range []string{"/shop", "/shop/item"} {
		if got := route_normalise_target("example.com", request); got != "shop" {
			t.Errorf("request %q resolved target %q, want \"shop\" - a route entered without a "+
				"leading slash is otherwise inert", request, got)
		}
	}
}

// TestRouteSpellingsNameOneRoute. Two spellings of one path used to be two rows,
// because the primary key is (domain, path) and the strings differ. That gave
// one path two routes, and left whichever row was stored in the unusual spelling
// unreachable from get, update and delete.
func TestRouteSpellingsNameOneRoute(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	if _, err := route_create("example.com", "/blog", "app", "first", "", "u1", 0); err != nil {
		t.Fatalf("route_create: %v", err)
	}
	if _, err := route_create("example.com", "/blog/", "app", "second", "", "u1", 0); err == nil {
		t.Error("a second route was created for the same path spelled with a trailing slash")
	}

	db := db_open("db/domains.db")
	if rows := db.integer("select count(*) from routes where domain='example.com'"); rows != 1 {
		t.Errorf("%d rows for one path, want 1", rows)
	}

	// Every management call reaches the route by either spelling.
	for _, spelling := range []string{"/blog", "/blog/", "blog"} {
		if r := route_get("example.com", spelling); r == nil {
			t.Errorf("route_get(%q) found nothing", spelling)
		}
	}
	if err := route_update("example.com", "/blog/", map[string]any{"target": "renamed"}); err != nil {
		t.Fatalf("route_update: %v", err)
	}
	if r := route_get("example.com", "/blog"); r == nil || r.Target != "renamed" {
		t.Error("an update addressed with a trailing slash did not reach the route")
	}
	if err := route_delete("example.com", "blog"); err != nil {
		t.Fatalf("route_delete: %v", err)
	}
	if rows := db.integer("select count(*) from routes where domain='example.com'"); rows != 0 {
		t.Errorf("%d rows left after deleting by a different spelling, want 0", rows)
	}
}

// TestRootRouteSpellingsNameOneRoute. "" and "/" are both the whole domain. "/"
// is canonical because that is the spelling already stored, so an existing root
// route stays reachable rather than being stranded by the normalisation.
func TestRootRouteSpellingsNameOneRoute(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	// A row written before normalisation existed, in the spelling production uses.
	db := db_open("db/domains.db")
	n := now()
	db.exec("insert into routes (domain, path, method, target, context, owner, priority, enabled, created, updated) "+
		"values ('example.com', '/', 'app', 'whole', '', 'u1', 0, 1, ?, ?)", n, n)

	for _, spelling := range []string{"/", ""} {
		if r := route_get("example.com", spelling); r == nil || r.Target != "whole" {
			t.Errorf("route_get(%q) did not reach the existing root route", spelling)
		}
	}
	if _, err := route_create("example.com", "", "app", "duplicate", "", "u1", 0); err == nil {
		t.Error("an empty path created a second whole-domain route alongside \"/\"")
	}
	for _, request := range []string{"/", "/anything", "/deep/path"} {
		match := domain_match_path("example.com", request)
		if match == nil || match.route.Target != "whole" {
			t.Errorf("request %q did not resolve the whole-domain route", request)
			continue
		}
		// The remainder is the whole request path. Every other route hands on a
		// remainder that starts at a segment boundary, and the redirect method
		// concatenates it straight onto its target, so the root route must not be
		// the one shape that drops the leading slash.
		if match.remaining != request {
			t.Errorf("request %q left remaining %q, want %q", request, match.remaining, request)
		}
	}
}

// TestRouteApiGetNormalisesItsArgument. mochi.domain.route.get queries the table
// directly rather than through route_get, so it needs the same normalisation to
// answer for a route the caller spells differently from the stored form.
func TestRouteApiGetNormalisesItsArgument(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")
	route_create("example.com", "/blog", "app", "blog", "", "u1", 0)

	user := create_permission_test_user(t, "u1")
	app := create_external_app("testapp")
	database := db_user(user, "user")
	database.permissions_setup()
	database.permissions_upsert(app.id, "domains/read", "", 1)
	thread := create_test_thread(user, app)

	get := sl.NewBuiltin("mochi.domain.route.get", api_domain_route_get)
	for _, spelling := range []string{"/blog", "/blog/", "blog"} {
		value, err := api_domain_route_get(thread, get,
			sl.Tuple{sl.String("example.com"), sl.String(spelling)}, nil)
		if err != nil {
			t.Fatalf("route.get(%q) refused: %v", spelling, err)
		}
		if value == sl.None {
			t.Errorf("route.get(%q) answered None; the route exists under one canonical path", spelling)
		}
	}
}

// TestSiblingRoutesStayDistinct. Normalisation strips a trailing slash and adds
// a leading one; it never merges path segments. So each pair of spellings names
// its own route, and the segment-boundary check in domain_match keeps a longer
// sibling from being served by the shorter one.
func TestSiblingRoutesStayDistinct(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	if _, err := route_create("example.com", "/blog/", "app", "blog", "", "u1", 0); err != nil {
		t.Fatalf("route_create /blog/: %v", err)
	}
	if _, err := route_create("example.com", "/blogger", "app", "blogger", "", "u1", 0); err != nil {
		t.Fatalf("route_create /blogger: %v", err)
	}
	// Each route's other spelling is the same route, so neither can be created twice.
	if _, err := route_create("example.com", "/blog", "app", "duplicate", "", "u1", 0); err == nil {
		t.Error("\"/blog\" was accepted as a second route alongside \"/blog/\"")
	}
	if _, err := route_create("example.com", "/blogger/", "app", "duplicate", "", "u1", 0); err == nil {
		t.Error("\"/blogger/\" was accepted as a second route alongside \"/blogger\"")
	}
	db := db_open("db/domains.db")
	if rows := db.integer("select count(*) from routes where domain='example.com'"); rows != 2 {
		t.Errorf("%d rows for two routes, want 2", rows)
	}

	for _, c := range []struct{ request, want string }{
		{"/blog", "blog"},
		{"/blog/", "blog"},
		{"/blog/post", "blog"},
		{"/blogger", "blogger"},
		{"/blogger/", "blogger"},
		{"/blogger/list", "blogger"},
		{"/blogging", ""},
	} {
		if got := route_normalise_target("example.com", c.request); got != c.want {
			t.Errorf("request %q resolved target %q, want %q", c.request, got, c.want)
		}
	}
}

// TestLegacyRoutePathStaysReachable. Rows written before route_normalise existed
// hold whatever spelling their author used - claude/scripts/p2p-test.py still
// seeds routes with an empty path, straight into the table. Normalising only the
// caller's argument would leave those rows serving requests through domain_match
// while route_get, route_update and route_delete could no longer name them.
func TestLegacyRoutePathStaysReachable(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")

	db := db_open("db/domains.db")
	n := now()
	for _, legacy := range []struct{ path, target string }{
		{"", "whole"},
		{"/blog/", "blog"},
	} {
		db.exec("insert into routes (domain, path, method, target, context, owner, priority, enabled, created, updated) "+
			"values ('example.com', ?, 'app', ?, '', 'u1', 0, 1, ?, ?)", legacy.path, legacy.target, n, n)
	}
	if rows := db.integer("select count(*) from routes where domain='example.com'"); rows != 2 {
		t.Fatalf("fixture stored %d rows, want 2 - nothing below proves anything", rows)
	}

	// Every spelling reaches the legacy row.
	for _, spelling := range []string{"", "/", "/blog", "/blog/", "blog"} {
		if r := route_get("example.com", spelling); r == nil {
			t.Errorf("route_get(%q) found nothing; a legacy row is unreachable", spelling)
		}
	}
	// And a create in the canonical spelling is refused as the duplicate it is,
	// rather than adding a second row for the same path.
	if _, err := route_create("example.com", "/blog", "app", "duplicate", "", "u1", 0); err == nil {
		t.Error("\"/blog\" was created alongside the legacy \"/blog/\" row")
	}

	if err := route_update("example.com", "/blog", map[string]any{"target": "renamed"}); err != nil {
		t.Fatalf("route_update: %v", err)
	}
	if r := route_get("example.com", "/blog/"); r == nil || r.Target != "renamed" {
		t.Error("an update in the canonical spelling did not reach the legacy row")
	}
	if err := route_delete("example.com", "/"); err != nil {
		t.Fatalf("route_delete: %v", err)
	}
	if rows := db.integer("select count(*) from routes where domain='example.com' and path=''"); rows != 0 {
		t.Error("deleting the whole-domain route in the canonical spelling missed the legacy empty-path row")
	}
}

// TestDomainVerifyMissingRecord: before the operator publishes the TXT record
// the resolver answers "no such host", which is an unverified domain, not a
// failure. It used to be returned as an error, so the first Verify an
// administrator pressed aborted the action with the resolver's raw text.
func TestDomainVerifyMissingRecord(t *testing.T) {
	create_domains_test_env(t)
	original := domain_records
	t.Cleanup(func() { domain_records = original })
	domain_register("unpublished.example.com")

	domain_records = func(name string) ([]string, error) {
		return nil, &net.DNSError{Err: "no such host", Name: name, IsNotFound: true}
	}
	verified, err := domain_verify("unpublished.example.com")
	if err != nil || verified {
		t.Fatalf("a missing record answered (%v, %v), want (false, nil)", verified, err)
	}

	// Any other resolver failure is still reported: a timeout says nothing
	// about whether the record exists.
	domain_records = func(name string) ([]string, error) {
		return nil, &net.DNSError{Err: "i/o timeout", Name: name, IsTimeout: true}
	}
	if _, err := domain_verify("unpublished.example.com"); err == nil {
		t.Fatal("a resolver timeout was reported as unverified rather than as a failure")
	}

	// And the record, once published, still verifies.
	token := domain_get("unpublished.example.com").Token
	domain_records = func(name string) ([]string, error) {
		return []string{"mochi-verify=" + token}, nil
	}
	if verified, err := domain_verify("unpublished.example.com"); err != nil || !verified {
		t.Fatalf("the published record answered (%v, %v), want (true, nil)", verified, err)
	}
}
