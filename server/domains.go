// Mochi server: Domain routing and management
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	multiaddr "github.com/multiformats/go-multiaddr"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
	"golang.org/x/net/publicsuffix"
)

var (
	domains_certs        map[string]*tls.Certificate
	domains_acme_manager *autocert.Manager
)

// domain represents a row in the domains table. Automatic is a domain
// automatic HTTPS set up, which offers no handles until an administrator
// routes it to an owner or opens it to everyone (handle_domains).
type domain struct {
	Domain    string `db:"domain"`
	Verified  int    `db:"verified"`
	Token     string `db:"token"`
	TLS       int    `db:"tls"`
	Created   int64  `db:"created"`
	Updated   int64  `db:"updated"`
	Automatic int    `db:"automatic"`
}

// route_context_maximum bounds a route context. The context is prepended to
// every path served through the route and core caps a whole path at 255
// characters, so a long context quietly shortens the filenames the site can
// hold; this leaves the bulk of the budget to the files themselves.
const route_context_maximum = 64

// route represents a row in the routes table
type route struct {
	Domain   string `db:"domain"`
	Path     string `db:"path"`
	Method   string `db:"method"`
	Target   string `db:"target"`
	Context  string `db:"context"`
	Owner    string `db:"owner"`
	Priority int    `db:"priority"`
	Enabled  int    `db:"enabled"`
	Created  int64  `db:"created"`
	Updated  int64  `db:"updated"`
}

// DomainRouteInfo exposes route info to Starlark as a.domain.route. owner is
// not exposed and is not the action's owner: it makes a hosted domain serve one
// fixed directory whoever is asking.
type DomainRouteInfo struct {
	context   string
	remainder string
	owner     *User
}

func (r *DomainRouteInfo) AttrNames() []string { return []string{"context", "remainder"} }
func (r *DomainRouteInfo) Attr(name string) (sl.Value, error) {
	switch name {
	case "context":
		return sl.String(r.context), nil
	case "remainder":
		return sl.String(r.remainder), nil
	}
	return nil, nil
}
func (r *DomainRouteInfo) Freeze()               {}
func (r *DomainRouteInfo) Hash() (uint32, error) { return 0, nil }
func (r *DomainRouteInfo) String() string        { return "DomainRouteInfo" }
func (r *DomainRouteInfo) Truth() sl.Bool        { return sl.True }
func (r *DomainRouteInfo) Type() string          { return "DomainRouteInfo" }

// DomainInfo exposes domain routing info to Starlark as a.domain
type DomainInfo struct {
	route *DomainRouteInfo
}

func (d *DomainInfo) AttrNames() []string { return []string{"route"} }

// Attr returns None for route when the request did not match a domain route,
// so an app that is only meant to answer on a hosted domain can refuse a direct
// request to its own path. The context alone cannot carry that: it is empty
// both for a route that sets none and for a request that matched no route.
func (d *DomainInfo) Attr(name string) (sl.Value, error) {
	if name == "route" {
		if d.route == nil {
			return sl.None, nil
		}
		return d.route, nil
	}
	return nil, nil
}
func (d *DomainInfo) Freeze()               {}
func (d *DomainInfo) Hash() (uint32, error) { return 0, nil }
func (d *DomainInfo) String() string        { return "DomainInfo" }
func (d *DomainInfo) Truth() sl.Bool        { return sl.True }
func (d *DomainInfo) Type() string          { return "DomainInfo" }

// route_match contains the result of matching a request to a route: the route,
// and the rest of the request's path after the route's own, as the client
// escaped it (domain_match).
type route_match struct {
	route     *route
	remaining string
}

// delegation represents a path delegation granting route management to a user
type delegation struct {
	ID      int    `db:"id"`
	Domain  string `db:"domain"`
	Path    string `db:"path"`
	Owner   string `db:"owner"`
	Created int64  `db:"created"`
	Updated int64  `db:"updated"`
}

// domains_certificates is where autocert keeps the ACME account key and issued
// certificates. Under data_dir, not cache_dir, whose sweeper deletes files the
// server cannot regenerate locally.
func domains_certificates() string {
	directory := domains_acme_directory()
	if directory == "" {
		return domains_certificates_base()
	}
	// Certificates from another authority get their own directory: a staging
	// certificate served to a real visitor is a full-page security error, and an
	// ACME account key belongs to exactly one authority.
	return filepath.Join(domains_certificates_base(), domains_authority(directory))
}

// domains_certificates_base is where the default authority's certificates
// live. Kept separate from domains_certificates so the one-time migration
// below always targets the production location, whatever directory is
// configured now.
func domains_certificates_base() string {
	return filepath.Join(data_dir, "certificates")
}

// domains_acme_directory_override lets a test choose the authority without a
// configuration file. Empty means read the configured value; nothing in the
// server sets it.
var domains_acme_directory_override string

// domains_acme_directory is the ACME service to issue from, empty for the
// authority autocert defaults to (Let's Encrypt production).
func domains_acme_directory() string {
	directory := domains_acme_directory_override
	if directory == "" {
		directory = strings.TrimSpace(ini_string("web", "acme", ""))
	}
	// The default authority named outright is the default authority: its
	// certificates, its account key, its allowance and the cap kept against
	// it are the ones kept with no directory named.
	if domains_acme_default(directory) {
		return ""
	}
	return directory
}

// domains_acme_default reports whether a directory URL names the default
// authority's directory, in any spelling of its scheme, host, port and path.
func domains_acme_default(directory string) bool {
	named, err := url.Parse(directory)
	if err != nil || named.Host == "" {
		return false
	}
	standard, err := url.Parse(autocert.DefaultACMEDirectory)
	if err != nil {
		return false
	}
	port := named.Port()
	return strings.EqualFold(named.Scheme, standard.Scheme) && strings.EqualFold(named.Hostname(), standard.Hostname()) && (port == "" || port == "443") && strings.TrimSuffix(named.Path, "/") == strings.TrimSuffix(standard.Path, "/") && named.RawQuery == ""
}

// domains_authority reduces a directory URL to a name usable as a directory,
// so two authorities cannot share a cache.
func domains_authority(directory string) string {
	host := ""
	if parsed, err := url.Parse(directory); err == nil {
		host = parsed.Host
	}
	if host == "" {
		host = "alternate"
	}
	name := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-':
			return r
		}
		return '-'
	}, host)
	// A URL whose authority is "." or ".." survives the filter above but would
	// walk out of the certificates directory once joined to it.
	if name == "" || name == "." || strings.Contains(name, "..") {
		return "alternate"
	}
	return name
}

// domains_init_acme initializes the Let's Encrypt autocert manager
func domains_init_acme() {
	domains_certificates_migrate()
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      domains_cache{autocert.DirCache(domains_certificates())},
		// The client autocert would make for itself, on vendor_transport.
		Client: &acme.Client{DirectoryURL: autocert.DefaultACMEDirectory, HTTPClient: vendor_client(0)},
	}
	if directory := domains_acme_directory(); directory != "" {
		domains_acme_manager.Client.DirectoryURL = directory
		// Loud on purpose. The reason to configure this is a staging
		// authority, whose certificates no browser trusts, so a production
		// server left pointing at one serves an error page to every visitor.
		warn("ACME directory is %q, not the default authority - certificates issued here may not be trusted by browsers", directory)
	}
}

// domains_cache is autocert's directory cache, recording each certificate
// issued as it is stored (certificates_record), so the allowance on demand is
// counted as the authority counts it and the owner can see how much of it is
// used. A certificate reaches Put once the authority has issued it, which has
// counted it whatever becomes of it here, so it is recorded before anything
// can refuse it. The account key and the challenge entries are not
// certificates.
//
// A certificate is stored only for a name a row covers (domain_certified) or
// one automatic HTTPS took up in the window, whose row comes once its
// certificate is presented (domains_automatic_settle): the manager renews
// every certificate it has loaded for as long as the server runs, whatever
// the policy says, so one for a domain deleted since (domain_delete) is not
// stored again by a renewal under way as it was deleted.
type domains_cache struct {
	autocert.DirCache
}

func (c domains_cache) Put(ctx context.Context, name string, data []byte) error {
	host, certificate := domains_certificate_entry(name)
	if !certificate {
		return c.DirCache.Put(ctx, name, data)
	}
	// Held while the cache is read and written, so what a name held is read
	// before a certificate of either kind replaces it.
	domains_cache_lock.Lock()
	defer domains_cache_lock.Unlock()
	if domains_capped() {
		domains_cache_record(ctx, c.DirCache, host)
	}
	if domain_certified(host) == nil && !domains_automatic_taken(host) {
		return fmt.Errorf("no domain for a certificate for %s", host)
	}
	if err := c.DirCache.Put(ctx, name, data); err != nil {
		return err
	}
	if leaf, valid := domains_cache_leaf(data, name); leaf != nil && valid {
		domains_held_note(string(c.DirCache), host, leaf.NotAfter)
	}
	return nil
}

var domains_cache_lock sync.Mutex

// domains_cache_record records a certificate issued for host now. A
// certificate the cache holds for it from before the record kept every one
// issued, itself issued within certificates_renewal, is recorded first where
// the record holds none for the host in that time, so the new one counts as
// the renewal the authority takes it for.
func domains_cache_record(ctx context.Context, cache autocert.Cache, host string) {
	if !certificates_renewing(host) {
		if issued, _ := domains_cache_issued(ctx, cache, host); !issued.IsZero() && time.Since(issued) < certificates_renewal {
			certificates_note(host, issued.Unix())
		}
	}
	certificates_record(host)
}

// domains_cache_issued reads what a certificate cache holds for host, of
// either kind (domains_certificate_entry): when the latest certificate it
// holds was issued, zero where none can be read, and until when one the
// manager would serve rather than order another is valid, zero where none is.
func domains_cache_issued(ctx context.Context, cache autocert.Cache, host string) (issued time.Time, until time.Time) {
	for _, entry := range []string{host, host + "+rsa"} {
		data, err := cache.Get(ctx, entry)
		if err != nil {
			continue
		}
		leaf, valid := domains_cache_leaf(data, entry)
		if leaf == nil {
			continue
		}
		if leaf.NotBefore.After(issued) {
			issued = leaf.NotBefore
		}
		if valid && leaf.NotAfter.After(until) {
			until = leaf.NotAfter
		}
	}
	return issued, until
}

// domains_cache_leaf reads a certificate stored under an entry of the cache
// as the manager reads one: its leaf, nil where it holds none that parses, and
// whether the manager would serve it now rather than order another - within
// its validity, for the entry's name, its key the pair of the leaf's and of
// the kind the entry is kept for.
func domains_cache_leaf(data []byte, entry string) (*x509.Certificate, bool) {
	host, _ := domains_certificate_entry(entry)
	var leaf *x509.Certificate
	for rest := data; len(rest) > 0; {
		block, more := pem.Decode(rest)
		if block == nil {
			break
		}
		rest = more
		if block.Type == "CERTIFICATE" {
			leaf, _ = x509.ParseCertificate(block.Bytes)
			break
		}
	}
	if leaf == nil {
		return nil, false
	}
	if _, err := tls.X509KeyPair(data, data); err != nil {
		return leaf, false
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) || leaf.VerifyHostname(host) != nil {
		return leaf, false
	}
	switch leaf.PublicKey.(type) {
	case *rsa.PublicKey:
		return leaf, strings.HasSuffix(entry, "+rsa")
	case *ecdsa.PublicKey:
		return leaf, !strings.HasSuffix(entry, "+rsa")
	}
	return leaf, false
}

// domains_held keeps, for each name of each certificate cache's directory
// that a certificate the manager would serve was read or stored for, until
// when it is valid, so a handshake for a name the manager serves from its
// memory reads no file (domains_demand_renewal).
var domains_held = struct {
	sync.Mutex
	until map[string]time.Time
}{until: map[string]time.Time{}}

// domains_held_note keeps until when a name in a cache directory holds a
// certificate the manager would serve.
func domains_held_note(directory string, host string, until time.Time) {
	domains_held.Lock()
	defer domains_held.Unlock()
	key := directory + "\x00" + host
	if until.After(domains_held.until[key]) {
		domains_held.until[key] = until
	}
}

// domains_held_forget forgets what is kept of a name in a cache directory.
func domains_held_forget(directory string, host string) {
	domains_held.Lock()
	defer domains_held.Unlock()
	delete(domains_held.until, directory+"\x00"+host)
}

// domains_cache_directory is the directory a certificate cache keeps its
// entries in, "" for a cache that is not a directory.
func domains_cache_directory(cache autocert.Cache) string {
	switch c := cache.(type) {
	case domains_cache:
		return string(c.DirCache)
	case autocert.DirCache:
		return string(c)
	}
	return ""
}

// domains_certificate_entry reads the name of an entry in the certificate
// cache as autocert writes it: a certificate under its host name, "+rsa"
// after it for an RSA one, and a TLS-ALPN challenge's under "+token". host is
// the name the entry is kept for, "" for one kept for none (the account key,
// "acme_account+key", and an HTTP challenge's, under its token and
// "+http-01"); certificate is whether it is a certificate rather than a
// challenge's.
func domains_certificate_entry(entry string) (host string, certificate bool) {
	if name, found := strings.CutSuffix(entry, "+rsa"); found {
		return name, true
	}
	if name, found := strings.CutSuffix(entry, "+token"); found {
		return name, false
	}
	if strings.Contains(entry, "+") {
		return "", false
	}
	return entry, true
}

// domains_certificates_kept is the directory the manager keeps its
// certificates in: its own cache's, or with none running, the configured
// one.
func domains_certificates_kept() string {
	if domains_acme_manager != nil {
		if cache, ok := domains_acme_manager.Cache.(domains_cache); ok {
			return string(cache.DirCache)
		}
	}
	return domains_certificates()
}

// domains_certificates_forget removes from the certificate cache what is kept
// for a deleted domain's name and for each name under it that no row covers
// now (domain_certified) - its rooms host and its handles' hosts among them -
// and that automatic HTTPS has not taken up in the window: its certificates
// and a challenge's (domains_certificate_entry). The manager renews a
// certificate it has loaded until the server stops, and a renewal finding the
// cache empty orders anew; the order's TLS-ALPN challenge for a name with no
// row is not answered (domains_get_certificate), nor its HTTP challenge for
// one automatic HTTPS refuses, so nothing is issued for the name again.
func domains_certificates_forget(name string) {
	base := strings.TrimPrefix(domain_normalise(name), "*.")
	if base == "" {
		return
	}
	directory := domains_certificates_kept()
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	cache := autocert.DirCache(directory)
	for _, entry := range entries {
		host, _ := domains_certificate_entry(entry.Name())
		if entry.IsDir() || host == "" || (host != base && !strings.HasSuffix(host, "."+base)) {
			continue
		}
		if domain_certified(host) != nil || domains_automatic_taken(host) {
			continue
		}
		domains_held_forget(directory, host)
		if err := cache.Delete(context.Background(), entry.Name()); err != nil {
			warn("Certificates: unable to remove %s, kept for the deleted domain %s: %v", entry.Name(), name, err)
		}
	}
}

// domains_certificates_migrate copies an existing autocert cache from its old
// home under cache_dir, once. Without it every install re-issues every
// certificate and registers a fresh ACME account on upgrade. Never deletes; a
// failure is a warning.
func domains_certificates_migrate() {
	destination := domains_certificates_base()
	if entries, err := os.ReadDir(destination); err == nil && len(entries) > 0 {
		return // already migrated, or in use
	}
	source := filepath.Join(cache_dir, "certs")
	entries, err := os.ReadDir(source)
	if err != nil || len(entries) == 0 {
		return // nothing to bring across
	}

	if err := os.MkdirAll(destination, 0o700); err != nil {
		warn("Certificates: unable to create %s: %v", destination, err)
		return
	}
	moved := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		// 0600: the account key and the certificate private keys are in here.
		content, err := os.ReadFile(filepath.Join(source, entry.Name()))
		if err != nil {
			warn("Certificates: unable to read %s: %v", entry.Name(), err)
			continue
		}
		if err := os.WriteFile(filepath.Join(destination, entry.Name()), content, 0o600); err != nil {
			warn("Certificates: unable to write %s: %v", entry.Name(), err)
			continue
		}
		moved++
	}
	if moved == 0 {
		return
	}
	info("Certificates: moved %d file(s) from %s to %s, where the cache sweeper cannot delete them", moved, source, destination)
	// Only remove the source once everything is safely across; leaving it
	// would be harmless (the sweeper reaches it eventually) but it holds key
	// material in a directory that is deleted on a timer.
	if moved == len(entries) {
		if err := os.RemoveAll(source); err != nil {
			warn("Certificates: unable to remove %s after migrating: %v", source, err)
		}
	}
}

// domains_host_policy determines if we should provision a cert for a host: a
// registered domain, or a name with no row that automatic HTTPS has taken up
// in the window and would still take up (domains_automatic_policy). It takes
// no place, of automatic HTTPS nor for an order on demand: the manager asks it
// of every challenge request on port 80 too, which any client may send naming
// any host. A handshake takes its place before the manager is asked
// (domains_get_certificate), so a name it has not taken has no order whose
// challenge to answer, and is refused without a lookup.
func domains_host_policy(ctx context.Context, host string) error {
	if domain_certified(host) == nil && !domains_automatic_taken(host) {
		return fmt.Errorf("unknown domain: %s", host)
	}
	return domains_host_allowed(ctx, host, false)
}

// domains_host_allowed is the host policy, spending a place of automatic
// HTTPS for a name with no row only where take says so: a check of whether a
// certificate could be had spends none. A lookup it makes is charged to the
// server's budget alone (domains_automatic_budget).
func domains_host_allowed(ctx context.Context, host string, take bool) error {
	d := domain_certified(host)
	if d == nil {
		return domains_automatic_policy(ctx, host, "", take)
	}

	if setting_effective("domains_verification") == "true" && d.Verified == 0 {
		return fmt.Errorf("unverified domain: %s", host)
	}

	if d.TLS == 0 {
		return fmt.Errorf("tls disabled for domain: %s", host)
	}

	// A wildcard row is a pattern, not a host: nothing on this server answers
	// for an arbitrary name under it, so no certificate is requested on demand.
	// Any TLS handshake naming an invented subdomain would otherwise spend the
	// domain's weekly allowance at the certificate authority. A wildcard is
	// served from a hand-supplied certificate in domains.conf, which
	// domains_get_certificate consults before reaching this policy.
	if strings.HasPrefix(d.Domain, "*.") && !certificate_answered(host) {
		return fmt.Errorf("no certificate on demand under wildcard domain: %s", host)
	}

	// A name certified through a row not its own, the wildcard's answered
	// names among them, stops short of its registered domain's weekly
	// allowance at the default authority.
	if name := domains_automatic_name(host); domains_demanded(d, name) && domains_capped() {
		return domains_demand_check(ctx, name)
	}
	return nil
}

// domains_capped says whether certificates are asked of the default
// authority, whose allowance the cap on names asked for on demand and the
// record of certificates issued are kept for: another authority keeps limits
// of its own.
func domains_capped() bool {
	return domains_acme_directory() == ""
}

// domains_demand_renewal says whether an order for a name would spend none of
// its registered domain's allowance: the cache holds a certificate the manager
// serves, so none is ordered or one of the other kind is a renewal, or the
// record or the cache holds one issued for it within certificates_renewal, so
// the authority takes the order for a renewal.
func domains_demand_renewal(ctx context.Context, host string) bool {
	if domains_acme_manager == nil || domains_acme_manager.Cache == nil {
		return certificates_renewing(host)
	}
	cache := domains_acme_manager.Cache
	directory := domains_cache_directory(cache)
	now := time.Now()
	domains_held.Lock()
	until := domains_held.until[directory+"\x00"+host]
	domains_held.Unlock()
	if directory != "" && now.Before(until) {
		return true
	}
	if certificates_renewing(host) {
		return true
	}
	issued, until := domains_cache_issued(ctx, cache, host)
	if now.Before(until) {
		if directory != "" {
			domains_held_note(directory, host, until)
		}
		return true
	}
	return !issued.IsZero() && now.Sub(issued) < certificates_renewal
}

// === Certificates on demand ===
//
// A name certified through a row not its own - a wildcard row's match, or a
// handle's or the room service's host under its base row (domain_certified) -
// is asked for by anyone creating a handle or naming a host, each a new
// certificate, so such names stop at certificates_demand of their registered
// domain's weekly allowance at the authority, leaving the rest for the names
// registered by hand. A name already holding a certificate is served it, and
// one whose order would be a renewal is ordered without a count
// (domains_demand_renewal). A handshake for any other takes a place for its
// order (domains_demand_reserve), counted against the allowance until the
// handshake ends, by when a certificate issued is recorded (domains_cache):
// orders for several names run at once, and the authority's validation of
// each passes the policy by. A name has one order at a time: a handshake for
// it while one is under way waits for that to end, so its own, of the other
// kind, is the renewal of the certificate the first brought.

// domains_demand_orders holds, for each name with an order under way, what is
// closed when that order's handshake ends, and domains_demand_told keeps when
// the owner was last told of a refusal under each registered domain; both
// held under domains_demand_lock.
var (
	domains_demand_orders = map[string]chan struct{}{}
	domains_demand_told   = map[string]time.Time{}
	domains_demand_lock   sync.Mutex
)

// domains_demanded says whether a name, as domain_normalise writes it, is
// certified through a row not its own.
func domains_demanded(d *domain, name string) bool {
	return domain_normalise(d.Domain) != name
}

// domains_spent is the refusal of a name asked for on demand: figure is how
// much of the allowance of site, its registered domain, is spent or held by
// orders under way for other names.
type domains_spent struct {
	name   string
	site   string
	figure int
}

func (e *domains_spent) Error() string {
	return fmt.Sprintf("the certificates on demand under %s are spent for now: %s", e.site, e.name)
}

// domains_demand_check is the policy for a name asked for on demand: one
// holding a certificate, one whose order would be a renewal, or one with an
// order under way passes without a count; any other only while the allowance
// is not spent (domains_demand_refusal).
func domains_demand_check(ctx context.Context, name string) error {
	if domains_demand_renewal(ctx, name) {
		return nil
	}
	domains_demand_lock.Lock()
	_, holding := domains_demand_orders[name]
	domains_demand_lock.Unlock()
	if holding {
		return nil
	}
	site := domains_automatic_site(name)
	spent := certificates_spent(site)
	domains_demand_lock.Lock()
	defer domains_demand_lock.Unlock()
	return domains_demand_refusal(name, site, spent)
}

// domains_demand_refusal refuses a name where what its registered domain site
// has spent and the orders under way for other names under it reach
// certificates_demand. The caller holds domains_demand_lock.
func domains_demand_refusal(name string, site string, spent int) error {
	figure := spent
	for other := range domains_demand_orders {
		if other != name && domains_automatic_site(other) == site {
			figure++
		}
	}
	if figure >= certificates_demand {
		return &domains_spent{name: name, site: site, figure: figure}
	}
	return nil
}

// domains_demand_reserve takes a place for the order of a name asked for on
// demand at a handshake naming it, once the policy passes it, so a name it
// refuses never waits on the lock; the allowance is counted again under the
// lock, so orders begun at once cannot all pass at the last place. A
// handshake for a name with an order under way waits for that order's
// handshake to end, then goes on without a place where the name now holds a
// certificate (domains_demand_renewal), or tries for the place again. A
// refusal is told (domains_demand_tell). What it returns gives the place
// back.
func domains_demand_reserve(ctx context.Context, host string) (func(), error) {
	name := domains_automatic_name(host)
	site := domains_automatic_site(name)
	for {
		if err := domains_host_policy(ctx, host); err != nil {
			domains_demand_tell(err)
			return nil, err
		}
		domains_demand_lock.Lock()
		under, ordering := domains_demand_orders[name]
		if !ordering {
			if err := domains_demand_refusal(name, site, certificates_spent(site)); err != nil {
				domains_demand_lock.Unlock()
				domains_demand_tell(err)
				return nil, err
			}
			ended := make(chan struct{})
			domains_demand_orders[name] = ended
			domains_demand_lock.Unlock()
			return func() {
				domains_demand_lock.Lock()
				delete(domains_demand_orders, name)
				domains_demand_lock.Unlock()
				close(ended)
			}, nil
		}
		domains_demand_lock.Unlock()
		select {
		case <-under:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if domains_demand_renewal(ctx, name) {
			return func() {}, nil
		}
	}
}

// domains_demand_tell tells the owner of a handshake refused because the
// allowance on demand is spent, once an hour for each registered domain. A
// check of whether a certificate could be had (web_https_serves), which
// anyone may set off, tells nothing.
func domains_demand_tell(err error) {
	var refusal *domains_spent
	if !errors.As(err, &refusal) {
		return
	}
	now := time.Now()
	domains_demand_lock.Lock()
	if now.Sub(domains_demand_told[refusal.site]) < time.Hour {
		domains_demand_lock.Unlock()
		return
	}
	domains_demand_told[refusal.site] = now
	domains_demand_lock.Unlock()
	warn("Certificates for names asked for on demand under %s are refused: %d of the %d the authority issues there in a week are spent or on order, and the rest are kept for the names registered by hand", refusal.site, refusal.figure, certificates_limit)
}

// === Automatic HTTPS ===
//
// A server serving HTTPS sets it up for any name it is reached by that has no
// row, for as long as it runs, where the name resolves to a public address of
// this machine and no domain shares its registrable domain: the certificate
// is ordered at the first handshake naming it, and once issued the name is
// registered as a verified domain, marked automatic. Such a domain serves
// HTTPS only, offering no handles until an administrator routes it to an
// owner or opens it to everyone (handle_domains). An order that fails leaves
// no row, and once an administrator deletes a domain no name under its
// registrable domain is set up until one is registered by hand
// (domains_automatic_refused).

// domains_automatic_maximum is how many names automatic HTTPS takes up in one
// domains_automatic_window, across the server. One name per registrable
// domain is set up (domains_automatic_shared), but anyone may point names
// under several at the server, each spending the certificate authority's
// allowance of new orders (300 in three hours an account) that the owner's
// own domains renew from.
const (
	domains_automatic_maximum = 5
	domains_automatic_window  = time.Hour
	// domains_automatic_timeout bounds the lookup of a name, which a
	// handshake waits on.
	domains_automatic_timeout = 3 * time.Second
	// domains_automatic_kept is how long a name's lookup outcome is kept
	// (domains_automatic_outcomes) where the resolver answered,
	// domains_automatic_retry where the lookup failed or timed out, which
	// may pass, and domains_automatic_capacity how many names' outcomes at
	// most.
	domains_automatic_kept     = 5 * time.Minute
	domains_automatic_retry    = 30 * time.Second
	domains_automatic_capacity = 1024
)

// domains_automatic_lookup resolves a name for the check that it leads to this
// machine. A variable so tests need no DNS.
var domains_automatic_lookup = net.DefaultResolver.LookupHost

// domains_automatic_now is the clock the window is kept by. A variable so
// tests can move it.
var domains_automatic_now = time.Now

// domains_automatic_names are the names taken up in the current window, each
// with when it was taken and whether its order then failed; held under
// domains_automatic_lock.
var (
	domains_automatic_names = map[string]domains_automatic_entry{}
	domains_automatic_lock  sync.Mutex
)

// domains_automatic_entry is a name taken up: when, and whether its order
// failed, which refuses the name until its window has passed rather than
// letting each handshake order it again.
type domains_automatic_entry struct {
	taken  time.Time
	failed bool
}

// domains_automatic_outcomes keeps whether each name looked up leads to this
// machine (domains_automatic_reaches), for domains_automatic_kept, or
// domains_automatic_retry for a lookup that failed, so neither a handshake
// nor a plain request waits on the same name's lookup again; at most
// domains_automatic_capacity names, held under
// domains_automatic_outcomes_lock.
var (
	domains_automatic_outcomes      = map[string]domains_automatic_outcome{}
	domains_automatic_outcomes_lock sync.Mutex
)

// domains_automatic_outcome is a name's lookup outcome: whether it leads to
// this machine, and until when it is kept.
type domains_automatic_outcome struct {
	reaches bool
	expires time.Time
}

// domains_automatic_running are the lookups under way, each closed once its
// outcome is kept, so a burst of handshakes naming one name waits on one
// lookup; held under domains_automatic_outcomes_lock.
var domains_automatic_running = map[string]chan struct{}{}

// domains_automatic_lookups bounds the lookups of names automatic HTTPS holds
// no outcome for, which anyone causes by naming a host in a handshake, so the
// server's resolver cannot be driven to query a third party's name servers
// without end: 60 a minute across the server, keyed "", and of those
// domains_automatic_share 10 a minute from one address (rate_limit_prefix). A
// name past either is refused without a lookup. A name taken up already is
// bounded by the window, and spends neither.
var (
	domains_automatic_lookups = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 60, window: 60}
	domains_automatic_share   = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 10, window: 60}
)

// domains_automatic_source is the address a handshake came from, as
// domains_automatic_share keys it, or "" where it is not known.
func domains_automatic_source(hello *tls.ClientHelloInfo) string {
	if hello == nil || hello.Conn == nil || hello.Conn.RemoteAddr() == nil {
		return ""
	}
	address := hello.Conn.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(address); err == nil {
		address = host
	}
	return rate_limit_prefix(address)
}

// domains_automatic_budget charges a lookup of a name to the server's budget
// and the source's share of it (domains_automatic_lookups), answering whether
// both had room; neither is spent where either had none.
func domains_automatic_budget(source string) bool {
	charges := []rate_limit_charge{{limiter: domains_automatic_lookups, key: ""}}
	if source != "" {
		charges = append([]rate_limit_charge{{limiter: domains_automatic_share, key: source}}, charges...)
	}
	return rate_limit_take(charges)
}

// domains_automatic_policy says whether automatic HTTPS takes up a name with
// no row, as the host policy asks of one: a host name (not an address,
// localhost or a name under no public suffix) under no wildcard row, with no
// domain sharing its registrable domain, not refused by an administrator,
// with a place left in the window, which resolves to a public address of
// this machine (domains_automatic_reaches), looked up within the budget
// source's share of it allows. Only a name passing every check takes a place,
// and only where take says so; one taken already passes again unless its
// order failed.
func domains_automatic_policy(ctx context.Context, host string, source string, take bool) error {
	name := domains_automatic_name(host)
	if !domains_automatic_eligible(name) {
		return fmt.Errorf("unknown domain: %s", host)
	}
	if err := domains_automatic_guard(name, false); err != nil {
		return err
	}
	reaches, err := domains_automatic_reaches(ctx, name, source)
	if err != nil {
		return err
	}
	if !reaches {
		return fmt.Errorf("unknown domain, not resolving to this server: %s", host)
	}
	if take {
		return domains_automatic_guard(name, true)
	}
	return nil
}

// domains_automatic_name is a host as automatic HTTPS keeps it: without a
// port, as domain_normalise writes it.
func domains_automatic_name(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return domain_normalise(host)
}

// domains_automatic_eligible says whether a name may be taken up by its shape
// and the rows: a host name under a top-level domain of the public DNS, which
// the certificate authority issues for (not a local one such as .lan), and
// not itself a public suffix; not an address, not localhost, neither
// registered nor under a wildcard row, which is a pattern served from a
// hand-supplied certificate (domains_host_allowed), with no domain sharing
// its registrable domain (domains_automatic_shared), and not refused by an
// administrator (domains_automatic_refused).
func domains_automatic_eligible(name string) bool {
	if name == "" || strings.HasPrefix(name, "*.") || !domain_name_valid(name) || net.ParseIP(name) != nil {
		return false
	}
	if name == "localhost" || strings.HasSuffix(name, ".localhost") || !strings.Contains(name, ".") {
		return false
	}
	if _, icann := publicsuffix.PublicSuffix(name[strings.LastIndex(name, ".")+1:]); !icann {
		return false
	}
	if suffix, _ := publicsuffix.PublicSuffix(name); suffix == name {
		return false
	}
	return domain_lookup(name) == nil && !domains_automatic_shared(name) && !domains_automatic_refused(name)
}

// domains_automatic_site is a name's registrable domain, the name itself
// where it has none.
func domains_automatic_site(name string) string {
	if site, err := publicsuffix.EffectiveTLDPlusOne(strings.TrimPrefix(name, "*.")); err == nil {
		return site
	}
	return name
}

// domains_automatic_shared says whether a domain, a wildcard included, shares
// a name's registrable domain: automatic HTTPS sets up one name in each, so
// names under a domain registered already are never set up, and a wildcard
// DNS record yields at most one domain for each registrable domain it covers.
// A table that cannot be read shares every name.
func domains_automatic_shared(name string) bool {
	site := domains_automatic_site(name)
	rows, err := db_open("db/domains.db").rows("select domain from domains where domain=? collate nocase or domain like ?", site, "%."+site)
	if err != nil {
		return true
	}
	for _, row := range rows {
		if domains_automatic_site(domain_normalise(row_string(row, "domain"))) == site {
			return true
		}
	}
	return false
}

// domains_automatic_refused says whether an administrator deleted a domain
// under a name's registrable domain (api_domain_delete): automatic HTTPS sets
// up no name under it until one is registered by hand, so a wildcard DNS
// record cannot have a sibling of the deleted name set up in its place. A
// table that cannot be read refuses every name.
func domains_automatic_refused(name string) bool {
	refused, err := db_open("db/domains.db").exists("select 1 from refusals where domain=?", domains_automatic_site(name))
	return err != nil || refused
}

// domains_automatic_reaches says whether a name resolves to a public address
// of this machine (domains_automatic_public): its addresses meet those of the
// machine (domains_machine). A loopback or private answer is no address the
// certificate authority could reach, and stands for nothing, but for a
// loopback answer for the machine's own name (domains_machine_names), which
// a hosts file gives it - Debian and Ubuntu map it to 127.0.1.1 - in place of
// its public addresses. The outcome is kept for domains_automatic_kept where
// the resolver answered, and for domains_automatic_retry where the lookup
// failed or timed out. A name being looked up already waits on that lookup;
// any other name not taken up is looked up only within the budget
// (domains_automatic_budget), and refused where it has no room.
func domains_automatic_reaches(ctx context.Context, name string, source string) (bool, error) {
	taken := domains_automatic_taken(name)
	var done chan struct{}
	for done == nil {
		now := domains_automatic_now()
		domains_automatic_outcomes_lock.Lock()
		outcome, kept := domains_automatic_outcomes[name]
		if kept && now.Before(outcome.expires) {
			domains_automatic_outcomes_lock.Unlock()
			return outcome.reaches, nil
		}
		if running, found := domains_automatic_running[name]; found {
			domains_automatic_outcomes_lock.Unlock()
			select {
			case <-running:
				continue
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		if !taken && !domains_automatic_budget(source) {
			domains_automatic_outcomes_lock.Unlock()
			return false, fmt.Errorf("too many new names looked up: %s", name)
		}
		done = make(chan struct{})
		domains_automatic_running[name] = done
		domains_automatic_outcomes_lock.Unlock()
	}
	// The waiters are woken however the lookup ends, once its outcome is
	// kept where it was had.
	defer func() {
		domains_automatic_outcomes_lock.Lock()
		delete(domains_automatic_running, name)
		domains_automatic_outcomes_lock.Unlock()
		close(done)
	}()
	reaches, answered := domains_automatic_resolves(ctx, name)
	now := domains_automatic_now()
	expires := now.Add(domains_automatic_kept)
	if !answered {
		expires = now.Add(domains_automatic_retry)
	}
	domains_automatic_outcomes_lock.Lock()
	defer domains_automatic_outcomes_lock.Unlock()
	if len(domains_automatic_outcomes) >= domains_automatic_capacity {
		oldest := ""
		for held, entry := range domains_automatic_outcomes {
			if !now.Before(entry.expires) {
				delete(domains_automatic_outcomes, held)
			} else if oldest == "" || entry.expires.Before(domains_automatic_outcomes[oldest].expires) {
				oldest = held
			}
		}
		if len(domains_automatic_outcomes) >= domains_automatic_capacity {
			delete(domains_automatic_outcomes, oldest)
		}
	}
	domains_automatic_outcomes[name] = domains_automatic_outcome{reaches: reaches, expires: expires}
	return reaches, nil
}

// domains_automatic_resolves looks a name up, within
// domains_automatic_timeout, and says whether a public address it resolves to
// is one of the machine's, or, for the machine's own name, whether a
// loopback address it resolves to stands for a public address the machine
// has; and whether the resolver answered, the lookup neither failing nor
// timing out.
func domains_automatic_resolves(ctx context.Context, name string) (bool, bool) {
	ctx, cancel := context.WithTimeout(ctx, domains_automatic_timeout)
	defer cancel()
	found, err := domains_automatic_lookup(ctx, name)
	if err != nil {
		return false, false
	}
	if len(found) == 0 {
		return false, true
	}
	own := map[string]bool{}
	for _, address := range domains_machine() {
		if ip := net.ParseIP(address); ip != nil && domains_automatic_public(ip) {
			own[ip.String()] = true
		}
	}
	loopback := false
	for _, address := range found {
		ip := net.ParseIP(address)
		if ip == nil {
			continue
		}
		// own holds public addresses only, so an answer found in it is
		// public.
		if ip.IsLoopback() {
			loopback = true
		} else if own[ip.String()] {
			return true, true
		}
	}
	return loopback && len(own) > 0 && slices.Contains(domains_machine_names(), name), true
}

// domains_machine_names are this machine's own host names, as
// domain_normalise writes them: its host name, and the canonical name the
// resolver gives it - the fully qualified name a hosts file lists first on
// its line - read once. A variable so tests can give their own.
var domains_machine_names = func() []string {
	domains_machine_names_once.Do(func() {
		hostname, err := os.Hostname()
		if err != nil || domain_normalise(hostname) == "" {
			return
		}
		domains_machine_names_found = []string{domain_normalise(hostname)}
		ctx, cancel := context.WithTimeout(context.Background(), domains_automatic_timeout)
		defer cancel()
		if canonical, err := net.DefaultResolver.LookupCNAME(ctx, hostname); err == nil {
			if name := domain_normalise(canonical); name != "" && name != domains_machine_names_found[0] {
				domains_machine_names_found = append(domains_machine_names_found, name)
			}
		}
	})
	return domains_machine_names_found
}

// domains_machine_names_found holds what domains_machine_names read, once.
var (
	domains_machine_names_once  sync.Once
	domains_machine_names_found []string
)

// domains_automatic_cgnat is the carrier-grade NAT block (RFC 6598), which
// net.IP's IsPrivate does not cover.
var domains_automatic_cgnat = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// domains_automatic_public says whether an address may stand for this
// machine in the automatic check: not unspecified, loopback, private (RFC
// 1918 and unique local), link-local or carrier-grade NAT, none of which the
// certificate authority reaches.
func domains_automatic_public(ip net.IP) bool {
	return !ip.IsUnspecified() && !ip.IsLoopback() && !ip.IsPrivate() && !ip.IsLinkLocalUnicast() && !domains_automatic_cgnat.Contains(ip)
}

// domains_machine lists this machine's addresses: those on its interfaces
// (domain_interfaces), and the public addresses the P2P layer has learnt from
// the peers that reach it, which a machine behind a 1:1 NAT has on none of
// them (domains_listened).
func domains_machine() []string {
	out := domain_interfaces()
	if net_me != nil {
		out = append(out, domains_listened(net_me.Addrs())...)
	}
	return out
}

// domains_listened is the addresses of the P2P layer's own: a relay
// circuit's address is the relay's, not this machine's.
func domains_listened(addresses []multiaddr.Multiaddr) []string {
	out := []string{}
	for _, a := range addresses {
		if _, err := a.ValueForProtocol(multiaddr.P_CIRCUIT); err == nil {
			continue
		}
		if ip := net_address_ip(a); ip != "" {
			out = append(out, ip)
		}
	}
	return out
}

// domains_automatic_guard keeps the window: a name taken already in it passes
// unless its order failed, and a new name passes while fewer than
// domains_automatic_maximum are taken and none under its registrable domain
// is, taking a place where take says so.
func domains_automatic_guard(name string, take bool) error {
	domains_automatic_lock.Lock()
	defer domains_automatic_lock.Unlock()
	now := domains_automatic_now()
	for held, entry := range domains_automatic_names {
		if now.Sub(entry.taken) >= domains_automatic_window {
			delete(domains_automatic_names, held)
		}
	}
	if entry, held := domains_automatic_names[name]; held {
		if entry.failed {
			return fmt.Errorf("certificate order for %s failed within the hour", name)
		}
		return nil
	}
	if len(domains_automatic_names) >= domains_automatic_maximum {
		return fmt.Errorf("too many new domains set up in the hour: %s", name)
	}
	site := domains_automatic_site(name)
	for held := range domains_automatic_names {
		if domains_automatic_site(held) == site {
			return fmt.Errorf("another name under %s set up in the hour: %s", site, name)
		}
	}
	if take {
		domains_automatic_names[name] = domains_automatic_entry{taken: now}
	}
	return nil
}

// domains_automatic_taken says whether automatic HTTPS took up a name in the
// window: one whose certificate is ordered, its challenge answered and the
// certificate stored before its row is registered (domains_automatic_settle).
func domains_automatic_taken(host string) bool {
	name := domains_automatic_name(host)
	domains_automatic_lock.Lock()
	defer domains_automatic_lock.Unlock()
	entry, held := domains_automatic_names[name]
	return held && domains_automatic_now().Sub(entry.taken) < domains_automatic_window
}

// domains_automatic_settle follows a handshake for a name with no row to its
// end: a certificate presented registers the name, verified, as a domain
// (domains_automatic_register); an error marks a name taken up as failed for
// the rest of its window. A TLS-ALPN challenge's handshake is the authority's
// validation of an order still running, and settles nothing.
func domains_automatic_settle(hello *tls.ClientHelloInfo, err error) {
	if len(hello.SupportedProtos) == 1 && hello.SupportedProtos[0] == acme.ALPNProto {
		return
	}
	name := domains_automatic_name(hello.ServerName)
	if err == nil {
		domains_automatic_register(name)
		return
	}
	domains_automatic_lock.Lock()
	defer domains_automatic_lock.Unlock()
	if entry, held := domains_automatic_names[name]; held {
		entry.failed = true
		domains_automatic_names[name] = entry
	}
}

// domains_automatic_register registers a name automatic HTTPS has a
// certificate for, through domain_register as every domain is, and marks it
// verified, as its certificate shows it leads here (domains_verification
// would otherwise refuse it), and automatic, offering no handles until an
// administrator routes or opens it (handle_domains). Once only: a name
// registered meanwhile, or one under a registrable domain another took
// meanwhile, is left alone.
func domains_automatic_register(name string) {
	held := lock("domains automatic")
	held.Lock()
	defer held.Unlock()
	if !domains_automatic_eligible(name) {
		return
	}
	// Written verified and automatic in the one statement: a row open even
	// for a moment, or for good after a stop between two writes, would offer
	// handles on a name no administrator opened.
	if _, err := domain_insert(name, true); err != nil {
		warn("Unable to register domain %s after its certificate was issued: %v", name, err)
		return
	}
	info("Registered domain %s, reached here with a certificate issued for it", name)
}

// certificate_answerers say which names under a wildcard domain something on
// this server answers for, so a certificate may be requested for them: the
// handle registry for a handle's host on Bluesky, an engine for a host it
// serves (XMPP's rooms), and the app a domain routes to through a manifest
// function it declares. Engines register theirs at startup.
var certificate_answerers = []func(host string) bool{handle_host_answers, certificate_app_answers}

// certificate_answer adds an answerer.
func certificate_answer(f func(host string) bool) {
	certificate_answerers = append(certificate_answerers, f)
}

// certificate_answered reports whether any answerer claims a host.
func certificate_answered(host string) bool {
	for _, f := range certificate_answerers {
		if f(host) {
			return true
		}
	}
	return false
}

// certificate_app_answers asks the app a wildcard domain's root routes to,
// through the manifest function "domain/certificate" if it declares one, run
// as the server in the route owner's context with the host as its argument. A
// truthy answer claims the host.
func certificate_app_answers(host string) bool {
	match := domain_match(host, &url.URL{Path: "/"})
	if match == nil || match.route == nil || match.route.Method != "app" || match.route.Owner == "" {
		return false
	}
	owner := user_by_uid(match.route.Owner)
	if owner == nil {
		return false
	}
	a := app_by_any(owner, match.route.Target)
	if a == nil {
		return false
	}
	av := a.active(owner)
	if av == nil {
		return false
	}
	if _, declared := av.Functions["domain/certificate"]; !declared {
		return false
	}
	answer, err := app_call_as_server(owner, a, "domain/certificate", Map{"host": host})
	if err != nil {
		return false
	}
	claimed, _ := answer.(bool)
	return claimed
}

// domains_load_certs loads manual certificates from domains.conf if configured.
// On Windows domains.conf, and each certificate and key it names, is judged as
// mochi.conf is before it is read (ini_check): an account that could replace
// one, or the way to it, could have the server present its certificate with
// its key. A key is refused too when another account may read it
// (ini_secret); a certificate is public. A file holding both is judged as the
// key it is.
func domains_load_certs() error {
	path := ini_string("files", "domains", "")
	if path == "" {
		return nil
	}

	err := ini_served(path, false, "domains in the [files] section of mochi.conf")
	if err == nil {
		_, err = os.Stat(path)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("domains.conf not found: %s", path)
	}
	if err != nil {
		return err
	}

	cfg, err := ini_parse(path)
	if err != nil {
		return err
	}

	domains_certs = make(map[string]*tls.Certificate)

	for _, section := range cfg.Sections() {
		name := section.Name()
		if name == "DEFAULT" {
			continue
		}

		cert_path := section.Key("certificate").String()
		key_path := section.Key("key").String()

		if cert_path == "" || key_path == "" {
			return fmt.Errorf("domain %s: certificate and key required", name)
		}
		if err := ini_served(cert_path, false, fmt.Sprintf("certificate in the [%s] section of %s", name, path)); err != nil {
			return fmt.Errorf("domain %s: %w", name, err)
		}
		if err := ini_served(key_path, true, fmt.Sprintf("key in the [%s] section of %s", name, path)); err != nil {
			return fmt.Errorf("domain %s: %w", name, err)
		}

		cert, err := tls.LoadX509KeyPair(cert_path, key_path)
		if err != nil {
			return fmt.Errorf("domain %s: %v", name, err)
		}

		domains_certs[name] = &cert
		info("loaded certificate for %s", name)
	}

	return nil
}

// domains_get_certificate returns the TLS certificate for a domain. A name
// with no row that automatic HTTPS takes up takes its place here, at a
// handshake that is not the authority's TLS-ALPN validation, and goes to the
// manager as well; its handshake's end registers or refuses it
// (domains_automatic_settle). The authority's validation of a name with no
// row is answered only for one taken up in the window, whose order it is: the
// manager renews a certificate it has loaded whatever the policy says, so a
// domain deleted since would otherwise have one issued again at its renewal.
// A name asked for on demand whose order would spend the allowance
// (domains_demand_renewal) takes a place for its order here too, given back
// at the handshake's end (domains_demand_reserve).
func domains_get_certificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	host := hello.ServerName

	if cert := domains_manual_cert(host); cert != nil {
		return cert, nil
	}

	d := domain_certified(host)
	if d != nil && d.TLS == 0 {
		return nil, fmt.Errorf("tls disabled for domain: %s", host)
	}

	if domains_acme_manager == nil {
		return nil, fmt.Errorf("no certificate for %s", host)
	}
	ctx := context.Background()
	if c := hello.Context(); c != nil {
		ctx = c
	}
	challenge := len(hello.SupportedProtos) == 1 && hello.SupportedProtos[0] == acme.ALPNProto
	if d == nil && challenge && !domains_automatic_taken(host) {
		return nil, fmt.Errorf("no certificate ordered for %s", host)
	}
	if d == nil && !challenge {
		if err := domains_automatic_policy(ctx, host, domains_automatic_source(hello), true); err != nil {
			return nil, err
		}
	}
	if name := domains_automatic_name(host); d != nil && !challenge && domains_demanded(d, name) && domains_capped() && !domains_demand_renewal(ctx, name) {
		release, err := domains_demand_reserve(ctx, host)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	certificate, err := domains_acme_manager.GetCertificate(hello)
	if d == nil {
		domains_automatic_settle(hello, err)
	}
	return certificate, err
}

// domains_manual_cert looks up a manual certificate from domains.conf
func domains_manual_cert(host string) *tls.Certificate {
	if domains_certs == nil {
		return nil
	}

	if cert, ok := domains_certs[host]; ok {
		return cert
	}

	if idx := strings.Index(host, "."); idx > 0 {
		wildcard := "*" + host[idx:]
		if cert, ok := domains_certs[wildcard]; ok {
			return cert
		}
	}

	return nil
}

// domain_lookup finds a domain entry by host (exact or wildcard). A host name
// is compared as domain_normalise writes it, so ALICE.ORG and alice.org. both
// reach the row for alice.org.
func domain_lookup(host string) *domain {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = domain_normalise(host)

	d := domain_stored(host)
	if d != nil {
		return d
	}

	if idx := strings.Index(host, "."); idx > 0 {
		wildcard := "*" + host[idx:]
		d = domain_stored(wildcard)
		if d != nil {
			return d
		}
	}

	return nil
}

// domain_normalise writes a host name or a "*." pattern as domains are stored
// and compared: lowercase, without the one trailing dot a fully qualified name
// may carry, and an internationalised name in its ASCII form, as it arrives in
// a request. A name the ASCII conversion refuses is returned with only its
// ASCII letters lowercased, for domain_name_valid to refuse: Go lowercases İ
// and the Kelvin sign to ASCII letters, which would make a valid name of it.
func domain_normalise(name string) string {
	name = strings.TrimSuffix(strings.TrimSpace(name), ".")
	wildcard := strings.HasPrefix(name, "*.")
	if wildcard {
		name = name[2:]
	}
	// In the form a client dials it, IDNA before any lowercasing: Go lowercases
	// İ to an ASCII i, where IDNA maps it to i with a combining dot, so a name
	// lowercased first is stored as another domain than the one it reaches.
	if host := url_host(name); host != "" {
		name = host
	} else {
		name = strings.Map(func(r rune) rune {
			if 'A' <= r && r <= 'Z' {
				return r + 'a' - 'A'
			}
			return r
		}, name)
	}
	if wildcard {
		return "*." + name
	}
	return name
}

// domain_name_valid reports whether a normalised name is a host name - labels
// of letters, digits and inner hyphens, each of at most 63 characters, 253 in
// all - or "*." and one.
func domain_name_valid(name string) bool {
	name = strings.TrimPrefix(name, "*.")
	if name == "" || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
				return false
			}
		}
	}
	return true
}

// domain_stored is the row for a normalised name: stored so, or stored in
// another case before names were normalised.
func domain_stored(name string) *domain {
	if d := domain_get(name); d != nil {
		return d
	}
	db := db_open("db/domains.db")
	var d domain
	if !db.scan(&d, "select * from domains where domain=? collate nocase", name) {
		return nil
	}
	return &d
}

// domain_certified is the domain a certificate for a host is asked under: the
// host's own, else for a name an engine answers under one of the server's
// domains - XMPP's room service, rooms.<domain>, and a hosted Bluesky
// account's handle, <handle>.<domain> - that domain's, against whose weekly
// allowance it counts.
func domain_certified(host string) *domain {
	if d := domain_lookup(host); d != nil {
		return d
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if base := xmpp_room_base(host); base != "" {
		return domain_lookup(base)
	}
	if base := atproto_handle_base(host); base != "" {
		return domain_lookup(base)
	}
	return nil
}

// domain_served says whether the server itself answers for a host: a domain
// of its own, exactly or by wildcard, served as domain_match serves it -
// verified, or merely registered where the owner has switched
// domains_verification off.
func domain_served(host string) bool {
	d := domain_lookup(host)
	return d != nil && (d.Verified == 1 || setting_effective("domains_verification") != "true")
}

// domain_hosted says whether the server serves a host by a row of its own,
// not by a wildcard row's match: one a handle, an account or a client key may
// be on. The row is served as domain_match serves it: verified, or merely
// registered where the owner has switched domains_verification off.
func domain_hosted(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = domain_normalise(host)
	if host == "" || strings.HasPrefix(host, "*.") {
		return false
	}
	d := domain_stored(host)
	return d != nil && (d.Verified == 1 || setting_effective("domains_verification") != "true")
}

// domain_get retrieves a domain by name
func domain_get(name string) *domain {
	db := db_open("db/domains.db")
	var d domain
	if !db.scan(&d, "select * from domains where domain=?", name) {
		return nil
	}
	return &d
}

// domain_list returns all domains
func domain_list() []domain {
	db := db_open("db/domains.db")
	var domains []domain
	db.scans(&domains, "select * from domains order by domain")
	return domains
}

// domain_register creates a new domain entry, under the name as
// domain_normalise writes it. Anything that is not a host name or a "*."
// pattern is refused: a space, a port or a scheme would be stored and never
// match a request.
func domain_register(name string) (*domain, error) {
	return domain_insert(name, false)
}

// domain_insert writes a new domain's row whole, so no reader sees it in a
// state it was not registered in: by hand unverified, or, automatic, as
// automatic HTTPS registers it, verified and automatic.
func domain_insert(name string, automatic bool) (*domain, error) {
	name = domain_normalise(name)
	if !domain_name_valid(name) {
		return nil, fmt.Errorf("invalid domain name")
	}
	if domain_stored(name) != nil {
		return nil, fmt.Errorf("domain already exists")
	}

	db := db_open("db/domains.db")
	n := now()
	token := random_alphanumeric(32)

	statement := "insert into domains (domain, verified, token, tls, created, updated) values (?, 0, ?, 1, ?, ?)"
	if automatic {
		statement = "insert into domains (domain, verified, automatic, token, tls, created, updated) values (?, 1, 1, ?, 1, ?, ?)"
	}
	if err := db.exec_e(statement, name, token, n, n); err != nil {
		return nil, err
	}

	return domain_get(name), nil
}

// Valid column names for domain updates
var domain_update_columns = map[string]bool{"verified": true, "tls": true, "automatic": true}

// domain_update updates a domain entry.
func domain_update(name string, updates map[string]any) error {
	if len(updates) == 0 {
		return nil
	}

	db := db_open("db/domains.db")
	var sets []string
	var args []any
	for k, v := range updates {
		if !domain_update_columns[k] {
			return fmt.Errorf("invalid column: %s", k)
		}
		sets = append(sets, k+"=?")
		args = append(args, v)
	}
	sets = append(sets, "updated=?")
	args = append(args, now())
	args = append(args, name)

	return db.exec_e("update domains set "+strings.Join(sets, ", ")+" where domain=?", args...)
}

// domain_delete removes a domain, its routes and its delegations, together
// or not at all, and the certificates kept for its names
// (domains_certificates_forget): the same name registered again starts with
// no delegate the deleted one had. The name is found as domain_register
// stores it, whatever its case or trailing dot, and the row as domain_stored
// finds it; none is the not-found error.
func domain_delete(name string) error {
	d := domain_stored(domain_normalise(name))
	if d == nil {
		return fmt.Errorf("domain not found")
	}
	db := db_open("db/domains.db")
	tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range []string{"routes", "delegations", "domains"} {
		if _, err := tx.Exec("delete from "+table+" where domain=?", d.Domain); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	domains_certificates_forget(d.Domain)
	return nil
}

// domain_records looks up a name's TXT records. A variable so tests can stand
// in for the resolver.
var domain_records = net.LookupTXT

// domain_verify checks DNS TXT record for domain verification
func domain_verify(name string) (bool, error) {
	d := domain_get(name)
	if d == nil {
		return false, fmt.Errorf("domain not found")
	}

	lookup_name := strings.TrimPrefix(name, "*.")

	records, err := domain_records("_mochi-verify." + lookup_name)
	if err != nil {
		// No record yet is the usual state before the operator has published
		// it, and answers "not verified"; returning it as an error aborted the
		// action with the resolver's raw text.
		var missing *net.DNSError
		if errors.As(err, &missing) && missing.IsNotFound {
			return false, nil
		}
		return false, err
	}

	expected := "mochi-verify=" + d.Token
	for _, record := range records {
		if record == expected {
			db := db_open("db/domains.db")
			n := now()
			db.exec("update domains set verified=1, updated=? where domain=?", n, name)
			return true, nil
		}
	}

	return false, nil
}

// domain_match finds the best matching route for a host and a request's path.
// A route serves the path only where the segments routing reads (web_segments)
// begin with the route's own: "/blog%2Fx/y" is the one segment "blog/x" and
// then "y", served by neither "/blog" nor "/blog/x", where the decoded path
// "/blog/x/y" picked whichever of the two came first and routed the rest of the
// id as an action.
//
// The remainder handed on is the rest of the path as the client escaped it
// (url_kept), after the route's own segments, so a redirect route appends
// "/a%3Fb%23c%2Fd" to its target as the one segment it was, where the decoded
// "/a?b#c/d" gave the target a query, a fragment and another segment.
func domain_match(host string, address *url.URL) *route_match {
	d := domain_lookup(host)
	if d == nil {
		return nil
	}

	if setting_effective("domains_verification") == "true" && d.Verified == 0 {
		return nil
	}

	db := db_open("db/domains.db")
	var routes []route
	db.scans(&routes, "select * from routes where domain=? and enabled=1 order by priority desc, length(path) desc", d.Domain)

	path := address.Path
	escaped := url_kept(address).EscapedPath()
	segments := web_segments(address)
	for _, r := range routes {
		// The whole-domain route is a zero-length prefix, so the remainder is the
		// request path entire, leading slash and all - the same shape every other
		// route hands on. Stored as "/" since route_normalise, but a legacy row
		// may still hold "". Reading it as "/" instead would strip that slash and
		// leave the root route the one shape whose remainder starts mid-segment,
		// which the redirect method concatenates straight onto its target.
		prefix := r.Path
		if prefix == "/" {
			prefix = ""
		}
		if !route_segments_begin(prefix, segments) {
			continue
		}
		if strings.HasPrefix(path, prefix) {
			remaining := strings.TrimPrefix(path, prefix)
			if prefix == "" || remaining == "" || strings.HasPrefix(remaining, "/") {
				return &route_match{route: &r, remaining: route_remaining(prefix, escaped)}
			}
		}
	}

	return nil
}

// route_remaining is the rest of an escaped request path after the segments of
// a route's path, which domain_match has found it to begin with: "" where
// nothing follows them, otherwise beginning "/". The decoded path began with
// the route's path, so the escaped one begins with a single "/".
func route_remaining(prefix string, escaped string) string {
	trimmed := strings.Trim(prefix, "/")
	if trimmed == "" {
		return escaped
	}
	depth := len(strings.Split(trimmed, "/"))
	parts := strings.SplitN(strings.TrimPrefix(escaped, "/"), "/", depth+1)
	if len(parts) <= depth {
		return ""
	}
	return "/" + parts[depth]
}

// route_segments_begin reports whether a request's segments, as routing reads
// them (web_segments), begin with those of a route's path.
func route_segments_begin(prefix string, segments []string) bool {
	trimmed := strings.Trim(prefix, "/")
	if trimmed == "" {
		return true
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) > len(segments) {
		return false
	}
	for i, part := range parts {
		if action_escape(part) != segments[i] {
			return false
		}
	}
	return true
}

// route_context_valid reports whether a route context survives use as one path
// segment: ASCII only, no separators, short enough to leave room for a
// filename. Checked at write time so an unusable context is refused, not failed
// per request.
func route_context_valid(context string) bool {
	if context == "" {
		return true
	}
	if len(context) > route_context_maximum {
		return false
	}
	for _, r := range context {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

// route_normalise returns the canonical stored form of a route path: a leading
// slash, no trailing slash, "/" for the whole domain.
//
// domain_match compares the stored string against the request path and requires
// the remainder to start at a segment boundary, so an unnormalised path is
// accepted at write time and then fails silently at request time: a route stored
// as "/blog/" answers "/blog/" and nothing beneath it, and one stored as "blog"
// never matches at all, because the request path always carries a leading slash.
// Normalising on the way in and on every lookup means both spellings name the
// same row, so a route cannot be created in a shape that route_get, route_update
// and route_delete can no longer reach. delegation_create canonicalises for the
// same reason; it uses "" for the whole domain, while routes use "/" because
// that is the spelling already stored.
func route_normalise(path string) string {
	path = strings.TrimRight(path, "/")
	if path == "" {
		return "/"
	}
	if !strings.HasPrefix(path, "/") {
		return "/" + path
	}
	return path
}

// route_get retrieves a route by domain and path. Both are compared in
// canonical form, so either spelling names the route - including a row stored
// before route_normalise existed, which may still hold "" or a trailing slash.
// The scan is over one domain's routes, on the management path only; the request
// path goes through domain_match, which scans anyway.
func route_get(domain_name, path string) *route {
	path = route_normalise(path)
	db := db_open("db/domains.db")
	var routes []route
	db.scans(&routes, "select * from routes where domain=?", domain_name)
	for _, r := range routes {
		if route_normalise(r.Path) == path {
			return &r
		}
	}
	return nil
}

// route_root is the route over the whole of a domain, or nil: stored as "/"
// since route_normalise, or as "" in a row older than it. The domain is matched
// as domain_lookup matches a host, so a row stored in another case is found.
func route_root(domain_name string) *route {
	db := db_open("db/domains.db")
	var r route
	if !db.scan(&r, "select * from routes where domain=? collate nocase and path in ('/', '') order by path desc", domain_normalise(domain_name)) {
		return nil
	}
	return &r
}

// route_stored returns the path as it is actually stored, so an update or a
// delete addressed in any spelling reaches the row route_get found rather than
// matching nothing. Falls back to the canonical form when there is no such
// route, which then matches nothing - the same answer as before.
func route_stored(domain_name, path string) string {
	if r := route_get(domain_name, path); r != nil {
		return r.Path
	}
	return route_normalise(path)
}

// route_create creates a new route. Emits the row-level op so pair
// members converge on the route table.
func route_create(domain_name, path, method, target, context string, owner string, priority int) (*route, error) {
	if domain_get(domain_name) == nil {
		return nil, fmt.Errorf("domain not found")
	}
	path = route_normalise(path)
	if route_get(domain_name, path) != nil {
		return nil, fmt.Errorf("route already exists")
	}
	if !route_methods[method] {
		return nil, fmt.Errorf("invalid method")
	}
	// Enforced here as well as at the API, for the same reason the method is:
	// a context the serving side cannot use stores a route that fails every
	// request to it, so it is refused at write time whichever way it arrives.
	if !route_context_valid(context) {
		return nil, fmt.Errorf("invalid context")
	}

	db := db_open("db/domains.db")
	n := now()
	db.exec("insert into routes (domain, path, method, target, context, owner, priority, enabled, created, updated) values (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)", domain_name, path, method, target, context, owner, priority, n, n)

	return route_get(domain_name, path), nil
}

// route_entity_owned says whether an entity route's target, an entity's id or
// fingerprint, names an entity the user owner holds here.
func route_entity_owned(target string, owner string) bool {
	e := entity_by_any(target)
	return e != nil && owner != "" && e.User == owner
}

// Valid routing methods, matching the switch domains_middleware dispatches on.
// A value outside this set stores a route that answers every request to its
// path with unknown_route_method, so it is refused at write time.
var route_methods = map[string]bool{"app": true, "redirect": true, "entity": true}

// Valid column names for route updates
var route_update_columns = map[string]bool{"method": true, "target": true, "context": true, "priority": true, "enabled": true}

// route_update updates a route.
func route_update(domain_name, path string, updates map[string]any) error {
	if len(updates) == 0 {
		return nil
	}

	db := db_open("db/domains.db")
	var sets []string
	var args []any
	for k, v := range updates {
		if !route_update_columns[k] {
			return fmt.Errorf("invalid column: %s", k)
		}
		if k == "method" {
			method, _ := v.(string)
			if !route_methods[method] {
				return fmt.Errorf("invalid method")
			}
		}
		if k == "context" {
			context, _ := v.(string)
			if !route_context_valid(context) {
				return fmt.Errorf("invalid context")
			}
		}
		sets = append(sets, k+"=?")
		args = append(args, v)
	}
	sets = append(sets, "updated=?")
	args = append(args, now())
	args = append(args, domain_name)
	args = append(args, route_stored(domain_name, path))

	db.exec("update routes set "+strings.Join(sets, ", ")+" where domain=? and path=?", args...)
	return nil
}

// route_delete removes a route
func route_delete(domain_name, path string) error {
	db := db_open("db/domains.db")
	db.exec("delete from routes where domain=? and path=?", domain_name, route_stored(domain_name, path))
	return nil
}

// delegation_get retrieves a delegation by domain, path, and owner
func delegation_get(domain_name, path string, owner string) *delegation {
	db := db_open("db/domains.db")
	var d delegation
	if !db.scan(&d, "select * from delegations where domain=? and path=? and owner=?", domain_name, path, owner) {
		return nil
	}
	return &d
}

// delegation_create creates a new path delegation, or returns existing if already delegated
func delegation_create(domain_name, path string, owner string) (*delegation, error) {
	if domain_get(domain_name) == nil {
		return nil, fmt.Errorf("domain not found")
	}
	// Store the canonical form ("" for the whole domain, no trailing slash)
	// so exact-match lookups and the web client's own boundary check agree
	// with delegation_covers. Legacy rows with a trailing slash are still
	// tolerated at comparison time.
	path = strings.TrimRight(path, "/")
	if existing := delegation_get(domain_name, path, owner); existing != nil {
		return existing, nil
	}

	db := db_open("db/domains.db")
	n := now()
	db.exec("insert into delegations (domain, path, owner, created, updated) values (?, ?, ?, ?, ?)", domain_name, path, owner, n, n)

	return delegation_get(domain_name, path, owner), nil
}

// delegation_delete removes a delegation
func delegation_delete(domain_name, path string, owner string) error {
	db := db_open("db/domains.db")
	db.exec("delete from delegations where domain=? and path=? and owner=?", domain_name, path, owner)

	return nil
}

// delegation_covers reports whether a delegated path prefix covers a path.
// Matching is on whole path segments, like route matching: a delegation for
// /blog covers /blog and /blog/post but not /blogger. An empty delegation
// (or "/") covers the whole domain; a trailing slash does not change scope.
func delegation_covers(delegated, path string) bool {
	delegated = strings.TrimRight(delegated, "/")
	if delegated == "" {
		return true
	}
	return path == delegated || strings.HasPrefix(path, delegated+"/")
}

// delegation_check returns true if the user has a delegation for the given domain and path
func delegation_check(domain_name, path string, owner string) bool {
	db := db_open("db/domains.db")
	var delegations []delegation
	db.scans(&delegations, "select * from delegations where domain=? and owner=?", domain_name, owner)
	for _, d := range delegations {
		if delegation_covers(d.Path, path) {
			return true
		}
	}
	return false
}

// domain_serving is the route that serves path on host, as requests there are
// routed: none when its owner is no longer active (user_active: suspended, or
// closing). The owner names the account whose data this hostname publishes.
// Suspension and closure leave the route in place, and purge deletes only the
// rows that user_delete reaches, so without this the hostname keeps
// serving after its owner is gone: web.go cannot resolve the owner, so every
// storage-backed action on the hostname answers 401 in place of the owner's
// pages. Declining to route is the reversible answer, which suspension and a
// cancelled closure need it to be, and leaves core's own endpoints on the
// host working. A route naming nobody is left alone: it never resolved an owner in
// the first place, so it is not the account-is-gone case this guards.
func domain_serving(host string, address *url.URL) *route_match {
	match := domain_match(host, address)
	if match != nil && match.route.Owner != "" && !user_active(match.route.Owner) {
		return nil
	}
	return match
}

// domains_middleware returns gin middleware for domain routing
func domains_middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		match := domain_serving(c.Request.Host, c.Request.URL)
		if match != nil {
			c.Set("domain_route", match.route)
			c.Set("domain_method", match.route.Method)
			c.Set("domain_target", match.route.Target)
			c.Set("domain_context", match.route.Context)
			c.Set("domain_owner", match.route.Owner)
			c.Set("domain_remaining", match.remaining)
			c.Set("domain_original_host", c.Request.Host)
		}
		c.Next()
	}
}

// Starlark API

var api_domain_route = sls.FromStringDict(sl.String("mochi.domain.route"), sl.StringDict{
	"get":    sl.NewBuiltin("mochi.domain.route.get", api_domain_route_get),
	"list":   sl.NewBuiltin("mochi.domain.route.list", api_domain_route_list),
	"create": sl.NewBuiltin("mochi.domain.route.create", api_domain_route_create),
	"update": sl.NewBuiltin("mochi.domain.route.update", api_domain_route_update),
	"delete": sl.NewBuiltin("mochi.domain.route.delete", api_domain_route_delete),
})

var api_domain_delegation = sls.FromStringDict(sl.String("mochi.domain.delegation"), sl.StringDict{
	"list":   sl.NewBuiltin("mochi.domain.delegation.list", api_domain_delegation_list),
	"create": sl.NewBuiltin("mochi.domain.delegation.create", api_domain_delegation_create),
	"delete": sl.NewBuiltin("mochi.domain.delegation.delete", api_domain_delegation_delete),
})

var api_domain = sls.FromStringDict(sl.String("mochi.domain"), sl.StringDict{
	"classes":    sl.NewBuiltin("mochi.domain.classes", api_domain_classes),
	"register":   sl.NewBuiltin("mochi.domain.register", api_domain_register),
	"get":        sl.NewBuiltin("mochi.domain.get", api_domain_get),
	"list":       sl.NewBuiltin("mochi.domain.list", api_domain_list),
	"update":     sl.NewBuiltin("mochi.domain.update", api_domain_update),
	"delete":     sl.NewBuiltin("mochi.domain.delete", api_domain_delete),
	"verify":     sl.NewBuiltin("mochi.domain.verify", api_domain_verify),
	"lookup":     sl.NewBuiltin("mochi.domain.lookup", api_domain_lookup),
	"route":      api_domain_route,
	"delegation": api_domain_delegation,
})

// domain_classes is the classes whose entities a page is served for on a
// domain route, for user: each a class the app handling it for them
// (class_app_for) declares in its manifest's domains, by name.
func domain_classes(user *User) []string {
	declared := map[string]*App{}
	apps_lock.Lock()
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil {
			continue
		}
		for _, class := range av.Domains {
			if slices.Contains(av.Classes, class) {
				declared[class] = a
			}
		}
	}
	apps_lock.Unlock()
	classes := []string{}
	for class := range declared {
		handler := class_app_for(user, class)
		if handler == nil {
			continue
		}
		apps_lock.Lock()
		av := handler.active_locked(user)
		served := av != nil && slices.Contains(av.Domains, class) && slices.Contains(av.Classes, class)
		apps_lock.Unlock()
		if served {
			classes = append(classes, class)
		}
	}
	slices.Sort(classes)
	return classes
}

// mochi.domain.classes() -> list: The classes whose entities can be routed to on a domain: those the app handling each for the caller declares in its manifest's domains. An entity of another class has its page served by an app that needs class-level actions a domain route cannot reach. Requires domains/read
func api_domain_classes(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	return sl_encode(domain_classes(user)), nil
}

// domain_can_manage checks if a user can manage a domain (admin or has full domain delegation)
func domain_can_manage(user *User, d *domain) bool {
	if user == nil || d == nil {
		return false
	}
	if user.administrator() {
		return true
	}
	// Check if user has a full domain delegation (path = "")
	if delegation_check(d.Domain, "", user.UID) {
		return true
	}
	return false
}

// domain_can_manage_route checks if a user can manage routes on a domain at a given path
func domain_can_manage_route(user *User, d *domain, path string) bool {
	if user == nil || d == nil {
		return false
	}
	// Admins can manage any route
	if user.administrator() {
		return true
	}
	// Check delegations table (empty path delegation means full domain access)
	if delegation_check(d.Domain, path, user.UID) {
		return true
	}
	return false
}

// domain_readable says whether a user may read a domain's row and the
// delegations on it: an administrator any, anyone else one they run
// (domain_owned) or hold a delegation on. The row carries the domain's DNS
// verification token.
func domain_readable(user *User, name string) bool {
	if user == nil || name == "" {
		return false
	}
	if user.administrator() || domain_owned(user, name) {
		return true
	}
	delegated, _ := db_open("db/domains.db").exists("select 1 from delegations where domain=? and owner=?", name, user.UID)
	return delegated
}

// route_readable says whether a user may read a route: any on a domain they
// read whole (an administrator's, or one they run), their own, and one at a
// path a delegation of theirs covers, as any of the spellings given.
func route_readable(user *User, domain_name string, owner string, paths ...string) bool {
	if user == nil {
		return false
	}
	if user.administrator() || domain_owned(user, domain_name) || (owner != "" && owner == user.UID) {
		return true
	}
	for _, path := range paths {
		if delegation_check(domain_name, path, user.UID) {
			return true
		}
	}
	return false
}

// mochi.domain.register(domain) -> dict: Register a new domain. Automatic HTTPS, which a deletion stopped setting up names under the domain's registrable domain, may set them up again. Administrators only
func api_domain_register(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <domain: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain name")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	d, err := domain_register(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// Registered by hand, a name clears the refusal a deletion recorded for
	// its registrable domain (domains_automatic_refused).
	db := db_open("db/domains.db")
	db.exec("delete from refusals where domain=?", domains_automatic_site(d.Domain))

	// The row under the name it was stored as, which may differ from the
	// caller's spelling.
	row, _ := db.row("select * from domains where domain=?", d.Domain)
	return sl_encode(domain_automatic(row)), nil
}

// mochi.domain.get(domain) -> dict or None: Get domain by name, with automatic (bool): set up by automatic HTTPS, offering no handles until an administrator routes it to an owner or opens it to everyone. Any domain for an administrator; for anyone else one they run or hold a delegation on
func api_domain_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <domain: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain name")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !domain_readable(user, name) {
		return sl_error(fn, "not administrator")
	}

	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", name)
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(domain_certificate(row)), nil
}

// mochi.domain.list() -> list: List all domains, each with automatic (bool) as mochi.domain.get answers it. Administrators only
func api_domain_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	db := db_open("db/domains.db")
	rows, _ := db.rows("select * from domains order by domain")
	for _, row := range rows {
		domain_certificate(row)
	}
	return sl_encode(rows), nil
}

// domain_certificate adds two facts the tls column cannot answer: certificate
// (a hand-installed one, which overrides the column) and https (whether the
// server could present one today), and answers automatic as a bool
// (domain_automatic). Mutates the row so get and list cannot drift.
func domain_certificate(row map[string]any) map[string]any {
	name, _ := row["domain"].(string)
	row["certificate"] = domains_manual_cert(name) != nil
	row["https"] = web_https_serves(name)
	return domain_automatic(row)
}

// domain_automatic answers a row's automatic column as a bool: whether
// automatic HTTPS set the domain up and no administrator has opened it since.
func domain_automatic(row map[string]any) map[string]any {
	if row != nil {
		row["automatic"] = row_int(row, "automatic") == 1
	}
	return row
}

// mochi.domain.update(domain, verified=None, tls=None, automatic=None) -> dict: Update domain settings. verified and automatic are an administrator's to change: automatic=False opens a domain automatic HTTPS set up to every user's handles, automatic=True closes it again
func api_domain_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 1 {
		return sl_error(fn, "syntax: <domain: string>, [verified: bool], [tls: bool], [automatic: bool]")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain name")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	d := domain_get(name)
	if d == nil {
		return sl_error(fn, "domain not found")
	}

	if !domain_can_manage(user, d) {
		return sl_error(fn, "access denied")
	}

	updates := make(map[string]any)
	for _, kw := range kwargs {
		key, _ := sl.AsString(kw[0])
		switch key {
		case "verified":
			// Only admins can change verified status
			if !user.administrator() {
				continue
			}
			if b, ok := kw[1].(sl.Bool); ok {
				if b {
					updates["verified"] = 1
				} else {
					updates["verified"] = 0
				}
			}
		case "tls":
			if b, ok := kw[1].(sl.Bool); ok {
				if b {
					updates["tls"] = 1
				} else {
					updates["tls"] = 0
				}
			}
		case "automatic":
			// Whether the domain offers handles to every user is an
			// administrator's to say, as verified is.
			if !user.administrator() {
				continue
			}
			if b, ok := kw[1].(sl.Bool); ok {
				if b {
					updates["automatic"] = 1
				} else {
					updates["automatic"] = 0
				}
			}
		}
	}

	err := domain_update(name, updates)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", name)
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(domain_automatic(row)), nil
}

// mochi.domain.delete(domain) -> bool: Delete domain and all its routes, whatever the case or trailing dot of the name given; False if no such domain is registered. Automatic HTTPS sets up no name under the domain's registrable domain again until one is registered by hand. Administrators only
func api_domain_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <domain: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain name")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	// The row the name is stored as, whatever the caller's case or trailing
	// dot (domain_stored). A name with no row of its own deletes nothing,
	// answers False and records no refusal, so a cleanup of a name that may
	// be absent need not ask first.
	d := domain_stored(domain_normalise(name))
	if d == nil {
		return sl.False, nil
	}

	// A name still resolving here, or a sibling under the same registrable
	// domain, would otherwise be set up by the next handshake naming it
	// (domains_automatic_refused): refused before the row goes, so no
	// handshake between the two registers it.
	if refused := domain_normalise(d.Domain); domain_name_valid(refused) {
		db_open("db/domains.db").exec("insert or replace into refusals (domain, created) values (?, ?)", domains_automatic_site(refused), now())
	}

	err := domain_delete(d.Domain)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	return sl.True, nil
}

// mochi.domain.verify(domain) -> bool: Check DNS and update verified status
func api_domain_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <domain: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain name")
	}

	// The only mutator in this file that read no user at all, while it makes an
	// unrate-limited outbound DNS lookup and, on a match, writes verified=1 into
	// the server-global domains.db - the flag domain_match consults before
	// serving a host.
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	d := domain_get(name)
	if d == nil {
		return sl_error(fn, "domain not found")
	}
	if !domain_can_manage(user, d) {
		return sl_error(fn, "access denied")
	}

	verified, err := domain_verify(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	if verified {
		return sl.True, nil
	}
	return sl.False, nil
}

// mochi.domain.lookup(host) -> dict or None: Find domain entry for host, shaped as mochi.domain.get answers it: automatic (bool), certificate (bool: a hand-installed certificate) and https (bool: the server could present a certificate today). Any host for an administrator; for anyone else a host of a domain they run or hold a delegation on
func api_domain_lookup(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <host: string>")
	}

	host, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid host")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Anyone but an administrator is refused alike for a host no domain
	// answers and for one whose domain they do not manage.
	d := domain_lookup(host)
	if d == nil || !domain_readable(user, d.Domain) {
		if !user.administrator() {
			return sl_error(fn, "not administrator")
		}
		return sl.None, nil
	}

	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", d.Domain)
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(domain_certificate(row)), nil
}

// mochi.domain.route.get(domain, path) -> dict or None: Get a specific route. Any route for an administrator or on a domain the caller runs; for anyone else their own, or one at a path a delegation of theirs covers
func api_domain_route_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>")
	}

	domain_name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	stored := route_stored(domain_name, path)
	db := db_open("db/domains.db")
	row, _ := db.row("select * from routes where domain=? and path=?", domain_name, stored)
	if !route_readable(user, domain_name, row_string(row, "owner"), path, stored) {
		return sl_error(fn, "not administrator")
	}
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(row), nil
}

// mochi.domain.route.list(domain) -> list: List the routes for a domain: every one for an administrator or on a domain the caller runs; for anyone else their own, and those at paths their delegations cover
func api_domain_route_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <domain: string>")
	}

	domain_name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/domains.db")
	rows, _ := db.rows("select * from routes where domain=? order by path asc, priority desc", domain_name)
	if user.administrator() || domain_owned(user, domain_name) {
		return sl_encode(rows), nil
	}

	var delegations []delegation
	db.scans(&delegations, "select * from delegations where domain=? and owner=?", domain_name, user.UID)
	readable := []map[string]any{}
	for _, row := range rows {
		covered := row_string(row, "owner") == user.UID
		for _, d := range delegations {
			covered = covered || delegation_covers(d.Path, row_string(row, "path"))
		}
		if covered {
			readable = append(readable, row)
		}
	}
	if len(delegations) == 0 && len(readable) == 0 {
		return sl_error(fn, "not administrator")
	}
	return sl_encode(readable), nil
}

// mochi.domain.route.create(domain, path, method, target, priority=0, context="") -> dict: Create route
func api_domain_route_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 4 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>, <method: string>, <target: string>, [priority: int], [context: string]")
	}

	domain, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	method, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid method")
	}

	target, ok := sl.AsString(args[3])
	if !ok {
		return sl_error(fn, "invalid target")
	}

	priority := 0
	if len(args) > 4 {
		if p, err := sl.AsInt32(args[4]); err == nil {
			priority = int(p)
		}
	}

	context := ""
	owner_override := ""
	for _, kw := range kwargs {
		key, _ := sl.AsString(kw[0])
		if key == "context" {
			context, _ = sl.AsString(kw[1])
		} else if key == "owner" {
			owner_override, _ = sl.AsString(kw[1])
		}
	}

	if !route_context_valid(context) {
		return sl_error(fn, "invalid context")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	d := domain_get(domain)
	if d == nil {
		return sl_error(fn, "domain not found")
	}

	if !domain_can_manage_route(user, d, path) {
		return sl_error(fn, "access denied")
	}

	// The owner override must name a real account: a route tells the serving side
	// whose data a hostname publishes, and one naming nobody still answers
	// requests.
	owner := user.UID
	if owner_override != "" && user.administrator() {
		if user_by_uid(owner_override) == nil {
			return sl_error(fn, "unknown owner")
		}
		owner = owner_override
	}

	// An entity route serves the entity it names on the route owner's
	// domain: one naming someone else's entity would publish it there
	// unasked, so only an administrator routes to an entity the route's
	// owner does not hold.
	if method == "entity" && !user.administrator() && !route_entity_owned(target, owner) {
		return sl_error(fn, "entity not owned")
	}

	_, err := route_create(domain, path, method, target, context, owner, priority)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// The row as stored, under the path's canonical spelling: the caller's may
	// be "blog", "/blog/" or "".
	db := db_open("db/domains.db")
	row, _ := db.row("select * from routes where domain=? and path=?", domain, route_stored(domain, path))
	return sl_encode(row), nil
}

// mochi.domain.route.update(domain, path, method=None, target=None, context=None, priority=None, enabled=None) -> dict: Update route
func api_domain_route_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 2 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>, [method: string], [target: string], [context: string], [priority: int], [enabled: bool]")
	}

	domain, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	d := domain_get(domain)
	if d == nil {
		return sl_error(fn, "domain not found")
	}

	if !domain_can_manage_route(user, d, path) {
		return sl_error(fn, "access denied")
	}

	// A delegation covers a path, not the routes already standing on it. The
	// owner column names the account whose data this hostname publishes, and
	// route_update never touches it, so without this a delegate could point an
	// administrator-created route at an app of their choosing and have
	// anonymous requests run it as the route's owner (web.go resolves the
	// action's owner from routes.owner). route_create refuses to name anyone
	// but the caller for the same reason.
	existing := route_get(domain, path)
	if existing == nil {
		return sl_error(fn, "route not found")
	}
	if !user.administrator() && existing.Owner != user.UID {
		return sl_error(fn, "access denied")
	}

	updates := make(map[string]any)
	for _, kw := range kwargs {
		key, _ := sl.AsString(kw[0])
		switch key {
		case "method":
			if s, ok := sl.AsString(kw[1]); ok {
				updates["method"] = s
			}
		case "target":
			if s, ok := sl.AsString(kw[1]); ok {
				updates["target"] = s
			}
		case "context":
			if s, ok := sl.AsString(kw[1]); ok {
				if !route_context_valid(s) {
					return sl_error(fn, "invalid context")
				}
				updates["context"] = s
			}
		case "priority":
			if p, err := sl.AsInt32(kw[1]); err == nil {
				updates["priority"] = int(p)
			}
		case "enabled":
			if b, ok := kw[1].(sl.Bool); ok {
				if b {
					updates["enabled"] = 1
				} else {
					updates["enabled"] = 0
				}
			}
		}
	}

	// As on creation, an entity route names an entity its owner holds, but
	// for an administrator's: checked where the update makes the route an
	// entity route or changes the entity it names.
	if !user.administrator() {
		method, remethod := updates["method"].(string)
		if !remethod {
			method = existing.Method
		}
		target, retarget := updates["target"].(string)
		if !retarget {
			target = existing.Target
		}
		if method == "entity" && (remethod || retarget) && !route_entity_owned(target, existing.Owner) {
			return sl_error(fn, "entity not owned")
		}
	}

	err := route_update(domain, path, updates)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// Read back as route_update addressed it: the path as stored, whatever
	// spelling the caller used.
	db := db_open("db/domains.db")
	row, _ := db.row("select * from routes where domain=? and path=?", domain, route_stored(domain, path))
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(row), nil
}

// mochi.domain.route.delete(domain, path) -> bool: Delete a route
func api_domain_route_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>")
	}

	domain_name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	d := domain_get(domain_name)
	if d == nil {
		return sl_error(fn, "domain not found")
	}

	if !domain_can_manage_route(user, d, path) {
		return sl_error(fn, "access denied")
	}

	// A delegation covers a path, not the routes already standing on it. The
	// owner column names the account whose data this hostname publishes, and
	// route_update never touches it, so without this a delegate could point an
	// administrator-created route at an app of their choosing and have
	// anonymous requests run it as the route's owner (web.go resolves the
	// action's owner from routes.owner). route_create refuses to name anyone
	// but the caller for the same reason.
	existing := route_get(domain_name, path)
	if existing == nil {
		return sl_error(fn, "route not found")
	}
	if !user.administrator() && existing.Owner != user.UID {
		return sl_error(fn, "access denied")
	}

	err := route_delete(domain_name, path)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	return sl.True, nil
}

// mochi.domain.delegation.list(domain="", owner="") -> list: List delegations: every one for an administrator; for anyone else their own and those on domains they run, any other owner's on a domain named only where they run it or hold a delegation on it
func api_domain_delegation_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	domain_name := ""
	owner := ""

	if len(args) > 0 {
		domain_name, _ = sl.AsString(args[0])
	}
	if len(args) > 1 {
		owner, _ = sl.AsString(args[1])
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// A caller's own delegations are theirs to list anywhere: settings asks
	// for them on a domain before deciding whether the caller may see it.
	if domain_name != "" && owner != user.UID && !domain_readable(user, domain_name) {
		return sl_error(fn, "not administrator")
	}

	db := db_open("db/domains.db")
	var rows []map[string]any
	var err error
	if domain_name != "" && owner != "" {
		rows, err = db.rows("select * from delegations where domain=? and owner=? order by path", domain_name, owner)
	} else if domain_name != "" {
		rows, err = db.rows("select * from delegations where domain=? order by path, owner", domain_name)
	} else if owner != "" {
		rows, err = db.rows("select * from delegations where owner=? order by domain, path", owner)
	} else {
		rows, err = db.rows("select * from delegations order by domain, path, owner")
	}
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if user.administrator() {
		return sl_encode(rows), nil
	}

	owned := map[string]bool{}
	readable := []map[string]any{}
	for _, row := range rows {
		name := row_string(row, "domain")
		if _, found := owned[name]; !found {
			owned[name] = domain_owned(user, name)
		}
		if row_string(row, "owner") == user.UID || owned[name] {
			readable = append(readable, row)
		}
	}
	return sl_encode(readable), nil
}

// mochi.domain.delegation.create(domain, path, owner) -> dict: Create a path delegation
func api_domain_delegation_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 3 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>, <owner: string>")
	}

	domain_name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	owner, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid owner")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	// Verify owner user exists
	if user_by_uid(owner) == nil {
		return sl_error(fn, "owner user not found")
	}

	_, err := delegation_create(domain_name, path, owner)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	db := db_open("db/domains.db")
	row, _ := db.row("select * from delegations where domain=? and path=? and owner=?", domain_name, path, owner)
	return sl_encode(row), nil
}

// mochi.domain.delegation.delete(domain, path, owner) -> bool: Delete a delegation
func api_domain_delegation_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 3 {
		return sl_error(fn, "syntax: <domain: string>, <path: string>, <owner: string>")
	}

	domain_name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid domain")
	}

	path, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid path")
	}

	owner, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid owner")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	err := delegation_delete(domain_name, path, owner)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	return sl.True, nil
}
