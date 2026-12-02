// Mochi server: Domain routing and management
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

var (
	domains_certs        map[string]*tls.Certificate
	domains_acme_manager *autocert.Manager
)

// domain represents a row in the domains table
type domain struct {
	Domain   string `db:"domain"`
	Verified int    `db:"verified"`
	Token    string `db:"token"`
	TLS      int    `db:"tls"`
	Created  int64  `db:"created"`
	Updated  int64  `db:"updated"`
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

// route_match contains the result of matching a request to a route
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
	if domains_acme_directory_override != "" {
		return domains_acme_directory_override
	}
	return strings.TrimSpace(ini_string("web", "acme", ""))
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

// domains_init_acme initializes the Let's Encrypt autocert manager, and the
// names kept for a world server on this machine with the manager of their own
// (share_start), each from its own client of the same authority.
func domains_init_acme() {
	domains_certificates_migrate()
	domains_acme_manager = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: domains_host_policy,
		Cache:      domains_cache{autocert.DirCache(domains_certificates())},
	}
	var shared *acme.Client
	if directory := domains_acme_directory(); directory != "" {
		domains_acme_manager.Client = &acme.Client{DirectoryURL: directory}
		shared = &acme.Client{DirectoryURL: directory}
		// Loud on purpose. The reason to configure this is a staging
		// authority, whose certificates no browser trusts, so a production
		// server left pointing at one serves an error page to every visitor.
		warn("ACME directory is %q, not the default authority - certificates issued here may not be trusted by browsers", directory)
	}
	share_start(shared)
}

// domains_cache is autocert's directory cache, noting each certificate issued
// for a new host name as it is stored (certificates_record), so the owner can
// see how much of the authority's weekly allowance is used. A renewal rewrites
// an existing entry and is exempt from the allowance; the account key and the
// challenge entries, whose names carry a "+", are not certificates.
type domains_cache struct {
	autocert.DirCache
}

func (c domains_cache) Put(ctx context.Context, name string, data []byte) error {
	fresh := false
	if !strings.Contains(name, "+") {
		_, err := os.Stat(filepath.Join(string(c.DirCache), name))
		fresh = err != nil
	}
	if err := c.DirCache.Put(ctx, name, data); err != nil {
		return err
	}
	if fresh {
		certificates_record(name)
	}
	return nil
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

// domains_host_policy determines if we should provision a cert for a host. A
// name kept for a world server on this machine (share_hosts) is the manager
// of its own's alone (share_policy), so this one never holds a key the world
// server is given; and one taken off [web] share whose certificate the world
// server may still hold (share_withheld) is served by neither until it expires.
func domains_host_policy(ctx context.Context, host string) error {
	if domain_withholds(domain_normalise(host)) {
		return fmt.Errorf("%s is kept for a world server by [web] share, or was and its certificate is not yet expired", host)
	}
	d := domain_certified(host)
	if d == nil {
		return fmt.Errorf("unknown domain: %s", host)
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

	return nil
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
	match := domain_match(host, "/")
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

// domains_get_certificate returns the TLS certificate for a domain
func domains_get_certificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	host := hello.ServerName

	// A name kept for a world server (share_hosts) answers the authority's
	// challenge and nothing else (share_challenge): no page of this server is
	// served under it, so no sign-in cookie is ever set for a name whose
	// certificate another account holds.
	name := domain_normalise(host)
	if share_hosts()[name] {
		return share_challenge(hello)
	}
	// One taken off [web] share whose certificate the world server may still
	// hold (share_withheld) is answered for by nobody here until it expires.
	if share_withheld()[name] {
		return nil, fmt.Errorf("%s was shared with a world server, which may still hold its certificate", host)
	}

	if cert := domains_manual_cert(host); cert != nil {
		return cert, nil
	}

	d := domain_certified(host)
	if d == nil {
		return nil, fmt.Errorf("unknown domain: %s", host)
	}
	if d.TLS == 0 {
		return nil, fmt.Errorf("tls disabled for domain: %s", host)
	}

	if domains_acme_manager != nil {
		return domains_acme_manager.GetCertificate(hello)
	}

	return nil, fmt.Errorf("no certificate for %s", host)
}

// domains_challenge reports whether hello is the certificate authority's
// TLS-ALPN-01 challenge, which offers acme-tls/1 alone.
func domains_challenge(hello *tls.ClientHelloInfo) bool {
	return len(hello.SupportedProtos) == 1 && hello.SupportedProtos[0] == acme.ALPNProto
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

// domain_served says whether the server itself answers for a host: a
// verified domain of its own, exactly or by wildcard.
func domain_served(host string) bool {
	d := domain_lookup(host)
	return d != nil && d.Verified == 1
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
// match a request. So is a row that would have this server answer for a name
// kept for a world server (domain_kept).
func domain_register(name string) (*domain, error) {
	name = domain_normalise(name)
	if !domain_name_valid(name) {
		return nil, fmt.Errorf("invalid domain name")
	}
	if kept := domain_kept(name); kept != "" {
		return nil, refuse(http.StatusConflict, "errors.name_kept", map[string]any{"name": kept})
	}
	if domain_stored(name) != nil {
		return nil, fmt.Errorf("domain already exists")
	}

	db := db_open("db/domains.db")
	n := now()
	token := random_alphanumeric(32)

	db.exec("insert into domains (domain, verified, token, tls, created, updated) values (?, 0, ?, 1, ?, ?)", name, token, n, n)

	// Served domains are part of the peers/publish announcement.
	peers_publish_request()

	return domain_get(name), nil
}

// domain_withheld is the names this server may not take as its own: those kept
// for a world server this run (share_hosts), and those taken off [web] share
// whose certificate the world server may still hold (share_withheld).
func domain_withheld() map[string]bool {
	kept, held := share_hosts(), share_withheld()
	if len(held) == 0 {
		return kept
	}
	names := maps.Clone(held)
	maps.Copy(names, kept)
	return names
}

// domain_withholds reports whether name, normalised, is withheld from this
// server (domain_withheld), without building the set: the gates on every
// handshake and request ask it. Such a name is served by none of them, a
// name reached as a host a service derives from a domain (rooms.<domain>)
// included, since a browser would send this server's sign-in cookies for it to
// the world server's port.
func domain_withholds(name string) bool {
	return share_hosts()[name] || share_withheld()[name]
}

// domain_kept is the name withheld from this server (domain_withheld) that a
// row named name, normalised, would have this server answer for, the name
// itself or one under a wildcard, and empty for none. This server refuses a
// name kept for the whole run, but the next start would judge it served and
// stop sharing it, while the world server still holds its key; and one taken
// off the list until the certificate the world server was given expires.
func domain_kept(name string) string {
	hosts := domain_withheld()
	if hosts[name] {
		return name
	}
	pattern, wildcard := strings.CutPrefix(name, "*.")
	if !wildcard {
		return ""
	}
	for _, host := range slices.Sorted(maps.Keys(hosts)) {
		if _, parent, found := strings.Cut(host, "."); found && parent == pattern {
			return host
		}
	}
	return ""
}

// domains_seed_config registers the domain named in [web] domain, if set, so a
// fresh server serves HTTPS for it on first boot. Idempotent. The domain must
// resolve here and ports 80/443 be reachable for the certificate to provision.
func domains_seed_config() {
	name := domain_normalise(ini_string("web", "domain", ""))
	if name == "" || name == "localhost" {
		return
	}
	if domain_stored(name) != nil {
		return
	}
	if _, err := domain_register(name); err != nil {
		warn("Unable to register configured domain %s: %v", name, err)
		return
	}
	// Mark it verified: naming the domain in mochi.conf is itself the
	// authorization, and without it domains_verification would refuse a
	// certificate for this server's own configured domain.
	if err := domain_update(name, map[string]any{"verified": 1}); err != nil {
		warn("Unable to mark configured domain %s verified: %v", name, err)
	}
	info("Registered domain %s from [web] domain config (HTTPS on first boot)", name)
}

// Valid column names for domain updates
var domain_update_columns = map[string]bool{"verified": true, "tls": true}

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

	db.exec("update domains set "+strings.Join(sets, ", ")+" where domain=?", args...)
	return nil
}

// domain_delete removes a domain and its routes.
func domain_delete(name string) error {
	db := db_open("db/domains.db")
	db.exec("delete from routes where domain=?", name)
	db.exec("delete from domains where domain=?", name)

	// Served domains are part of the peers/publish announcement.
	peers_publish_request()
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

// domain_match finds the best matching route for a host and path
func domain_match(host, path string) *route_match {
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
		if strings.HasPrefix(path, prefix) {
			remaining := strings.TrimPrefix(path, prefix)
			if prefix == "" || remaining == "" || strings.HasPrefix(remaining, "/") {
				return &route_match{route: &r, remaining: remaining}
			}
		}
	}

	return nil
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
func domain_serving(host, path string) *route_match {
	match := domain_match(host, path)
	if match != nil && match.route.Owner != "" && !user_active(match.route.Owner) {
		return nil
	}
	return match
}

// domains_middleware returns gin middleware for domain routing
func domains_middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		match := domain_serving(c.Request.Host, c.Request.URL.Path)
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

// mochi.domain.register(domain) -> dict: Register a new domain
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

	// The row under the name it was stored as, which may differ from the
	// caller's spelling.
	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", d.Domain)
	return sl_encode(row), nil
}

// mochi.domain.get(domain) -> dict or None: Get domain by name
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

	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", name)
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(domain_certificate(row)), nil
}

// mochi.domain.list() -> list: List all domains
func api_domain_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/read"); err != nil {
		return sl_error(fn, "%v", err)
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
// server could present one today). Mutates the row so get and list cannot
// drift.
func domain_certificate(row map[string]any) map[string]any {
	name, _ := row["domain"].(string)
	row["certificate"] = domains_manual_cert(name) != nil
	row["https"] = web_https_serves(name)
	return row
}

// mochi.domain.update(domain, verified=None, tls=None) -> dict: Update domain settings
func api_domain_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "domains/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 1 {
		return sl_error(fn, "syntax: <domain: string>, [verified: bool], [tls: bool]")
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
	return sl_encode(row), nil
}

// mochi.domain.delete(domain) -> bool: Delete domain and all its routes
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

	err := domain_delete(name)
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

// mochi.domain.lookup(host) -> dict or None: Find domain entry for host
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

	d := domain_lookup(host)
	if d == nil {
		return sl.None, nil
	}

	db := db_open("db/domains.db")
	row, _ := db.row("select * from domains where domain=?", d.Domain)
	return sl_encode(row), nil
}

// mochi.domain.route.get(domain, path) -> dict or None: Get a specific route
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

	db := db_open("db/domains.db")
	row, _ := db.row("select * from routes where domain=? and path=?", domain_name, route_stored(domain_name, path))
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(row), nil
}

// mochi.domain.route.list(domain) -> list: List all routes for a domain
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

	db := db_open("db/domains.db")
	rows, _ := db.rows("select * from routes where domain=? order by path asc, priority desc", domain_name)
	return sl_encode(rows), nil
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

// mochi.domain.delegation.list(domain="", owner="") -> list: List delegations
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
	return sl_encode(rows), nil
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
