// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix federation
//
// The engine that makes this server a Matrix home server for the hosted Matrix
// accounts on its domains (the federation plan, phase 24). Each domain with a
// Matrix account has an ed25519 signing key, made with its first account and
// published at /_matrix/key/v2/server for the domain the request names;
// /.well-known/matrix/server on the domain names the domain itself on port
// 443, so every federation request arrives under the domain it is for. A
// request from another server is checked against the X-Matrix signature in its
// Authorization header, with that server's keys fetched from it and cached,
// and its destination must be one of this server's Matrix domains.
//
// What the server sends goes through one client whose transport resolves a
// server name as the specification says - the well-known document, then the
// SRV records, then port 8448 - and sends under the host policy, the limiter
// and the private-address check, as every outbound request does. Events for
// other servers are queued per destination and sent in transactions, with a
// backoff for a server that keeps failing. The rooms themselves are in
// rooms.go.

package main

import (
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/sirupsen/logrus"
)

// federation_body_maximum caps a request body on the engine's paths: a
// transaction carries up to fifty events of up to 64 KiB each.
const federation_body_maximum = 8 << 20

// federation_key_validity is how long the keys this server publishes are
// declared valid, after which other servers fetch them again.
const federation_key_validity = 7 * 24 * time.Hour

// federation_timeout bounds one request to another server.
var federation_timeout = 30 * time.Second

// federation_transaction_deadline bounds what taking one transaction from
// another server fetches from others, however many of its events lack what.
// A variable so tests can wait less.
var federation_transaction_deadline = 60 * time.Second

// federation_scheme is how another server is reached: HTTPS, as the
// specification requires. A variable so tests can serve from plain servers.
var federation_scheme = "https"

// federation_create lays the engine's tables in networks.db, for db_create:
// the rooms (rooms.go), the other servers' keys, the queue to each other server
// - each row with the domain it is sent from - and the transactions already
// taken. A change here is also a new db_upgrade_N step; db_upgrade_18 keeps
// its own copy as it was (db_upgrade_18_federation).
func federation_create(db *DB) {
	db.exec("create table if not exists servers (name text not null, key text not null, public text not null, valid integer not null, expired integer not null default 0, primary key (name, key))")
	db.exec("create table if not exists outbox (id integer primary key autoincrement, destination text not null, origin text not null default '', kind text not null, body text not null, created integer not null)")
	db.exec("create index if not exists outbox_destination on outbox(destination, id)")
	db.exec("create index if not exists outbox_origin on outbox(origin)")
	db.exec("create table if not exists destinations (name text not null primary key, failures integer not null default 0, retry integer not null default 0)")
	db.exec("create table if not exists transactions (origin text not null, id text not null, received integer not null, primary key (origin, id))")
	// Signing keys a domain has replaced: published as its old keys, with
	// when they stopped signing, so what they signed stays verifiable.
	db.exec("create table if not exists retired (domain text not null, key text not null, public text not null, expired integer not null, primary key (domain, key))")
	rooms_tables(db)
	keyring_tables(db)
	clients_tables(db)
	signals_tables(db)
	content_tables(db)
	bridge_tables(db)
}

// federation_engine is the engine's registration.
func federation_engine() *engine {
	return &engine{
		name:     "matrix",
		prefixes: []string{"/_matrix/", "/.well-known/matrix/server"},
		setting:  "matrix",
		body:     federation_body_maximum,
		handler:  federation_route,
	}
}

// === Identity ===

// A federation_identity is one of this server's Matrix domains with its
// signing key.
type federation_identity struct {
	domain  spec.ServerName
	key     gomatrixserverlib.KeyID
	private ed25519.PrivateKey
	public  ed25519.PublicKey
}

var federation_identities = map[spec.ServerName]*federation_identity{}
var federation_identities_lock sync.Mutex

// federation_local reports whether a server name is one of this server's
// Matrix domains: a domain it serves with a Matrix account on it, or one it
// keeps a group's stand-ins on.
func federation_local(name spec.ServerName) bool {
	domain := strings.ToLower(string(name))
	if domain == "" {
		return false
	}
	// While registrations are taken, in development, every domain the server
	// serves is a Matrix domain before anyone registers on it (clients.go).
	if clients_registration && domain_served(domain) {
		return true
	}
	found, _ := networks_database().exists("select 1 from actors where network='matrix' and domain=? and deleted=0", domain)
	if !found {
		// A domain the server keeps a group's stand-ins on (bridge.go).
		found, _ = networks_database().exists("select 1 from standins where domain=?", domain)
	}
	return found
}

// federation_sending reports whether this server sends as a server name: one
// of its Matrix domains, or one that was, whose key it still has, with events
// queued from it while it was. What a domain queued goes out however long the
// other server takes, signed as the domain and with its keys answered for -
// the leaves of a deleted user's stand-ins, the domain's last, among them -
// until it is sent or given up on (federation_worker).
func federation_sending(name spec.ServerName) bool {
	if federation_local(name) {
		return true
	}
	domain := strings.ToLower(string(name))
	if domain == "" {
		return false
	}
	db := networks_database()
	if kept, _ := db.exists("select 1 from keys where name=?", "matrix "+domain); !kept {
		return false
	}
	queued, _ := db.exists("select 1 from outbox where origin=? limit 1", domain)
	return queued
}

// federation_origins reads the distinct domains the queue's rows are sent
// from, each a search of outbox_origin for the one after the last.
const federation_origins = "with recursive origins(origin) as (select min(origin) from outbox where origin>'' union all select (select min(origin) from outbox where origin>origins.origin) from origins where origins.origin is not null) select origin from origins where origin is not null"

// federation_senders are the domains this server still sends as that are no
// longer among its Matrix domains (federation_sending). Every request sent
// reads them (federation_signing), so the queue's origins are read by its
// index, a step from each to the next, never row by row: the queue is
// largest when servers fail, as the requests are most often retried.
func federation_senders() []spec.ServerName {
	rows, _ := networks_database().rows(federation_origins)
	var out []spec.ServerName
	for _, row := range rows {
		domain := spec.ServerName(strings.ToLower(row_string(row, "origin")))
		if !federation_local(domain) && federation_sending(domain) {
			out = append(out, domain)
		}
	}
	return out
}

// federation_identity_of is a Matrix domain's identity, its key made on first
// use, or the identity of a domain this server still sends as; nil for any
// other.
func federation_identity_of(name spec.ServerName) *federation_identity {
	domain := spec.ServerName(strings.ToLower(string(name)))
	if !federation_sending(domain) {
		return nil
	}
	federation_identities_lock.Lock()
	defer federation_identities_lock.Unlock()
	return federation_identity_held(domain)
}

// federation_identity_held is a domain's identity, read from its key and made
// on first use, for a caller holding federation_identities_lock.
func federation_identity_held(domain spec.ServerName) *federation_identity {
	if id := federation_identities[domain]; id != nil {
		return id
	}
	encoded := networks_key("matrix "+string(domain), key_ed25519)
	block, _ := pem.Decode([]byte(encoded))
	if block == nil {
		return nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	private, ok := parsed.(ed25519.PrivateKey)
	if err != nil || !ok {
		return nil
	}
	public := private.Public().(ed25519.PublicKey)
	sum := sha256.Sum256(public)
	id := &federation_identity{domain: domain, key: gomatrixserverlib.KeyID("ed25519:" + hex.EncodeToString(sum[:4])), private: private, public: public}
	federation_identities[domain] = id
	return id
}

// federation_domains are the Matrix domains this server speaks for: those of
// its accounts and those it keeps stand-ins on, and while registrations are
// taken every domain it serves, each once.
func federation_domains() []spec.ServerName {
	rows, _ := networks_database().rows("select distinct domain from actors where network='matrix' and deleted=0")
	standins, _ := networks_database().rows("select distinct domain from standins")
	seen := map[string]bool{}
	var out []spec.ServerName
	// While registrations are taken, in development, every domain the server
	// serves, before anyone registers on it (clients.go).
	if clients_registration {
		for _, d := range domain_list() {
			if domain := strings.ToLower(d.Domain); d.Verified == 1 && !strings.HasPrefix(domain, "*.") && !seen[domain] {
				seen[domain] = true
				out = append(out, spec.ServerName(domain))
			}
		}
	}
	for _, row := range append(rows, standins...) {
		if domain := strings.ToLower(row_string(row, "domain")); domain != "" && !seen[domain] {
			seen[domain] = true
			out = append(out, spec.ServerName(domain))
		}
	}
	return out
}

// federation_signing lists every Matrix domain's identity, and those of the
// domains it still sends as, for the client to sign with whichever a request
// comes from.
func federation_signing() []*fclient.SigningIdentity {
	var out []*fclient.SigningIdentity
	for _, domain := range append(federation_domains(), federation_senders()...) {
		if id := federation_identity_of(domain); id != nil {
			out = append(out, &fclient.SigningIdentity{ServerName: id.domain, KeyID: id.key, PrivateKey: id.private})
		}
	}
	return out
}

// federation_key_replace gives a Matrix domain of this server a new signing
// key and answers its id. The key it replaces is retired: published among the
// domain's old keys with the moment it stopped signing, and never signed with
// again. The retirement and the new key are one step under the lock signers
// take a key under, so a signer is never handed a key once its retirement is
// recorded, and of two replacements at once the second retires the key the
// first made.
func federation_key_replace(name string) (gomatrixserverlib.KeyID, error) {
	domain := spec.ServerName(strings.ToLower(name))
	if federation_identity_of(domain) == nil {
		return "", fmt.Errorf("not a Matrix domain of this server")
	}
	federation_identities_lock.Lock()
	defer federation_identities_lock.Unlock()
	old := federation_identity_held(domain)
	if old == nil {
		return "", fmt.Errorf("no key to replace")
	}
	networks_database().exec("insert or ignore into retired (domain, key, public, expired) values (?, ?, ?, ?)", string(domain), string(old.key), base64.RawStdEncoding.EncodeToString(old.public), time.Now().UnixMilli())
	networks_keys_lock.Lock()
	db_open("db/networks.db").exec("delete from keys where name=?", "matrix "+string(domain))
	networks_keys_lock.Unlock()
	delete(federation_identities, domain)
	id := federation_identity_held(domain)
	if id == nil {
		return "", fmt.Errorf("no new key")
	}
	return id.key, nil
}

// federation_user is the local account a Matrix user id names: the user and
// the account's id, or nil.
func federation_user(id string) (*User, string) {
	user, err := spec.NewUserID(id, true)
	if err != nil {
		return nil, ""
	}
	var a actor
	if !networks_database().scan(&a, "select * from actors where network='matrix' and domain=? and handle=? and deleted=0", strings.ToLower(string(user.Domain())), user.Local()) {
		return nil, ""
	}
	u := user_by_uid(a.User)
	if u == nil || user_quiet(u) {
		return nil, ""
	}
	return u, a.ID
}

// federation_sender is the user a sender id names. Pseudo-identities (MSC4014)
// are not used, so a sender is its user.
func federation_sender(room spec.RoomID, sender spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(sender), true)
}

// === Requests ===

// federation_error answers a request with a Matrix error.
func federation_error(c *gin.Context, status int, code string, message string) {
	c.JSON(status, map[string]any{"errcode": code, "error": message}) // i18n-ok: Matrix error codes and their text are protocol, read by servers
}

// federation_domain is the domain a request was made to, by its Host.
func federation_domain(c *gin.Context) spec.ServerName {
	host := c.Request.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return spec.ServerName(strings.ToLower(host))
}

// federation_host is a server name's host, without the port it may carry, as
// the host policy names servers.
func federation_host(name spec.ServerName) string {
	host := string(name)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return host
}

// federation_verify checks a request's X-Matrix signature and answers the
// signed request - its origin, destination and content - or nil having
// answered. The library refuses a destination that is not one of this
// server's Matrix domains, or one it still sends as (federation_sending).
func federation_verify(c *gin.Context) *fclient.FederationRequest {
	domain := federation_domain(c)
	// A domain this server still sends as is one a request may be for, as
	// federation_route admits it: a server sent its last events asks after
	// the events they follow.
	request, failure := fclient.VerifyHTTPRequest(c.Request, time.Now(), domain, federation_sending, federation_keyring())
	if request == nil {
		message := "the request's signature could not be checked"
		if text, ok := failure.JSON.(interface{ Error() string }); ok {
			message = text.Error()
		}
		federation_error(c, failure.Code, "M_UNAUTHORIZED", message)
		return nil
	}
	if err := host_allowed(nil, "matrix", federation_host(request.Origin())); err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the server is blocked here")
		return nil
	}
	return request
}

// === Bounded maps ===

// A bounded is a map kept to a number of entries, each for a time: past the
// number the least recently used goes, and an entry whose time is up goes
// when next asked for, each handed to evicted where it is set. Where sliding
// is set, an entry's time starts again each time it is asked for.
type bounded[K comparable, V any] struct {
	lock    sync.Mutex
	size    int
	sliding time.Duration
	evicted func(V)
	entries map[K]*list.Element
	order   *list.List
}

type bounded_entry[K comparable, V any] struct {
	key     K
	value   V
	expires time.Time
}

func bounded_create[K comparable, V any](size int, sliding time.Duration, evicted func(V)) *bounded[K, V] {
	return &bounded[K, V]{size: size, sliding: sliding, evicted: evicted, entries: map[K]*list.Element{}, order: list.New()}
}

// get is an entry's value, marked as just used, or false where there is
// none or its time is up.
func (b *bounded[K, V]) get(key K) (V, bool) {
	var zero V
	b.lock.Lock()
	element := b.entries[key]
	if element == nil {
		b.lock.Unlock()
		return zero, false
	}
	entry := element.Value.(*bounded_entry[K, V])
	if time.Now().After(entry.expires) {
		b.order.Remove(element)
		delete(b.entries, key)
		b.lock.Unlock()
		b.evict(entry.value)
		return zero, false
	}
	b.order.MoveToFront(element)
	if b.sliding > 0 {
		entry.expires = time.Now().Add(b.sliding)
	}
	b.lock.Unlock()
	return entry.value, true
}

// put keeps a value for a time, in place of any the key had, dropping the
// least recently used past the map's size, and those at that end whose time
// is up: a map written to and seldom read would otherwise keep them until
// the size pushed them out. Where every entry is kept as long, those are all
// whose time is up.
func (b *bounded[K, V]) put(key K, value V, lifetime time.Duration) {
	var dropped []V
	b.lock.Lock()
	if element := b.entries[key]; element != nil {
		dropped = append(dropped, element.Value.(*bounded_entry[K, V]).value)
		b.order.Remove(element)
	}
	b.entries[key] = b.order.PushFront(&bounded_entry[K, V]{key: key, value: value, expires: time.Now().Add(lifetime)})
	for b.order.Len() > 1 {
		oldest := b.order.Back()
		entry := oldest.Value.(*bounded_entry[K, V])
		if b.order.Len() <= b.size && !time.Now().After(entry.expires) {
			break
		}
		b.order.Remove(oldest)
		delete(b.entries, entry.key)
		dropped = append(dropped, entry.value)
	}
	b.lock.Unlock()
	for _, value := range dropped {
		b.evict(value)
	}
}

// length is how many entries are kept, their time up or not.
func (b *bounded[K, V]) length() int {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.order.Len()
}

func (b *bounded[K, V]) evict(value V) {
	if b.evicted != nil {
		b.evicted(value)
	}
}

// === The client ===

// A federation_target is where a server name is reached: the address dialled,
// the name its certificate must carry and the Host the request names; and
// how long that is kept.
type federation_target struct {
	address  string
	tls      string
	host     string
	lifetime time.Duration
}

// A name resolved is kept a day, as the specification has a well-known
// document's answer kept by default, and one whose well-known document gave
// none an hour, as it has a failure kept at most: a name that does not exist
// is no different, and is not kept the day a real one is.
const (
	federation_resolved   = 24 * time.Hour
	federation_unresolved = time.Hour
)

// federation_targets are the names resolved, of every server this one has
// asked or been asked by, which anyone may name: kept to a number, the least
// recently used going first.
var federation_targets = bounded_create[string, federation_target](4096, 0, nil)

// federation_lookup finds a server's SRV records. A variable so tests can
// answer for names with none.
var federation_lookup = func(ctx context.Context, service string, name string) ([]*net.SRV, error) {
	_, records, err := net.DefaultResolver.LookupSRV(ctx, service, "tcp", name)
	return records, err
}

// federation_resolve finds where a server name is reached (the server-server
// specification's "Resolving server names").
func federation_resolve(ctx context.Context, name string) (federation_target, error) {
	if t, found := federation_targets.get(name); found {
		return t, nil
	}
	target, err := federation_resolve_fresh(ctx, name)
	if err != nil {
		return target, err
	}
	federation_targets.put(name, target, target.lifetime)
	return target, nil
}

func federation_resolve_fresh(ctx context.Context, name string) (federation_target, error) {
	host, port, err := net.SplitHostPort(name)
	if err != nil {
		host, port = name, ""
	}
	// An address, or a name with its port, is reached as it is.
	if net.ParseIP(host) != nil || port != "" {
		if port == "" {
			port = "8448"
		}
		return federation_target{address: net.JoinHostPort(host, port), tls: host, host: name, lifetime: federation_resolved}, nil
	}
	// The well-known document may delegate to another name.
	if delegated := federation_wellknown(ctx, host); delegated != "" {
		dhost, dport, err := net.SplitHostPort(delegated)
		if err != nil {
			dhost, dport = delegated, ""
		}
		if net.ParseIP(dhost) != nil || dport != "" {
			if dport == "" {
				dport = "8448"
			}
			return federation_target{address: net.JoinHostPort(dhost, dport), tls: dhost, host: delegated, lifetime: federation_resolved}, nil
		}
		if t, ok := federation_srv(ctx, dhost); ok {
			t.lifetime = federation_resolved
			return t, nil
		}
		return federation_target{address: net.JoinHostPort(dhost, "8448"), tls: dhost, host: dhost, lifetime: federation_resolved}, nil
	}
	if t, ok := federation_srv(ctx, host); ok {
		t.lifetime = federation_unresolved
		return t, nil
	}
	return federation_target{address: net.JoinHostPort(host, "8448"), tls: host, host: host, lifetime: federation_unresolved}, nil
}

// federation_srv reads a name's SRV records, the current service name and
// then the deprecated one: the target is dialled, and the certificate and
// Host are the name's own.
func federation_srv(ctx context.Context, name string) (federation_target, bool) {
	for _, service := range []string{"matrix-fed", "matrix"} {
		records, err := federation_lookup(ctx, service, name)
		if err == nil && len(records) > 0 {
			target := strings.TrimSuffix(records[0].Target, ".")
			return federation_target{address: net.JoinHostPort(target, strconv.Itoa(int(records[0].Port))), tls: name, host: name}, true
		}
	}
	return federation_target{}, false
}

// federation_wellknown reads a server name's /.well-known/matrix/server, the
// name it delegates to or "".
func federation_wellknown(ctx context.Context, name string) string {
	address := federation_scheme + "://" + name + "/.well-known/matrix/server"
	request, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return ""
	}
	request.Header.Set("Accept", "application/json")
	response, err := network_send(ctx, nil, "matrix", strings.ToLower(name)+"|matrix", request, 10)
	if err != nil {
		return ""
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return ""
	}
	var known struct {
		Server string `json:"m.server"`
	}
	data, err := read_limited(response.Body, 64<<10)
	if err != nil || json.Unmarshal(data, &known) != nil {
		return ""
	}
	return strings.TrimSpace(known.Server)
}

// A federation_transport carries the client's requests: a matrix:// address
// is resolved to the server's real one and sent under the host policy and the
// limiter, with the certificate checked against the server's name.
type federation_transport struct{}

func (federation_transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "matrix" {
		return nil, fmt.Errorf("not a Matrix address: %s", r.URL)
	}
	name := r.URL.Host
	hostname := federation_host(spec.ServerName(name))
	if err := host_allowed(nil, "matrix", hostname); err != nil {
		return nil, err
	}
	key := strings.ToLower(hostname) + "|matrix"
	if !rate_limit_host.allow(key) {
		return nil, rate_limit_refuse(rate_limit_host, key, "requests per minute to "+hostname)
	}
	target, err := federation_resolve(r.Context(), name)
	if err != nil {
		return nil, err
	}
	out := r.Clone(r.Context())
	out.URL = &url.URL{Scheme: federation_scheme, Host: target.address, Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	out.Host = target.host
	if out.Header.Get("User-Agent") == "" {
		out.Header.Set("User-Agent", "Mochi/"+build_version)
	}
	transport := federation_transports(target.tls)
	response, err := transport.RoundTrip(out)
	if err != nil {
		return nil, err
	}
	// Bounded as it is read, past the transport's own decompression, so an
	// answer made small to send cannot grow without end here either.
	maximum := federation_answer_maximum(r.URL.Path)
	response.Body = &federation_bounded{reader: response.Body, remaining: maximum, maximum: maximum, server: name}
	return response, nil
}

// federation_answers bounds another server's answers by the path asked, by
// what the protocol has them carry: a room's whole state and its auth chain -
// send_join and state - up to 500 MiB, as Synapse takes them; the ids of a
// whole state, or an auth chain, up to 100 MiB, Synapse's bound on any
// answer; a run of events asked by count up to 16 MiB; and the keys of
// devices, which a large room's members on one server hold thousands of, up
// to 32 MiB.
var federation_answers = []struct {
	prefixes []string
	maximum  int64
}{
	{[]string{"/_matrix/federation/v1/send_join/", "/_matrix/federation/v2/send_join/", "/_matrix/federation/v1/state/"}, 500 << 20},
	{[]string{"/_matrix/federation/v1/state_ids/", "/_matrix/federation/v1/event_auth/"}, 100 << 20},
	{[]string{"/_matrix/federation/v1/backfill/", "/_matrix/federation/v1/get_missing_events/"}, 16 << 20},
	{[]string{"/_matrix/federation/v1/user/keys/query", "/_matrix/federation/v1/user/keys/claim", "/_matrix/federation/v1/user/devices/"}, 32 << 20},
}

// federation_answer_maximum is the most of an answer another server may
// send to a request on a path: as federation_answers has it, a file what one
// may hold with its multipart framing, and anything else up to 1 MiB.
func federation_answer_maximum(path string) int64 {
	for _, prefix := range []string{"/_matrix/federation/v1/media/", "/_matrix/media/"} {
		if strings.HasPrefix(path, prefix) {
			return int64(media_maximum) + 64<<10
		}
	}
	for _, class := range federation_answers {
		for _, prefix := range class.prefixes {
			if strings.HasPrefix(path, prefix) {
				return class.maximum
			}
		}
	}
	return 1 << 20
}

// A federation_bounded is an answer's body that fails once more than its
// maximum has been read.
type federation_bounded struct {
	reader    io.ReadCloser
	remaining int64
	maximum   int64
	server    string
}

func (b *federation_bounded) Read(data []byte) (int, error) {
	if b.remaining < 0 {
		return 0, fmt.Errorf("the answer from %s is larger than %d bytes", b.server, b.maximum)
	}
	// One byte past the maximum is read, to tell an answer of exactly the
	// maximum from a larger one.
	if int64(len(data)) > b.remaining+1 {
		data = data[:b.remaining+1]
	}
	n, err := b.reader.Read(data)
	b.remaining -= int64(n)
	if b.remaining < 0 {
		return n + int(b.remaining), fmt.Errorf("the answer from %s is larger than %d bytes", b.server, b.maximum)
	}
	return n, err
}

func (b *federation_bounded) Close() error {
	return b.reader.Close()
}

// federation_transports_cache is a transport for each certificate name in
// use: its connections are checked against that name, so names that share
// an address cannot share them. Kept to a number, and each while it is used,
// a transport going has its idle connections closed.
var federation_transports_cache = bounded_create[string, *http.Transport](federation_transports_maximum, 10*time.Minute, func(t *http.Transport) { t.CloseIdleConnections() })

// federation_transports_maximum is how many certificate names' transports
// are kept.
const federation_transports_maximum = 1024

var federation_transports_lock sync.Mutex

// federation_transports is the transport for a certificate name: the
// private-address check in its dialler as everywhere, and the certificate
// checked against the server's name whatever address is dialled.
func federation_transports(name string) *http.Transport {
	federation_transports_lock.Lock()
	defer federation_transports_lock.Unlock()
	if t, found := federation_transports_cache.get(name); found {
		return t
	}
	t := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
			Control: func(network string, address string, _ syscall.RawConn) error {
				return url_address_allowed(address)
			},
		}).DialContext,
		TLSClientConfig:     &tls.Config{ServerName: name},
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     90 * time.Second,
		MaxIdleConnsPerHost: 4,
		// Any server a remote names answers here: its headers are read no
		// further than url_transport reads a stranger's.
		MaxResponseHeaderBytes: url_header_maximum,
	}
	federation_transports_cache.put(name, t, 10*time.Minute)
	return t
}

// federation_get sends a signed GET to another server from one of this
// server's domains, decoding the answer as it came.
func federation_get(ctx context.Context, local spec.ServerName, server string, path string, into any) error {
	return federation_signed(ctx, local, "GET", server, path, nil, into)
}

// federation_ask sends a signed request to another server from the domain of
// the user it is for, decoding the answer as it came.
func federation_ask(ctx context.Context, user string, method string, server string, path string, content any, into any) error {
	id, err := spec.NewUserID(user, true)
	if err != nil {
		return err
	}
	return federation_signed(ctx, id.Domain(), method, server, path, content, into)
}

// federation_signed sends a request to another server signed as one of this
// server's domains, with content where there is some, decoding the answer.
func federation_signed(ctx context.Context, local spec.ServerName, method string, server string, path string, content any, into any) error {
	identity := federation_identity_of(local)
	if identity == nil {
		return fmt.Errorf("this server does not speak for %s", local)
	}
	request := fclient.NewFederationRequest(method, identity.domain, spec.ServerName(server), path)
	if content != nil {
		if err := request.SetContent(content); err != nil {
			return err
		}
	}
	if err := request.Sign(identity.domain, identity.key, identity.private); err != nil {
		return err
	}
	prepared, err := request.HTTPRequest()
	if err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, federation_timeout)
	defer cancel()
	return federation_client().DoRequestAndParseResponse(bounded, prepared.WithContext(bounded), into)
}

// federation_client is the client the engine sends with, signing as each of
// the server's Matrix domains. A variable so tests can hand over their own.
var federation_client = func() fclient.FederationClient {
	return fclient.NewFederationClient(federation_signing(), fclient.WithTransport(federation_transport{}), fclient.WithTimeout(federation_timeout))
}

// === Keys ===

// federation_keys is the cache of other servers' keys the key ring reads,
// answering this server's own keys itself.
type federation_keys struct{}

func (federation_keys) FetcherName() string { return "networks.db" }

func (federation_keys) FetchKeys(ctx context.Context, requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp) (map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult, error) {
	out := map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult{}
	db := networks_database()
	for request := range requests {
		if id := federation_identity_of(request.ServerName); id != nil {
			if request.KeyID == id.key {
				out[request] = gomatrixserverlib.PublicKeyLookupResult{
					VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(id.public)},
					ExpiredTS:    gomatrixserverlib.PublicKeyNotExpired,
					ValidUntilTS: spec.AsTimestamp(time.Now().Add(federation_key_validity)),
				}
			} else if row, _ := db.row("select public, expired from retired where domain=? and key=?", string(id.domain), string(request.KeyID)); row != nil {
				if public, err := base64.RawStdEncoding.DecodeString(row_string(row, "public")); err == nil {
					out[request] = gomatrixserverlib.PublicKeyLookupResult{
						VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(public)},
						ExpiredTS:    spec.Timestamp(row_int(row, "expired")),
						ValidUntilTS: spec.Timestamp(row_int(row, "expired")),
					}
				}
			}
			continue
		}
		row, _ := db.row("select public, valid, expired from servers where name=? and key=?", string(request.ServerName), string(request.KeyID))
		if row == nil {
			continue
		}
		public, err := base64.RawStdEncoding.DecodeString(row_string(row, "public"))
		if err != nil {
			continue
		}
		out[request] = gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(public)},
			ExpiredTS:    spec.Timestamp(row_int(row, "expired")),
			ValidUntilTS: spec.Timestamp(row_int(row, "valid")),
		}
	}
	return out, nil
}

func (federation_keys) StoreKeys(ctx context.Context, results map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult) error {
	db := networks_database()
	for request, result := range results {
		if federation_local(request.ServerName) {
			continue
		}
		db.exec("insert into servers (name, key, public, valid, expired) values (?, ?, ?, ?, ?) on conflict(name, key) do update set public=excluded.public, valid=excluded.valid, expired=excluded.expired",
			string(request.ServerName), string(request.KeyID), base64.RawStdEncoding.EncodeToString(result.Key), int64(result.ValidUntilTS), int64(result.ExpiredTS))
	}
	return nil
}

// federation_keyring checks signatures: the keys from the cache, else fetched
// from the server itself.
func federation_keyring() *gomatrixserverlib.KeyRing {
	return &gomatrixserverlib.KeyRing{
		KeyFetchers: []gomatrixserverlib.KeyFetcher{&gomatrixserverlib.DirectKeyFetcher{Client: federation_client(), IsLocalServerName: federation_local}},
		KeyDatabase: federation_keys{},
	}
}

// federation_keys_retired are a domain's old keys as its key document lists
// them: each with when it stopped signing.
func federation_keys_retired(domain spec.ServerName) map[string]any {
	out := map[string]any{}
	rows, _ := networks_database().rows("select key, public, expired from retired where domain=?", string(domain))
	for _, row := range rows {
		out[row_string(row, "key")] = map[string]any{"key": row_string(row, "public"), "expired_ts": row_int(row, "expired")}
	}
	return out
}

// federation_key_answer is the signed document of a domain's keys.
func federation_key_answer(id *federation_identity) ([]byte, error) {
	document := map[string]any{
		"server_name":     string(id.domain),
		"valid_until_ts":  int64(spec.AsTimestamp(time.Now().Add(federation_key_validity))),
		"verify_keys":     map[string]any{string(id.key): map[string]any{"key": base64.RawStdEncoding.EncodeToString(id.public)}},
		"old_verify_keys": federation_keys_retired(id.domain),
	}
	unsigned, err := json.Marshal(document)
	if err != nil {
		return nil, err
	}
	return gomatrixserverlib.SignJSON(string(id.domain), id.key, id.private, unsigned)
}

// === Routes ===

// federation_methods are the methods each federation route the engine
// answers takes, by its version and first segment.
var federation_methods = map[string][]string{
	"v1/send": {"PUT"}, "v1/make_join": {"GET"}, "v1/send_join": {"PUT"}, "v2/send_join": {"PUT"},
	"v1/make_leave": {"GET"}, "v1/send_leave": {"PUT"}, "v2/send_leave": {"PUT"}, "v2/invite": {"PUT"},
	"v1/event": {"GET"}, "v1/state": {"GET"}, "v1/state_ids": {"GET"}, "v1/event_auth": {"GET"},
	"v1/get_missing_events": {"POST"}, "v1/backfill": {"GET"}, "v1/query": {"GET"},
	"v1/make_knock": {"GET"}, "v1/send_knock": {"PUT"}, "v1/hierarchy": {"GET"}, "v1/user": {"GET", "POST"},
	"v1/media": {"GET"}, "v1/publicRooms": {"GET", "POST"}, "v1/timestamp_to_event": {"GET"},
}

// federation_route dispatches a request on the engine's paths.
func federation_route(c *gin.Context) bool {
	path := c.Request.URL.Path
	method := c.Request.Method
	domain := federation_domain(c)
	clients_adopt(domain)
	// A domain this server still sends as is found, and asked of the events
	// it is sent, as before: the server sent to checks them by its keys and
	// may ask for those they follow.
	switch {
	case path == "/.well-known/matrix/server":
		if !federation_sending(domain) {
			return false
		}
		c.JSON(http.StatusOK, map[string]any{"m.server": string(domain) + ":443"})
		return true
	case path == "/_matrix/key/v2/server" || strings.HasPrefix(path, "/_matrix/key/v2/server/"):
		id := federation_identity_of(domain)
		if id == nil {
			federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no Matrix server here")
			return true
		}
		signed, err := federation_key_answer(id)
		if err != nil {
			federation_error(c, http.StatusInternalServerError, "M_UNKNOWN", "the keys could not be signed")
			return true
		}
		c.Data(http.StatusOK, "application/json", signed)
		return true
	case path == "/_matrix/federation/v1/version":
		if method != "GET" {
			federation_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "unrecognised request")
			return true
		}
		c.JSON(http.StatusOK, map[string]any{"server": map[string]any{"name": "Mochi", "version": build_version}})
		return true
	case strings.HasPrefix(path, "/_matrix/federation/"):
		if !federation_sending(domain) {
			federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no Matrix server here")
			return true
		}
		// A path the engine has no route for is unknown whoever asks, and
		// one asked with another method is told so, before any signature is
		// checked, as Synapse answers them.
		segments := strings.Split(strings.TrimPrefix(path, "/_matrix/federation/"), "/")
		methods, known := []string(nil), false
		if len(segments) >= 2 {
			methods, known = federation_methods[segments[0]+"/"+segments[1]]
		}
		if !known {
			federation_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "unrecognised request")
			return true
		}
		if !slices.Contains(methods, method) {
			federation_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "unrecognised request")
			return true
		}
		request := federation_verify(c)
		if request == nil {
			return true
		}
		// Split as sent: an event id of version 3 may hold a slash, escaped.
		federation_dispatch(c, method, strings.Split(strings.TrimPrefix(url_escaped(c.Request.URL), "/_matrix/federation/"), "/"), request)
		return true
	}
	federation_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "unrecognised request")
	return true
}

// federation_dispatch answers a signed federation request by its path's
// segments after /_matrix/federation/.
func federation_dispatch(c *gin.Context, method string, parts []string, r *fclient.FederationRequest) {
	segment := func(i int) string {
		if i < len(parts) {
			value, err := url.PathUnescape(parts[i])
			if err == nil {
				return value
			}
			return parts[i]
		}
		return ""
	}
	route := method + " " + segment(0) + "/" + segment(1)
	// A room's server access list is applied to the server asking at the
	// endpoints of its events and memberships, as the specification lists
	// them; a transaction's events are checked one by one (rooms_receive).
	switch route {
	case "GET v1/make_join", "PUT v1/send_join", "PUT v2/send_join", "GET v1/make_leave", "PUT v1/send_leave", "PUT v2/send_leave", "PUT v2/invite",
		"GET v1/make_knock", "PUT v1/send_knock", "GET v1/state", "GET v1/state_ids", "GET v1/event_auth", "POST v1/get_missing_events", "GET v1/backfill":
		if !rooms_acl_allows(segment(2), r.Origin()) {
			federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the room's server access list denies this server")
			return
		}
	}
	// Someone the owner blocks joins and knocks on no room here.
	if (route == "GET v1/make_join" || route == "GET v1/make_knock") && server_blocked(segment(3)) {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the user is blocked")
		return
	}
	switch {
	case route == "PUT v1/send" && len(parts) == 3:
		federation_receive_transaction(c, r, segment(2))
	case route == "GET v1/make_join" && len(parts) == 4:
		rooms_make_join(c, r, segment(2), segment(3))
	case (route == "PUT v2/send_join" || route == "PUT v1/send_join") && len(parts) == 4:
		rooms_send_join(c, r, segment(2), segment(3), segment(0) == "v1")
	case route == "GET v1/make_leave" && len(parts) == 4:
		rooms_make_leave(c, r, segment(2), segment(3))
	case (route == "PUT v2/send_leave" || route == "PUT v1/send_leave") && len(parts) == 4:
		rooms_send_leave(c, r, segment(2), segment(3), segment(0) == "v1")
	case route == "PUT v2/invite" && len(parts) == 4:
		rooms_invite_received(c, r, segment(2), segment(3))
	case route == "GET v1/event" && len(parts) == 3:
		rooms_serve_event(c, r, segment(2))
	case route == "GET v1/state" && len(parts) == 3:
		rooms_serve_state(c, r, segment(2), c.Query("event_id"), false)
	case route == "GET v1/state_ids" && len(parts) == 3:
		rooms_serve_state(c, r, segment(2), c.Query("event_id"), true)
	case route == "GET v1/event_auth" && len(parts) == 4:
		rooms_serve_auth(c, r, segment(2), segment(3))
	case route == "POST v1/get_missing_events" && len(parts) == 3:
		rooms_serve_missing(c, r, segment(2))
	case route == "GET v1/backfill" && len(parts) == 3:
		rooms_serve_backfill(c, r, segment(2), c.QueryArray("v"), c.Query("limit"))
	case route == "GET v1/query" && segment(2) == "profile":
		rooms_serve_profile(c, c.Query("user_id"), c.Query("field"))
	case route == "GET v1/query" && segment(2) == "directory":
		rooms_serve_alias(c, c.Query("room_alias"))
	case route == "GET v1/make_knock" && len(parts) == 4:
		rooms_make_knock(c, r, segment(2), segment(3))
	case route == "PUT v1/send_knock" && len(parts) == 4:
		rooms_send_knock(c, r, segment(2), segment(3))
	case route == "GET v1/timestamp_to_event" && len(parts) == 3:
		rooms_serve_nearest(c, r, segment(2))
	case route == "GET v1/hierarchy" && len(parts) == 3:
		rooms_serve_hierarchy(c, r, segment(2))
	case route == "GET v1/user" && segment(2) == "devices" && len(parts) == 4:
		keyring_serve_devices(c, segment(3))
	case route == "POST v1/user" && segment(2) == "keys":
		switch segment(3) {
		case "query":
			keyring_serve_query(c, r)
		case "claim":
			keyring_serve_claim(c, r)
		default:
			federation_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "unrecognised request")
		}
	case route == "GET v1/media" && (segment(2) == "download" || segment(2) == "thumbnail") && len(parts) == 4:
		content_serve(c, r, segment(3))
	case route == "GET v1/publicRooms" || route == "POST v1/publicRooms":
		rooms_serve_published(c, r)
	default:
		federation_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "unrecognised request")
	}
}

// === Transactions in ===

// federation_receive_transaction takes a transaction from another server:
// each room event is processed in turn and answered for, then each ephemeral
// one (signals.go). A transaction already taken is answered at once.
func federation_receive_transaction(c *gin.Context, r *fclient.FederationRequest, id string) {
	origin := string(r.Origin())
	db := networks_database()
	if seen, _ := db.exists("select 1 from transactions where origin=? and id=?", origin, id); seen {
		c.JSON(http.StatusOK, map[string]any{"pdus": map[string]any{}})
		return
	}
	var t struct {
		PDUs []json.RawMessage `json:"pdus"`
		EDUs []json.RawMessage `json:"edus"`
	}
	if err := json.Unmarshal(r.Content(), &t); err != nil || len(t.PDUs) > 50 || len(t.EDUs) > 100 {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not a transaction")
		return
	}
	results := map[string]any{}
	// What its events lack is fetched from the servers that sent them within
	// one deadline for the whole transaction.
	ctx, cancel := context.WithTimeout(c.Request.Context(), federation_transaction_deadline)
	defer cancel()
	for _, raw := range t.PDUs {
		// A fault in taking one event is that event's failure alone, as
		// Synapse answers any exception in one, and the rest are still taken.
		var id string
		var err error
		guard("Matrix event from "+origin, func() {
			id, err = rooms_identify(raw), fmt.Errorf("the event could not be taken")
		}, func() {
			id, err = rooms_receive(ctx, r.Origin(), raw)
		})
		if id == "" {
			continue
		}
		// An event taken and kept as rejected was handled; only one that
		// could not be is an error.
		if rejection := (rooms_rejection{}); err != nil && !errors.As(err, &rejection) {
			results[id] = map[string]any{"error": federation_reason(err)}
		} else {
			results[id] = map[string]any{}
		}
	}
	var out rooms_outbox
	for _, raw := range t.EDUs {
		signals_receive(r.Origin(), raw, &out)
	}
	out.flush()
	db.exec("insert or ignore into transactions (origin, id, received) values (?, ?, ?)", origin, id, now())
	db.exec("delete from transactions where received<?", now()-7*86400)
	c.JSON(http.StatusOK, map[string]any{"pdus": results})
}

// federation_reason is why something failed, as the server it is told to
// reads it: where another server refused a request on the way, its own code
// and message in place of its answer's raw bytes.
func federation_reason(err error) string {
	var remote gomatrix.HTTPError
	if !errors.As(err, &remote) {
		return err.Error()
	}
	return strings.Replace(err.Error(), remote.Error(), federation_refusal(remote), 1)
}

// federation_refusal is what another server's refusal says: its code and
// message, or the status it answered where it gave neither.
func federation_refusal(remote gomatrix.HTTPError) string {
	var answer gomatrix.RespError
	if json.Unmarshal(remote.Contents, &answer) == nil && answer.ErrCode != "" {
		return answer.ErrCode + ": " + answer.Err
	}
	return fmt.Sprintf("the other server answered %d", remote.Code)
}

// === Transactions out ===

// federation_workers is each destination with a worker running, and what
// tells it more was queued.
var federation_workers = map[string]chan struct{}{}
var federation_workers_lock sync.Mutex

// federation_send queues a room event for each server given, other than this
// one's own domains and the server of its sender, which has it already: sent
// from its sender's domain where that is this server's, else from the domain
// this server speaks for the room as.
func federation_send(destinations []string, event gomatrixserverlib.PDU) {
	user, err := spec.NewUserID(string(event.SenderID()), true)
	if err != nil {
		return
	}
	origin := string(user.Domain())
	if !federation_local(user.Domain()) {
		origin = string(rooms_local(event.RoomID().String()))
	}
	var others []string
	for _, destination := range destinations {
		if !strings.EqualFold(destination, string(user.Domain())) {
			others = append(others, destination)
		}
	}
	federation_queue(others, origin, "pdu", event.EventID())
}

// federation_signal queues an ephemeral event - typing, a read receipt,
// presence - from one of this server's domains for each server given. One a
// server has not taken within ten minutes is dropped, since it says nothing
// worth knowing late.
func federation_signal(destinations []string, origin string, kind string, content any) {
	federation_queue(destinations, origin, "edu", json_encode(map[string]any{"edu_type": kind, "content": content}))
}

// federation_message queues an ephemeral event that must not be lost - an
// event sent to a device, a change to someone's devices or keys - for each
// server given: kept as long as a room event is.
func federation_message(destinations []string, origin string, kind string, content any) {
	federation_queue(destinations, origin, "message", json_encode(map[string]any{"edu_type": kind, "content": content}))
}

// federation_queue adds a row for each destination and wakes its worker.
func federation_queue(destinations []string, origin string, kind string, body string) {
	if origin == "" {
		return
	}
	db := networks_database()
	for _, destination := range destinations {
		if destination == "" || federation_local(spec.ServerName(destination)) {
			continue
		}
		// Queued from background goroutines as well as requests: a failed
		// write is reported, never raised.
		if err := db.exec_e("insert into outbox (destination, origin, kind, body, created) values (?, ?, ?, ?, ?)", destination, origin, kind, body, now()); err != nil {
			warn("Matrix message to %s could not be queued: %v", destination, err)
			continue
		}
		federation_worker_start(destination)
	}
}

// federation_worker_start runs a destination's worker, or tells the running
// one there is more.
func federation_worker_start(destination string) {
	federation_workers_lock.Lock()
	wake, running := federation_workers[destination]
	if !running {
		wake = make(chan struct{}, 1)
		federation_workers[destination] = wake
	}
	federation_workers_lock.Unlock()
	if running {
		select {
		case wake <- struct{}{}:
		default:
		}
		return
	}
	// A worker that panics, as a failed database's must() raises, is let go
	// of, so the next event queued for the destination starts another.
	go guard("Matrix federation", func() {
		federation_workers_lock.Lock()
		if federation_workers[destination] == wake {
			delete(federation_workers, destination)
		}
		federation_workers_lock.Unlock()
	}, func() { federation_worker(destination, wake) })
}

// federation_worker_done ends a destination's worker where nothing was
// queued since it last looked, and answers whether it ended.
func federation_worker_done(destination string, wake chan struct{}) bool {
	federation_workers_lock.Lock()
	defer federation_workers_lock.Unlock()
	select {
	case <-wake:
		return false
	default:
	}
	delete(federation_workers, destination)
	return true
}

// federation_backoff is how long a destination waits after failures in a row:
// doubling from thirty seconds to a day.
func federation_backoff(failures int64) int64 {
	wait := int64(30)
	for i := int64(1); i < failures && wait < 86400; i++ {
		wait *= 2
	}
	return min(wait, 86400)
}

// federation_worker sends a destination's queue in transactions of up to
// fifty room events and a hundred ephemeral ones, all from one domain of this
// server, until it is empty, waiting out its backoff after a failure; more
// queued meanwhile has it look again, but not before its backoff ends. What
// has waited a week for a server that never answers is dropped.
func federation_worker(destination string, wake chan struct{}) {
	db := networks_database()
	for {
		db.exec("delete from outbox where destination=? and (created<? or (kind='edu' and created<?) or origin='')", destination, now()-7*86400, now()-600)
		if row, _ := db.row("select retry from destinations where name=?", destination); row != nil {
			if wait := row_int(row, "retry") - now(); wait > 0 {
				select {
				case <-time.After(time.Duration(min(wait, 3600)) * time.Second):
				case <-wake:
				}
				continue
			}
		}
		first, _ := db.row("select origin from outbox where destination=? order by id limit 1", destination)
		if first == nil {
			if federation_worker_done(destination, wake) {
				return
			}
			continue
		}
		origin := row_string(first, "origin")
		// A row this server cannot sign for would hold up the rest. One
		// queued from a domain it no longer speaks for still goes, signed as
		// the domain was (federation_sending).
		if !federation_sending(spec.ServerName(origin)) {
			db.exec("delete from outbox where destination=? and origin=?", destination, origin)
			continue
		}
		var ids []any
		var pdus []json.RawMessage
		rows, _ := db.rows("select id, body from outbox where destination=? and origin=? and kind='pdu' order by id limit 50", destination, origin)
		for _, row := range rows {
			ids = append(ids, row["id"])
			if event := rooms_event(row_string(row, "body")); event != nil {
				pdus = append(pdus, event.JSON())
			}
		}
		var edus []gomatrixserverlib.EDU
		rows, _ = db.rows("select id, body from outbox where destination=? and origin=? and kind in ('edu', 'message') order by id limit 100", destination, origin)
		for _, row := range rows {
			ids = append(ids, row["id"])
			var edu gomatrixserverlib.EDU
			if json.Unmarshal([]byte(row_string(row, "body")), &edu) == nil {
				edu.Origin, edu.Destination = origin, destination
				edus = append(edus, edu)
			}
		}
		err := error(nil)
		// A transaction of ephemeral events alone still lists its room events,
		// as none: servers refuse one without the list.
		if pdus == nil {
			pdus = []json.RawMessage{}
		}
		if len(pdus)+len(edus) > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), federation_timeout+10*time.Second)
			_, err = federation_client().SendTransaction(ctx, gomatrixserverlib.Transaction{
				TransactionID:  gomatrixserverlib.TransactionID(uid()),
				Origin:         spec.ServerName(origin),
				Destination:    spec.ServerName(destination),
				OriginServerTS: spec.AsTimestamp(time.Now()),
				PDUs:           pdus,
				EDUs:           edus,
			})
			cancel()
		}
		if err != nil {
			var limited *RateLimitError
			if errors.As(err, &limited) {
				time.Sleep(time.Duration(max(limited.Retry, 1)) * time.Second)
				continue
			}
			debug("Matrix transaction to %s failed: %v", destination, err)
			db.exec("insert into destinations (name, failures, retry) values (?, 1, 0) on conflict(name) do update set failures=failures+1", destination)
			row, _ := db.row("select failures from destinations where name=?", destination)
			db.exec("update destinations set retry=? where name=?", now()+federation_backoff(row_int(row, "failures")), destination)
			continue
		}
		db.exec("delete from destinations where name=?", destination)
		db.exec("delete from outbox where id in ("+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+")", ids...)
		db.exec(federation_forgotten)
	}
}

// federation_forgotten deletes the events kept only to be sent of rooms no one
// here is in any longer, once every server has them (rooms_forget).
const federation_forgotten = "delete from events where room in (select id from rooms where state=-1) and id not in (select body from outbox where kind='pdu')"

// federation_log carries the library's warnings to the debug log.
type federation_log struct{}

func (federation_log) Write(line []byte) (int, error) {
	debug("Matrix: %s", strings.TrimSpace(string(line)))
	return len(line), nil
}

// federation_manager starts a worker for every destination with events
// waiting at startup; federation_send starts the rest. Each day what waited
// past its time for the key store's devices goes (keyring.go), and the
// sign-in server's registrations that hold no token (client_sweep).
func federation_manager() {
	logrus.SetOutput(federation_log{})
	logrus.SetLevel(logrus.WarnLevel)
	if !networks_development {
		return
	}
	rows, _ := networks_database().rows("select distinct destination from outbox")
	for _, row := range rows {
		federation_worker_start(row_string(row, "destination"))
	}
	// Each pass is guarded: one that panics is logged, and the next runs as
	// ever.
	go func() {
		for range time.Tick(24 * time.Hour) {
			guard("key store prune", nil, keyring_prune)
			guard("sign-in sweep", nil, client_sweep)
		}
	}()
	go func() {
		for range time.Tick(time.Minute) {
			guard("Matrix presence lapse", nil, clients_presence_lapse)
		}
	}()
}
