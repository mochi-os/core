// Mochi server: People on other networks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// An author in feeds, forums and chat is either a Mochi identity or a person's
// own permanent identifier on another network, stored as it is: an ActivityPub
// account URL, a Bluesky DID, a Matrix address, an XMPP address with its
// scheme. The two kinds cannot be confused, since a Mochi identity never
// contains a colon and each of these does. Apps validate an author with
// mochi.text.valid(..., "author") and show one with mochi.account.resolve, which
// turns the identifier into a name, an avatar and a readable address fetched
// from the network and cached. The raw identifier is never displayed.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
)

// The identifier forms, by network.
var resolve_did_re = regexp.MustCompile(`^did:(plc:[a-z2-7]{24}|web:[a-z0-9.-]+(%3A[0-9]+)?(:[a-zA-Z0-9._-]+)*)$`)
var resolve_matrix_re = regexp.MustCompile(`^@[^@:\s/]{1,255}:[a-zA-Z0-9.-]+(:[0-9]+)?$`)
var resolve_xmpp_re = regexp.MustCompile(`^xmpp:[^@\s/]{1,255}@[a-zA-Z0-9.-]+$`)
var resolve_acct_re = regexp.MustCompile(`^@?([^@\s/]{1,255})@([a-zA-Z0-9.-]+)$`)

// author_network says which network an identifier belongs to - "fediverse",
// "bluesky", "matrix" or "xmpp" - or empty for none of them.
func author_network(identifier string) string {
	switch {
	case strings.HasPrefix(identifier, "https://"), url_allow_private && strings.HasPrefix(identifier, "http://"):
		// An http id is a stand-in server on loopback under the development
		// switch that admits private addresses; nowhere else.
		u, err := url.Parse(identifier)
		if err != nil || u.Host == "" || u.User != nil || len(identifier) > 2048 || strings.ContainsAny(identifier, " \t\r\n") {
			return ""
		}
		return "fediverse"
	case resolve_did_re.MatchString(identifier):
		return "bluesky"
	case resolve_matrix_re.MatchString(identifier):
		return "matrix"
	case resolve_xmpp_re.MatchString(identifier):
		return "xmpp"
	}
	return ""
}

// author_valid is the "author" validator: a Mochi identity or a network
// identifier of a known kind.
func author_valid(s string) bool {
	return valid(s, "entity") || author_network(s) != ""
}

// resolved is what the UI shows for a person on another network, and what
// sending to them needs.
type resolved struct {
	Network  string `json:"network"`
	Type     string `json:"type"`     // what the network says it is: person, group, service
	Address  string `json:"address"`  // readable, such as @bob@lemmy.world
	Username string `json:"username"` // the name on its server, without the host
	Host     string `json:"host"`     // the server the identifier names, where it names one
	Server   string `json:"server"`   // where the person's records are read: a Bluesky data server
	Name     string `json:"name"`
	Avatar   string `json:"avatar"`
	URL      string `json:"url"`    // the person's page, where the network has one
	ID       string `json:"id"`     // the person's permanent identifier
	Inbox    string `json:"inbox"`  // where to deliver to the person, on the fediverse
	Shared   string `json:"shared"` // their server's shared inbox, where it has one
	Outbox   string `json:"outbox"` // where the person's posts are read, on the fediverse
	// Followers is the collection a fediverse person addresses their
	// followers by, as their document names it.
	Followers string `json:"followers"`
	// Template is the server's subscribe template from WebFinger, where it
	// publishes one: the page a visitor is sent to with {uri} to follow or
	// reply to someone from their own account.
	Template string `json:"template"`
	// Locked is a fediverse account that approves its followers one by one,
	// so a Follow waits for its Accept.
	Locked bool `json:"locked"`
	// Summary is the actor's own description, as HTML; Sensitive marks a
	// group whose posts are all taken as sensitive.
	Summary   string `json:"summary"`
	Sensitive bool   `json:"sensitive"`
	// Aliases are the other identifiers the person says are theirs
	// (alsoKnownAs), which a Move from one of them must name; Moved is where
	// the person has moved to, where they have.
	Aliases []string `json:"aliases"`
	Moved   string   `json:"moved"`
}

// resolved_host is the host the host policy judges a resolved person by: the
// one their identifier names, else their data server's, since a did:plc names
// no host of its own.
func resolved_host(r *resolved) string {
	if host := identifier_host(r.ID); host != "" {
		return host
	}
	return identifier_host(r.Server)
}

// identifier_host is the host an identifier names, for the host policy, as
// the transport dials it (url_host): empty where the identifier names none,
// as a did:plc does, or a host IDNA refuses.
func identifier_host(identifier string) string {
	host := ""
	switch {
	case strings.HasPrefix(identifier, "https://"), url_allow_private && strings.HasPrefix(identifier, "http://"):
		if u, err := url.Parse(identifier); err == nil {
			host = u.Hostname()
		}
	case strings.HasPrefix(identifier, "xmpp:"):
		if i := strings.LastIndexByte(identifier, '@'); i >= 0 {
			host = identifier[i+1:]
		}
	case strings.HasPrefix(identifier, "did:web:"):
		host = strings.ReplaceAll(strings.SplitN(strings.TrimPrefix(identifier, "did:web:"), ":", 2)[0], "%3A", ":")
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	case resolve_matrix_re.MatchString(identifier):
		host = identifier[strings.IndexByte(identifier, ':')+1:]
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	default:
		if m := resolve_acct_re.FindStringSubmatch(identifier); m != nil {
			host = m[2]
		} else if resolve_handle_form(identifier) {
			host = identifier
		}
	}
	return url_host(host)
}

// resolve_handle_form says whether a string is shaped as a Bluesky handle and
// as no other identifier: domain labels with dots between, no @, no scheme.
func resolve_handle_form(s string) bool {
	return !strings.ContainsAny(s, "@:/") && bluesky_handle_re.MatchString(strings.ToLower(s))
}

// resolve_network_of says which network a lookup string belongs to: an author
// identifier's network, else the fediverse for a handle such as bob@lemmy.world
// and Bluesky for one such as alice.bsky.social.
func resolve_network_of(identifier string) string {
	network := author_network(identifier)
	switch {
	case network != "":
	case resolve_acct_re.MatchString(identifier) && !strings.HasPrefix(identifier, "xmpp:"):
		network = "fediverse"
	case resolve_handle_form(identifier):
		network = "bluesky"
	}
	return network
}

// resolve_allowed is the host policy for a lookup: the identifier's network is
// on, the owner does not block the person, and their host is blocked by
// neither the server nor the user. The user's own blocks are the caller's;
// the owner's and the limiter apply inside the fetch, to every host it
// reaches.
func resolve_allowed(user *User, identifier string) error {
	network := resolve_network_of(identifier)
	if server_blocked(identifier) {
		return &host_refusal{Host: identifier_host(identifier), Reason: identifier + " is blocked on this server"}
	}
	if host := identifier_host(identifier); host != "" {
		return host_allowed(user, network, host)
	}
	if network != "" && !network_enabled(network) {
		return &host_refusal{Reason: network + " is off", Off: true}
	}
	return nil
}

// The cache: a lookup fetched from the network is kept for a day, a failed one
// for an hour, so a feed of a hundred comments by one person costs one fetch.
// A failure that may pass (resolve_transient: the host down or slow) is kept
// a minute, sparing the host the retries of a burst without answering "not
// found" for an hour after it is back, and while kept answers the same error,
// so a caller still sees it may pass. Bounded by count; when full the whole
// cache is dropped, which costs a refetch and nothing else.
const resolve_cache_success = 24 * time.Hour
const resolve_cache_failure = time.Hour
const resolve_cache_transient = time.Minute
const resolve_cache_maximum = 10000

type resolve_entry struct {
	value   *resolved
	expires time.Time
	failure error
	// signed is when a lookup carrying a signer made the entry, zero where
	// the lookup carried none.
	signed time.Time
}

// resolve_partial says whether a fediverse person was resolved without their
// actor document, from what WebFinger and the public account details say
// (resolve_refused): it has no inbox, so nothing can be sent to them from it.
func resolve_partial(r *resolved) bool {
	return r != nil && r.Network == "fediverse" && r.Inbox == ""
}

// resolve_kept says whether a signed lookup takes a cached entry as it is.
// A server in secure mode answers a signed fetch where it refused an unsigned
// one, so neither a failure nor a person resolved without their document
// stands for it; and a refusal of a signed fetch may pass, as while the server
// cannot yet fetch a new account's key to check its signature, so a person it
// left without their document is kept for that lookup a minute only, like a
// failure that may pass. Otherwise one refusal would leave the person with no
// inbox for a day, and nothing sent to them from anyone here.
func resolve_kept(entry resolve_entry) bool {
	if entry.value == nil {
		return false
	}
	if !resolve_partial(entry.value) {
		return true
	}
	return !entry.signed.IsZero() && time.Since(entry.signed) < resolve_cache_transient
}

// resolve_failure is how long a failed lookup is remembered.
func resolve_failure(err error) time.Duration {
	if resolve_transient(err) {
		return resolve_cache_transient
	}
	return resolve_cache_failure
}

var resolve_cache = map[string]resolve_entry{}
var resolve_lock sync.Mutex

// A resolve_signer signs a fetch as a hosted account, for a server that gives
// its documents to signed requests only. It travels in the context, put there
// by resolve_signing, so every fetch a lookup makes carries it.
type resolve_signer func(r *http.Request)

type resolve_signer_key struct{}

// resolve_signing returns a context whose fetches are signed by sign.
func resolve_signing(ctx context.Context, sign resolve_signer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, resolve_signer_key{}, sign)
}

// resolve_signed_by says whether a context carries a signer.
func resolve_signed_by(ctx context.Context) resolve_signer {
	if ctx == nil {
		return nil
	}
	sign, _ := ctx.Value(resolve_signer_key{}).(resolve_signer)
	return sign
}

type resolve_signatory_key struct{}

// resolve_signing_as is resolve_signing for the account named, the key it
// signs with, so what a server answers a fetch signed as it is kept apart
// from what it answers another's (resolve_signatory).
func resolve_signing_as(ctx context.Context, signatory string, sign resolve_signer) context.Context {
	return context.WithValue(resolve_signing(ctx, sign), resolve_signatory_key{}, signatory)
}

// resolve_signatory is who a context's fetches are signed as, where
// resolve_signing_as named them; empty otherwise.
func resolve_signatory(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	signatory, _ := ctx.Value(resolve_signatory_key{}).(string)
	return signatory
}

// resolve_fetch does the network request, under the host policy: the owner's
// domain blocks, the limiter per host and the private-address check, signed
// when the context carries a signer. A body is taken only when it is served
// as one of the media types the caller accepts, so a file a user uploaded to
// a server passes for no document it was not served as; and an ActivityPub
// document only from the host asked, as the host it is judged by is that
// one. A variable so tests substitute documents without a server.
var resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	request, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", accept)
	if sign := resolve_signed_by(ctx); sign != nil {
		sign(request)
	}
	response, err := network_request(ctx, nil, "", request, 5)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nil, &resolve_refusal{Status: response.StatusCode}
	}
	if resolve_activitypub_accepted(accept) && response.Request != nil && !strings.EqualFold(response.Request.URL.Host, request.URL.Host) {
		return nil, fmt.Errorf("%s was answered by another host, %s", address, response.Request.URL.Host)
	}
	if kind := response.Header.Get("Content-Type"); !resolve_type_accepted(accept, kind) {
		return nil, fmt.Errorf("%s was served as %q, not as %s", address, kind, accept)
	}
	return io.ReadAll(io.LimitReader(response.Body, resolve_document_maximum))
}

// resolve_accepted lists the media types an Accept header names, lowercase
// and without their parameters.
func resolve_accepted(accept string) []string {
	var types []string
	for _, part := range strings.Split(accept, ",") {
		kind, _, _ := strings.Cut(part, ";")
		if kind = strings.ToLower(strings.TrimSpace(kind)); kind != "" {
			types = append(types, kind)
		}
	}
	return types
}

// resolve_activitypub_accepted says whether a fetch asks for an ActivityPub
// document.
func resolve_activitypub_accepted(accept string) bool {
	for _, kind := range resolve_accepted(accept) {
		if kind == "application/activity+json" || kind == "application/ld+json" {
			return true
		}
	}
	return false
}

// resolve_type_accepted says whether a response's Content-Type is one an
// Accept header names, its parameters (charset, profile) aside: exactly, by a
// wildcard, or as JSON of any kind where plain JSON is accepted.
func resolve_type_accepted(accept string, content string) bool {
	kind, _, err := mime.ParseMediaType(content)
	for _, wanted := range resolve_accepted(accept) {
		switch {
		case wanted == "*/*":
			return true
		case err != nil:
		case wanted == kind:
			return true
		case strings.HasSuffix(wanted, "/*") && strings.HasPrefix(kind, strings.TrimSuffix(wanted, "*")):
			return true
		case wanted == "application/json" && strings.HasSuffix(kind, "+json"):
			return true
		}
	}
	return false
}

// A resolve_refusal is a document the server would not give: its status.
type resolve_refusal struct {
	Status int
}

func (e *resolve_refusal) Error() string {
	return fmt.Sprintf("status %d", e.Status)
}

// resolve_transient says whether a lookup failed for a reason that may pass -
// our own limiter's refusal, a server error, no answer at all - as against an
// answer that there is no such person.
func resolve_transient(err error) bool {
	var limited *RateLimitError
	var refusal *resolve_refusal
	var network *url.Error
	var dns *net.DNSError
	switch {
	case errors.As(err, &limited):
		return true
	case errors.As(err, &dns) && (dns.IsTemporary || dns.IsTimeout):
		return true
	case errors.As(err, &refusal):
		return refusal.Status >= 500 || refusal.Status == 408 || refusal.Status == 429
	case errors.As(err, &network):
		return true
	}
	return false
}

// resolve_signed says whether a fetch failed for want of a signature: a
// server in secure mode answers an unsigned ActivityPub request with 401 or
// 403, as mastodon.social does.
func resolve_signed(err error) bool {
	var refusal *resolve_refusal
	return errors.As(err, &refusal) && (refusal.Status == 401 || refusal.Status == 403)
}

// resolve_document_maximum caps a profile document; actor documents run to a
// few kilobytes.
const resolve_document_maximum = 512 << 10

// author_resolve looks an identifier up, from the cache or the network. A
// lookup that failed because the asking request gave up, cancelled or past
// its deadline, learnt nothing of the person and is not kept: the lookup runs
// on the caller's context, so the caller bounds its cost, as a page's
// lookups are bounded by their own timeout (mastodon_shared).
func author_resolve(ctx context.Context, identifier string) (*resolved, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	identifier = strings.TrimSpace(identifier)
	var stamp time.Time
	if resolve_signed_by(ctx) != nil {
		stamp = time.Now()
	}
	// held is a person a signed lookup asks again about, which stands where
	// the lookup finds nothing better.
	var held *resolve_entry
	resolve_lock.Lock()
	if entry, found := resolve_cache[identifier]; found && time.Now().Before(entry.expires) {
		if stamp.IsZero() || resolve_kept(entry) {
			resolve_lock.Unlock()
			if entry.value == nil {
				if entry.failure != nil {
					return nil, entry.failure
				}
				return nil, fmt.Errorf("not resolved")
			}
			return entry.value, nil
		}
		if entry.value != nil {
			held = &entry
		}
	}
	resolve_lock.Unlock()

	value, err := resolve_network(ctx, identifier)

	resolve_lock.Lock()
	if len(resolve_cache) >= resolve_cache_maximum {
		resolve_cache = map[string]resolve_entry{}
	}
	var limited *RateLimitError
	switch {
	case errors.As(err, &limited), err != nil && ctx.Err() != nil:
		// Refused by our own limiter, or the asking request gave up:
		// nothing was learnt about the person, and the next lookup may go
		// ahead.
	case err != nil && held != nil:
		// Nothing better: the person stays as found, and for a minute no
		// other signed lookup asks again.
		held.signed = stamp
		resolve_cache[identifier] = *held
	case err != nil:
		resolve_cache[identifier] = resolve_entry{expires: time.Now().Add(resolve_failure(err)), failure: err, signed: stamp}
	default:
		resolve_cache[identifier] = resolve_entry{value: value, expires: time.Now().Add(resolve_cache_success), signed: stamp}
	}
	resolve_lock.Unlock()
	if err != nil && held != nil {
		return held.value, nil
	}
	return value, err
}

// resolve_remember keeps a person read from their actor document, fetched at
// its id to read the key a signature names, as a lookup of the id would keep
// them: a new person's Follow resolves them next, and their server, sending
// a burst of new people, is not asked for each document twice. A document
// that is no person's is left for a lookup to judge.
func resolve_remember(ctx context.Context, actor string, body []byte) {
	actor = strings.TrimSpace(actor)
	if author_network(actor) != "fediverse" {
		return
	}
	value, err := resolve_document(actor, body)
	if err != nil {
		return
	}
	var stamp time.Time
	if resolve_signed_by(ctx) != nil {
		stamp = time.Now()
	}
	resolve_lock.Lock()
	defer resolve_lock.Unlock()
	if len(resolve_cache) >= resolve_cache_maximum {
		resolve_cache = map[string]resolve_entry{}
	}
	resolve_cache[actor] = resolve_entry{value: value, expires: time.Now().Add(resolve_cache_success), signed: stamp}
}

// resolve_network fetches what the identifier's network publishes about the
// person.
func resolve_network(ctx context.Context, identifier string) (*resolved, error) {
	// A fediverse handle, @user@host or user@host, is turned into the account
	// URL by WebFinger first, and a Bluesky handle, alice.bsky.social, into its
	// DID; each is a convenience of lookup, not an author form.
	if m := resolve_acct_re.FindStringSubmatch(identifier); m != nil && !strings.HasPrefix(identifier, "xmpp:") {
		actor, page, template, err := resolve_webfinger(ctx, m[1], strings.ToLower(m[2]))
		if err != nil {
			return nil, err
		}
		r, err := resolve_activitypub(ctx, actor)
		if resolve_signed(err) {
			// A server in secure mode gives its actor documents to signed
			// requests only, which come with the hosted accounts of a later
			// phase. WebFinger has answered the address, the username and the
			// profile page, which is what following the person's web feed
			// needs, so the person resolves from that alone, as a person,
			// with the name and avatar the server's public account details
			// give.
			// An account served on another host than the address names is
			// that host's to vouch for, as an account URL is, so a domain
			// cannot give itself someone else's account and with it their
			// name and avatar.
			host := strings.ToLower(m[2])
			if u, failed := url.Parse(actor); failed != nil || !strings.EqualFold(u.Host, host) {
				refused := resolve_refused(ctx, actor)
				if refused == nil || !strings.EqualFold(refused.Address, "@"+m[1]+"@"+host) {
					return nil, err
				}
				return refused, nil
			}
			if page == "" {
				page = actor
			}
			r := &resolved{Network: "fediverse", Type: "person", Address: "@" + m[1] + "@" + host, Username: m[1], Host: host, Name: m[1], URL: page, ID: actor, Template: template}
			resolve_profile(ctx, r)
			return r, nil
		}
		if r != nil {
			r.Template = template
		}
		return r, err
	}
	// A handle looked up is one that resolves to the identity, which the
	// identity's own document must still claim for it to be shown.
	known := ""
	if resolve_handle_form(identifier) {
		did, err := resolve_handle(ctx, identifier)
		if err != nil {
			return nil, err
		}
		known, identifier = identifier, did
	}
	switch author_network(identifier) {
	case "fediverse":
		r, err := resolve_activitypub(ctx, identifier)
		if resolve_signed(err) {
			// The account's URL, as a follow sends it, from a server in
			// secure mode: what its WebFinger says of the URL stands in for
			// the document, as it does for a handle.
			if refused := resolve_refused(ctx, identifier); refused != nil {
				return refused, nil
			}
		}
		return r, err
	case "bluesky":
		return resolve_bluesky(ctx, identifier, known)
	case "matrix":
		return resolve_matrix(ctx, identifier)
	case "xmpp":
		return resolve_xmpp(identifier), nil
	}
	return nil, fmt.Errorf("not a network identifier")
}

// resolve_json fetches and decodes a JSON document.
func resolve_json(ctx context.Context, address string, accept string, into any) error {
	body, err := resolve_fetch(ctx, address, accept)
	if err != nil {
		return err
	}
	return json.Unmarshal(body, into)
}

// resolve_webfinger turns user@host into the account URL the host publishes,
// the account's profile page where the host names one, and the host's
// subscribe template where it publishes one.
func resolve_webfinger(ctx context.Context, user string, host string) (string, string, string, error) {
	_, actor, page, template, err := resolve_finger(ctx, network_base(host), "acct:"+user+"@"+host)
	if err != nil {
		return "", "", "", err
	}
	return actor, page, template, nil
}

// resolve_finger asks the server at base, by WebFinger, about a resource - an
// acct: address or an account URL - for the account's acct: subject, its URL,
// its profile page where the server names one, and the server's subscribe
// template where it publishes one.
func resolve_finger(ctx context.Context, base string, resource string) (string, string, string, string, error) {
	var document struct {
		Subject string `json:"subject"`
		Links   []struct {
			Rel      string `json:"rel"`
			Type     string `json:"type"`
			Href     string `json:"href"`
			Template string `json:"template"`
		} `json:"links"`
	}
	address := base + "/.well-known/webfinger?resource=" + url.QueryEscape(resource)
	// A WebFinger answer is often a static file served under a generic type,
	// and is fetched from a fixed address on the account's own host, so any
	// type is taken for it.
	if err := resolve_json(ctx, address, "application/jrd+json, application/json, */*;q=0.1", &document); err != nil {
		return "", "", "", "", err
	}
	actor, page, template := "", "", ""
	for _, link := range document.Links {
		if link.Rel == activitypub_subscribe && strings.HasPrefix(link.Template, "https://") && strings.Contains(link.Template, "{uri}") {
			template = link.Template
			continue
		}
		if !strings.HasPrefix(link.Href, "https://") && !(url_allow_private && strings.HasPrefix(link.Href, "http://")) {
			continue
		}
		switch {
		case link.Rel == "self" && (strings.Contains(link.Type, "activity+json") || strings.Contains(link.Type, "ld+json")):
			actor = link.Href
		case link.Rel == "http://webfinger.net/rel/profile-page":
			page = link.Href
		}
	}
	if actor == "" {
		return "", "", "", "", fmt.Errorf("no account at %s", resource)
	}
	return document.Subject, actor, page, template, nil
}

// resolve_refused resolves an account whose server would not give its actor
// document to an unsigned request, as mastodon.social will not: from what
// the server's WebFinger says of the account's URL, and its public account
// details where it publishes them. The server must name the URL as the
// account's own, and an address on another domain must say the same of
// itself, so nobody claims an account they do not serve. nil when the server
// will not say.
func resolve_refused(ctx context.Context, actor string) *resolved {
	u, err := url.Parse(actor)
	if err != nil || u.Host == "" {
		return nil
	}
	subject, self, page, template, err := resolve_finger(ctx, u.Scheme+"://"+u.Host, actor)
	if err != nil || self != actor {
		return nil
	}
	// The subject is an address of the form a handle takes, so its host is a
	// name and nothing more: a host carrying an @, a path or a port would send
	// the confirmation below to another server than the one the address names.
	rest, prefixed := strings.CutPrefix(subject, "acct:")
	m := resolve_acct_re.FindStringSubmatch(rest)
	if !prefixed || m == nil || strings.HasPrefix(rest, "@") {
		return nil
	}
	user, host := m[1], url_host(m[2])
	if host == "" {
		return nil
	}
	if page == "" {
		page = actor
	}
	if host != url_host(u.Host) {
		if confirmed, _, _, err := resolve_webfinger(ctx, user, host); err != nil || confirmed != actor {
			return nil
		}
	}
	r := &resolved{Network: "fediverse", Type: "person", Address: "@" + user + "@" + host, Username: user, Host: host, Name: user, URL: page, ID: actor, Template: template}
	resolve_profile(ctx, r)
	return r
}

// resolve_profile fills in a person's name, avatar, approval of followers and
// description from the public account details their server publishes as
// Mastodon does, which a server refusing unsigned actor fetches still gives
// anyone. The details are taken only for the account whose URL they name.
func resolve_profile(ctx context.Context, r *resolved) {
	u, err := url.Parse(r.ID)
	if err != nil || u.Host == "" || r.Username == "" {
		return
	}
	var account struct {
		URI    string `json:"uri"`
		Name   string `json:"display_name"`
		Avatar string `json:"avatar"`
		Locked bool   `json:"locked"`
		Note   string `json:"note"`
	}
	address := u.Scheme + "://" + u.Host + "/api/v1/accounts/lookup?acct=" + url.QueryEscape(r.Username)
	if resolve_json(ctx, address, "application/json", &account) != nil || account.URI != r.ID {
		return
	}
	if account.Name != "" {
		r.Name = account.Name
	}
	if strings.HasPrefix(account.Avatar, "https://") {
		r.Avatar = account.Avatar
	}
	r.Locked = account.Locked
	r.Summary = account.Note
}

// resolve_handle turns a Bluesky handle into its DID: the _atproto TXT record
// of the name, else the well-known file on it. What it finds is kept for
// resolve_handle_kept, so the identity's claim to the handle, checked next
// (resolve_alias), costs no second lookup.
func resolve_handle(ctx context.Context, handle string) (string, error) {
	handle = strings.ToLower(strings.TrimSpace(handle))
	did, err := resolve_handle_lookup(ctx, handle)
	if err == nil {
		resolve_lock.Lock()
		if len(resolve_handles) >= resolve_cache_maximum {
			resolve_handles = map[string]resolve_entry{}
		}
		resolve_handles[handle] = resolve_entry{value: &resolved{Network: "bluesky", ID: did}, expires: time.Now().Add(resolve_handle_success)}
		resolve_lock.Unlock()
	}
	return did, err
}

// resolve_handle_lookup is resolve_handle's lookup, of a handle folded.
func resolve_handle_lookup(ctx context.Context, handle string) (string, error) {
	records, lookup := bluesky_lookup(ctx, "_atproto."+handle)
	if lookup == nil {
		for _, record := range records {
			if value, ok := strings.CutPrefix(strings.TrimSpace(record), "did="); ok && resolve_did_re.MatchString(value) {
				return value, nil
			}
		}
	}
	// The well-known file is often a static file served as whatever its
	// host serves a name with no extension as, and is taken so.
	body, err := resolve_fetch(ctx, network_scheme+handle+"/.well-known/atproto-did", "text/plain, */*;q=0.1")
	if err != nil {
		// A name lookup that failed for a reason that may pass leaves the
		// handle unanswered, whatever the well-known file said.
		var dns *net.DNSError
		if errors.As(lookup, &dns) && (dns.IsTemporary || dns.IsTimeout) {
			err = lookup
		}
		return "", fmt.Errorf("the handle %s does not resolve: %w", handle, err)
	}
	did := strings.TrimSpace(string(body))
	if !resolve_did_re.MatchString(did) {
		return "", fmt.Errorf("the handle %s names no identity", handle)
	}
	return did, nil
}

// resolve_handles keeps what handles resolved to, under resolve_lock and for
// as long as the cache keeps a lookup, for those resolved on behalf of apps.
var resolve_handles = map[string]resolve_entry{}

// resolve_handle_kept is resolve_handle through the cache: a handle asked for
// again within the hour (resolve_handle_success), or after it failed within
// the hour, or the minute if the failure may pass (resolve_failure), costs no
// DNS query or fetch.
func resolve_handle_kept(ctx context.Context, handle string) (string, error) {
	handle = strings.ToLower(strings.TrimSpace(handle))
	resolve_lock.Lock()
	if entry, found := resolve_handles[handle]; found && time.Now().Before(entry.expires) {
		resolve_lock.Unlock()
		if entry.value == nil {
			return "", entry.failure
		}
		return entry.value.ID, nil
	}
	resolve_lock.Unlock()

	did, err := resolve_handle(ctx, handle)

	resolve_lock.Lock()
	defer resolve_lock.Unlock()
	if len(resolve_handles) >= resolve_cache_maximum {
		resolve_handles = map[string]resolve_entry{}
	}
	var limited *RateLimitError
	if errors.As(err, &limited) || ctx.Err() != nil {
		// Refused by our own limiter, or the asking request gave up: nothing
		// was learnt about the handle.
	} else if err != nil {
		resolve_handles[handle] = resolve_entry{expires: time.Now().Add(resolve_failure(err)), failure: err}
	} else {
		resolve_handles[handle] = resolve_entry{value: &resolved{Network: "bluesky", ID: did}, expires: time.Now().Add(resolve_handle_success)}
	}
	return did, err
}

// resolve_handle_success is how long a handle's identity is kept: a handle
// can be moved to another identity, so for less than the day a profile is.
const resolve_handle_success = time.Hour

// resolve_alias is the handle an identity's document claims, its first at://
// alias, where the claim stands: it has a handle's shape and resolves back to
// the identity. The document's owner writes the alias freely, so a claim to
// another's handle is shown as no handle at all, as the protocol has a client
// show it. known is a handle already resolved to the identity, which needs no
// lookup again. Under the development switch that admits private addresses a
// handle may carry a port, as a stand-in server's does.
func resolve_alias(ctx context.Context, did string, aliases []string, known string) string {
	for _, alias := range aliases {
		handle, ok := strings.CutPrefix(alias, "at://")
		if !ok {
			continue
		}
		handle = strings.ToLower(handle)
		if !resolve_handle_form(handle) && !(url_allow_private && bluesky_handle_re.MatchString(handle)) {
			return ""
		}
		if handle == strings.ToLower(strings.TrimSpace(known)) {
			return handle
		}
		if resolved, err := resolve_handle_kept(ctx, handle); err == nil && resolved == did {
			return handle
		}
		return ""
	}
	return ""
}

// The actor types: a document of any other type is an object, not a person.
var resolve_actor_types = map[string]bool{"person": true, "group": true, "service": true, "application": true, "organization": true}

// resolve_activitypub reads an actor document: the person's preferred username,
// display name and icon. A document is its id's to give: one fetched at
// another address, as a profile page answers with the account's, is read
// again at the id it names and taken only where the id answers with itself,
// so no document can speak for another address, on its own host or not.
func resolve_activitypub(ctx context.Context, actor string) (*resolved, error) {
	body, err := resolve_fetch(ctx, actor, "application/activity+json, application/ld+json")
	if err != nil {
		return nil, err
	}
	var document struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(body, &document) == nil && document.ID != "" && document.ID != actor {
		// Not fetched on the word of a document from another host.
		if identifier_host(document.ID) != identifier_host(actor) {
			return nil, fmt.Errorf("actor id %s served by %s", document.ID, identifier_host(actor))
		}
		actor = document.ID
		if body, err = resolve_fetch(ctx, actor, "application/activity+json, application/ld+json"); err != nil {
			return nil, err
		}
	}
	return resolve_document(actor, body)
}

// resolve_document reads the person from an actor document fetched at actor,
// which must be the document's own id where it names one.
func resolve_document(actor string, body []byte) (*resolved, error) {
	var document struct {
		ID                string `json:"id"`
		Type              string `json:"type"`
		PreferredUsername string `json:"preferredUsername"`
		Name              string `json:"name"`
		URL               any    `json:"url"`
		Icon              any    `json:"icon"`
		Inbox             string `json:"inbox"`
		Outbox            string `json:"outbox"`
		Followers         string `json:"followers"`
		Endpoints         struct {
			SharedInbox string `json:"sharedInbox"`
		} `json:"endpoints"`
		ManuallyApprovesFollowers bool   `json:"manuallyApprovesFollowers"`
		AlsoKnownAs               any    `json:"alsoKnownAs"`
		MovedTo                   string `json:"movedTo"`
		Summary                   string `json:"summary"`
		Sensitive                 bool   `json:"sensitive"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, err
	}
	kind := strings.ToLower(document.Type)
	if !resolve_actor_types[kind] {
		return nil, fmt.Errorf("%s is not a person", actor)
	}
	host, hostname := "", ""
	if u, err := url.Parse(actor); err == nil {
		host = url_host(u.Host)
		hostname = url_host(u.Hostname())
	}
	// An actor's document is served at the id it names, so no document can
	// claim another address's id, on another domain or on its own.
	if document.ID != "" && identifier_host(document.ID) != hostname {
		return nil, fmt.Errorf("actor id %s served by %s", document.ID, host)
	}
	if document.ID != "" && document.ID != actor {
		return nil, fmt.Errorf("the document at %s names another id, %s", actor, document.ID)
	}
	id := actor
	r := &resolved{Network: "fediverse", Type: kind, Username: document.PreferredUsername, Host: host, Name: document.Name, URL: actor, ID: id, Inbox: document.Inbox, Shared: document.Endpoints.SharedInbox, Outbox: document.Outbox, Followers: document.Followers, Locked: document.ManuallyApprovesFollowers, Moved: document.MovedTo, Summary: document.Summary, Sensitive: document.Sensitive}
	for _, alias := range object_strings(document.AlsoKnownAs) {
		if activitypub_remote_ok(alias) {
			r.Aliases = append(r.Aliases, alias)
		}
	}
	if document.PreferredUsername != "" {
		r.Address = "@" + document.PreferredUsername + "@" + host
	} else {
		r.Address = actor
	}
	if r.Name == "" {
		r.Name = document.PreferredUsername
	}
	if page := resolve_first_url(document.URL); page != "" {
		r.URL = page
	}
	r.Avatar = resolve_icon(document.Icon)
	return r, nil
}

// resolve_secure keeps an https address.
func resolve_secure(address string) bool {
	return strings.HasPrefix(address, "https://")
}

// resolve_first_url reads an ActivityPub url or attributedTo property, a
// string or a list of strings, Link objects or objects named by id, and
// returns the first https URL in it.
func resolve_first_url(v any) string {
	return resolve_link(v, resolve_secure)
}

// resolve_link is resolve_first_url with the addresses it keeps chosen by
// keep.
func resolve_link(v any, keep func(string) bool) string {
	switch value := v.(type) {
	case string:
		if keep(value) {
			return value
		}
	case []any:
		for _, item := range value {
			if found := resolve_link(item, keep); found != "" {
				return found
			}
		}
	case map[string]any:
		for _, key := range []string{"href", "id"} {
			if found, _ := value[key].(string); keep(found) {
				return found
			}
		}
	}
	return ""
}

// resolve_icon reads an actor's icon, an Image object or a list of them.
func resolve_icon(v any) string {
	return resolve_picture(v, resolve_secure)
}

// resolve_picture is resolve_icon with the addresses it keeps chosen by keep.
func resolve_picture(v any, keep func(string) bool) string {
	switch value := v.(type) {
	case map[string]any:
		if address, _ := value["url"].(string); keep(address) {
			return address
		}
	case []any:
		for _, item := range value {
			if found := resolve_picture(item, keep); found != "" {
				return found
			}
		}
	}
	return ""
}

// resolve_bluesky reads the DID document for the account's handle and data
// server, then its profile record there. The handle is shown only where it
// stands (resolve_alias); known is one already resolved to the identity.
// Otherwise the person is shown, and their profile linked, by identifier.
func resolve_bluesky(ctx context.Context, did string, known string) (*resolved, error) {
	var document struct {
		AlsoKnownAs []string `json:"alsoKnownAs"`
		Service     []struct {
			ID              string `json:"id"`
			Type            string `json:"type"`
			ServiceEndpoint string `json:"serviceEndpoint"`
		} `json:"service"`
	}
	address := strings.TrimSuffix(bluesky_plc, "/") + "/" + did
	if strings.HasPrefix(did, "did:web:") {
		host := strings.ReplaceAll(strings.TrimPrefix(did, "did:web:"), "%3A", ":")
		address = "https://" + host + "/.well-known/did.json"
	}
	if err := resolve_json(ctx, address, "application/did+ld+json, application/json", &document); err != nil {
		return nil, err
	}
	r := &resolved{Network: "bluesky", Type: "person", Address: did, Host: identifier_host(did), ID: did, URL: "https://bsky.app/profile/" + did}
	if handle := resolve_alias(ctx, did, document.AlsoKnownAs, known); handle != "" {
		r.Address = "@" + handle
		r.Username = handle
		r.URL = "https://bsky.app/profile/" + handle
	}
	// A data server is reached over https, or over http where a development
	// instance may reach private addresses, as a reference fleet's is.
	pds := ""
	for _, service := range document.Service {
		if service.ID == "#atproto_pds" && (strings.HasPrefix(service.ServiceEndpoint, network_scheme) || url_allow_private && strings.HasPrefix(service.ServiceEndpoint, "http://")) {
			pds = strings.TrimSuffix(service.ServiceEndpoint, "/")
		}
	}
	if pds == "" {
		return r, nil
	}
	r.Server = pds
	var record struct {
		Value struct {
			DisplayName string `json:"displayName"`
			Avatar      struct {
				Ref struct {
					Link string `json:"$link"`
				} `json:"ref"`
			} `json:"avatar"`
		} `json:"value"`
	}
	profile := pds + "/xrpc/com.atproto.repo.getRecord?repo=" + url.QueryEscape(did) + "&collection=app.bsky.actor.profile&rkey=self"
	if err := resolve_json(ctx, profile, "application/json", &record); err == nil {
		r.Name = record.Value.DisplayName
		if cid := record.Value.Avatar.Ref.Link; cid != "" {
			r.Avatar = bluesky_blob(pds, did, cid)
		}
	}
	if r.Name == "" {
		r.Name = strings.TrimPrefix(r.Address, "@")
	}
	return r, nil
}

// resolve_matrix finds the home server through its client well-known and reads
// the public profile.
func resolve_matrix(ctx context.Context, address string) (*resolved, error) {
	server := address[strings.IndexByte(address, ':')+1:]
	base := "https://" + server
	var known struct {
		Homeserver struct {
			URL string `json:"base_url"`
		} `json:"m.homeserver"`
	}
	// The client well-known is often a static file, served as whatever its
	// host serves a name with no extension as, and is taken so.
	if err := resolve_json(ctx, base+"/.well-known/matrix/client", "application/json, */*;q=0.1", &known); err == nil && strings.HasPrefix(known.Homeserver.URL, "https://") {
		base = strings.TrimSuffix(known.Homeserver.URL, "/")
	}
	var profile struct {
		Name   string `json:"displayname"`
		Avatar string `json:"avatar_url"`
	}
	if err := resolve_json(ctx, base+"/_matrix/client/v3/profile/"+url.PathEscape(address), "application/json", &profile); err != nil {
		return nil, err
	}
	r := &resolved{Network: "matrix", Address: address, Name: profile.Name, URL: "https://matrix.to/#/" + address}
	if r.Name == "" {
		r.Name = address[1:strings.IndexByte(address, ':')]
	}
	// An mxc:// avatar is served by the home server's media endpoint.
	if path := content_download(profile.Avatar); path != "" {
		r.Avatar = base + path
	}
	return r, nil
}

// resolve_xmpp needs no request: an XMPP address is readable as it is, and a
// profile is fetched over a stream, which comes with the XMPP engine.
func resolve_xmpp(identifier string) *resolved {
	address := strings.TrimPrefix(identifier, "xmpp:")
	return &resolved{Network: "xmpp", Address: address, Name: address[:strings.IndexByte(address, '@')], URL: identifier}
}

// mochi.account.resolve(identifier) -> dict | None: What the UI shows for a
// person on another network - network, address, name, avatar and url - with
// the permanent id, the type the network gives (person, group, service), the
// username and the host, fetched from the network and cached; on the
// fediverse also the outbox, the summary as HTML and, for a group, whether it
// is sensitive. The identifier is an author identifier, a fediverse handle
// such as bob@lemmy.world or a Bluesky handle such as alice.bsky.social. None
// when it is none of these or the network did not answer.
func api_account_resolve(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <identifier: string>")
	}
	user, ctx := resolve_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	identifier, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid identifier")
	}
	identifier = strings.TrimSpace(identifier)
	if resolve_allowed(user, identifier) != nil {
		return sl.None, nil
	}
	r, err := author_resolve(ctx, identifier)
	if err != nil {
		return sl.None, nil
	}
	return resolve_present(r), nil
}

// mochi.account.known(identifier) -> dict | None: What mochi.account.resolve
// answers for a person, as far as the lookup cache already holds them,
// without a request, so a page listing many people is never held up by their
// servers. None where the cache holds nothing current for the person, holds a
// lookup that failed, or the policy refuses the lookup. Where the cache holds
// nothing, a lookup starts in the background, once however often it is
// asked, so the next call knows the person.
func api_account_known(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <identifier: string>")
	}
	user, ctx := resolve_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	identifier, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid identifier")
	}
	identifier = strings.TrimSpace(identifier)
	if resolve_allowed(user, identifier) != nil {
		return sl.None, nil
	}
	r, found := resolve_known(identifier)
	if !found {
		resolve_later(ctx, identifier)
	}
	if r == nil {
		return sl.None, nil
	}
	return resolve_present(r), nil
}

// resolve_caller is the user a thread's lookup is made for and the context it
// is made in: the caller's own, signed as their hosted fediverse account
// (resolve_hosted). A public action a visitor reaches with no user of their
// own, such as a feed's follow and reply controls, looks up under the owner's
// policy: the owner's blocks, nothing of the visitor, and the budget for
// requests to the host that strangers cause, apart from the one the server's
// deliveries and its users draw on, the visitor's address spending its own
// share of it. Such a lookup is signed as no person here, since the visitor
// names the server asked and would learn whose account signed: as the
// server's own account on the domain the request came by, where it came by
// one of the server's, and otherwise not at all.
func resolve_caller(t *sl.Thread) (*User, context.Context) {
	user := principal_caller(t)
	ctx := thread_context(t)
	if user != nil {
		return user, resolve_hosted(ctx, user)
	}
	user, _ = principal_storage(t)
	address, host := "", ""
	if action, ok := t.Local("action").(*Action); ok && action.web != nil {
		address, host = rate_limit_client_ip(action.web), activitypub_host(action.web)
	}
	ctx = network_stranger(ctx, address)
	if domain_ours(host) {
		ctx = activitypub_server_signing(ctx, host)
	}
	return user, ctx
}

// resolve_hosted is a context whose lookups are signed as the user's hosted
// fediverse account, where they have one: a server that gives its documents
// to signed requests only (Mastodon's secure mode, GoToSocial) then answers
// with the person's name and avatar rather than refusing. Only an account
// live here signs (account_live), the first of them: one a restore did not
// carry over names the address it had on another server. The context itself
// for a user with none.
func resolve_hosted(ctx context.Context, user *User) context.Context {
	for _, row := range accounts_hosted(user, "fediverse") {
		id, _ := row["id"].(string)
		if id == "" {
			continue
		}
		if live, _ := account_live(user, id); live != "" {
			return activitypub_signing(ctx, user, id)
		}
	}
	return ctx
}

// resolve_known is what the cache holds for an identifier, with no request:
// the person, or nil for a lookup that failed and is kept; found is false
// where it holds nothing current.
func resolve_known(identifier string) (value *resolved, found bool) {
	resolve_lock.Lock()
	defer resolve_lock.Unlock()
	entry, ok := resolve_cache[identifier]
	if !ok || !time.Now().Before(entry.expires) {
		return nil, false
	}
	return entry.value, true
}

// The lookups mochi.account.known starts in the background: at most
// resolve_later_maximum waiting or running at once, resolve_later_running of
// them running, each for resolve_later_timeout. A miss while the queue is
// full starts nothing, and the next miss asks again.
const resolve_later_maximum = 256
const resolve_later_running = 4
const resolve_later_timeout = 30 * time.Second

// resolve_pending is the identifiers being looked up in the background,
// guarded by resolve_lock; resolve_slots holds a place for each running.
var resolve_pending = map[string]bool{}
var resolve_slots = make(chan struct{}, resolve_later_running)

// resolve_later looks an identifier up in the background, so the cache holds
// the person for the next resolve_known: once however often it is asked
// while the lookup waits or runs. The lookup keeps the values of ctx - the
// signer, the stranger whose budget it spends - but not its end, since the
// request that asked is over before it is.
func resolve_later(ctx context.Context, identifier string) {
	if ctx == nil {
		ctx = context.Background()
	}
	resolve_lock.Lock()
	if resolve_pending[identifier] || len(resolve_pending) >= resolve_later_maximum {
		resolve_lock.Unlock()
		return
	}
	resolve_pending[identifier] = true
	resolve_lock.Unlock()
	go func() {
		defer func() {
			resolve_lock.Lock()
			delete(resolve_pending, identifier)
			resolve_lock.Unlock()
		}()
		resolve_slots <- struct{}{}
		defer func() { <-resolve_slots }()
		guard("account lookup", nil, func() {
			bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), resolve_later_timeout)
			defer cancel()
			_, _ = author_resolve(bounded, identifier)
		})
	}()
}

// resolve_present is a person as mochi.account.resolve and known answer them.
func resolve_present(r *resolved) sl.Value {
	return sl_encode(map[string]any{
		"network":   r.Network,
		"type":      r.Type,
		"id":        r.ID,
		"address":   r.Address,
		"username":  r.Username,
		"host":      r.Host,
		"name":      r.Name,
		"avatar":    r.Avatar,
		"url":       r.URL,
		"subscribe": r.Template,
		"locked":    r.Locked,
		"moved":     r.Moved,
		"aliases":   r.Aliases,
		"outbox":    r.Outbox,
		"summary":   r.Summary,
		"sensitive": r.Sensitive,
	})
}

// fediverse_public_posts reads the first page of a fediverse account's
// outbox, or the page the cursor names: the objects of its Create activities
// that are posts and not replies, newest first, as the account's server
// gives them, and each Announce as {type, actor, object, published} with the
// boosted object's id, for the reader to fetch. The cursor is the next page's
// address, empty at the end. The context's signer, where the caller is a
// hosted account, reaches a server that gives its documents to signed
// requests only. The actor may be named by id or handle; its items are judged
// against the id it resolves to.
func fediverse_public_posts(ctx context.Context, actor string, cursor string) (*linked_page, error) {
	r, err := author_resolve(ctx, actor)
	if err != nil {
		return nil, err
	}
	id := r.ID
	address := cursor
	if address == "" {
		if r.Outbox == "" || identifier_host(r.Outbox) != identifier_host(id) {
			return nil, fmt.Errorf("%s names no outbox", actor)
		}
		var outbox struct {
			First        any   `json:"first"`
			OrderedItems []any `json:"orderedItems"`
			Next         any   `json:"next"`
		}
		if err := resolve_json(ctx, r.Outbox, "application/activity+json, application/ld+json", &outbox); err != nil {
			return nil, err
		}
		// A collection may carry its items itself, or name its first page.
		if len(outbox.OrderedItems) > 0 {
			return fediverse_outbox_page(id, outbox.OrderedItems, outbox.Next), nil
		}
		if first, ok := outbox.First.(map[string]any); ok {
			if items, ok := first["orderedItems"].([]any); ok {
				return fediverse_outbox_page(id, items, first["next"]), nil
			}
		}
		address = resolve_first_url(outbox.First)
		if address == "" {
			return &linked_page{Items: []any{}}, nil
		}
	}
	if identifier_host(address) != identifier_host(id) {
		return nil, fmt.Errorf("outbox page %s is not on %s", address, identifier_host(id))
	}
	var page struct {
		OrderedItems []any `json:"orderedItems"`
		Next         any   `json:"next"`
	}
	if err := resolve_json(ctx, address, "application/activity+json, application/ld+json", &page); err != nil {
		return nil, err
	}
	return fediverse_outbox_page(id, page.OrderedItems, page.Next), nil
}

// fediverse_outbox_page shapes an outbox page's activities: the objects of
// the Creates by the actor that are posts and not replies, and the Announces.
func fediverse_outbox_page(actor string, activities []any, next any) *linked_page {
	page := &linked_page{Items: []any{}}
	for _, item := range activities {
		activity, ok := item.(map[string]any)
		if !ok {
			continue
		}
		kind, _ := activity["type"].(string)
		switch kind {
		case "Create":
			object, ok := activity["object"].(map[string]any)
			if !ok || !quote_types[strings.ToLower(fmt.Sprint(object["type"]))] || object["inReplyTo"] != nil {
				continue
			}
			if by := resolve_first_url(object["attributedTo"]); by != "" && by != actor {
				continue
			}
			page.Items = append(page.Items, object)
		case "Announce":
			if object := activitypub_actor_of(activity["object"]); object != "" {
				page.Items = append(page.Items, map[string]any{"type": "Announce", "actor": actor, "object": object, "published": activity["published"]})
			}
		}
	}
	if address := resolve_first_url(next); address != "" && len(page.Items) > 0 {
		page.Cursor = address
	}
	return page
}

// === Public posts ===

// bluesky_public_posts reads a page of a Bluesky account's own posts from its
// data server, which needs no sign-in: the post records, newest first, each
// shaped as the account's own feed shows a post - the author from the profile,
// the images as the blobs' addresses - so a reader of either sees one form.
func bluesky_public_posts(ctx context.Context, did string, cursor string, limit int) (*linked_page, error) {
	r, err := author_resolve(ctx, did)
	if err != nil {
		return nil, err
	}
	if r.Server == "" {
		return nil, fmt.Errorf("%s names no server", did)
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	address := r.Server + "/xrpc/com.atproto.repo.listRecords?repo=" + url.QueryEscape(did) + "&collection=app.bsky.feed.post&limit=" + strconv.Itoa(limit)
	if cursor != "" {
		address += "&cursor=" + url.QueryEscape(cursor)
	}
	var answer struct {
		Cursor  string `json:"cursor"`
		Records []struct {
			URI   string         `json:"uri"`
			CID   string         `json:"cid"`
			Value map[string]any `json:"value"`
		} `json:"records"`
	}
	if err := resolve_json(ctx, address, "application/json", &answer); err != nil {
		return nil, err
	}
	author := map[string]any{"did": did, "handle": strings.TrimPrefix(r.Address, "@"), "displayName": r.Name, "avatar": r.Avatar}
	page := &linked_page{Items: []any{}}
	for _, record := range answer.Records {
		post := map[string]any{"uri": record.URI, "cid": record.CID, "author": author, "record": record.Value}
		if embed := bluesky_embed_view(r.Server, did, record.Value["embed"]); embed != nil {
			post["embed"] = embed
		}
		page.Items = append(page.Items, map[string]any{"post": post})
	}
	if len(answer.Records) > 0 {
		page.Cursor = answer.Cursor
	}
	return page, nil
}

// bluesky_blob is the address a blob is read at on a data server.
func bluesky_blob(server string, did string, cid string) string {
	return server + "/xrpc/com.atproto.sync.getBlob?did=" + url.QueryEscape(did) + "&cid=" + url.QueryEscape(cid)
}

// bluesky_blob_cid reads a blob reference's content id.
func bluesky_blob_cid(blob any) string {
	b, ok := blob.(map[string]any)
	if !ok {
		return ""
	}
	ref, ok := b["ref"].(map[string]any)
	if !ok {
		return ""
	}
	cid, _ := ref["$link"].(string)
	return cid
}

// bluesky_embed_view shapes a post record's embed as a feed shows it: the
// images with their blobs' addresses and alternative text, an external link
// with its thumbnail. Nothing for a quoted record alone.
func bluesky_embed_view(server string, did string, embed any) map[string]any {
	e, ok := embed.(map[string]any)
	if !ok {
		return nil
	}
	kind, _ := e["$type"].(string)
	switch kind {
	case "app.bsky.embed.recordWithMedia":
		return bluesky_embed_view(server, did, e["media"])
	case "app.bsky.embed.images":
		images := []any{}
		list, _ := e["images"].([]any)
		for _, item := range list {
			image, ok := item.(map[string]any)
			if !ok {
				continue
			}
			cid := bluesky_blob_cid(image["image"])
			if cid == "" {
				continue
			}
			address := bluesky_blob(server, did, cid)
			alt, _ := image["alt"].(string)
			images = append(images, map[string]any{"fullsize": address, "thumb": address, "alt": alt})
		}
		if len(images) == 0 {
			return nil
		}
		return map[string]any{"$type": "app.bsky.embed.images#view", "images": images}
	case "app.bsky.embed.external":
		external, ok := e["external"].(map[string]any)
		if !ok {
			return nil
		}
		view := map[string]any{"uri": external["uri"], "title": external["title"], "description": external["description"]}
		if cid := bluesky_blob_cid(external["thumb"]); cid != "" {
			view["thumb"] = bluesky_blob(server, did, cid)
		}
		return map[string]any{"$type": "app.bsky.embed.external#view", "external": view}
	}
	return nil
}
