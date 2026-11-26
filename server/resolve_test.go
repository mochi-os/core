// Mochi server: Tests for people on other networks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// TestAuthorNetwork: each network's identifier form is recognised, a Mochi
// identity is a valid author, and anything else is neither.
func TestAuthorNetwork(t *testing.T) {
	for identifier, want := range map[string]string{
		"https://lemmy.world/u/bob":            "fediverse",
		"https://mastodon.social/users/alice":  "fediverse",
		"did:plc:ewvi7nxzyoun6zhxrhs64oiz":     "bluesky",
		"did:web:example.com":                  "bluesky",
		"@bob:matrix.org":                      "matrix",
		"xmpp:bob@example.org":                 "xmpp",
		"bob@example.org":                      "",
		"http://insecure.example/users/a":      "",
		"https://":                             "",
		"https://user:pw@host.example/x":       "",
		"did:plc:short":                        "",
		"@bob":                                 "",
		"xmpp:bob":                             "",
		"mailto:bob@example.org":               "",
		"https://lemmy.world/u/bob with space": "",
		"1234567890abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO": "",
	} {
		if got := author_network(identifier); got != want {
			t.Errorf("author_network(%q) = %q, want %q", identifier, got, want)
		}
	}
	entity := strings.Repeat("a", 50)
	if !author_valid(entity) || !author_valid("https://lemmy.world/u/bob") || author_valid("bob") {
		t.Error("author_valid wrong")
	}
	if !valid("@bob:matrix.org", "author") || valid("bob@example.org", "author") {
		t.Error("the author validator kind is not wired")
	}
}

// resolve_test_documents answers the documents the resolvers fetch, by URL,
// and counts the fetches.
type resolve_test_documents struct {
	documents map[string]string
	fetches   int
}

func (d *resolve_test_documents) fetch(ctx context.Context, address string, accept string) ([]byte, error) {
	d.fetches++
	if body, found := d.documents[address]; found {
		// A document of "401" stands for a server that wants a signature.
		if body == "401" {
			return nil, &resolve_refusal{Status: 401}
		}
		return []byte(body), nil
	}
	return nil, &resolve_refusal{Status: 404}
}

func resolve_test_install(t *testing.T, documents map[string]string) *resolve_test_documents {
	t.Helper()
	d := &resolve_test_documents{documents: documents}
	saved := resolve_fetch
	resolve_fetch = d.fetch
	resolve_lock.Lock()
	resolve_cache = map[string]resolve_entry{}
	resolve_handles = map[string]resolve_entry{}
	resolve_lock.Unlock()
	t.Cleanup(func() {
		resolve_fetch = saved
		resolve_lock.Lock()
		resolve_cache = map[string]resolve_entry{}
		resolve_handles = map[string]resolve_entry{}
		resolve_lock.Unlock()
	})
	return d
}

// resolve_test_no_dns answers every name lookup with no records, so a handle
// resolves by its well-known file alone.
func resolve_test_no_dns(t *testing.T) {
	t.Helper()
	saved := bluesky_lookup
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return nil, nil }
	t.Cleanup(func() { bluesky_lookup = saved })
}

// TestResolveActivityPub: a handle goes through WebFinger to the actor
// document, which gives the address, name and icon; a second lookup is served
// from the cache.
func TestResolveActivityPub(t *testing.T) {
	d := resolve_test_install(t, map[string]string{
		"https://lemmy.world/.well-known/webfinger?resource=acct%3Abob%40lemmy.world": `{"links":[{"rel":"self","type":"application/activity+json","href":"https://lemmy.world/u/bob"}]}`,
		"https://lemmy.world/u/bob": `{"id":"https://lemmy.world/u/bob","type":"Person","preferredUsername":"bob","name":"Bob","url":"https://lemmy.world/u/bob","icon":{"type":"Image","url":"https://lemmy.world/pictrs/bob.png"}}`,
	})
	r, err := author_resolve(context.Background(), "@bob@lemmy.world")
	if err != nil {
		t.Fatal(err)
	}
	if r.Network != "fediverse" || r.Address != "@bob@lemmy.world" || r.Name != "Bob" || r.Avatar != "https://lemmy.world/pictrs/bob.png" || r.URL != "https://lemmy.world/u/bob" {
		t.Errorf("resolved = %+v", r)
	}
	if d.fetches != 2 {
		t.Errorf("fetches = %d, want 2 (webfinger and actor)", d.fetches)
	}
	if _, err := author_resolve(context.Background(), "@bob@lemmy.world"); err != nil || d.fetches != 2 {
		t.Errorf("a second lookup should come from the cache: fetches = %d, %v", d.fetches, err)
	}
	// The actor URL itself resolves without WebFinger.
	if r, err := author_resolve(context.Background(), "https://lemmy.world/u/bob"); err != nil || r.Address != "@bob@lemmy.world" || d.fetches != 3 {
		t.Errorf("actor URL lookup: %+v, %v, fetches %d", r, err, d.fetches)
	}
}

// TestResolveTransient: a lookup that failed for a reason that may pass is
// kept a minute and answers the same error while kept, so a caller still
// sees it may pass; one that found nothing is kept an hour.
func TestResolveTransient(t *testing.T) {
	d := resolve_test_install(t, map[string]string{})
	down := &resolve_refusal{Status: 503}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.Contains(address, "down.example") {
			d.fetches++
			return nil, down
		}
		return saved(ctx, address, accept)
	}
	if _, err := author_resolve(context.Background(), "https://down.example/u/bob"); !resolve_transient(err) {
		t.Fatalf("first lookup: %v, want the host's failure", err)
	}
	fetches := d.fetches
	if _, err := author_resolve(context.Background(), "https://down.example/u/bob"); !resolve_transient(err) || d.fetches != fetches {
		t.Errorf("THE POINT: kept, the failure reads %v after %d more fetches, want the same error from the cache", err, d.fetches-fetches)
	}
	resolve_lock.Lock()
	kept := time.Until(resolve_cache["https://down.example/u/bob"].expires)
	missing := time.Now()
	resolve_lock.Unlock()
	if kept > resolve_cache_transient {
		t.Errorf("THE POINT: a failure that may pass is kept %v, want at most %v", kept, resolve_cache_transient)
	}
	if _, err := author_resolve(context.Background(), "https://gone.example/u/bob"); err == nil || resolve_transient(err) {
		t.Fatalf("a missing person: %v", err)
	}
	resolve_lock.Lock()
	gone := resolve_cache["https://gone.example/u/bob"].expires.Sub(missing)
	resolve_lock.Unlock()
	if gone < resolve_cache_failure-time.Minute {
		t.Errorf("a person not found is kept %v, want %v", gone, resolve_cache_failure)
	}
}

// TestResolveGroup: a community resolves as a group with its outbox, its
// summary and whether it is sensitive, which a forum joining it reads.
func TestResolveGroup(t *testing.T) {
	resolve_test_install(t, map[string]string{
		"https://lemmy.world/c/books": `{"id":"https://lemmy.world/c/books","type":"Group","preferredUsername":"books","name":"Books","summary":"<p>Reading</p>","sensitive":true,"inbox":"https://lemmy.world/c/books/inbox","outbox":"https://lemmy.world/c/books/outbox"}`,
	})
	r, err := author_resolve(context.Background(), "https://lemmy.world/c/books")
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != "group" || r.Outbox != "https://lemmy.world/c/books/outbox" || r.Summary != "<p>Reading</p>" || !r.Sensitive || r.Address != "@books@lemmy.world" {
		t.Errorf("resolved = %+v", r)
	}
}

// TestResolveBluesky: the DID document gives the handle and the data server,
// whose profile record gives the name and avatar.
func TestResolveBluesky(t *testing.T) {
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	resolve_test_install(t, map[string]string{
		"https://plc.directory/" + did:                    `{"alsoKnownAs":["at://bob.bsky.social"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`,
		"https://bob.bsky.social/.well-known/atproto-did": did,
		"https://pds.example/xrpc/com.atproto.repo.getRecord?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.actor.profile&rkey=self": `{"value":{"displayName":"Bob","avatar":{"ref":{"$link":"bafyavatar"}}}}`,
	})
	resolve_test_no_dns(t)
	r, err := author_resolve(context.Background(), did)
	if err != nil {
		t.Fatal(err)
	}
	if r.Network != "bluesky" || r.Address != "@bob.bsky.social" || r.Name != "Bob" || r.URL != "https://bsky.app/profile/bob.bsky.social" {
		t.Errorf("resolved = %+v", r)
	}
	if r.Avatar != "https://pds.example/xrpc/com.atproto.sync.getBlob?did=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&cid=bafyavatar" {
		t.Errorf("avatar = %q", r.Avatar)
	}
}

// TestResolveBlueskyClaimedHandle: a handle an identity's document claims is
// shown only where it resolves back to the identity and has a handle's shape;
// a claim to another's handle, one that resolves nowhere or one that is not a
// handle shows the identity by its identifier, its profile linked by it too,
// whether the lookup began from the identifier or from a handle of its own
// the document does not claim.
func TestResolveBlueskyClaimedHandle(t *testing.T) {
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	other := "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	documents := map[string]string{
		"https://bob.bsky.social/.well-known/atproto-did": did,
		"https://whitehouse.gov/.well-known/atproto-did":  other,
		"https://mallory.example/.well-known/atproto-did": did,
		"https://bob/.well-known/atproto-did":             did,
		"https://pds.example/xrpc/com.atproto.repo.getRecord?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.actor.profile&rkey=self": `{"value":{"displayName":"Bob"}}`,
	}
	identity := func(alias string) string {
		return `{"alsoKnownAs":["` + alias + `"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`
	}
	for _, c := range []struct {
		name, alias, lookup string
	}{
		{"another's handle", "at://whitehouse.gov", did},
		{"a handle resolving nowhere", "at://nowhere.example", did},
		{"not a handle", "at://bob", did},
		{"a handle of its own the document does not claim", "at://whitehouse.gov", "mallory.example"},
	} {
		t.Run(c.name, func(t *testing.T) {
			documents["https://plc.directory/"+did] = identity(c.alias)
			resolve_test_install(t, documents)
			resolve_test_no_dns(t)
			r, err := author_resolve(context.Background(), c.lookup)
			if err != nil {
				t.Fatal(err)
			}
			if r.ID != did || r.Address != did || r.Username != "" || r.URL != "https://bsky.app/profile/"+did {
				t.Errorf("THE POINT: the identity claiming %s resolved as %s, %q, %s", c.alias, r.Address, r.Username, r.URL)
			}
		})
	}
	documents["https://plc.directory/"+did] = identity("at://Bob.bsky.social")
	resolve_test_install(t, documents)
	resolve_test_no_dns(t)
	if r, err := author_resolve(context.Background(), did); err != nil || r.Address != "@bob.bsky.social" || r.URL != "https://bsky.app/profile/bob.bsky.social" {
		t.Errorf("a handle that resolves back is shown: %+v, %v", r, err)
	}
}

// TestResolveMatrix: the client well-known names the home server, whose
// profile endpoint gives the name and an mxc avatar.
func TestResolveMatrix(t *testing.T) {
	resolve_test_install(t, map[string]string{
		"https://matrix.org/.well-known/matrix/client":                               `{"m.homeserver":{"base_url":"https://matrix-client.matrix.org/"}}`,
		"https://matrix-client.matrix.org/_matrix/client/v3/profile/@bob:matrix.org": `{"displayname":"Bob","avatar_url":"mxc://matrix.org/abc123"}`,
	})
	r, err := author_resolve(context.Background(), "@bob:matrix.org")
	if err != nil {
		t.Fatal(err)
	}
	if r.Network != "matrix" || r.Name != "Bob" || r.Address != "@bob:matrix.org" || r.Avatar != "https://matrix-client.matrix.org/_matrix/client/v1/media/download/matrix.org/abc123" {
		t.Errorf("resolved = %+v", r)
	}
}

// TestResolveXMPPAndFailure: an XMPP address needs no fetch; a network that
// does not answer is a failure, cached as one.
func TestResolveXMPPAndFailure(t *testing.T) {
	d := resolve_test_install(t, map[string]string{})
	r, err := author_resolve(context.Background(), "xmpp:bob@example.org")
	if err != nil || r.Network != "xmpp" || r.Address != "bob@example.org" || r.Name != "bob" || d.fetches != 0 {
		t.Errorf("xmpp: %+v, %v, fetches %d", r, err, d.fetches)
	}
	if _, err := author_resolve(context.Background(), "https://gone.example/users/x"); err == nil {
		t.Error("an unanswered lookup should fail")
	}
	if _, err := author_resolve(context.Background(), "https://gone.example/users/x"); err == nil || d.fetches != 1 {
		t.Errorf("a failure should be cached: fetches = %d", d.fetches)
	}
	if _, err := author_resolve(context.Background(), "not an identifier"); err == nil {
		t.Error("a non-identifier should fail")
	}
}

// TestResolveSecureMode: a server that gives its actor documents to signed
// requests only still resolves a handle from WebFinger - the address, the
// username and the profile page - while an actor URL its WebFinger says
// nothing of does not.
func TestResolveSecureMode(t *testing.T) {
	d := resolve_test_install(t, map[string]string{
		"https://mastodon.social/.well-known/webfinger?resource=acct%3AMastodon%40mastodon.social": `{"links":[{"rel":"http://webfinger.net/rel/profile-page","type":"text/html","href":"https://mastodon.social/@Mastodon"},{"rel":"self","type":"application/activity+json","href":"https://mastodon.social/users/Mastodon"}]}`,
		"https://mastodon.social/users/Mastodon":                                                   "401",
	})
	r, err := author_resolve(context.Background(), "@Mastodon@mastodon.social")
	if err != nil {
		t.Fatal(err)
	}
	if r.Network != "fediverse" || r.Type != "person" || r.Address != "@Mastodon@mastodon.social" || r.Username != "Mastodon" || r.Host != "mastodon.social" || r.URL != "https://mastodon.social/@Mastodon" || r.ID != "https://mastodon.social/users/Mastodon" || r.Name != "Mastodon" || r.Avatar != "" {
		t.Errorf("resolved = %+v", r)
	}
	if d.fetches != 3 {
		t.Errorf("fetches = %d, want WebFinger, the refused actor and the account details", d.fetches)
	}
	if _, err := author_resolve(context.Background(), "https://mastodon.social/users/Mastodon"); err == nil {
		t.Error("an actor URL with no WebFinger to fall back on resolved")
	}
	if !resolve_signed(&resolve_refusal{Status: 403}) || resolve_signed(&resolve_refusal{Status: 404}) || resolve_signed(fmt.Errorf("status 401")) {
		t.Error("resolve_signed reads the status of a refusal alone")
	}
}

// TestResolveSecureModeAccount: on a server in secure mode, an account's URL,
// which a follow sends, resolves from what the server's WebFinger says of
// the URL, and a handle and a URL both take the name and avatar from the
// server's public account details. The server must name the URL as the
// account's own, an address on another domain must say so of itself, and
// details naming another account are not taken.
func TestResolveSecureModeAccount(t *testing.T) {
	const actor = "https://mastodon.social/users/Mastodon"
	finger := "https://mastodon.social/.well-known/webfinger?resource=" + url.QueryEscape(actor)
	answer := `{"subject":"acct:Mastodon@mastodon.social","links":[{"rel":"http://webfinger.net/rel/profile-page","type":"text/html","href":"https://mastodon.social/@Mastodon"},{"rel":"self","type":"application/activity+json","href":"https://mastodon.social/users/Mastodon"},{"rel":"http://ostatus.org/schema/1.0/subscribe","template":"https://mastodon.social/authorize_interaction?uri={uri}"}]}`
	lookup := "https://mastodon.social/api/v1/accounts/lookup?acct=Mastodon"
	details := `{"uri":"https://mastodon.social/users/Mastodon","display_name":"Mastodon project","avatar":"https://files.mastodon.social/avatars/mastodon.png","locked":true,"note":"<p>The project</p>"}`
	documents := func(extra map[string]string) map[string]string {
		m := map[string]string{actor: "401", finger: answer, lookup: details}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}

	resolve_test_install(t, documents(nil))
	r, err := author_resolve(context.Background(), actor)
	if err != nil {
		t.Fatalf("THE POINT: the account URL from a server in secure mode did not resolve: %v", err)
	}
	if r.Network != "fediverse" || r.Type != "person" || r.Address != "@Mastodon@mastodon.social" || r.Username != "Mastodon" || r.Host != "mastodon.social" || r.URL != "https://mastodon.social/@Mastodon" || r.ID != actor || r.Template != "https://mastodon.social/authorize_interaction?uri={uri}" {
		t.Errorf("resolved = %+v", r)
	}
	if r.Name != "Mastodon project" || r.Avatar != "https://files.mastodon.social/avatars/mastodon.png" || !r.Locked || r.Summary != "<p>The project</p>" {
		t.Errorf("the account details were not taken: %+v", r)
	}

	// A handle takes the same details.
	resolve_test_install(t, documents(map[string]string{
		"https://mastodon.social/.well-known/webfinger?resource=acct%3AMastodon%40mastodon.social": answer,
	}))
	if r, err := author_resolve(context.Background(), "@Mastodon@mastodon.social"); err != nil || r.Name != "Mastodon project" || r.Avatar != "https://files.mastodon.social/avatars/mastodon.png" {
		t.Errorf("a handle did not take the account details: %+v, %v", r, err)
	}

	// Details naming another account are not taken.
	resolve_test_install(t, documents(map[string]string{
		lookup: `{"uri":"https://mastodon.social/users/Other","display_name":"Someone else","avatar":"https://files.mastodon.social/avatars/other.png"}`,
	}))
	if r, err := author_resolve(context.Background(), actor); err != nil || r.Name != "Mastodon" || r.Avatar != "" || r.Locked {
		t.Errorf("another account's details were taken: %+v, %v", r, err)
	}

	// No account details at all: WebFinger's answer alone.
	resolve_test_install(t, map[string]string{actor: "401", finger: answer})
	if r, err := author_resolve(context.Background(), actor); err != nil || r.Name != "Mastodon" || r.Address != "@Mastodon@mastodon.social" {
		t.Errorf("without account details: %+v, %v", r, err)
	}

	// A WebFinger that names another URL as the account's own does not
	// vouch for this one.
	resolve_test_install(t, documents(map[string]string{
		finger: strings.Replace(answer, `"href":"https://mastodon.social/users/Mastodon"`, `"href":"https://mastodon.social/users/Other"`, 1),
	}))
	if _, err := author_resolve(context.Background(), actor); err == nil {
		t.Error("a WebFinger naming another URL vouched for the account")
	}

	// An address on another domain must say the same of itself.
	elsewhere := strings.Replace(answer, "acct:Mastodon@mastodon.social", "acct:alice@example.org", 1)
	resolve_test_install(t, documents(map[string]string{finger: elsewhere}))
	if _, err := author_resolve(context.Background(), actor); err == nil {
		t.Error("an address on another domain was taken without that domain's word")
	}
	resolve_test_install(t, documents(map[string]string{
		finger: elsewhere,
		"https://example.org/.well-known/webfinger?resource=acct%3Aalice%40example.org": `{"links":[{"rel":"self","type":"application/activity+json","href":"https://mastodon.social/users/Mastodon"}]}`,
	}))
	if r, err := author_resolve(context.Background(), actor); err != nil || r.Address != "@alice@example.org" || r.Host != "example.org" || r.ID != actor {
		t.Errorf("an address its own domain confirms: %+v, %v", r, err)
	}

	// The subject is an address of a handle's form. A host carrying an @
	// would be confirmed by the server after it, the account's own, while
	// the address reads as one on the domain before it; a port makes an
	// address no handle can be.
	self := `{"links":[{"rel":"self","type":"application/activity+json","href":"https://mastodon.social/users/Mastodon"}]}`
	for _, host := range []string{"known.example@mastodon.social", "example.org:8443"} {
		resolve_test_install(t, documents(map[string]string{
			finger: strings.Replace(answer, "acct:Mastodon@mastodon.social", "acct:alice@"+host, 1),
			network_base(host) + "/.well-known/webfinger?resource=" + url.QueryEscape("acct:alice@"+host): self,
		}))
		if r, err := author_resolve(context.Background(), actor); err == nil {
			t.Errorf("THE POINT: a subject whose host %q is not a name was taken: %+v", host, r)
		}
	}

	// A look-alike host, which lowercases to mastodon.social but which the
	// transport dials by another name, is not that domain: its word for an
	// address there needs the domain's own.
	lookalike := "https://mastodon.socİal/users/Mastodon"
	resolve_test_install(t, map[string]string{
		lookalike: "401",
		"https://mastodon.socİal/.well-known/webfinger?resource=" + url.QueryEscape(lookalike): strings.Replace(answer, `"href":"https://mastodon.social/users/Mastodon"`, `"href":"`+lookalike+`"`, 1),
	})
	if r, err := author_resolve(context.Background(), lookalike); err == nil && r.Address == "@Mastodon@mastodon.social" {
		t.Errorf("THE POINT: a look-alike host was taken as mastodon.social: %+v", r)
	}
	if host := identifier_host(lookalike); host == "mastodon.social" || host == "" {
		t.Errorf("THE POINT: the look-alike host reads as %q", host)
	}

	// A handle whose WebFinger names an account on another host, which
	// refuses unsigned fetches, is that host's to vouch for: else a domain
	// could give itself someone else's account, name and avatar.
	handle := "https://example.org/.well-known/webfinger?resource=acct%3Aalice%40example.org"
	resolve_test_install(t, documents(map[string]string{handle: self}))
	if r, err := author_resolve(context.Background(), "@alice@example.org"); err == nil {
		t.Errorf("THE POINT: another host's account was taken for a handle it does not vouch for: %+v", r)
	}
	resolve_test_install(t, documents(map[string]string{handle: self, finger: elsewhere}))
	if r, err := author_resolve(context.Background(), "@alice@example.org"); err != nil || r.Address != "@alice@example.org" || r.ID != actor {
		t.Errorf("a handle its account's host vouches for: %+v, %v", r, err)
	}

	// A WebFinger naming no profile page: the account's URL is its page, by
	// either path.
	bare := `{"subject":"acct:Mastodon@mastodon.social","links":[{"rel":"self","type":"application/activity+json","href":"https://mastodon.social/users/Mastodon"}]}`
	resolve_test_install(t, documents(map[string]string{finger: bare}))
	if r, err := author_resolve(context.Background(), actor); err != nil || r.URL != actor {
		t.Errorf("an account URL with no profile page: %+v, %v", r, err)
	}
	resolve_test_install(t, documents(map[string]string{"https://mastodon.social/.well-known/webfinger?resource=acct%3AMastodon%40mastodon.social": bare}))
	if r, err := author_resolve(context.Background(), "@Mastodon@mastodon.social"); err != nil || r.URL != actor {
		t.Errorf("a handle with no profile page: %+v, %v", r, err)
	}

	// A refusal that is not for want of a signature is no reason to ask.
	d := resolve_test_install(t, map[string]string{finger: answer, lookup: details})
	if _, err := author_resolve(context.Background(), actor); err == nil || d.fetches != 1 {
		t.Errorf("a missing actor resolved, or WebFinger was asked: %v, fetches %d", err, d.fetches)
	}
}

// TestResolveSecureModeSigned: a person resolved without their actor document
// stands for a hosted account's signed lookup only briefly. A server in
// secure mode that refused an unsigned fetch answers a signed one with the
// document, and so the inbox a message to them is sent to; one that refused a
// signed fetch, as GoToSocial does while it cannot yet fetch a new account's
// key, answers the next a minute on. What a signed lookup finds then serves
// every lookup, and where it finds nothing the person stays as found.
func TestResolveSecureModeSigned(t *testing.T) {
	const actor = "https://gts.example/users/bob"
	finger := "https://gts.example/.well-known/webfinger?resource=" + url.QueryEscape(actor)
	handle := "https://gts.example/.well-known/webfinger?resource=acct%3Abob%40gts.example"
	answer := `{"subject":"acct:bob@gts.example","links":[{"rel":"self","type":"application/activity+json","href":"` + actor + `"}]}`
	document := `{"id":"` + actor + `","type":"Person","preferredUsername":"bob","name":"Bob","inbox":"` + actor + `/inbox"}`
	// verifies says the server can check a signature; down that it answers
	// nothing.
	var fetches int
	verifies, down := true, false
	install := func() {
		resolve_test_install(t, map[string]string{})
		resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
			fetches++
			switch {
			case down:
				return nil, &resolve_refusal{Status: 503}
			case address == finger || address == handle:
				return []byte(answer), nil
			case address == actor && (resolve_signed_by(ctx) == nil || !verifies):
				return nil, &resolve_refusal{Status: 401}
			case address == actor:
				return []byte(document), nil
			}
			return nil, &resolve_refusal{Status: 404}
		}
	}
	signing := resolve_signing(context.Background(), func(r *http.Request) {})
	age := func(identifier string) {
		resolve_lock.Lock()
		entry := resolve_cache[identifier]
		entry.signed = entry.signed.Add(-2 * resolve_cache_transient)
		resolve_cache[identifier] = entry
		resolve_lock.Unlock()
	}

	// An unsigned refusal does not stand for a signed lookup, by the
	// account's URL or its handle.
	for _, identifier := range []string{actor, "@bob@gts.example"} {
		install()
		r, err := author_resolve(context.Background(), identifier)
		if err != nil || r.ID != actor || r.Inbox != "" {
			t.Fatalf("CONTROL: %s unsigned resolved as %+v, %v: want the person WebFinger gives, without an inbox", identifier, r, err)
		}
		before := fetches
		r, err = author_resolve(signing, identifier)
		if err != nil || r.Inbox != actor+"/inbox" || fetches == before {
			t.Errorf("THE POINT: %s signed resolved from the unsigned refusal as %+v, %v, so nothing could be sent to them", identifier, r, err)
		}
		before = fetches
		for _, ctx := range []context.Context{signing, context.Background()} {
			if r, err := author_resolve(ctx, identifier); err != nil || r.Inbox != actor+"/inbox" || fetches != before {
				t.Errorf("what the signed lookup of %s found was not kept for every lookup: %+v, %v, %d more fetches", identifier, r, err, fetches-before)
			}
		}
	}

	// A refused signed fetch is kept a minute, then asked again.
	install()
	verifies = false
	if r, err := author_resolve(signing, actor); err != nil || r.Inbox != "" {
		t.Fatalf("CONTROL: a refused signed fetch resolved as %+v, %v: want the person WebFinger gives", r, err)
	}
	before := fetches
	if r, err := author_resolve(signing, actor); err != nil || r.Inbox != "" || fetches != before {
		t.Errorf("a signed lookup straight after a refused one fetched again (%d fetches): %+v, %v", fetches-before, r, err)
	}
	verifies = true
	age(actor)
	if r, err := author_resolve(signing, actor); err != nil || r.Inbox != actor+"/inbox" {
		t.Errorf("THE POINT: one refused signed fetch left the person without an inbox past a minute: %+v, %v", r, err)
	}

	// A server that answers nothing leaves the person as found, and is not
	// asked again for a minute.
	install()
	if r, err := author_resolve(context.Background(), actor); err != nil || r.Inbox != "" {
		t.Fatalf("CONTROL: unsigned %+v, %v", r, err)
	}
	down = true
	if r, err := author_resolve(signing, actor); err != nil || r.ID != actor {
		t.Errorf("a signed lookup the server did not answer lost the person found before: %+v, %v", r, err)
	}
	before = fetches
	if r, err := author_resolve(signing, actor); err != nil || r.ID != actor || fetches != before {
		t.Errorf("a signed lookup straight after an unanswered one fetched again (%d fetches): %+v, %v", fetches-before, r, err)
	}
	down = false
	age(actor)
	if r, err := author_resolve(signing, actor); err != nil || r.Inbox != actor+"/inbox" {
		t.Errorf("once the server answered, a signed lookup still had no inbox: %+v, %v", r, err)
	}
}

// TestResolveDocumentAtItsId: a document fetched at another address than the
// id it names, as a profile page answers with the account's, is read again at
// its id and taken as the id answers, so a document served at one address of
// a host - a file a user uploaded there - cannot speak for an account at
// another; a document at its id that names yet another, and one naming an id
// on another host, are refused, the second asked no further.
func TestResolveDocumentAtItsId(t *testing.T) {
	d := resolve_test_install(t, map[string]string{
		"https://social.example/@alice":        `{"id":"https://social.example/users/alice","type":"Person","preferredUsername":"alice","name":"Alice","inbox":"https://social.example/users/alice/inbox"}`,
		"https://social.example/users/alice":   `{"id":"https://social.example/users/alice","type":"Person","preferredUsername":"alice","name":"Alice","inbox":"https://social.example/users/alice/inbox"}`,
		"https://social.example/upload/1":      `{"id":"https://social.example/users/alice","type":"Person","preferredUsername":"alice","name":"Alice","inbox":"https://attacker.example/inbox"}`,
		"https://social.example/upload/2":      `{"id":"https://social.example/users/carol","type":"Person","preferredUsername":"carol","inbox":"https://attacker.example/inbox"}`,
		"https://social.example/users/carol":   `{"id":"https://social.example/users/dave","type":"Person","preferredUsername":"dave"}`,
		"https://social.example/upload/3":      `{"id":"https://elsewhere.example/users/erin","type":"Person","preferredUsername":"erin"}`,
		"https://elsewhere.example/users/erin": `{"id":"https://elsewhere.example/users/erin","type":"Person","preferredUsername":"erin"}`,
		"https://social.example/users/frank":   `{"type":"Person","preferredUsername":"frank"}`,
	})
	r, err := author_resolve(context.Background(), "https://social.example/@alice")
	if err != nil || r.ID != "https://social.example/users/alice" || r.Address != "@alice@social.example" {
		t.Fatalf("a profile page answering with the account: %+v, %v", r, err)
	}
	r, err = author_resolve(context.Background(), "https://social.example/upload/1")
	if err != nil || r.ID != "https://social.example/users/alice" || r.Inbox != "https://social.example/users/alice/inbox" {
		t.Errorf("THE POINT: an upload naming alice's id resolved as %+v, %v, want alice as her own document gives her", r, err)
	}
	if r, err := author_resolve(context.Background(), "https://social.example/upload/2"); err == nil {
		t.Errorf("THE POINT: an upload naming an id whose document names another was taken: %+v", r)
	}
	before := d.fetches
	if r, err := author_resolve(context.Background(), "https://social.example/upload/3"); err == nil {
		t.Errorf("a document naming an id on another host was taken: %+v", r)
	}
	if d.fetches != before+1 {
		t.Errorf("a document naming an id on another host had %d more fetched, want only itself", d.fetches-before)
	}
	if r, err := author_resolve(context.Background(), "https://social.example/users/frank"); err != nil || r.ID != "https://social.example/users/frank" {
		t.Errorf("a document naming no id, taken as the address it is at: %+v, %v", r, err)
	}
	if _, err := resolve_document("https://social.example/upload/1", []byte(`{"id":"https://social.example/users/alice","type":"Person","preferredUsername":"alice"}`)); err == nil {
		t.Error("THE POINT: resolve_document took a document for an id other than the address it was read at")
	}
}

// TestResolveActorFields: the type, username and host come with an actor, and
// a document that is not an actor's is refused.
func TestResolveActorFields(t *testing.T) {
	resolve_test_install(t, map[string]string{
		"https://lemmy.world/c/technology": `{"id":"https://lemmy.world/c/technology","type":"Group","preferredUsername":"technology","name":"Technology"}`,
		"https://lemmy.world/post/1":       `{"id":"https://lemmy.world/post/1","type":"Page","name":"A post"}`,
	})
	r, err := author_resolve(context.Background(), "https://lemmy.world/c/technology")
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != "group" || r.Username != "technology" || r.Host != "lemmy.world" || r.ID != "https://lemmy.world/c/technology" || r.Address != "@technology@lemmy.world" {
		t.Errorf("resolved = %+v", r)
	}
	if _, err := author_resolve(context.Background(), "https://lemmy.world/post/1"); err == nil {
		t.Error("a post resolved as a person")
	}
}

// TestResolveHandle: a Bluesky handle is a lookup form, resolved to its DID by
// the DNS record first and the well-known file second; the account's data
// server comes with the identity.
func TestResolveHandle(t *testing.T) {
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	d := resolve_test_install(t, map[string]string{
		"https://bob.bsky.social/.well-known/atproto-did": did + "\n",
		"https://plc.directory/" + did:                    `{"alsoKnownAs":["at://bob.bsky.social"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`,
	})
	saved := bluesky_lookup
	records := []string{}
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return records, nil }
	t.Cleanup(func() { bluesky_lookup = saved })

	for _, form := range []string{"bob.bsky.social", "Bob.bsky.social"} {
		if !resolve_handle_form(form) {
			t.Errorf("%q is a handle", form)
		}
	}
	for _, form := range []string{"@bob.bsky.social", "bob@bsky.social", "https://bsky.app/profile/bob.bsky.social", "bob", "did:plc:ewvi7nxzyoun6zhxrhs64oiz"} {
		if resolve_handle_form(form) {
			t.Errorf("%q is not a handle", form)
		}
	}
	if resolve_network_of("bob.bsky.social") != "bluesky" || resolve_network_of("bob@lemmy.world") != "fediverse" || resolve_network_of("bob") != "" {
		t.Error("the network of a lookup form")
	}
	if identifier_host("bob.bsky.social") != "bob.bsky.social" {
		t.Error("a handle's host is the handle")
	}

	r, err := author_resolve(context.Background(), "bob.bsky.social")
	if err != nil {
		t.Fatal(err)
	}
	if r.ID != did || r.Username != "bob.bsky.social" || r.Server != "https://pds.example" || r.Type != "person" {
		t.Errorf("resolved = %+v", r)
	}
	if d.fetches != 3 {
		t.Errorf("fetches = %d, want the well-known file, the identity and the profile", d.fetches)
	}
	records = []string{"did=" + did}
	resolve_lock.Lock()
	resolve_cache = map[string]resolve_entry{}
	resolve_lock.Unlock()
	if _, err := author_resolve(context.Background(), "bob.bsky.social"); err != nil || d.fetches != 5 {
		t.Errorf("with a DNS record the well-known file is not fetched: fetches = %d, %v", d.fetches, err)
	}
}

// TestBlueskyPublicPosts: an account's post records are read from its data
// server and shaped as its feed shows them, the author from the profile and
// the images as blobs; the cursor carries to the next page.
func TestBlueskyPublicPosts(t *testing.T) {
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	resolve_test_install(t, map[string]string{
		"https://plc.directory/" + did: `{"alsoKnownAs":["at://bob.bsky.social"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`,
		"https://pds.example/xrpc/com.atproto.repo.getRecord?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.actor.profile&rkey=self":         `{"value":{"displayName":"Bob","avatar":{"ref":{"$link":"bafyavatar"}}}}`,
		"https://pds.example/xrpc/com.atproto.repo.listRecords?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.feed.post&limit=2":             `{"cursor":"next","records":[{"uri":"at://` + did + `/app.bsky.feed.post/1","cid":"c1","value":{"text":"One","createdAt":"2026-10-03T00:00:00Z","embed":{"$type":"app.bsky.embed.recordWithMedia","media":{"$type":"app.bsky.embed.images","images":[{"alt":"Alt","image":{"ref":{"$link":"bafyone"}}}]}}}},{"uri":"at://` + did + `/app.bsky.feed.post/2","cid":"c2","value":{"text":"Two","embed":{"$type":"app.bsky.embed.external","external":{"uri":"https://example.com","title":"Example","thumb":{"ref":{"$link":"bafythumb"}}}}}}]}`,
		"https://pds.example/xrpc/com.atproto.repo.listRecords?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.feed.post&limit=2&cursor=next": `{"records":[]}`,
		"https://bob.bsky.social/.well-known/atproto-did": did,
	})
	resolve_test_no_dns(t)
	page, err := bluesky_public_posts(context.Background(), did, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.Cursor != "next" {
		t.Fatalf("page = %+v", page)
	}
	first := page.Items[0].(map[string]any)["post"].(map[string]any)
	author := first["author"].(map[string]any)
	if author["handle"] != "bob.bsky.social" || author["displayName"] != "Bob" || author["did"] != did {
		t.Errorf("author = %+v", author)
	}
	if first["record"].(map[string]any)["text"] != "One" || first["cid"] != "c1" {
		t.Errorf("record = %+v", first)
	}
	images := first["embed"].(map[string]any)["images"].([]any)
	if len(images) != 1 || images[0].(map[string]any)["fullsize"] != "https://pds.example/xrpc/com.atproto.sync.getBlob?did=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&cid=bafyone" || images[0].(map[string]any)["alt"] != "Alt" {
		t.Errorf("images = %+v", images)
	}
	second := page.Items[1].(map[string]any)["post"].(map[string]any)
	external := second["embed"].(map[string]any)["external"].(map[string]any)
	if external["title"] != "Example" || external["thumb"] != "https://pds.example/xrpc/com.atproto.sync.getBlob?did=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&cid=bafythumb" {
		t.Errorf("external = %+v", external)
	}
	if page, err := bluesky_public_posts(context.Background(), did, "next", 2); err != nil || len(page.Items) != 0 || page.Cursor != "" {
		t.Errorf("last page = %+v, %v", page, err)
	}
}

// TestResolveHandleKept pins what the handle cache keeps: an identity for an
// hour; a handle whose name lookup failed for a reason that may pass for a
// minute, though its server has no well-known file; and nothing for a request
// that gave up.
func TestResolveHandleKept(t *testing.T) {
	saved_handles, saved_fetch, saved_lookup := resolve_handles, resolve_fetch, bluesky_lookup
	resolve_handles = map[string]resolve_entry{}
	t.Cleanup(func() { resolve_handles, resolve_fetch, bluesky_lookup = saved_handles, saved_fetch, saved_lookup })
	did := "did:plc:" + strings.Repeat("c", 24)
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) {
		if name == "_atproto.flaky.example" {
			return nil, &net.DNSError{Err: "server misbehaving", Name: name, IsTemporary: true}
		}
		return nil, &net.DNSError{Err: "no such host", Name: name, IsNotFound: true}
	}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, &url.Error{Op: "Get", URL: address, Err: err}
		}
		if address == network_scheme+"good.example/.well-known/atproto-did" {
			return []byte(did), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}

	if got, err := resolve_handle_kept(context.Background(), "good.example"); err != nil || got != did {
		t.Fatalf("good.example = %q %v", got, err)
	}
	if entry := resolve_handles["good.example"]; entry.expires.After(time.Now().Add(resolve_handle_success)) || entry.expires.Before(time.Now().Add(resolve_handle_success-time.Minute)) {
		t.Errorf("THE POINT: an identity is kept until %v, want an hour", entry.expires)
	}
	resolve_handle_kept(context.Background(), "flaky.example")
	if entry, kept := resolve_handles["flaky.example"]; !kept || entry.expires.After(time.Now().Add(resolve_cache_transient)) {
		t.Errorf("THE POINT: a failed name lookup that may pass is kept until %v, past the transient minute", entry.expires)
	}
	resolve_handle_kept(context.Background(), "missing.example")
	if entry := resolve_handles["missing.example"]; entry.expires.Before(time.Now().Add(resolve_cache_failure - time.Minute)) {
		t.Errorf("a handle with no identity anywhere is kept only until %v, want an hour", entry.expires)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	resolve_handle_kept(ended, "gone.example")
	if _, kept := resolve_handles["gone.example"]; kept {
		t.Error("THE POINT: the failure of a request that gave up was kept for everyone")
	}
}

// TestResolveFetchMediaType: a body is taken only when it is served as a type
// the caller accepts, its parameters aside: an ActivityPub document as
// activity+json or ld+json and nothing else, an uploaded image or a plain JSON
// file being no actor or key; plain JSON accepts JSON of any kind; a static
// well-known file is taken as whatever it is served as where the caller says
// so.
func TestResolveFetchMediaType(t *testing.T) {
	create_delivery_test_env(t)
	types := map[string]string{
		"/activity": "application/activity+json; charset=utf-8",
		"/ld":       `application/ld+json; profile="https://www.w3.org/ns/activitystreams"`,
		"/upload":   "image/png",
		"/json":     "application/json",
		"/jrd":      "application/jrd+json",
		"/nodeinfo": `application/json; profile="http://nodeinfo.diaspora.software/ns/schema/2.1#"`,
		"/octet":    "application/octet-stream",
		"/did":      "application/did+ld+json",
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if kind, found := types[r.URL.Path]; found {
			w.Header().Set("Content-Type", kind)
		}
		w.Write([]byte(`{"id":"https://remote.example/u/bob"}`))
	}))
	t.Cleanup(server.Close)
	activitypub := "application/activity+json, application/ld+json"
	for _, c := range []struct {
		path   string
		accept string
		taken  bool
	}{
		{"/activity", activitypub, true},
		{"/ld", activitypub, true},
		{"/upload", activitypub, false},
		{"/json", activitypub, false},
		{"/plain", activitypub, false},
		{"/json", "application/json", true},
		{"/jrd", "application/jrd+json, application/json", true},
		{"/activity", "application/json", true},
		{"/nodeinfo", "application/json", true},
		{"/upload", "application/json", false},
		{"/octet", "text/plain", false},
		{"/octet", "text/plain, */*;q=0.1", true},
		{"/did", "application/did+ld+json, application/json", true},
	} {
		_, err := resolve_fetch(context.Background(), server.URL+c.path, c.accept)
		if (err == nil) != c.taken {
			t.Errorf("THE POINT: %s served as %q, asked for %q: taken %v (%v), want %v", c.path, types[c.path], c.accept, err == nil, err, c.taken)
		}
	}
}

// TestResolveFingerTakesAnyType: a WebFinger answer served as a static file
// under a generic type is still read.
func TestResolveFingerTakesAnyType(t *testing.T) {
	create_delivery_test_env(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write([]byte(`{"subject":"acct:bob@remote.example","links":[{"rel":"self","type":"application/activity+json","href":"https://remote.example/u/bob"}]}`))
	}))
	t.Cleanup(server.Close)
	_, actor, _, _, err := resolve_finger(context.Background(), server.URL, "acct:bob@remote.example")
	if err != nil || actor != "https://remote.example/u/bob" {
		t.Errorf("THE POINT: a WebFinger answer served as application/octet-stream = %q, %v", actor, err)
	}
}

// TestResolveFetchRedirect: an ActivityPub document is taken only from the
// host asked, a redirect on it aside, as the host it is judged by is that one;
// a redirect to another host is followed for any other document, as WebFinger
// on an account's domain sends it to the server's.
func TestResolveFetchRedirect(t *testing.T) {
	create_delivery_test_env(t)
	document := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"id":"https://remote.example/u/bob","type":"Person"}`))
	}
	other := httptest.NewServer(http.HandlerFunc(document))
	t.Cleanup(other.Close)
	mux := http.NewServeMux()
	mux.HandleFunc("/actor", document)
	mux.HandleFunc("/here", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/actor", http.StatusFound) })
	mux.HandleFunc("/moved", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/actor", http.StatusFound)
	})
	here := httptest.NewServer(mux)
	t.Cleanup(here.Close)
	activitypub := "application/activity+json, application/ld+json"

	if _, err := resolve_fetch(context.Background(), here.URL+"/here", activitypub); err != nil {
		t.Errorf("a redirect on the host asked: %v", err)
	}
	if _, err := resolve_fetch(context.Background(), here.URL+"/moved", activitypub); err == nil {
		t.Error("THE POINT: an ActivityPub document from another host than the one asked was taken")
	}
	if _, err := resolve_fetch(context.Background(), here.URL+"/moved", "application/jrd+json, application/json"); err != nil {
		t.Errorf("a redirect to another host for a document that is not ActivityPub: %v", err)
	}
}

// TestFediversePublicPostsByHandle: an account's public posts asked for by its
// handle are judged by the id it resolves to: its posts are kept and its
// boosts carry its id, and the pages of an account whose handle is on another
// domain than its server are read, the first and those the cursor names.
func TestFediversePublicPostsByHandle(t *testing.T) {
	actor := "https://social.example.org/users/bob"
	page := actor + "/outbox?page=true"
	resolve_test_install(t, map[string]string{
		"https://example.org/.well-known/webfinger?resource=acct%3Abob%40example.org": `{"subject":"acct:bob@example.org","links":[{"rel":"self","type":"application/activity+json","href":"` + actor + `"}]}`,
		actor:             `{"id":"` + actor + `","type":"Person","preferredUsername":"bob","inbox":"` + actor + `/inbox","outbox":"` + actor + `/outbox"}`,
		actor + "/outbox": `{"id":"` + actor + `/outbox","type":"OrderedCollection","first":"` + page + `"}`,
		page: `{"type":"OrderedCollectionPage","orderedItems":[` +
			`{"type":"Create","actor":"` + actor + `","object":{"id":"` + actor + `/notes/1","type":"Note","attributedTo":"` + actor + `","content":"<p>One</p>"}},` +
			`{"type":"Announce","actor":"` + actor + `","object":"https://other.example/notes/9"}]}`,
	})
	for _, cursor := range []string{"", page} {
		posts, err := fediverse_public_posts(context.Background(), "bob@example.org", cursor)
		if err != nil {
			t.Fatalf("THE POINT: posts by handle, cursor %q: %v", cursor, err)
		}
		if len(posts.Items) != 2 {
			t.Fatalf("THE POINT: posts by handle, cursor %q = %v, want the post and the boost", cursor, posts.Items)
		}
		if note, _ := posts.Items[0].(map[string]any); note["id"] != actor+"/notes/1" {
			t.Errorf("THE POINT: the post = %v", posts.Items[0])
		}
		if boost, _ := posts.Items[1].(map[string]any); boost["type"] != "Announce" || boost["actor"] != actor {
			t.Errorf("THE POINT: the boost = %v, want its actor the account's id", posts.Items[1])
		}
	}
}

// TestAuthorResolveCallerGivesUp: a lookup that failed because the asking
// request gave up, cancelled or past its deadline, is not kept as the person's
// failure, so the next lookup of them asks again and finds them.
func TestAuthorResolveCallerGivesUp(t *testing.T) {
	actor := "https://remote.example/u/bob"
	d := resolve_test_install(t, map[string]string{actor: `{"id":"` + actor + `","type":"Person","preferredUsername":"bob"}`})
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			d.fetches++
			return nil, &url.Error{Op: "Get", URL: address, Err: err}
		}
		return d.fetch(ctx, address, accept)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	for _, ended := range []context.Context{cancelled, expired} {
		if _, err := author_resolve(ended, actor); err == nil {
			t.Fatal("a lookup by a request that gave up found the person")
		}
		before := d.fetches
		if r, err := author_resolve(context.Background(), actor); err != nil || r.ID != actor || d.fetches != before+1 {
			t.Errorf("THE POINT: after a request gave up, the next lookup = %+v, %v after %d fetches, want bob from one", r, err, d.fetches-before)
		}
		resolve_lock.Lock()
		resolve_cache = map[string]resolve_entry{}
		resolve_lock.Unlock()
	}
}

// TestAccountKnown: mochi.account.known answers a person the cache holds with
// no fetch; a miss answers None and starts one lookup in the background,
// after which the person is known; misses asked together while it runs start
// no other; a lookup that failed answers None without asking again; and a
// person the user's policy refuses starts nothing.
func TestAccountKnown(t *testing.T) {
	alice := create_delivery_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	thread := create_test_thread(alice, create_external_app("known"))
	cached, missed, together, gone, refused := "https://one.example/u/bob", "https://two.example/u/bob", "https://three.example/u/bob", "https://four.example/u/bob", "https://five.example/u/bob"

	var lock sync.Mutex
	fetches := map[string]int{}
	gate := make(chan struct{})
	var opened sync.Once
	open := func() { opened.Do(func() { close(gate) }) }
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		lock.Lock()
		fetches[address]++
		lock.Unlock()
		switch address {
		case together:
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case gone:
			return nil, &resolve_refusal{Status: 404}
		}
		return []byte(`{"id":"` + address + `","type":"Person","preferredUsername":"bob","name":"Bob","inbox":"` + address + `/inbox"}`), nil
	}
	// The background lookups end before the environment's cache is put back.
	idle := func() bool {
		resolve_lock.Lock()
		defer resolve_lock.Unlock()
		return len(resolve_pending) == 0
	}
	t.Cleanup(func() {
		open()
		for deadline := time.Now().Add(10 * time.Second); !idle() && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
		}
		resolve_fetch = saved
	})

	count := func(address string) int {
		lock.Lock()
		defer lock.Unlock()
		return fetches[address]
	}
	known := func(identifier string) (map[string]any, error) {
		value, err := api_account_known(thread, fn, sl.Tuple{sl.String(identifier)}, nil)
		if err != nil {
			return nil, err
		}
		found, _ := sl_decode(value).(map[string]any)
		return found, nil
	}
	name := func(identifier string) any {
		t.Helper()
		found, err := known(identifier)
		if err != nil {
			t.Fatal(err)
		}
		if found == nil {
			return nil
		}
		return found["name"]
	}
	settled := func(identifier string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; {
			resolve_lock.Lock()
			pending := resolve_pending[identifier]
			resolve_lock.Unlock()
			if !pending {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the lookup of %s did not end", identifier)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// A person the cache holds.
	if _, err := author_resolve(context.Background(), cached); err != nil || count(cached) != 1 {
		t.Fatalf("the lookup to fill the cache = %v after %d fetches", err, count(cached))
	}
	if got := name(cached); got != "Bob" || count(cached) != 1 {
		t.Errorf("THE POINT: a person the cache holds = %v after %d fetches, want Bob from none", got, count(cached)-1)
	}
	settled(cached)
	if count(cached) != 1 {
		t.Errorf("a person the cache holds started a lookup: %d fetches", count(cached))
	}

	// A miss.
	if got := name(missed); got != nil {
		t.Errorf("THE POINT: a miss = %v, want None with no request waited on", got)
	}
	settled(missed)
	if got := name(missed); got != "Bob" || count(missed) != 1 {
		t.Errorf("THE POINT: after the background lookup, the person = %v from %d fetches, want Bob from one", got, count(missed))
	}

	// Misses asked together while the lookup runs.
	var group sync.WaitGroup
	answers := make(chan string, 8)
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			found, err := known(together)
			switch {
			case err != nil:
				answers <- err.Error()
			case found != nil:
				answers <- fmt.Sprint(found)
			default:
				answers <- ""
			}
		}()
	}
	group.Wait()
	close(answers)
	for answer := range answers {
		if answer != "" {
			t.Errorf("a miss asked together = %s, want None", answer)
		}
	}
	for deadline := time.Now().Add(10 * time.Second); count(together) == 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	open()
	settled(together)
	if got := name(together); got != "Bob" || count(together) != 1 {
		t.Errorf("THE POINT: misses asked together = %v from %d fetches, want Bob from one lookup", got, count(together))
	}

	// A lookup that failed.
	if got := name(gone); got != nil {
		t.Errorf("a person no server has = %v", got)
	}
	settled(gone)
	if got := name(gone); got != nil {
		t.Errorf("a person whose lookup failed = %v", got)
	}
	settled(gone)
	if count(gone) != 1 {
		t.Errorf("THE POINT: a failed lookup kept was asked again: %d fetches, want one", count(gone))
	}

	// A person the user's policy refuses.
	block_add(db_user(alice, "user"), "five.example")
	if got := name(refused); got != nil {
		t.Errorf("a person on a blocked domain = %v", got)
	}
	settled(refused)
	block_remove(db_user(alice, "user"), "five.example")
	if count(refused) != 0 {
		t.Errorf("THE POINT: a person the policy refuses was looked up: %d fetches", count(refused))
	}
}
