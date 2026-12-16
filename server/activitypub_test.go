// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mmcdole/gofeed"
	sl "go.starlark.net/starlark"
	xhtml "golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// create_activitypub_test_env is create_delivery_test_env with alice's handle
// reserved and her account f1 in the actors table, as creating the account
// would leave it, and a remote person bob at remote.example whose documents
// resolve_fetch answers and whose key signs the requests the tests send.
type remote_person struct {
	id      string
	key_id  string
	inbox   string
	public  string
	private string
}

func create_activitypub_test_env(t *testing.T) (*User, *remote_person) {
	t.Helper()
	alice := create_delivery_test_env(t)
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	actor_register(alice, "f1", "fediverse", "example.com", "alice")
	gin.SetMode(gin.TestMode)

	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	bob := &remote_person{id: "https://remote.example/u/bob", key_id: "https://remote.example/u/bob#main-key", inbox: "https://remote.example/u/bob/inbox", public: public, private: private}
	saved_fetch, saved_keys, saved_hosts := resolve_fetch, signature_keys, signature_hosts
	signature_keys, signature_hosts = map[string]signature_key_entry{}, map[string]signature_host_entry{}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == bob.id {
			return []byte(`{"id":"` + bob.id + `","type":"Person","preferredUsername":"bob","inbox":"` + bob.inbox + `","endpoints":{"sharedInbox":"https://remote.example/inbox"},"publicKey":{"id":"` + bob.key_id + `","owner":"` + bob.id + `","publicKeyPem":` + json_encode(bob.public) + `}}`), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch, signature_keys, signature_hosts = saved_fetch, saved_keys, saved_hosts })
	return alice, bob
}

// activitypub_request drives the engine with one request and returns the
// recorder. A status set and not yet sent is sent once the engine returns, as
// gin sends it after the handler (a 304 carries no body to send it).
func activitypub_request(t *testing.T, r *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = r
	if !activitypub_route(c) {
		t.Fatal("activitypub_route did not answer")
	}
	c.Writer.WriteHeaderNow()
	return w
}

// activitypub_get fetches a path as a fediverse server would.
func activitypub_get(t *testing.T, path string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	r := httptest.NewRequest("GET", "https://example.com"+path, nil)
	r.Header.Set("Accept", activitypub_type)
	w := activitypub_request(t, r)
	var document map[string]any
	json.Unmarshal(w.Body.Bytes(), &document)
	return w, document
}

// activitypub_field_verifiable reads a profile field's value as Mastodon does
// before verifying it: one element, a link, whose text is its href.
func activitypub_field_verifiable(value string) bool {
	nodes, err := xhtml.ParseFragment(strings.NewReader(value), &xhtml.Node{Type: xhtml.ElementNode, Data: "div", DataAtom: atom.Div})
	if err != nil || len(nodes) != 1 || nodes[0].Type != xhtml.ElementNode || nodes[0].Data != "a" {
		return false
	}
	href := ""
	for _, a := range nodes[0].Attr {
		if a.Key == "href" {
			href = a.Val
		}
	}
	var text strings.Builder
	var walk func(*xhtml.Node)
	walk = func(n *xhtml.Node) {
		if n.Type == xhtml.TextNode {
			text.WriteString(n.Data)
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(nodes[0])
	return href != "" && href == text.String()
}

// signed_post posts an activity to a path, signed as the remote person, with
// the body given or the activity encoded.
func signed_post(t *testing.T, remote *remote_person, path string, activity map[string]any, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	if body == nil {
		body = []byte(json_encode(activity))
	}
	r := httptest.NewRequest("POST", "https://example.com"+path, bytes.NewReader(body))
	r.Header.Set("Content-Type", activitypub_type)
	if err := signature_sign(r, remote.key_id, remote.private, body); err != nil {
		t.Fatal(err)
	}
	return activitypub_request(t, r)
}

func follow_activity(remote *remote_person, id string) map[string]any {
	return map[string]any{"@context": activitystreams, "id": id, "type": "Follow", "actor": remote.id, "object": "https://example.com/~f1"}
}

// TestActivityPubDiscovery: WebFinger answers the handle, the id and the page
// with the actor's self link and the subscribe template, host-meta names
// WebFinger, NodeInfo names the software, and an unknown name is not found.
func TestActivityPubDiscovery(t *testing.T) {
	create_activitypub_test_env(t)
	for _, resource := range []string{"acct:alice@example.com", "acct:Alice@Example.com", "https://example.com/~f1", "https://example.com/@alice"} {
		r := httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource="+resource, nil)
		w := activitypub_request(t, r)
		if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), activitypub_jrd) {
			t.Fatalf("webfinger %s: %d %s", resource, w.Code, w.Header().Get("Content-Type"))
		}
		var jrd struct {
			Subject string
			Links   []map[string]string
		}
		json.Unmarshal(w.Body.Bytes(), &jrd)
		if jrd.Subject != "acct:alice@example.com" {
			t.Errorf("webfinger %s subject %q", resource, jrd.Subject)
		}
		self, template := "", ""
		for _, link := range jrd.Links {
			if link["rel"] == "self" {
				self = link["href"]
			}
			if link["rel"] == activitypub_subscribe {
				template = link["template"]
			}
		}
		if self != "https://example.com/~f1" || template != "https://example.com/~/authorize?uri={uri}" {
			t.Errorf("webfinger %s links = %v", resource, jrd.Links)
		}
	}
	for _, resource := range []string{"acct:carol@example.com", "acct:alice@other.example", "https://other.example/~f1", "", "acct:alice"} {
		w := activitypub_request(t, httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource="+resource, nil))
		if w.Code != http.StatusNotFound {
			t.Errorf("webfinger %q: %d, want 404", resource, w.Code)
		}
	}

	// host-meta is its own engine's, which names WebFinger while the
	// fediverse is on.
	if !network_enabled("fediverse") {
		t.Fatal("fediverse is off in the test environment")
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "https://example.com/.well-known/host-meta", nil)
	host_meta_route(c)
	c.Writer.WriteHeaderNow()
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `template="https://example.com/.well-known/webfinger?resource={uri}"`) {
		t.Errorf("host-meta: %d %s", w.Code, w.Body.String())
	}

	w = activitypub_request(t, httptest.NewRequest("GET", "https://example.com/.well-known/nodeinfo", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "https://example.com/nodeinfo/2.1") {
		t.Errorf("nodeinfo links: %d %s", w.Code, w.Body.String())
	}
	setting_set("description", "A test server")
	w = activitypub_request(t, httptest.NewRequest("GET", "https://example.com/nodeinfo/2.1", nil))
	var nodeinfo struct {
		Software  map[string]any
		Protocols []string
		Metadata  map[string]any
		Usage     map[string]map[string]any
	}
	json.Unmarshal(w.Body.Bytes(), &nodeinfo)
	if w.Code != http.StatusOK || nodeinfo.Software["name"] != "mochi" || len(nodeinfo.Protocols) != 1 || nodeinfo.Protocols[0] != "activitypub" || nodeinfo.Metadata["nodeDescription"] != "A test server" {
		t.Errorf("nodeinfo: %d %s", w.Code, w.Body.String())
	}
	if nodeinfo.Usage["users"]["total"] != float64(2) {
		t.Errorf("nodeinfo users = %v, want 2", nodeinfo.Usage["users"]["total"])
	}
}

// TestActivityPubActor: the actor document carries the id, the handle, the
// key, the collections and the shared inbox; a Service when automated; the
// profile the people app gives; a browser is sent to the person's page where
// the people app answers on the domain, as from the handle address, and
// given the document where it does not; a server asking for the handle is
// sent to the id; the subscribe landing goes to the feeds lookup where feeds
// answers on the domain, and is not found where it does not.
func TestActivityPubActor(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	w, document := activitypub_get(t, "/~f1")
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), activitypub_type) {
		t.Fatalf("actor: %d %s", w.Code, w.Header().Get("Content-Type"))
	}
	key := keypair_get(alice, "f1", key_signing)
	public, _ := document["publicKey"].(map[string]any)
	endpoints, _ := document["endpoints"].(map[string]any)
	if document["id"] != "https://example.com/~f1" || document["type"] != "Person" || document["preferredUsername"] != "alice" || document["name"] != "Alice" ||
		document["inbox"] != "https://example.com/~f1/inbox" || document["outbox"] != "https://example.com/~f1/outbox" || document["followers"] != "https://example.com/~f1/followers" ||
		document["url"] != "https://example.com/@alice" || endpoints["sharedInbox"] != "https://example.com/~/inbox" ||
		public["id"] != "https://example.com/~f1#main-key" || public["owner"] != "https://example.com/~f1" || public["publicKeyPem"] != key.Public ||
		document["manuallyApprovesFollowers"] != false || document["discoverable"] != true {
		t.Errorf("actor document = %s", w.Body.String())
	}

	// The people app describes the person; the account's label names it.
	saved := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function != "activitypub/profile" || args["account"] != "f1" {
			t.Errorf("profile call %s %v", function, args)
		}
		if args[app_call_domain] != "example.com" {
			t.Errorf("THE POINT: the profile was asked for the domain %v, want the account's, which mochi.server.url() answers on", args[app_call_domain])
		}
		return map[string]any{"summary": "<p>Hi</p>", "avatar": "https://example.com/people/fp-alice1/-/avatar", "links": []any{map[string]any{"name": "Mastodon", "url": "https://mastodon.example/@alice"}}}, nil
	}
	t.Cleanup(func() { activitypub_call = saved })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{
		"people": {id: "people", internal: &AppVersion{Paths: []string{"people"}, Services: []string{"people"}, Functions: map[string]AppFunction{"activitypub/profile": {Function: "function_activitypub_profile"}}}},
		"feeds":  {id: "feeds", internal: &AppVersion{Paths: []string{"feeds"}, Services: []string{"feeds"}}},
	}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
		resolution_invalidate()
	})
	db := db_user(alice, "user")
	db.exec("update accounts set label='Alice in Wonderland', data='{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\",\"automated\":true}' where id='f1'")
	_, document = activitypub_get(t, "/~f1")
	icon, _ := document["icon"].(map[string]any)
	attachments, _ := document["attachment"].([]any)
	if document["type"] != "Service" || document["name"] != "Alice in Wonderland" || document["summary"] != "<p>Hi</p>" || icon["url"] != "https://example.com/people/fp-alice1/-/avatar" || len(attachments) != 1 {
		t.Errorf("actor with profile = %v", document)
	}
	if field, _ := attachments[0].(map[string]any); field["type"] != "PropertyValue" || field["name"] != "Mastodon" || !strings.Contains(field["value"].(string), `rel="me nofollow noopener noreferrer"`) || !strings.Contains(field["value"].(string), "https://mastodon.example/@alice") {
		t.Errorf("attachment = %v", attachments[0])
	}
	// Mastodon verifies a remote account's field only where the value is one
	// link whose text is its href (Account::Field#extract_url_from_html).
	if field, _ := attachments[0].(map[string]any); !activitypub_field_verifiable(field["value"].(string)) {
		t.Errorf("THE POINT: the field's link text is not its href, so Mastodon never verifies it: %v", field["value"])
	}

	// Collections answer their counts.
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', '', 1)")
	_, document = activitypub_get(t, "/~f1/followers")
	if document["type"] != "OrderedCollection" || document["totalItems"] != float64(1) {
		t.Errorf("followers = %v", document)
	}

	// A browser lands on the person's page from both addresses; a server
	// asking for the handle is sent to the id.
	browser := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com"+path, nil)
		r.Header.Set("Accept", "text/html,application/xhtml+xml,*/*;q=0.8")
		return activitypub_request(t, r)
	}
	for _, path := range []string{"/~f1", "/@alice", "/@Alice"} {
		if w := browser(path); w.Code != http.StatusFound || w.Header().Get("Location") != "/people/fp-alice1" {
			t.Errorf("%s for a browser: %d %s", path, w.Code, w.Header().Get("Location"))
		}
	}
	w, _ = activitypub_get(t, "/@alice")
	if w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/~f1" {
		t.Errorf("/@alice for a server: %d %s", w.Code, w.Header().Get("Location"))
	}
	for _, path := range []string{"/~nobody", "/@carol", "/~f1/nothing/here", "/~b1"} {
		w, _ := activitypub_get(t, path)
		if w.Code != http.StatusNotFound {
			t.Errorf("%s: %d, want 404", path, w.Code)
		}
	}

	// The subscribe landing hands the address to the feeds lookup.
	authorize := func() *httptest.ResponseRecorder {
		t.Helper()
		return activitypub_request(t, httptest.NewRequest("GET", "https://example.com/~/authorize?uri=acct%3Abob%40remote.example", nil))
	}
	if w := authorize(); w.Code != http.StatusFound || w.Header().Get("Location") != "/feeds/find?link=acct%3Abob%40remote.example" {
		t.Errorf("authorize: %d %s", w.Code, w.Header().Get("Location"))
	}

	// Under a route over the whole domain to the people app, its page is at
	// the domain's root and the feeds lookup is nowhere on the domain.
	if _, err := route_create("example.com", "/", "app", "people", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/~f1", "/@alice"} {
		if w := browser(path); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/fp-alice1" {
			t.Errorf("THE POINT: %s for a browser under a route to people: %d %s, want the person's page at the domain's root", path, w.Code, w.Header().Get("Location"))
		}
	}
	if w := authorize(); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: authorize under a route to people: %d %s, want not found rather than a lookup the route hands people", w.Code, w.Header().Get("Location"))
	}

	// Under one to feeds, the lookup is at the domain's root, and a browser
	// has no person's page there to go to: the actor is answered with its
	// document, and the handle sends it to the actor.
	if err := route_update("example.com", "/", map[string]any{"target": "feeds"}); err != nil {
		t.Fatal(err)
	}
	if w := authorize(); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/find?link=acct%3Abob%40remote.example" {
		t.Errorf("THE POINT: authorize under a route to feeds: %d %s, want the lookup at the domain's root", w.Code, w.Header().Get("Location"))
	}
	w = browser("/~f1")
	document = map[string]any{}
	json.Unmarshal(w.Body.Bytes(), &document)
	if w.Code != http.StatusOK || w.Header().Get("Location") != "" || document["id"] != "https://example.com/~f1" {
		t.Errorf("THE POINT: /~f1 for a browser under a route to feeds: %d %s %s, want the actor's document, not a page the route hands feeds", w.Code, w.Header().Get("Location"), w.Body.String())
	}
	if w := browser("/@alice"); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/~f1" {
		t.Errorf("THE POINT: /@alice for a browser under a route to feeds: %d %s, want the actor's id", w.Code, w.Header().Get("Location"))
	}
}

// TestActivityPubGroupSendsNoBrowserToItsOwner: a browser following a
// community's address, or the address of a post of one that names no page,
// is never sent to the profile of the person who runs it, which would show
// who is behind a community published under its own name: it is given the
// document, as for a person whose profile is not on the domain. A community
// naming a page of its own sends it there.
func TestActivityPubGroupSendsNoBrowserToItsOwner(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	saved := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function == "activitypub/object" {
			return map[string]any{"type": "Note", "content": "<p>No page</p>"}, nil
		}
		return nil, nil
	}
	t.Cleanup(func() { activitypub_call = saved })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{
		"people": {id: "people", internal: &AppVersion{Paths: []string{"people"}, Services: []string{"people"}}},
		"feeds":  {id: "feeds", internal: &AppVersion{Paths: []string{"feeds"}, Services: []string{"feeds"}}},
		"forums": {id: "forums", internal: &AppVersion{Paths: []string{"forums"}, Services: []string{"forums"}}},
	}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
		resolution_invalidate()
	})
	if _, err := handle_reserve(alice, "example.com", "alice_books", "handle"); err != nil {
		t.Fatal(err)
	}
	if err := actor_register(alice, "g1", "fediverse", "example.com", "alice_books"); err != nil {
		t.Fatal(err)
	}
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('g1', 'fediverse', 'Books', '!alice_books@example.com', '{\"hosted\":true,\"handle\":\"alice_books\",\"domain\":\"example.com\",\"kind\":\"group\"}', 1, 1)")
	public := json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}})
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o1', 'f1', 'feeds', 'Note', ?, 900)", public)
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('p1', 'g1', 'forums', 'Note', ?, 900)", public)
	browser := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com"+path, nil)
		r.Header.Set("Accept", "text/html,application/xhtml+xml,*/*;q=0.8")
		return activitypub_request(t, r)
	}

	for _, path := range []string{"/~f1", "/@alice", "/~f1/o1"} {
		if w := browser(path); w.Code != http.StatusFound || w.Header().Get("Location") != "/people/fp-alice1" {
			t.Fatalf("CONTROL: %s for a browser: %d %s, want the person's profile, which the people app answers on the domain", path, w.Code, w.Header().Get("Location"))
		}
	}
	for _, c := range []struct{ path, id string }{{"/~g1", "https://example.com/~g1"}, {"/~g1/p1", "https://example.com/~g1/p1"}} {
		w := browser(c.path)
		document := map[string]any{}
		json.Unmarshal(w.Body.Bytes(), &document)
		if w.Code != http.StatusOK || w.Header().Get("Location") != "" || document["id"] != c.id {
			t.Errorf("THE POINT: %s for a browser: %d %s %.200s, want the document, never the profile of the person who runs the community", c.path, w.Code, w.Header().Get("Location"), w.Body.String())
		}
	}
	if w := browser("/@alice_books"); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/~g1" {
		t.Errorf("THE POINT: /@alice_books for a browser: %d %s, want the community's id", w.Code, w.Header().Get("Location"))
	}

	db.exec("update accounts set data='{\"hosted\":true,\"handle\":\"alice_books\",\"domain\":\"example.com\",\"kind\":\"group\",\"page\":\"https://example.com/forums/books\"}' where id='g1'")
	for _, path := range []string{"/~g1", "/@alice_books"} {
		if w := browser(path); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/forums/books" {
			t.Errorf("%s for a browser with the community's page set: %d %s, want its page", path, w.Code, w.Header().Get("Location"))
		}
	}
}

// TestActivityPubActorUpdate: a hosted account's changed document goes to its
// followers' servers as an Update, once to each server and once for a run of
// edits, when its name, its automated mark or its aliases change, when the
// person shows another account on their profile, when its key is replaced and
// when the person's own profile changes; a change the document does not show
// sends nothing.
func TestActivityPubActorUpdate(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', 'https://remote.example/inbox', 1)")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/carol', 'https://remote.example/u/carol/inbox', 'https://remote.example/inbox', 1)")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://other.example/u/dan', 'https://other.example/u/dan/inbox', '', 1)")
	networks := db_open("db/networks.db")
	saved := account_change_delay
	account_change_delay = 20 * time.Millisecond
	t.Cleanup(func() { account_change_delay = saved })
	// The documents queued since the last look, by inbox; the queue is then
	// emptied.
	sent := func(accounts ...string) map[string]map[string]any {
		account := "f1"
		if len(accounts) > 0 {
			account = accounts[0]
		}
		time.Sleep(200 * time.Millisecond)
		rows, _ := networks.rows("select inbox, body from deliveries where account=?", account)
		networks.exec("delete from deliveries")
		out := map[string]map[string]any{}
		for _, row := range rows {
			var activity map[string]any
			json.Unmarshal([]byte(row_string(row, "body")), &activity)
			if _, twice := out[row_string(row, "inbox")]; twice {
				t.Errorf("THE POINT: %s sent the Update twice", row_string(row, "inbox"))
			}
			out[row_string(row, "inbox")] = activity
		}
		return out
	}
	expect := func(why string, got map[string]map[string]any) map[string]any {
		t.Helper()
		if len(got) != 2 || got["https://remote.example/inbox"] == nil || got["https://other.example/u/dan/inbox"] == nil {
			t.Fatalf("THE POINT: %s: Update sent to %v, want each server once", why, got)
		}
		activity := got["https://remote.example/inbox"]
		document, _ := activity["object"].(map[string]any)
		if activity["type"] != "Update" || activity["actor"] != "https://example.com/~f1" || document["id"] != "https://example.com/~f1" {
			t.Fatalf("%s: activity = %v", why, activity)
		}
		if _, set := document["@context"]; set {
			t.Errorf("%s: the document carries its own @context inside the activity", why)
		}
		return document
	}

	app := create_external_app("app4")
	permission_grant(alice, app.id, "accounts/write")
	permission_grant(alice, app.id, "accounts/read")
	thread := create_test_thread(alice, app)
	update := func(id string, key string, value sl.Value) {
		t.Helper()
		if _, err := sl.Call(thread, sl.NewBuiltin("mochi.account.update", api_account_update), sl.Tuple{sl.String(id)}, []sl.Tuple{{sl.String(key), value}}); err != nil {
			t.Fatal(err)
		}
	}

	// A run of edits goes out once, as the document then stands.
	update("f1", "label", sl.String("Alice Liddell"))
	update("f1", "automated", sl.True)
	document := expect("renamed and marked automated", sent())
	if document["name"] != "Alice Liddell" || document["type"] != "Service" {
		t.Errorf("THE POINT: the Update carries the document as it stands: %v", document)
	}

	// The name alone.
	update("f1", "label", sl.String("Alice"))
	if document := expect("renamed", sent()); document["name"] != "Alice" {
		t.Errorf("renamed: %v", document["name"])
	}

	// The automated mark alone, back to a person.
	update("f1", "automated", sl.False)
	if document := expect("marked a person", sent()); document["type"] != "Person" {
		t.Errorf("marked a person: %v", document["type"])
	}

	// A change the document does not show sends nothing.
	update("f1", "enabled", sl.True)
	if got := sent(); len(got) != 0 {
		t.Errorf("an unseen change sent %v", got)
	}

	// Showing another account on the profile changes the links f1 carries.
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'mastodon', '', '@alice@mastodon.example', '{\"url\":\"https://mastodon.example/@alice\"}', 1, 1)")
	update("m1", "profile", sl.True)
	expect("another account shown on the profile", sent())

	// The aliases a move from elsewhere needs.
	update("f1", "aliases", sl.NewList(nil))
	expect("aliases set", sent())

	// A new key, which the followers' servers learn from the document.
	if _, err := sl.Call(thread, sl.NewBuiltin("mochi.account.key.replace", api_account_key_replace), sl.Tuple{sl.String("f1")}, nil); err != nil {
		t.Fatal(err)
	}
	document = expect("key replaced", sent())
	key, _ := document["publicKey"].(map[string]any)
	if key["publicKeyPem"] != keypair_get(alice, "f1", key_signing).Public {
		t.Error("THE POINT: the Update carries the new key")
	}

	// The person's own profile, which the people app reports.
	if _, err := sl.Call(thread, sl.NewBuiltin("mochi.account.refresh", api_account_refresh), nil, nil); err != nil {
		t.Fatal(err)
	}
	expect("the person's profile changed", sent())

	// A community's document, its description changed.
	actor_register(alice, "g1", "fediverse", "example.com", "books")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('g1', 'fediverse', 'Books', '!books@example.com', '{\"hosted\":true,\"handle\":\"books\",\"domain\":\"example.com\",\"kind\":\"group\"}', 1, 1)")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('g1', 'https://other.example/u/dan', 'https://other.example/u/dan/inbox', '', 1)")
	update("g1", "summary", sl.String("Books and reading"))
	if got := sent("g1"); len(got) != 1 || got["https://other.example/u/dan/inbox"]["type"] != "Update" {
		t.Errorf("THE POINT: a community's changed description goes to its followers: %v", got)
	}

	// With no followers there is nowhere to send it.
	db.exec("delete from followers")
	update("f1", "label", sl.String("Alice L"))
	if got := sent(); len(got) != 0 {
		t.Errorf("an account with no followers sent %v", got)
	}
}

// TestActivityPubSeenPerAccount: an activity reaching the server through two
// accounts' inboxes - as one sent to a person and to a follower on another of
// the server's domains does - is given to both; a replay to either is dropped.
func TestActivityPubSeenPerAccount(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f2', 'fediverse', '', '@second@example.com', '{\"hosted\":true,\"handle\":\"second\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(alice, "f2", "fediverse"); err != nil {
		t.Fatal(err)
	}
	actor_register(alice, "f2", "fediverse", "example.com", "second")
	create := map[string]any{"@context": activitystreams, "id": bob.id + "/notes/1/activity", "type": "Create", "actor": bob.id,
		"object": map[string]any{"id": bob.id + "/notes/1", "type": "Note", "attributedTo": bob.id, "content": "<p>Hello</p>"}}
	queued := func(account string) int64 {
		n, _ := networks_database().row("select count(*) as n from inbound where account=?", account)
		return row_int(n, "n")
	}
	for _, path := range []string{"/~f1/inbox", "/~f2/inbox", "/~f1/inbox"} {
		if w := signed_post(t, bob, path, create, nil); w.Code != http.StatusAccepted {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
	if queued("f1") != 1 || queued("f2") != 1 {
		t.Errorf("queued f1 %d, f2 %d; want the activity once for each", queued("f1"), queued("f2"))
	}
}

// TestActivityPubFollow: a signed Follow records the follower with their inbox
// and shared inbox and queues an Accept to them; the same activity again is
// dropped; an Undo forgets them; a Follow of someone else is ignored.
func TestActivityPubFollow(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")

	w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/1"), nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("follow: %d %s", w.Code, w.Body.String())
	}
	row, _ := db.row("select actor, inbox, shared from followers where account='f1'")
	if row == nil || row["actor"] != bob.id || row["inbox"] != bob.inbox || row["shared"] != "https://remote.example/inbox" {
		t.Fatalf("followers row = %v", row)
	}
	rows := delivery_rows(t)
	if len(rows) != 1 || rows[0]["inbox"] != bob.inbox {
		t.Fatalf("deliveries = %v, want the Accept to bob's inbox", rows)
	}
	_, accept := delivery_body(t)
	object, _ := accept["object"].(map[string]any)
	if accept["type"] != "Accept" || accept["actor"] != "https://example.com/~f1" || object["type"] != "Follow" || object["id"] != "https://remote.example/follows/1" || object["actor"] != bob.id || object["object"] != "https://example.com/~f1" {
		t.Errorf("Accept = %v", accept)
	}

	// A replay is taken and dropped: no second Accept.
	w = signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/1"), nil)
	if w.Code != http.StatusAccepted || len(delivery_rows(t)) != 1 {
		t.Errorf("replay: %d, %d deliveries", w.Code, len(delivery_rows(t)))
	}

	// A Follow of some other actor is nothing to this one.
	other := follow_activity(bob, "https://remote.example/follows/2")
	other["object"] = "https://example.com/~b1"
	signed_post(t, bob, "/~f1/inbox", other, nil)
	if n, _ := db.row("select count(*) as n from followers where account='f1'"); row_int(n, "n") != 1 {
		t.Errorf("a Follow of another actor recorded a follower")
	}

	// Undo of the Follow forgets the follower.
	undo := map[string]any{"@context": activitystreams, "id": "https://remote.example/follows/1/undo", "type": "Undo", "actor": bob.id,
		"object": map[string]any{"id": "https://remote.example/follows/1", "type": "Follow", "actor": bob.id, "object": "https://example.com/~f1"}}
	w = signed_post(t, bob, "/~f1/inbox", undo, nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("undo: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("follower kept after Undo")
	}
	// The Follow was handed to the apps once it was accepted, for a
	// notification; the replay, the Follow of another actor and the Undo were
	// not.
	queued, _ := networks_database().rows("select type from inbound")
	if len(queued) != 1 || queued[0]["type"] != "Follow" {
		t.Errorf("queued for the apps: %v, want the one Follow", queued)
	}

	// The shared inbox finds the account from the Follow's object.
	w = signed_post(t, bob, "/~/inbox", follow_activity(bob, "https://remote.example/follows/3"), nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("shared inbox: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Error("the shared inbox did not record the follower")
	}
}

// TestActivityPubFollowAfterRefusedLookup: bob's server gives his document to
// signed requests only, as GoToSocial does, and a lookup it refused has made
// him from WebFinger alone, with no inbox. His signed Follow is put off while
// his server will not give his document even signed, as GoToSocial will not
// while it is still reading the account's own, and is then recorded with his
// inbox and answered there.
func TestActivityPubFollowAfterRefusedLookup(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	answer := resolve_fetch
	withheld := false
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, "https://remote.example/.well-known/webfinger?") {
			return []byte(`{"subject":"acct:bob@remote.example","links":[{"rel":"self","type":"application/activity+json","href":"` + bob.id + `"}]}`), nil
		}
		if address == bob.id {
			request, _ := http.NewRequestWithContext(ctx, "GET", address, nil)
			if sign := resolve_signed_by(ctx); sign != nil {
				sign(request)
			}
			if withheld || request.Header.Get("Signature") == "" {
				return nil, &resolve_refusal{Status: 401}
			}
		}
		return answer(ctx, address, accept)
	}
	if r, err := author_resolve(context.Background(), bob.id); err != nil || r.Inbox != "" {
		t.Fatalf("an unsigned lookup of bob = %+v, %v, want him from WebFinger alone", r, err)
	}
	// His key is kept from before, read from his own document, so the
	// signature is checked.
	signature_keys[bob.key_id] = signature_key_entry{public: bob.public, owner: bob.id, claimed: bob.id, expires: time.Now().Add(time.Hour)}
	db := db_user(alice, "user")

	withheld = true
	w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/1"), nil)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a Follow whose sender's document is withheld even signed answered %d, want 503 with Retry-After for it to be sent again", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("a follower was recorded without their document")
	}

	// His server sends it again after the Retry-After, by when the refused
	// signed lookup no longer stands.
	withheld = false
	entry := resolve_cache[bob.id]
	entry.signed = entry.signed.Add(-2 * resolve_cache_transient)
	resolve_cache[bob.id] = entry
	w = signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/1"), nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("follow sent again: %d %s", w.Code, w.Body.String())
	}
	row, _ := db.row("select inbox from followers where account='f1' and actor=?", bob.id)
	if row == nil || row["inbox"] != bob.inbox {
		t.Fatalf("THE POINT: bob's signed Follow after a refused lookup of him: followers row = %v, want his inbox", row)
	}
	if rows := delivery_rows(t); len(rows) != 1 || rows[0]["inbox"] != bob.inbox {
		t.Errorf("deliveries = %v, want the Accept to bob's inbox", rows)
	}
}

// TestActivityPubKeyDocumentOwner: carol signs with a key whose URL is not
// her actor's, as GoToSocial publishes keys, so the inbox checks the owner the
// key's document names, and that her own document lists the key. The owner is
// taken from the document the key was read from, which is read once, and an
// owner that cannot be read for now,
// this server's budget of requests to her server spent, is put off for her
// server to send again rather than refused as not hers.
func TestActivityPubKeyDocumentOwner(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	carol := &remote_person{id: "https://remote.example/users/carol", key_id: "https://remote.example/users/carol/main-key", inbox: "https://remote.example/users/carol/inbox", public: bob.public, private: bob.private}
	answer := resolve_fetch
	reads := 0
	var refusal error
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		switch address {
		case carol.key_id:
			reads++
			if refusal != nil {
				return nil, refusal
			}
			return []byte(`{"id":"` + carol.key_id + `","owner":"` + carol.id + `","publicKeyPem":` + json_encode(carol.public) + `}`), nil
		case carol.id:
			return []byte(`{"id":"` + carol.id + `","type":"Person","preferredUsername":"carol","inbox":"` + carol.inbox + `","publicKey":{"id":"` + carol.key_id + `","owner":"` + carol.id + `","publicKeyPem":` + json_encode(carol.public) + `}}`), nil
		}
		return answer(ctx, address, accept)
	}
	follow := func(id string) map[string]any {
		return map[string]any{"@context": activitystreams, "id": id, "type": "Follow", "actor": carol.id, "object": "https://example.com/~f1"}
	}

	if w := signed_post(t, carol, "/~f1/inbox", follow("https://remote.example/follows/c1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("follow: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", carol.id); !found {
		t.Fatal("carol's Follow recorded no follower")
	}
	if reads != 1 {
		t.Errorf("THE POINT: carol's key document was read %d times for one Follow, want once, for the key and its owner", reads)
	}

	// A key kept without its owner, the owner's document then refused by
	// this server's own limiter.
	signature_keys = map[string]signature_key_entry{carol.key_id: {public: carol.public, expires: time.Now().Add(time.Hour)}}
	refusal = &RateLimitError{Retry: 30}
	w := signed_post(t, carol, "/~f1/inbox", follow("https://remote.example/follows/c2"), nil)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "30" {
		t.Errorf("THE POINT: an owner that could not be read for now answered %d (Retry-After %q), want 429 for the activity to be sent again", w.Code, w.Header().Get("Retry-After"))
	}
	// A key document that names no owner is no key of hers.
	refusal = nil
	signature_keys = map[string]signature_key_entry{}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == carol.key_id {
			return []byte(`{"id":"` + carol.key_id + `","publicKeyPem":` + json_encode(carol.public) + `}`), nil
		}
		return saved(ctx, address, accept)
	}
	if w := signed_post(t, carol, "/~f1/inbox", follow("https://remote.example/follows/c3"), nil); w.Code != http.StatusUnauthorized {
		t.Errorf("a key whose document names no owner answered %d, want 401", w.Code)
	}
}

// TestActivityPubInboxMessageSignature: a Follow signed in the RFC 9421 form,
// as WordPress signs it, is taken by the inbox though it arrives over plain
// http from a proxy that ended TLS, and the same signature over another body is
// refused.
func TestActivityPubInboxMessageSignature(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	post := func(body []byte, signed []byte) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("POST", "http://example.com/~f1/inbox", bytes.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		digest := sha256.Sum256(signed)
		r.Header.Set("Content-Digest", "sha-256=:"+base64.StdEncoding.EncodeToString(digest[:])+":")
		components := [][2]string{{"@method", "POST"}, {"@target-uri", "https://example.com/~f1/inbox"}, {"@authority", "example.com"}, {"content-digest", r.Header.Get("Content-Digest")}}
		signature_message_test_sign(r, "sig1", components, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, time.Now().Unix(), bob.key_id), func(base []byte) []byte {
			signature, err := key_sign_rsa(bob.private, base)
			if err != nil {
				t.Fatal(err)
			}
			return signature
		})
		return activitypub_request(t, r)
	}
	body := []byte(json_encode(follow_activity(bob, "https://remote.example/follows/1")))
	other := []byte(json_encode(follow_activity(bob, "https://remote.example/follows/2")))

	if w := post(other, body); w.Code != http.StatusUnauthorized {
		t.Errorf("a body the signed digest does not match: %d, want 401", w.Code)
	}
	if w := post(body, body); w.Code != http.StatusAccepted {
		t.Fatalf("an RFC 9421 signed Follow: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Error("the RFC 9421 signed Follow should record bob as a follower")
	}
}

// TestActivityPubInboxRefusals: an unsigned request, a tampered body, a key
// from another host, a body too large or malformed, and an actor that is not a
// fediverse id are refused; a blocked host is taken and dropped.
func TestActivityPubInboxRefusals(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	before := len(delivery_rows(t))

	r := httptest.NewRequest("POST", "https://example.com/~f1/inbox", bytes.NewReader([]byte(json_encode(follow_activity(bob, "https://remote.example/follows/u1")))))
	if w := activitypub_request(t, r); w.Code != http.StatusUnauthorized {
		t.Errorf("unsigned: %d", w.Code)
	}

	body := []byte(json_encode(follow_activity(bob, "https://remote.example/follows/u2")))
	r = httptest.NewRequest("POST", "https://example.com/~f1/inbox", bytes.NewReader(append(body, ' ')))
	signature_sign(r, bob.key_id, bob.private, body)
	if w := activitypub_request(t, r); w.Code != http.StatusUnauthorized {
		t.Errorf("tampered body: %d", w.Code)
	}

	// Bob's key signing an activity claimed by someone on another host.
	claimed := follow_activity(bob, "https://remote.example/follows/u3")
	claimed["actor"] = "https://other.example/u/mallory"
	if w := signed_post(t, bob, "/~f1/inbox", claimed, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("key of another host: %d", w.Code)
	}

	if w := signed_post(t, bob, "/~f1/inbox", nil, []byte("not json")); w.Code != http.StatusBadRequest {
		t.Errorf("malformed: %d", w.Code)
	}
	bad := follow_activity(bob, "https://remote.example/follows/u4")
	bad["actor"] = "not an id"
	if w := signed_post(t, bob, "/~f1/inbox", bad, nil); w.Code != http.StatusBadRequest {
		t.Errorf("actor not an id: %d", w.Code)
	}
	huge := follow_activity(bob, "https://remote.example/follows/u5")
	huge["content"] = strings.Repeat("x", activitypub_body_maximum)
	if w := signed_post(t, bob, "/~f1/inbox", huge, nil); w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized: %d", w.Code)
	}

	block_add(db, "remote.example")
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/u6"), nil); w.Code != http.StatusAccepted {
		t.Errorf("blocked host: %d, want a silent 202", w.Code)
	}
	block_remove(db, "remote.example")

	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("a refused Follow recorded a follower")
	}
	if len(delivery_rows(t)) != before {
		t.Error("a refused Follow queued a delivery")
	}

	// A deleted actor nobody here knows is taken without a fetch.
	fetches := 0
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		fetches++
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	gone := map[string]any{"@context": activitystreams, "id": "https://gone.example/u/x#delete", "type": "Delete", "actor": "https://gone.example/u/x", "object": "https://gone.example/u/x"}
	r = httptest.NewRequest("POST", "https://example.com/~f1/inbox", bytes.NewReader([]byte(json_encode(gone))))
	if w := activitypub_request(t, r); w.Code != http.StatusAccepted || fetches != 0 {
		t.Errorf("delete of an unknown actor: %d after %d fetches", w.Code, fetches)
	}
}

// TestActivityPubKeyUnavailable: a sender's key that cannot be read for now -
// this server's own limit on requests to its host, which a burst of new
// people from one large server reaches, or the host failing - is answered as
// a request to send again later, which senders retry where they drop a 401,
// and the failure is kept a minute as the same answer; so is a Follow whose
// follower cannot be read, rather than a 202 that took nothing; a key that
// is not there is refused, and kept an hour.
func TestActivityPubKeyUnavailable(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	saved := resolve_fetch
	var failure error
	fetches := 0
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if failure != nil && address == bob.id {
			fetches++
			return nil, failure
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	failure = &RateLimitError{Retry: 30}
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/k1"), nil); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "30" {
		t.Errorf("THE POINT: refused by the limit, answered %d with Retry-After %q, want 429 and 30", w.Code, w.Header().Get("Retry-After"))
	}
	failure = &resolve_refusal{Status: 503}
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/k2"), nil); w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "60" {
		t.Errorf("THE POINT: the host failing, answered %d with Retry-After %q, want 503 and 60", w.Code, w.Header().Get("Retry-After"))
	}
	before := fetches
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/k3"), nil); w.Code != http.StatusServiceUnavailable || fetches != before {
		t.Errorf("THE POINT: kept, the failure answered %d after %d more fetches, want 503 from the cache", w.Code, fetches-before)
	}
	signature_keys_lock.Lock()
	entry := signature_keys[bob.key_id]
	signature_keys_lock.Unlock()
	if kept := time.Until(entry.expires); kept > resolve_cache_transient {
		t.Errorf("THE POINT: the failure is kept %v, want at most %v", kept, resolve_cache_transient)
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1'"); found {
		t.Error("a Follow whose key was not read recorded a follower")
	}
	// Another actor of the failing host, from the same address, waits the
	// minute out unfetched - fetched, frank has no document here and would be
	// refused - and is asked to send again.
	frank_public, frank_private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	frank := &remote_person{id: "https://remote.example/u/frank", key_id: "https://remote.example/u/frank#main-key", inbox: "https://remote.example/u/frank/inbox", public: frank_public, private: frank_private}
	if w := signed_post(t, frank, "/~f1/inbox", follow_activity(frank, "https://remote.example/follows/f1"), nil); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: another actor of the failing host, answered %d with Retry-After %q, want 429 to send again", w.Code, w.Header().Get("Retry-After"))
	}

	// The host back and the minute past, the Follow sent again is taken.
	failure = nil
	signature_keys_lock.Lock()
	entry.expires = time.Now().Add(-time.Second)
	signature_keys[bob.key_id] = entry
	signature_hosts = map[string]signature_host_entry{}
	signature_keys_lock.Unlock()
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/k3"), nil); w.Code != http.StatusAccepted {
		t.Errorf("sent again: %d", w.Code)
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Error("the Follow sent again recorded no follower")
	}

	// A Follow whose key is held but whose follower cannot be read for now
	// is answered as one to send again, and taken when it is.
	dave_public, dave_private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	dave := &remote_person{id: "https://remote.example/u/dave", key_id: "https://remote.example/u/dave#main-key", inbox: "https://remote.example/u/dave/inbox", public: dave_public, private: dave_private}
	signature_keys_lock.Lock()
	signature_keys[dave.key_id] = signature_key_entry{public: dave.public, expires: time.Now().Add(time.Hour)}
	signature_keys_lock.Unlock()
	reads := 0
	limited := true
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == dave.id {
			reads++
			if limited {
				return nil, &RateLimitError{Retry: 20}
			}
			return []byte(`{"id":"` + dave.id + `","type":"Person","preferredUsername":"dave","inbox":"` + dave.inbox + `","publicKey":{"id":"` + dave.key_id + `","owner":"` + dave.id + `","publicKeyPem":` + json_encode(dave.public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	if w := signed_post(t, dave, "/~f1/inbox", follow_activity(dave, "https://remote.example/follows/d1"), nil); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "20" || reads == 0 {
		t.Errorf("THE POINT: a follower not read for now, answered %d with Retry-After %q after %d reads, want 429 and 20", w.Code, w.Header().Get("Retry-After"), reads)
	}
	limited = false
	if w := signed_post(t, dave, "/~f1/inbox", follow_activity(dave, "https://remote.example/follows/d1"), nil); w.Code != http.StatusAccepted {
		t.Errorf("sent again: %d", w.Code)
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", dave.id); !found {
		t.Error("THE POINT: the Follow sent again, the same id, was not taken: it was kept as seen")
	}

	// A key that is not there is a refusal, kept an hour.
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	carol := &remote_person{id: "https://remote.example/u/carol", key_id: "https://remote.example/u/carol#main-key", inbox: "https://remote.example/u/carol/inbox", public: public, private: private}
	if w := signed_post(t, carol, "/~f1/inbox", follow_activity(carol, "https://remote.example/follows/c1"), nil); w.Code != http.StatusUnauthorized {
		t.Errorf("a key not there: %d, want 401", w.Code)
	}
	signature_keys_lock.Lock()
	missing := signature_keys[carol.key_id]
	signature_keys_lock.Unlock()
	if kept := time.Until(missing.expires); kept < resolve_cache_failure-time.Minute {
		t.Errorf("a key not there is kept %v, want %v", kept, resolve_cache_failure)
	}

	// From the address whose lookup found no key - the host's own server,
	// delivering for an account gone - the next actor's Follow is taken.
	public, private, err = key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	erin := &remote_person{id: "https://remote.example/u/erin", key_id: "https://remote.example/u/erin#main-key", inbox: "https://remote.example/u/erin/inbox", public: public, private: private}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == erin.id {
			return []byte(`{"id":"` + erin.id + `","type":"Person","preferredUsername":"erin","inbox":"` + erin.inbox + `","publicKey":{"id":"` + erin.key_id + `","owner":"` + erin.id + `","publicKeyPem":` + json_encode(erin.public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	if w := signed_post(t, erin, "/~f1/inbox", follow_activity(erin, "https://remote.example/follows/e1"), nil); w.Code != http.StatusAccepted {
		t.Errorf("THE POINT: the next actor's Follow after a key not there: %d, want 202", w.Code)
	}
}

// TestActivityPubSenderBurst: a large server's burst of new people, each
// read once from the server's own address, is held by the host's budget
// alone, however many come past a stranger's share; forgeries that ask the
// host nothing spend nothing of it; a sender at one address whose requests
// ask the host and do not verify is held back from the host once they have
// asked their share of times, the next new person they name answered as one
// to send again.
func TestActivityPubSenderBurst(t *testing.T) {
	// The people's server is a real one, read through the limiters as any
	// other server is, not the stand-in fetch the environment installs.
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved := resolve_fetch
	people := map[string]*remote_person{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := people[r.URL.Path]
		if p == nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + p.id + `","type":"Person","preferredUsername":"` + strings.TrimPrefix(r.URL.Path, "/u/") + `","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}}`))
	}))
	t.Cleanup(server.Close)
	person := func(name string) *remote_person {
		t.Helper()
		public, private, err := key_generate(key_rsa)
		if err != nil {
			t.Fatal(err)
		}
		id := server.URL + "/u/" + name
		p := &remote_person{id: id, key_id: id + "#main-key", inbox: id + "/inbox", public: public, private: private}
		people["/u/"+name] = p
		return p
	}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	quiet := func() {
		signature_keys_lock.Lock()
		signature_hosts = map[string]signature_host_entry{}
		signature_keys_lock.Unlock()
	}

	burst := network_share + 3
	var first *remote_person
	for i := range burst {
		p := person(fmt.Sprintf("new%d", i))
		if first == nil {
			first = p
		}
		if w := signed_post(t, p, "/~f1/inbox", follow_activity(p, fmt.Sprintf("%s/follows/new%d", server.URL, i)), nil); w.Code != http.StatusAccepted {
			t.Fatalf("THE POINT: new person %d of %d from the server's own address: %d, want taken", i+1, burst, w.Code)
		}
	}

	// Forgeries of a key held, from the same address, each refused: past the
	// one re-read of the key, they ask the host nothing, so they spend
	// nothing of the share. The memory of the re-read is let pass, so only
	// the share could hold the address back.
	forger := *first
	forger.private = activitypub_server_private()
	for i := range network_unverified.limit + 3 {
		if w := signed_post(t, &forger, "/~f1/inbox", follow_activity(&forger, fmt.Sprintf("%s/follows/forged%d", server.URL, i)), nil); w.Code != http.StatusUnauthorized {
			t.Fatalf("forgery %d: %d, want refused", i, w.Code)
		}
		quiet()
	}
	after := person("after")
	if w := signed_post(t, after, "/~f1/inbox", follow_activity(after, server.URL+"/follows/after"), nil); w.Code != http.StatusAccepted {
		t.Errorf("THE POINT: a new person after forgeries that asked the host nothing: %d, want taken", w.Code)
	}

	// In a minute of their own, forgeries naming people the host does not
	// have, each asking it once.
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: network_unverified.limit, window: network_unverified.window}
	for i := range network_unverified.limit {
		ghost := &remote_person{id: fmt.Sprintf("%s/u/ghost%d", server.URL, i), private: first.private}
		ghost.key_id = ghost.id + "#main-key"
		if w := signed_post(t, ghost, "/~f1/inbox", follow_activity(ghost, fmt.Sprintf("%s/follows/ghost%d", server.URL, i)), nil); w.Code != http.StatusUnauthorized {
			t.Fatalf("ghost %d: %d, want refused", i, w.Code)
		}
	}
	late := person("late")
	if w := signed_post(t, late, "/~f1/inbox", follow_activity(late, server.URL+"/follows/late"), nil); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a new person named from an address that asked its share of times unverified: %d with Retry-After %q, want 429", w.Code, w.Header().Get("Retry-After"))
	}
}

// TestActivityPubSenderConcurrent: requests from one address that all ask the
// host at once ask it no more than the address's share between them, each
// taking its unit before it asks; the rest are answered as ones to send
// again.
func TestActivityPubSenderConcurrent(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved := resolve_fetch
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		time.Sleep(300 * time.Millisecond)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	_, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	sent := 25
	codes := make([]int, sent)
	var wait sync.WaitGroup
	started := time.Now()
	for i := range sent {
		ghost := &remote_person{id: fmt.Sprintf("%s/u/ghost%d", server.URL, i), private: private}
		ghost.key_id = ghost.id + "#main-key"
		body := []byte(json_encode(follow_activity(ghost, fmt.Sprintf("%s/follows/%d", server.URL, i))))
		r := httptest.NewRequest("POST", "https://example.com/~f1/inbox", bytes.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		if err := signature_sign(r, ghost.key_id, ghost.private, body); err != nil {
			t.Fatal(err)
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = r
			activitypub_route(c)
			c.Writer.WriteHeaderNow()
			codes[i] = w.Code
		}()
	}
	wait.Wait()
	if got := int(asked.Load()); got > network_unverified.limit {
		t.Errorf("THE POINT: %d requests from one address at once asked the host %d times, past its share of %d", sent, got, network_unverified.limit)
	}
	deferred := 0
	for _, code := range codes {
		if code == http.StatusTooManyRequests {
			deferred++
		}
	}
	if deferred < sent-network_unverified.limit {
		t.Errorf("%d of %d answered as ones to send again (%v)", deferred, sent, codes)
	}
	if took := time.Since(started); took >= network_share_wait {
		t.Errorf("THE POINT: the requests past the share were answered after %v, want as soon as those asking had ended unverified", took)
	}
}

// TestActivityPubSenderBurstAtOnce: a large server delivering a burst of new
// people at once, from its one address, has every Follow taken: each request
// past the address's share while the others are under way waits for one of
// them to verify rather than being answered as one to send again, so the
// share holds back only what does not verify.
func TestActivityPubSenderBurstAtOnce(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved, saved_unverified := resolve_fetch, network_unverified
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	t.Cleanup(func() { network_unverified = saved_unverified })
	var lock sync.Mutex
	people := map[string]*remote_person{}
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		time.Sleep(50 * time.Millisecond)
		lock.Lock()
		p := people[r.URL.Path]
		lock.Unlock()
		if p == nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + p.id + `","type":"Person","preferredUsername":"` + strings.TrimPrefix(r.URL.Path, "/u/") + `","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}}`))
	}))
	t.Cleanup(server.Close)
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	sent := 10
	codes := make([]int, sent)
	requests := make([]*http.Request, sent)
	for i := range sent {
		public, private, err := key_generate(key_rsa)
		if err != nil {
			t.Fatal(err)
		}
		id := fmt.Sprintf("%s/u/burst%d", server.URL, i)
		p := &remote_person{id: id, key_id: id + "#main-key", inbox: id + "/inbox", public: public, private: private}
		lock.Lock()
		people[fmt.Sprintf("/u/burst%d", i)] = p
		lock.Unlock()
		body := []byte(json_encode(follow_activity(p, fmt.Sprintf("%s/follows/%d", server.URL, i))))
		r := httptest.NewRequest("POST", "https://example.com/~f1/inbox", bytes.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		if err := signature_sign(r, p.key_id, p.private, body); err != nil {
			t.Fatal(err)
		}
		requests[i] = r
	}
	var wait sync.WaitGroup
	for i, r := range requests {
		wait.Add(1)
		go func() {
			defer wait.Done()
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = r
			activitypub_route(c)
			c.Writer.WriteHeaderNow()
			codes[i] = w.Code
		}()
	}
	wait.Wait()
	for i, code := range codes {
		if code != http.StatusAccepted {
			t.Errorf("THE POINT: new person %d of %d from the server's own address, all at once: %d, want taken (%v)", i+1, sent, code, codes)
			break
		}
	}
	if got := int(asked.Load()); got != sent {
		t.Errorf("the host was asked %d times for %d new people, want once each", got, sent)
	}
}

// activitypub_test_separate serves a person whose key document is not their
// actor's own, as some servers serve it, so confirming the key's owner reads
// the actor's document too: a second request to the host. Fetched through the
// limiters as any other server is, on a share of one unverified request.
func activitypub_test_separate(t *testing.T, real func(context.Context, string, string) ([]byte, error)) (*remote_person, *atomic.Int32) {
	t.Helper()
	saved, saved_unverified := resolve_fetch, network_unverified
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() { network_unverified = saved_unverified })
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var p *remote_person
	asked := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", activitypub_type)
		switch r.URL.Path {
		case "/u/separate/main-key":
			w.Write([]byte(`{"@context":"https://w3id.org/security/v1","id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}`))
		case "/u/separate":
			w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + p.id + `","type":"Person","preferredUsername":"separate","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	id := server.URL + "/u/separate"
	p = &remote_person{id: id, key_id: id + "/main-key", inbox: id + "/inbox", public: public, private: private}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	return p, asked
}

// TestActivityPubSenderVerifiedBeforeOwner: a signature verifying with a key
// the host serves is the host's own doing, so the address's share is given
// back before the key's owner is read from the actor's document, which takes
// nothing of it: on a share of one, an activity from a server whose key
// document is not its actor's is taken.
func TestActivityPubSenderVerifiedBeforeOwner(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, asked := activitypub_test_separate(t, real)
	if w := signed_post(t, p, "/~f1/inbox", follow_activity(p, strings.TrimSuffix(p.id, "/u/separate")+"/follows/separate"), nil); w.Code != http.StatusAccepted {
		t.Errorf("THE POINT: a Follow whose key's owner is read from a second document, on a share of one: %d, want taken", w.Code)
	}
	if got := asked.Load(); got != 2 {
		t.Errorf("CONTROL: the host was asked %d times, want the key's document and the actor's", got)
	}
}

// TestActivityPubSignerVerifiedBeforeOwner: the same for a signed GET: the
// requester whose key's owner is read from a second document is known, on a
// share of one.
func TestActivityPubSignerVerifiedBeforeOwner(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, asked := activitypub_test_separate(t, real)
	r := httptest.NewRequest("GET", "https://example.com/~f1/p1", nil)
	r.Header.Set("Accept", activitypub_type)
	if err := signature_sign(r, p.key_id, p.private, nil); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = r
	if got := activitypub_signer(c); got != p.id {
		t.Errorf("THE POINT: a signed GET whose key's owner is read from a second document, on a share of one: requester %q, want %q", got, p.id)
	}
	if got := asked.Load(); got != 2 {
		t.Errorf("CONTROL: the host was asked %d times, want the key's document and the actor's", got)
	}
}

// activitypub_test_disowned serves a key document naming as its owner a
// person whose own document lists another key, as a document of any shape a
// host serves could be, its key held by a stranger. Fetched through the
// limiters on a share of one unverified request; it answers the person the
// key is offered as, how often their document was read, which takes a
// moment, and the status their document is answered with in its place
// where one is set.
func activitypub_test_disowned(t *testing.T, real func(context.Context, string, string) ([]byte, error)) (*remote_person, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	saved, saved_unverified := resolve_fetch, network_unverified
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() { network_unverified = saved_unverified })
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	own, _, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var p *remote_person
	asked, status := &atomic.Int32{}, &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", activitypub_type)
		switch r.URL.Path {
		case "/u/victim/stray":
			w.Write([]byte(`{"@context":"https://w3id.org/security/v1","id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}`))
		case "/u/victim":
			asked.Add(1)
			time.Sleep(50 * time.Millisecond)
			if code := status.Load(); code != 0 {
				w.WriteHeader(int(code))
				return
			}
			w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + p.id + `","type":"Person","preferredUsername":"victim","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.id + `#main-key","owner":"` + p.id + `","publicKeyPem":` + json_encode(own) + `}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	id := server.URL + "/u/victim"
	p = &remote_person{id: id, key_id: id + "/stray", inbox: id + "/inbox", public: public, private: private}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	return p, asked, status
}

// activitypub_test_signer checks a GET signed with a person's key from an
// address, answering the requester it is taken as.
func activitypub_test_signer(t *testing.T, p *remote_person, address string) string {
	t.Helper()
	r := httptest.NewRequest("GET", "https://example.com/~f1/p1", nil)
	r.Header.Set("Accept", activitypub_type)
	r.RemoteAddr = address + ":4000"
	if err := signature_sign(r, p.key_id, p.private, nil); err != nil {
		t.Error(err)
		return ""
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = r
	return activitypub_signer(c)
}

// TestActivityPubSignerDisowned: a signed GET whose key verifies with a
// document the host serves, but is not the person's it names, leaves what
// reading their document took of the sender's share spent: one address
// signing again and again has the person's document read no more than its
// share allows.
func TestActivityPubSignerDisowned(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, asked, _ := activitypub_test_disowned(t, real)
	for range 6 {
		if got := activitypub_test_signer(t, p, "198.51.100.50"); got != "" {
			t.Fatalf("CONTROL: a signed GET whose key is not the person's was taken as %q", got)
		}
	}
	if got := asked.Load(); got != 1 {
		t.Errorf("THE POINT: six signed GETs from one address with a key that is not the person's had their document read %d times, past the share of one", got)
	}
}

// TestActivityPubSignerDisownedAtOnce: the same for twenty signed GETs at
// once, none of which has seen another's key found nobody's: what each takes
// to read the person's document is held until it is told, so the reads from
// one address are no more than the share allows.
func TestActivityPubSignerDisownedAtOnce(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, asked, _ := activitypub_test_disowned(t, real)
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	var wait sync.WaitGroup
	for range 20 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if got := activitypub_test_signer(t, p, "198.51.100.52"); got != "" {
				t.Errorf("CONTROL: a signed GET whose key is not the person's was taken as %q", got)
			}
		}()
	}
	wait.Wait()
	if got := int(asked.Load()); got > network_unverified.limit {
		t.Errorf("THE POINT: twenty signed GETs at once from one address with a key that is not the person's had their document read %d times, past the share of %d", got, network_unverified.limit)
	}
}

// TestActivityPubSignedOwnKey: of a request's signatures, only reading the
// key that verified has its unit of the sender's share given back once it
// does: another signature naming a key on the host that is not there leaves
// what reading it took spent, where the key that verified then proves
// nobody's.
func TestActivityPubSignedOwnKey(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, _, _ := activitypub_test_disowned(t, real)
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 5, window: 60}
	address := "198.51.100.55"
	r := httptest.NewRequest("GET", "https://example.com/~f1/p1", nil)
	r.Header.Set("Accept", activitypub_type)
	r.RemoteAddr = address + ":4000"
	components := [][2]string{{"@method", "GET"}, {"@target-uri", "https://example.com/~f1/p1"}}
	sign := func(base []byte) []byte {
		signature, err := key_sign_rsa(p.private, base)
		if err != nil {
			t.Fatal(err)
		}
		return signature
	}
	missing := strings.TrimSuffix(p.id, "/u/victim") + "/u/missing#main-key"
	signature_message_test_sign(r, "sig1", components, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, time.Now().Unix(), missing), sign)
	signature_message_test_sign(r, "sig2", components, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, time.Now().Unix(), p.key_id), sign)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = r
	if got := activitypub_signer(c); got != "" {
		t.Fatalf("CONTROL: a GET signed with a key that is not the person's was taken as %q", got)
	}
	network_unverified.lock.Lock()
	spent := 0
	if entry := network_unverified.entries[activitypub_host_of(p.id)+"|"+address]; entry != nil {
		spent = entry.count
	}
	network_unverified.lock.Unlock()
	if spent != 2 {
		t.Errorf("THE POINT: a request whose other signature named a key not there spent %d of its share, want that key's and the owner's reads", spent)
	}
}

// TestActivityPubDisownedDefinite: a key is counted as nobody's only where
// the person's document was read and does not list it, or their server
// answers that there is no such person (404, 410); where it would not say
// (401, 403) or could not for now (503), the key is not counted, though what
// reading it took stays spent.
func TestActivityPubDisownedDefinite(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, _, status := activitypub_test_disowned(t, real)
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 10, window: 60}
	disowns := func(address string) int {
		network_disowns.lock.Lock()
		defer network_disowns.lock.Unlock()
		if entry := network_disowns.entries[activitypub_host_of(p.id)+"|"+address]; entry != nil {
			return entry.count
		}
		return 0
	}
	for i, test := range []struct {
		status int
		want   int
	}{
		{http.StatusServiceUnavailable, 0},
		{http.StatusUnauthorized, 0},
		{http.StatusForbidden, 0},
		{http.StatusNotFound, 1},
		{http.StatusGone, 1},
		{0, 1},
	} {
		address := fmt.Sprintf("198.51.100.%d", 70+i)
		status.Store(int32(test.status))
		activitypub_test_signer(t, p, address)
		if got := disowns(address); got != test.want {
			t.Errorf("THE POINT: a key whose owner's document was answered %d was counted %d times as nobody's, want %d", test.status, got, test.want)
		}
	}
}

// TestActivityPubSenderDisowned: the same for an inbox: activities whose key
// verifies but is not their actor's are refused, and those from one address
// have the actor's document read no more than the share allows, the rest put
// off.
func TestActivityPubSenderDisowned(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	p, asked, _ := activitypub_test_disowned(t, real)
	codes := map[int]int{}
	for i := range 6 {
		body := json_encode(follow_activity(p, fmt.Sprintf("%s/follows/%d", strings.TrimSuffix(p.id, "/u/victim"), i)))
		r := httptest.NewRequest("POST", "https://example.com/~f1/inbox", strings.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		r.RemoteAddr = "198.51.100.51:4000"
		if err := signature_sign(r, p.key_id, p.private, []byte(body)); err != nil {
			t.Fatal(err)
		}
		codes[activitypub_request(t, r).Code]++
	}
	if codes[http.StatusAccepted] != 0 {
		t.Fatalf("CONTROL: activities whose key is not their actor's were taken: %v", codes)
	}
	if got := asked.Load(); got != 1 {
		t.Errorf("THE POINT: six activities from one address with a key that is not their actor's had the actor's document read %d times, past the share of one (%v)", got, codes)
	}
	if codes[http.StatusTooManyRequests] != 5 {
		t.Errorf("THE POINT: the activities past the share were answered %v, want 5 put off", codes)
	}
}

// TestActivityPubDepartedCharged: an unchecked Delete of someone known here,
// as a deleted person sends of themselves, has their server asked whether they
// are gone on the sender's share: unsigned ones from one address ask it no
// more than the share, the rest put off for when it may be asked, and the
// host's budget is left to its own server, whose new follower's Follow is
// taken.
func TestActivityPubDepartedCharged(t *testing.T) {
	real := resolve_fetch
	alice, _ := create_activitypub_test_env(t)
	saved := resolve_fetch
	var lock sync.Mutex
	asked := 0
	people := map[string]*remote_person{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		asked++
		p := people[r.URL.Path]
		lock.Unlock()
		if p == nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + p.id + `","type":"Person","preferredUsername":"new","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}}`))
	}))
	t.Cleanup(server.Close)
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	db := db_user(alice, "user")
	sent := 30
	codes := map[int]int{}
	for i := range sent {
		departed := fmt.Sprintf("%s/u/known%d", server.URL, i)
		db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, '', 1)", departed, departed+"/inbox")
		body := json_encode(map[string]any{"@context": activitystreams, "id": departed + "#delete", "type": "Delete", "actor": departed, "object": departed})
		r := httptest.NewRequest("POST", "https://example.com/~f1/inbox", strings.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		r.RemoteAddr = "198.51.100.7:4000"
		codes[activitypub_request(t, r).Code]++
	}
	if asked > network_unverified.limit {
		t.Errorf("THE POINT: %d unsigned Deletes from one address asked the host %d times, past its share of %d", sent, asked, network_unverified.limit)
	}
	if codes[http.StatusTooManyRequests] != sent-network_unverified.limit {
		t.Errorf("THE POINT: the Deletes that could not be checked for now were answered %v, want %d put off", codes, sent-network_unverified.limit)
	}

	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	id := server.URL + "/u/new"
	p := &remote_person{id: id, key_id: id + "#main-key", inbox: id + "/inbox", public: public, private: private}
	lock.Lock()
	people["/u/new"] = p
	lock.Unlock()
	if w := signed_post(t, p, "/~f1/inbox", follow_activity(p, server.URL+"/follows/new"), nil); w.Code != http.StatusAccepted {
		t.Errorf("THE POINT: the host's own server's new follower after a stranger's Deletes: %d, want taken", w.Code)
	}
}

// TestActivityPubFollowReadsDocumentOnce: a new person's Follow asks their
// server for their actor document once, whether their key is published in
// it, as Mastodon does, or in a document of its own the actor's lists, as
// GoToSocial does: the document read for the key is the person the Follow
// resolves, so a burst of new people from one server costs that server's
// budget one request each, not two.
func TestActivityPubFollowReadsDocumentOnce(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	saved := resolve_fetch
	var lock sync.Mutex
	asked := map[string]int{}
	documents := map[string]string{}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		lock.Lock()
		defer lock.Unlock()
		asked[address]++
		if document, found := documents[address]; found {
			return []byte(document), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch = saved })

	for _, apart := range []bool{false, true} {
		public, private, err := key_generate(key_rsa)
		if err != nil {
			t.Fatal(err)
		}
		id := fmt.Sprintf("https://social.example/u/new%t", apart)
		p := &remote_person{id: id, key_id: id + "#main-key", inbox: id + "/inbox", public: public, private: private}
		if apart {
			p.key_id = id + "/main-key"
			documents[p.key_id] = `{"id":"` + p.key_id + `","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}`
		}
		documents[id] = `{"id":"` + id + `","type":"Person","preferredUsername":"new","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}}`

		if w := signed_post(t, p, "/~f1/inbox", follow_activity(p, id+"/follows/1"), nil); w.Code != http.StatusAccepted {
			t.Fatalf("key apart %t: the Follow: %d, want 202", apart, w.Code)
		}
		row, _ := db_user(alice, "user").row("select inbox from followers where account='f1' and actor=?", id)
		if row_string(row, "inbox") != p.inbox {
			t.Errorf("key apart %t: the follower is recorded with inbox %q, want the document's %q", apart, row_string(row, "inbox"), p.inbox)
		}
		lock.Lock()
		if asked[id] != 1 {
			t.Errorf("THE POINT: key apart %t: the actor document was asked for %d times, want once", apart, asked[id])
		}
		if apart && asked[p.key_id] != 1 {
			t.Errorf("key apart %t: the key's own document was asked for %d times, want once", apart, asked[p.key_id])
		}
		lock.Unlock()
	}
}

// TestRestoreFediverseMove: restored onto another domain while the old server
// still serves the old address with the key the bundle holds, a fediverse
// account takes the same name here, where its user holds it as a handle on
// one domain, under its id and key, names the old address among its own,
// sends its followers' servers a Move signed as the old address, and follows
// again from the new one; with the old server not serving it, or the name
// held on no domain here or on more than one, the account stays behind.
func TestRestoreFediverseMove(t *testing.T) {
	alice := create_delivery_test_env(t)
	key := keypair_get(alice, "f1", key_signing)
	type sent struct{ key, path, body string }
	var lock sync.Mutex
	var received []sent
	box := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, signed, _ := strings.Cut(r.Header.Get("Signature"), `keyId="`)
		signed, _, _ = strings.Cut(signed, `"`)
		lock.Lock()
		received = append(received, sent{signed, r.URL.Path, string(body)})
		lock.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(box.Close)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.URL+"/u/bob/inbox", box.URL+"/inbox")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/carol', ?, 'https://old.example/~f1/follows/1', 5, 1)", box.URL+"/u/carol/inbox")
	// One the server blocked while the restore ran, after it last removed the
	// blocked from what the user brought.
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/dave', ?, 'https://old.example/~f1/follows/2', 5, 1)", box.URL+"/u/dave/inbox")
	networks_database().exec("insert or ignore into blocked (actor, created) values ('https://remote.example/u/dave', 1)")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://blocked.example/u/erin', ?, '', 1)", box.URL+"/u/erin/inbox")
	networks_database().exec("insert or ignore into blocked (actor, created) values ('https://blocked.example/u/erin', 1)")

	// The bundle came from old.example, which served the account; none of
	// her handles came with her, and she holds the name here on one domain.
	data := account_data(account_hosted_get(alice, "f1"))
	data["domain"] = "old.example"
	db.account_set("f1", map[string]any{"data": json_encode(data), "identifier": "@alice@old.example"})
	db.exec("delete from accounts where id='b1'")
	db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
	networks_database().exec("delete from actors")
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == "https://old.example/~f1" {
			return []byte(`{"id":"https://old.example/~f1","type":"Person","preferredUsername":"alice","inbox":"https://old.example/~f1/inbox","publicKey":{"id":"https://old.example/~f1#main-key","owner":"https://old.example/~f1","publicKeyPem":` + json_encode(key.Public) + `}}`), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch = saved })

	// The restore keeps it waiting, as a Bluesky account with no domain to
	// move onto: registered nowhere, its followers kept, nothing sent, and it
	// reads as waiting for a name on a domain its user chooses.
	if err := restore_addresses(alice.UID); err != nil {
		t.Fatal(err)
	}
	restore_hosted(alice)
	row := account_hosted_get(alice, "f1")
	if row == nil || !atproto_restoring(row) || actor_get("f1") != nil {
		t.Fatalf("THE POINT: the account whose handle stayed behind is not kept waiting, registered nowhere: %v", row)
	}
	if present, _ := account_present(alice, row)["restoring"].(map[string]any); present == nil || present["name"] != "alice" || present["domain"] != "" || len(present) != 2 {
		t.Errorf("THE POINT: the waiting account reads as %v, want its name and no domain", present)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); !found {
		t.Error("THE POINT: the waiting account's followers were dropped")
	}
	for delivery_process() > 0 {
	}
	lock.Lock()
	if len(received) != 0 {
		t.Errorf("THE POINT: the waiting account sent %v", received)
	}
	lock.Unlock()

	// Its user moves it onto a name on a domain they choose: none named is
	// refused, nothing moved or reserved.
	thread := atproto_thread(alice)
	if _, err := api_account_update(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}}); !restore_test_refused(err, "errors.invalid_request", http.StatusBadRequest) {
		t.Errorf("THE POINT: a move naming no domain = %v", err)
	}
	if row := account_hosted_get(alice, "f1"); !atproto_restoring(row) || handle_get("example.com", "alice") != nil {
		t.Errorf("THE POINT: the refused move moved the account or reserved a name: %v", row)
	}
	// A domain she runs that the server does not serve, which she may
	// reserve on, is refused: her followers would be sent to an address
	// nothing answers.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('mine.example', 0, 1, 1)")
	db_open("db/domains.db").exec("insert into routes (domain, path, method, target, owner, created, updated) values ('mine.example', '/', 'app', 'feeds', ?, 1, 1)", alice.UID)
	if !handle_domain_allowed(alice, "mine.example") {
		t.Fatal("CONTROL: she may not reserve on the domain she runs")
	}
	if _, err := api_account_update(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("mine.example")}}); !restore_test_refused(err, "errors.domain_unavailable", http.StatusBadRequest) {
		t.Errorf("THE POINT: a move onto a domain not served = %v", err)
	}
	if row := account_hosted_get(alice, "f1"); !atproto_restoring(row) || handle_get("mine.example", "alice") != nil {
		t.Errorf("THE POINT: the move onto a domain not served moved the account or reserved a name: %v", row)
	}
	if _, err := api_account_update(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}}); err != nil {
		t.Fatalf("THE POINT: the move onto a name on the domain chosen = %v", err)
	}
	row = account_hosted_get(alice, "f1")
	if row == nil || atproto_restoring(row) {
		t.Fatalf("THE POINT: the account moved here still reads as waiting: %v", row)
	}
	moved := account_data(row)
	if moved["domain"] != "example.com" || row_string(row, "identifier") != "@alice@example.com" || moved["former"] != "https://old.example/~f1" {
		t.Errorf("THE POINT: the account here = %v as %s", moved, row_string(row, "identifier"))
	}
	if aliases := object_strings(moved["aliases"]); !slices.Contains(aliases, "https://old.example/~f1") {
		t.Errorf("THE POINT: the new address names %v among its own, not the old one", aliases)
	}
	if a := actor_get("f1"); a == nil || a.Domain != "example.com" || a.User != alice.UID {
		t.Errorf("THE POINT: the actor here = %+v", a)
	}
	if h := handle_get("example.com", "alice"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: the name here = %+v", h)
	}
	if kept := keypair_get(alice, "f1", key_signing); kept == nil || kept.Public != key.Public {
		t.Error("THE POINT: the account did not keep its key")
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("the old address's followers are kept, before their servers follow the new one")
	}
	if follow, _ := db.row("select activity, accepted from following where account='f1'"); follow == nil || !strings.HasPrefix(row_string(follow, "activity"), "https://example.com/~f1/follows/") || row_int(follow, "accepted") != 0 {
		t.Errorf("THE POINT: the follow of carol = %v, want one pending from the new address", follow)
	}
	for delivery_process() > 0 {
	}
	lock.Lock()
	defer lock.Unlock()
	var move, follow *sent
	for i := range received {
		var activity map[string]any
		json.Unmarshal([]byte(received[i].body), &activity)
		switch activity["type"] {
		case "Move":
			if activity["actor"] == "https://old.example/~f1" && activity["object"] == "https://old.example/~f1" && activity["target"] == "https://example.com/~f1" {
				move = &received[i]
			}
		case "Follow":
			if activity["actor"] == "https://example.com/~f1" && activity["object"] == "https://remote.example/u/carol" {
				follow = &received[i]
			}
		}
	}
	if move == nil || move.path != "/inbox" || move.key != "https://old.example/~f1#main-key" {
		t.Errorf("THE POINT: the Move to the followers' server = %+v, want one at the shared inbox signed as the old address; received %v", move, received)
	}
	if follow == nil || follow.path != "/u/carol/inbox" || follow.key != "https://example.com/~f1#main-key" {
		t.Errorf("THE POINT: the follow sent again = %+v, want one signed as the new address", follow)
	}
	for _, r := range received {
		if r.path == "/u/dave/inbox" {
			t.Errorf("THE POINT: a person the server blocks was followed again: %s", r.body)
		}
		if r.path == "/u/erin/inbox" {
			t.Errorf("THE POINT: a follower the server blocks was told of the move: %s", r.body)
		}
	}
	if found, _ := db.exists("select 1 from following where actor='https://remote.example/u/dave'"); found {
		t.Error("THE POINT: the restored account still follows a person the server blocks")
	}

	// A Bluesky account that fails to move onto a name shared with the
	// account moved here leaves the name, and the account, alone.
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
	t.Cleanup(refusing.Close)
	saved_plc := bluesky_plc
	bluesky_plc = refusing.URL
	t.Cleanup(func() { bluesky_plc = saved_plc })
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b9', 'bluesky', '', '', ?, 1, 1)", json_encode(map[string]any{"hosted": true, "did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "handle": "alice", "domain": "old.example", "deactivated": true, "restoring": map[string]any{"name": "alice"}}))
	if err := restore_carry(alice, "b9", "example.com", "alice"); err == nil {
		t.Fatal("a Bluesky account with no identity to move was moved")
	}
	if h := handle_get("example.com", "alice"); h == nil || account_hosted_get(alice, "f1") == nil {
		t.Error("THE POINT: the Bluesky account's failure released the name, and the account moved onto it")
	}

	// The old server not serving it, the move is refused as the account's
	// having gone elsewhere, and it waits as it was, the name reserved for
	// the move released again.
	db.exec("delete from accounts")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f2', 'fediverse', '', '@alicia@old.example', '{\"hosted\":true,\"handle\":\"alicia\",\"domain\":\"old.example\"}', 1, 1)")
	if err := keypairs_create(alice, "f2", "fediverse"); err != nil {
		t.Fatal(err)
	}
	if err := restore_addresses(alice.UID); err != nil {
		t.Fatal(err)
	}
	restore_hosted(alice)
	setting_set("handles", "5")
	if _, err := api_account_update(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f2")}, []sl.Tuple{{sl.String("handle"), sl.String("alicia")}, {sl.String("domain"), sl.String("example.com")}}); !restore_test_refused(err, "errors.account_elsewhere", http.StatusConflict) {
		t.Errorf("THE POINT: the move of an account its old server does not serve = %v", err)
	}
	if row := account_hosted_get(alice, "f2"); row == nil || !atproto_restoring(row) || actor_get("f2") != nil || handle_get("example.com", "alicia") != nil {
		t.Errorf("THE POINT: the refused move left the account %v and the name %+v", row, handle_get("example.com", "alicia"))
	}
}

// TestRestoreFediverseMoveSuspended: a user suspended before their restore's
// accounts are settled keeps a restored fediverse account waiting through the
// suspension: the settling waits for the activation, which keeps the account
// waiting for its user, sending nothing, and drops one on a name no one
// holds; the user then moves it, and the Move goes out signed as the old
// address and the Follow as the new one.
func TestRestoreFediverseMoveSuspended(t *testing.T) {
	alice := create_delivery_test_env(t)
	key := keypair_get(alice, "f1", key_signing)
	type sent struct{ key, path, body string }
	var lock sync.Mutex
	var received []sent
	box := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, signed, _ := strings.Cut(r.Header.Get("Signature"), `keyId="`)
		signed, _, _ = strings.Cut(signed, `"`)
		lock.Lock()
		received = append(received, sent{signed, r.URL.Path, string(body)})
		lock.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(box.Close)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.URL+"/u/bob/inbox", box.URL+"/inbox")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/carol', ?, 'https://old.example/~f1/follows/1', 5, 1)", box.URL+"/u/carol/inbox")
	data := account_data(account_hosted_get(alice, "f1"))
	data["domain"] = "old.example"
	db.account_set("f1", map[string]any{"data": json_encode(data), "identifier": "@alice@old.example"})
	db.exec("delete from accounts where id='b1'")
	db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
	// The name she moves it onto, held here.
	db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alice', ?, '', 'handle', 1)", alice.UID)
	networks_database().exec("delete from actors")
	// Brought after it, on a name no one holds here: dropped as it settles.
	restore_test_account(t, alice, "x8", "xmpp", "zed")
	db.exec("update accounts set created=2 where id='x8'")
	// As restore_addresses leaves it, its handle having stayed behind.
	if err := db.account_data_set("f1", map[string]any{"restoring": map[string]any{"name": "alice"}}); err != nil {
		t.Fatal(err)
	}
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == "https://old.example/~f1" {
			return []byte(`{"id":"https://old.example/~f1","type":"Person","preferredUsername":"alice","inbox":"https://old.example/~f1/inbox","publicKey":{"id":"https://old.example/~f1#main-key","owner":"https://old.example/~f1","publicKeyPem":` + json_encode(key.Public) + `}}`), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch = saved })
	count := func() int {
		lock.Lock()
		defer lock.Unlock()
		return len(received)
	}

	// Suspended before the settling, which then waits, dropping and moving
	// nothing, the mark kept.
	user_suspend(alice.UID)
	restore_conclude(alice.UID, nil)
	if !file_exists(restore_mark(alice.UID)) {
		t.Fatal("CONTROL: the settling of a suspended user was taken as done")
	}
	if row := account_hosted_get(alice, "f1"); row == nil || !atproto_restoring(row) || account_hosted_get(alice, "x8") == nil {
		t.Fatalf("CONTROL: the suspended user's accounts were settled: %v", row)
	}

	// The activation settles them, on its own goroutine, done once the
	// restore's directory is gone and the lock it holds is free: the
	// fediverse account stays waiting for its user, nothing of it sent, and
	// the one on a name no one holds goes.
	user_activate(alice.UID)
	directory := filepath.Dir(restore_mark(alice.UID))
	for deadline := time.Now().Add(30 * time.Second); file_exists(directory) && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	unlock := restore_settling(alice.UID)
	unlock()
	if file_exists(restore_mark(alice.UID)) {
		t.Fatal("CONTROL: the restore did not settle on the user's activation")
	}
	if row := account_hosted_get(alice, "f1"); row == nil || !atproto_restoring(row) || actor_get("f1") != nil {
		t.Fatalf("THE POINT: the settling did not keep the account waiting for its user: %v", row)
	}
	if account_hosted_get(alice, "x8") != nil {
		t.Error("CONTROL: the settling kept the account on a name no one holds")
	}
	for delivery_process() > 0 {
	}
	if n := count(); n != 0 {
		t.Errorf("THE POINT: the waiting account sent %d requests", n)
	}

	// Its user moves it onto a handle she holds.
	if err := restore_ask(alice, "f1", "alice", "example.com"); err != nil {
		t.Fatalf("THE POINT: the move onto a handle she holds = %v", err)
	}
	if a := actor_get("f1"); a == nil || a.Domain != "example.com" || a.User != alice.UID || a.Deleted != 0 {
		t.Errorf("CONTROL: the moved account's actor = %+v", a)
	}
	for delivery_process() > 0 {
	}
	if rows := delivery_rows(t); len(rows) != 0 {
		t.Errorf("CONTROL: rows left once the account moved: %v", rows)
	}
	lock.Lock()
	defer lock.Unlock()
	var move, follow *sent
	for i := range received {
		var activity map[string]any
		json.Unmarshal([]byte(received[i].body), &activity)
		switch activity["type"] {
		case "Move":
			if activity["actor"] == "https://old.example/~f1" && activity["target"] == "https://example.com/~f1" {
				move = &received[i]
			}
		case "Follow":
			if activity["actor"] == "https://example.com/~f1" && activity["object"] == "https://remote.example/u/carol" {
				follow = &received[i]
			}
		}
	}
	if move == nil || move.path != "/inbox" || move.key != "https://old.example/~f1#main-key" {
		t.Errorf("THE POINT: the Move to the followers' server once the user was active = %+v; received %v", move, received)
	}
	if follow == nil || follow.path != "/u/carol/inbox" || follow.key != "https://example.com/~f1#main-key" {
		t.Errorf("THE POINT: the follow sent again once the user was active = %+v", follow)
	}
}

// TestRestoreAbandonKeepsWaitingFediverse: giving up a restore's settling
// drops an account of another network the restore brought and did not carry
// over, but a fediverse account waiting for its user to move it here stays,
// as a waiting Bluesky account does; a rebuild of the actors registers
// nothing for it.
func TestRestoreAbandonKeepsWaitingFediverse(t *testing.T) {
	alice := create_delivery_test_env(t)
	db := db_user(alice, "user")
	data := account_data(account_hosted_get(alice, "f1"))
	data["domain"] = "old.example"
	data["restoring"] = map[string]any{"name": "alice"}
	db.account_set("f1", map[string]any{"data": json_encode(data), "identifier": "@alice@old.example"})
	db.exec("delete from accounts where id='b1'")
	networks_database().exec("delete from actors")
	restore_test_account(t, alice, "x8", "xmpp", "zed")
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}
	if !restore_abandon(alice.UID) {
		t.Fatal("CONTROL: the settling was not given up")
	}
	if row := account_hosted_get(alice, "f1"); row == nil || !atproto_restoring(row) {
		t.Errorf("THE POINT: giving up the settling dropped the fediverse account waiting for its user: %v", row)
	}
	if account_hosted_get(alice, "x8") != nil {
		t.Error("CONTROL: giving up the settling kept an account not carried over")
	}
	// Its name held here again, the rebuild still leaves it to its user.
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, parent, kind, created) values ('old.example', 'alice', ?, '', 'handle', 1)", alice.UID)
	actors_rebuild()
	if a := actor_get("f1"); a != nil {
		t.Errorf("THE POINT: the rebuild registered the waiting account: %+v", a)
	}
}

// TestActivityPubLoopbackRemote: under the development switch a stand-in
// server on loopback acts over http, as the harness's does; outside it an
// http actor is refused.
func TestActivityPubLoopbackRemote(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	public, private, _ := key_generate(key_rsa)
	local := &remote_person{id: "http://127.0.0.1:9999/users/carol", key_id: "http://127.0.0.1:9999/users/carol#main-key", inbox: "http://127.0.0.1:9999/inbox", public: public, private: private}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == local.id {
			return []byte(`{"id":"` + local.id + `","type":"Person","preferredUsername":"carol","inbox":"` + local.inbox + `","publicKey":{"id":"` + local.key_id + `","owner":"` + local.id + `","publicKeyPem":` + json_encode(public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	w := signed_post(t, local, "/~f1/inbox", follow_activity(local, "http://127.0.0.1:9999/follows/1"), nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("loopback follow: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", local.id); !found {
		t.Error("the loopback follower was not recorded")
	}

	url_allow_private = false
	w = signed_post(t, local, "/~f1/inbox", follow_activity(local, "http://127.0.0.1:9999/follows/2"), nil)
	if w.Code != http.StatusBadRequest {
		t.Errorf("http actor without the switch: %d, want 400", w.Code)
	}
	url_allow_private = true
}

// TestActivityPubQueue: an activity the engine does not handle itself is queued
// for the account and handed to the apps of the receiving services in batches,
// each account in turn, the rows taken from the queue as they are offered.
func TestActivityPubQueue(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	like := map[string]any{"@context": activitystreams, "id": "https://remote.example/likes/1", "type": "Like", "actor": bob.id, "object": "https://example.com/~f1/post1"}
	if w := signed_post(t, bob, "/~f1/inbox", like, nil); w.Code != http.StatusAccepted {
		t.Fatalf("like: %d", w.Code)
	}
	db := networks_database()
	row, _ := db.row("select user, account, actor, type from inbound")
	if row == nil || row["user"] != alice.UID || row["account"] != "f1" || row["actor"] != bob.id || row["type"] != "Like" {
		t.Fatalf("inbound row = %v", row)
	}
	// A second account's rows, so the pass takes one batch from each.
	for i := 0; i < 3; i++ {
		inbound_add(alice, "f2", bob.id, "Like", []byte(`{"type":"Like"}`))
	}

	var calls []string
	saved_call, saved_batch := activitypub_call, inbound_batch
	inbound_batch = 2
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		activities, _ := args["activities"].([]any)
		calls = append(calls, a.id+":"+args["account"].(string)+":"+itoa(len(activities)))
		if function != "activitypub/receive" || user.UID != alice.UID {
			t.Errorf("call %s as %s", function, user.UID)
		}
		if first, _ := activities[0].(map[string]any); first["type"] != "Like" || first["actor"] != bob.id {
			t.Errorf("activity = %v", first)
		}
		return nil, nil
	}
	t.Cleanup(func() { activitypub_call, inbound_batch = saved_call, saved_batch })
	apps_lock.Lock()
	saved_apps := apps
	// The feeds app holds two of the receiving services and hears each batch
	// once; an app outside them declares the function and hears nothing.
	receive := map[string]AppFunction{"activitypub/receive": {Function: "function_receive"}}
	apps = map[string]*App{
		"feeds":   {id: "feeds", internal: &AppVersion{Services: []string{"feeds", "forums"}, Functions: receive}},
		"hostile": {id: "hostile", internal: &AppVersion{Services: []string{"hostile"}, Functions: receive}},
	}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
		resolution_invalidate()
	})

	if n := inbound_process(); n != 3 {
		t.Errorf("first pass handled %d rows, want 3 (one for f1, a batch of two for f2)", n)
	}
	if strings.Join(calls, " ") != "feeds:f1:1 feeds:f2:2" {
		t.Errorf("calls = %v", calls)
	}
	if n := inbound_process(); n != 1 {
		t.Errorf("second pass handled %d rows, want the last of f2", n)
	}
	if n, _ := db.row("select count(*) as n from inbound"); row_int(n, "n") != 0 {
		t.Error("rows left in the queue after they were offered")
	}
	if n := inbound_process(); n != 0 {
		t.Errorf("an empty queue handled %d", n)
	}

	// A row the queue refuses to delete ends the pass as one that handled
	// nothing, so the manager waits before offering it again; the manager
	// goes on.
	inbound_add(alice, "f2", bob.id, "Like", []byte(`{"type":"Like"}`))
	db.exec("create trigger refuse_inbound before delete on inbound begin select raise(abort, 'refused'); end")
	offered := len(calls)
	for pass := range 2 {
		handled := -1
		panicked := true
		func() {
			defer func() { recover() }()
			handled = inbound_process()
			panicked = false
		}()
		if panicked || handled != 0 {
			t.Errorf("THE POINT: pass %d, whose row the queue refused to delete, panicked (%v) or answered %d handled, want 0", pass+1, panicked, handled)
		}
	}
	// Nothing the queue would not give up reaches an app, however many
	// passes meet it.
	if len(calls) != offered {
		t.Errorf("THE POINT: rows the queue refused to delete were offered to the apps %d times: %v", len(calls)-offered, calls[offered:])
	}
	db.exec("drop trigger refuse_inbound")
	if n := inbound_process(); n != 1 {
		t.Errorf("CONTROL: the row the queue refused was not offered again once it could go: %d", n)
	}
}

// TestActivityPubObjects: an object the account published is served from its
// app under its id, a deleted one as a tombstone, the outbox lists the public
// ones newest first with a page boundary, and a browser is sent to the
// object's page.
func TestActivityPubObjects(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	for i, id := range []string{"o1", "o2", "o3"} {
		db.exec("insert into objects (id, account, app, type, addressing, created) values (?, 'f1', 'feeds', 'Note', ?, ?)", id, json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{"https://example.com/~f1/followers"}}), 1000+i)
	}
	db.exec("update objects set deleted=2000 where id='o2'")
	// A direct message, the newest of all: neither listed nor counted.
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o4', 'f1', 'chat', 'Note', ?, 1010)", json_encode(map[string]any{"to": []string{"https://remote.example/u/bob"}, "cc": []string{}}))
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function != "activitypub/object" || (a.id != "feeds" && a.id != "chat") || args["account"] != "f1" {
			t.Errorf("call %s to %s with %v", function, a.id, args)
		}
		id, _ := args["id"].(string)
		if strings.HasSuffix(id, "/o3") {
			return nil, nil
		}
		return map[string]any{"type": "Note", "content": "<p>" + id + "</p>", "url": "https://example.com/feeds/abc/" + strings.TrimPrefix(id, "https://example.com/~f1/")}, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"feeds": {id: "feeds", internal: &AppVersion{}}, "chat": {id: "chat", internal: &AppVersion{}}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})

	w, object := activitypub_get(t, "/~f1/o1")
	if w.Code != http.StatusOK || object["id"] != "https://example.com/~f1/o1" || object["attributedTo"] != "https://example.com/~f1" || object["content"] != "<p>https://example.com/~f1/o1</p>" || object["published"] == nil {
		t.Errorf("object = %d %v", w.Code, object)
	}
	if to, _ := object["to"].([]any); len(to) != 1 || to[0] != activitystreams_public {
		t.Errorf("object addressing = %v", object["to"])
	}
	// The Create the object went out in is served at its id, so a server
	// told of it by a group's Announce can fetch it; a deleted object's is gone.
	w, create := activitypub_get(t, "/~f1/o1/activity")
	if inner, _ := create["object"].(map[string]any); w.Code != http.StatusOK || create["type"] != "Create" || create["id"] != "https://example.com/~f1/o1/activity" || create["actor"] != "https://example.com/~f1" || inner["id"] != "https://example.com/~f1/o1" {
		t.Errorf("create activity = %d %v", w.Code, create)
	}
	if w, _ := activitypub_get(t, "/~f1/o2/activity"); w.Code != http.StatusNotFound {
		t.Errorf("a deleted object's create activity: %d", w.Code)
	}
	w, object = activitypub_get(t, "/~f1/o2")
	if w.Code != http.StatusGone || object["type"] != "Tombstone" || object["formerType"] != "Note" {
		t.Errorf("deleted object = %d %v", w.Code, object)
	}
	if w, _ := activitypub_get(t, "/~f1/o3"); w.Code != http.StatusNotFound {
		t.Errorf("object the app no longer has: %d", w.Code)
	}
	r := httptest.NewRequest("GET", "https://example.com/~f1/o1", nil)
	r.Header.Set("Accept", "text/html")
	if w := activitypub_request(t, r); w.Code != http.StatusFound || w.Header().Get("Location") != "https://example.com/feeds/abc/o1" {
		t.Errorf("object for a browser: %d %s", w.Code, w.Header().Get("Location"))
	}

	w, outbox := activitypub_get(t, "/~f1/outbox")
	if w.Code != http.StatusOK || outbox["totalItems"] != float64(2) || outbox["first"] != "https://example.com/~f1/outbox?page=true" {
		t.Errorf("outbox = %v", outbox)
	}
	_, page := activitypub_get(t, "/~f1/outbox?page=true")
	items, _ := page["orderedItems"].([]any)
	if page["type"] != "OrderedCollectionPage" || len(items) != 1 {
		t.Fatalf("outbox page = %v", page)
	}
	if create, _ := items[0].(map[string]any); create["type"] != "Create" || create["actor"] != "https://example.com/~f1" || create["object"].(map[string]any)["id"] != "https://example.com/~f1/o1" {
		t.Errorf("outbox item = %v", items[0])
	}

	// An object naming no page sends a browser to the person's page where the
	// people app answers on the domain, and gives it the object where it
	// does not.
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o5', 'f1', 'feeds', 'Note', ?, 900)", json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}}))
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		return map[string]any{"type": "Note", "content": "<p>No page</p>"}, nil
	}
	apps_lock.Lock()
	apps["people"] = &App{id: "people", internal: &AppVersion{Paths: []string{"people"}, Services: []string{"people"}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(resolution_invalidate)
	browser := func() *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com/~f1/o5", nil)
		r.Header.Set("Accept", "text/html")
		return activitypub_request(t, r)
	}
	if w := browser(); w.Code != http.StatusFound || w.Header().Get("Location") != "/people/fp-alice1" {
		t.Errorf("an object with no page for a browser: %d %s", w.Code, w.Header().Get("Location"))
	}
	if _, err := route_create("example.com", "/", "app", "feeds", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	w = browser()
	object = map[string]any{}
	json.Unmarshal(w.Body.Bytes(), &object)
	if w.Code != http.StatusOK || w.Header().Get("Location") != "" || object["id"] != "https://example.com/~f1/o5" {
		t.Errorf("THE POINT: an object with no page for a browser under a route to feeds: %d %s %s, want the object, not a person's page the route hands feeds", w.Code, w.Header().Get("Location"), w.Body.String())
	}
}

// TestActivityPubRemoval: removing a hosted account sends Delete of the actor
// to its followers and to each person it follows, whose server drops the
// follow, signed with the key the tombstone keeps, after which the id answers
// gone and WebFinger no longer names it.
func TestActivityPubRemoval(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	box := create_inbox(t, alice)
	key := keypair_get(alice, "f1", key_signing)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/carol', ?, ?, 1)", box.server.URL+"/u/carol/inbox", box.server.URL+"/inbox")
	// Dave is followed and does not follow back; one followed is not
	// reached at all.
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/dave', ?, 'https://example.com/~f1/follows/1', 1, 1)", box.server.URL+"/u/dave/inbox")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/erin', '', 'https://example.com/~f1/follows/2', 1, 1)")

	activitypub_account_remove(alice, "f1")
	keypairs_delete(db, "f1")
	db.row_remove(reg_accounts, map[string]any{"id": "f1"})

	rows := delivery_rows(t)
	inboxes := []string{}
	for _, row := range rows {
		inboxes = append(inboxes, row_string(row, "inbox"))
	}
	slices.Sort(inboxes)
	if len(inboxes) != 2 || inboxes[0] != box.server.URL+"/inbox" || inboxes[1] != box.server.URL+"/u/dave/inbox" {
		t.Fatalf("THE POINT: deliveries to %v, want the Delete to the followers' shared inbox and to dave, followed", inboxes)
	}
	_, activity := delivery_body(t)
	if activity["type"] != "Delete" || activity["actor"] != "https://example.com/~f1" || activity["object"] != "https://example.com/~f1" {
		t.Errorf("Delete = %v", activity)
	}
	for delivery_process() > 0 {
	}
	if box.count() != 2 {
		t.Fatalf("%d requests delivered, want 2", box.count())
	}
	for _, err := range box.errors {
		if err != nil {
			t.Errorf("the Delete's signature did not verify against the kept key: %v", err)
		}
	}
	if found, _ := db.exists("select 1 from following where account='f1'"); found {
		t.Error("follows kept after removal")
	}
	w, document := activitypub_get(t, "/~f1")
	if w.Code != http.StatusGone || document["type"] != "Tombstone" {
		t.Errorf("removed actor: %d %v", w.Code, document)
	}
	if public, _ := document["publicKey"].(map[string]any); public["publicKeyPem"] != key.Public {
		t.Errorf("the tombstone does not carry the key the Delete was signed with: %v", document["publicKey"])
	}
	if w, _ := activitypub_get(t, "/~f1/inbox"); w.Code != http.StatusGone {
		t.Errorf("removed actor's inbox: %d", w.Code)
	}
	w = activitypub_request(t, httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource=acct:alice@example.com", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("webfinger after removal: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("followers kept after removal")
	}

	// The tombstone is dropped after its time, though a user's own database
	// refuses its part of the cleanup.
	networks_database().exec("update actors set deleted=1 where id='f1'")
	own := db_user(alice, "networks")
	own.exec("insert or ignore into seen (id, account, created) values ('old', 'f1', 1)")
	own.exec("create trigger refuse_seen before delete on seen begin select raise(abort, 'refused'); end")
	guard("test cleanup", nil, activitypub_cleanup)
	own.exec("drop trigger refuse_seen")
	own.close()
	if actor_get("f1") != nil {
		t.Error("THE POINT: tombstone kept past its age, by a user's database refusing its part of the cleanup")
	}
}

// TestActivityPubRebuild: the actors table is rebuilt from the registry and
// the accounts, so a server whose networks database was lost finds its
// accounts again, and a row for an account that is gone is dropped.
func TestActivityPubRebuild(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := networks_database()
	db.exec("delete from actors")
	db.exec("insert into actors (id, user, domain, handle, network, created) values ('stale', ?, 'example.com', 'alice', 'fediverse', 1)", alice.UID)
	actors_rebuild()
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Domain != "example.com" || a.Handle != "alice" || a.Network != "fediverse" {
		t.Errorf("rebuilt actor = %v", a)
	}
	if actor_get("b1") == nil {
		t.Error("the Bluesky account on the handle was not rebuilt")
	}
	if actor_get("stale") != nil {
		t.Error("a row for an account that is gone was kept")
	}
	// A user suspended or mid-restore keeps their accounts' rows, so their
	// addresses are theirs still when they come back; a user gone does not.
	db.exec("insert into actors (id, user, domain, handle, network, created) values ('gone', 'u-gone', 'example.com', 'gone', 'fediverse', 1)")
	for _, state := range []struct{ name, update string }{
		{"suspended", "update users set suspended=1 where uid=?"},
		{"pending-restore", "update users set suspended=0, status='pending-restore' where uid=?"},
	} {
		db_open("db/users.db").exec(state.update, alice.UID)
		actors_rebuild()
		if actor_get("f1") == nil || actor_get("b1") == nil {
			t.Errorf("THE POINT: a %s user's accounts were dropped from the actors table", state.name)
		}
	}
	if actor_get("gone") != nil {
		t.Error("the account of a user who is gone was kept")
	}
}

// TestActivityPubEngineOff: with the fediverse setting off the engine's paths
// are not found, as before it existed.
func TestActivityPubEngineOff(t *testing.T) {
	create_activitypub_test_env(t)
	engines_test_reset(t)
	engine_register(activitypub_engine())
	setting_set("fediverse", "false")
	t.Cleanup(func() { setting_set("fediverse", "true") })
	for _, path := range []string{"/.well-known/webfinger?resource=acct:alice@example.com", "/~f1", "/@alice", "/nodeinfo/2.1"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "https://example.com"+path, nil)
		if !engine_route(c) || w.Code != http.StatusNotFound {
			t.Errorf("%s with the fediverse off: %d", path, w.Code)
		}
	}
}

// TestActivityPubSignedLookup: a server that gives its documents to signed
// requests only, as GoToSocial does, still has its people resolved by the
// engine, which signs the lookup as the account; a failure remembered from an
// unsigned lookup does not stand in the way.
func TestActivityPubSignedLookup(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	saved := resolve_fetch
	signed := 0
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address != bob.id {
			return nil, &resolve_refusal{Status: 404}
		}
		request, _ := http.NewRequestWithContext(ctx, "GET", address, nil)
		if sign := resolve_signed_by(ctx); sign != nil {
			sign(request)
		}
		if request.Header.Get("Signature") == "" {
			return nil, &resolve_refusal{Status: 401}
		}
		signed++
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	// An unsigned lookup fails and is remembered.
	if _, err := author_resolve(context.Background(), bob.id); err == nil {
		t.Fatal("an unsigned lookup of a secure server succeeded")
	}
	w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/s1"), nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("follow: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Error("the follower on a secure server was not recorded")
	}
	if signed == 0 {
		t.Error("no lookup was signed")
	}
	if rows := delivery_rows(t); len(rows) != 1 || rows[0]["inbox"] != bob.inbox {
		t.Errorf("deliveries = %v, want the Accept to bob's inbox", rows)
	}
}

// TestActivityPubClosing: an account closing within its grace period has its
// hosted account go quiet, as under a network switched off: its actor and
// WebFinger answer as no one's, a Follow is not taken and nothing is
// published as it; cancelling the closure brings it back.
func TestActivityPubClosing(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	webfinger := func() int {
		return activitypub_request(t, httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource=acct:alice@example.com", nil)).Code
	}
	if w, _ := activitypub_get(t, "/~f1"); w.Code != http.StatusOK || webfinger() != http.StatusOK {
		t.Fatalf("CONTROL: the actor = %d, webfinger %d", w.Code, webfinger())
	}
	db_open("db/users.db").exec("update users set status='closing' where uid=?", alice.UID)
	if w, _ := activitypub_get(t, "/~f1"); w.Code == http.StatusOK {
		t.Errorf("THE POINT: a closing account's actor = %d", w.Code)
	}
	if code := webfinger(); code != http.StatusNotFound {
		t.Errorf("THE POINT: a closing account's webfinger = %d", code)
	}
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/closing"), nil); w.Code == http.StatusAccepted {
		t.Errorf("THE POINT: a Follow of a closing account was taken: %d", w.Code)
	}
	if followed, _ := db_user(alice, "user").exists("select 1 from followers where account='f1' and actor=?", bob.id); followed {
		t.Error("THE POINT: a closing account gained a follower")
	}
	if _, _, _, err := account_acting_on(linked_thread(user_by_uid(alice.UID)), nil, "f1", "fediverse"); err == nil || !strings.Contains(err.Error(), "closing") {
		t.Errorf("THE POINT: publishing as a closing account = %v", err)
	}
	db_open("db/users.db").exec("update users set status='active' where uid=?", alice.UID)
	if w, _ := activitypub_get(t, "/~f1"); w.Code != http.StatusOK || webfinger() != http.StatusOK {
		t.Errorf("THE POINT: the closure cancelled, the actor = %d, webfinger %d", w.Code, webfinger())
	}
}

// TestActivityPubUserDeleted: deleting a user tells each hosted account's
// network it is gone, as removing the account does: the fediverse account's
// followers' servers get a Delete of the actor, signed, which then answers
// gone; and the images its Lemmy clients uploaded go. A user suspended before
// they were deleted is no different.
func TestActivityPubUserDeleted(t *testing.T) {
	for _, suspended := range []bool{false, true} {
		t.Run(fmt.Sprintf("suspended %v", suspended), func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			box := create_inbox(t, alice)
			db_user(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
			networks_database().exec("insert into pictrs (file, user, token, type, created) values ('hers.png', ?, 't', 'image/png', 1)", alice.UID)
			if suspended {
				user_suspend(alice.UID)
			}
			// The rest of what a purge clears.
			db_create()
			if _, err := user_delete(alice.UID); err != nil {
				t.Fatal(err)
			}
			rows := delivery_rows(t)
			if len(rows) != 1 || rows[0]["inbox"] != box.server.URL+"/inbox" {
				t.Fatalf("THE POINT: deliveries on deleting the user = %v, want a Delete to the follower's server", rows)
			}
			if _, activity := delivery_body(t); activity["type"] != "Delete" || activity["object"] != "https://example.com/~f1" {
				t.Errorf("THE POINT: what the follower's server is sent = %v", activity)
			}
			if w, _ := activitypub_get(t, "/~f1"); w.Code != http.StatusGone {
				t.Errorf("THE POINT: the deleted user's actor = %d", w.Code)
			}
			if n := networks_database().integer("select count(*) from pictrs where user=?", alice.UID); n != 0 {
				t.Errorf("THE POINT: %d of the deleted user's images kept", n)
			}
			delivery_process()
			if box.count() != 1 {
				t.Errorf("THE POINT: the follower's server was sent the Delete %d times", box.count())
			}
		})
	}
}

// TestAccountGoneKeyUnread: a fediverse account whose signing key cannot be
// read is not removed: its actor stays live, its followers are not dropped
// and nothing is sent, as a tombstone without the key would drop the Delete;
// once the key reads, the removal goes through and the Delete goes signed.
// Making an account's keys over one that cannot be read is refused, not
// written over it.
func TestAccountGoneKeyUnread(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	box := create_inbox(t, alice)
	db_user(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
	plc_test_key(alice, "f1", key_signing, false)
	if err := keypairs_create(alice, "f1", "fediverse"); err == nil {
		t.Error("THE POINT: keys were made over one that could not be read")
	}
	row := account_hosted_get(alice, "f1")
	if err := account_hosted_gone(alice, row); err == nil {
		t.Fatal("THE POINT: the account went with its key unread")
	}
	if a := actor_get("f1"); a == nil || a.Deleted != 0 {
		t.Errorf("THE POINT: the actor was marked gone without its key: %v", a)
	}
	if n := db_user(alice, "user").integer("select count(*) from followers where account='f1'"); n != 1 || len(delivery_rows(t)) != 0 {
		t.Errorf("THE POINT: followers %d, deliveries %v, with the key unread", n, delivery_rows(t))
	}
	plc_test_key(alice, "f1", key_signing, true)
	if err := keypairs_create(alice, "f1", "fediverse"); err != nil {
		t.Errorf("CONTROL: keys of an account that has them: %v", err)
	}
	if err := account_hosted_gone(alice, row); err != nil {
		t.Fatal(err)
	}
	if a := actor_get("f1"); a == nil || a.Deleted == 0 || a.Key == "" {
		t.Errorf("THE POINT: once the key read, the tombstone = %v", a)
	}
	delivery_process()
	if box.count() != 1 {
		t.Errorf("THE POINT: the Delete was sent %d times", box.count())
	}
}

// TestAccountGoneRowsUnread: a fediverse account whose followers, or the
// people it follows, cannot be read is not removed: its actor stays live and
// nothing is sent, as the rows would otherwise go with no one told; once they
// read, the removal goes through and the Delete goes.
func TestAccountGoneRowsUnread(t *testing.T) {
	for _, table := range []string{"followers", "following"} {
		t.Run(table, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			box := create_inbox(t, alice)
			db := db_user_brief(alice, "user")
			db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
			db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/carol', ?, 'https://example.com/follows/1', 1, 1)", box.server.URL+"/inbox")
			follows_test_unreadable(t, alice, table, true)
			row := account_hosted_get(alice, "f1")
			if err := account_hosted_gone(alice, row); err == nil {
				t.Errorf("THE POINT: the account went with its %s unread", table)
			}
			if a := actor_get("f1"); a == nil || a.Deleted != 0 {
				t.Errorf("THE POINT: the actor was marked gone with its %s unread: %v", table, a)
			}
			if rows := delivery_rows(t); len(rows) != 0 {
				t.Errorf("THE POINT: deliveries %v with the %s unread", rows, table)
			}
			follows_test_unreadable(t, alice, table, false)
			if err := account_hosted_gone(alice, row); err != nil {
				t.Fatal(err)
			}
			if a := actor_get("f1"); a == nil || a.Deleted == 0 || len(delivery_rows(t)) != 1 {
				t.Errorf("CONTROL: once the rows read, the actor = %v and the deliveries %v", a, delivery_rows(t))
			}
		})
	}
}

// follows_test_unreadable leaves a user's followers or following table
// failing every read of a row's inbox, as a database that cannot be read
// does, with every column it is read from still there; and readable again.
func follows_test_unreadable(t *testing.T, user *User, table string, unreadable bool) {
	t.Helper()
	db := db_user_brief(user, "user")
	if unreadable {
		db.exec("alter table " + table + " rename column inbox to place")
		db.exec("alter table " + table + " add column inbox text as (json_extract('not json', '$')) virtual")
		return
	}
	db.exec("alter table " + table + " drop column inbox")
	db.exec("alter table " + table + " rename column place to inbox")
}

// TestAccountGoneRowsUnusable: a fediverse account whose followers or
// following table cannot hold the rows - absent, or lacking a column they are
// read from, as a crafted restore bundle may bring - holds none, and the
// account is ended all the same, its user's deletion going through rather
// than being refused for good; the other table's people are still told.
func TestAccountGoneRowsUnusable(t *testing.T) {
	for _, c := range []struct {
		name   string
		table  string
		change string
	}{
		{"followers absent", "followers", "alter table followers rename to followers_hidden"},
		{"following absent", "following", "alter table following rename to following_hidden"},
		{"followers lacking a column", "followers", "alter table followers drop column shared"},
		{"following lacking a column", "following", "alter table following rename column inbox to place"},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			box := create_inbox(t, alice)
			db := db_user_brief(alice, "user")
			db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
			db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/carol', ?, 'https://example.com/follows/1', 1, 1)", box.server.URL+"/u/carol/inbox")
			db.exec(c.change)
			// The rest of what a purge clears.
			db_create()
			if _, err := user_delete(alice.UID); err != nil {
				t.Fatalf("THE POINT: the user's deletion was refused for a %s table that cannot hold the rows: %v", c.table, err)
			}
			if a := actor_get("f1"); a == nil || a.Deleted == 0 {
				t.Errorf("THE POINT: the account's actor was not marked gone: %v", a)
			}
			if rows := delivery_rows(t); len(rows) != 1 {
				t.Errorf("THE POINT: the people of the other table were not told: %v", rows)
			}
		})
	}
}

// TestAccountRemoveKeyUnreadRefused: removing a hosted account, or releasing
// the handle it is on, while its key cannot be read is refused in the user's
// language rather than with the database's own words, and leaves the account
// and the handle as they were.
func TestAccountRemoveKeyUnreadRefused(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	plc_test_key(alice, "f1", key_signing, false)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("f1")}, nil); !restore_test_refused(err, "errors.account_unreadable", http.StatusInternalServerError) {
		t.Errorf("THE POINT: the removal with the key unread = %v", err)
	}
	if _, err := api_handle_release(thread, fn, sl.Tuple{sl.String("alice")}, []sl.Tuple{{sl.String("domain"), sl.String("example.com")}}); !restore_test_refused(err, "errors.account_unreadable", http.StatusInternalServerError) {
		t.Errorf("THE POINT: the release with the key unread = %v", err)
	}
	if account_hosted_get(alice, "f1") == nil || handle_get("example.com", "alice") == nil {
		t.Error("THE POINT: the account or its handle went with its key unread")
	}
}

// TestHandleReleaseSuspended: releasing a suspended user's handle removes their
// hosted accounts on it, as releasing anyone's does: an account left on a
// name someone else may take next would still answer for it.
func TestHandleReleaseSuspended(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	user_suspend(alice.UID)
	if err := handle_release(root, "example.com", "alice"); err != nil {
		t.Fatal(err)
	}
	if a := actor_get("f1"); a == nil || a.Deleted == 0 {
		t.Errorf("THE POINT: the suspended user's account on the released handle is still live: %v", a)
	}
	if held := user_held(alice.UID); held == nil || account_hosted_get(held, "f1") != nil {
		t.Error("THE POINT: the suspended user's account on the released handle was kept")
	}
}

// TestDeliveryKeyUnread: a delivery whose account's key could not be read is
// put off rather than dropped as an account's with none, and goes once it is.
func TestDeliveryKeyUnread(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	box := create_inbox(t, alice)
	if n := deliver(alice, "f1", "fediverse", []string{box.server.URL + "/inbox"}, []byte(`{"type":"Create"}`)); n != 1 {
		t.Fatalf("CONTROL: %d deliveries queued", n)
	}
	plc_test_key(alice, "f1", key_signing, false)
	delivery_process()
	if len(delivery_rows(t)) != 1 || box.count() != 0 {
		t.Fatalf("THE POINT: the delivery was dropped, or sent, with its key unread: %v", delivery_rows(t))
	}
	plc_test_key(alice, "f1", key_signing, true)
	networks_database().exec("update deliveries set next=0")
	delivery_process()
	if len(delivery_rows(t)) != 0 || box.count() != 1 {
		t.Errorf("THE POINT: once its key was read, the delivery was not sent: %v", delivery_rows(t))
	}
}

// TestFollowsIndex: the shared inbox's lookups of who here follows or is
// followed by a remote actor answer from the index of follows, without any
// user's database: a follow and its end reach the index as they are written,
// actors_rebuild makes it again from the users' rows, and a user's rows go
// with the user.
func TestFollowsIndex(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	account_follow(alice, "f1", account_actor(alice, "f1"), &resolved{ID: bob.id, Inbox: bob.inbox})
	if found := activitypub_followers_of(bob.id); len(found) != 1 || found[0].ID != "f1" {
		t.Fatalf("THE POINT: a follow sent is not found: %v", found)
	}
	// An actor nobody here knows costs no user's database, as each activity
	// a stranger posts to the shared inbox did.
	path := filepath.Join(data_dir, "users", alice.UID, "user.db")
	db_purge_prefix(filepath.Join("users", alice.UID))
	nobody := "https://remote.example/u/nobody"
	if len(activitypub_followers_of(nobody)) != 0 || len(activitypub_followed_by(nobody)) != 0 || activitypub_known(nil, nil, nobody) {
		t.Error("an actor nobody here follows is found")
	}
	if db_cached(path) {
		t.Error("THE POINT: the lookups for an actor nobody here knows opened alice's database")
	}
	if len(activitypub_followers_of(bob.id)) != 1 || !activitypub_known(nil, nil, bob.id) {
		t.Error("the follow is not found once alice's database is shut")
	}
	activitypub_forget(alice, "f1", bob.id)
	if len(activitypub_followers_of(bob.id)) != 0 || activitypub_known(nil, nil, bob.id) {
		t.Error("THE POINT: a follow ended is still found")
	}

	// A row written behind the index is learnt at the next start.
	db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, '', 1)", bob.id, bob.inbox)
	if len(activitypub_followed_by(bob.id)) != 0 {
		t.Fatal("CONTROL: a row written directly reached the index")
	}
	actors_rebuild()
	if found := activitypub_followed_by(bob.id); len(found) != 1 || found[0].ID != "f1" {
		t.Errorf("THE POINT: the start did not make the index again from alice's rows: %v", found)
	}

	// A user's rows go with the user, those no account's removal clears
	// among them, as a Bluesky account's follows.
	db_user_brief(alice, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('b1', 'did:plc:carol', '', '', 1, 1)")
	follows_index(alice, "b1", "did:plc:carol")
	db_create()
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if found, _ := networks_database().exists("select 1 from follows where user=?", alice.UID); found {
		t.Error("THE POINT: a purged user's follows stayed in the index")
	}
}

// TestActivityPubAcrossUsers: the lookups across users that find who here
// follows or is followed by a remote actor answer from the index of follows,
// loading a user only once the index names the actor: a user with an account
// but no database has no file made for them, and a quiet user whose rows name
// the actor is still left out.
func TestActivityPubAcrossUsers(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, status) values ('u-quiet', 'quiet@example.com', 'closing'), ('u-empty', 'empty@example.com', 'active')")
	users.exec("insert into entities (id, fingerprint, user, class, name) values ('e-quiet', 'fp-quiet1', 'u-quiet', 'person', 'Quiet'), ('e-empty', 'fp-empty1', 'u-empty', 'person', 'Empty')")
	actor_register(&User{UID: "u-quiet"}, "f2", "fediverse", "example.com", "quiet")
	actor_register(&User{UID: "u-empty"}, "f3", "fediverse", "example.com", "empty")
	quiet := user_by_uid("u-quiet")
	if quiet == nil || !user_quiet(quiet) {
		t.Fatalf("the quiet user = %+v", quiet)
	}
	carol := "https://remote.example/u/carol"
	db_user(alice, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, ?, '', 1, 1)", bob.id, bob.inbox)
	db_user(quiet, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f2', ?, ?, '', 1, 1), ('f2', ?, '', '', 1, 1)", bob.id, bob.inbox, carol)
	follows_index(alice, "", "")
	follows_index(quiet, "", "")
	empty := filepath.Join(data_dir, "users/u-empty/user.db")
	if file_exists(empty) {
		t.Fatal("the user with no database has one before the test")
	}
	// Shut, as a restore leaves it: the loops must not open it again.
	quiet_database := filepath.Join(data_dir, "users/u-quiet/user.db")
	db_purge_prefix("users/u-quiet")
	if db_cached(quiet_database) {
		t.Fatal("the quiet user's database is still open before the lookups")
	}

	var accounts []string
	for _, a := range activitypub_followers_of(bob.id) {
		accounts = append(accounts, a.ID)
	}
	if !slices.Equal(accounts, []string{"f1"}) {
		t.Errorf("THE POINT: the accounts here following bob = %v, want f1 alone (f2's user is quiet)", accounts)
	}
	if !activitypub_known(nil, nil, bob.id) {
		t.Error("bob, followed by alice, is not known here")
	}
	if activitypub_known(nil, nil, carol) {
		t.Error("THE POINT: carol, followed only by a quiet user, is known here")
	}
	if activitypub_known(nil, nil, "https://remote.example/u/nobody") {
		t.Error("an actor nobody here follows is known here")
	}
	if file_exists(empty) {
		t.Error("THE POINT: the loops across users made a database for a user who had none")
	}
	if db_cached(quiet_database) {
		t.Error("THE POINT: the loops across users opened a quiet user's database, though they leave the user out")
	}
}

// TestServerActor: each of the server's domains has an account of the
// server's own at /~/actor, an Application with a key, found by WebFinger as
// <domain>@<domain> and by its id; a domain not the server's has none; and a
// delivery queued as it goes out signed with its key, which its document
// publishes.
func TestServerActor(t *testing.T) {
	create_activitypub_test_env(t)
	w, document := activitypub_get(t, "/~/actor")
	if w.Code != http.StatusOK || document["id"] != "https://example.com/~/actor" || document["type"] != "Application" || document["preferredUsername"] != "example.com" || document["inbox"] != "https://example.com/~/actor/inbox" {
		t.Fatalf("THE POINT: the server's account = %d %v", w.Code, document)
	}
	key, _ := document["publicKey"].(map[string]any)
	public, _ := key["publicKeyPem"].(string)
	if key["id"] != "https://example.com/~/actor#main-key" || key["owner"] != "https://example.com/~/actor" || public == "" {
		t.Fatalf("THE POINT: the server account's key = %v", key)
	}
	for _, resource := range []string{"acct:example.com@example.com", "https://example.com/~/actor"} {
		r := httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource="+resource, nil)
		w := activitypub_request(t, r)
		var jrd struct {
			Subject string
			Links   []map[string]string
		}
		json.Unmarshal(w.Body.Bytes(), &jrd)
		if w.Code != http.StatusOK || jrd.Subject != "acct:example.com@example.com" || len(jrd.Links) != 1 || jrd.Links[0]["href"] != "https://example.com/~/actor" {
			t.Errorf("THE POINT: webfinger %s = %d %s", resource, w.Code, w.Body.String())
		}
	}
	r := httptest.NewRequest("GET", "https://elsewhere.example/~/actor", nil)
	r.Header.Set("Accept", activitypub_type)
	if w := activitypub_request(t, r); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: a domain not the server's has an account: %d", w.Code)
	}
	r = httptest.NewRequest("GET", "https://example.com/.well-known/webfinger?resource=acct:elsewhere.example@elsewhere.example", nil)
	if w := activitypub_request(t, r); w.Code != http.StatusNotFound {
		t.Errorf("webfinger of another domain's server account = %d", w.Code)
	}

	var signed string
	requests := 0
	box := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		requests++
		id, err := signature_verify(r.Context(), r, body, func(ctx context.Context, key_id string, fresh bool) (string, error) {
			if key_id != "https://example.com/~/actor#main-key" {
				return "", fmt.Errorf("unknown key %s", key_id)
			}
			return public, nil
		})
		if err == nil {
			signed = id
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(box.Close)
	alice := user_by_uid("u-alice")
	if deliver(alice, activitypub_server_account+"example.com", "fediverse", []string{box.URL + "/inbox"}, []byte(`{"type":"Flag","actor":"https://example.com/~/actor"}`)) != 1 {
		t.Fatal("not queued")
	}
	delivery_process()
	if signed != "https://example.com/~/actor#main-key" {
		t.Errorf("THE POINT: the delivery was not signed as the server's account: %q", signed)
	}

	// An account of a user's whose id takes the server account's form, live
	// here with a key, as a restore once registered one: what it sends names
	// its own address, and the server's key signs none of it.
	id := activitypub_server_account + "example.com"
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'fediverse', '', '@alicia@example.com', '{\"hosted\":true,\"handle\":\"alicia\",\"domain\":\"example.com\"}', 2, 1)", id)
	if err := keypairs_create(alice, id, "fediverse"); err != nil {
		t.Fatal(err)
	}
	if err := actor_register(alice, id, "fediverse", "example.com", "alicia"); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"type":"Create","actor":"https://example.com/~server:example.com"}`, `{"type":"Create"}`} {
		requests, signed = 0, ""
		if deliver(alice, id, "fediverse", []string{box.URL + "/inbox"}, []byte(body)) != 1 {
			t.Fatal("not queued")
		}
		delivery_process()
		if n := networks_database().integer("select count(*) from deliveries"); requests != 0 || signed != "" || n != 0 {
			t.Errorf("THE POINT: %s, sent as an account whose id takes the server's form, made %d requests, signed as %q, and kept %d rows", body, requests, signed, n)
		}
	}
}

// TestActivityPubRSS: /@<handle>.rss is the account's web feed, as Mastodon
// gives one: its public posts newest first, each with its page, date and
// content and a content warning ahead of it, read back as mochi.rss.fetch
// reads feeds; nothing addressed to followers alone, no boost, nothing deleted;
// and an unknown handle still answers not found.
func TestActivityPubRSS(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	public := json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{"https://example.com/~f1/followers"}})
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o1', 'f1', 'feeds', 'Note', ?, 1000)", public)
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o2', 'f1', 'feeds', 'Note', ?, 1001)", public)
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o3', 'f1', 'feeds', 'Note', ?, 1002)", json_encode(map[string]any{"to": []string{"https://example.com/~f1/followers"}, "cc": []string{}}))
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o4', 'f1', 'feeds', 'Note', ?, 1003)", public)
	db.exec("update objects set deleted=2000 where id='o4'")
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o5', 'f1', 'feeds', 'Announce', ?, 1004)", json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}, "object": "https://remote.example/n/1"}))
	// Activities the account sent whole: a post it made, and a like, no post.
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o6', 'f1', 'feeds', 'Create', ?, 1005)", json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}, "activity": map[string]any{"type": "Create", "object": map[string]any{"id": "https://example.com/~f1/o6", "url": "https://example.com/feeds/abc/o6", "content": "<p>Whole</p>"}}}))
	db.exec("insert into objects (id, account, app, type, addressing, created) values ('o7', 'f1', 'feeds', 'Like', ?, 1006)", json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}, "activity": map[string]any{"type": "Like", "object": "https://remote.example/n/2"}}))
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function != "activitypub/object" {
			return nil, nil
		}
		id, _ := args["id"].(string)
		object := map[string]any{"type": "Note", "content": "<p>Post " + strings.TrimPrefix(id, "https://example.com/~f1/") + "</p>", "url": "https://example.com/feeds/abc/" + strings.TrimPrefix(id, "https://example.com/~f1/")}
		if strings.HasSuffix(id, "/o2") {
			object["summary"] = "Spoilers"
		}
		return object, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"feeds": {id: "feeds", internal: &AppVersion{}}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})

	w := activitypub_request(t, httptest.NewRequest("GET", "https://example.com/@alice.rss", nil))
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/rss+xml") {
		t.Fatalf("THE POINT: the account's web feed: %d %s %s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
	feed, err := gofeed.NewParser().ParseString(w.Body.String())
	if err != nil {
		t.Fatalf("the feed as mochi.rss.fetch reads it: %v", err)
	}
	if feed.Link != "https://example.com/@alice" {
		t.Errorf("the feed's page = %q", feed.Link)
	}
	if len(feed.Items) != 3 {
		t.Fatalf("THE POINT: only the public posts still there, no boost or like: %d %v", len(feed.Items), feed.Items)
	}
	if whole := feed.Items[0]; whole.Link != "https://example.com/feeds/abc/o6" || whole.Description != "<p>Whole</p>" {
		t.Errorf("a post sent whole = %+v", whole)
	}
	newest, oldest := feed.Items[1], feed.Items[2]
	if newest.Link != "https://example.com/feeds/abc/o2" || newest.GUID != "https://example.com/~f1/o2" || newest.PublishedParsed == nil || newest.PublishedParsed.Unix() != 1001 {
		t.Errorf("the newest post = %+v", newest)
	}
	if !strings.HasPrefix(newest.Description, "<p>Spoilers</p><hr />") || !strings.Contains(newest.Description, "<p>Post o2</p>") {
		t.Errorf("THE POINT: the content warning ahead of the content: %q", newest.Description)
	}
	if oldest.Link != "https://example.com/feeds/abc/o1" || oldest.Description != "<p>Post o1</p>" {
		t.Errorf("the oldest post = %+v", oldest)
	}
	if w := activitypub_request(t, httptest.NewRequest("GET", "https://example.com/@carol.rss", nil)); w.Code != http.StatusNotFound {
		t.Errorf("an unknown handle's web feed: %d", w.Code)
	}
}

// TestActivityPubForwardedDeleteDropped: a Delete signed by another server
// than its actor's is that server forwarding it from a thread there. Refused
// with 401, the forwarder sent it again and again (wasabi: 108 a day from
// mastodon.social); it is taken and dropped, with nothing fetched on its word
// and nothing taken back: the actor's own server sends its Delete of anything
// it sent here. Another activity signed so is still refused.
func TestActivityPubForwardedDeleteDropped(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	log := &inbound_log{}
	log.install(t)
	object := "https://other.example/u/mallory/notes/1"
	networks_database().exec("insert into copies (object, account, actor, created) values (?, 'f1', 'https://other.example/u/mallory', 1)", object)
	var fetched []string
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		fetched = append(fetched, address)
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	forwarded := map[string]any{"@context": activitystreams, "id": object + "#delete", "type": "Delete", "actor": "https://other.example/u/mallory", "object": map[string]any{"id": object, "type": "Tombstone"}, "to": []string{"https://www.w3.org/ns/activitystreams#Public"}}
	if w := signed_post(t, bob, "/~/inbox", forwarded, nil); w.Code != http.StatusAccepted {
		t.Errorf("THE POINT: a forwarded Delete was answered %d, which its forwarder sends again", w.Code)
	}
	for _, address := range fetched {
		if strings.Contains(address, "other.example") {
			t.Errorf("THE POINT: the forwarded Delete had %s fetched", address)
		}
	}
	if found, _ := networks_database().exists("select 1 from copies where object=?", object); !found {
		t.Error("THE POINT: the forwarded Delete took back the actor's copy")
	}
	if events := log.matching(func(e map[string]any) bool { return e["kind"] == "Delete" }); len(events) != 0 {
		t.Errorf("THE POINT: the forwarded Delete reached the apps: %v", events)
	}

	claimed := map[string]any{"@context": activitystreams, "id": object + "#update", "type": "Update", "actor": "https://other.example/u/mallory", "object": map[string]any{"id": object, "type": "Note", "content": "Changed"}}
	if w := signed_post(t, bob, "/~f1/inbox", claimed, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("another activity signed by a key on another host: %d", w.Code)
	}
	_ = alice
}

// TestActivityPubForwardedDeleteDeferred: a forwarded Delete that also carries
// the actor's own signature, whose key could not be read for now, is put off
// to be sent again, as any such request is, not taken and dropped.
func TestActivityPubForwardedDeleteDeferred(t *testing.T) {
	_, bob := create_activitypub_test_env(t)
	key := "https://other.example/u/carmen#main-key"
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, "https://other.example/") {
			return nil, &resolve_refusal{Status: http.StatusServiceUnavailable}
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	object := "https://other.example/u/carmen/notes/1"
	body := []byte(json_encode(map[string]any{"@context": activitystreams, "id": object + "#delete", "type": "Delete", "actor": "https://other.example/u/carmen", "object": object, "to": []string{"https://www.w3.org/ns/activitystreams#Public"}}))
	r := httptest.NewRequest("POST", "https://example.com/~/inbox", bytes.NewReader(body))
	r.Header.Set("Content-Type", activitypub_type)
	digest := sha256.Sum256(body)
	r.Header.Set("Content-Digest", "sha-256=:"+base64.StdEncoding.EncodeToString(digest[:])+":")
	components := [][2]string{{"@method", "POST"}, {"@target-uri", "https://example.com/~/inbox"}, {"@authority", "example.com"}, {"content-digest", r.Header.Get("Content-Digest")}}
	created := time.Now().Unix()
	signature_message_test_sign(r, "sig1", components, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, created, bob.key_id), func(base []byte) []byte {
		signature, err := key_sign_rsa(bob.private, base)
		if err != nil {
			t.Fatal(err)
		}
		return signature
	})
	signature_message_test_sign(r, "sig2", components, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, created, key), func(base []byte) []byte {
		return []byte("not read: the key cannot be fetched")
	})
	if w := activitypub_request(t, r); w.Code != http.StatusServiceUnavailable {
		t.Errorf("THE POINT: a forwarded Delete whose actor's own key could not be read for now was answered %d, not put off with 503", w.Code)
	}
}

// activitypub_test_person makes another person at remote.example, with a key
// of their own listed in their document, which resolve_fetch answers beside
// what it answered before.
func activitypub_test_person(t *testing.T, name string) *remote_person {
	t.Helper()
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	p := &remote_person{id: "https://remote.example/u/" + name, key_id: "https://remote.example/u/" + name + "#main-key", inbox: "https://remote.example/u/" + name + "/inbox", public: public, private: private}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == p.id {
			return []byte(`{"id":"` + p.id + `","type":"Person","preferredUsername":"` + name + `","inbox":"` + p.inbox + `","publicKey":{"id":"` + p.key_id + `","owner":"` + p.id + `","publicKeyPem":` + json_encode(p.public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	return p
}

// activitypub_queued counts what is queued for an account's apps of a type.
func activitypub_queued(account string, kind string) int64 {
	n, _ := networks_database().row("select count(*) as n from inbound where account=? and type=?", account, kind)
	return row_int(n, "n")
}

// TestActivityPubKeyBoundToItsActor: a key is an actor's only where both say
// so - the key's document names the actor as its owner and the actor's own
// document, served at its id, lists the key by its keyId. A key document a
// person on the actor's host has that host serve, naming someone else there
// as its owner, signs for nobody, and its owner is not kept; a key with a
// document of its own, as GoToSocial publishes one, is taken once the actor's
// document lists it, which is then kept, so the next activity costs no fetch;
// an actor's document listing the keyId with another key, or served at the
// actor's id naming another id, makes it nobody's.
func TestActivityPubKeyBoundToItsActor(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	mallory := activitypub_test_person(t, "mallory")
	upload := "https://remote.example/u/mallory/media/1"
	gts := &remote_person{id: "https://remote.example/users/carol", key_id: "https://remote.example/users/carol/main-key", inbox: "https://remote.example/users/carol/inbox", public: bob.public, private: bob.private}
	other_public := mallory.public
	dave := &remote_person{id: "https://remote.example/users/dave", key_id: "https://remote.example/users/dave/main-key", inbox: "https://remote.example/users/dave/inbox", public: bob.public, private: bob.private}
	erin := &remote_person{id: "https://remote.example/u/erin", key_id: "https://remote.example/u/erin#main-key", inbox: "https://remote.example/u/erin/inbox", public: bob.public, private: bob.private}
	documents := map[string]int{}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		documents[address]++
		switch address {
		case upload:
			return []byte(`{"id":"` + upload + `","owner":"` + bob.id + `","publicKeyPem":` + json_encode(mallory.public) + `}`), nil
		case gts.key_id:
			return []byte(`{"id":"` + gts.id + `","type":"Person","publicKey":{"id":"` + gts.key_id + `","owner":"` + gts.id + `","publicKeyPem":` + json_encode(gts.public) + `}}`), nil
		case gts.id:
			return []byte(`{"id":"` + gts.id + `","type":"Person","preferredUsername":"carol","inbox":"` + gts.inbox + `","publicKey":{"id":"` + gts.key_id + `","owner":"` + gts.id + `","publicKeyPem":` + json_encode(gts.public) + `}}`), nil
		case dave.key_id:
			return []byte(`{"id":"` + dave.key_id + `","owner":"` + dave.id + `","publicKeyPem":` + json_encode(dave.public) + `}`), nil
		case dave.id:
			return []byte(`{"id":"` + dave.id + `","type":"Person","preferredUsername":"dave","inbox":"` + dave.inbox + `","publicKey":{"id":"` + dave.key_id + `","owner":"` + dave.id + `","publicKeyPem":` + json_encode(other_public) + `}}`), nil
		case erin.id:
			return []byte(`{"id":"https://remote.example/u/someone","type":"Person","preferredUsername":"erin","inbox":"` + erin.inbox + `","publicKey":{"id":"` + erin.key_id + `","owner":"` + erin.id + `","publicKeyPem":` + json_encode(erin.public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	follow := func(p *remote_person, id string) map[string]any {
		return map[string]any{"@context": activitystreams, "id": id, "type": "Follow", "actor": p.id, "object": "https://example.com/~f1"}
	}

	// Mallory's upload on bob's host, signing as bob.
	forged := &remote_person{id: bob.id, key_id: upload + "#key", private: mallory.private}
	if w := signed_post(t, forged, "/~f1/inbox", follow(forged, "https://remote.example/follows/forged"), nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: a key document that names bob, which bob's own document does not list, signed for him: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("THE POINT: the forged Follow recorded a follower")
	}
	signature_keys_lock.Lock()
	entry := signature_keys[forged.key_id]
	signature_keys_lock.Unlock()
	if entry.owner != "" {
		t.Errorf("THE POINT: an owner no actor's document confirmed was kept: %q", entry.owner)
	}

	// A key at its own address, its document a stub naming the actor.
	if w := signed_post(t, gts, "/~f1/inbox", follow(gts, "https://remote.example/follows/g1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("a key the actor's document lists: %d %s", w.Code, w.Body.String())
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", gts.id); !found {
		t.Error("the Follow signed by a key the actor's document lists recorded no follower")
	}
	signature_keys_lock.Lock()
	entry = signature_keys[gts.key_id]
	signature_keys_lock.Unlock()
	if entry.owner != gts.id {
		t.Errorf("THE POINT: the owner confirmed was not kept: %q", entry.owner)
	}
	before := documents[gts.id] + documents[gts.key_id]
	like := map[string]any{"@context": activitystreams, "id": "https://remote.example/likes/g1", "type": "Like", "actor": gts.id, "object": "https://example.com/~f1/p1"}
	if w := signed_post(t, gts, "/~f1/inbox", like, nil); w.Code != http.StatusAccepted || documents[gts.id]+documents[gts.key_id] != before {
		t.Errorf("the next activity: %d after %d more fetches, want none", w.Code, documents[gts.id]+documents[gts.key_id]-before)
	}

	// The actor's document lists the keyId with another key.
	if w := signed_post(t, dave, "/~f1/inbox", follow(dave, "https://remote.example/follows/d1"), nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: a key the actor's document lists as another signed for them: %d", w.Code)
	}
	// The document at the actor's id names another id.
	if w := signed_post(t, erin, "/~f1/inbox", follow(erin, "https://remote.example/follows/e1"), nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: a key from a document at the actor's id naming another id signed for them: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor in (?, ?)", dave.id, erin.id); found {
		t.Error("a refused Follow recorded a follower")
	}

	// A follower deleted, whose key at its own address is kept unconfirmed
	// and whose document now answers gone: their Delete of themselves is
	// taken as their server's word that they are gone.
	frank := &remote_person{id: "https://remote.example/users/frank", key_id: "https://remote.example/users/frank/main-key", inbox: "https://remote.example/users/frank/inbox", public: bob.public, private: bob.private}
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, '', 1)", frank.id, frank.inbox)
	signature_keys_lock.Lock()
	signature_keys[frank.key_id] = signature_key_entry{public: frank.public, claimed: frank.id, expires: time.Now().Add(time.Hour)}
	signature_keys_lock.Unlock()
	gone := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == frank.id {
			return nil, &resolve_refusal{Status: http.StatusGone}
		}
		return gone(ctx, address, accept)
	}
	departure := map[string]any{"@context": activitystreams, "id": frank.id + "#delete", "type": "Delete", "actor": frank.id, "object": frank.id}
	if w := signed_post(t, frank, "/~f1/inbox", departure, nil); w.Code != http.StatusAccepted {
		t.Errorf("the Delete of a follower gone: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", frank.id); found {
		t.Error("THE POINT: a follower whose server answers they are gone was kept, their key's owner unconfirmed")
	}
}

// TestActivityPubHostAsDialled: the same-host checks compare hosts as the
// transport dials them, so a look-alike that lowercases to another host is
// not that host, a full-width spelling of a host is that host, and an id on a
// host IDNA refuses is no remote id at all.
func TestActivityPubHostAsDialled(t *testing.T) {
	if activitypub_host_of("https://socİal.example/u/bob") == activitypub_host_of("https://social.example/u/bob") {
		t.Error("THE POINT: a look-alike host is taken for the host it lowercases to")
	}
	if host := activitypub_host_of("https://ｒemote.example/u/bob"); host != "remote.example" {
		t.Errorf("a full-width spelling of remote.example reads as %q", host)
	}
	if !activitypub_remote_ok("https://remote.example/u/bob") {
		t.Error("an id on a plain host is not a remote id")
	}
	if activitypub_remote_ok("https://a\u0080b.example/u/bob") {
		t.Error("THE POINT: an id on a host IDNA refuses is taken as a remote id")
	}
}

// TestActivityPubActivityIdOnItsActorsHost: an activity whose id is on another
// host than its actor's is taken and dropped, and kept as seen by nobody; an
// id is kept as seen with its actor, so another person on the same host
// sending an activity under someone's id first does not make theirs a
// duplicate; and an activity is kept as seen only once past the user's mutes,
// so one dropped while its sender was muted is taken when sent again after.
func TestActivityPubActivityIdOnItsActorsHost(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	seen := func() int64 {
		n, _ := db_user(alice, "networks").row("select count(*) as n from seen")
		return row_int(n, "n")
	}
	like := func(p *remote_person, id string) map[string]any {
		return map[string]any{"@context": activitystreams, "id": id, "type": "Like", "actor": p.id, "object": "https://example.com/~f1/p1"}
	}

	if w := signed_post(t, bob, "/~f1/inbox", like(bob, "https://other.example/statuses/1#delete"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("an id on another host: %d %s", w.Code, w.Body.String())
	}
	if activitypub_queued("f1", "Like") != 0 || seen() != 0 {
		t.Errorf("THE POINT: an activity whose id is on another host was taken: %d queued, %d seen", activitypub_queued("f1", "Like"), seen())
	}

	carol := activitypub_test_person(t, "carol")
	taken := bob.id + "/notes/1#delete"
	if w := signed_post(t, carol, "/~f1/inbox", like(carol, taken), nil); w.Code != http.StatusAccepted {
		t.Fatalf("carol's activity: %d %s", w.Code, w.Body.String())
	}
	remove := map[string]any{"@context": activitystreams, "id": taken, "type": "Delete", "actor": bob.id, "object": bob.id + "/notes/1"}
	if w := signed_post(t, bob, "/~f1/inbox", remove, nil); w.Code != http.StatusAccepted {
		t.Fatalf("bob's Delete: %d %s", w.Code, w.Body.String())
	}
	if activitypub_queued("f1", "Delete") != 1 {
		t.Error("THE POINT: bob's Delete was dropped as seen, under the id another person sent first")
	}

	muted_set(context.Background(), alice, bob.id, true)
	if w := signed_post(t, bob, "/~f1/inbox", like(bob, bob.id+"/likes/9"), nil); w.Code != http.StatusAccepted || activitypub_queued("f1", "Like") != 1 {
		t.Fatalf("a muted person's Like: %d, %d queued", w.Code, activitypub_queued("f1", "Like"))
	}
	muted_set(context.Background(), alice, bob.id, false)
	if w := signed_post(t, bob, "/~f1/inbox", like(bob, bob.id+"/likes/9"), nil); w.Code != http.StatusAccepted || activitypub_queued("f1", "Like") != 2 {
		t.Errorf("THE POINT: an activity dropped while its sender was muted was not taken when sent again: %d queued", activitypub_queued("f1", "Like"))
	}
}

// TestActivityPubObjectAddressed: an object or activity of the account
// addressed to the public is served to anyone; any other only to the actor who
// signed the request, where it names them, or names the account's followers
// and they follow it; the Create an object went out in likewise. Anyone else,
// a browser, and a request signed by a key its actor's document does not list
// are answered not found.
func TestActivityPubObjectAddressed(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	carol := activitypub_test_person(t, "carol")
	mallory := activitypub_test_person(t, "mallory")
	upload := "https://remote.example/u/mallory/media/1"
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == upload {
			return []byte(`{"id":"` + upload + `","owner":"` + bob.id + `","publicKeyPem":` + json_encode(mallory.public) + `}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	db := db_user(alice, "user")
	followers := "https://example.com/~f1/followers"
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, '', 1)", bob.id, bob.inbox)
	insert := func(id string, kind string, addressing map[string]any) {
		db.exec("insert into objects (id, account, app, type, addressing, created) values (?, 'f1', 'feeds', ?, ?, 1000)", id, kind, json_encode(addressing))
	}
	insert("p1", "Note", map[string]any{"to": []string{activitystreams_public}, "cc": []string{followers}})
	insert("p2", "Note", map[string]any{"to": []string{followers}, "cc": []string{}})
	insert("p3", "Note", map[string]any{"to": []string{carol.id}, "cc": []string{}})
	insert("b1", "Block", map[string]any{"to": []string{carol.id}, "cc": []string{}, "activity": map[string]any{"id": "https://example.com/~f1/b1", "type": "Block", "actor": "https://example.com/~f1", "object": carol.id}})
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		id, _ := args["id"].(string)
		return map[string]any{"type": "Note", "content": "<p>" + id + "</p>", "url": "https://example.com/feeds/abc/" + strings.TrimPrefix(id, "https://example.com/~f1/")}, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"feeds": {id: "feeds", internal: &AppVersion{}}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})
	get := func(p *remote_person, path string, accept string) int {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com"+path, nil)
		r.Header.Set("Accept", accept)
		if p != nil {
			if err := signature_sign(r, p.key_id, p.private, nil); err != nil {
				t.Fatal(err)
			}
		}
		return activitypub_request(t, r).Code
	}
	forged := &remote_person{id: bob.id, key_id: upload + "#key", private: mallory.private}
	for _, c := range []struct {
		who  *remote_person
		name string
		path string
		want int
	}{
		{nil, "anyone", "/~f1/p1", http.StatusOK},
		{nil, "anyone", "/~f1/p1/activity", http.StatusOK},
		{nil, "anyone", "/~f1/p2", http.StatusNotFound},
		{nil, "anyone", "/~f1/p2/activity", http.StatusNotFound},
		{nil, "anyone", "/~f1/p3", http.StatusNotFound},
		{nil, "anyone", "/~f1/b1", http.StatusNotFound},
		{bob, "bob, a follower", "/~f1/p2", http.StatusOK},
		{bob, "bob, a follower", "/~f1/p2/activity", http.StatusOK},
		{bob, "bob, a follower", "/~f1/p3", http.StatusNotFound},
		{bob, "bob, a follower", "/~f1/b1", http.StatusNotFound},
		{carol, "carol, named", "/~f1/p2", http.StatusNotFound},
		{carol, "carol, named", "/~f1/p3", http.StatusOK},
		{carol, "carol, named", "/~f1/b1", http.StatusOK},
		{forged, "mallory's key as bob", "/~f1/p2", http.StatusNotFound},
	} {
		if got := get(c.who, c.path, activitypub_type); got != c.want {
			t.Errorf("THE POINT: %s asking for %s: %d, want %d", c.name, c.path, got, c.want)
		}
	}
	if got := get(nil, "/~f1/p2", "text/html"); got != http.StatusNotFound {
		t.Errorf("a browser asking for a post for followers: %d, want 404", got)
	}
}

// TestActivityPubFollowersAddressed: what a followed person sends the shared
// inbox reaches the accounts here that follow them where it is for their
// followers - addressed to the public, to their followers collection by the
// /followers under their id or by the one their document names, or a Delete
// or an Update of themselves, which carry no addressing of their own - and
// not where it is addressed only to someone else here, or to nobody.
func TestActivityPubFollowersAddressed(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	collection := "https://remote.example/collections/bob-followers"
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == bob.id {
			return []byte(`{"id":"` + bob.id + `","type":"Person","preferredUsername":"bob","inbox":"` + bob.inbox + `","followers":"` + collection + `","publicKey":{"id":"` + bob.key_id + `","owner":"` + bob.id + `","publicKeyPem":` + json_encode(bob.public) + `}}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f2', 'fediverse', '', '@second@example.com', '{\"hosted\":true,\"handle\":\"second\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(alice, "f2", "fediverse"); err != nil {
		t.Fatal(err)
	}
	actor_register(alice, "f2", "fediverse", "example.com", "second")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, ?, 'https://example.com/~f1/follows/1', 1, 1)", bob.id, bob.inbox)
	follows_index(alice, "", "")
	n := 0
	send := func(kind string, object any, to ...string) {
		t.Helper()
		n++
		activity := map[string]any{"@context": activitystreams, "id": fmt.Sprintf("%s/activities/%d", bob.id, n), "type": kind, "actor": bob.id, "object": object}
		if len(to) > 0 {
			activity["to"] = to
		}
		if w := signed_post(t, bob, "/~/inbox", activity, nil); w.Code != http.StatusAccepted {
			t.Fatalf("%s to %v: %d %s", kind, to, w.Code, w.Body.String())
		}
	}
	note := func() map[string]any {
		return map[string]any{"id": fmt.Sprintf("%s/notes/%d", bob.id, n+1), "type": "Note", "attributedTo": bob.id, "content": "<p>Hello</p>"}
	}
	for _, c := range []struct {
		name   string
		send   func()
		queued bool
	}{
		{"a public post", func() { send("Create", note(), activitystreams_public) }, true},
		{"a post to the /followers under his id", func() { send("Create", note(), bob.id+"/followers") }, true},
		{"a post to the followers collection his document names", func() { send("Create", note(), collection) }, true},
		{"a Delete with no addressing", func() { send("Delete", bob.id+"/notes/1") }, true},
		{"an Update of himself", func() { send("Update", map[string]any{"id": bob.id, "type": "Person"}) }, true},
		{"a direct message to another account here", func() { send("Create", note(), "https://example.com/~f2") }, false},
		{"a Like of a post elsewhere, addressed to nobody", func() { send("Like", "https://other.example/notes/1") }, false},
	} {
		before := activitypub_queued("f1", "Create") + activitypub_queued("f1", "Delete") + activitypub_queued("f1", "Update") + activitypub_queued("f1", "Like")
		c.send()
		after := activitypub_queued("f1", "Create") + activitypub_queued("f1", "Delete") + activitypub_queued("f1", "Update") + activitypub_queued("f1", "Like")
		if (after > before) != c.queued {
			t.Errorf("THE POINT: %s reached the follower: %v, want %v", c.name, after > before, c.queued)
		}
	}
	if activitypub_queued("f2", "Create") != 1 {
		t.Errorf("the direct message reached the account it was for %d times, want once", activitypub_queued("f2", "Create"))
	}
	// A reply to a post of another account here is for that account where
	// it is public, not where it is for the replier's followers alone.
	reply := func() map[string]any {
		object := note()
		object["inReplyTo"] = "https://example.com/~f2/notes/1"
		return object
	}
	before := activitypub_queued("f2", "Create")
	send("Create", reply(), bob.id+"/followers")
	if activitypub_queued("f2", "Create") != before {
		t.Error("THE POINT: a reply for the replier's followers reached the account whose post it answers")
	}
	send("Create", reply(), activitystreams_public)
	if activitypub_queued("f2", "Create") != before+1 {
		t.Error("a public reply did not reach the account whose post it answers")
	}
}

// TestActivityPubFlagNamesTheAccount: a Flag is a report about an account only
// where it names the account or one of its objects, so one reaching an
// account's inbox about another is no report about it; and a Flag naming its
// objects as a list, as Mastodon sends one, finds the account through the
// shared inbox.
func TestActivityPubFlagNamesTheAccount(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	load_core_labels()
	report_capture(t, alice)
	flag := func(id string, objects ...any) map[string]any {
		return map[string]any{"@context": activitystreams, "id": bob.id + "#flags/" + id, "type": "Flag", "actor": bob.id, "object": objects, "content": "<p>Spam</p>"}
	}
	if w := signed_post(t, bob, "/~f1/inbox", flag("1", "https://example.com/~f2", "https://example.com/~f2/notes/1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("flag of another: %d %s", w.Code, w.Body.String())
	}
	if rows := reports_rows(t); len(rows) != 0 {
		t.Errorf("THE POINT: a Flag naming another account was filed against this one: %v", rows)
	}
	if w := signed_post(t, bob, "/~/inbox", flag("2", "https://example.com/~f1", "https://example.com/~f1/notes/1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("flag at the shared inbox: %d %s", w.Code, w.Body.String())
	}
	if rows := reports_rows(t); len(rows) != 1 || row_string(rows[0], "person") != "https://example.com/~f1" {
		t.Errorf("THE POINT: a Flag naming the account in a list at the shared inbox: reports = %v", rows)
	}
}

// TestActivityPubOutboxPagesWithinASecond: more objects published in one
// second than a page holds are all listed, the next page going on from the
// last one by its time and id.
func TestActivityPubOutboxPagesWithinASecond(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	for i := range activitypub_page + 5 {
		db.exec("insert into objects (id, account, app, type, addressing, created) values (?, 'f1', 'feeds', 'Announce', ?, 1000)", fmt.Sprintf("a%02d", i), json_encode(map[string]any{"to": []string{activitystreams_public}, "cc": []string{}, "object": fmt.Sprintf("https://remote.example/notes/%d", i)}))
	}
	listed := map[string]bool{}
	address := "/~f1/outbox?page=true"
	for pages := 0; address != "" && pages < 5; pages++ {
		_, page := activitypub_get(t, address)
		items, _ := page["orderedItems"].([]any)
		for _, item := range items {
			announce, _ := item.(map[string]any)
			id, _ := announce["id"].(string)
			listed[id] = true
		}
		next, _ := page["next"].(string)
		address = strings.TrimPrefix(next, "https://example.com")
	}
	if len(listed) != activitypub_page+5 {
		t.Errorf("THE POINT: %d of the %d objects published in one second were listed", len(listed), activitypub_page+5)
	}
}

// TestActivityPubOnlyOnItsDomain: an account's document, collections, media
// and inbox are answered on its own domain, with or without a port, and not
// found on another domain the server serves; its tombstone is gone on its
// own domain alone; the paths with no account are not the account's.
func TestActivityPubOnlyOnItsDomain(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	upload := decoded(t)(api_account_upload(create_acting_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f1"), sl.Bytes("a picture"), sl.String("image/png")}, nil))
	media, _ := upload["url"].(string)
	media = strings.TrimPrefix(media, "https://example.com")
	get := func(host string, path string) int {
		t.Helper()
		r := httptest.NewRequest("GET", "https://"+host+path, nil)
		r.Header.Set("Accept", activitypub_type)
		return activitypub_request(t, r).Code
	}
	post := func(host string) int {
		t.Helper()
		body := []byte(json_encode(follow_activity(bob, bob.id+"#follows/"+host)))
		r := httptest.NewRequest("POST", "https://"+host+"/~f1/inbox", bytes.NewReader(body))
		r.Header.Set("Content-Type", activitypub_type)
		if err := signature_sign(r, bob.key_id, bob.private, body); err != nil {
			t.Fatal(err)
		}
		return activitypub_request(t, r).Code
	}
	for _, path := range []string{"/~f1", "/~f1/outbox", "/~f1/followers", "/~f1/featured", media} {
		if code := get("example.com", path); code != http.StatusOK {
			t.Fatalf("CONTROL: %s on the account's domain: %d", path, code)
		}
		if code := get("example.com:8443", path); code != http.StatusOK {
			t.Errorf("%s on the account's domain at a port: %d", path, code)
		}
		if code := get("other.example", path); code != http.StatusNotFound {
			t.Errorf("THE POINT: %s on another domain: %d, want 404", path, code)
		}
	}
	if code := post("other.example"); code != http.StatusNotFound {
		t.Errorf("THE POINT: the inbox on another domain: %d, want 404", code)
	}
	db := db_user(alice, "user")
	if found, _ := db.exists("select 1 from followers where actor=?", bob.id); found {
		t.Error("THE POINT: a Follow to the inbox on another domain was taken")
	}
	if code := post("example.com"); code != http.StatusAccepted {
		t.Errorf("CONTROL: the inbox on the account's domain: %d", code)
	}
	if code := get("other.example", "/~/authorize?uri=https://remote.example/u/bob"); code != http.StatusFound {
		t.Errorf("the subscribe landing on another domain: %d", code)
	}

	// A domain kept with a port, as a development server's may be, is the
	// same domain on a request without one.
	networks_database().exec("update actors set domain='example.com:8443' where id='f1'")
	if code := get("example.com", "/~f1"); code != http.StatusOK {
		t.Errorf("THE POINT: the account on a domain kept with a port: %d", code)
	}
	networks_database().exec("update actors set domain='example.com' where id='f1'")

	actor_remove(alice, "f1")
	if code := get("example.com", "/~f1"); code != http.StatusGone {
		t.Errorf("CONTROL: the tombstone on the account's domain: %d", code)
	}
	if code := get("other.example", "/~f1"); code != http.StatusNotFound {
		t.Errorf("THE POINT: the tombstone on another domain: %d, want 404", code)
	}
}

// activitypub_addressed_env gives alice's account f1 a post for everyone (p1),
// one for her followers (p2) and one to carol alone (p3), with bob her
// follower, served by a feeds app that pins all three; and a signed GET as a
// person, or unsigned for nil, answering the status and the document.
func activitypub_addressed_env(t *testing.T) (*User, *remote_person, *remote_person, func(*remote_person, string) (int, map[string]any)) {
	t.Helper()
	alice, bob := create_activitypub_test_env(t)
	carol := activitypub_test_person(t, "carol")
	db := db_user(alice, "user")
	followers := "https://example.com/~f1/followers"
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, '', 1)", bob.id, bob.inbox)
	for id, addressing := range map[string]map[string]any{
		"p1": {"to": []string{activitystreams_public}, "cc": []string{followers}},
		"p2": {"to": []string{followers}, "cc": []string{}},
		"p3": {"to": []string{carol.id}, "cc": []string{}},
	} {
		db.exec("insert into objects (id, account, app, type, addressing, created) values (?, 'f1', 'feeds', 'Note', ?, 1000)", id, json_encode(addressing))
	}
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function == "activitypub/featured" {
			return []any{"https://example.com/~f1/p1", "https://example.com/~f1/p2", "https://example.com/~f1/p3"}, nil
		}
		id, _ := args["id"].(string)
		return map[string]any{"type": "Note", "content": "<p>" + id + "</p>"}, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"feeds": {id: "feeds", internal: &AppVersion{}}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})
	get := func(p *remote_person, path string) (int, map[string]any) {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com"+path, nil)
		r.Header.Set("Accept", activitypub_type)
		if p != nil {
			if err := signature_sign(r, p.key_id, p.private, nil); err != nil {
				t.Fatal(err)
			}
		}
		w := activitypub_request(t, r)
		var document map[string]any
		json.Unmarshal(w.Body.Bytes(), &document)
		return w.Code, document
	}
	return alice, bob, carol, get
}

// TestActivityPubFeaturedVisible: the featured collection lists a pinned post
// only to a request that may see it as a post of its own: one for everyone to
// anyone, one for followers to a follower who signs, one to a person to that
// person, and none of those to a signature whose key is not the person's.
func TestActivityPubFeaturedVisible(t *testing.T) {
	_, bob, carol, get := activitypub_addressed_env(t)
	listed := func(p *remote_person) []string {
		t.Helper()
		code, featured := get(p, "/~f1/featured")
		if code != http.StatusOK {
			t.Fatalf("featured: %d", code)
		}
		ids := []string{}
		items, _ := featured["orderedItems"].([]any)
		for _, item := range items {
			object, _ := item.(map[string]any)
			id, _ := object["id"].(string)
			ids = append(ids, strings.TrimPrefix(id, "https://example.com/~f1/"))
		}
		slices.Sort(ids)
		if featured["totalItems"] != float64(len(ids)) {
			t.Errorf("featured counts %v for %d items", featured["totalItems"], len(ids))
		}
		return ids
	}
	for _, c := range []struct {
		who  *remote_person
		name string
		want string
	}{
		{nil, "anyone", "p1"},
		{bob, "bob, a follower", "p1 p2"},
		{carol, "carol, named", "p1 p3"},
	} {
		if got := strings.Join(listed(c.who), " "); got != c.want {
			t.Errorf("THE POINT: %s is shown the pins %q, want %q", c.name, got, c.want)
		}
	}

	mallory := activitypub_test_person(t, "mallory")
	upload := "https://remote.example/u/mallory/media/1"
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == upload {
			return []byte(`{"id":"` + upload + `","owner":"` + bob.id + `","publicKeyPem":` + json_encode(mallory.public) + `}`), nil
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	if got := strings.Join(listed(&remote_person{id: bob.id, key_id: upload + "#key", private: mallory.private}), " "); got != "p1" {
		t.Errorf("THE POINT: mallory's key as bob is shown the pins %q", got)
	}
}

// TestActivityPubObjectBlockedRequester: a post addressed to a person, or to
// the followers they are among, is not given to them once the user blocks
// them or their domain: someone blocked is named by nothing. A post for
// everyone still is.
func TestActivityPubObjectBlockedRequester(t *testing.T) {
	alice, bob, carol, get := activitypub_addressed_env(t)
	if code, _ := get(carol, "/~f1/p3"); code != http.StatusOK {
		t.Fatalf("CONTROL: carol, named, asking for p3: %d", code)
	}
	if code, _ := get(bob, "/~f1/p2"); code != http.StatusOK {
		t.Fatalf("CONTROL: bob, a follower, asking for p2: %d", code)
	}
	user := db_user(alice, "user")
	user.exec("insert into blocked (actor, created) values (?, 1)", carol.id)
	if code, _ := get(carol, "/~f1/p3"); code != http.StatusNotFound {
		t.Errorf("THE POINT: carol, named and blocked, asking for p3: %d, want 404", code)
	}
	if code, _ := get(carol, "/~f1/p3/activity"); code != http.StatusNotFound {
		t.Errorf("THE POINT: carol, named and blocked, asking for p3's activity: %d, want 404", code)
	}
	if code, _ := get(bob, "/~f1/p2"); code != http.StatusOK {
		t.Errorf("CONTROL: bob, a follower not blocked, asking for p2: %d", code)
	}
	if err := block_add(user, "remote.example"); err != nil {
		t.Fatal(err)
	}
	if code, _ := get(bob, "/~f1/p2"); code != http.StatusNotFound {
		t.Errorf("THE POINT: bob, a follower on a blocked domain, asking for p2: %d, want 404", code)
	}
	if code, _ := get(nil, "/~f1/p1"); code != http.StatusOK {
		t.Errorf("a post for everyone: %d", code)
	}
}

// TestActorIdsStayTheirUsers: an account id is public in its actor's address,
// so a user naming another's - in a restore bundle, say - neither takes the
// actor row over, live or a tombstone, nor tombstones it by removing an
// account of that id; a user's own registration and removal go on as before.
func TestActorIdsStayTheirUsers(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if err := actor_register(root, "f1", "fediverse", "example.com", "root"); !restore_test_refused(err, "errors.identity_taken", http.StatusConflict) {
		t.Errorf("THE POINT: another user registering alice's account id = %v, want refused", err)
	}
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Handle != "alice" {
		t.Errorf("THE POINT: alice's actor after another's registration = %+v", a)
	}
	if err := actor_remove(root, "f1"); err != nil {
		t.Fatal(err)
	}
	if a := actor_get("f1"); a == nil || a.Deleted != 0 {
		t.Errorf("THE POINT: another user's removal tombstoned alice's actor: %+v", a)
	}
	if err := actor_remove(alice, "f1"); err != nil {
		t.Fatal(err)
	}
	if a := actor_get("f1"); a == nil || a.Deleted == 0 || a.Key == "" {
		t.Fatalf("CONTROL: her own removal = %+v", a)
	}
	if err := actor_register(root, "f1", "fediverse", "example.com", "root"); err == nil {
		t.Error("THE POINT: another user took alice's tombstone")
	}
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Deleted == 0 || a.Key == "" {
		t.Errorf("THE POINT: alice's tombstone after another's registration = %+v", a)
	}
	if err := actor_register(alice, "f1", "fediverse", "example.com", "alicia"); err != nil {
		t.Fatal(err)
	}
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Deleted != 0 || a.Handle != "alicia" {
		t.Errorf("her own registration again = %+v", a)
	}
}

// TestRestoreForeignActorDropped: a restore bundle whose hosted account
// carries another user's account id carries nothing of it over - not on a
// handle held again here, and not moved here from the old server when its
// user asks, which is refused as the identity's being another's, without the
// old server asked - and the other user's actor stays theirs. A fediverse
// account moves here only with the private half of the key the old server
// serves, not a copy of its public half: the move is refused as the account's
// being elsewhere. A refused move leaves the account waiting and the name as
// it was.
func TestRestoreForeignActorDropped(t *testing.T) {
	served := func(t *testing.T, public string) *int {
		t.Helper()
		fetched := new(int)
		saved := resolve_fetch
		resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
			if address == "https://old.example/~f1" {
				*fetched++
				return []byte(`{"id":"https://old.example/~f1","type":"Person","preferredUsername":"alice","inbox":"https://old.example/~f1/inbox","publicKey":{"id":"https://old.example/~f1#main-key","owner":"https://old.example/~f1","publicKeyPem":` + json_encode(public) + `}}`), nil
			}
			return nil, &resolve_refusal{Status: 404}
		}
		t.Cleanup(func() { resolve_fetch = saved })
		return fetched
	}
	moved := func(t *testing.T, alice *User) {
		t.Helper()
		data := account_data(account_hosted_get(alice, "f1"))
		data["domain"] = "old.example"
		db_user(alice, "user").account_set("f1", map[string]any{"data": json_encode(data), "identifier": "@alice@old.example"})
		db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
		// The name its user would move it onto, held here.
		db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alice', ?, '', 'handle', 1)", alice.UID)
		// As restore_addresses leaves it, its handle having stayed behind.
		if err := db_user(alice, "user").account_data_set("f1", map[string]any{"restoring": map[string]any{"name": "alice"}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name    string
		setup   func(t *testing.T, alice *User, root *User) *int
		owner   string
		refusal string
	}{
		{"on a handle held again", func(t *testing.T, alice *User, root *User) *int {
			networks_database().exec("update actors set user=?, handle='root' where id='f1'", root.UID)
			return nil
		}, "u-root", ""},
		{"moved from the old server", func(t *testing.T, alice *User, root *User) *int {
			networks_database().exec("update actors set user=?, handle='root' where id='f1'", root.UID)
			moved(t, alice)
			return served(t, keypair_get(alice, "f1", key_signing).Public)
		}, "u-root", "errors.identity_taken"},
		{"moved with a forged key", func(t *testing.T, alice *User, root *User) *int {
			networks_database().exec("delete from actors")
			key := keypair_get(alice, "f1", key_signing)
			_, other, err := key_generate(key_rsa)
			if err != nil {
				t.Fatal(err)
			}
			db_user(alice, "user").exec("update keys set private=? where account='f1' and kind=?", other, key_signing)
			moved(t, alice)
			return served(t, key.Public)
		}, "", "errors.account_elsewhere"},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			root := user_by_uid("u-root")
			db_user(alice, "user").exec("delete from accounts where id='b1'")
			fetched := c.setup(t, alice, root)
			restore_hosted(alice)
			if c.refusal == "" {
				if account_hosted_get(alice, "f1") != nil || keypair_get(alice, "f1", key_signing) != nil {
					t.Errorf("THE POINT: %s, the account was carried over", c.name)
				}
			} else {
				err := restore_ask(alice, "f1", "alice", "example.com")
				if !restore_test_refused(err, c.refusal, http.StatusConflict) {
					t.Errorf("THE POINT: %s, the move = %v, want %s", c.name, err, c.refusal)
				}
				if row := account_hosted_get(alice, "f1"); row == nil || !atproto_restoring(row) || account_data(row)["domain"] != "old.example" {
					t.Errorf("THE POINT: %s, the refused move changed the account: %v", c.name, row)
				}
			}
			if a := actor_get("f1"); c.owner == "" && a != nil {
				t.Errorf("THE POINT: %s, the account is an actor here: %+v", c.name, a)
			} else if c.owner != "" && (a == nil || a.User != c.owner || a.Deleted != 0 || a.Handle != "root") {
				t.Errorf("THE POINT: %s, root's actor = %+v", c.name, a)
			}
			// The name it would move onto, held before, is left as it was:
			// neither released nor given an account.
			if h := handle_get("example.com", "alice"); c.name != "on a handle held again" && (h == nil || h.User != alice.UID || account_hosted(alice, "fediverse", "example.com", "alice") != nil) {
				t.Errorf("THE POINT: %s, the name it would move onto = %+v", c.name, h)
			}
			if fetched != nil && c.owner != "" && *fetched != 0 {
				t.Errorf("THE POINT: %s, the old server was asked for an account whose id is another's", c.name)
			}
		})
	}
}

// TestActivityPubRebuildKeepsOthers: the rebuild takes no other user's actor
// row for an account id the user's own accounts name, and registers nothing
// for such an account, nor for a Bluesky account restored here and not moved.
func TestActivityPubRebuildKeepsOthers(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	db := networks_database()
	db.exec("delete from actors")
	db.exec("insert into actors (id, user, domain, handle, network, created) values ('f1', ?, 'example.com', 'root', 'fediverse', 1)", root.UID)
	actors_rebuild()
	if a := actor_get("f1"); a == nil || a.User != root.UID || a.Handle != "root" {
		t.Errorf("THE POINT: root's actor after the rebuild = %+v", a)
	}

	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"did": "did:plc:alicerestoring", "restoring": map[string]any{"name": "alice"}, "deactivated": true}); err != nil {
		t.Fatal(err)
	}
	actors_rebuild()
	if a := actor_get("b1"); a != nil {
		t.Errorf("THE POINT: a Bluesky account not moved here is an actor after the rebuild: %+v", a)
	}
	if n := db.integer("select count(*) from identities where did='did:plc:alicerestoring'"); n != 0 {
		t.Errorf("THE POINT: a Bluesky account not moved here has its identity registered after the rebuild")
	}

	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"did": "did:plc:aliceforeign", "restoring": nil, "deactivated": nil}); err != nil {
		t.Fatal(err)
	}
	db.exec("insert into actors (id, user, domain, handle, network, created) values ('b1', ?, 'example.com', 'root', 'bluesky', 1)", root.UID)
	actors_rebuild()
	if a := actor_get("b1"); a == nil || a.User != root.UID {
		t.Errorf("THE POINT: root's Bluesky actor after the rebuild = %+v", a)
	}
	if n := db.integer("select count(*) from identities where did='did:plc:aliceforeign'"); n != 0 {
		t.Errorf("THE POINT: an account whose id is another's has its identity registered after the rebuild")
	}
}

// TestActivityPubRemoveOthersActor: removing an account ends only the user's
// own fediverse actor. Root's restored Bluesky account named by its bundle
// as alice's fediverse account f1, with a follower of its own, goes without a
// Delete naming alice's actor being queued, and leaves her actor, her
// activities waiting and her copies as they were; nor is his own actor
// under a Bluesky account's id ended as a fediverse one. Removing alice's
// account takes her waiting activities and no other user's.
func TestActivityPubRemoveOthersActor(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	networks := networks_database()
	networks.exec("insert into inbound (id, user, account, actor, type, body, created) values ('i1', ?, 'f1', 'https://remote.example/u/bob', 'Create', '{}', 1)", alice.UID)
	networks.exec("insert into copies (object, account, actor, created) values ('https://remote.example/o/1', 'f1', 'https://remote.example/u/bob', 1)")
	db := db_user_brief(root, "user")
	for _, id := range []string{"f1", "x1"} {
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'bluesky', '', 'rooty.example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\",\"deactivated\":true,\"restoring\":{\"name\":\"rooty\"}}', 1, 1)", id)
		db.exec("insert into followers (account, actor, inbox, shared, created) values (?, 'https://remote.example/u/carol', 'https://remote.example/u/carol/inbox', 'https://remote.example/inbox', 1)", id)
	}
	if err := keypairs_create(root, "x1", "fediverse"); err != nil {
		t.Fatal(err)
	}
	// His own actor under x1, a fediverse one, however it came to be.
	actor_register(root, "x1", "fediverse", "example.com", "rooty")

	if err := activitypub_account_remove(root, "f1"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"f1", "x1"} {
		if err := account_hosted_gone(root, account_hosted_get(root, id)); err != nil {
			t.Fatal(err)
		}
	}
	if n := networks.integer("select count(*) from deliveries"); n != 0 {
		t.Errorf("THE POINT: %d Deletes queued for an actor not the user's own fediverse one", n)
	}
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Deleted != 0 {
		t.Errorf("THE POINT: alice's actor = %+v", a)
	}
	if a := actor_get("x1"); a == nil || a.Deleted != 0 {
		t.Errorf("THE POINT: a Bluesky account's actor was ended as a fediverse one: %+v", a)
	}
	if n := networks.integer("select count(*) from inbound where account='f1'"); n != 1 {
		t.Errorf("THE POINT: alice's waiting activities went with another user's account: %d left", n)
	}
	if n := networks.integer("select count(*) from copies where account='f1'"); n != 1 {
		t.Errorf("THE POINT: alice's copies went with another user's account: %d left", n)
	}

	networks.exec("insert into inbound (id, user, account, actor, type, body, created) values ('i2', ?, 'f1', 'https://remote.example/u/bob', 'Create', '{}', 1)", root.UID)
	if err := activitypub_account_remove(alice, "f1"); err != nil {
		t.Fatal(err)
	}
	if n := networks.integer("select count(*) from inbound where account='f1' and user=?", alice.UID); n != 0 {
		t.Errorf("CONTROL: alice's own waiting activities stayed: %d", n)
	}
	if n := networks.integer("select count(*) from inbound where account='f1' and user=?", root.UID); n != 1 {
		t.Error("THE POINT: another user's waiting activities went with alice's account")
	}
}

// TestRestoreDropsForeignBluesky: a restored Bluesky account whose id another
// user's actor holds, as a crafted bundle may name, is dropped at the restore
// - its row, keys, repository, follows and rows in the index of follows -
// rather than kept for its user to remove as theirs.
func TestRestoreDropsForeignBluesky(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	db := db_user_brief(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f1', 'bluesky', '', 'rooty.example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\",\"did\":\"did:plc:rootyrootyrootyrootyroot\"}', 1, 1)")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/u/dave', '', 'https://example.com/~f1/follows/1', 1, 1)")
	if err := keypairs_create(root, "f1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	repository_create(root, "f1", "did:plc:rootyrootyrootyrootyroot")
	server_blocked_apply(root, false)
	if err := restore_deactivate(root.UID); err != nil {
		t.Fatal(err)
	}
	restore_hosted(root)
	if row := account_hosted_get(root, "f1"); row != nil {
		t.Errorf("THE POINT: the account named by another user's id was kept: %v", row)
	}
	if keypair_get(root, "f1", key_rotation) != nil || repository_get(root, "f1") != nil {
		t.Error("THE POINT: the dropped account's keys or repository stayed")
	}
	if found, _ := db.exists("select 1 from following where account='f1'"); found {
		t.Error("THE POINT: the dropped account's follows stayed")
	}
	if n := networks_database().integer("select count(*) from follows where user=?", root.UID); n != 0 {
		t.Errorf("THE POINT: %d rows of the dropped account in the index of follows", n)
	}
}

// TestRestoreDropKeepsNoIndex: a restored account dropped with its domain
// takes its rows in the index of follows, which the restore's first pass made,
// with it.
func TestRestoreDropKeepsNoIndex(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	db := db_user_brief(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'fediverse', '', '@rooty@elsewhere.example', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"elsewhere.example\"}', 1, 1)")
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('x1', 'https://remote.example/u/dave', '', 'https://elsewhere.example/~x1/follows/1', 1, 1)")
	server_blocked_apply(root, false)
	if n := networks_database().integer("select count(*) from follows where user=? and account='x1'", root.UID); n != 1 {
		t.Fatalf("CONTROL: the restore's first pass indexed %d of the account's follows", n)
	}
	restore_hosted(root)
	if row := account_hosted_get(root, "x1"); row != nil {
		t.Fatalf("CONTROL: the account staying with its domain was kept: %v", row)
	}
	if n := networks_database().integer("select count(*) from follows where user=? and account='x1'", root.UID); n != 0 {
		t.Errorf("THE POINT: %d rows of the dropped account in the index of follows", n)
	}
}

// TestRestoreHostedAddress: an account a restore carries over on a handle
// held again here takes the address that handle makes, whatever address the
// bundle's row named - another user's, as a crafted bundle may.
func TestRestoreHostedAddress(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	db := db_user_brief(root, "user")
	addresses := map[string]string{}
	for _, a := range []struct{ id, network, named, own string }{
		{"m9", "matrix", "@alice:example.com", "@rooty:example.com"},
		{"x9", "xmpp", "alice@example.com", "rooty@example.com"},
		{"f9", "fediverse", "@alice@example.com", "@rooty@example.com"},
	} {
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, '', ?, '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 1, 1)", a.id, a.network, a.named)
		addresses[a.id] = a.own
	}
	restore_hosted(root)
	for id, address := range addresses {
		if row := account_hosted_get(root, id); row == nil || row_string(row, "identifier") != address {
			t.Errorf("THE POINT: the %s account carried over at %v, want %s", id, row, address)
		}
	}
}

// TestHostedGoneOwnAddress: a hosted account going ends what is kept under
// the address its handle makes, never under the address its row names, which
// a restored bundle writes: a Matrix account naming another user's address
// leaves that user's devices, keys and backups, and an XMPP account naming
// it leaves them in their rooms here.
func TestHostedGoneOwnAddress(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	networks := networks_database()
	for _, user := range []string{"@alice:example.com", "@rooty:example.com"} {
		networks.exec("insert into signing (user, purpose, key) values (?, 'master', 'k')", user)
		networks.exec("insert into backups (user, version, algorithm, auth) values (?, 1, 'a', 'b')", user)
	}
	networks.exec("insert into devices (user, device, created) values ('@alice:example.com', 'SHARED', 1)")
	for _, bare := range []string{"alice@example.com", "rooty@example.com"} {
		networks.exec("insert into occupants (room, address, nick, bare, role) values ('room@rooms.example.com', ?, ?, ?, 'participant')", "room@rooms.example.com/"+bare, bare, bare)
	}
	db := db_user_brief(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m9', 'matrix', '', '@alice:example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 1, 1)")
	encryption_database(root).exec("insert into devices (account, device, created) values ('m9', 'SHARED', 1)")
	if err := accounts_hosted_remove(root, "example.com", "rooty"); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(root, "m9") != nil || account_hosted_get(root, "x9") != nil {
		t.Fatal("CONTROL: the accounts were not removed")
	}
	if n := networks.integer("select count(*) from signing where user='@alice:example.com'") + networks.integer("select count(*) from backups where user='@alice:example.com'"); n != 2 {
		t.Errorf("THE POINT: %d of the other user's 2 Matrix keys and backups left", n)
	}
	if !keyring_known("@alice:example.com", "SHARED") {
		t.Error("THE POINT: the other user's Matrix device was deleted")
	}
	if found, _ := networks.exists("select 1 from occupants where bare='alice@example.com'"); !found {
		t.Error("THE POINT: the other user was taken out of their room")
	}
	if n := networks.integer("select count(*) from signing where user='@rooty:example.com'") + networks.integer("select count(*) from occupants where bare='rooty@example.com'"); n != 0 {
		t.Errorf("CONTROL: %d of what the accounts' own address kept outlived them", n)
	}
}

// TestFollowsIndexOwner: the index of follows is keyed by account and actor,
// not by user, so whose a row is goes by the account's actor: another user's
// rows naming alice's account id are not indexed, and alice's own row takes
// the key from one indexed under another user before, so the shared inbox
// still finds her account.
func TestFollowsIndexOwner(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	dave := "https://remote.example/u/dave"
	networks := networks_database()
	db_user_brief(root, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, '', 'https://example.com/~f1/follows/9', 1, 1)", dave)
	follows_index(root, "", "")
	if n := networks.integer("select count(*) from follows where user=? and account='f1'", root.UID); n != 0 {
		t.Errorf("THE POINT: another user's rows naming alice's account id were indexed: %d", n)
	}

	// One indexed under root before alice's account was an actor here.
	networks.exec("insert or replace into follows (actor, account, user, direction) values (?, 'f1', ?, 'following')", dave, root.UID)
	db_user_brief(alice, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, '', 'https://example.com/~f1/follows/1', 1, 1)", dave)
	follows_index(alice, "f1", dave)
	found := false
	for _, a := range activitypub_followers_of(dave) {
		if a.ID == "f1" && a.User == alice.UID {
			found = true
		}
	}
	if !found {
		t.Error("THE POINT: alice's account following dave is not found from the index")
	}
	if row, _ := networks.row("select user from follows where actor=? and account='f1' and direction='following'", dave); row_string(row, "user") != alice.UID {
		t.Errorf("THE POINT: the row is %v, not alice's", row)
	}
}

// TestAccountAddRefusalTranslated: an account whose actor cannot be recorded
// is refused in the user's language, not with the database's error, and is
// not left behind.
func TestAccountAddRefusalTranslated(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	app := create_external_app("app2")
	permission_grant(root, app.id, "accounts/write")
	thread := create_test_thread(root, app)
	thread.SetLocal("context", context.Background())
	networks := networks_database()
	networks.exec("alter table actors rename to hidden")
	_, err := api_account_add(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("fediverse")}, []sl.Tuple{{sl.String("handle"), sl.String("rooty")}, {sl.String("domain"), sl.String("example.com")}})
	networks.exec("alter table hidden rename to actors")
	if !restore_test_refused(err, "errors.account_unreadable", http.StatusInternalServerError) {
		t.Errorf("THE POINT: the account was refused as %v", err)
	}
	if row := account_hosted(root, "fediverse", "example.com", "rooty"); row != nil {
		t.Errorf("CONTROL: the refused account was left behind: %v", row)
	}
}

// TestAccountAddOneHostedAccountPerHandle: "this handle already has an account
// on this network" was a read, then an insert some statements later, so two
// adds for one handle that overlapped - a double submit - both passed and
// made two accounts on one address. The check and the making are one step.
func TestAccountAddOneHostedAccountPerHandle(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	h, err := handle_reserve(root, "example.com", "rootier", "handle")
	if err != nil {
		t.Fatal(err)
	}
	app := create_external_app("app2")
	permission_grant(root, app.id, "accounts/write")
	const adds = 6
	// Each add that passes the check waits there for the others, up to a
	// limit: unserialised, every add passes it before any makes an account.
	var arrived atomic.Int32
	account_hosted_checked = func() {
		arrived.Add(1)
		for limit := time.Now().Add(300 * time.Millisecond); arrived.Load() < adds && time.Now().Before(limit); {
			time.Sleep(time.Millisecond)
		}
	}
	t.Cleanup(func() { account_hosted_checked = func() {} })
	overlap := func(name string, add func() error) {
		arrived.Store(0)
		var made atomic.Int32
		var wait sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < adds; i++ {
			wait.Add(1)
			go func() {
				defer wait.Done()
				<-start
				if add() == nil {
					made.Add(1)
				}
			}()
		}
		close(start)
		wait.Wait()
		if arrived.Load() == 0 {
			t.Fatalf("CONTROL: %s: no add reached the making of an account", name)
		}
		if n := made.Load(); n != 1 {
			t.Errorf("THE POINT: %s: %d of %d overlapping adds for one handle made an account, want 1", name, n, adds)
		}
	}
	overlap("mochi.account.add", func() error {
		thread := create_test_thread(root, app)
		thread.SetLocal("context", context.Background())
		_, err := api_account_add(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("fediverse")}, []sl.Tuple{{sl.String("handle"), sl.String("rooty")}, {sl.String("domain"), sl.String("example.com")}})
		return err
	})
	overlap("account_hosted_add", func() error {
		_, err := account_hosted_add(root, "matrix", h)
		return err
	})
	if n := len(accounts_hosted(root, "fediverse")); n != 1 {
		t.Errorf("the user has %d fediverse accounts on one handle", n)
	}
	if n := len(accounts_hosted(root, "matrix")); n != 1 {
		t.Errorf("the user has %d matrix accounts on one handle", n)
	}
}

// TestSharedInboxOnAnotherHostFetchesNothing: a delivery to the shared inbox
// of a host this server does not serve (a domain it no longer serves) is
// answered not found before anything is read or fetched, while the same
// delivery on a served domain is taken.
func TestSharedInboxOnAnotherHostFetchesNothing(t *testing.T) {
	_, bob := create_activitypub_test_env(t)
	fetched := 0
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		fetched++
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	body := []byte(json_encode(follow_activity(bob, "https://remote.example/follows/elsewhere")))
	r := httptest.NewRequest("POST", "https://gone.example/~/inbox", bytes.NewReader(body))
	r.Header.Set("Content-Type", activitypub_type)
	if err := signature_sign(r, bob.key_id, bob.private, body); err != nil {
		t.Fatal(err)
	}
	if w := activitypub_request(t, r); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: a shared-inbox delivery on a host not served was answered %d, not 404", w.Code)
	}
	if fetched != 0 {
		t.Errorf("THE POINT: a shared-inbox delivery on a host not served fetched %d documents, want none", fetched)
	}

	if w := signed_post(t, bob, "/~/inbox", follow_activity(bob, "https://remote.example/follows/here"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("control: the shared inbox on a served domain answered %d %s", w.Code, w.Body.String())
	}
}
