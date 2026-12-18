// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// A mastodon_fake is a Mastodon server: registration, the token exchange, the
// account and instance documents, statuses, timelines, notifications and media.
// It keeps every registration made, as a Mastodon server does, and client,
// secret and redirect are the latest's.
type mastodon_fake struct {
	server        *httptest.Server
	lock          sync.Mutex
	registrations int
	clients       map[string]mastodon_fake_registration
	client        string
	secret        string
	redirect      string
	challenge     string
	keys          []string
	polls         int
	exchanges     int      // the token requests it has had
	revokes       int      // the tokens it was asked to revoke, with its registration
	revoked       []string // each token revoked with a registration it holds, as "client token"
	address       string   // the account address verify_credentials answers, when not its own
}

// mastodon_fake_registration is a registration a mastodon_fake holds: the
// client's secret and the redirect it was registered with.
type mastodon_fake_registration struct {
	secret   string
	redirect string
}

// registered reports whether a client, its secret and a redirect are those of
// a registration the fake holds. The caller holds the lock.
func (f *mastodon_fake) registered(client string, secret string, redirect string) bool {
	r, found := f.clients[client]
	return found && r.secret == secret && r.redirect == redirect
}

func create_mastodon_fake(t *testing.T) *mastodon_fake {
	t.Helper()
	f := &mastodon_fake{clients: map[string]mastodon_fake_registration{}}
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Header.Get("Authorization") != "Bearer mtok" {
			answer(w, 401, map[string]any{"error": "The access token is invalid"})
			return false
		}
		return true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/apps", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		if r.Form.Get("client_name") != "Mochi" || r.Form.Get("scopes") != mastodon_scopes || r.Form.Get("redirect_uris") == "" {
			answer(w, 422, map[string]any{"error": "bad registration"})
			return
		}
		f.lock.Lock()
		f.registrations++
		f.client = "cid-" + strings.Repeat("x", f.registrations)
		f.secret = "sec-" + f.client
		f.redirect = r.Form.Get("redirect_uris")
		f.clients[f.client] = mastodon_fake_registration{secret: f.secret, redirect: f.redirect}
		f.lock.Unlock()
		answer(w, 200, map[string]any{"id": "1", "client_id": f.client, "client_secret": f.secret})
	})
	mux.HandleFunc("POST /oauth/revoke", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		f.lock.Lock()
		defer f.lock.Unlock()
		if registration, found := f.clients[r.Form.Get("client_id")]; found && r.Form.Get("client_secret") == registration.secret {
			if r.Form.Get("token") == "mtok" {
				f.revokes++
			}
			f.revoked = append(f.revoked, r.Form.Get("client_id")+" "+r.Form.Get("token"))
		}
		answer(w, 200, map[string]any{})
	})
	mux.HandleFunc("POST /oauth/token", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		f.lock.Lock()
		defer f.lock.Unlock()
		f.exchanges++
		if r.Form.Get("grant_type") != "authorization_code" || r.Form.Get("code") != "code-1" || !f.registered(r.Form.Get("client_id"), r.Form.Get("client_secret"), r.Form.Get("redirect_uri")) || oauth_challenge(r.Form.Get("code_verifier")) != f.challenge {
			answer(w, 400, map[string]any{"error": "invalid_grant", "error_description": "the code or the verifier is wrong"})
			return
		}
		answer(w, 200, map[string]any{"access_token": "mtok", "token_type": "Bearer", "scope": "read write", "created_at": 1})
	})
	mux.HandleFunc("GET /api/v1/accounts/verify_credentials", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		f.lock.Lock()
		address := f.address
		f.lock.Unlock()
		if address == "" {
			address = f.server.URL + "/@alice"
		}
		answer(w, 200, map[string]any{"id": "1", "username": "alice", "acct": "alice", "display_name": "Alice", "url": address, "avatar": f.server.URL + "/a.png"})
	})
	mux.HandleFunc("GET /api/v2/instance", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"domain": fake_host(f.server), "configuration": map[string]any{
			"statuses":          map[string]any{"max_characters": 500, "max_media_attachments": 4},
			"media_attachments": map[string]any{"supported_mime_types": []string{"image/png"}, "image_size_limit": 16777216, "video_size_limit": 103809024, "description_limit": 1500},
		}})
	})
	mux.HandleFunc("POST /api/v1/statuses", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		body := json_body(r)
		f.lock.Lock()
		f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
		f.lock.Unlock()
		answer(w, 200, map[string]any{"id": "101", "url": f.server.URL + "/@alice/101", "content": body["status"], "visibility": body["visibility"]})
	})
	mux.HandleFunc("/api/v1/statuses/", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/v1/statuses/")
		switch {
		case id == "101" && r.Method == "PUT":
			answer(w, 200, map[string]any{"id": "101", "url": f.server.URL + "/@alice/101", "content": json_body(r)["status"]})
		case id == "101" && r.Method == "DELETE":
			answer(w, 200, map[string]any{"id": "101"})
		default:
			answer(w, 404, map[string]any{"error": "Record not found"})
		}
	})
	mux.HandleFunc("GET /api/v1/timelines/home", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("limit") != "40" {
			answer(w, 400, map[string]any{"error": "limit"})
			return
		}
		if r.URL.Query().Get("max_id") == "" {
			w.Header().Set("Link", "<"+f.server.URL+"/api/v1/timelines/home?max_id=8>; rel=\"next\", <"+f.server.URL+"/api/v1/timelines/home?min_id=9>; rel=\"prev\"")
			answer(w, 200, []any{map[string]any{"id": "9"}, map[string]any{"id": "8"}})
			return
		}
		answer(w, 200, []any{})
	})
	mux.HandleFunc("GET /api/v1/accounts/1/statuses", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("exclude_reblogs") != "true" {
			answer(w, 400, map[string]any{"error": "reblogs"})
			return
		}
		answer(w, 200, []any{map[string]any{"id": "101"}})
	})
	mux.HandleFunc("GET /api/v1/notifications", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("limit") != "30" {
			answer(w, 400, map[string]any{"error": "limit"})
			return
		}
		answer(w, 200, []any{map[string]any{"id": "n1", "type": "mention"}})
	})
	mux.HandleFunc("POST /api/v2/media", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		r.ParseMultipartForm(1 << 20)
		file, header, err := r.FormFile("file")
		if err != nil || header.Filename != "cat.png" || header.Header.Get("Content-Type") != "image/png" || r.FormValue("description") != "A cat" {
			answer(w, 422, map[string]any{"error": "bad upload"})
			return
		}
		content, _ := io.ReadAll(file)
		if string(content) != "PNG" {
			answer(w, 422, map[string]any{"error": "bad content"})
			return
		}
		answer(w, 202, map[string]any{"id": "m1", "type": "image", "url": nil})
	})
	mux.HandleFunc("GET /api/v1/media/m1", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		f.lock.Lock()
		f.polls++
		polls := f.polls
		f.lock.Unlock()
		if polls < 2 {
			w.WriteHeader(206)
			return
		}
		answer(w, 200, map[string]any{"id": "m1", "type": "image", "url": f.server.URL + "/media/m1.png"})
	})
	mux.HandleFunc("GET /api/v1/bookmarks", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, []any{map[string]any{"id": "b1"}})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// oauth_hop follows the same-origin hop a link answered, with the session, and
// returns the consent URL the browser is sent to.
func oauth_hop(t *testing.T, provider string, hop string, session string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(hop)
	if err != nil || parsed.Host != "" || parsed.Path != "/_/auth/oauth/"+provider+"/start" {
		t.Fatalf("link answered %q, want the same-origin hop", hop)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", hop, nil)
	c.Request.AddCookie(&http.Cookie{Name: "session", Value: session})
	c.Params = gin.Params{{Key: "provider", Value: provider}}
	web_oauth_start(c)
	location, err := url.Parse(w.Header().Get("Location"))
	if w.Code != http.StatusFound || err != nil {
		t.Fatalf("start answered %d %q", w.Code, w.Header().Get("Location"))
	}
	return location
}

// link_return drives the callback of a link with the query given and returns
// where the browser is sent.
func link_return(provider string, query string, session string) (int, string) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/_/auth/oauth/"+provider+"/callback?"+query, nil)
	if session != "" {
		c.Request.AddCookie(&http.Cookie{Name: "session", Value: session})
	}
	c.Params = gin.Params{{Key: "provider", Value: provider}}
	web_oauth_callback(c)
	return w.Code, w.Header().Get("Location")
}

// TestMastodonHost: the server is read from a host, a pasted address, or an
// account's handle, and anything else is refused.
func TestMastodonHost(t *testing.T) {
	for server, want := range map[string]string{
		"mastodon.social":                      "mastodon.social",
		" Mastodon.Social ":                    "mastodon.social",
		"https://mastodon.social/@alice":       "mastodon.social",
		"@alice@mastodon.social":               "mastodon.social",
		"alice@mastodon.social":                "mastodon.social",
		"@mastodon.social":                     "mastodon.social",
		"https://mastodon.social/@alice@other": "mastodon.social",
		"localhost:8080":                       "",
		"@alice":                               "",
		"alice@":                               "",
		"":                                     "",
	} {
		host, err := mastodon_host(server)
		if want == "" {
			if err == nil {
				t.Errorf("mastodon_host(%q) = %q, want a refusal", server, host)
			}
			continue
		}
		if err != nil || host != want {
			t.Errorf("mastodon_host(%q) = %q, %v; want %q", server, host, err, want)
		}
	}
}

// TestMastodonLink: a Mastodon account links by the server's consent after
// Mochi registers itself there once; the ceremony is bound to the session; the
// token, the account and the server's limits land on the row; a refused
// consent and a callback in another browser both fail safely; the sign-in
// endpoints do not offer the provider; and the account's functions post with
// the idempotency key, edit, delete, read, upload and request.
func TestMastodonLink(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	session := login_create(alice.UID, "", "", "")

	// A server named wrongly is a refusal for the user, not a server fault.
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", "not a server", "target", "/settings/networks")); !refused(err, "errors.link_failed", "invalid server") {
		t.Errorf("THE POINT: a server named wrongly: %v", err)
	}

	begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", "https://"+host+"/", "target", "/settings/networks")))
	hop, _ := begun["url"].(string)
	row, _ := db_open("db/networks.db").row("select id, redirect from clients where host=? and network='mastodon'", host)
	if row == nil || row_string(row, "redirect") != "http://example.com/_/auth/oauth/mastodon/callback" {
		t.Fatalf("registration row = %v", row)
	}
	consent := oauth_hop(t, "mastodon", hop, session)
	q := consent.Query()
	if consent.Host != host || consent.Path != "/oauth/authorize" || q.Get("client_id") != fake.client || q.Get("redirect_uri") != fake.redirect || q.Get("scope") != mastodon_scopes || q.Get("code_challenge_method") != "S256" || q.Get("state") == "" {
		t.Fatalf("consent = %v", consent)
	}
	fake.lock.Lock()
	fake.challenge = q.Get("code_challenge")
	fake.lock.Unlock()
	state := q.Get("state")

	// A callback presented by a browser without the session is refused, and
	// the ceremony is spent.
	other := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
	other_state := oauth_hop(t, "mastodon", other["url"].(string), session).Query().Get("state")
	if code, location := link_return("mastodon", "state="+other_state+"&code=code-1", ""); code != http.StatusFound || !strings.Contains(location, "oauth_error=state_invalid") {
		t.Errorf("callback without the session: %d %q", code, location)
	}
	if code, location := link_return("mastodon", "state="+other_state+"&code=code-1", session); !strings.Contains(location, "state_invalid") {
		t.Errorf("spent ceremony: %d %q", code, location)
	}
	fake.lock.Lock()
	registrations := fake.registrations
	fake.lock.Unlock()
	if registrations != 1 {
		t.Errorf("%d registrations for two ceremonies, want 1", registrations)
	}

	code, location := link_return("mastodon", "state="+state+"&code=code-1", session)
	if code != http.StatusFound || !strings.HasPrefix(location, "/settings/networks?linked=") {
		t.Fatalf("callback: %d %q", code, location)
	}
	id := strings.TrimPrefix(location, "/settings/networks?linked=")
	l := linked_get(alice, id)
	if l == nil || l.get("token") != "mtok" || l.get("server") != host || l.get("account") != "1" || l.identifier != "@alice@"+host || l.label != "Alice" {
		t.Fatalf("linked account = %+v", l)
	}
	limits, _ := l.data["limits"].(map[string]any)
	if limits["characters"] != float64(500) || limits["attachments"] != float64(4) || limits["description"] != float64(1500) {
		t.Errorf("limits = %v", limits)
	}
	present := decoded(t)(api_account_get(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if present["hosted"] != false || present["url"] != fake.server.URL+"/@alice" || present["limits"] == nil || present["token"] != nil {
		t.Errorf("present = %v", present)
	}

	// A refused consent goes back to the target.
	refused := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks?tab=accounts")))
	refused_state := oauth_hop(t, "mastodon", refused["url"].(string), session).Query().Get("state")
	if _, location := link_return("mastodon", "state="+refused_state+"&error=access_denied", session); location != "/settings/networks?tab=accounts&link_error=access_denied" {
		t.Errorf("refused consent: %q", location)
	}

	// A sign-in with a network provider names the account's server
	// (network_login_test.go); without one there is nothing to begin.
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/oauth/mastodon/begin", strings.NewReader("{}"))
	c.Params = gin.Params{{Key: "provider", Value: "mastodon"}}
	web_oauth_begin(c)
	if w.Code != http.StatusBadRequest {
		t.Errorf("begin with a network provider and no server: %d", w.Code)
	}

	// A registration whose redirect has changed is made afresh.
	db_open("db/networks.db").exec("update clients set redirect='http://old/callback' where host=?", host)
	decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
	fake.lock.Lock()
	registrations = fake.registrations
	fake.lock.Unlock()
	if registrations != 2 {
		t.Errorf("%d registrations after the redirect changed, want 2", registrations)
	}

	// The account's functions.
	created := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("status", "Hello", "visibility", "public")}, linked_kwargs("key", "post-1")))
	if created["id"] != "101" || created["url"] != fake.server.URL+"/@alice/101" || created["data"].(map[string]any)["content"] != "Hello" {
		t.Errorf("create = %v", created)
	}
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("status", "Hello")}, linked_kwargs("key", "post-1")))
	fake.lock.Lock()
	keys := append([]string{}, fake.keys...)
	fake.lock.Unlock()
	if len(keys) != 1 || keys[0] != "post-1" {
		t.Errorf("statuses posted = %v, want one with the key", keys)
	}
	updated := decoded(t)(api_account_object_update(thread, fn, sl.Tuple{sl.String(id), sl.String("101"), object_dict("status", "Edited")}, nil))
	if updated["id"] != "101" || updated["data"].(map[string]any)["content"] != "Edited" {
		t.Errorf("update = %v", updated)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("101")}, nil); err != nil {
		t.Errorf("delete: %v", err)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("404")}, nil); err != nil {
		t.Errorf("delete of a status already gone: %v", err)
	}
	timeline := decoded(t)(api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if items, _ := timeline["items"].([]any); len(items) != 2 || timeline["cursor"] != "8" {
		t.Errorf("timeline = %v", timeline)
	}
	if more := decoded(t)(api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, linked_kwargs("cursor", "8"))); more["cursor"] != "" {
		t.Errorf("timeline end = %v", more)
	}
	if posts := decoded(t)(api_account_posts(thread, fn, sl.Tuple{sl.String(id)}, nil)); len(posts["items"].([]any)) != 1 || posts["cursor"] != "101" {
		t.Errorf("posts = %v", posts)
	}
	if notifications := decoded(t)(api_account_notifications(thread, fn, sl.Tuple{sl.String(id)}, nil)); len(notifications["items"].([]any)) != 1 {
		t.Errorf("notifications = %v", notifications)
	}
	saved := mastodon_upload_wait
	mastodon_upload_wait = 5 * 1e9
	defer func() { mastodon_upload_wait = saved }()
	upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String(id), sl.Bytes("PNG"), sl.String("image/png")}, linked_kwargs("name", "cat.png", "description", "A cat")))
	if upload["id"] != "m1" || upload["url"] != fake.server.URL+"/media/m1.png" {
		t.Errorf("upload = %v", upload)
	}
	requested := decoded(t)(api_account_request(thread, fn, sl.Tuple{sl.String(id), sl.String("GET"), sl.String("v1/bookmarks")}, nil))
	if data, _ := requested["data"].([]any); len(data) != 1 {
		t.Errorf("request = %v", requested)
	}
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test = %v", tested)
	}
}

// TestMastodonRegistrationEachDomain: each domain the server serves has a
// registration of its own on a Mastodon server, since the server checks the
// redirect against it: a link begun on a second domain registers anew and
// leaves the first domain's registration, so a link under way there still
// completes, and a later link on either domain registers nothing more.
func TestMastodonRegistrationEachDomain(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	session := login_create(alice.UID, "", "", "")
	oauth_served_domain("social.example")
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	link := func(address string) url.Values {
		t.Helper()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", address, nil)
		thread.SetLocal("action", &Action{web: c})
		begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
		return oauth_hop(t, "mastodon", begun["url"].(string), session).Query()
	}
	registrations := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.registrations
	}

	first := link("http://example.com/settings/-/networks/link")
	second := link("http://social.example/settings/-/networks/link")
	if first.Get("redirect_uri") != "http://example.com/_/auth/oauth/mastodon/callback" || second.Get("redirect_uri") != "http://social.example/_/auth/oauth/mastodon/callback" {
		t.Fatalf("redirects = %q and %q, want each domain's own", first.Get("redirect_uri"), second.Get("redirect_uri"))
	}
	if first.Get("client_id") == second.Get("client_id") || registrations() != 2 {
		t.Errorf("clients %q and %q after %d registrations, want one for each domain", first.Get("client_id"), second.Get("client_id"), registrations())
	}
	rows, _ := db_open("db/networks.db").rows("select id, redirect from clients where host=? and network='mastodon'", host)
	if len(rows) != 2 {
		t.Errorf("THE POINT: %d registrations kept for two domains, want 2: %v", len(rows), rows)
	}

	for _, begun := range []struct {
		name  string
		query url.Values
	}{{"first", first}, {"second", second}} {
		fake.lock.Lock()
		fake.challenge = begun.query.Get("code_challenge")
		fake.lock.Unlock()
		if code, location := link_return("mastodon", "state="+begun.query.Get("state")+"&code=code-1", session); code != http.StatusFound || !strings.HasPrefix(location, "/settings/networks?linked=") {
			t.Errorf("THE POINT: the link begun on the %s domain, with both begun: %d %q", begun.name, code, location)
		}
	}

	if again := link("http://example.com/settings/-/networks/link"); again.Get("client_id") != first.Get("client_id") {
		t.Errorf("a later link on the first domain names client %q, want its registration's %q", again.Get("client_id"), first.Get("client_id"))
	}
	if again := link("http://social.example/settings/-/networks/link"); again.Get("client_id") != second.Get("client_id") {
		t.Errorf("a later link on the second domain names client %q, want its registration's %q", again.Get("client_id"), second.Get("client_id"))
	}
	if n := registrations(); n != 2 {
		t.Errorf("%d registrations after later links on both domains, want 2", n)
	}
}

// TestMastodonRegistrationsBounded: no more than
// mastodon_registrations_maximum registrations are kept on one Mastodon
// server, and a new redirect is never refused for them. Making a new one
// puts out those for a redirect oauth_redirect no longer builds - in other
// letters, with a trailing dot or a port the server does not serve on, over
// HTTPS it does not serve, on a name only a wildcard row matches, on a
// domain no longer served, or none - then the least recently used past the
// bound, a registration used again counting as used then. Another server's
// registrations are its own.
func TestMastodonRegistrationsBounded(t *testing.T) {
	create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	ctx := t.Context()
	saved := web_https
	web_https = false
	t.Cleanup(func() { web_https = saved })
	t.Setenv("MOCHI_WEB_PORTS", "80,8080")
	setting_set("oauth_public_url", "")
	db := db_open("db/networks.db")
	oauth_served_domain("*.wild.example")
	redirect := func(authority string) string { return "http://" + authority + "/_/auth/oauth/mastodon/callback" }
	insert := func(host string, redirect string, used int) {
		db.exec("insert into clients (host, network, redirect, id, secret, created, used) values (?, 'mastodon', ?, ?, 's', 1, ?)", host, redirect, "c-"+redirect, used)
	}
	// The bound's worth that oauth_redirect builds, the first least
	// recently used, and one on a port the server serves on.
	for i := range mastodon_registrations_maximum - 1 {
		name := "d" + strconv.Itoa(i) + ".example"
		oauth_served_domain(name)
		insert(host, redirect(name), i+1)
	}
	insert(host, redirect("d0.example:8080"), 1000)
	stale := []string{redirect("D1.EXAMPLE"), redirect("d1.example."), redirect("d1.example:9999"), "https://d1.example/_/auth/oauth/mastodon/callback", redirect("x.wild.example"), redirect("gone.example"), ""}
	for _, r := range stale {
		insert(host, r, 2000)
		insert("other.example", r, 2000)
	}
	for _, r := range []string{redirect("d0.example"), redirect("d0.example:8080")} {
		if !oauth_built("mastodon", r) {
			t.Fatalf("CONTROL: %s is not one oauth_redirect builds", r)
		}
	}
	registrations := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.registrations
	}
	if id, _, err := mastodon_client(ctx, nil, host, redirect("d0.example")); err != nil || id != "c-"+redirect("d0.example") || registrations() != 0 {
		t.Fatalf("CONTROL: a redirect registered already = %q %v, after %d asked", id, err, registrations())
	}
	oauth_served_domain("new.example")
	if id, _, err := mastodon_client(ctx, nil, host, redirect("new.example")); err != nil || id == "" || registrations() != 1 {
		t.Fatalf("THE POINT: a registration past the bound = %q %v, after %d asked, want it made", id, err, registrations())
	}
	kept := map[string]bool{}
	rows, _ := db.rows("select redirect from clients where host=? and network='mastodon'", host)
	for _, row := range rows {
		kept[row_string(row, "redirect")] = true
	}
	if len(rows) != mastodon_registrations_maximum {
		t.Errorf("THE POINT: %d registrations kept on the server, want %d", len(rows), mastodon_registrations_maximum)
	}
	for _, r := range stale {
		if kept[r] {
			t.Errorf("THE POINT: the registration for %q, which oauth_redirect no longer builds, is kept", r)
		}
	}
	if kept[redirect("d1.example")] {
		t.Error("THE POINT: the least recently used registration is kept past the bound")
	}
	for _, r := range []string{redirect("new.example"), redirect("d0.example"), redirect("d0.example:8080"), redirect("d2.example")} {
		if !kept[r] {
			t.Errorf("THE POINT: the registration for %s went", r)
		}
	}
	if n := db.integer("select count(*) from clients where host='other.example' and network='mastodon'"); n != len(stale) {
		t.Errorf("another server's registrations number %d, want the %d it held", n, len(stale))
	}
}

// TestMastodonUnlinkRevokes: a linked account records the registration that
// issued its token, the trim keeps that registration while the account cites
// it, and unlinking ends the token on its server with that registration and
// lets the trim have the registration again.
func TestMastodonUnlinkRevokes(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	session := login_create(alice.UID, "", "", "")
	begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
	q := oauth_hop(t, "mastodon", begun["url"].(string), session).Query()
	fake.lock.Lock()
	fake.challenge = q.Get("code_challenge")
	client := fake.client
	fake.lock.Unlock()
	_, location := link_return("mastodon", "state="+q.Get("state")+"&code=code-1", session)
	id := strings.TrimPrefix(location, "/settings/networks?linked=")
	if l := linked_get(alice, id); l == nil || l.get("token") != "mtok" || l.get("client") != client {
		t.Fatalf("THE POINT (recorded): the linked account %+v names no registration, want %q", l, client)
	}
	networks := db_open("db/networks.db")
	if n := networks.integer("select count(*) from linked where user=? and account=? and host=? and network='mastodon' and client=?", alice.UID, id, host, client); n != 1 {
		t.Fatalf("THE POINT (cited): %d citations of the registration that issued the token, want 1", n)
	}

	// Made stale: a redirect oauth_redirect no longer builds, and the least
	// recently used, which the trim would otherwise take first.
	networks.exec("update clients set redirect='http://gone.example/_/auth/oauth/mastodon/callback', used=0 where host=? and id=?", host, client)
	networks.exec("insert into clients (host, network, redirect, id, secret, created, used) values (?, 'mastodon', 'http://gone2.example/_/auth/oauth/mastodon/callback', 'uncited', 's', 1, 0)", host)
	mastodon_clients_trim(networks, host)
	if n := networks.integer("select count(*) from clients where host=? and id='uncited'", host); n != 0 {
		t.Error("CONTROL: a stale registration no account cites is kept")
	}
	if n := networks.integer("select count(*) from clients where host=? and id=?", host, client); n != 1 {
		t.Fatal("THE POINT (kept): the trim took the registration a linked account cites, whose secret revokes its token")
	}

	if removed, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || removed != sl.True {
		t.Fatalf("remove = %v %v", removed, err)
	}
	fake.lock.Lock()
	revokes := fake.revokes
	fake.lock.Unlock()
	if revokes != 1 {
		t.Errorf("THE POINT (revoked): %d revocations at the server, want the unlinked account's token ended with its registration", revokes)
	}
	if n := networks.integer("select count(*) from linked where user=? and account=?", alice.UID, id); n != 0 {
		t.Error("THE POINT (released): the unlinked account still cites the registration")
	}
	mastodon_clients_trim(networks, host)
	if n := networks.integer("select count(*) from clients where host=? and id=?", host, client); n != 0 {
		t.Error("THE POINT (released): the stale registration is kept after the account citing it was unlinked")
	}
}

// TestMastodonRelinkRevokesTheReplacedToken: linking an account again replaced
// its token in the account's data and left the old one standing on the
// server, with nothing kept to end it. The token a link replaces is revoked
// with the registration that issued it; one the server issued again unchanged
// is not.
func TestMastodonRelinkRevokesTheReplacedToken(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	session := login_create(alice.UID, "", "", "")
	link := func() string {
		t.Helper()
		begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
		q := oauth_hop(t, "mastodon", begun["url"].(string), session).Query()
		fake.lock.Lock()
		fake.challenge = q.Get("code_challenge")
		fake.lock.Unlock()
		_, location := link_return("mastodon", "state="+q.Get("state")+"&code=code-1", session)
		return strings.TrimPrefix(location, "/settings/networks?linked=")
	}
	revoked := func() string {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return strings.Join(fake.revoked, ", ")
	}

	id := link()
	fake.lock.Lock()
	client := fake.client
	fake.lock.Unlock()
	if l := linked_get(alice, id); l == nil || l.get("token") != "mtok" || l.get("client") != client {
		t.Fatalf("CONTROL: the first link stored %+v", l)
	}

	// The server issues the same token again: there is nothing to end.
	if again := link(); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	if r := revoked(); r != "" {
		t.Errorf("THE POINT (unchanged): linking again with the token unchanged revoked %q", r)
	}

	// Linked again by another registration, with a new token.
	networks := db_open("db/networks.db")
	other := "http://other.example/_/auth/oauth/mastodon/callback"
	networks.exec("insert into clients (host, network, redirect, id, secret, created, used) values (?, 'mastodon', ?, 'cid-other', 'sec-other', ?, ?)", host, other, now(), now())
	fake.lock.Lock()
	fake.clients["cid-other"] = mastodon_fake_registration{secret: "sec-other", redirect: other}
	fake.lock.Unlock()
	address := fake.server.URL + "/@alice"
	profile := &linked_profile{ID: address, Address: "@alice@" + host, Name: "Alice", URL: address, Server: host}
	row := linked_store(alice, "mastodon", profile, map[string]any{"token": "mtok-2", "client": "cid-other", "scopes": []string{"read", "write"}, "refreshed": now()})
	if row_string(row, "id") != id {
		t.Fatalf("CONTROL: the new token was stored in account %q, want %q", row_string(row, "id"), id)
	}
	// The replaced token is revoked on a goroutine of its own, while the
	// registration that issued it, cited by no account now, is the trim's to
	// take: the secret that revokes it was read as the link was stored.
	networks.exec("update clients set redirect='http://gone.example/_/auth/oauth/mastodon/callback', used=0 where host=? and id=?", host, client)
	mastodon_clients_trim(networks, host)
	if n := networks.integer("select count(*) from clients where host=? and id=?", host, client); n != 0 {
		t.Errorf("CONTROL: the trim kept the registration no account cites")
	}
	linked_endings.Wait()
	if r := revoked(); r != client+" mtok" {
		t.Errorf("THE POINT (replaced): revoked %q, want the replaced token ended once with the registration that issued it, %q", r, client)
	}
	if n := networks.integer("select count(*) from linked where user=? and account=? and client='cid-other'", alice.UID, id); n != 1 {
		t.Error("CONTROL: the account does not cite the registration that issued its new token")
	}
}

// TestMastodonMobileLink: a native app's link runs the consent in the system
// browser and lands the account at the exchange, with nothing stored before.
func TestMastodonMobileLink(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	verifier := strings.Repeat("v", 43)

	begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/", "scheme", "mochi", "challenge", oauth_challenge(verifier))))
	consent, err := url.Parse(begun["url"].(string))
	if err != nil || consent.Host != host || begun["nonce"] == "" {
		t.Fatalf("mobile link answered %v", begun)
	}
	q := consent.Query()
	fake.lock.Lock()
	fake.challenge = q.Get("code_challenge")
	fake.lock.Unlock()
	code, location := link_return("mastodon", "state="+q.Get("state")+"&code=code-1", "")
	if code != http.StatusFound || !strings.HasPrefix(location, "mochi:oauth-link-return?") {
		t.Fatalf("mobile callback: %d %q", code, location)
	}
	returned, _ := url.Parse(location)
	if returned.Query().Get("nonce") != begun["nonce"] || returned.Query().Get("code") == "" {
		t.Errorf("deep link = %q", location)
	}
	if rows, _ := db_user(alice, "user").rows("select id from accounts where type='mastodon'"); len(rows) != 0 {
		t.Error("the account was stored before the exchange")
	}
	stash, _ := db_open("db/sessions.db").row("select data from ceremonies where id=? and type='oauth_exchange'", returned.Query().Get("code"))
	if stash == nil || !strings.Contains(row_string(stash, "data"), `"linked":true`) {
		t.Errorf("stash = %v", stash)
	}
}

// TestMastodonStepupProvesTheBeginningSession: a step-up through a linked
// Mastodon account accrues to the session that began it, and only on that
// session's own device. A web return proves it only in a browser holding that
// session; a native app's return, from a browser that holds none, carries a
// code the app redeems from the beginning session.
func TestMastodonStepupProvesTheBeginningSession(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_mastodon_fake(t)
	subject := fake.server.URL + "/@alice"
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, created) values (?, 'mastodon', ?, 1)", alice.UID, subject)
	sessions := db_open("db/sessions.db")
	cookie := login_create(alice.UID, "", "", "")
	began := session_hash(cookie)
	challenge := strings.Repeat("c", 43)

	begin := func(scheme string) (oauth_state, string) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/settings/-/user/account/oauth/verify/begin", nil)
		consent, nonce, err := linked_reauthentication_begin(c, oauth_providers()["mastodon"], alice, challenge, began, scheme)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		_, st := oauth_only_ceremony(t)
		sessions.exec("delete from ceremonies where type='oauth'")
		if st.Session != began {
			t.Errorf("THE POINT: the ceremony recorded session %q, want the beginning one", st.Session)
		}
		address, err := url.Parse(consent)
		if err != nil || address.Query().Get("code_challenge") == "" {
			t.Fatalf("consent = %q", consent)
		}
		fake.lock.Lock()
		fake.challenge = address.Query().Get("code_challenge")
		fake.lock.Unlock()
		return st, nonce
	}
	callback := func(st oauth_state, cookies ...*http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		back := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(back)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/mastodon/callback", nil)
		for _, each := range cookies {
			c.Request.AddCookie(each)
		}
		linked_reauthenticate(c, "mastodon", &st, alice.UID, "code-1", "")
		return back
	}
	proved := func() bool {
		found, _ := sessions.exists("select 1 from reauthentication where user=? and methods like '%oauth%'", alice.UID)
		return found
	}

	// A web return in a browser holding no session of ours proves nothing.
	st, _ := begin("")
	callback(st)
	if proved() {
		t.Error("THE POINT: a consent finished in a browser without the beginning session proved it")
	}

	// The same return in the browser holding the beginning session proves it.
	st, _ = begin("")
	callback(st, &http.Cookie{Name: "session", Value: cookie})
	if found, _ := sessions.exists("select 1 from reauthentication where user=? and session=? and methods like '%oauth%'", alice.UID, began); !found {
		t.Error("THE POINT: the proof did not accrue to the session that began the step-up")
	}
	sessions.exec("delete from reauthentication")
	sessions.exec("delete from ceremonies")

	// A native return proves nothing by itself: it carries a code to the app.
	st, nonce := begin("mochi")
	if nonce == "" || nonce != st.Return.Nonce {
		t.Fatalf("native begin answered nonce %q, ceremony holds %q", nonce, st.Return.Nonce)
	}
	back := callback(st)
	location, err := url.Parse(back.Header().Get("Location"))
	if back.Code != http.StatusFound || err != nil || location.Scheme != "mochi" || location.Opaque != oauth_verify_return {
		t.Fatalf("native return = %d %q, want a redirect to mochi:%s", back.Code, back.Header().Get("Location"), oauth_verify_return)
	}
	code := location.Query().Get("code")
	if code == "" || location.Query().Get("nonce") != nonce {
		t.Fatalf("native return %q carries no code or the wrong nonce", back.Header().Get("Location"))
	}
	if proved() {
		t.Error("THE POINT: the native return proved the step-up before the app redeemed its code")
	}
	result := oauth_reauthentication_redeem(alice, began, challenge, code)
	if result == nil {
		t.Fatal("THE POINT: the beginning session could not redeem the native return's code")
	}
	if found, _ := sessions.exists("select 1 from reauthentication where user=? and session=? and methods like '%oauth%'", alice.UID, began); !found {
		t.Errorf("redeem answered %v, and the oauth factor did not accrue to the beginning session", result)
	}
}
