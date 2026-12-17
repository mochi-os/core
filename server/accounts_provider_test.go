// Mochi server: provider accounts - the identity a sign-in link names, the
// grants it gathers, and the ceremony that gathers them
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"golang.org/x/oauth2"
)

// TestAccountProvidersOfferConfiguredOauthOnly: an OAuth provider the server
// has no client for cannot be connected, so it is not offered; a configured
// one is, with the oauth flow and its capabilities.
func TestAccountProvidersOfferConfiguredOauthOnly(t *testing.T) {
	create_test_users_db(t)
	setup_settings_test_schema()
	load_core_labels()
	list := func() map[string]map[string]any {
		out, err := api_account_providers(&sl.Thread{}, sl.NewBuiltin("mochi.account.providers", api_account_providers), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		by := map[string]map[string]any{}
		for _, p := range sl_decode(out).([]any) {
			pm := p.(map[string]any)
			by[pm["type"].(string)] = pm
		}
		return by
	}
	before := list()
	if _, offered := before["google"]; offered {
		t.Error("google offered with no client configured")
	}
	if p := before["caldav"]; p == nil || p["flow"] != "form" {
		t.Errorf("caldav = %v, want a form provider", p)
	}
	if p := before["apple"]; p == nil || len(p["fields"].([]any)) != 3 {
		t.Errorf("apple = %v, want three fields", p)
	}
	setting_set("oauth_google_client_id", "id")
	setting_set("oauth_google_client_secret", "secret")
	after := list()
	p := after["google"]
	if p == nil || p["flow"] != "oauth" {
		t.Fatalf("google = %v, want an oauth provider", p)
	}
	capabilities := p["capabilities"].([]any)
	if len(capabilities) != 2 || capabilities[0] != "login" || capabilities[1] != "calendar" {
		t.Errorf("google capabilities = %v", capabilities)
	}
}

// TestAccountLinkMakesTheAccount: linking an identity for sign-in creates
// the connected account it is, holding the sign-in capability; unlinking
// removes it unless a grant still lives on it.
func TestAccountLinkMakesTheAccount(t *testing.T) {
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	if user == nil {
		t.Fatal("no test user")
	}
	if !oauth_link_apply("github", &oauth_profile{Subject: "sub-1", Email: "link@example.com", Name: "Link"}, "u-link") {
		t.Fatal("link refused")
	}
	db := db_user(user, "user")
	row, _ := db.row("select id, type, label, identifier, data from accounts where type='github'")
	if row == nil || row["identifier"] != "sub-1" || row["label"] != "link@example.com" {
		t.Fatalf("account after link = %v", row)
	}
	if granted := account_granted(user, row); len(granted) != 1 || granted[0] != "login" {
		t.Errorf("granted = %v, want [login]", granted)
	}
	// Linking again finds the row rather than making a second.
	oauth_link_apply("github", &oauth_profile{Subject: "sub-1", Email: "link@example.com"}, "u-link")
	if rows, _ := db.rows("select id from accounts where type='github'"); len(rows) != 1 {
		t.Errorf("accounts after a second link = %d, want 1", len(rows))
	}
	// Another user's link to the same identity makes nothing here.
	if oauth_link_apply("github", &oauth_profile{Subject: "sub-1"}, "u-other") {
		t.Error("an identity linked to one user was linked to another")
	}

	// Unlinked with no grant: the row goes.
	account_oauth_unlinked(user, "github", []string{"sub-1"})
	if exists, _ := db.exists("select 1 from accounts where type='github'"); exists {
		t.Error("account survived the unlink with no grant on it")
	}
	// Unlinked with a grant: the row stays, and the sign-in is no longer granted.
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('g1', 'github', '', 'sub-2', ?, 1)", json_encode(map[string]any{"refresh": "r", "scopes": []string{"repo"}}))
	account_oauth_unlinked(user, "github", []string{"sub-2"})
	row, _ = db.row("select id, type, identifier, data from accounts where id='g1'")
	if row == nil {
		t.Fatal("account with a grant did not survive the unlink")
	}
	if granted := account_granted(user, row); len(granted) != 0 {
		t.Errorf("granted after unlink = %v, want none", granted)
	}
}

// TestUnlinkingANetworkSignInLeavesItsAccounts: linking a Mastodon or Bluesky
// account also makes it a way to sign in, and unlinking that sign-in removes
// only the sign-in. The network's accounts stay - the one it signed in with,
// the user's others, and a Bluesky account hosted here - while another
// provider's identity takes its own account row and no other. The identity
// list names the account each network sign-in signs in with.
func TestUnlinkingANetworkSignInLeavesItsAccounts(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role) values ('u-net', 'net@example.com', 'user')")
	user := &User{UID: "u-net", Username: "net@example.com"}
	for i, identity := range [][2]string{{"mastodon", "https://mastodon.example/@alice"}, {"bluesky", "did:plc:alice"}, {"github", "gh-1"}} {
		users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-net', ?, ?, 'net@example.com', 1, 'Alice', ?)", identity[0], identity[1], i+1)
	}
	db := db_user(user, "user")
	for _, account := range []struct{ id, kind, identifier, data string }{
		{"m1", "mastodon", "@alice@mastodon.example", `{"id":"https://mastodon.example/@alice","server":"https://mastodon.example"}`},
		{"m2", "mastodon", "@bob@other.example", `{"id":"https://other.example/@bob","server":"https://other.example"}`},
		{"b1", "bluesky", "alice.bsky.social", `{"id":"did:plc:alice","server":"bsky.social"}`},
		{"b2", "bluesky", "alice.example.com", `{"hosted":true,"handle":"alice","domain":"example.com"}`},
		{"g1", "github", "gh-1", `{}`},
		{"g2", "github", "gh-2", `{}`},
	} {
		db.exec("insert into accounts (id, type, label, identifier, data, created) values (?, ?, '', ?, ?, 1)", account.id, account.kind, account.identifier, account.data)
	}

	listed := map[string]string{}
	thread := create_test_thread(user, create_internal_app("settings"))
	v, err := api_user_oauth_list(thread, sl.NewBuiltin("mochi.user.oauth.list", api_user_oauth_list), nil, nil)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	list, _ := v.(sl.Indexable)
	for i := 0; list != nil && i < list.Len(); i++ {
		row, _ := list.Index(i).(*sl.Dict)
		provider, _, _ := row.Get(sl.String("provider"))
		account, _, _ := row.Get(sl.String("account"))
		name, _ := sl.AsString(provider)
		listed[name], _ = sl.AsString(account)
	}
	if listed["mastodon"] != "@alice@mastodon.example" || listed["bluesky"] != "alice.bsky.social" || listed["github"] != "" {
		t.Errorf("listed accounts = %v, want mastodon @alice@mastodon.example, bluesky alice.bsky.social, github none", listed)
	}

	for _, provider := range []string{"github", "mastodon", "bluesky"} {
		thread := create_test_thread(user, create_internal_app("settings"))
		if _, err := api_user_oauth_unlink(thread, sl.NewBuiltin("unlink", api_user_oauth_unlink), sl.Tuple{sl.String(provider)}, nil); err != nil {
			t.Fatalf("unlink %s: %v", provider, err)
		}
	}
	if linked, _ := users.exists("select 1 from oauth where user='u-net'"); linked {
		t.Error("a sign-in survived its unlink")
	}
	for _, id := range []string{"m1", "m2", "b1", "b2"} {
		if kept, _ := db.exists("select 1 from accounts where id=?", id); !kept {
			t.Errorf("THE POINT: unlinking a network's sign-in removed its account %s", id)
		}
	}
	if kept, _ := db.exists("select 1 from accounts where id='g1'"); kept {
		t.Error("the unlinked GitHub identity's own account row survived")
	}
	if kept, _ := db.exists("select 1 from accounts where id='g2'"); !kept {
		t.Error("unlinking one GitHub identity removed another's account row")
	}
}

// TestOauthGrantCeremony: a grant asks the provider for the capability's
// scopes beside the identity, offline so a refresh token comes back, on a
// consent the provider shows; the callback routes it to the grant, bound to
// the user's session like a link; and the web begin endpoint cannot ask for it.
func TestOauthGrantCeremony(t *testing.T) {
	oauth_binding_setup(t)
	previous := oauth_grants["github"]
	oauth_grants["github"] = map[string][]string{"calendar": {"repo"}}
	t.Cleanup(func() { oauth_grants["github"] = previous })

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/calendars/-/calendars/grant", nil)
	provider := oauth_providers()["github"]
	session := login_create("u-link", "", "", "")
	hop, _, err := oauth_begin_ceremony(c, provider, "github", "u-link", "/calendars/", "grant", "", "", "", &oauth_grant{capability: "calendar"})
	if err != nil {
		t.Fatal(err)
	}
	// The wizard runs in the shell's iframe, so the grant answers the
	// same-origin hop; the consent is what the hop sends the session to.
	query := oauth_consent_from_hop(t, hop, session).Query()
	if !strings.Contains(query.Get("scope"), "repo") || !strings.Contains(query.Get("scope"), "read:user") {
		t.Errorf("scope = %q, want the identity scopes and the capability's", query.Get("scope"))
	}
	if query.Get("access_type") != "offline" || query.Get("include_granted_scopes") != "true" || query.Get("prompt") != "consent select_account" {
		t.Errorf("grant parameters = %v", query)
	}
	state, st := oauth_only_ceremony(t)
	if st.Mode != "grant" || st.Capability != "calendar" || st.Target != "/calendars/" {
		t.Errorf("ceremony = %+v", st)
	}
	if got := oauth_callback_destination(&st, "u-link"); got != oauth_destination_grant {
		t.Errorf("destination = %q, want grant", got)
	}
	if got := oauth_callback_destination(&st, ""); got != oauth_destination_login {
		t.Errorf("a grant ceremony with no user routes to %q, want login", got)
	}
	// Bound to the session that began it, like a link.
	cb, _ := oauth_callback_context(state)
	if _, _, ok := oauth_callback_ceremony(cb, "github", state); ok {
		t.Error("grant callback with no session was accepted")
	}

	// A re-consent of a known account steers the provider to it.
	w2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(w2)
	c2.Request = httptest.NewRequest("POST", "/calendars/-/calendars/grant", nil)
	db_open("db/sessions.db").exec("delete from ceremonies")
	hop, _, err = oauth_begin_ceremony(c2, provider, "github", "u-link", "/calendars/", "grant", "", "", "", &oauth_grant{capability: "calendar", hint: "sub-9"})
	if err != nil {
		t.Fatal(err)
	}
	if q := oauth_consent_from_hop(t, hop, session).Query(); q.Get("login_hint") != "sub-9" || q.Get("prompt") != "consent" {
		t.Errorf("re-consent parameters = %v", q)
	}

	// The web endpoint reduces an asked-for grant mode to a plain login.
	db_open("db/sessions.db").exec("delete from ceremonies")
	begun := oauth_begin_request("", `{"mode":"grant"}`)
	if begun.Code != http.StatusOK {
		t.Fatalf("begin: %d", begun.Code)
	}
	_, st = oauth_only_ceremony(t)
	if st.Mode != "" || st.Capability != "" {
		t.Errorf("web begin minted a %q ceremony with capability %q", st.Mode, st.Capability)
	}
}

// TestOauthGrantApplyStoresTheToken: the callback lands the refresh token and
// the granted scopes on the account the identity is, made when new, and sends
// the browser back to the app naming the capability and the account; a
// consent that withheld the scopes grants nothing.
func TestOauthGrantApplyStoresTheToken(t *testing.T) {
	oauth_binding_setup(t)
	previous := oauth_grants["github"]
	oauth_grants["github"] = map[string][]string{"calendar": {"repo"}}
	t.Cleanup(func() { oauth_grants["github"] = previous })
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	profile := &oauth_profile{Subject: "sub-1", Email: "link@example.com"}
	st := &oauth_state{Target: "/calendars/?view=month", Capability: "calendar"}

	apply := func(token *oauth2.Token) string {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_grant_apply(c, "github", profile, token, st, "u-link")
		return w.Header().Get("Location")
	}

	// Withheld scope: nothing stored.
	location := apply((&oauth2.Token{RefreshToken: "r1"}).WithExtra(map[string]any{"scope": "read:user"}))
	if !strings.Contains(location, "grant_error=denied") {
		t.Errorf("withheld scope: location = %q", location)
	}
	if exists, _ := db.exists("select 1 from accounts where type='github'"); exists {
		t.Error("a denied grant stored an account")
	}
	// No refresh token: nothing stored.
	location = apply((&oauth2.Token{AccessToken: "a"}).WithExtra(map[string]any{"scope": "read:user repo"}))
	if !strings.Contains(location, "grant_error=provider_error") {
		t.Errorf("no refresh token: location = %q", location)
	}

	// Granted: the account is made with the token and scopes, and the browser
	// returns to the target with the capability and the account.
	location = apply((&oauth2.Token{RefreshToken: "r1"}).WithExtra(map[string]any{"scope": "read:user repo"}))
	row, _ := db.row("select id, type, identifier, label, data, verified from accounts where type='github'")
	if row == nil || row["identifier"] != "sub-1" || row["label"] != "link@example.com" {
		t.Fatalf("account after grant = %v", row)
	}
	var data struct {
		Refresh string   `json:"refresh"`
		Scopes  []string `json:"scopes"`
	}
	json.Unmarshal([]byte(row["data"].(string)), &data)
	if data.Refresh != "r1" || len(data.Scopes) != 2 {
		t.Errorf("data = %+v", data)
	}
	if want := "/calendars/?view=month&granted=calendar&account=" + row_string(row, "id"); location != want {
		t.Errorf("location = %q, want %q", location, want)
	}
	// github offers no calendar capability of its own, so the grant is read
	// through the scope check the capability list would consult.
	if !oauth_account_granted(user, row, "calendar") {
		t.Error("the granted scopes do not cover the capability")
	}
	if granted := account_granted(user, row); len(granted) != 0 {
		t.Errorf("granted before the link = %v, want none", granted)
	}

	// Linked for sign-in afterwards: the same row, now holding both.
	oauth_link_apply("github", profile, "u-link")
	if rows, _ := db.rows("select id from accounts where type='github'"); len(rows) != 1 {
		t.Fatalf("accounts after link = %d, want 1", len(rows))
	}
	row, _ = db.row("select id, type, identifier, data from accounts where type='github'")
	if granted := account_granted(user, row); len(granted) != 1 || granted[0] != "login" {
		t.Errorf("granted after link = %v, want [login]", granted)
	}
	if !oauth_account_granted(user, row, "calendar") {
		t.Error("the link dropped the grant")
	}

	// A second consent adds scopes and replaces the token, on the same row.
	apply((&oauth2.Token{RefreshToken: "r2"}).WithExtra(map[string]any{"scope": "read:user repo gist"}))
	row, _ = db.row("select id, data from accounts where type='github'")
	json.Unmarshal([]byte(row["data"].(string)), &data)
	if data.Refresh != "r2" || len(data.Scopes) != 3 {
		t.Errorf("data after a second consent = %+v", data)
	}
}

// TestAccountRemoveKeepsTheSignIn: removing an OAuth account revokes its
// grants; while its identity is linked for sign-in the row stays, holding the
// sign-in alone, and the login page's unlink is what ends that.
func TestAccountRemoveKeepsTheSignIn(t *testing.T) {
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	oauth_link_apply("github", &oauth_profile{Subject: "sub-1", Email: "link@example.com"}, "u-link")
	row, _ := db.row("select id from accounts where type='github'")
	db.account_set(row_string(row, "id"), map[string]any{"data": json_encode(map[string]any{"refresh": "r", "scopes": []string{"repo"}})})

	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	fn := sl.NewBuiltin("mochi.account.remove", api_account_remove)
	out, err := api_account_remove(thread, fn, sl.Tuple{sl.String(row_string(row, "id"))}, nil)
	if err != nil || out != sl.True {
		t.Fatalf("remove = %v, %v", out, err)
	}
	kept, _ := db.row("select id, data from accounts where type='github'")
	if kept == nil {
		t.Fatal("removing a linked account deleted the sign-in's row")
	}
	if kept["data"] != "{}" {
		t.Errorf("grant not revoked: data = %v", kept["data"])
	}

	// Without the sign-in link, the row goes.
	db_open("db/users.db").exec("delete from oauth where provider='github'")
	out, err = api_account_remove(thread, fn, sl.Tuple{sl.String(row_string(row, "id"))}, nil)
	if err != nil || out != sl.True {
		t.Fatalf("second remove = %v, %v", out, err)
	}
	if exists, _ := db.exists("select 1 from accounts where type='github'"); exists {
		t.Error("an unlinked account survived its removal")
	}
}

// TestAccountAddRefusesLinkedOnly: a provider whose accounts are only ever
// linked is not added by form, and leaves no account behind.
func TestAccountAddRefusesLinkedOnly(t *testing.T) {
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	fn := sl.NewBuiltin("mochi.account.add", api_account_add)
	for _, ptype := range []string{"mastodon", "lemmy"} {
		if _, err := api_account_add(thread, fn, sl.Tuple{sl.String(ptype)}, nil); err == nil {
			t.Errorf("THE POINT: a %s account was added by form, with nothing to sign in with", ptype)
		}
		if exists, _ := db_user(user, "user").exists("select 1 from accounts where type=?", ptype); exists {
			t.Errorf("an empty %s account was left behind", ptype)
		}
	}
}

// TestAccountAddRefusesAnAddressNoRequestCanBeMadeFrom: a url, mcp or ntfy
// address was stored as typed, and one http.NewRequest cannot parse - a space
// in the host, a stray "%", an unclosed "[" - gave every sender a nil request
// and a panic, caught, mailed and retried for every notification. It is
// refused where the user typed it, and a sender meeting one retires it.
func TestAccountAddRefusesAnAddressNoRequestCanBeMadeFrom(t *testing.T) {
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	fn := sl.NewBuiltin("mochi.account.add", api_account_add)
	add := func(ptype string, fields ...string) error {
		var kwargs []sl.Tuple
		for i := 0; i+1 < len(fields); i += 2 {
			kwargs = append(kwargs, sl.Tuple{sl.String(fields[i]), sl.String(fields[i+1])})
		}
		_, err := api_account_add(thread, fn, sl.Tuple{sl.String(ptype)}, kwargs)
		return err
	}
	for _, bad := range []string{"https://hooks.example/%zz", "https://[::1/hook", "ftp://hooks.example/", "hooks.example/hook", ""} {
		for _, ptype := range []string{"url", "mcp"} {
			if add(ptype, "url", bad) == nil {
				t.Errorf("THE POINT: a %s account with the address %q was added", ptype, bad)
			}
		}
		if bad != "" && add("ntfy", "server", bad, "topic", "alerts") == nil {
			t.Errorf("THE POINT: an ntfy account on the server %q was added", bad)
		}
	}
	if add("ntfy", "server", "https://ntfy.example", "topic", "%zz") == nil {
		t.Error("an ntfy topic no request can be made from was accepted")
	}
	if n := db_user(user, "user").integer("select count(*) from accounts where type in ('url', 'mcp', 'ntfy')"); n != 0 {
		t.Errorf("%d refused accounts were stored", n)
	}
	for _, good := range [][]string{{"url", "url", "https://hooks.example/notify?key=1"}, {"mcp", "url", "http://localhost:8080/mcp"}, {"ntfy", "server", "https://ntfy.example", "topic", "alerts"}} {
		if err := add(good[0], good[1:]...); err != nil {
			t.Errorf("an ordinary %s account was refused: %v", good[0], err)
		}
	}

	if success, retire := account_deliver_url(user, "https://hooks.example/%zz", "", "app", "c", "o", "T", "B", ""); success || !retire {
		t.Errorf("a stored url address no request can be made from: success %v, retire %v; want it retired", success, retire)
	}
	if success, retire := account_deliver_ntfy(user, "https://ntfy.example", "%zz", "", "T", "B", ""); success || !retire {
		t.Errorf("a stored ntfy address no request can be made from: success %v, retire %v; want it retired", success, retire)
	}
}

// notices_elsewhere gives alice an account older than her others, on
// first.example, a domain routed whole to another app, where chat's paths
// reach that app and no link to chat can be made.
func notices_elsewhere(t *testing.T, alice *User) {
	t.Helper()
	apps_lock.Lock()
	apps["otherapp"] = &App{id: "otherapp", internal: &AppVersion{Paths: []string{"other"}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "otherapp")
		apps_lock.Unlock()
		resolution_invalidate()
	})
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('first.example', 1, 1, 1)")
	if _, err := route_create("first.example", "", "app", "otherapp", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if err := actor_register(alice, "f0", "fediverse", "first.example", "alice"); err != nil {
		t.Fatal(err)
	}
	networks_database().exec("update actors set created=0 where id='f0'")
	if got := app_link(alice, "first.example", "/chat/c1"); got != "" {
		t.Fatalf("CONTROL: a link to chat on first.example = %q, want none", got)
	}
}

// TestNtfyClickIsAbsolute: ntfy opens a notification's link when it is
// clicked and cannot open a path here, so a path is sent made absolute on the
// first of the user's domains where it can be, those of the user's hosted
// accounts and then the public URL's, an absolute link as it is, and no link
// at all where none can be made: a relative link that is no path, and a path
// once the user has no hosted account the server serves and the owner has set
// no public URL; with one set, a path is made absolute on it, where the app
// answers on the domain it names.
func TestNtfyClickIsAbsolute(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	apps_lock.Lock()
	apps["chatapp"] = &App{id: "chatapp", internal: &AppVersion{Paths: []string{"chat"}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "chatapp")
		apps_lock.Unlock()
		resolution_invalidate()
	})
	if err := actor_register(alice, "f1", "fediverse", "example.com", "alice"); err != nil {
		t.Fatal(err)
	}
	clicks := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values("Click")
		if len(values) == 0 {
			values = []string{"(none)"}
		}
		clicks <- strings.Join(values, ",")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	click := func(link string) string {
		t.Helper()
		var got string
		with_private_allowed(t, func() {
			if success, _ := account_deliver_ntfy(alice, server.URL, "alerts", "", "New message", "Hello", link); !success {
				t.Fatalf("CONTROL: the delivery of %q failed", link)
			}
			got = <-clicks
		})
		return got
	}

	if got := click("/chat/c1?seen=1"); got != "https://example.com/chat/c1?seen=1" {
		t.Errorf("THE POINT: a path here = %q, want it absolute on the account's domain", got)
	}
	if got := click("https://elsewhere.example/page"); got != "https://elsewhere.example/page" {
		t.Errorf("CONTROL: an absolute link = %q, want it as it is", got)
	}
	if got := click("chat/c1"); got != "(none)" {
		t.Errorf("THE POINT: a relative link that is no path = %q, want no Click header", got)
	}
	notices_elsewhere(t, alice)
	if got := click("/chat/c1"); got != "https://example.com/chat/c1" {
		t.Errorf("THE POINT: a path where the oldest account's domain sends chat's paths to another app = %q, want it on the next account's domain", got)
	}
	networks_database().exec("update actors set deleted=1 where user=?", alice.UID)
	if got := click("/chat/c1"); got != "(none)" {
		t.Errorf("THE POINT: a path with no domain to make it absolute on = %q, want no Click header", got)
	}
	t.Cleanup(func() { setting_set("oauth_public_url", "") })
	setting_set("oauth_public_url", "https://a.example:8443")
	if got := click("/chat/c1"); got != "https://a.example:8443/chat/c1" {
		t.Errorf("a path with no hosted account and a public URL set = %q, want it on the public URL", got)
	}
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('a.example', 1, 1, 1)")
	if _, err := route_create("a.example", "/", "app", "chatapp", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if got := click("/chat/c1"); got != "https://a.example:8443/c1" {
		t.Errorf("THE POINT: a path under a route over the whole of the public URL's domain to its app = %q, want it where the app answers there", got)
	}
	networks_database().exec("update actors set deleted=0 where id='f0'")
	if got := click("/chat/c1"); got != "https://a.example:8443/c1" {
		t.Errorf("THE POINT: a path where the only account's domain sends chat's paths to another app = %q, want it on the public URL's domain", got)
	}
}

// TestWebhookLinkIsAbsolute: a webhook's body carries a notification's link
// as its receiver can open it, a path made absolute on the first of the
// user's domains where it can be and an absolute link as it is, and the link
// as it was given where none can be made, as receivers had it before links
// were made absolute.
func TestWebhookLinkIsAbsolute(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	apps_lock.Lock()
	apps["chatapp"] = &App{id: "chatapp", internal: &AppVersion{Paths: []string{"chat"}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "chatapp")
		apps_lock.Unlock()
		resolution_invalidate()
	})
	if err := actor_register(alice, "f1", "fediverse", "example.com", "alice"); err != nil {
		t.Fatal(err)
	}
	links := make(chan any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		json.NewDecoder(r.Body).Decode(&payload)
		links <- payload["link"]
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	link := func(given string) any {
		t.Helper()
		var got any
		with_private_allowed(t, func() {
			if success, _ := account_deliver_url(alice, server.URL, "", "chat", "message", "c1", "New message", "Hello", given); !success {
				t.Fatalf("CONTROL: the delivery of %q failed", given)
			}
			got = <-links
		})
		return got
	}

	if got := link("/chat/c1?seen=1"); got != "https://example.com/chat/c1?seen=1" {
		t.Errorf("THE POINT: a path here = %v, want it absolute on the account's domain", got)
	}
	if got := link("https://elsewhere.example/page"); got != "https://elsewhere.example/page" {
		t.Errorf("CONTROL: an absolute link = %v, want it as it is", got)
	}
	if got := link("chat/c1"); got != "chat/c1" {
		t.Errorf("a relative link that is no path = %v, want it as it was given", got)
	}
	notices_elsewhere(t, alice)
	if got := link("/chat/c1"); got != "https://example.com/chat/c1" {
		t.Errorf("THE POINT: a path where the oldest account's domain sends chat's paths to another app = %v, want it on the next account's domain", got)
	}
	networks_database().exec("update actors set deleted=1 where user=?", alice.UID)
	if got := link("/chat/c1"); got != "/chat/c1" {
		t.Errorf("THE POINT: a path with no domain to make it absolute on = %v, want it as it was given", got)
	}
}

// TestAccountAddCalendarProviders: the two password-backed calendar
// providers keep their credentials in the data column, iCloud at Apple's
// fixed address, and an OAuth type is not added by form.
func TestAccountAddCalendarProviders(t *testing.T) {
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	fn := sl.NewBuiltin("mochi.account.add", api_account_add)
	add := func(ptype string, fields map[string]string) (map[string]any, error) {
		var kwargs []sl.Tuple
		for k, v := range fields {
			kwargs = append(kwargs, sl.Tuple{sl.String(k), sl.String(v)})
		}
		out, err := api_account_add(thread, fn, sl.Tuple{sl.String(ptype)}, kwargs)
		if err != nil {
			return nil, err
		}
		return sl_decode(out).(map[string]any), nil
	}
	if _, err := add("google", map[string]string{"label": "x"}); err == nil {
		t.Error("an oauth type was added by form")
	}
	if _, err := add("caldav", map[string]string{"url": "ftp://x", "username": "u", "password": "p"}); err == nil {
		t.Error("a non-http server address was accepted")
	}
	out, err := add("caldav", map[string]string{"url": "https://dav.example.com/", "username": "u", "password": "p", "label": "Work"})
	if err != nil {
		t.Fatal(err)
	}
	db := db_user(user, "user")
	row, _ := db.row("select identifier, data from accounts where id=?", out["id"])
	var data map[string]any
	json.Unmarshal([]byte(row["data"].(string)), &data)
	if row["identifier"] != "https://dav.example.com/" || data["username"] != "u" || data["password"] != "p" {
		t.Errorf("caldav account = %v %v", row, data)
	}
	out, err = add("apple", map[string]string{"username": "me@icloud.com", "password": "abcd-efgh"})
	if err != nil {
		t.Fatal(err)
	}
	row, _ = db.row("select identifier, data from accounts where id=?", out["id"])
	json.Unmarshal([]byte(row["data"].(string)), &data)
	if row["identifier"] != "me@icloud.com" || data["url"] != dav_client_apple_root {
		t.Errorf("apple account = %v %v", row, data)
	}
	if _, err := add("apple", map[string]string{"username": "not an id", "password": "x"}); err == nil {
		t.Error("an Apple ID that is not an address was accepted")
	}
}

// TestOauthSignInKeepsItsAccountRow: an identity linked before accounts held
// sign-ins has no account row, and signing in with it makes the row, so the
// accounts page and the calendars wizard see the sign-in from then on; a
// later sign-in, web or mobile, leaves the row and its label alone.
func TestOauthSignInKeepsItsAccountRow(t *testing.T) {
	oauth_binding_setup(t)
	users := db_open("db/users.db")
	users.exec("update users set methods='oauth' where uid='u-link'")
	db_open("db/sessions.db").exec("create table logins (user text primary key, last integer not null)")
	users.exec("insert into oauth (user, provider, subject, email, name, created) values ('u-link', 'github', 'sub-1', 'link@example.com', 'Link', 1)")
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	profile := &oauth_profile{Subject: "sub-1", Email: "link@example.com", Name: "Link"}

	web := func() {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_login(c, "github", profile, "/", "")
		if w.Code != http.StatusFound || strings.Contains(w.Header().Get("Location"), "oauth_error") {
			t.Fatalf("web sign-in: %d %q", w.Code, w.Header().Get("Location"))
		}
	}
	mobile := func() {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_mobile_login(c, "github", profile, &oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: strings.Repeat("c", 43)})
		// A mobile sign-in answers the page that confirms it, not an error.
		if w.Code != http.StatusOK || w.Header().Get("Location") != "" {
			t.Fatalf("mobile sign-in: %d %q", w.Code, w.Header().Get("Location"))
		}
	}
	account := func(want string) {
		t.Helper()
		rows, _ := db.rows("select id, label, identifier from accounts where type='github'")
		if len(rows) != 1 || row_string(rows[0], "identifier") != "sub-1" || row_string(rows[0], "label") != want {
			t.Fatalf("github accounts = %v, want one for sub-1 labelled %q", rows, want)
		}
	}

	web()
	account("link@example.com")
	// A label the user gave survives, and no second row appears.
	row, _ := db.row("select id from accounts where type='github'")
	db.account_set(row_string(row, "id"), map[string]any{"label": "Work"})
	web()
	account("Work")

	db.exec("delete from accounts where type='github'")
	mobile()
	account("link@example.com")
	mobile()
	account("link@example.com")
}

// TestOauthSignInWithoutIdentity: a signup abandoned at the name step leaves
// an account a provider's identity signs in to but that has no identity of
// its own. Signing in with the provider again lets it in to choose one: the
// browser is signed in and sent to the identity step, from the email-entry
// flow too, and a native app's exchange answers has_identity false, which the
// app turns into its own identity step. The sign-in, and a signup, make the
// provider's connected account. With the emailed code required, the code step
// completes the sign-in. A suspended account is told it is suspended on each
// path, the email-entry flow included where the provider proved the account
// the address names; a provider account linked to another account, or to
// none, is still told only that it is not that account.
func TestOauthSignInWithoutIdentity(t *testing.T) {
	load_core_labels()
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table logins (user text primary key, last integer not null)")
	sessions.exec("create table partial (id text primary key, user text not null, completed text not null default '', remaining text not null, expires integer not null)")
	sessions.exec("create table codes (code text not null, username text not null, expires integer not null, primary key (code, username))")
	users := db_open("db/users.db")
	bob, reason := user_create("bob@example.com")
	if bob == nil {
		t.Fatalf("user_create: %s", reason)
	}
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'github', 'gh-bob', 'bob@example.com', 1, 'Bob', 1)", bob.UID)
	if user_by_uid(bob.UID) != nil {
		t.Fatal("CONTROL: the account has an identity, so nothing here is about one without")
	}
	profile := &oauth_profile{Subject: "gh-bob", Email: "bob@example.com", Verified: true, Name: "Bob"}
	signed := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user=?", bob.UID)
		return len(rows)
	}
	login := func(p *oauth_profile, expect string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_login(c, "github", p, "", expect)
		return w
	}
	web := func(expect string) *httptest.ResponseRecorder {
		return login(profile, expect)
	}
	connected := func(user *User, subject string) int {
		rows, _ := db_user(user, "user").rows("select 1 from accounts where type='github' and identifier=?", subject)
		return len(rows)
	}
	mobile := func(verifier string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_mobile_login(c, "github", profile, &oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(verifier)})
		return w
	}

	w := web("")
	if w.Code != http.StatusFound || w.Header().Get("Location") != "/login/identity" || signed() != 1 {
		t.Fatalf("THE POINT: the sign-in: %d %q with %d sessions, want the identity step signed in", w.Code, w.Header().Get("Location"), signed())
	}
	if session := cookie_named(w, "session"); session == nil || session.Value == "" {
		t.Error("the sign-in set no session cookie")
	}
	if connected(bob, "gh-bob") != 1 {
		t.Errorf("THE POINT: the sign-in made %d connected accounts for the provider, want 1", connected(bob, "gh-bob"))
	}

	// The email-entry flow finds exactly the account whose address was typed.
	if w := web("bob@example.com"); w.Code != http.StatusFound || w.Header().Get("Location") != "/login/identity" || signed() != 2 {
		t.Fatalf("THE POINT: the email-entry sign-in: %d %q with %d sessions, want the identity step signed in", w.Code, w.Header().Get("Location"), signed())
	}
	if w := web("other@example.com"); !strings.Contains(w.Header().Get("Location"), "oauth_error=account_mismatch") || signed() != 2 {
		t.Errorf("CONTROL: the email-entry sign-in for another address: %q with %d sessions", w.Header().Get("Location"), signed())
	}

	db_user(bob, "user").exec("delete from accounts where type='github'")
	verifier := random_alphanumeric(64)
	page := mobile(verifier)
	value := oauth_confirm_page(t, page)
	if !strings.Contains(page.Body.String(), "Continue to the Mochi app as bob@example.com") {
		t.Errorf("the page does not name the account by its address: %s", page.Body.String())
	}
	if connected(bob, "gh-bob") != 1 {
		t.Errorf("THE POINT: the app's sign-in made %d connected accounts for the provider, want 1", connected(bob, "gh-bob"))
	}
	answer := oauth_exchange_request(oauth_confirm_code(t, oauth_confirm_request(value)), verifier, "")
	if answer.Code != http.StatusOK || !strings.Contains(answer.Body.String(), `"has_identity":false`) || signed() != 3 {
		t.Fatalf("THE POINT: the app's exchange: %d %s with %d sessions, want has_identity false signed in", answer.Code, answer.Body.String(), signed())
	}

	// A signup, which has no identity until its name step, makes its connected
	// account too.
	if w := login(&oauth_profile{Subject: "gh-carol", Email: "carol@example.com", Verified: true, Name: "Carol"}, ""); w.Header().Get("Location") != "/login/identity" {
		t.Fatalf("the signup went to %q, want the identity step", w.Header().Get("Location"))
	}
	if carol := user_by_username("carol@example.com"); carol == nil || connected(carol, "gh-carol") != 1 {
		t.Errorf("THE POINT: the signup made no connected account for the provider")
	}

	// With the emailed code required, the provider's sign-in leaves a partial
	// the code completes.
	setting_set("auth_email", "required")
	held := func() string {
		t.Helper()
		w := web("")
		row, _ := sessions.row("select id, remaining from partial where user=?", bob.UID)
		if w.Header().Get("Location") != "/login/codes" || row_string(row, "remaining") != "email" {
			t.Fatalf("the sign-in with the emailed code required: %q, partial %v", w.Header().Get("Location"), row)
		}
		return row_string(row, "id")
	}
	code := func() string {
		code := random_alphanumeric(16)
		sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, bob.Username, now()+600)
		return code
	}
	partial := held()
	if signed() != 3 {
		t.Fatalf("the sign-in made a session before the emailed code: %d", signed())
	}
	mfa := network_login_post(web_auth_mfa, "/_/auth/methods", map[string]any{"partial": partial, "email_code": code()})
	if mfa.Code != http.StatusOK || !strings.Contains(mfa.Body.String(), `"has_identity":false`) || signed() != 4 {
		t.Fatalf("THE POINT: the code step: %d %s with %d sessions, want has_identity false signed in", mfa.Code, mfa.Body.String(), signed())
	}

	partial = held()
	users.exec("update users set suspended=1 where uid=?", bob.UID)
	if w := web(""); !strings.Contains(w.Header().Get("Location"), "oauth_error=suspended") {
		t.Errorf("THE POINT: a suspended account's sign-in went to %q, want the suspension", w.Header().Get("Location"))
	}
	if w := web("bob@example.com"); !strings.Contains(w.Header().Get("Location"), "oauth_error=suspended") {
		t.Errorf("THE POINT: a suspended account's email-entry sign-in went to %q, want the suspension", w.Header().Get("Location"))
	}
	// Nothing is said of the suspended account to a provider account that is
	// not its own: one linked to another account, one linked to none, or its
	// own proving it while another address was typed.
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-link', 'github', 'gh-link', 'link@example.com', 1, 'Link', 1)")
	for _, mismatch := range []struct {
		subject, expect string
	}{
		{"gh-link", "bob@example.com"},
		{"gh-nobody", "bob@example.com"},
		{"gh-bob", "link@example.com"},
	} {
		if w := login(&oauth_profile{Subject: mismatch.subject, Email: "someone@example.com", Verified: true}, mismatch.expect); !strings.Contains(w.Header().Get("Location"), "oauth_error=account_mismatch") {
			t.Errorf("THE POINT: the email-entry sign-in for %s by %s went to %q, want account_mismatch", mismatch.expect, mismatch.subject, w.Header().Get("Location"))
		}
	}
	if location, _ := url.Parse(mobile(random_alphanumeric(64)).Header().Get("Location")); location == nil || location.Scheme != "mochi" || location.Query().Get("error") != "suspended" {
		t.Errorf("THE POINT: a suspended account's app sign-in went to %v, want the suspension", location)
	}
	if mfa := network_login_post(web_auth_mfa, "/_/auth/methods", map[string]any{"partial": partial, "email_code": code()}); mfa.Code != http.StatusForbidden || !strings.Contains(mfa.Body.String(), `"error":"suspended"`) {
		t.Errorf("THE POINT: a suspended account's code step: %d %s, want the suspension", mfa.Code, mfa.Body.String())
	}
	if signed() != 4 {
		t.Errorf("a suspended account was signed in: %d sessions", signed())
	}
}

// TestOauthMobileGrantCompletesInTheApp: a grant a native app begins runs in
// the system browser, which holds no session, so the callback stashes the
// grant under the app's PKCE challenge and deep-links the app, and the grant
// lands at /exchange where the verifier proves the app and the Bearer the
// user; a consent that withheld the scopes ends at the callback.
func TestOauthMobileGrantCompletesInTheApp(t *testing.T) {
	oauth_binding_setup(t)
	previous := oauth_grants["github"]
	oauth_grants["github"] = map[string][]string{"calendar": {"repo"}}
	t.Cleanup(func() { oauth_grants["github"] = previous })
	sessions := db_open("db/sessions.db")
	link_session := login_create("u-link", "", "", "")
	other_session := login_create("u-other", "", "", "")
	link_token := auth_create_app_token("u-link", session_hash(link_session), "calendars")
	other_token := auth_create_app_token("u-other", session_hash(other_session), "calendars")
	verifier, challenge := oauth_pkce()
	profile := &oauth_profile{Subject: "sub-m", Email: "link@example.com", Name: "Link"}

	// The builtin's mobile shape answers the provider's URL and the return
	// nonce, and refuses a scheme it does not know.
	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user_by_uid("u-link"))
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/calendars/-/calendars/grant", nil)
	thread.SetLocal("action", &Action{web: c})
	fn := sl.NewBuiltin("mochi.account.grant", api_account_grant)
	if _, err := api_account_grant(thread, fn, sl.Tuple{sl.String("github"), sl.String("calendar"), sl.String("/calendars/")}, []sl.Tuple{{sl.String("scheme"), sl.String("https")}, {sl.String("challenge"), sl.String(challenge)}}); err == nil {
		t.Error("a grant with a scheme that is not the app's was accepted")
	}
	out, err := api_account_grant(thread, fn, sl.Tuple{sl.String("github"), sl.String("calendar"), sl.String("/calendars/")}, []sl.Tuple{{sl.String("scheme"), sl.String("mochi")}, {sl.String("challenge"), sl.String(challenge)}})
	if err != nil {
		t.Fatal(err)
	}
	answer := sl_decode(out).(map[string]any)
	begun, _ := url.Parse(answer["url"].(string))
	if begun.Host != "github.com" || !strings.Contains(begun.Query().Get("scope"), "repo") || begun.Query().Get("access_type") != "offline" {
		t.Errorf("mobile grant begin answered %v, want the provider's consent with the capability's scopes", answer["url"])
	}
	state, st := oauth_only_ceremony(t)
	if st.Mode != "mobile" || st.Capability != "calendar" || st.Scheme != "mochi" || st.Challenge != challenge || answer["nonce"] != st.Return.Nonce {
		t.Fatalf("ceremony = %+v, answer = %v", st, answer)
	}
	if got := oauth_callback_destination(&st, "u-link"); got != oauth_destination_mobile_grant {
		t.Errorf("destination = %q, want mobile_grant", got)
	}
	// The callback needs no session: the app, not a browser, is bound.
	cb, _ := oauth_callback_context(state)
	if _, _, ok := oauth_callback_ceremony(cb, "github", state); !ok {
		t.Fatal("mobile grant callback without a session was refused")
	}

	// A consent that withheld the scope ends the ceremony at the callback.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_grant(c, "github", profile, (&oauth2.Token{RefreshToken: "r1"}).WithExtra(map[string]any{"scope": "read:user"}), &st, "u-link")
	if location := w.Header().Get("Location"); !strings.HasPrefix(location, "mochi:oauth-grant-return?") || !strings.Contains(location, "error=denied") || !strings.Contains(location, "nonce="+st.Return.Nonce) {
		t.Errorf("withheld scope: location = %q, want the app's grant return carrying denied and the nonce", location)
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth_exchange'"); len(n) != 0 {
		t.Errorf("a denied grant left %d exchange rows", len(n))
	}

	// The callback stashes the grant and deep-links the app; nothing is
	// written until the exchange.
	stash := func() string {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_mobile_grant(c, "github", profile, (&oauth2.Token{RefreshToken: "r1"}).WithExtra(map[string]any{"scope": "read:user repo"}), &st, "u-link")
		location, _ := url.Parse(w.Header().Get("Location"))
		if location.Scheme != "mochi" || location.Opaque != "oauth-grant-return" {
			t.Fatalf("callback location = %q", w.Header().Get("Location"))
		}
		query := location.Query()
		if query.Get("nonce") != st.Return.Nonce || query.Get("code") == "" {
			t.Fatalf("callback query = %v", query)
		}
		return query.Get("code")
	}
	db := db_user(user_by_uid("u-link"), "user")
	granted := func() map[string]any {
		row, _ := db.row("select id, data from accounts where type='github' and identifier='sub-m'")
		return row
	}
	code := stash()
	if granted() != nil {
		t.Fatal("the callback landed the grant; it must wait for the app's exchange")
	}
	if w := oauth_exchange_request(code, verifier, other_token); w.Code != http.StatusForbidden || granted() != nil {
		t.Errorf("exchange with another user's token: %d, granted %v", w.Code, granted())
	}
	if w := oauth_exchange_request(stash(), verifier, ""); w.Code != http.StatusUnauthorized || granted() != nil {
		t.Errorf("exchange with no token: %d", w.Code)
	}
	if w := oauth_exchange_request(stash(), random_alphanumeric(64), link_token); w.Code != http.StatusUnauthorized || granted() != nil {
		t.Errorf("exchange with a wrong verifier: %d", w.Code)
	}
	w = oauth_exchange_request(stash(), verifier, link_token)
	if w.Code != http.StatusOK {
		t.Fatalf("exchange: %d %s", w.Code, w.Body.String())
	}
	row := granted()
	if row == nil {
		t.Fatal("the exchange landed no grant")
	}
	var landed struct{ Granted, Account string }
	json.Unmarshal(w.Body.Bytes(), &landed)
	if landed.Granted != "calendar" || landed.Account != row_string(row, "id") {
		t.Errorf("exchange answered %+v, want the capability and the account %q", landed, row_string(row, "id"))
	}
	var data struct {
		Refresh string   `json:"refresh"`
		Scopes  []string `json:"scopes"`
	}
	json.Unmarshal([]byte(row_string(row, "data")), &data)
	if data.Refresh != "r1" || !slices.Contains(data.Scopes, "repo") {
		t.Errorf("landed data = %+v", data)
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth_exchange'"); len(n) != 0 {
		t.Errorf("%d exchange rows left, want 0 (single-use)", len(n))
	}
}
