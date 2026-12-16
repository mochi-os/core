// Mochi server: mochi.service.call tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// service_test_source is the providing app: functions that answer who called
// them, write to the app's database, and name a permission in the language the
// call carries.
const service_test_source = `
def database_create():
    mochi.db.execute("create table marks (id integer primary key autoincrement)")

def function_caller(context):
    return context.get("app", "")

def function_mark(context):
    mochi.db.execute("insert into marks default values")
    return True

def function_name(context):
    return mochi.permission.name("friends/read")

def function_revoke(context):
    return mochi.token.delete("mochi-absent")

def function_ping(context):
    return mochi.remote.ping("Comptroll")

def function_keep(context):
    return mochi.cache.write("kept", "bytes")

def function_hooked(table, kind, row):
    mochi.db.execute("insert into marks default values")

def function_browser(context):
    return mochi.account.add("browser", endpoint="https://push.example/subscription", auth="a", p256dh="p")
`

// service_test_apps registers a providing app with one function of each kind
// and a calling app that declares nothing, as the only installed apps.
func service_test_apps(t *testing.T) (provider *App, caller *App) {
	t.Helper()
	test_data_directory(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	original := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = original })

	star := filepath.Join(t.TempDir(), "provider.star")
	if err := os.WriteFile(star, []byte(service_test_source), 0o600); err != nil {
		t.Fatalf("writing the providing app: %v", err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Services: []string{"provider"}, Functions: map[string]AppFunction{
		"closed":  {Function: "function_caller"},
		"open":    {Function: "function_caller", Open: true},
		"gated":   {Function: "function_caller", Permission: "friends/read"},
		"mark":    {Function: "function_mark", Open: true},
		"name":    {Function: "function_name", Open: true},
		"revoke":  {Function: "function_revoke", Open: true},
		"ping":    {Function: "function_ping", Open: true},
		"keep":    {Function: "function_keep", Open: true},
		"browser": {Function: "function_browser", Open: true},
	}}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	av.Database.File = "provider.db"
	av.Database.Schema = 1
	av.Database.Create.Function = "database_create"
	provider = &App{id: "provider", internal: av}
	av.app = provider
	caller = create_external_app("caller")

	saved := apps
	apps = map[string]*App{"provider": provider}
	resolution_invalidate()
	t.Cleanup(func() {
		apps = saved
		resolution_invalidate()
		db_purge_prefix("users")
	})
	return provider, caller
}

// service_test_call runs mochi.service.call("provider", function) on a thread.
func service_test_call(thread *sl.Thread, function string) (sl.Value, error) {
	return api_service_call(thread, sl.NewBuiltin("mochi.service.call", nil), sl.Tuple{sl.String("provider"), sl.String(function)}, nil)
}

// TestServiceCallKeepsAnAnonymousRequestsCache: a function an anonymous
// visitor's request calls has the cache that request has, the providing app's
// anonymous folder; a call made from an event for no one has none, so a
// sender's bytes are never put where visitors read.
func TestServiceCallKeepsAnAnonymousRequestsCache(t *testing.T) {
	provider, caller := service_test_apps(t)
	original := cache_dir
	cache_dir = t.TempDir()
	t.Cleanup(func() { cache_dir = original })

	visitor := &sl.Thread{Name: "test"}
	visitor.SetLocal("app", caller)
	visitor.SetLocal("action", &Action{})
	value, err := service_test_call(visitor, "keep")
	if err != nil {
		t.Fatalf("THE POINT: a function an anonymous request called could not use its cache: %v", err)
	}
	if value == sl.None {
		t.Errorf("CONTROL: the function's write answered %v", value)
	}
	if _, err := os.Stat(filepath.Join(cache_dir, "apps", cache_anonymous, provider.id, "kept")); err != nil {
		t.Errorf("THE POINT: the function's entry is not in the providing app's anonymous folder: %v", err)
	}

	sender := &sl.Thread{Name: "test"}
	sender.SetLocal("app", caller)
	sender.SetLocal("event", &Event{peer: "12D3KooWpeer"})
	if _, err := service_test_call(sender, "keep"); err == nil || !strings.Contains(err.Error(), "no user") {
		t.Errorf("CONTROL: a function an event for no one called used the folder visitors read: %v", err)
	}
}

// TestServiceCallUndeclaredFunctionAnswersNoOtherApp: a function whose
// manifest entry declares neither a permission nor open is refused to every
// other app, and still answers its own app and core's engines.
func TestServiceCallUndeclaredFunctionAnswersNoOtherApp(t *testing.T) {
	provider, caller := service_test_apps(t)
	user := create_permission_test_user(t, "u1")

	if _, err := service_test_call(create_test_thread(user, caller), "closed"); err == nil || !strings.Contains(err.Error(), "not open to other apps") {
		t.Errorf("THE POINT: another app called a function that declares neither permission nor open: %v", err)
	}

	got, err := service_test_call(create_test_thread(user, caller), "open")
	if err != nil || got != sl.String("caller") {
		t.Errorf("an open function answered another app %v, %v; want its id", got, err)
	}

	got, err = service_test_call(create_test_thread(user, provider), "closed")
	if err != nil || got != sl.String("provider") {
		t.Errorf("the providing app's call to its own function answered %v, %v", got, err)
	}

	answer, err := app_call_as_server(user, provider, "closed", nil)
	if err != nil || answer != "" {
		t.Errorf("core's call answered %v, %v; want the empty app id", answer, err)
	}
}

// TestServiceCallDepthIsBoundedBelowThePool: each nested call holds one of the
// Starlark slots for the whole descent, so a bound sized like the pool (1000,
// as the pool's default) let one self-calling function take every slot before
// it stopped. The bound is the one commit hooks share.
func TestServiceCallDepthIsBoundedBelowThePool(t *testing.T) {
	_, caller := service_test_apps(t)
	user := create_permission_test_user(t, "u1")
	at := func(depth int) error {
		thread := create_test_thread(user, caller)
		thread.SetLocal("depth", depth)
		_, err := service_test_call(thread, "open")
		return err
	}

	if err := at(starlark_depth_maximum); err != nil {
		t.Errorf("a call at the depth bound was refused: %v", err)
	}
	for _, depth := range []int{starlark_depth_maximum + 1, 100} {
		if err := at(depth); err == nil || !strings.Contains(err.Error(), "maximum service recursion depth") {
			t.Errorf("a call at depth %d was answered (%v); it holds %d slots", depth, err, depth)
		}
	}
	if starlark_depth_maximum > 50 {
		t.Errorf("starlark_depth_maximum is %d; real chains are a few levels deep and each level holds a slot", starlark_depth_maximum)
	}
}

// TestServiceCallCarriesTheSignInToABrowserAccount: the menu registers a
// browser's push subscription through the notifications service, so the
// sign-in the account is bound to has to reach the function the request calls,
// as "login"; "session", which a step-up is bound to, stays behind. A call no
// signed-in user's own request made carries none.
func TestServiceCallCarriesTheSignInToABrowserAccount(t *testing.T) {
	provider, caller := service_test_apps(t)
	user := create_permission_test_user(t, "u1")
	permission_grant(user, provider.id, "accounts/write")
	thread := create_test_thread(user, caller)
	thread.SetLocal("action", &Action{})
	thread.SetLocal("login", "signed-in")
	thread.SetLocal("session", "signed-in")
	if _, err := service_test_call(thread, "browser"); err != nil {
		t.Fatalf("the function's add failed: %v", err)
	}
	row, _ := db_user(user, "user").row("select login from accounts where type='browser'")
	if row_string(row, "login") != "signed-in" {
		t.Errorf("THE POINT: the browser account the service added is bound to %q, not the request's sign-in", row_string(row, "login"))
	}

	db_user(user, "user").exec("delete from accounts")
	background := create_test_thread(user, caller)
	background.SetLocal("login", "signed-in")
	if _, err := service_test_call(background, "browser"); err != nil {
		t.Fatalf("the function's add failed: %v", err)
	}
	if row, _ := db_user(user, "user").row("select login from accounts where type='browser'"); row_string(row, "login") != "" {
		t.Errorf("a call no signed-in request made bound the account to %q", row_string(row, "login"))
	}
}

// TestSignOutTellsTheAppOfItsBrowserAccounts: a sign-out removes the browser
// push accounts its sign-in registered and tells the notifications app of
// each (account_removed), as every other removal does, so the app forgets
// their destinations and queued pushes; another sign-in's account stays.
func TestSignOutTellsTheAppOfItsBrowserAccounts(t *testing.T) {
	test_data_directory(t)
	user := create_permission_test_user(t, "u-signout")
	var mutex sync.Mutex
	var told []string
	handle_test_notifications(t, func(u *User, args Map) {
		mutex.Lock()
		defer mutex.Unlock()
		id, _ := args["id"].(string)
		told = append(told, id)
	})
	db := db_user(user, "user")
	defer db.close()
	db.exec("insert into accounts (id, type, created, login) values ('b1', 'browser', 1, 'ended'), ('b2', 'browser', 1, 'ended'), ('b3', 'browser', 1, 'other')")

	account_login_end(user, "ended")

	mutex.Lock()
	sort.Strings(told)
	got := strings.Join(told, ",")
	mutex.Unlock()
	if got != "b1,b2" {
		t.Errorf("THE POINT: the app was told of %q at sign-out, want b1,b2", got)
	}
	rows, _ := db.rows("select id from accounts order by id")
	if len(rows) != 1 || row_string(rows[0], "id") != "b3" {
		t.Errorf("the accounts left after the sign-out are %v, want b3 alone", rows)
	}
}

// service_test_released registers notifications, chat and forums in the shape
// their manifests had before a call needed a mark: the functions other apps
// called while undeclared, a gated function, and functions only core's engines
// call.
func service_test_released(t *testing.T) {
	t.Helper()
	provider, _ := service_test_apps(t)
	source := provider.internal.Execute
	for service, functions := range map[string][]string{
		"notifications": {"send", "clear/app", "clear/object", "delete/object", "topics", "topic/remove", "clear/all"},
		"chat":          {"directory", "reachable", "activitypub/receive", "linked/receive", "bridge/receive", "direct/send"},
		"forums":        {"history", "activitypub/receive", "lemmy/posts"},
	} {
		av := &AppVersion{Version: "1.0", Execute: source, Services: []string{service}, Functions: map[string]AppFunction{}}
		for _, function := range functions {
			av.Functions[function] = AppFunction{Function: "function_caller"}
		}
		if service == "notifications" {
			av.Functions["clear/all"] = AppFunction{Function: "function_caller", Permission: "notifications/write"}
		}
		av.Architecture.Engine = "starlark"
		av.Architecture.Version = 4
		app := &App{id: service, internal: av}
		av.app = app
		apps[service] = app
	}
	resolution_invalidate()
}

// TestServiceCallUndeclaredFunctionsAreClosed: a function declaring neither
// permission nor open answers no other app. That holds for the contracts
// notifications, chat and forums offered undeclared before their releases
// marked them, which a one-release allowance kept open, as for core's engine
// functions; a gated function still needs its permission.
func TestServiceCallUndeclaredFunctionsAreClosed(t *testing.T) {
	service_test_released(t)
	caller := create_external_app("caller")
	user := create_permission_test_user(t, "u1")

	call := func(app *App, service string, function string) (sl.Value, error) {
		return api_service_call(create_test_thread(user, app), sl.NewBuiltin("mochi.service.call", nil), sl.Tuple{sl.String(service), sl.String(function)}, nil)
	}

	for _, contract := range [][2]string{
		{"notifications", "send"}, {"notifications", "clear/app"}, {"notifications", "clear/object"},
		{"notifications", "delete/object"}, {"notifications", "topics"}, {"notifications", "topic/remove"},
		{"chat", "directory"}, {"chat", "reachable"}, {"forums", "history"},
	} {
		if _, err := call(caller, contract[0], contract[1]); err == nil || !strings.Contains(err.Error(), "not open to other apps") {
			t.Errorf("THE POINT: undeclared %s/%s, a contract released before marks were needed, answered another app: %v", contract[0], contract[1], err)
		}
	}

	for _, closed := range [][2]string{
		{"chat", "activitypub/receive"}, {"chat", "linked/receive"}, {"chat", "bridge/receive"}, {"chat", "direct/send"},
		{"forums", "activitypub/receive"}, {"forums", "lemmy/posts"}, {"provider", "closed"},
	} {
		if _, err := call(caller, closed[0], closed[1]); err == nil || !strings.Contains(err.Error(), "not open to other apps") {
			t.Errorf("THE POINT: core-only function %s/%s answered another app: %v", closed[0], closed[1], err)
		}
	}

	if _, err := call(caller, "notifications", "clear/all"); err == nil || !strings.Contains(err.Error(), `permission "notifications/write" required`) {
		t.Errorf("a gated function of a released provider answered an app without its permission: %v", err)
	}
}

// TestServiceCallGatedFunction: a function declaring a permission answers
// another app once that app holds it.
func TestServiceCallGatedFunction(t *testing.T) {
	_, caller := service_test_apps(t)
	user := create_permission_test_user(t, "u1")

	if _, err := service_test_call(create_test_thread(user, caller), "gated"); err == nil || !strings.Contains(err.Error(), `permission "friends/read" required`) {
		t.Errorf("a gated function answered an app without its permission: %v", err)
	}
	permission_grant(user, caller.id, "friends/read")
	if got, err := service_test_call(create_test_thread(user, caller), "gated"); err != nil || got != sl.String("caller") {
		t.Errorf("a gated function refused an app holding its permission: %v, %v", got, err)
	}
}

// TestServiceCallNeedsACallingApp: a thread with no app, which only module
// loading has, is refused even an open function: there is no app the call
// could be made as.
func TestServiceCallNeedsACallingApp(t *testing.T) {
	service_test_apps(t)
	user := create_permission_test_user(t, "u1")
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", user)

	if _, err := service_test_call(thread, "open"); err == nil || !strings.Contains(err.Error(), "no calling app") {
		t.Errorf("a call from no app was answered: %v", err)
	}
}

// TestServiceCallKeepsTheCallersStorage: a signed-in visitor's site action on
// a hosted domain works on the route owner's storage, and so does the service
// function it calls; without the storage carried across, the function would
// write the visitor's database.
func TestServiceCallKeepsTheCallersStorage(t *testing.T) {
	provider, caller := service_test_apps(t)
	visitor := create_permission_test_user(t, "visitor")
	owner := create_permission_test_user(t, "owner")

	thread := create_test_thread(visitor, caller)
	thread.SetLocal("owner", owner)
	thread.SetLocal("action", &Action{domain: &DomainInfo{route: &DomainRouteInfo{context: "site"}}, definition: &AppAction{Site: true}})
	if storage, err := principal_storage(thread); err != nil || storage != owner {
		t.Fatalf("CONTROL: the calling action's storage is %v, %v; want the owner", storage, err)
	}

	if _, err := service_test_call(thread, "mark"); err != nil {
		t.Fatalf("the call failed: %v", err)
	}
	if !service_test_database(owner, provider) {
		t.Error("THE POINT: the function did not write the owner's database, which its caller works on")
	}
	if service_test_database(visitor, provider) {
		t.Error("the function wrote the visitor's database")
	}
}

// TestServiceCallGatedOnTheStorageAccountsGrant: a signed-in visitor's site
// action, and an OpenGraph render, work on the owner's storage, so a gated
// function they call reads the owner's data; the visitor's own grant is not
// the owner's consent, and the call is refused until the owner grants it.
func TestServiceCallGatedOnTheStorageAccountsGrant(t *testing.T) {
	_, caller := service_test_apps(t)
	visitor := create_permission_test_user(t, "visitor")
	owner := create_permission_test_user(t, "owner")
	permission_grant(visitor, caller.id, "friends/read")

	site := create_test_thread(visitor, caller)
	site.SetLocal("owner", owner)
	site.SetLocal("action", &Action{domain: &DomainInfo{route: &DomainRouteInfo{context: "site"}}, definition: &AppAction{Site: true}})
	render := create_test_thread(visitor, caller)
	render.SetLocal("owner", owner)
	render.SetLocal("storage", owner)

	if got, err := service_test_call(create_test_thread(visitor, caller), "gated"); err != nil || got != sl.String("caller") {
		t.Fatalf("CONTROL: the visitor's own call refused with the visitor's grant: %v, %v", got, err)
	}
	for name, thread := range map[string]*sl.Thread{"a site action": site, "an OpenGraph render": render} {
		if _, err := service_test_call(thread, "gated"); err == nil || !strings.Contains(err.Error(), "has not granted it") {
			t.Errorf("THE POINT: %s on the owner's storage called a gated function on the visitor's grant: %v", name, err)
		}
		if got, err := service_test_call(thread, "open"); err != nil || got != sl.String("caller") {
			t.Errorf("%s's call to an open function answered %v, %v", name, got, err)
		}
	}

	permission_grant(owner, caller.id, "friends/read")
	for name, thread := range map[string]*sl.Thread{"a site action": site, "an OpenGraph render": render} {
		if got, err := service_test_call(thread, "gated"); err != nil || got != sl.String("caller") {
			t.Errorf("%s refused once the owner granted the permission: %v, %v", name, got, err)
		}
	}
}

// TestServiceCallRefusesWithoutTheCallersStorage: where the calling action has
// no account to work on, the function is not run on the caller's own instead.
func TestServiceCallRefusesWithoutTheCallersStorage(t *testing.T) {
	provider, caller := service_test_apps(t)
	visitor := create_permission_test_user(t, "visitor")

	thread := create_test_thread(visitor, caller)
	thread.SetLocal("owner", (*User)(nil))
	thread.SetLocal("action", &Action{domain: &DomainInfo{route: &DomainRouteInfo{context: "site"}}, definition: &AppAction{Site: true}})

	if _, err := service_test_call(thread, "mark"); err == nil {
		t.Error("a site action with no owner had its service call run")
	}
	if service_test_database(visitor, provider) {
		t.Error("the function wrote the visitor's database")
	}
}

// TestServiceCallCarriesTheLanguage: an anonymous caller's request language
// reaches the function, so a name it resolves is in that language.
func TestServiceCallCarriesTheLanguage(t *testing.T) {
	load_core_labels()
	_, caller := service_test_apps(t)
	owner := create_permission_test_user(t, "owner")

	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("app", caller)
	thread.SetLocal("owner", owner)
	thread.SetLocal("language", "de")
	want := resolve_core_label("de", "permissions.friends.read", nil)
	if want == resolve_core_label("en", "permissions.friends.read", nil) {
		t.Fatal("CONTROL: the German name is the English one, so the language is not observable")
	}

	got, err := service_test_call(thread, "name")
	if err != nil || got != sl.String(want) {
		t.Errorf("THE POINT: the function named the permission %v, %v; want %q in the caller's language", got, err, want)
	}
}

// TestServiceCallChargesTheCallersRemoteCalls is #150: a service function's
// thread has no action and no event, so a remote call an anonymous visitor
// reached through one was charged to the share every schedule and sweep of the
// app uses, and one an event's sender provoked to the recipient. Who pays is
// carried across the call.
func TestServiceCallChargesTheCallersRemoteCalls(t *testing.T) {
	_, caller := service_test_apps(t)
	recipient := create_permission_test_user(t, "u-recipient")
	remote_limit_reset()
	t.Cleanup(remote_limit_reset)

	visitor := remote_limit_visitor(caller.id, "203.0.113.9")
	handler := create_test_thread(recipient, caller)
	handler.SetLocal("event", &Event{from: "1stranger"})
	for name, c := range map[string]struct {
		thread *sl.Thread
		payer  string
	}{
		"an anonymous visitor": {visitor, "address 203.0.113.9"},
		"an event's sender":    {handler, "sender 1stranger"},
		"a signed-in user":     {create_test_thread(recipient, caller), "user u-recipient"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := service_test_call(c.thread, "ping"); err != nil {
				t.Fatalf("the call failed: %v", err)
			}
			rate_limit_remote_caller.lock.Lock()
			_, charged := rate_limit_remote_caller.entries["provider/Comptroll\n"+c.payer]
			rate_limit_remote_caller.lock.Unlock()
			if !charged {
				t.Errorf("THE POINT: the function's remote call was not charged to %q", c.payer)
			}
		})
	}
	rate_limit_remote_caller.lock.Lock()
	_, shared := rate_limit_remote_caller.entries["provider/Comptroll\n"]
	rate_limit_remote_caller.lock.Unlock()
	if shared {
		t.Error("THE POINT: a call was charged to the share calls made for no one use")
	}
}

// TestServiceCallKeepsTheCarriedLimit: an action reached with a credential
// carried in a URL may not revoke tokens, and calling a service function that
// does so must not lift that limit.
func TestServiceCallKeepsTheCarriedLimit(t *testing.T) {
	_, caller := service_test_apps(t)
	user := create_permission_test_user(t, "u1")

	got, err := service_test_call(create_test_thread(user, caller), "revoke")
	if err != nil || got != sl.False {
		t.Fatalf("CONTROL: an uncarried caller's revoke of an absent token answered %v, %v; want False", got, err)
	}

	thread := create_test_thread(user, caller)
	thread.SetLocal("carried", true)
	if _, err := service_test_call(thread, "revoke"); err == nil || !strings.Contains(err.Error(), "carried in a URL") {
		t.Errorf("THE POINT: a carried caller's service function revoked a token: %v", err)
	}
}

// TestManifestFunctionOpenDecodes: the manifest field an app writes is "open".
func TestManifestFunctionOpenDecodes(t *testing.T) {
	var f AppFunction
	if err := json.Unmarshal([]byte(`{"function": "function_send", "open": true}`), &f); err != nil || !f.Open {
		t.Errorf(`"open": true decoded as %+v, %v`, f, err)
	}
}

// TestManifestFunctionOpenAndGated: a function cannot be both open to every
// app and gated on a permission; the manifest is refused rather than one of
// the two silently winning.
func TestManifestFunctionOpenAndGated(t *testing.T) {
	av := &AppVersion{Version: "1.0", Label: "test", Functions: map[string]AppFunction{
		"both": {Function: "function_both", Permission: "friends/read", Open: true},
	}}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	if err := manifest_validate(av); err == nil || !strings.Contains(err.Error(), "both open and gated") {
		t.Errorf("manifest_validate accepted a function both open and gated: %v", err)
	}
	av.Functions["both"] = AppFunction{Function: "function_both", Open: true}
	if err := manifest_validate(av); err != nil {
		t.Errorf("manifest_validate refused an open function: %v", err)
	}
}

// service_test_database reports whether the providing app's database exists
// under a user: the trace a call leaves in the account it ran against.
func service_test_database(u *User, app *App) bool {
	path, _ := db_app_locate(u, app, app.internal)
	_, err := os.Stat(filepath.Join(data_dir, path))
	return err == nil
}
