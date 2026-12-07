// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	sl "go.starlark.net/starlark"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestCommitsTrim (#44): the fired-row trim deletes fired rows past
// commits_log_age, keeps recent fired rows, and never touches unfired (pending)
// rows regardless of age — so a stuck handler's retries are preserved.
func TestCommitsTrim(t *testing.T) {
	orig := data_dir
	data_dir = t.TempDir()
	defer func() { data_dir = orig }()
	if err := os.MkdirAll(filepath.Join(data_dir, "db"), 0o755); err != nil {
		t.Fatal(err)
	}
	db := db_open("db/test.db")
	commits_table_create(db)
	old := now() - commits_log_age - 100
	recent := now() - 10
	db.exec("insert into commits (name, kind, row_uid, ts, fired) values ('t','insert','r1',?,1)", old)    // old fired -> trimmed
	db.exec("insert into commits (name, kind, row_uid, ts, fired) values ('t','insert','r2',?,1)", recent) // recent fired -> kept
	db.exec("insert into commits (name, kind, row_uid, ts, fired) values ('t','insert','r3',?,0)", old)    // old UNfired -> kept (pending)

	commits_trim(db)

	if n := db.integer("select count(*) from commits"); n != 2 {
		t.Fatalf("after trim want 2 rows (recent-fired + old-unfired), got %d", n)
	}
	if db.integer("select count(*) from commits where row_uid='r1'") != 0 {
		t.Error("old fired row should be trimmed")
	}
	if db.integer("select count(*) from commits where row_uid='r2'") != 1 {
		t.Error("recent fired row should be kept")
	}
	if db.integer("select count(*) from commits where row_uid='r3'") != 1 {
		t.Error("unfired (pending) row should never be trimmed regardless of age")
	}
}

// TestCommitFireRefusesPastTheDepthCap. A commit handler runs on a fresh
// Starlark thread with app and user set, so it can call mochi.db.commit.fire
// again. Each level keeps its Starlark slot for the whole descent, so an
// unguarded chain pins the engine for every user on the host.
func TestCommitFireRefusesPastTheDepthCap(t *testing.T) {
	user := &User{UID: "u1", Username: "user1@example.com"}
	app := create_external_app("looper")
	fn := sl.NewBuiltin("mochi.db.commit.fire", nil)
	args := []sl.Tuple{
		{sl.String("table"), sl.String("posts")},
		{sl.String("kind"), sl.String("insert")},
		{sl.String("row_uid"), sl.String("abc")},
	}

	at := func(depth any) error {
		thread := create_test_thread(user, app)
		if depth != nil {
			thread.SetLocal("depth", depth)
		}
		_, err := api_commit_fire(thread, fn, nil, args)
		return err
	}

	// At and below the cap the call proceeds. The app is not installed here, so
	// commit_hook_fire resolves nothing and returns - the point is that it is
	// not the DEPTH that stopped it.
	for _, depth := range []any{nil, 1, starlark_depth_maximum} {
		if err := at(depth); err != nil {
			t.Errorf("depth %v was refused: %v", depth, err)
		}
	}

	// Past it, refused.
	err := at(starlark_depth_maximum + 1)
	if err == nil {
		t.Fatal("a call past the depth cap was allowed")
	}
	if !strings.Contains(err.Error(), "maximum commit hook depth") {
		t.Errorf("refused with %q, want the depth error", err)
	}
}

// TestCommitFireFollowsTheStorageAccount: the write a fire follows went to
// principal_storage, so the hook is logged and run for that account. For a
// signed-in visitor on a domain route the handler ran against the visitor's
// database, where the row does not exist; for an anonymous request to a public
// action the fire failed after the write had committed.
func TestCommitFireFollowsTheStorageAccount(t *testing.T) {
	provider, _ := service_test_apps(t)
	provider.internal.Commit.Function = "function_hooked"
	setup_users_test_schema()
	users := db_open("db/users.db")
	for _, uid := range []string{"visitor", "owner"} {
		users.exec("insert into users (uid, username) values (?, ?)", uid, uid+"@example.com")
		users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', ?)", "entity-"+uid, "print"+uid, uid, uid)
	}
	visitor, owner := user_by_uid("visitor"), user_by_uid("owner")
	if visitor == nil || owner == nil {
		t.Fatal("CONTROL: the test accounts do not resolve")
	}
	fn := sl.NewBuiltin("mochi.db.commit.fire", nil)
	args := []sl.Tuple{
		{sl.String("table"), sl.String("posts")},
		{sl.String("kind"), sl.String("insert")},
		{sl.String("row_uid"), sl.String("abc")},
	}

	site := create_test_thread(visitor, provider)
	site.SetLocal("owner", owner)
	site.SetLocal("action", &Action{domain: &DomainInfo{route: &DomainRouteInfo{context: "site"}}, definition: &AppAction{Site: true}})
	if _, err := api_commit_fire(site, fn, nil, args); err != nil {
		t.Fatalf("a site action's fire failed: %v", err)
	}
	if !service_test_database(owner, provider) {
		t.Error("THE POINT: the hook did not run against the owner's database, which the site action wrote")
	}
	if service_test_database(visitor, provider) {
		t.Error("THE POINT: the hook ran against the visitor's database")
	}

	anonymous := &sl.Thread{Name: "test"}
	anonymous.SetLocal("app", provider)
	anonymous.SetLocal("owner", owner)
	if _, err := api_commit_fire(anonymous, fn, nil, args); err != nil {
		t.Errorf("THE POINT: an anonymous request's fire failed after its write had committed: %v", err)
	}

	nobody := &sl.Thread{Name: "test"}
	nobody.SetLocal("app", provider)
	if _, err := api_commit_fire(nobody, fn, nil, args); err == nil {
		t.Error("a fire with no storage account at all was accepted")
	}
}

// The cap must stay below the Starlark concurrency default: every nesting level
// holds a slot, so a cap at or above it empties the pool before the guard
// fires.
func TestCommitDepthCapProtectsTheSlotPool(t *testing.T) {
	// Compared against the constant rather than a copy of its value, so moving
	// the default cannot leave this assertion measuring a stale number.
	if starlark_depth_maximum >= starlark_concurrency_default {
		t.Errorf("starlark_depth_maximum is %d, at or above the default slot count of %d - the guard cannot prevent slot exhaustion",
			starlark_depth_maximum, starlark_concurrency_default)
	}
}

// The depth must be written onto the thread commit_hook_invoke creates, or
// every level reads 1 and the cap never binds.
func TestCommitDepthReachesTheNestedThread(t *testing.T) {
	source, err := os.ReadFile("commit_hook.go")
	if err != nil {
		t.Fatalf("read commit_hook.go: %v", err)
	}
	text := string(source)

	invoke := text[strings.Index(text, "func commit_hook_invoke("):]
	invoke = invoke[:strings.Index(invoke, "\n}")]
	if !strings.Contains(invoke, `s.set("depth", depth+1)`) {
		t.Error("commit_hook_invoke does not put the depth on the handler's thread, so nesting always reads 1")
	}

	fire := text[strings.Index(text, "func api_commit_fire("):]
	fire = fire[:strings.Index(fire, "\n}")]
	if !strings.Contains(fire, `t.Local("depth")`) {
		t.Error("api_commit_fire does not read the inherited depth")
	}
	if !strings.Contains(fire, "starlark_depth_maximum") {
		t.Error("api_commit_fire does not check the depth cap")
	}

	// Every invoke site must carry it; one that does not is a hole.
	if n := strings.Count(text, "commit_hook_invoke(av, a, u, function, table, kind, row_uid, depth)"); n != 2 {
		t.Errorf("%d of the commit_hook_invoke calls pass depth, want both (the direct fire and the drain retry)", n)
	}
}
