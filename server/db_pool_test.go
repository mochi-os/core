// Mochi server: Database pool lifecycle tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// pool_test_database opens a real *DB under a temporary data directory, the way
// the server does, and gives it one table to work with.
func pool_test_database(t *testing.T, name string) *DB {
	t.Helper()
	test_data_directory(t)
	db, _, _ := db_open_work(name)
	if db == nil {
		t.Fatalf("opening %q", name)
	}
	t.Cleanup(func() { db_purge_prefix("") })
	if err := db.exec_e("create table t (a integer)"); err != nil {
		t.Fatalf("seeding: %v", err)
	}
	return db
}

// busy_timeouts holds every connection the internal pool can give out at once
// and reports each one's busy timeout, so a value left behind on any of them is
// visible. Holding them together is what makes the check exhaustive - releasing
// between reads could hand back the same clean connection twice.
func busy_timeouts(t *testing.T, db *DB, count int) []int64 {
	t.Helper()
	out := []int64{}
	for i := 0; i < count; i++ {
		conn, err := db.internal.Conn(context.Background())
		if err != nil {
			t.Fatalf("checkout: %v", err)
		}
		defer conn.Close()
		out = append(out, db_busy_timeout(conn))
	}
	return out
}

// TestStarlarkExecuteCannotLeakATransaction drives the real api_db_query path:
// an app opening a transaction it never closes must not hand it to the next
// caller, who could read and commit another request's uncommitted work.
func TestStarlarkExecuteCannotLeakATransaction(t *testing.T) {
	db := pool_test_database(t, "leak.db")
	// One connection makes the next checkout deterministically the one the call
	// just released.
	db.starlark.SetMaxOpenConns(1)

	thread := &sl.Thread{}
	thread.SetLocal("context", context.Background())
	thread.SetLocal("database", db) // db_for_thread short-circuits on this

	execute := func(query string) error {
		fn := sl.NewBuiltin("mochi.db.execute", api_db_query)
		_, err := api_db_query(thread, fn, sl.Tuple{sl.String(query)}, nil)
		return err
	}

	if err := execute("begin immediate"); err != nil {
		t.Fatalf("the authoriser refused BEGIN, so this test no longer measures the leak: %v", err)
	}

	conn, err := db.starlark.Connx(context.Background())
	if err != nil {
		t.Fatalf("checkout: %v", err)
	}
	defer conn.Close()
	settled := false
	_ = conn.Raw(func(driver any) error {
		type autocommit interface{ GetAutocommit() bool }
		if c, ok := driver.(autocommit); ok {
			settled = c.GetAutocommit()
		}
		return nil
	})
	if !settled {
		t.Error("the connection returned to the pool inside a transaction; the next request would read and could commit another request's uncommitted work")
	}
}

// TestVacuumRestoresTheBusyTimeout: vacuum lowers the timeout to 30 s for its own
// work. busy_timeout is per connection and nothing in the driver resets it, so
// leaving it lowered hands every later caller on that connection the short wait.
func TestVacuumRestoresTheBusyTimeout(t *testing.T) {
	db := pool_test_database(t, "vacuum.db")
	// vacuum checks out a dedicated connection and calls db.integer (which takes
	// another) while holding it, so a cap of one deadlocks. Two is the smallest
	// cap that lets it run and still lets the test inspect every connection.
	db.internal.SetMaxOpenConns(2)
	db.internal.SetMaxIdleConns(2)

	before := busy_timeouts(t, db, 2)[0]
	if before <= 0 {
		t.Fatalf("busy_timeout unreadable (%d)", before)
	}

	// Both vacuum gates: a quarter of the pages free and over 8 MB reclaimable.
	if err := db.exec_e("create table bulk (a text)"); err != nil {
		t.Fatalf("bulk table: %v", err)
	}
	// One statement: a row-at-a-time loop here is tens of thousands of separate
	// transactions and takes minutes.
	if err := db.exec_e("insert into bulk (a) with recursive counter(x) as (select 1 union all select x+1 from counter where x<24000) select hex(randomblob(512)) from counter"); err != nil {
		t.Fatalf("bulk fill: %v", err)
	}
	if err := db.exec_e("delete from bulk"); err != nil {
		t.Fatalf("delete: %v", err)
	}

	db.vacuum()

	for i, after := range busy_timeouts(t, db, 2) {
		if after != before {
			t.Errorf("connection %d reports busy_timeout %d ms after vacuum, want the %d ms it started at: the value rides back into the pool and every later caller on that connection inherits it", i, after, before)
		}
	}
}

// TestWatchdogRestoresTheBusyTimeout: same defect on the checkpoint path, which
// lowers the wait to 1 s. db.internal is the pool core's own writes use, and
// db.exec wraps must(), so a connection left at 1 s turns an ordinary contended
// write into a panicked request.
func TestWatchdogRestoresTheBusyTimeout(t *testing.T) {
	db := pool_test_database(t, "watchdog.db")
	db.internal.SetMaxOpenConns(2)
	db.internal.SetMaxIdleConns(2)

	before := busy_timeouts(t, db, 2)[0]
	if before <= 0 {
		t.Fatalf("busy_timeout unreadable (%d)", before)
	}

	// The watchdog acts only past db_wal_warn_bytes. Lower it rather than build
	// a 256 MB write-ahead log.
	original := db_wal_warn_bytes
	db_wal_warn_bytes = 1
	t.Cleanup(func() { db_wal_warn_bytes = original })
	if err := db.exec_e("insert into t (a) values (1)"); err != nil {
		t.Fatalf("seeding the WAL: %v", err)
	}
	if information, err := os.Stat(db.path + "-wal"); err != nil || information.Size() == 0 {
		t.Skipf("no write-ahead log to checkpoint (%v)", err)
	}

	db_wal_watchdog()

	for i, after := range busy_timeouts(t, db, 2) {
		if after != before {
			t.Errorf("connection %d reports busy_timeout %d ms after the watchdog ran, want the %d ms it started at", i, after, before)
		}
	}
}

// TestSystemUpgradeReleasesItsHandles: db_app_system_upgrade walks every app.db
// of a restored account. db_open_work creates handles as in-use, and db_manager
// evicts only released ones, so a walk that never releases pins every database
// it touched for the life of the process.
func TestSystemUpgradeReleasesItsHandles(t *testing.T) {
	directory := test_data_directory(t)
	t.Cleanup(func() { db_purge_prefix("") })

	paths := []string{}
	for _, app := range []string{"alpha", "beta", "gamma"} {
		path := fmt.Sprintf("users/sweepuser/%s/app.db", app)
		if err := os.MkdirAll(filepath.Dir(filepath.Join(directory, path)), 0755); err != nil {
			t.Fatalf("directory: %v", err)
		}
		db, _, _ := db_open_work(path)
		if db == nil {
			t.Fatalf("creating %q", path)
		}
		db.close() // created here, not by the walk; the walk will reuse it
		paths = append(paths, filepath.Join(directory, path))
	}

	// Drop them from the cache so the walk is the opener, which is the case the
	// fix is about.
	databases_lock.Lock()
	for _, path := range paths {
		delete(databases, path)
	}
	databases_lock.Unlock()

	db_app_system_upgrade("sweepuser")

	databases_lock.Lock()
	defer databases_lock.Unlock()
	held := []string{}
	for _, path := range paths {
		db, found := databases[path]
		if !found {
			continue // already evicted, which is the same outcome
		}
		if db.closed == 0 {
			held = append(held, path)
		}
	}
	if len(held) > 0 {
		t.Errorf("the walk left %d of %d handles marked in use, so db_manager can never evict them: %v", len(held), len(paths), held)
	}
}

// cache_size reports how many prepared statements a handle currently holds.
func cache_size(db *DB) int {
	db.statement_lock.Lock()
	defer db.statement_lock.Unlock()
	return len(db.statement_cache)
}

// TestUserSetupRunsOncePerHandle: db_user's table block is DDL, and every DDL
// statement flushes the handle's prepared statements. Re-running it on each call
// left user.db - reached from the access check and every routing lookup - with a
// permanently empty cache.
func TestUserSetupRunsOncePerHandle(t *testing.T) {
	test_data_directory(t)
	t.Cleanup(func() { db_purge_prefix("") })
	u := &User{UID: "setupuser"}

	db := db_user(u, "user")
	if db == nil {
		t.Fatal("db_user returned nil")
	}
	// The setup must still have run: the tables it creates have to exist.
	for _, table := range []string{"preferences", "accounts", "devices", "interests", "settings"} {
		if found, _ := db.exists("select 1 from sqlite_master where type='table' and name=?", table); !found {
			t.Fatalf("table %q missing - the setup block did not run on first open", table)
		}
	}

	// Warm the cache the way a request does.
	for i := 0; i < 5; i++ {
		_, _ = db.exists("select 1 from preferences where name=?", "x")
		_ = db.exec_e("insert or replace into preferences (name, value) values (?, ?)", "k", "v")
		_, _ = db.row("select value from preferences where name=?", "k")
	}
	warm := cache_size(db)
	if warm == 0 {
		t.Fatal("cache never warmed, so this test cannot measure the flush")
	}

	if again := db_user(u, "user"); again != db {
		t.Fatal("db_user returned a different handle; this test assumes the cached one")
	}
	if after := cache_size(db); after != warm {
		t.Errorf("cache went from %d to %d statements across one more db_user call; the setup block is still running per call and flushing it", warm, after)
	}
}

// TestCommitsSetupLeavesTheHandleInUse: commits_setup hands the handle to
// commit_hook_fire, which keeps using it for the drain and the append. Marking
// it idle here lets db_manager evict it - closing both pools - out from under a
// drain that outlives the 60 s window.
func TestCommitsSetupLeavesTheHandleInUse(t *testing.T) {
	app, _ := lifecycle_test_app(t, `
def database_create():
    mochi.db.execute("create table alpha (id integer primary key)")
`)
	u := &User{UID: "commitsuser"}

	sys := commits_setup(u, app)
	if sys == nil {
		t.Fatal("commits_setup returned nil")
	}
	databases_lock.Lock()
	closed := sys.closed
	databases_lock.Unlock()
	if closed != 0 {
		t.Errorf("commits_setup returned a handle marked idle (closed=%d); db_manager evicts it after 60 s and closes both pools while commit_hook_fire is still draining through it", closed)
	}
}

// TestSystemDatabaseOwnsTheCommitsTable: creating it once here is what keeps
// commit_hook_fire from running the same DDL three times per fired commit.
func TestSystemDatabaseOwnsTheCommitsTable(t *testing.T) {
	app, _ := lifecycle_test_app(t, `
def database_create():
    mochi.db.execute("create table alpha (id integer primary key)")
`)
	u := &User{UID: "commitstable"}

	sys := db_app_system(u, app)
	if sys == nil {
		t.Fatal("db_app_system returned nil")
	}
	if found, _ := sys.exists("select 1 from sqlite_master where type='table' and name='commits'"); !found {
		t.Fatal("db_app_system did not create the commits table, so the commit hook has to create it itself")
	}

	for i := 0; i < 5; i++ {
		_, _ = sys.exists("select 1 from commits where seq=?", 1)
		_, _ = sys.row("select count(*) as n from commits")
	}
	warm := cache_size(sys)
	if warm == 0 {
		t.Fatal("cache never warmed, so this test cannot measure the flush")
	}

	commits_append(sys, "alpha", "insert", "row1")
	if after := cache_size(sys); after != warm {
		t.Errorf("cache went from %d to %d statements across one commits_append; it is still running the table DDL per call", warm, after)
	}
}

// TestSystemUpgradeRunsTheWholeAppSystemSetup: the upgrade marks each handle
// set up and db_app_system trusts that mark, so the upgrade has to run the same
// setup the open path would. The pending table's column rename is the part
// that shows: a database the upgrade opened first otherwise keeps the old
// column, and every drain of its buffered rows then fails on the scan.
func TestSystemUpgradeRunsTheWholeAppSystemSetup(t *testing.T) {
	directory := test_data_directory(t)
	t.Cleanup(func() { db_purge_prefix("") })

	path := "users/sweepuser/legacy/app.db"
	if err := os.MkdirAll(filepath.Dir(filepath.Join(directory, path)), 0755); err != nil {
		t.Fatalf("directory: %v", err)
	}
	db, _, _ := db_open_work(path)
	if db == nil {
		t.Fatalf("creating %q", path)
	}
	db.exec(`create table pending (
		peer text not null,
		key text not null,
		sequence integer not null,
		source text not null,
		target text not null,
		service text not null,
		event text not null,
		msg_id text not null default '',
		sender_app text not null default '',
		sender_services text not null default '',
		content blob not null,
		received integer not null,
		primary key (peer, key, sequence)
	)`)
	db.exec(`insert into pending
		(peer, key, sequence, source, target, service, event, msg_id, content, received)
		values ('p', 'k', 1, 'src', 'dst', 'svc', 'ev', 'kept', 'x', 0)`)
	db.close()

	// Drop it from the cache so the upgrade is the opener, as on a restore.
	databases_lock.Lock()
	delete(databases, filepath.Join(directory, path))
	databases_lock.Unlock()

	db_app_system_upgrade("sweepuser")

	db = db_open(path)
	if db == nil {
		t.Fatalf("reopening %q", path)
	}
	if old, _ := db.exists("select 1 from pragma_table_info('pending') where name='msg_id'"); old {
		t.Fatal("the upgrade left msg_id in place, and the open path trusts its mark, so nothing renames it")
	}
	row := broadcast_pending_next(db, "p", "src", "k", 1)
	if row == nil || row.Message != "kept" {
		t.Fatalf("buffered row after the upgrade: %+v, want message %q", row, "kept")
	}
}

// TestPreparedStatementsKeepTheirDeadlinesOnAFullPool pins that a query on a
// pool with no free connection gives up when its deadline passes, whether its
// statement is cached or still to be prepared, and that one being prepared does
// not hold up a cached one. Preparing waits for a pooled connection, and it used
// to wait holding the cache's lock with no deadline of its own, so on queue.db's
// capped pool every queue write sat behind it past queue_add_timeout.
func TestPreparedStatementsKeepTheirDeadlinesOnAFullPool(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table t (id integer primary key, name text)")
	cached := "insert into t (id, name) values (?, 'cached')"
	db.exec(cached, 1)
	db.internal.SetMaxOpenConns(1)
	conn, err := db.internal.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// Freed in the end however the code behaves, so a regression fails the
	// timing checks below rather than hanging the suite.
	release := time.AfterFunc(3*time.Second, func() { conn.Close() })
	t.Cleanup(func() {
		if release.Stop() {
			conn.Close()
		}
	})

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.exec_context(ctx, "insert into t (id, name) values (?, 'waiting')", 2)
	}()
	time.Sleep(100 * time.Millisecond)

	for _, query := range []string{cached, "insert into t (id, name) values (?, 'uncached')"} {
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := db.exec_context(ctx, query, 3)
		cancel()
		if err == nil {
			t.Errorf("%q ran though the pool's only connection was held", query)
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Errorf("%q waited %v for a connection, past its 200 ms deadline, behind a statement being prepared", query, elapsed.Round(time.Millisecond))
		}
	}
}

// TestStatementCacheFlushHoldsNoCaller pins that flushing the full statement
// cache does not hold the database's other callers. Closing a statement waits
// for its uses in flight to finish - here a slow query - and the flush used to
// close them under the cache's lock, so every caller, its deadline unstarted,
// waited out that use.
func TestStatementCacheFlushHoldsNoCaller(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table t (id integer primary key, name text)")
	maximum := db_statement_cache_maximum
	db_statement_cache_maximum = 2
	t.Cleanup(func() { db_statement_cache_maximum = maximum })
	slow := "with recursive c(x) as (select 1 union all select x+1 from c where x<?) select count(*) from c"
	later := "update t set name='later' where id=?"
	db.exec(slow, 1)
	db.exec("insert into t (id, name) values (1, 'first')")
	db.exec(later, 1)
	db.internal.SetMaxOpenConns(3)

	used := make(chan struct{})
	go func() {
		_ = db.exec_context(context.Background(), slow, 6000000)
		close(used)
	}()
	time.Sleep(100 * time.Millisecond)
	go func() { _, _ = db.exists("select 1 from t where id=?", 1) }()
	time.Sleep(100 * time.Millisecond)

	select {
	case <-used:
		t.Fatal("the slow query finished before the caller ran, so nothing was in flight for the flush to wait on")
	default:
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	err := db.exec_context(ctx, later, 1)
	cancel()
	elapsed := time.Since(start)
	<-used
	db.statement_lock.Lock()
	_, kept := db.statement_cache[slow]
	db.statement_lock.Unlock()
	if kept {
		t.Fatal("the cache was not flushed, so the test measured nothing")
	}
	if err != nil {
		t.Errorf("the update failed: %v", err)
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("a caller waited %v behind the cache's flush, which waited for a slow query to finish", elapsed.Round(time.Millisecond))
	}
}

// TestStatementPreparedAcrossAFlushIsNotKept pins that a statement prepared
// while the cache was emptied - after DDL, as stmts_close is - is used once and
// not cached, so it cannot outlive the schema it was prepared against.
func TestStatementPreparedAcrossAFlushIsNotKept(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table t (id integer primary key, name text)")
	db.internal.SetMaxOpenConns(1)
	conn, err := db.internal.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	query := "insert into t (id, name) values (?, 'across')"
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		done <- db.exec_context(ctx, query, 1)
	}()
	time.Sleep(100 * time.Millisecond)
	db.stmts_close()
	conn.Close()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the insert failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the insert never finished")
	}
	db.statement_lock.Lock()
	_, kept := db.statement_cache[query]
	db.statement_lock.Unlock()
	if kept {
		t.Error("a statement prepared before the cache was emptied was cached after it")
	}
}

// TestAConnectionDoesNotLayAGoneDatabaseAgain: a pool opens its connections
// lazily, and one opened after the database file was removed - by a purge
// emptying the user's directory - used to create an empty database in its
// place, so the directory could no longer be removed (db_source).
func TestAConnectionDoesNotLayAGoneDatabaseAgain(t *testing.T) {
	db := pool_test_database(t, "gone.db")
	// Every statement takes a new connection.
	db.internal.SetMaxIdleConns(0)
	db.starlark.SetMaxIdleConns(0)
	path := filepath.Join(data_dir, "gone.db")
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(path + suffix); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	if _, err := db.exists("select 1 from t"); err == nil {
		t.Error("a statement on the removed database succeeded")
	}
	if _, err := db.starlark.Exec("select 1"); err == nil {
		t.Error("a Starlark statement on the removed database succeeded")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("THE POINT: a new connection laid the removed database again: %v", err)
	}
}

// TestAReadOnlyOpenReadsTheFileItNames: a "file:" name ends its path at a "?"
// and drops what follows a "#", so a read-only open of a database whose name
// holds either read another file - one it made, as the mode had gone with the
// rest of the name - instead (db_source_read): a restore's version check, a
// snapshot's quick check and its copy.
func TestAReadOnlyOpenReadsTheFileItNames(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "odd?name#1.db")
	// A plain name is no URI, so this makes the file as named.
	raw, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{"create table notes (body text)", "insert into notes (body) values ('kept')", "pragma user_version=7"} {
		if _, err := raw.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	raw.Close()
	stray := func(why string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(directory, "odd")); !os.IsNotExist(err) {
			t.Errorf("THE POINT: %s made another file for the name: %v", why, err)
		}
	}

	if version, err := restore_db_version(path); err != nil || version != 7 {
		t.Errorf("THE POINT: the restore's version check read %d (%v), want 7", version, err)
	}
	stray("the restore's version check")
	if result, ran := db_quick_check(path); !ran || result != "ok" {
		t.Errorf("the quick check answered %q, ran %v", result, ran)
	}
	stray("the quick check")
	copied := filepath.Join(t.TempDir(), "copy.db")
	if _, err := snapshot_copy_db(path, copied); err != nil {
		t.Fatalf("THE POINT: the copy failed: %v", err)
	}
	stray("the copy")
	check, err := sql.Open("sqlite3", copied)
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	var body string
	if err := check.QueryRow("select body from notes").Scan(&body); err != nil || body != "kept" {
		t.Errorf("THE POINT: the copy holds %q (%v), not the named database", body, err)
	}
	if source := db_source_read(path); !strings.HasPrefix(source, "file:") || !strings.HasSuffix(source, "%3fname%231.db?mode=ro") {
		t.Errorf("db_source_read named the file as %q", source)
	}
}

// TestABundlesSchemaCheckReadsTheFileItNames: a restored bundle's file whose
// name holds "?" or "#" is checked itself. Unescaped, the name ended at the
// "?", the check opened a fresh empty file, found nothing in its schema and
// passed, and the real file - a trigger in it - went in place unchecked.
func TestABundlesSchemaCheckReadsTheFileItNames(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "odd?name#1.db")
	raw, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"create table notes (body text)",
		"create trigger planted after insert on notes begin delete from notes; end",
	} {
		if _, err := raw.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	raw.Close()
	if err := database_schema_plain(path); err == nil {
		t.Error("THE POINT: the schema check passed a file holding a trigger")
	}
	if _, err := os.Stat(filepath.Join(directory, "odd")); !os.IsNotExist(err) {
		t.Errorf("the schema check made another file for the name: %v", err)
	}
}
