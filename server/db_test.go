// Mochi server: Database unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/jmoiron/sqlx"
	sl "go.starlark.net/starlark"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// Helper to create a test database
func create_test_db(t *testing.T) *DB {
	t.Helper()
	test_data_directory(t)
	db := db_open("test.db")
	t.Cleanup(func() { db.close() })
	return db
}

// TestPreparedStatementCache covers the prepared-statement cache: every *DB
// query method routes through it, writes stay visible to cached reads, a cached
// `SELECT *` picks up an ALTER'd column, and stmts_close clears it.
func TestPreparedStatementCache(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 1, "alice")
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 2, "bob")

	// row, run twice: the second call is a cache hit, same correct result.
	for i := 0; i < 2; i++ {
		r, err := db.row("SELECT name FROM t WHERE id=?", 1)
		if err != nil || r == nil || r["name"] != "alice" {
			t.Fatalf("row try %d = %v err=%v, want alice", i, r, err)
		}
	}
	if n := db.integer("SELECT count(*) FROM t"); n != 2 {
		t.Errorf("integer = %d, want 2", n)
	}
	if all, _ := db.rows("SELECT id, name FROM t ORDER BY id"); len(all) != 2 {
		t.Errorf("rows = %d, want 2", len(all))
	}
	if ok, _ := db.exists("SELECT 1 FROM t WHERE name=?", "bob"); !ok {
		t.Error("exists(bob) = false, want true")
	}

	// A write must be visible to a subsequently cached read.
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 3, "carol")
	if r, _ := db.row("SELECT name FROM t WHERE id=?", 3); r == nil || r["name"] != "carol" {
		t.Errorf("row(3) after insert = %v, want carol", r)
	}

	// Statements were actually cached.
	db.statement_lock.Lock()
	cached := len(db.statement_cache)
	db.statement_lock.Unlock()
	if cached == 0 {
		t.Error("stmt_cache is empty; expected cached statements")
	}

	// Safety: a cached `SELECT *` must reflect a column added by ALTER.
	if _, err := db.row("SELECT * FROM t WHERE id=?", 1); err != nil {
		t.Fatalf("select * before ALTER: %v", err)
	}
	db.exec("ALTER TABLE t ADD COLUMN age INTEGER DEFAULT 7")
	r, err := db.row("SELECT * FROM t WHERE id=?", 1)
	if err != nil {
		t.Fatalf("select * after ALTER: %v", err)
	}
	if _, ok := r["age"]; !ok {
		t.Errorf("cached `SELECT *` did not reflect new column after ALTER; got %v", r)
	}

	// stmts_close clears the cache; queries still work (re-prepare).
	db.stmts_close()
	db.statement_lock.Lock()
	after_close := len(db.statement_cache)
	db.statement_lock.Unlock()
	if after_close != 0 {
		t.Errorf("stmt_cache not cleared after stmts_close: %d", after_close)
	}
	if r, _ := db.row("SELECT name FROM t WHERE id=?", 2); r == nil || r["name"] != "bob" {
		t.Errorf("row after stmts_close = %v, want bob", r)
	}
}

// TestPreparedStatementCacheMigrationSafety (#10): schema introspection is
// never cached and the cache is bypassed while a migration runs, so an "add
// column if absent" guard reads the live schema and runs its ALTER once.
func TestPreparedStatementCacheMigrationSafety(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)")

	// Part 1: introspection queries must not be cached.
	introspect := "select 1 from pragma_table_info('t') where name='age'"
	db.exists(introspect)
	db.statement_lock.Lock()
	_, cached := db.statement_cache[introspect]
	db.statement_lock.Unlock()
	if cached {
		t.Error("pragma_table_info query was cached; introspection must bypass the cache (#10 part 1)")
	}

	// The idempotent add-column guard must run the ALTER exactly once — a
	// stale cached guard would re-run it and panic with a duplicate column.
	add_age := func() {
		if ok, _ := db.exists(introspect); !ok {
			db.exec("alter table t add column age integer not null default 0")
		}
	}
	add_age()
	add_age() // must be a no-op, not a duplicate-column panic
	if ok, _ := db.exists(introspect); !ok {
		t.Error("age column should exist after the guard")
	}

	// Part 2: while a migration runs, prepared() returns nil even for an
	// ordinary cacheable query; caching resumes once the window closes.
	db_migrating.Add(1)
	if st := db.prepared(context.Background(), "select id from t where id=?"); st != nil {
		t.Error("prepared() must return nil while db_migrating > 0 (#10 part 2)")
	}
	db_migrating.Add(-1)
	if st := db.prepared(context.Background(), "select id from t where id=?"); st == nil {
		t.Error("prepared() should cache again after the migration window closes")
	}
}

// TestStmtCacheClosedRetry: a cached statement closed by a concurrent
// stmts_close must be retried on the uncached path, not surfaced as "sql:
// statement is closed".
func TestStmtCacheClosedRetry(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 1, "alice")
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 2, "bob")

	// close_cached primes the cache for query then closes the cached statement
	// while leaving it in the map, so the next prepared() returns a closed
	// handle — the exact state a caller hits when a flush races its execute.
	close_cached := func(query string, prime func()) {
		prime()
		db.statement_lock.Lock()
		st, ok := db.statement_cache[query]
		db.statement_lock.Unlock()
		if !ok {
			t.Fatalf("query not cached: %q", query)
		}
		st.Close()
	}

	// row
	q_row := "SELECT name FROM t WHERE id=?"
	close_cached(q_row, func() { db.row(q_row, 1) })
	if r, err := db.row(q_row, 1); err != nil || r == nil || r["name"] != "alice" {
		t.Fatalf("row after cached-stmt close = %v err=%v, want alice", r, err)
	}

	// rows
	q_rows := "SELECT id, name FROM t ORDER BY id"
	close_cached(q_rows, func() { db.rows(q_rows) })
	if all, err := db.rows(q_rows); err != nil || len(all) != 2 {
		t.Fatalf("rows after cached-stmt close = %v err=%v, want 2", all, err)
	}

	// scans
	q_scans := "SELECT name FROM t WHERE id<=? ORDER BY id"
	var names []struct {
		Name string `db:"name"`
	}
	close_cached(q_scans, func() { db.scans(&names, q_scans, 2) })
	names = nil
	if err := db.scans(&names, q_scans, 2); err != nil || len(names) != 2 {
		t.Fatalf("scans after cached-stmt close: err=%v len=%d, want 2", err, len(names))
	}

	// exec_e: a write through a closed cached statement must still apply.
	q_exec := "UPDATE t SET name=? WHERE id=?"
	close_cached(q_exec, func() { db.exec(q_exec, "alice", 1) })
	if err := db.exec_e(q_exec, "alison", 1); err != nil {
		t.Fatalf("exec_e after cached-stmt close: %v", err)
	}
	if r, _ := db.row("SELECT name FROM t WHERE id=?", 1); r == nil || r["name"] != "alison" {
		t.Errorf("exec_e retry did not apply the update; got %v", r)
	}
}

// TestStmtCacheConcurrentClose: cached reads and writes must all succeed while
// another goroutine hammers stmts_close. Run under -race for the cache itself.
func TestStmtCacheConcurrentClose(t *testing.T) {
	db := create_test_db(t)
	db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	db.exec("INSERT INTO t (id, name) VALUES (?, ?)", 1, "alice")

	stop := make(chan struct{})
	var flusher sync.WaitGroup
	flusher.Add(1)
	go func() {
		defer flusher.Done()
		for {
			select {
			case <-stop:
				return
			default:
				db.stmts_close()
			}
		}
	}()

	var readers sync.WaitGroup
	error_channel := make(chan error, 64)
	for i := 0; i < 16; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for j := 0; j < 300; j++ {
				r, err := db.row("SELECT name FROM t WHERE id=?", 1)
				if err != nil {
					error_channel <- fmt.Errorf("row: %w", err)
					return
				}
				if r == nil || r["name"] != "alice" {
					error_channel <- fmt.Errorf("row = %v, want alice", r)
					return
				}
				// exercise the other fixed cached-stmt paths too
				if ok, err := db.exists("SELECT 1 FROM t WHERE name=?", "alice"); err != nil {
					error_channel <- fmt.Errorf("exists: %w", err)
					return
				} else if !ok {
					error_channel <- fmt.Errorf("exists(alice) = false, want true")
					return
				}
				if n := db.integer("SELECT count(*) FROM t WHERE id=?", 1); n != 1 {
					error_channel <- fmt.Errorf("integer = %d, want 1", n)
					return
				}
			}
		}()
	}
	readers.Wait()
	close(stop)
	flusher.Wait()
	close(error_channel)
	for err := range error_channel {
		t.Error(err)
	}
}

func TestDBExec(t *testing.T) {
	db := create_test_db(t)

	// Create a test table
	db.exec("CREATE TABLE test_table (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

	// Verify table exists
	exists, err := db.exists("SELECT name FROM sqlite_master WHERE type='table' AND name='test_table'")
	if err != nil {
		t.Fatalf("exists query failed: %v", err)
	}
	if !exists {
		t.Error("Table should exist after CREATE TABLE")
	}
}

// Test db.exec with insert
func TestDBExecInsert(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)")
	db.exec("INSERT INTO items (id, value) VALUES (?, ?)", 1, "hello")
	db.exec("INSERT INTO items (id, value) VALUES (?, ?)", 2, "world")

	// Verify rows exist
	exists, _ := db.exists("SELECT 1 FROM items WHERE id = ?", 1)
	if !exists {
		t.Error("Row with id=1 should exist")
	}

	exists, _ = db.exists("SELECT 1 FROM items WHERE id = ?", 2)
	if !exists {
		t.Error("Row with id=2 should exist")
	}
}

// Test db.exists function
func TestDBExists(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
	db.exec("INSERT INTO users (id, name) VALUES (1, 'Alice')")

	tests := []struct {
		name     string
		query    string
		args     []any
		expected bool
	}{
		{"existing row", "SELECT 1 FROM users WHERE id = ?", []any{1}, true},
		{"non-existing row", "SELECT 1 FROM users WHERE id = ?", []any{999}, false},
		{"name match", "SELECT 1 FROM users WHERE name = ?", []any{"Alice"}, true},
		{"name no match", "SELECT 1 FROM users WHERE name = ?", []any{"Bob"}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exists, err := db.exists(tt.query, tt.args...)
			if err != nil {
				t.Fatalf("exists query failed: %v", err)
			}
			if exists != tt.expected {
				t.Errorf("exists(%q, %v) = %v, want %v", tt.query, tt.args, exists, tt.expected)
			}
		})
	}
}

// TestDBReadFails: a read that fails at its first row is an error, not no row;
// one that fails part way is the rows before it with its error, not all there
// are.
func TestDBReadFails(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table held (id integer primary key, body text not null)")
	db.exec("insert into held (id, body) values (1, '{\"name\":\"first\"}'), (2, 'not json')")
	if row, err := db.row("select json_extract(body, '$.name') as name from held where id=2"); err == nil || row != nil {
		t.Errorf("THE POINT: a row that could not be read = %v, %v", row, err)
	}
	rows, err := db.rows("select json_extract(body, '$.name') as name from held order by id")
	if err == nil {
		t.Errorf("THE POINT: rows read only part way = %v with no error", rows)
	}
	if len(rows) != 1 || rows[0]["name"] != "first" {
		t.Errorf("the rows before the failure = %v", rows)
	}
	if row, err := db.row("select id from held where id=3"); row != nil || err != nil {
		t.Errorf("CONTROL: no row = %v, %v", row, err)
	}
	if rows, err := db.rows("select id from held where id=3"); len(rows) != 0 || err != nil {
		t.Errorf("CONTROL: no rows = %v, %v", rows, err)
	}
}

// TestStarlarkDBReadFails: an app's read that fails, at its first row or part
// way, raises, from mochi.db and from a transaction alike, rather than
// answering no row, False, or the rows before the failure as all of them.
func TestStarlarkDBReadFails(t *testing.T) {
	db := pool_test_database(t, "reads.db")
	db.exec("create table held (id integer primary key, body text not null)")
	db.exec("insert into held (id, body) values (1, '{\"name\":\"first\"}'), (2, 'not json')")
	thread := &sl.Thread{}
	thread.SetLocal("context", context.Background())
	thread.SetLocal("database", db)
	plain := func(name string, query string) (sl.Value, error) {
		return api_db_query(thread, sl.NewBuiltin(name, api_db_query), sl.Tuple{sl.String(query)}, nil)
	}
	tx, err := db.internal.BeginTxx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	h := &TransactionHandle{tx: tx}
	handle := func(name string, query string) (sl.Value, error) {
		methods := map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){"exists": h.sl_exists, "row": h.sl_row, "rows": h.sl_rows}
		call := methods[name]
		return call(thread, sl.NewBuiltin(name, call), sl.Tuple{sl.String(query)}, nil)
	}
	failing := "select json_extract(body, '$.name') as name from held where id=2"
	partial := "select json_extract(body, '$.name') as name from held order by id"
	for _, c := range []struct {
		name string
		call func(string, string) (sl.Value, error)
		kind string
	}{
		{"mochi.db.exists", plain, "exists"}, {"mochi.db.row", plain, "row"}, {"mochi.db.rows", plain, "rows"},
		{"exists", handle, "exists"}, {"row", handle, "row"}, {"rows", handle, "rows"},
	} {
		query := failing
		if c.kind == "rows" {
			query = partial
		}
		if v, err := c.call(c.name, query); err == nil {
			t.Errorf("THE POINT: %s of a read that failed = %v, no error", c.name, v)
		}
		if _, err := c.call(c.name, "select id from held where id=3"); err != nil {
			t.Errorf("CONTROL: %s of no row: %v", c.name, err)
		}
	}
	if rows, err := db_conn_rows(func() *sqlx.Conn {
		conn, err := db.internal.Connx(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}(), partial); err == nil {
		t.Errorf("THE POINT: introspection rows read part way = %v, no error", rows)
	}
}

// Test db.integer function
func TestDBInteger(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE counts (name TEXT PRIMARY KEY, count INTEGER)")
	db.exec("INSERT INTO counts (name, count) VALUES ('items', 42)")
	db.exec("INSERT INTO counts (name, count) VALUES ('users', 100)")

	result := db.integer("SELECT count FROM counts WHERE name = ?", "items")
	if result != 42 {
		t.Errorf("integer() = %d, want 42", result)
	}

	result = db.integer("SELECT count FROM counts WHERE name = ?", "users")
	if result != 100 {
		t.Errorf("integer() = %d, want 100", result)
	}
}

// Test db.row function
func TestDBRow(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
	db.exec("INSERT INTO people (id, name, age) VALUES (1, 'Alice', 30)")

	row, err := db.row("SELECT * FROM people WHERE id = ?", 1)
	if err != nil {
		t.Fatalf("row query failed: %v", err)
	}

	if row == nil {
		t.Fatal("row should not be nil")
	}

	if row["name"] != "Alice" {
		t.Errorf("row['name'] = %v, want 'Alice'", row["name"])
	}

	// age might be int64 depending on SQLite driver
	age, ok := row["age"].(int64)
	if !ok {
		t.Errorf("row['age'] type = %T, expected int64", row["age"])
	} else if age != 30 {
		t.Errorf("row['age'] = %d, want 30", age)
	}
}

// Test db.row returns nil for no results
func TestDBRowNotFound(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE empty_table (id INTEGER PRIMARY KEY)")

	row, err := db.row("SELECT * FROM empty_table WHERE id = ?", 999)
	if err != nil {
		t.Fatalf("row query failed: %v", err)
	}

	if row != nil {
		t.Error("row should be nil for non-existent row")
	}
}

// Test db.rows function
func TestDBRows(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, price REAL)")
	db.exec("INSERT INTO products (id, name, price) VALUES (1, 'Apple', 1.50)")
	db.exec("INSERT INTO products (id, name, price) VALUES (2, 'Banana', 0.75)")
	db.exec("INSERT INTO products (id, name, price) VALUES (3, 'Cherry', 2.00)")

	rows, err := db.rows("SELECT * FROM products ORDER BY id")
	if err != nil {
		t.Fatalf("rows query failed: %v", err)
	}

	if len(rows) != 3 {
		t.Fatalf("rows count = %d, want 3", len(rows))
	}

	if rows[0]["name"] != "Apple" {
		t.Errorf("rows[0]['name'] = %v, want 'Apple'", rows[0]["name"])
	}
	if rows[1]["name"] != "Banana" {
		t.Errorf("rows[1]['name'] = %v, want 'Banana'", rows[1]["name"])
	}
	if rows[2]["name"] != "Cherry" {
		t.Errorf("rows[2]['name'] = %v, want 'Cherry'", rows[2]["name"])
	}
}

// Test db.rows with empty result
func TestDBRowsEmpty(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE empty (id INTEGER PRIMARY KEY)")

	rows, err := db.rows("SELECT * FROM empty")
	if err != nil {
		t.Fatalf("rows query failed: %v", err)
	}

	if rows != nil && len(rows) != 0 {
		t.Errorf("rows should be empty, got %d rows", len(rows))
	}
}

// Test db.rows with filtering
func TestDBRowsFiltered(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE items (id INTEGER, category TEXT)")
	db.exec("INSERT INTO items VALUES (1, 'A')")
	db.exec("INSERT INTO items VALUES (2, 'B')")
	db.exec("INSERT INTO items VALUES (3, 'A')")
	db.exec("INSERT INTO items VALUES (4, 'A')")

	rows, err := db.rows("SELECT * FROM items WHERE category = ?", "A")
	if err != nil {
		t.Fatalf("rows query failed: %v", err)
	}

	if len(rows) != 3 {
		t.Errorf("rows count = %d, want 3", len(rows))
	}
}

// Test db.scan with struct
func TestDBScan(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE config (name TEXT PRIMARY KEY, value TEXT, enabled INTEGER)")
	db.exec("INSERT INTO config VALUES ('test', 'hello', 1)")

	type Config struct {
		Name    string `db:"name"`
		Value   string `db:"value"`
		Enabled int    `db:"enabled"`
	}

	var cfg Config
	found := db.scan(&cfg, "SELECT * FROM config WHERE name = ?", "test")

	if !found {
		t.Error("scan should return true for existing row")
	}

	if cfg.Name != "test" {
		t.Errorf("cfg.Name = %q, want 'test'", cfg.Name)
	}
	if cfg.Value != "hello" {
		t.Errorf("cfg.Value = %q, want 'hello'", cfg.Value)
	}
	if cfg.Enabled != 1 {
		t.Errorf("cfg.Enabled = %d, want 1", cfg.Enabled)
	}
}

// Test db.scan returns false for no results
func TestDBScanNotFound(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY)")

	type Item struct {
		ID int `db:"id"`
	}

	var item Item
	found := db.scan(&item, "SELECT * FROM items WHERE id = ?", 999)

	if found {
		t.Error("scan should return false for non-existent row")
	}
}

// Test db.scans with struct slice
func TestDBScans(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
	db.exec("INSERT INTO users VALUES (1, 'Alice')")
	db.exec("INSERT INTO users VALUES (2, 'Bob')")
	db.exec("INSERT INTO users VALUES (3, 'Charlie')")

	type User struct {
		ID   int    `db:"id"`
		Name string `db:"name"`
	}

	var users []User
	err := db.scans(&users, "SELECT * FROM users ORDER BY id")
	if err != nil {
		t.Fatalf("scans failed: %v", err)
	}

	if len(users) != 3 {
		t.Fatalf("users count = %d, want 3", len(users))
	}

	if users[0].Name != "Alice" {
		t.Errorf("users[0].Name = %q, want 'Alice'", users[0].Name)
	}
	if users[1].Name != "Bob" {
		t.Errorf("users[1].Name = %q, want 'Bob'", users[1].Name)
	}
	if users[2].Name != "Charlie" {
		t.Errorf("users[2].Name = %q, want 'Charlie'", users[2].Name)
	}
}

// Test database path creation
func TestDBOpenCreatesFile(t *testing.T) {
	tmp_dir := test_data_directory(t)

	// Create database in nested path
	db := db_open("nested/path/test.db")
	db.exec("CREATE TABLE test (id INTEGER)")
	db.close()

	// Verify file was created
	path := filepath.Join(tmp_dir, "nested", "path", "test.db")
	if !file_exists(path) {
		t.Errorf("Database file should exist at %s", path)
	}
}

// Test concurrent database access
func TestDBConcurrentAccess(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE counter (id INTEGER PRIMARY KEY, count INTEGER)")
	db.exec("INSERT INTO counter VALUES (1, 0)")

	// Run concurrent reads
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				_, _ = db.exists("SELECT 1 FROM counter WHERE id = 1")
			}
			done <- true
		}()
	}

	// Wait for all goroutines
	for i := 0; i < 10; i++ {
		<-done
	}
}

// Benchmark db.exists
func BenchmarkDBExists(b *testing.B) {
	test_data_directory(b)

	db := db_open("bench.db")
	db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY)")
	db.exec("INSERT INTO items VALUES (1)")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.exists("SELECT 1 FROM items WHERE id = ?", 1)
	}
}

// Benchmark db.row
func BenchmarkDBRow(b *testing.B) {
	tmp_dir := test_data_directory(b)
	orig_data_dir := data_dir
	data_dir = tmp_dir
	defer func() { data_dir = orig_data_dir }()

	db := db_open("bench.db")
	db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, value TEXT)")
	db.exec("INSERT INTO items VALUES (1, 'test', 'value')")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.row("SELECT * FROM items WHERE id = ?", 1)
	}
}

// Benchmark db.rows
func BenchmarkDBRows(b *testing.B) {
	test_data_directory(b)
	db := db_open("bench.db")
	db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
	for i := 0; i < 100; i++ {
		db.exec("INSERT INTO items VALUES (?, ?)", i, "item")
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.rows("SELECT * FROM items")
	}
}

// TestStarlarkAuthoriserPolicy exercises the authoriser on the Starlark pool -
// what untrusted app code sees through api_db_query. The internal pool has no
// authoriser by design and is not tested here.
func TestStarlarkAuthoriserPolicy(t *testing.T) {
	db := create_test_db(t)

	// Seed the database with a table and a row that the allow-cases
	// can read/write. Run on the internal pool so this setup is
	// itself unaffected by the authoriser under test.
	db.exec("CREATE TABLE base (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
	db.exec("CREATE INDEX base_name ON base(name)")
	db.exec("CREATE VIEW base_view AS SELECT id, name FROM base")
	db.exec("INSERT INTO base (id, name) VALUES (1, 'seed')")

	cases := []struct {
		name string
		sql  string
		deny bool // true = authoriser/string-check must reject
	}{
		// ---- denied: sandbox-escape ----
		{"ATTACH", "ATTACH DATABASE ':memory:' AS mem", true},
		{"DETACH", "DETACH DATABASE main", true},

		// ---- denied: PRAGMA writes (with arg) ----
		{"PRAGMA write =", "PRAGMA max_page_count = 999999999", true},
		{"PRAGMA write space-eq", "PRAGMA journal_mode = OFF", true},
		{"PRAGMA write parens", "PRAGMA user_version(999)", true},
		{"PRAGMA multistmt", "BEGIN; PRAGMA max_page_count = 999999999; COMMIT", true},

		// ---- allowed: PRAGMA reads (no arg) ----
		// ncruces' connector relies on `PRAGMA query_only` after the
		// ConnectHook; denying it would break every connection.
		{"PRAGMA read query_only", "PRAGMA query_only", false},
		{"PRAGMA read journal_mode", "PRAGMA journal_mode", false},
		{"PRAGMA read user_version", "PRAGMA user_version", false},

		// ---- denied: triggers ----
		// CREATE_TRIGGER / DROP_TRIGGER are caught at prepare time
		// regardless of whether the target table or trigger exists.
		{"CREATE TRIGGER", "CREATE TRIGGER t1 AFTER INSERT ON base BEGIN UPDATE base SET name='x'; END", true},
		{"CREATE TEMP TRIGGER", "CREATE TEMP TRIGGER t2 AFTER INSERT ON base BEGIN UPDATE base SET name='x'; END", true},
		// (We can't set up a trigger via internal then drop via starlark
		// without crossing a connection boundary in WAL mode, but the
		// SQLITE_DROP_TRIGGER action is in the deny list and exercised
		// in spirit by CREATE_TRIGGER's denial.)

		// ---- denied: virtual tables ----
		{"CREATE VIRTUAL TABLE", "CREATE VIRTUAL TABLE v USING fts5(content)", true},
		// DROP_VTABLE: only fires when the target is an actual virtual
		// table. We can't create one in this pool to drop, and DROP TABLE
		// against a non-vtable goes through SQLITE_DROP_TABLE (allowed),
		// so we exercise the rule via the policy inspection only.

		// ---- denied: VACUUM / ANALYZE ---- Not reachable through db.starlark.Exec
		// here; asserted via db_starlark_sql_blocked in TestStarlarkSQLPrefixBlocked
		// below.

		// ---- allowed: ordinary CRUD ----
		{"SELECT", "SELECT id, name FROM base WHERE id = 1", false},
		{"INSERT", "INSERT INTO base (name) VALUES ('alice')", false},
		{"UPDATE", "UPDATE base SET name = 'bob' WHERE id = 1", false},
		{"DELETE", "DELETE FROM base WHERE id = 1", false},

		// ---- allowed: schema (apps need these in database_create / database_upgrade) ----
		{"CREATE TABLE", "CREATE TABLE extra (id INTEGER PRIMARY KEY, payload TEXT)", false},
		{"ALTER TABLE", "ALTER TABLE extra ADD COLUMN created INTEGER NOT NULL DEFAULT 0", false},
		{"CREATE INDEX", "CREATE INDEX extra_payload ON extra(payload)", false},
		{"DROP INDEX", "DROP INDEX extra_payload", false},
		{"CREATE VIEW", "CREATE VIEW extra_view AS SELECT id FROM extra", false},
		{"DROP VIEW", "DROP VIEW extra_view", false},
		{"DROP TABLE", "DROP TABLE extra", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := db.starlark.Exec(c.sql)
			switch {
			case c.deny && err == nil:
				t.Fatalf("expected denial for %q but it succeeded", c.sql)
			case !c.deny && err != nil:
				t.Fatalf("expected %q to succeed but got error: %v", c.sql, err)
			}
		})
	}
}

// TestStarlarkPoolTransaction exercises the Starlark pool's transaction
// path — the same path api_db_transaction uses via db.starlark.BeginTxx with
// db_transaction_options. Confirms that tx INSERT/UPDATE/SELECT all work and
// that the authoriser doesn't break BEGIN IMMEDIATE, or SAVEPOINT / RELEASE
// inside a transaction.
func TestStarlarkPoolTransaction(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE tx (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

	tx, err := db.starlark.BeginTxx(context.Background(), db_transaction_options)
	if err != nil {
		t.Fatalf("BeginTxx: %v", err)
	}

	if _, err := tx.Exec("INSERT INTO tx (name) VALUES (?)", "a"); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.Exec("UPDATE tx SET name=? WHERE id=1", "b"); err != nil {
		t.Fatalf("tx UPDATE: %v", err)
	}

	var name string
	if err := tx.QueryRow("SELECT name FROM tx WHERE id=1").Scan(&name); err != nil {
		t.Fatalf("tx SELECT: %v", err)
	}
	if name != "b" {
		t.Fatalf("tx SELECT got %q, want %q", name, "b")
	}

	if _, err := tx.Exec("SAVEPOINT sp"); err != nil {
		t.Fatalf("SAVEPOINT inside tx: %v", err)
	}
	if _, err := tx.Exec("RELEASE SAVEPOINT sp"); err != nil {
		t.Fatalf("RELEASE inside tx: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Confirm the row landed.
	var count int
	if err := db.starlark.Get(&count, "SELECT count(*) FROM tx WHERE name='b'"); err != nil {
		t.Fatalf("post-commit SELECT: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row after commit, got %d", count)
	}
}

// TestStarlarkSQLPrefixBlocked covers the api-layer string-prefix gate
// (db_starlark_sql_blocked), which catches VACUUM and ANALYZE because
// SQLite has no authoriser action codes for them, and also gives apps
// a clean error for PRAGMA before it reaches the driver.
func TestStarlarkSQLPrefixBlocked(t *testing.T) {
	cases := []struct {
		name    string
		sql     string
		blocked bool
	}{
		{"PRAGMA", "PRAGMA journal_mode = OFF", true},
		{"PRAGMA lowercase", "pragma user_version = 1", true},
		{"PRAGMA leading space", "  PRAGMA user_version = 1", true},
		{"VACUUM", "VACUUM", true},
		{"VACUUM lowercase", "vacuum into 'foo.db'", true},
		{"ANALYZE", "ANALYZE base", true},
		{"ANALYZE lowercase", "analyze", true},
		{"SELECT", "SELECT * FROM users", false},
		{"INSERT", "INSERT INTO users VALUES (1)", false},
		{"UPDATE", "UPDATE users SET x=1", false},
		{"DELETE", "DELETE FROM users", false},
		{"CREATE TABLE", "CREATE TABLE x(y INT)", false},
		{"BEGIN", "BEGIN", false}, // multistmt bypass is the authoriser's job, not this layer's
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			reason := db_starlark_sql_blocked(c.sql)
			blocked := reason != ""
			if blocked != c.blocked {
				t.Fatalf("db_starlark_sql_blocked(%q) blocked=%v want %v (reason=%q)", c.sql, blocked, c.blocked, reason)
			}
		})
	}
}

// Test database page-count limit. 4 KB page size × 6,553,600 pages = 25 GB.
func TestDbMaxPageCountConstant(t *testing.T) {
	expected_limit := 6_553_600
	if db_page_count_maximum != expected_limit {
		t.Errorf("db_max_page_count = %d, expected %d", db_page_count_maximum, expected_limit)
	}
}

// Test app_user_setup grants default permissions on first app access
func TestAppUserSetup(t *testing.T) {
	// Create temp directory
	tmp_dir := test_data_directory(t)

	// Save and set data_dir

	// Create user directory
	os.MkdirAll(filepath.Join(tmp_dir, "users", "1"), 0755)

	user := &User{UID: "u1"}

	// App Manager app ID with permissions/write default
	apps_app_id := "12kqLEaEE9L3mh6modywUmo8TC3JGi3ypPZR2N2KqAMhB3VBFdL"

	// Verify no permissions exist before app_user_init
	db1 := db_user(user, "user")
	db1.permissions_setup()
	has_permission, _ := db1.exists("select 1 from permissions where app=? and permission='permissions/write' and granted=1", apps_app_id)
	if has_permission {
		t.Error("User should not have permissions/write before app_user_setup")
	}

	// Run app_user_setup for the Apps app
	app_user_setup(user, apps_app_id)

	// Verify permissions are now granted
	has_permission, _ = db1.exists("select 1 from permissions where app=? and permission='permissions/write' and granted=1", apps_app_id)
	if !has_permission {
		t.Error("User should have permissions/write after app_user_setup")
	}

	// Verify setup timestamp is recorded in apps table
	db1.apps_setup()
	setup := db1.integer("select setup from apps where app=?", apps_app_id)
	if setup == 0 {
		t.Error("Setup timestamp should be non-zero after app_user_setup")
	}

	// Run app_user_setup again - should be idempotent
	app_user_setup(user, apps_app_id)

	// Verify only one permission row exists (not duplicated)
	count := db1.integer("select count(*) from permissions where app=? and permission='permissions/write'", apps_app_id)
	if count != 1 {
		t.Errorf("Expected 1 permission row, got %d", count)
	}
}

// Test that db_user on a fresh database creates accounts with the "default" column
func TestDBUserCreatesAccountsWithDefault(t *testing.T) {
	tmp_dir := test_data_directory(t)

	// Create user directory
	os.MkdirAll(filepath.Join(tmp_dir, "users", "1"), 0755)

	user := &User{UID: "u1"}
	db := db_user(user, "user")

	// Verify accounts table has "default" column
	has_default, err := db.exists("select 1 from pragma_table_info('accounts') where name='default'")
	if err != nil {
		t.Fatalf("pragma_table_info query failed: %v", err)
	}
	if !has_default {
		t.Error("accounts table should have 'default' column")
	}

	// Clean up from databases map
	path := filepath.Join(tmp_dir, "users", "1", "user.db")
	databases_lock.Lock()
	delete(databases, path)
	databases_lock.Unlock()
	db.internal.Close()
	db.starlark.Close()
}

// Test db_app_schema_get returns 0 for new database
func TestAppSchemaGetDefault(t *testing.T) {
	db := create_test_db(t)

	version, err := db_app_schema_get(db)
	if err != nil || version != 0 {
		t.Errorf("db_app_schema_get() = %d, %v, want 0 for new database", version, err)
	}
}

// Test PRAGMA blocking handles whitespace bypass attempts
func TestPragmaBlockingWhitespace(t *testing.T) {
	tests := []struct {
		name    string
		query   string
		blocked bool
	}{
		{"normal PRAGMA", "PRAGMA max_page_count", true},
		{"lowercase pragma", "pragma user_version", true},
		{"leading spaces", "  PRAGMA max_page_count", true},
		{"leading tab", "\tPRAGMA max_page_count", true},
		{"leading newline", "\nPRAGMA max_page_count", true},
		{"leading mixed whitespace", " \t\n PRAGMA max_page_count", true},
		{"normal SELECT", "SELECT 1", false},
		{"pragma in string", "SELECT 'PRAGMA' FROM t", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trimmed := strings.TrimSpace(tt.query)
			is_pragma := len(trimmed) >= 6 && strings.EqualFold(trimmed[:6], "PRAGMA")
			if is_pragma != tt.blocked {
				t.Errorf("query %q: got blocked=%v, want %v", tt.query, is_pragma, tt.blocked)
			}
		})
	}
}

// Test db_app_schema_set and db_app_schema_get roundtrip
func TestAppSchemaSetGet(t *testing.T) {
	db := create_test_db(t)

	db_app_schema_set(db, 5)
	version, err := db_app_schema_get(db)
	if err != nil || version != 5 {
		t.Errorf("db_app_schema_get() = %d, %v, want 5", version, err)
	}

	db_app_schema_set(db, 12)
	version, err = db_app_schema_get(db)
	if err != nil || version != 12 {
		t.Errorf("db_app_schema_get() = %d, %v, want 12", version, err)
	}
}

// Test db_app_system does not create a settings table
func TestAppSystemNoSettingsTable(t *testing.T) {
	tmp_dir := test_data_directory(t)

	os.MkdirAll(filepath.Join(tmp_dir, "users", "1", "testapp"), 0755)

	user := &User{UID: "u1"}
	a := &App{id: "testapp"}
	db := db_app_system(user, a)
	if db == nil {
		t.Fatal("db_app_system returned nil")
	}

	exists, _ := db.exists("select name from sqlite_master where type='table' and name='settings'")
	if exists {
		t.Error("app.db should not have a settings table")
	}

	// Verify the access table does exist
	exists, _ = db.exists("select name from sqlite_master where type='table' and name='access'")
	if !exists {
		t.Error("app.db should have an access table")
	}

	// Attachments belong to the apps now; core creates no table for them.
	exists, _ = db.exists("select name from sqlite_master where type='table' and name='attachments'")
	if exists {
		t.Error("app.db should not have an attachments table")
	}
}

// TestAttachmentExportSweep: app.db's second step, run by the first opener of
// each app.db (db_app_system_current). A store with rows exports then drops, an empty one drops with no file, a
// missing table is untouched, an existing export is kept, a second pass is a
// no-op.
func TestAttachmentExportSweep(t *testing.T) {
	tmp_dir := test_data_directory(t)

	create := "create table attachments ( id text not null primary key, object text not null, entity text not null default '', name text not null, size integer not null, content_type text not null default '', creator text not null default '', caption text not null default '', description text not null default '', rank integer not null default 0, created integer not null )"
	insert := "insert into attachments ( id, object, entity, name, size, content_type, creator, caption, description, rank, created ) values ( ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? )"

	// u1/rows: two rows, one own and one remote, plus generated variants.
	rows := db_open("users/u1/rows/app.db")
	rows.exec(create)
	rows.exec(insert, "0123456789abcdef0123456789abcdef", "post/1", "", "photo.jpg", 1234, "image/jpeg", "creator", "caption", "", 1, 1700000000)
	rows.exec(insert, "fedcba9876543210fedcba9876543210", "post/1", "remote-entity", "remote.png", 99, "image/png", "", "", "", 2, 1700000001)
	rows.exec("create table other ( id text )")
	files := filepath.Join(tmp_dir, "users", "u1", "rows", "files")
	os.MkdirAll(filepath.Join(files, "thumbnails"), 0755)
	os.MkdirAll(filepath.Join(files, "previews"), 0755)
	os.WriteFile(filepath.Join(files, "thumbnails", "0123456789abcdef0123456789abcdef_photo_thumbnail.jpg"), []byte("x"), 0644)
	os.WriteFile(filepath.Join(files, "0123456789abcdef0123456789abcdef_photo.jpg"), []byte("original"), 0644)

	// u1/empty: the table with no rows.
	empty := db_open("users/u1/empty/app.db")
	empty.exec(create)

	// u2/none: an app.db without the table.
	none := db_open("users/u2/none/app.db")
	none.exec("create table other ( id text )")

	// u2/kept: rows, and an export already on disk from an earlier pass.
	kept := db_open("users/u2/kept/app.db")
	kept.exec(create)
	kept.exec(insert, "00000000000000000000000000000001", "o", "", "a.txt", 1, "text/plain", "", "", "", 1, 1)
	kept_files := filepath.Join(tmp_dir, "users", "u2", "kept", "files")
	os.MkdirAll(kept_files, 0755)
	os.WriteFile(filepath.Join(kept_files, attachment_export_file), []byte("[]"), 0644)

	db_app_system_upgrade("u1")
	db_app_system_upgrade("u2")

	// u1/rows: exported, dropped, variants gone, original kept.
	data, err := os.ReadFile(filepath.Join(files, attachment_export_file))
	if err != nil {
		t.Fatalf("export not written: %v", err)
	}
	var entries []map[string]any
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatalf("export is not JSON: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("export has %d entries, want 2", len(entries))
	}
	by_id := map[string]map[string]any{}
	for _, entry := range entries {
		by_id[entry["id"].(string)] = entry
	}
	own := by_id["0123456789abcdef0123456789abcdef"]
	if own == nil || own["file"] != "0123456789abcdef0123456789abcdef_photo.jpg" || own["object"] != "post/1" || own["name"] != "photo.jpg" || own["size"] != float64(1234) || own["rank"] != float64(1) || own["created"] != float64(1700000000) || own["caption"] != "caption" || own["entity"] != "" {
		t.Errorf("own row exported as %v", own)
	}
	remote := by_id["fedcba9876543210fedcba9876543210"]
	if remote == nil || remote["file"] != "" || remote["entity"] != "remote-entity" {
		t.Errorf("remote row exported as %v", remote)
	}
	if present, _ := rows.exists("select 1 from sqlite_master where type='table' and name='attachments'"); present {
		t.Error("u1/rows still has its attachments table")
	}
	if present, _ := rows.exists("select 1 from sqlite_master where type='table' and name='other'"); !present {
		t.Error("u1/rows lost a table that was not the attachments table")
	}
	if file_exists(filepath.Join(files, "thumbnails")) || file_exists(filepath.Join(files, "previews")) {
		t.Error("generated variant directories survive the drop")
	}
	if !file_exists(filepath.Join(files, "0123456789abcdef0123456789abcdef_photo.jpg")) {
		t.Error("the original bytes were removed")
	}

	// u1/empty: dropped, no file.
	if present, _ := empty.exists("select 1 from sqlite_master where type='table' and name='attachments'"); present {
		t.Error("u1/empty still has its attachments table")
	}
	if file_exists(filepath.Join(tmp_dir, "users", "u1", "empty", "files", attachment_export_file)) {
		t.Error("an empty store wrote an export")
	}

	// u2/none: untouched.
	if file_exists(filepath.Join(tmp_dir, "users", "u2", "none", "files")) {
		t.Error("an app.db without the table grew a files directory")
	}

	// u2/kept: the earlier export stands, the table is dropped.
	if data, _ := os.ReadFile(filepath.Join(kept_files, attachment_export_file)); string(data) != "[]" {
		t.Errorf("an existing export was rewritten: %q", data)
	}
	if present, _ := kept.exists("select 1 from sqlite_master where type='table' and name='attachments'"); present {
		t.Error("u2/kept still has its attachments table")
	}

	// A second pass has nothing to do and changes nothing.
	os.Remove(filepath.Join(files, attachment_export_file))
	db_app_system_upgrade("u1")
	db_app_system_upgrade("u2")
	if file_exists(filepath.Join(files, attachment_export_file)) {
		t.Error("a second pass rewrote an export from a table that no longer exists")
	}
}

// BenchmarkStarlarkPoolExec measures the per-call Connx + ExecContext + Close
// round-trip that api_db_query uses.
func BenchmarkStarlarkPoolExec(b *testing.B) {
	db := create_test_db_b(b)

	db.exec("CREATE TABLE bench (id INTEGER PRIMARY KEY, n INTEGER)")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, err := db.starlark.Connx(ctx)
		if err != nil {
			b.Fatal(err)
		}
		_, err = conn.ExecContext(ctx, "INSERT INTO bench (n) VALUES (?)", i)
		conn.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStarlarkPoolQuery is the read-side analogue.
func BenchmarkStarlarkPoolQuery(b *testing.B) {
	db := create_test_db_b(b)

	db.exec("CREATE TABLE bench (id INTEGER PRIMARY KEY, n INTEGER)")
	for i := 0; i < 1000; i++ {
		db.exec("INSERT INTO bench (n) VALUES (?)", i)
	}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, err := db.starlark.Connx(ctx)
		if err != nil {
			b.Fatal(err)
		}
		var n int
		err = conn.GetContext(ctx, &n, "SELECT n FROM bench WHERE id = ?", (i%1000)+1)
		conn.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkInternalPoolExec is the same but on the no-authoriser
// internal pool — the difference between the two benchmarks is the
// per-statement authoriser callback overhead.
func BenchmarkInternalPoolExec(b *testing.B) {
	db := create_test_db_b(b)

	db.exec("CREATE TABLE bench (id INTEGER PRIMARY KEY, n INTEGER)")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, err := db.internal.Connx(ctx)
		if err != nil {
			b.Fatal(err)
		}
		_, err = conn.ExecContext(ctx, "INSERT INTO bench (n) VALUES (?)", i)
		conn.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// create_test_db_b is the bench-flavoured create_test_db. Same body —
// testing.TB lets benchmarks share the helper without retyping it.
func create_test_db_b(b *testing.B) *DB {
	b.Helper()
	test_data_directory(b)
	db := db_open("bench.db")
	b.Cleanup(func() {
		db.close()
	})
	return db
}

// TestStarlarkPoolConcurrent stresses the Starlark pool through the paths
// api_db_query takes: connection leaks, data races under -race, and one
// goroutine's failed BEGIN/PRAGMA/COMMIT poisoning another's transaction.
func TestStarlarkPoolConcurrent(t *testing.T) {
	db := create_test_db(t)

	db.exec("CREATE TABLE conc (id INTEGER PRIMARY KEY, who TEXT NOT NULL, n INTEGER NOT NULL)")

	const goroutines = 8
	const iterations = 200

	var (
		ctx           = context.Background()
		wg            sync.WaitGroup
		error_channel = make(chan error, goroutines*iterations)
		inserts       atomic.Int64
		selects       atomic.Int64
		txs           atomic.Int64
		denials       atomic.Int64
	)

	worker := func(id int) {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			switch i % 4 {
			case 0: // simple insert via per-call Connx (mirrors api_db_query)
				conn, err := db.starlark.Connx(ctx)
				if err != nil {
					error_channel <- fmt.Errorf("g%d i%d Connx: %w", id, i, err)
					return
				}
				_, err = conn.ExecContext(ctx, "INSERT INTO conc (who, n) VALUES (?, ?)", fmt.Sprintf("g%d", id), i)
				conn.Close()
				if err != nil {
					error_channel <- fmt.Errorf("g%d i%d INSERT: %w", id, i, err)
					return
				}
				inserts.Add(1)
			case 1: // SELECT
				conn, err := db.starlark.Connx(ctx)
				if err != nil {
					error_channel <- fmt.Errorf("g%d i%d Connx: %w", id, i, err)
					return
				}
				rows, err := conn.QueryxContext(ctx, "SELECT id FROM conc WHERE who = ?", fmt.Sprintf("g%d", id))
				if err != nil {
					conn.Close()
					error_channel <- fmt.Errorf("g%d i%d SELECT: %w", id, i, err)
					return
				}
				for rows.Next() {
				}
				rows.Close()
				conn.Close()
				selects.Add(1)
			case 2: // full transaction via the same path api_db_transaction takes
				tx, err := db.starlark.BeginTxx(ctx, db_transaction_options)
				if err != nil {
					error_channel <- fmt.Errorf("g%d i%d BeginTxx: %w", id, i, err)
					return
				}
				if _, err := tx.Exec("INSERT INTO conc (who, n) VALUES (?, ?)", fmt.Sprintf("g%d-tx", id), i); err != nil {
					tx.Rollback()
					error_channel <- fmt.Errorf("g%d i%d tx INSERT: %w", id, i, err)
					return
				}
				if err := tx.Commit(); err != nil {
					error_channel <- fmt.Errorf("g%d i%d Commit: %w", id, i, err)
					return
				}
				txs.Add(1)
			case 3: // multistmt with denied PRAGMA inside — must NOT poison the pool
				// Use a per-call conn with defensive ROLLBACK, mirroring
				// what api_db_query does. If we drop the rollback, the
				// next iteration's Beginx on the same conn fails with
				// "cannot start a transaction within a transaction".
				conn, err := db.starlark.Connx(ctx)
				if err != nil {
					error_channel <- fmt.Errorf("g%d i%d Connx: %w", id, i, err)
					return
				}
				_, err = conn.ExecContext(ctx, "BEGIN; PRAGMA max_page_count = 999999999; COMMIT")
				if err == nil {
					conn.Close()
					error_channel <- fmt.Errorf("g%d i%d expected denial for multistmt PRAGMA write", id, i)
					return
				}
				// The defensive rollback that api_db_query does:
				_, _ = conn.ExecContext(ctx, "ROLLBACK")
				conn.Close()
				denials.Add(1)
			}
		}
	}

	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go worker(g)
	}
	wg.Wait()
	close(error_channel)

	for err := range error_channel {
		t.Errorf("%v", err)
	}

	// Sanity-check totals: each goroutine ran iterations/4 of each kind.
	want := int64(goroutines * iterations / 4)
	if inserts.Load() != want {
		t.Errorf("inserts = %d, want %d", inserts.Load(), want)
	}
	if selects.Load() != want {
		t.Errorf("selects = %d, want %d", selects.Load(), want)
	}
	if txs.Load() != want {
		t.Errorf("transactions = %d, want %d", txs.Load(), want)
	}
	if denials.Load() != want {
		t.Errorf("denials = %d, want %d", denials.Load(), want)
	}

	// Final row count: inserts + tx-inserts.
	var n int
	if err := db.starlark.Get(&n, "SELECT count(*) FROM conc"); err != nil {
		t.Fatalf("final count: %v", err)
	}
	if want := int(inserts.Load() + txs.Load()); n != want {
		t.Errorf("final count = %d, want %d", n, want)
	}
}

// TestDbUserForThread covers principal_storage, which picks whose database
// mochi.db.* acts on. The "logged-in + entity owned by another user" case
// guards the rule that subscribe-style writes land in the requester's database,
// never the owner's.
func TestDbUserForThread(t *testing.T) {
	alice := &User{UID: "alice"}
	bob := &User{UID: "bob"}

	// An action reached through a hosted domain route, declared as app.json
	// declares it: a site action publishes the route owner's website, and every
	// other action keeps a signed-in caller on their own storage.
	action_with_route := func(ctx string, site bool) *Action {
		return &Action{
			domain: &DomainInfo{
				route: &DomainRouteInfo{context: ctx},
			},
			definition: &AppAction{Site: site},
		}
	}

	// A request that reached the app by its own path carries an action whose
	// route is None, which is what distinguishes it from one that matched a
	// route setting no context.
	action_direct := func() *Action {
		return &Action{domain: &DomainInfo{}}
	}

	tests := []struct {
		name       string
		user       *User
		owner      *User
		action     *Action
		want       *User
		want_error bool
	}{
		{
			name:  "anonymous_reads_owner_db",
			user:  nil,
			owner: alice,
			want:  alice,
		},
		{
			name:       "anonymous_with_no_owner_errors",
			user:       nil,
			owner:      nil,
			want_error: true,
		},
		{
			name:  "logged_in_no_entity_uses_own_db",
			user:  alice,
			owner: nil,
			want:  alice,
		},
		{
			name:  "logged_in_own_entity_uses_own_db",
			user:  alice,
			owner: alice,
			want:  alice,
		},
		{
			name:  "logged_in_other_entity_keeps_own_db",
			user:  alice,
			owner: bob,
			want:  alice,
		},
		// A signed-in caller of any action but a site action keeps their own
		// storage on a route carrying a context: a subscribe, a vote or a sort
		// order would otherwise be written into the owner's rows.
		{
			name:   "logged_in_context_route_other_action_keeps_own_db",
			user:   alice,
			owner:  bob,
			action: action_with_route("blog", false),
			want:   alice,
		},
		{
			name:   "logged_in_context_route_site_action_uses_route_owner",
			user:   alice,
			owner:  bob,
			action: action_with_route("blog", true),
			want:   bob,
		},
		{
			name:   "anonymous_context_route_other_action_reads_owner_db",
			user:   nil,
			owner:  bob,
			action: action_with_route("blog", false),
			want:   bob,
		},
		{
			name:   "anonymous_context_route_site_action_reads_owner_db",
			user:   nil,
			owner:  bob,
			action: action_with_route("blog", true),
			want:   bob,
		},
		{
			name:       "logged_in_context_route_site_action_no_owner_errors",
			user:       alice,
			owner:      nil,
			action:     action_with_route("blog", true),
			want_error: true,
		},
		// An action with an empty domain context is not "domain routing"
		// — main-site requests carry an Action but no route, so the
		// logged-in branch must still return the user's own DB, site action
		// or not.
		{
			name:   "logged_in_main_site_action_uses_own_db",
			user:   alice,
			owner:  bob,
			action: action_with_route("", true),
			want:   alice,
		},
		// A request that reached the app by its own path carries no route
		// at all, and must likewise read the requester's own database.
		{
			name:   "logged_in_direct_request_uses_own_db",
			user:   alice,
			owner:  bob,
			action: action_direct(),
			want:   alice,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			thread := &sl.Thread{Name: "test"}
			if tc.user != nil {
				thread.SetLocal("user", tc.user)
			}
			if tc.owner != nil {
				thread.SetLocal("owner", tc.owner)
			}
			if tc.action != nil {
				thread.SetLocal("action", tc.action)
			}

			got, err := principal_storage(thread)
			if tc.want_error {
				if err == nil {
					t.Fatalf("principal_storage() = %v, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("principal_storage() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("principal_storage() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestDbCreateIdempotentOverPreservedDB (#30): db_create must run cleanly over
// a directory.db a restore preserved, and be safely re-runnable.
func TestDbCreateIdempotentOverPreservedDB(t *testing.T) {
	orig := data_dir
	data_dir = t.TempDir()
	defer func() { data_dir = orig }()
	if err := os.MkdirAll(filepath.Join(data_dir, "db"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Simulate the restore having preserved directory.db with its (full) entries
	// table — schema matches db_create so its indexes resolve.
	d := db_open("db/directory.db")
	d.exec(entries_schema)

	// Used to panic on the preserved entries table; must complete now.
	db_create()

	// Fully re-runnable: a second db_create is a no-op, not a panic.
	db_create()
}

// snapshot_integrity_ok reports whether db_quick_check ran on the database at
// path and found it clean; a check that could not run counts as not clean.
func snapshot_integrity_ok(path string) bool {
	result, ran := db_quick_check(path)
	return ran && result == "ok"
}

// TestSnapshotIntegrityGate pins db_quick_check: a clean database passes and
// one with a corrupted page fails.
func TestSnapshotIntegrityGate(t *testing.T) {
	setup_replication_test(t)

	clean_rel := "gate-clean.db"
	clean_path := filepath.Join(data_dir, clean_rel)
	c := db_open(clean_rel)
	c.exec("create table t (id integer primary key, v blob)")
	payload := strings.Repeat("x", 1024)
	for i := 0; i < 300; i++ { // ~300 KB -> dozens of btree pages
		c.exec("insert into t (id, v) values (?, ?)", i, payload)
	}
	c.exec("PRAGMA wal_checkpoint(TRUNCATE)") // flush the WAL into the main file

	if !snapshot_integrity_ok(clean_path) {
		t.Fatal("clean snapshot must pass the integrity gate")
	}

	// Corrupt a copy: garble pages 2..10 so their page-type bytes are invalid.
	corrupt_path := filepath.Join(data_dir, "gate-corrupt.db")
	data, err := os.ReadFile(clean_path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 4096; i < 40960 && i < len(data); i++ {
		data[i] = 0xFF
	}
	if err := os.WriteFile(corrupt_path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if snapshot_integrity_ok(corrupt_path) {
		t.Fatal("corrupt snapshot must be rejected by the integrity gate")
	}
}

// Mochi server: proactive corruption-detection watchdog regression (#6/#7).
//
// Application Interface Exception - see license.txt and license-exception.md.
func TestDbIntegrityWatchdog(t *testing.T) {
	setup_replication_test(t)

	orig := db_integrity_per_check_maximum
	db_integrity_per_check_maximum = 1000 // check every due DB in one pass
	defer func() { db_integrity_per_check_maximum = orig }()

	// Clean DB: recorded as checked with an ok timestamp, not flagged.
	clean := db_open("users/u/clean/db/app.db")
	clean.exec("create table t (id integer primary key, v text)")
	for i := 0; i < 50; i++ {
		clean.exec("insert into t (id, v) values (?, 'x')", i)
	}
	db_integrity_watchdog()
	v, ok := db_integrity_state.Load(clean.path)
	if !ok {
		t.Fatal("clean DB should be recorded as checked")
	}
	if _, is_time := v.(int64); !is_time {
		t.Fatalf("clean DB state = %v, want an ok timestamp", v)
	}

	// Throttle: an immediate second pass must not re-check (recently checked).
	db_integrity_watchdog()
	if v2, _ := db_integrity_state.Load(clean.path); v2 != v {
		t.Error("clean DB re-checked within the throttle period")
	}

	// Corrupt DB: garble btree pages on disk under the open handle; the
	// watchdog's read-only quick_check sees it and flags the DB.
	corrupt := db_open("users/u/corrupt/db/app.db")
	corrupt.exec("create table t (id integer primary key, v blob)")
	payload := strings.Repeat("x", 1024)
	for i := 0; i < 300; i++ {
		corrupt.exec("insert into t (id, v) values (?, ?)", i, payload)
	}
	corrupt.exec("PRAGMA wal_checkpoint(TRUNCATE)") // flush WAL into the main file
	data, err := os.ReadFile(corrupt.path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 4096; i < 40960 && i < len(data); i++ {
		data[i] = 0xFF
	}
	if err := os.WriteFile(corrupt.path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	db_integrity_watchdog()
	if state, _ := db_integrity_state.Load(corrupt.path); state != "corrupt" {
		t.Fatalf("corrupt DB state = %v, want \"corrupt\"", state)
	}
}

// Mochi server: WAL watchdog regression (#6).
//
// Application Interface Exception - see license.txt and license-exception.md.
func TestDbWalWatchdogReclaimsTransientStrikesStarved(t *testing.T) {
	setup_replication_test(t)

	orig := db_wal_warn_bytes
	db_wal_warn_bytes = 256 * 1024 // 256 KB so the test needs only a small WAL
	defer func() { db_wal_warn_bytes = orig }()

	db := db_open("users/u-wal/test/db/big.db")
	db.exec("create table t (id integer primary key, v blob)")
	payload := strings.Repeat("x", 16*1024) // 16 KB rows, below the 4 MB autocheckpoint

	strikes := func() int {
		if v, ok := db_wal_strikes.Load(db.path); ok {
			return v.(int)
		}
		return -1
	}

	// Transient: an oversized WAL with no blocking reader is reclaimed by the
	// watchdog's checkpoint, so no strike accrues.
	for i := 0; i < 40; i++ { // ~640 KB > threshold
		db.exec("insert into t (id, v) values (?, ?)", i, payload)
	}
	db_wal_watchdog()
	if strikes() != -1 {
		t.Fatalf("transient WAL must reclaim (no strike); got %d", strikes())
	}

	// Sustained: a reader pins an old WAL frame so the checkpoint can't reclaim;
	// strikes accrue one per pass up to the warn threshold.
	reader, err := db.internal.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback()
	var c int
	_ = reader.Get(&c, "select count(*) from t") // pin the snapshot here

	for i := 100; i < 160; i++ {
		db.exec("insert into t (id, v) values (?, ?)", i, payload)
	}
	for pass := 1; pass <= db_wal_warn_strikes; pass++ {
		db_wal_watchdog()
		if strikes() != pass {
			t.Fatalf("strike after pass %d = %d, want %d (reader-pinned WAL must not reclaim)", pass, strikes(), pass)
		}
	}

	// Releasing the reader lets the next pass reclaim the WAL and clear strikes.
	reader.Rollback()
	db_wal_watchdog()
	if strikes() != -1 {
		t.Fatalf("after reader released, WAL must reclaim and strike clear; got %d", strikes())
	}
}

// TestExistsReportsAFailedRead is #131's cause: exists answered (false, nil)
// when the row could not be read, since Next reports false for an error as for
// no row, and callers took a failed read for an absent one - queue_screen
// deleted queued messages as from deleted entities.
func TestExistsReportsAFailedRead(t *testing.T) {
	db := create_test_db(t)
	found, err := db.exists("select abs(-9223372036854775807 - 1)")
	if err == nil {
		t.Errorf("THE POINT: a read that failed answered found=%v with no error", found)
	}
	if found, err := db.exists("select 1 where 0"); found || err != nil {
		t.Errorf("control: no row answered %v, %v", found, err)
	}
}

// TestDatabaseParametersRefuseASequenceBesideOthers. A peer's array arrives as
// a tuple, and one an app decoded itself as a list; spread where an app passed
// it as one value, it shifts every later parameter into the next column, and
// an empty one elsewhere keeps the count the driver checks, so the write lands
// in another row's columns.
func TestDatabaseParametersRefuseASequenceBesideOthers(t *testing.T) {
	both := sl.Tuple{sl.String("a"), sl.String("b")}
	if _, err := db_parameters(sl.Tuple{sl.String("crm"), both, sl.Tuple{}, sl.String("name")}); err == nil {
		t.Error("THE POINT: a tuple beside other parameters was spread into them")
	}
	if _, err := db_parameters(sl.Tuple{sl.String("crm"), sl.Tuple{}}); err == nil {
		t.Error("THE POINT: an empty tuple beside another parameter was taken as no parameters")
	}

	// A list is refused beside other values as a tuple is: an app's own
	// json.decode answers a JSON array as a list, which spread there shifts
	// the parameters after it exactly as a peer's tuple did.
	if _, err := db_parameters(sl.Tuple{sl.String("crm"), sl.NewList([]sl.Value{sl.String("x"), sl.String("y")}), sl.NewList(nil), sl.MakeInt(3)}); err == nil {
		t.Error("THE POINT: a list beside other parameters was spread into them")
	}
	if _, err := db_parameters(sl.Tuple{sl.NewList(nil), sl.String("crm")}); err == nil {
		t.Error("THE POINT: an empty list beside another parameter was taken as no parameters")
	}

	// A list or tuple alone is the parameter list.
	alone, err := db_parameters(sl.Tuple{both})
	if err != nil || len(alone) != 2 || alone[0] != "a" || alone[1] != "b" {
		t.Errorf("control: a tuple alone gave %v, %v; want [a b]", alone, err)
	}
	listed, err := db_parameters(sl.Tuple{sl.NewList([]sl.Value{sl.String("a"), sl.MakeInt(1)})})
	if err != nil || len(listed) != 2 {
		t.Errorf("control: a list alone gave %v, %v; want two parameters", listed, err)
	}
	scalars, err := db_parameters(sl.Tuple{sl.String("crm"), sl.MakeInt(2), sl.None})
	if err != nil || len(scalars) != 3 {
		t.Errorf("control: three values gave %v, %v; want three parameters", scalars, err)
	}
}
