// Mochi server: a timed-out call must not leave a write lock held, and a
// transaction takes the write lock as it begins.
//
// thread.Cancel is only observed between interpreter steps, so a statement
// already inside SQLite runs to completion - the transaction must carry the
// call's context. A deferred transaction that read before another connection
// committed cannot then write.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	sqlitedrv "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
	sl "go.starlark.net/starlark"
)

// transaction_context_env opens a database with the production Starlark
// authoriser and returns it plus a thread carrying a context the test cancels.
func transaction_context_env(t *testing.T) (*sqlx.DB, *sl.Thread, context.CancelFunc) {
	t.Helper()
	raw, err := sqlitedrv.Open(filepath.Join(t.TempDir(), "app.db"), db_setup_conn_starlark)
	if err != nil {
		t.Fatalf("opening the database: %v", err)
	}
	db := sqlx.NewDb(raw, "sqlite3")
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("create table t (a integer)"); err != nil {
		t.Fatalf("seeding: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	thread := &sl.Thread{}
	thread.SetLocal("context", ctx)
	return db, thread, cancel
}

// transaction_handle opens a transaction the way api_db_transaction does.
func transaction_handle(t *testing.T, db *sqlx.DB, thread *sl.Thread) *TransactionHandle {
	t.Helper()
	tx, err := db.BeginTxx(starlark_context(thread), db_transaction_options)
	if err != nil {
		t.Fatalf("beginning a transaction: %v", err)
	}
	return &TransactionHandle{tx: tx}
}

// transaction_execute runs one statement through the production method.
func transaction_execute(thread *sl.Thread, h *TransactionHandle, query string) error {
	fn := sl.NewBuiltin("mochi.db.transaction.execute", h.sl_execute)
	_, err := h.sl_execute(thread, fn, sl.Tuple{sl.String(query)}, nil)
	return err
}

// TestACancelledCallStopsATransactionStatement is the defect: the statement
// never saw the cancellation, so it ran on holding the write lock.
func TestACancelledCallStopsATransactionStatement(t *testing.T) {
	db, thread, cancel := transaction_context_env(t)
	h := transaction_handle(t, db, thread)

	if err := transaction_execute(thread, h, "insert into t (a) values (1)"); err != nil {
		t.Fatalf("the first statement failed before any cancellation: %v", err)
	}

	cancel()

	if err := transaction_execute(thread, h, "insert into t (a) values (2)"); err == nil {
		t.Error("a statement ran after the call was cancelled; a timed-out call keeps its write lock until the statement finishes on its own")
	}
}

// TestACancelledCallReleasesTheTransaction is why the Beginx mattered as much
// as the statements: with a context on the transaction, database/sql rolls it
// back and returns the connection rather than waiting for a cleanup hook that
// is itself blocked.
func TestACancelledCallReleasesTheTransaction(t *testing.T) {
	db, thread, cancel := transaction_context_env(t)
	h := transaction_handle(t, db, thread)

	if err := transaction_execute(thread, h, "insert into t (a) values (7)"); err != nil {
		t.Fatalf("the insert failed: %v", err)
	}
	cancel()

	// database/sql rolls back asynchronously when the context is done, so give
	// it a moment rather than racing it. Each read is bounded: while the
	// transaction is still open it holds the connection, so an unbounded Get
	// waits on the pool instead of on this loop's deadline.
	deadline := time.Now().Add(5 * time.Second)
	for {
		read, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
		var total int
		err := db.GetContext(read, &total, "select count(*) from t where a=7")
		stop()
		if err == nil && total == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the uncommitted row is still pending after the call was cancelled; the transaction was not opened under the call's context, so nothing rolls it back")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestAnUncancelledTransactionStillCommits guards against the context turning
// ordinary work into an error.
func TestAnUncancelledTransactionStillCommits(t *testing.T) {
	db, thread, _ := transaction_context_env(t)
	h := transaction_handle(t, db, thread)

	for _, query := range []string{
		"insert into t (a) values (3)",
		"update t set a=4 where a=3",
	} {
		if err := transaction_execute(thread, h, query); err != nil {
			t.Fatalf("%q failed: %v", query, err)
		}
	}

	fn := sl.NewBuiltin("mochi.db.transaction.commit", h.sl_commit)
	if _, err := h.sl_commit(thread, fn, nil, nil); err != nil {
		t.Fatalf("commit failed: %v", err)
	}

	var total int
	if err := db.Get(&total, "select count(*) from t where a=4"); err != nil || total != 1 {
		t.Errorf("after commit the row count is %d (err %v), want 1", total, err)
	}
}

// TestEveryReadMethodTakesTheContext: execute is not the only one that blocks
// inside SQLite, and a read holding a snapshot open is the same problem.
func TestEveryReadMethodTakesTheContext(t *testing.T) {
	db, thread, cancel := transaction_context_env(t)
	h := transaction_handle(t, db, thread)
	cancel()

	for name, method := range map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){
		"exists": h.sl_exists,
		"row":    h.sl_row,
		"rows":   h.sl_rows,
	} {
		fn := sl.NewBuiltin("mochi.db.transaction."+name, method)
		if _, err := method(thread, fn, sl.Tuple{sl.String("select a from t")}, nil); err == nil {
			t.Errorf("%s ran after the call was cancelled", name)
		}
	}
}

// TestNoTransactionCallDropsTheContext pins the shape, including the begin.
// Every one of these methods already receives the thread; using the
// non-Context variant is dropping a context that is in hand.
func TestNoTransactionCallDropsTheContext(t *testing.T) {
	data, err := os.ReadFile("db.go")
	if err != nil {
		t.Fatalf("reading db.go: %v", err)
	}
	source := string(data)
	for _, dropped := range []string{
		"h.tx.Exec(",
		"h.tx.Query(",
		"h.tx.Queryx(",
		"db.starlark.Beginx(",
	} {
		if strings.Contains(source, dropped) {
			t.Errorf("db.go still calls %s, which runs on context.Background(); a cancelled call cannot stop it", dropped)
		}
	}
	for _, wanted := range []string{
		"h.tx.ExecContext(starlark_context(t)",
		"h.tx.QueryContext(starlark_context(t)",
		"h.tx.QueryxContext(starlark_context(t)",
		"db.starlark.BeginTxx(starlark_context(t)",
	} {
		if !strings.Contains(source, wanted) {
			t.Errorf("db.go no longer contains %s", wanted)
		}
	}
}

// transaction_counter runs one read-then-write transaction through the
// production builtin: it reads the counter, calls read, writes the value it
// read plus one, and commits. It answers the value it read.
func transaction_counter(db *DB, read func()) (int64, error) {
	thread := &sl.Thread{Name: "counter"}
	thread.SetLocal("database", db)
	defer transaction_close(thread)
	value, err := api_db_transaction(thread, sl.NewBuiltin("mochi.db.transaction", api_db_transaction), nil, nil)
	if err != nil {
		return 0, err
	}
	h := value.(*TransactionHandle)
	row, err := h.sl_row(thread, sl.NewBuiltin("transaction.row", h.sl_row), sl.Tuple{sl.String("select n from counter")}, nil)
	if err != nil {
		return 0, err
	}
	fields, _ := sl_decode(row).(map[string]any)
	n, _ := fields["n"].(int64)
	read()
	if _, err := h.sl_execute(thread, sl.NewBuiltin("transaction.execute", h.sl_execute), sl.Tuple{sl.String("update counter set n=?"), sl.MakeInt64(n + 1)}, nil); err != nil {
		return n, err
	}
	if _, err := h.sl_commit(thread, sl.NewBuiltin("transaction.commit", h.sl_commit), nil, nil); err != nil {
		return n, err
	}
	return n, nil
}

// TestReadThenWriteTransactionsBothCommit is the defect: two transactions on
// one app database that each read a counter and then write it. Begun deferred,
// the second read before the first committed and could not then write -
// "database is locked", which the busy timeout does not cover. Begun
// immediate, the second waits for the first and reads what it wrote.
func TestReadThenWriteTransactionsBothCommit(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table counter (n integer not null)")
	db.exec("insert into counter (n) values (0)")

	type outcome struct {
		read int64
		err  error
	}
	first_read := make(chan struct{})
	second_read := make(chan struct{})
	first_done := make(chan struct{})
	first := make(chan outcome, 1)
	second := make(chan outcome, 1)

	go func() {
		n, err := transaction_counter(db, func() {
			close(first_read)
			// Held until the second has read as well, which only a deferred
			// begin lets it do: an immediate one is waiting for this
			// transaction's lock.
			select {
			case <-second_read:
			case <-time.After(2 * time.Second):
			}
		})
		close(first_done)
		first <- outcome{n, err}
	}()
	go func() {
		<-first_read
		n, err := transaction_counter(db, func() {
			close(second_read)
			<-first_done
		})
		second <- outcome{n, err}
	}()

	wait := func(results chan outcome, name string) outcome {
		select {
		case result := <-results:
			return result
		case <-time.After(30 * time.Second):
			t.Fatalf("the %s transaction did not finish", name)
		}
		return outcome{}
	}
	one := wait(first, "first")
	two := wait(second, "second")

	// Begun deferred, either can be the one refused: the first when anything
	// committed after its read, the second otherwise.
	if one.err != nil {
		t.Errorf("THE POINT: the first transaction failed: %v", one.err)
	}
	if two.err != nil {
		t.Errorf("THE POINT: the second transaction failed: %v", two.err)
	}
	if two.read != 1 {
		t.Errorf("the second transaction read %d; it ran beside the first instead of after it, want 1", two.read)
	}
	if total := db.integer("select n from counter"); total != 2 {
		t.Errorf("the counter is %d after both transactions, want 2", total)
	}
}
