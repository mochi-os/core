// Mochi server: a transaction's broadcasts are sent when it commits.
//
// handle.broadcast checks a broadcast and spends its rate limit at the call,
// and holds it on the handle; the commit logs it and fans it out. A broadcast
// sent with mochi.broadcast.send from inside a transaction that then rolled
// back had already reached the subscribers, at an object version the owner
// never committed, and no resync could take it back.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// transaction_broadcast_setup makes an owner with a feed entity, and answers
// the owner, the app it broadcasts from, and the feed. The app's broadcast
// budget starts clean.
func transaction_broadcast_setup(t *testing.T) (*User, *App, string) {
	t.Helper()
	setup_replication_test(t)
	setup_users_test_schema()

	feed := withdraw_test_entity(t)
	identity := withdraw_test_entity(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-transaction', 'transaction@x')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-transaction', 'feed', 'Feed')", feed, fingerprint(feed))
	// user_owning_entity resolves only users with a person identity.
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-transaction', 'person', 'Owner')", identity, fingerprint(identity))

	user := user_by_uid("u-transaction")
	if user == nil {
		t.Fatal("user_by_uid")
	}
	app := &App{id: "transactionapp"}
	system := db_app_system(user, app)
	if system == nil {
		t.Fatal("no system database")
	}
	system.close()
	rate_limit_broadcast.reset(app.id + "/" + user.UID)
	rate_limit_broadcast_app.reset(app.id)
	t.Cleanup(func() {
		rate_limit_broadcast.reset(app.id + "/" + user.UID)
		rate_limit_broadcast_app.reset(app.id)
	})

	// A fan-out opens a Sender for each peer it queued rows for, in the
	// background; no peer is reachable here.
	open := messages_fanout_open
	messages_fanout_open = func(peer string) (*Sender, error) {
		return nil, error_sender_unreachable
	}
	t.Cleanup(func() { messages_fanout_open = open })
	return user, app, feed
}

// transaction_broadcast_thread answers a thread running as user in app, whose
// database is the data file named.
func transaction_broadcast_thread(t *testing.T, user *User, app *App, file string) *sl.Thread {
	t.Helper()
	data := db_open(file)
	data.exec("create table if not exists t (a integer)")
	thread := &sl.Thread{Name: file}
	thread.SetLocal("user", user)
	thread.SetLocal("app", app)
	thread.SetLocal("database", data)
	t.Cleanup(func() { transaction_close(thread) })
	return thread
}

// transaction_broadcast_begin opens a transaction through mochi.db.transaction
// and writes one row in it.
func transaction_broadcast_begin(thread *sl.Thread) (*TransactionHandle, error) {
	value, err := api_db_transaction(thread, sl.NewBuiltin("mochi.db.transaction", api_db_transaction), nil, nil)
	if err != nil {
		return nil, err
	}
	h := value.(*TransactionHandle)
	if err := transaction_broadcast_call(thread, h, "execute", sl.Tuple{sl.String("insert into t (a) values (1)")}); err != nil {
		return nil, err
	}
	return h, nil
}

// transaction_broadcast_open is transaction_broadcast_begin for the test's own
// goroutine.
func transaction_broadcast_open(t *testing.T, thread *sl.Thread) *TransactionHandle {
	t.Helper()
	h, err := transaction_broadcast_begin(thread)
	if err != nil {
		t.Fatalf("opening the transaction: %v", err)
	}
	return h
}

// transaction_broadcast_call calls the handle's method name as Starlark does.
func transaction_broadcast_call(thread *sl.Thread, h *TransactionHandle, name string, arguments sl.Tuple) error {
	method, err := h.Attr(name)
	if err != nil {
		return err
	}
	if method == nil {
		return fmt.Errorf("transaction has no %s", name)
	}
	_, err = sl.Call(thread, method, arguments, nil)
	return err
}

// transaction_broadcast_arguments are a broadcast's arguments: event from feed
// on key to subscribers.
func transaction_broadcast_arguments(feed, key, event string, subscribers ...sl.Value) sl.Tuple {
	data := sl.NewDict(1)
	_ = data.SetKey(sl.String("body"), sl.String(event))
	return sl.Tuple{sl.String(feed), sl.String(key), sl.NewList(subscribers), sl.String("feeds"), sl.String(event), data}
}

// transaction_broadcast_pinned answers a subscriber pinned to a peer, whose
// row a fan-out queues before it returns, and the subscriber's id.
func transaction_broadcast_pinned(t *testing.T) (string, sl.Value) {
	t.Helper()
	recipient := withdraw_test_entity(t)
	pinned := sl.NewDict(2)
	_ = pinned.SetKey(sl.String("id"), sl.String(recipient))
	_ = pinned.SetKey(sl.String("peer"), sl.String(fanout_test_peer))
	return recipient, pinned
}

// transaction_broadcast_log answers the app's broadcast log, in the order its
// rows were written, as "key:sequence:event".
func transaction_broadcast_log(t *testing.T, user *User, app *App) []string {
	t.Helper()
	db := db_app_system(user, app)
	if db == nil {
		t.Fatal("no system database")
	}
	defer db.close()
	rows, err := db.rows("select key, sequence, event from log order by rowid")
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	log := []string{}
	for _, row := range rows {
		log = append(log, fmt.Sprintf("%v:%v:%v", row["key"], row["sequence"], row["event"]))
	}
	return log
}

// transaction_broadcast_queued counts the queue rows to recipient.
func transaction_broadcast_queued(recipient string) int {
	return db_open("db/queue.db").integer("select count(*) from queue where to_entity=?", recipient)
}

// TestTransactionBroadcastSendsAtCommit: nothing is logged or queued at the
// call, and the commit logs the broadcast once, after a broadcast sent earlier.
func TestTransactionBroadcastSendsAtCommit(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")

	if _, err := api_broadcast_send(thread, sl.NewBuiltin("mochi.broadcast.send", api_broadcast_send), transaction_broadcast_arguments(feed, feed, "post/first"), nil); err != nil {
		t.Fatalf("mochi.broadcast.send: %v", err)
	}

	recipient, pinned := transaction_broadcast_pinned(t)
	h := transaction_broadcast_open(t, thread)
	if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/second", pinned)); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}

	before := []string{feed + ":1:post/first"}
	if log := transaction_broadcast_log(t, user, app); strings.Join(log, ",") != strings.Join(before, ",") {
		t.Errorf("before the commit the log is %v, want %v: the broadcast was logged at the call", log, before)
	}
	if n := transaction_broadcast_queued(recipient); n != 0 {
		t.Errorf("before the commit %d row(s) are queued to the subscriber, want 0: the broadcast was sent at the call", n)
	}

	if err := transaction_broadcast_call(thread, h, "commit", nil); err != nil {
		t.Fatalf("transaction.commit: %v", err)
	}

	after := []string{feed + ":1:post/first", feed + ":2:post/second"}
	if log := transaction_broadcast_log(t, user, app); strings.Join(log, ",") != strings.Join(after, ",") {
		t.Errorf("after the commit the log is %v, want %v", log, after)
	}
	if n := transaction_broadcast_queued(recipient); n != 1 {
		t.Errorf("after the commit %d row(s) are queued to the subscriber, want 1", n)
	}
	if n := db_open("data.db").integer("select count(*) from t"); n != 1 {
		t.Errorf("the transaction's row count is %d after the commit, want 1", n)
	}
}

// TestTransactionBroadcastRollbackSendsNothing: a rolled-back transaction, and
// one whose call ends without committing, log and queue nothing, and drop what
// they held. Each broadcasts on a key of its own, so each is judged by its own
// stream.
func TestTransactionBroadcastRollbackSendsNothing(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)

	for _, ending := range []string{"rollback", "teardown"} {
		thread := transaction_broadcast_thread(t, user, app, "data.db")
		recipient, pinned := transaction_broadcast_pinned(t)
		h := transaction_broadcast_open(t, thread)
		if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, ending, "post/create", pinned)); err != nil {
			t.Fatalf("%s: transaction.broadcast: %v", ending, err)
		}

		if ending == "rollback" {
			if err := transaction_broadcast_call(thread, h, "rollback", nil); err != nil {
				t.Fatalf("transaction.rollback: %v", err)
			}
		} else {
			transaction_close(thread)
		}

		for _, row := range transaction_broadcast_log(t, user, app) {
			if strings.HasPrefix(row, ending+":") {
				t.Errorf("%s: the log holds %s, want nothing on its stream", ending, row)
			}
		}
		if n := transaction_broadcast_queued(recipient); n != 0 {
			t.Errorf("%s: %d row(s) are queued to the subscriber, want 0", ending, n)
		}
		if len(h.broadcasts) != 0 {
			t.Errorf("%s: the handle still holds %d broadcast(s)", ending, len(h.broadcasts))
		}
	}
	if n := db_open("data.db").integer("select count(*) from t"); n != 0 {
		t.Errorf("the rolled-back row count is %d, want 0", n)
	}
}

// TestTransactionBroadcastRefusalRaisesAtTheCall: a broadcast the rate limit
// refuses fails at the call, inside the transaction, and once the app rolls
// back nothing is logged or sent, not even a broadcast it queued before.
func TestTransactionBroadcastRefusalRaisesAtTheCall(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")

	first, pinned := transaction_broadcast_pinned(t)
	h := transaction_broadcast_open(t, thread)
	if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/first", pinned)); err != nil {
		t.Fatalf("a broadcast within budget was refused: %v", err)
	}

	rate_limit_broadcast.spend(app.id+"/"+user.UID, rate_limit_broadcast.limit)
	second, refused := transaction_broadcast_pinned(t)
	err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/second", refused))
	if err == nil {
		t.Fatal("a broadcast on a spent budget was accepted at the call")
	}
	if !strings.Contains(err.Error(), "rate limit") {
		t.Errorf("refused with %q, want the rate limit error", err)
	}

	if err := transaction_broadcast_call(thread, h, "rollback", nil); err != nil {
		t.Fatalf("transaction.rollback: %v", err)
	}
	if log := transaction_broadcast_log(t, user, app); len(log) != 0 {
		t.Errorf("after the rollback the log is %v, want nothing", log)
	}
	for _, recipient := range []string{first, second} {
		if n := transaction_broadcast_queued(recipient); n != 0 {
			t.Errorf("after the rollback %d row(s) are queued to %s, want 0", n, recipient)
		}
	}
}

// TestTransactionBroadcastsLogInCallOrder: a transaction's broadcasts are
// logged in the order they were called, across streams too.
func TestTransactionBroadcastsLogInCallOrder(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")

	h := transaction_broadcast_open(t, thread)
	calls := []struct{ key, event string }{
		{"alpha", "post/one"},
		{"beta", "post/two"},
		{"alpha", "post/three"},
		{"alpha", "post/four"},
	}
	for _, call := range calls {
		if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, call.key, call.event)); err != nil {
			t.Fatalf("transaction.broadcast %s: %v", call.event, err)
		}
	}
	if err := transaction_broadcast_call(thread, h, "commit", nil); err != nil {
		t.Fatalf("transaction.commit: %v", err)
	}

	want := []string{"alpha:1:post/one", "beta:1:post/two", "alpha:2:post/three", "alpha:3:post/four"}
	if log := transaction_broadcast_log(t, user, app); strings.Join(log, ",") != strings.Join(want, ",") {
		t.Errorf("the log is %v, want %v", log, want)
	}
}

// TestTransactionBroadcastsLogInCommitOrder: a stream's sequences follow the
// order its transactions committed in, not the order they called broadcast.
// The transactions write different databases, so neither waits for the other.
func TestTransactionBroadcastsLogInCommitOrder(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	early := transaction_broadcast_thread(t, user, app, "early.db")
	late := transaction_broadcast_thread(t, user, app, "late.db")

	first := transaction_broadcast_open(t, early)
	second := transaction_broadcast_open(t, late)
	if err := transaction_broadcast_call(early, first, "broadcast", transaction_broadcast_arguments(feed, feed, "post/called-first")); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}
	if err := transaction_broadcast_call(late, second, "broadcast", transaction_broadcast_arguments(feed, feed, "post/called-second")); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}
	if err := transaction_broadcast_call(late, second, "commit", nil); err != nil {
		t.Fatalf("transaction.commit: %v", err)
	}
	if err := transaction_broadcast_call(early, first, "commit", nil); err != nil {
		t.Fatalf("transaction.commit: %v", err)
	}

	want := []string{feed + ":1:post/called-second", feed + ":2:post/called-first"}
	if log := transaction_broadcast_log(t, user, app); strings.Join(log, ",") != strings.Join(want, ",") {
		t.Errorf("the log is %v, want %v", log, want)
	}
}

// TestTransactionBroadcastHoldsItsStreamAcrossTheCommit: the stream's lock is
// held from before the commit until the broadcast is logged. The next
// transaction on the same database begins the moment this one commits; it
// must still log after this one, or a subscriber applies the two changes in
// the opposite order to the owner.
func TestTransactionBroadcastHoldsItsStreamAcrossTheCommit(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")
	next := transaction_broadcast_thread(t, user, app, "data.db")

	h := transaction_broadcast_open(t, thread)
	if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/first")); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}

	done := make(chan struct{})
	var failure error
	commit := func() error {
		if err := h.tx.Commit(); err != nil {
			return err
		}
		go func() {
			defer close(done)
			following, err := transaction_broadcast_begin(next)
			if err != nil {
				failure = err
				return
			}
			if err := transaction_broadcast_call(next, following, "broadcast", transaction_broadcast_arguments(feed, feed, "post/second")); err != nil {
				failure = err
				return
			}
			failure = transaction_broadcast_call(next, following, "commit", nil)
		}()
		// Long enough for the next transaction to commit and log, were it not
		// held back.
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
		}
		return nil
	}
	broadcasts := h.broadcasts
	h.broadcasts = nil
	if err := broadcast_commit(commit, broadcasts); err != nil {
		t.Fatalf("broadcast_commit: %v", err)
	}
	h.closed = true

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the next transaction never finished")
	}
	if failure != nil {
		t.Fatalf("the next transaction: %v", failure)
	}
	want := []string{feed + ":1:post/first", feed + ":2:post/second"}
	if log := transaction_broadcast_log(t, user, app); strings.Join(log, ",") != strings.Join(want, ",") {
		t.Errorf("the log is %v, want %v", log, want)
	}
}

// TestTransactionBroadcastFailedCommitSendsNothing: a commit that fails sends
// nothing, as a rollback does.
func TestTransactionBroadcastFailedCommitSendsNothing(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	thread.SetLocal("context", ctx)

	recipient, pinned := transaction_broadcast_pinned(t)
	h := transaction_broadcast_open(t, thread)
	if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/create", pinned)); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}

	// A cancelled call's transaction cannot commit.
	cancel()
	if err := transaction_broadcast_call(thread, h, "commit", nil); err == nil {
		t.Fatal("the commit of a cancelled call's transaction succeeded")
	}
	if log := transaction_broadcast_log(t, user, app); len(log) != 0 {
		t.Errorf("after the failed commit the log is %v, want nothing", log)
	}
	if n := transaction_broadcast_queued(recipient); n != 0 {
		t.Errorf("after the failed commit %d row(s) are queued to the subscriber, want 0", n)
	}
}

// TestTransactionBroadcastOnAClosedHandleIsRefused: a handle that has
// committed or rolled back takes no more broadcasts.
func TestTransactionBroadcastOnAClosedHandleIsRefused(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)

	for _, ending := range []string{"commit", "rollback"} {
		thread := transaction_broadcast_thread(t, user, app, "data.db")
		h := transaction_broadcast_open(t, thread)
		if err := transaction_broadcast_call(thread, h, ending, nil); err != nil {
			t.Fatalf("transaction.%s: %v", ending, err)
		}
		err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/create"))
		if err == nil || !strings.Contains(err.Error(), "transaction is closed") {
			t.Errorf("a broadcast after %s answered %v, want the closed transaction error", ending, err)
		}
	}
}

// TestTransactionBroadcastEvictsAfterTheCommitOutsideTheLock: a subscriber
// past the eviction age is dispatched to the app once the transaction has
// committed and the stream's lock is released: the app's handler may broadcast
// in turn, or write the database the transaction held.
func TestTransactionBroadcastEvictsAfterTheCommitOutsideTheLock(t *testing.T) {
	user, app, feed := transaction_broadcast_setup(t)
	thread := transaction_broadcast_thread(t, user, app, "data.db")
	down := withdraw_test_entity(t)
	db_open("db/queue.db").exec("insert into health (recipient, suspended, probed, since) values (?, ?, ?, ?)", down, now()-queue_evict_age-10, now(), now()-queue_evict_age-10)

	lock := broadcast_stream_lock(feed + "\x00" + feed)
	data := db_open("data.db")
	type dispatch struct {
		held      bool
		committed int
	}
	dispatches := []dispatch{}
	original := subscriber_dispatch
	subscriber_dispatch = func(u *User, a *App, code, reason, service, entity string, orig map[string]any, detail func() map[string]any) {
		free := lock.TryLock()
		if free {
			lock.Unlock()
		}
		dispatches = append(dispatches, dispatch{held: !free, committed: data.integer("select count(*) from t")})
	}
	defer func() { subscriber_dispatch = original }()

	h := transaction_broadcast_open(t, thread)
	if err := transaction_broadcast_call(thread, h, "broadcast", transaction_broadcast_arguments(feed, feed, "post/create", sl.String(down))); err != nil {
		t.Fatalf("transaction.broadcast: %v", err)
	}
	if len(dispatches) != 0 {
		t.Errorf("the eviction was dispatched at the call, before the commit")
	}
	if err := transaction_broadcast_call(thread, h, "commit", nil); err != nil {
		t.Fatalf("transaction.commit: %v", err)
	}

	if len(dispatches) != 1 {
		t.Fatalf("dispatched %d evictions, want one", len(dispatches))
	}
	if dispatches[0].held {
		t.Error("the eviction's handler ran while the commit held the stream's lock")
	}
	if dispatches[0].committed != 1 {
		t.Errorf("the eviction's handler saw %d committed row(s), want 1", dispatches[0].committed)
	}
}
