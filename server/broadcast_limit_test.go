// Mochi server: broadcast fan-out is metered by recipient count.
//
// Broadcast is the only send API that turns one call into N wire messages and N
// queue.db rows. It charges rate_limit_broadcast, its own bucket sized for the
// per-recipient unit: sharing rate_limit_net_send would refuse feeds' RSS
// ingest, which broadcasts once per imported item to every subscriber.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// broadcast_limit_setup mints an owner with a feed entity and returns the
// thread api_broadcast_send runs on, the feed id, and the app whose budget
// is charged. The app's budget starts clean.
func broadcast_limit_setup(t *testing.T) (*sl.Thread, string, *App) {
	t.Helper()
	setup_users_test_schema()

	feed := withdraw_test_entity(t)
	identity := withdraw_test_entity(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-limit', 'limit@x')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-limit', 'feed', 'Feed')", feed, fingerprint(feed))
	// user_owning_entity resolves only users with a person identity.
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-limit', 'person', 'Owner')", identity, fingerprint(identity))

	user := user_by_uid("u-limit")
	if user == nil {
		t.Fatal("user_by_uid")
	}
	app := &App{id: "limitapp"}

	thread := &sl.Thread{}
	thread.SetLocal("user", user)
	thread.SetLocal("app", app)

	// Create the system tables up front so a REFUSED send can be
	// distinguished from one that never got a log table to write to.
	if db_app_system(user, app) == nil {
		t.Fatal("no system database")
	}
	rate_limit_broadcast.reset(broadcast_limit_owner(app))
	rate_limit_broadcast_app.reset(app.id)

	return thread, feed, app
}

// broadcast_limit_owner is the key the setup's account is charged under.
func broadcast_limit_owner(app *App) string {
	return app.id + "/u-limit"
}

// broadcast_limit_send calls the real API with the given subscriber list.
func broadcast_limit_send(thread *sl.Thread, feed string, subscribers []sl.Value) error {
	data := sl.NewDict(1)
	_ = data.SetKey(sl.String("body"), sl.String("hello"))
	builtin := sl.NewBuiltin("mochi.broadcast.send", api_broadcast_send)
	_, err := api_broadcast_send(thread, builtin, sl.Tuple{
		sl.String(feed), sl.String(feed), sl.NewList(subscribers),
		sl.String("feeds"), sl.String("post/create"), data,
	}, nil)
	return err
}

// broadcast_limit_sequences counts log rows for the stream. Zero means the call
// was refused before a sequence was allocated, which is the property that
// matters.
func broadcast_limit_sequences(t *testing.T, thread *sl.Thread, key string) int {
	t.Helper()
	user, _ := thread.Local("user").(*User)
	app, _ := thread.Local("app").(*App)
	db := db_app_system(user, app)
	if db == nil {
		t.Fatal("no system database")
	}
	return db.integer("select count(*) from log where key=?", key)
}

// TestBroadcastChargesOnePerRecipient. The cost of a call is its recipient
// count, not one: a budget of four is spent by a single four-subscriber
// broadcast. Charging one per call (the mochi.message.send shape) would
// leave three-quarters of the budget intact here.
func TestBroadcastChargesOnePerRecipient(t *testing.T) {
	setup_replication_test(t)
	thread, feed, app := broadcast_limit_setup(t)

	limit := rate_limit_broadcast.limit
	defer func() { rate_limit_broadcast.limit = limit }()
	rate_limit_broadcast.limit = 4

	subscribers := []sl.Value{}
	recipients := []string{}
	for range 4 {
		id := withdraw_test_entity(t)
		recipients = append(recipients, id)
		subscribers = append(subscribers, sl.String(id))
	}
	if err := broadcast_limit_send(thread, feed, subscribers); err != nil {
		t.Fatalf("a send within budget was refused: %v", err)
	}
	if !rate_limit_broadcast.exhausted(broadcast_limit_owner(app)) {
		t.Error("four recipients did not spend a budget of four - the call is being charged as one message, not as one per recipient")
	}

	// m.send() runs on a goroutine: a row still in flight when
	// setup_replication_test removes the temp directory panics the test binary.
	broadcast_limit_await(t, recipients)
}

// TestBroadcastSendRefusesAnOverlongKey is #67: every subscriber keeps a
// position under the key, so mochi.broadcast.send refuses one over
// broadcast_key_maximum before anything is logged.
func TestBroadcastSendRefusesAnOverlongKey(t *testing.T) {
	setup_replication_test(t)
	thread, feed, _ := broadcast_limit_setup(t)
	long := strings.Repeat("k", broadcast_key_maximum+1)
	builtin := sl.NewBuiltin("mochi.broadcast.send", api_broadcast_send)
	if _, err := api_broadcast_send(thread, builtin, sl.Tuple{
		sl.String(feed), sl.String(long), sl.NewList(nil),
		sl.String("feeds"), sl.String("post/create"), sl.NewDict(0),
	}, nil); err == nil {
		t.Error("THE POINT: a send with an over-long key was taken")
	}
	if n := broadcast_limit_sequences(t, thread, long); n != 0 {
		t.Errorf("a send with an over-long key logged %d row(s)", n)
	}
	if _, err := api_broadcast_send(thread, builtin, sl.Tuple{
		sl.String(feed), sl.String(long[:broadcast_key_maximum]), sl.NewList(nil),
		sl.String("feeds"), sl.String("post/create"), sl.NewDict(0),
	}, nil); err != nil {
		t.Errorf("a send with a key at the bound was refused: %v", err)
	}
	// The app's own writes of a position take the same bound.
	if _, err := api_broadcast_advance(thread, sl.NewBuiltin("mochi.broadcast.advance", api_broadcast_advance), sl.Tuple{sl.String("peer-x"), sl.String(long), sl.MakeInt(1)}, nil); err == nil {
		t.Error("mochi.broadcast.advance took an over-long key")
	}
	if _, err := api_broadcast_touch(thread, sl.NewBuiltin("mochi.broadcast.touch", api_broadcast_touch), sl.Tuple{sl.String(long)}, nil); err == nil {
		t.Error("mochi.broadcast.touch took an over-long key")
	}
}

// TestBroadcastSubscriberRefusesAnOverlongKey is #613.1: the subscriber
// builtins stored whatever key and subscriber an app named, where every other
// write under a key is held to broadcast_key_maximum. add also takes an entity
// alone; remove takes any subscriber, so a record stored before still revokes.
func TestBroadcastSubscriberRefusesAnOverlongKey(t *testing.T) {
	setup_replication_test(t)
	thread, feed, _ := broadcast_limit_setup(t)
	member := withdraw_test_entity(t)
	long := strings.Repeat("k", broadcast_key_maximum+1)
	add := sl.NewBuiltin("mochi.broadcast.subscriber.add", api_broadcast_subscriber_add)
	remove := sl.NewBuiltin("mochi.broadcast.subscriber.remove", api_broadcast_subscriber_remove)
	user, _ := thread.Local("user").(*User)
	app, _ := thread.Local("app").(*App)
	rows := func(key string) int {
		db := db_app_system(user, app)
		defer db.close()
		return db.integer("select count(*) from subscribed where key=?", key)
	}

	if _, err := api_broadcast_subscriber_add(thread, add, sl.Tuple{sl.String(feed), sl.String(member)}, nil); err != nil || rows(feed) == 0 {
		t.Fatalf("CONTROL: a subscriber was not added: %v", err)
	}
	if _, err := api_broadcast_subscriber_add(thread, add, sl.Tuple{sl.String(long), sl.String(member)}, nil); err == nil {
		t.Error("THE POINT: subscriber.add took an over-long key")
	}
	if n := rows(long); n != 0 {
		t.Errorf("subscriber.add stored %d row(s) under an over-long key", n)
	}
	if _, err := api_broadcast_subscriber_add(thread, add, sl.Tuple{sl.String(feed), sl.String("not an entity")}, nil); err == nil {
		t.Error("subscriber.add took a subscriber that is not an entity")
	}
	if _, err := api_broadcast_subscriber_remove(thread, remove, sl.Tuple{sl.String(long), sl.String(member)}, nil); err == nil {
		t.Error("subscriber.remove took an over-long key")
	}
	if removed, err := api_broadcast_subscriber_remove(thread, remove, sl.Tuple{sl.String(feed), sl.String(member)}, nil); err != nil || removed != sl.True {
		t.Errorf("subscriber.remove did not revoke the subscriber: %v %v", removed, err)
	}
}

// broadcast_limit_await blocks until each recipient has its queued row.
func broadcast_limit_await(t *testing.T, recipients []string) {
	t.Helper()
	queue := db_open("db/queue.db")
	deadline := time.Now().Add(5 * time.Second)
	for _, recipient := range recipients {
		for queue.integer("select count(*) from queue where to_entity=?", recipient) != 1 {
			if time.Now().After(deadline) {
				t.Fatalf("recipient %s: queue row never appeared", recipient)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// TestBroadcastRefusesASpentBudgetBeforeTheLogAppend. Refusing partway through
// the fan-out would leave a log row resync replays to the rest as a delivery.
func TestBroadcastRefusesASpentBudgetBeforeTheLogAppend(t *testing.T) {
	setup_replication_test(t)
	thread, feed, app := broadcast_limit_setup(t)

	rate_limit_broadcast.spend(broadcast_limit_owner(app), rate_limit_broadcast.limit)
	if !rate_limit_broadcast.exhausted(broadcast_limit_owner(app)) {
		t.Fatal("budget did not exhaust")
	}

	err := broadcast_limit_send(thread, feed, []sl.Value{
		sl.String(withdraw_test_entity(t)),
		sl.String(withdraw_test_entity(t)),
	})
	if err == nil {
		t.Fatal("a send on a spent budget was allowed")
	}
	if !strings.Contains(err.Error(), "rate limit") {
		t.Errorf("refused with %q, want the rate limit error", err)
	}
	if n := broadcast_limit_sequences(t, thread, feed); n != 0 {
		t.Errorf("%d log row(s) written for a refused send; the refusal must precede broadcast_log_append", n)
	}
}

// TestBroadcastCapsTheRecipientList. The rate limiter's window resets each
// minute, so it bounds sustained volume but not the size of one call — a
// single list is still a single burst of queue.db rows. The cap bounds that
// burst, and is applied before the log append for the same reason.
func TestBroadcastCapsTheRecipientList(t *testing.T) {
	setup_replication_test(t)
	thread, feed, _ := broadcast_limit_setup(t)

	// Synthetic ids: the cap is checked before the list contents are read,
	// so minting ten thousand real keys would only slow the test down.
	oversized := make([]sl.Value, broadcast_recipients_maximum+1)
	for i := range oversized {
		oversized[i] = sl.String("subscriber")
	}

	err := broadcast_limit_send(thread, feed, oversized)
	if err == nil {
		t.Fatal("a list past the cap was allowed")
	}
	if !strings.Contains(err.Error(), "too many subscribers") {
		t.Errorf("refused with %q, want the cap error", err)
	}
	if n := broadcast_limit_sequences(t, thread, feed); n != 0 {
		t.Errorf("%d log row(s) written for a capped send; the cap must precede broadcast_log_append", n)
	}
}

// TestBroadcastCapAdmitsExactlyTheMaximum. Pins the boundary as exclusive
// without fanning out ten thousand messages: with the budget already spent,
// a list AT the cap has to fall through to the rate limiter. If the cap were
// >= it would answer first, and the error would name the wrong bound.
func TestBroadcastCapAdmitsExactlyTheMaximum(t *testing.T) {
	setup_replication_test(t)
	thread, feed, app := broadcast_limit_setup(t)

	rate_limit_broadcast.spend(broadcast_limit_owner(app), rate_limit_broadcast.limit)

	sized := make([]sl.Value, broadcast_recipients_maximum)
	for i := range sized {
		sized[i] = sl.String("subscriber")
	}

	err := broadcast_limit_send(thread, feed, sized)
	if err == nil {
		t.Fatal("a send on a spent budget was allowed")
	}
	if strings.Contains(err.Error(), "too many subscribers") {
		t.Error("a list of exactly broadcast_recipients_maximum was rejected by the cap; the bound must be exclusive")
	}
}

// TestBroadcastBudgetIsPerAccount. One account's fan-out to a large following
// spends that account's budget, not one every user of the app shares: two
// posts to ten thousand subscribers used to refuse every other user's
// broadcasts for the rest of the minute. The app keeps a far larger circuit
// breaker for a flood spread across many accounts.
func TestBroadcastBudgetIsPerAccount(t *testing.T) {
	app := "budgetapp"
	for _, user := range []string{"alice", "bob"} {
		rate_limit_broadcast.reset(app + "/" + user)
		defer rate_limit_broadcast.reset(app + "/" + user)
	}
	rate_limit_broadcast_app.reset(app)
	defer rate_limit_broadcast_app.reset(app)

	if err := broadcast_budget_spend(app, "alice", rate_limit_broadcast.limit); err != nil {
		t.Fatalf("a send within the budget was refused: %v", err)
	}
	if err := broadcast_budget_spend(app, "alice", 1); err == nil {
		t.Error("the account that spent its budget was not refused")
	}
	if err := broadcast_budget_spend(app, "bob", 1); err != nil {
		t.Errorf("THE POINT: one account's spent budget refused another's broadcast: %v", err)
	}

	limit := rate_limit_broadcast_app.limit
	defer func() { rate_limit_broadcast_app.limit = limit }()
	rate_limit_broadcast_app.limit = 3
	rate_limit_broadcast_app.reset(app)
	refused := false
	for i := range 5 {
		user := "flood-" + itoa(i)
		rate_limit_broadcast.reset(app + "/" + user)
		defer rate_limit_broadcast.reset(app + "/" + user)
		if broadcast_budget_spend(app, user, 1) != nil {
			refused = true
		}
	}
	if !refused {
		t.Error("a flood spread across accounts passed the app's circuit breaker")
	}
	if limit <= rate_limit_broadcast.limit {
		t.Errorf("the app's breaker (%d) is not far above one account's budget (%d)", limit, rate_limit_broadcast.limit)
	}
}

// TestBroadcastLimiterIsSeparateFromDirectSends. Merging the budgets would let
// a fan-out starve direct sends, and cap broadcast at a per-message rate.
func TestBroadcastLimiterIsSeparateFromDirectSends(t *testing.T) {
	if rate_limit_broadcast == rate_limit_net_send {
		t.Fatal("broadcast shares the direct-send bucket; a fan-out can now starve mochi.message.send")
	}

	source, err := os.ReadFile("broadcast.go")
	if err != nil {
		t.Fatalf("read broadcast.go: %v", err)
	}
	if strings.Contains(string(source), "rate_limit_net_send") {
		t.Error("broadcast.go charges rate_limit_net_send; the fan-out belongs in its own bucket")
	}

	// A burst that a real RSS backfill can produce - 200 items to 40
	// subscribers - has to fit, or the limiter is refusing correct apps.
	if burst := 200 * 40; rate_limit_broadcast.limit <= burst {
		t.Errorf("budget %d cannot absorb a %d-message RSS backfill burst", rate_limit_broadcast.limit, burst)
	}
	if rate_limit_broadcast.window < 60 {
		t.Errorf("window is %ds; a backfill spread over several seconds needs the longer window to be absorbed", rate_limit_broadcast.window)
	}
}
