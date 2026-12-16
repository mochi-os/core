// Mochi server: the scheduler's payload and dispatch are bounded.
//
// db/schedule.db is one global table outside the per-user storage quota, and
// `at` accepts a past timestamp while `after` accepts zero, so an unbounded due
// batch needs no waiting to arrange.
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

func schedule_bounds_setup(t *testing.T) *sl.Thread {
	t.Helper()
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)
	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
	db.exec("create index schedule_due on schedule(due)")

	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: "u-schedule"})
	thread.SetLocal("app", &App{id: "scheduler"})
	return thread
}

// schedule_bounds_payload builds a dict whose JSON encoding is at least size.
func schedule_bounds_payload(size int) *sl.Dict {
	data := sl.NewDict(1)
	_ = data.SetKey(sl.String("blob"), sl.String(strings.Repeat("x", size)))
	return data
}

// TestScheduleRejectsAnOversizedPayload covers all three entry points: they
// share one store, so a cap on only some of them is no cap at all.
func TestScheduleRejectsAnOversizedPayload(t *testing.T) {
	thread := schedule_bounds_setup(t)
	big := schedule_bounds_payload(schedule_data_maximum + 1024)

	for _, c := range []struct {
		name  string
		call  func(*sl.Builtin) (sl.Value, error)
		third sl.Value
	}{
		{"at", nil, sl.MakeInt64(now() + 3600)},
		{"after", nil, sl.MakeInt64(60)},
		{"every", nil, sl.MakeInt64(3600)},
	} {
		var handler func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error)
		switch c.name {
		case "at":
			handler = api_schedule_at
		case "after":
			handler = api_schedule_after
		case "every":
			handler = api_schedule_every
		}
		fn := sl.NewBuiltin("mochi.schedule."+c.name, handler)
		_, err := handler(thread, fn, sl.Tuple{sl.String("evt"), big, c.third}, nil)
		if err == nil {
			t.Errorf("%s accepted a payload past the cap", c.name)
			continue
		}
		if !strings.Contains(err.Error(), "data too large") {
			t.Errorf("%s refused with %q, want the size error", c.name, err)
		}
	}

	// Nothing was stored.
	if n := schedule_db().integer("select count(*) from schedule"); n != 0 {
		t.Errorf("%d rows written for refused payloads", n)
	}
}

// TestScheduleAcceptsAnOrdinaryPayload. The cap must not disturb what a
// scheduled event is actually for - carrying the ids a handler needs.
func TestScheduleAcceptsAnOrdinaryPayload(t *testing.T) {
	thread := schedule_bounds_setup(t)
	data := sl.NewDict(2)
	_ = data.SetKey(sl.String("feed"), sl.String("12abc"))
	_ = data.SetKey(sl.String("post"), sl.MakeInt64(42))

	fn := sl.NewBuiltin("mochi.schedule.after", api_schedule_after)
	if _, err := api_schedule_after(thread, fn, sl.Tuple{sl.String("evt"), data, sl.MakeInt64(60)}, nil); err != nil {
		t.Fatalf("an ordinary payload was refused: %v", err)
	}
	if n := schedule_db().integer("select count(*) from schedule"); n != 1 {
		t.Errorf("%d rows stored, want 1", n)
	}
}

// schedule_bounds_handlers are the three entry points that store a row.
var schedule_bounds_handlers = map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){
	"at":    api_schedule_at,
	"after": api_schedule_after,
	"every": api_schedule_every,
}

// TestScheduleRefusesAnInvalidEventName: the name is stored beside the capped
// payload and looked up as a Starlark global when the row fires, so it is held
// to what a function name can be. Before, only "" was refused, and the name
// carried any length into a table outside every storage quota.
func TestScheduleRefusesAnInvalidEventName(t *testing.T) {
	thread := schedule_bounds_setup(t)
	third := map[string]sl.Value{"at": sl.MakeInt64(now() + 3600), "after": sl.MakeInt64(60), "every": sl.MakeInt64(3600)}
	for name, handler := range schedule_bounds_handlers {
		fn := sl.NewBuiltin("mochi.schedule."+name, handler)
		for _, event := range []string{"", strings.Repeat("a", 101), strings.Repeat("a", 1<<20), "event name", "event\n", "event.module"} {
			if _, err := handler(thread, fn, sl.Tuple{sl.String(event), sl.NewDict(0), third[name]}, nil); err == nil || !strings.Contains(err.Error(), "invalid event name") {
				t.Errorf("%s accepted the event name %.40q (%v)", name, event, err)
			}
		}
		if _, err := handler(thread, fn, sl.Tuple{sl.String("schedule_" + name), sl.NewDict(0), third[name]}, nil); err != nil {
			t.Errorf("%s refused an ordinary event name: %v", name, err)
		}
	}
	if n := schedule_db().integer("select count(*) from schedule"); n != len(schedule_bounds_handlers) {
		t.Errorf("%d rows stored, want only the %d ordinary ones", n, len(schedule_bounds_handlers))
	}
}

// TestScheduleRefusesAnOverflowingSpan: now() + delay wrapped for a large
// delay, so an event asked for the far future came due at once, and an
// interval that overflowed the claim's arithmetic left a row that no longer
// scanned. Both are refused past a century; a century itself is accepted.
func TestScheduleRefusesAnOverflowingSpan(t *testing.T) {
	thread := schedule_bounds_setup(t)
	for _, name := range []string{"after", "every"} {
		handler := schedule_bounds_handlers[name]
		fn := sl.NewBuiltin("mochi.schedule."+name, handler)
		for _, span := range []int64{schedule_ceiling + 1, 1 << 62, 1<<63 - 1} {
			if _, err := handler(thread, fn, sl.Tuple{sl.String("schedule_far"), sl.NewDict(0), sl.MakeInt64(span)}, nil); err == nil {
				t.Errorf("%s accepted a span of %d seconds", name, span)
			}
		}
		if _, err := handler(thread, fn, sl.Tuple{sl.String("schedule_far"), sl.NewDict(0), sl.MakeInt64(schedule_ceiling)}, nil); err != nil {
			t.Errorf("%s refused a century: %v", name, err)
		}
	}
	if n := schedule_db().integer("select count(*) from schedule where due<=?", now()+schedule_ceiling-60); n != 0 {
		t.Errorf("%d rows fall due within a century of now; a far-future span wrapped", n)
	}
	if _, err := schedule_create("u-schedule", "scheduler", now(), "schedule_far", "{}", 1<<63-1); err == nil {
		t.Error("schedule_create stored an interval past the ceiling")
	}
	// The event's name is held to a function name by schedule_create itself,
	// so a restore's rows and an export's notice inherit it.
	for _, event := range []string{strings.Repeat("e", 101), "not a function", ""} {
		if _, err := schedule_create("u-schedule", "scheduler", now()+3600, event, "{}", 0); err == nil {
			t.Errorf("THE POINT: schedule_create stored the event name %.20q", event)
		}
	}
}

// TestScheduleListReportsAFailedRead: the read's error was dropped, so one row
// that did not scan made the app's whole mochi.schedule.list() answer empty.
func TestScheduleListReportsAFailedRead(t *testing.T) {
	thread := schedule_bounds_setup(t)
	schedule_db().exec("insert into schedule (user, app, due, event, data, interval, created) values ('u-schedule', 'scheduler', 'not a time', 'schedule_broken', '{}', 0, 0)")
	fn := sl.NewBuiltin("mochi.schedule.list", api_schedule_list)
	if value, err := api_schedule_list(thread, fn, nil, nil); err == nil {
		t.Errorf("mochi.schedule.list answered %v over a row that does not scan; the app is told it has no events", value)
	}
}

// TestScheduleDueIsBounded. The query used to materialise every due row.
func TestScheduleDueIsBounded(t *testing.T) {
	schedule_bounds_setup(t)
	past := now() - 60
	for i := 0; i < schedule_due_maximum+50; i++ {
		if id, _ := schedule_create("u-schedule", "scheduler", past, "evt", "{}", 0); id == 0 {
			t.Fatalf("row %d not created", i)
		}
	}

	due := schedule_due(now())
	if len(due) > schedule_due_maximum {
		t.Errorf("schedule_due returned %d rows, above the cap of %d", len(due), schedule_due_maximum)
	}
	if len(due) != schedule_due_maximum {
		t.Errorf("schedule_due returned %d rows, want a full batch of %d", len(due), schedule_due_maximum)
	}
	// Capping is not dropping: the rest are still due for the next pass, which
	// the manager takes immediately because its sleep clamps to zero.
	if n := schedule_db().integer("select count(*) from schedule where due<=?", now()); n != schedule_due_maximum+50 {
		t.Errorf("%d rows still due, want all %d", n, schedule_due_maximum+50)
	}
}

// TestScheduleDispatchBlocksAtCapacity. The slot acquire is deliberately
// blocking: skipping at capacity would return to a manager whose next sleep is
// zero, because the skipped rows are still due - a busy spin. Blocking paces
// the loop instead.
func TestScheduleDispatchBlocksAtCapacity(t *testing.T) {
	schedule_bounds_setup(t)
	schedule_create("u-schedule", "scheduler", now()-60, "evt", "{}", 0)

	// Hold every slot, as long-running handlers would.
	for i := 0; i < schedule_concurrency; i++ {
		schedule_slots <- struct{}{}
	}

	done := make(chan struct{})
	go func() {
		schedule_run_due(time.Now())
		close(done)
	}()

	select {
	case <-done:
		// Drain whatever the dispatch left behind before failing.
		for len(schedule_slots) > 0 {
			<-schedule_slots
		}
		t.Fatal("dispatch proceeded with every slot held; concurrency is not bounded")
	case <-time.After(250 * time.Millisecond):
	}

	// Free one slot and it completes.
	<-schedule_slots
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("dispatch did not resume after a slot was freed")
	}

	// Wait for the handler's slot release: schedule_run_due returns once the
	// handler is spawned, and the handler opens databases under the t.TempDir()
	// this test is about to remove.
	deadline := time.Now().Add(5 * time.Second)
	for len(schedule_slots) > schedule_concurrency-1 {
		if time.Now().After(deadline) {
			t.Fatal("the dispatched handler never released its slot")
		}
		time.Sleep(time.Millisecond)
	}

	for len(schedule_slots) > 0 {
		<-schedule_slots
	}
}

// TestScheduleConcurrencyLeavesRoomForRequests. The bound is only useful if it
// sits below the Starlark pool: at or above it, a batch of scheduled handlers
// could still take every slot and starve interactive traffic, which is the
// failure this exists to prevent.
func TestScheduleConcurrencyLeavesRoomForRequests(t *testing.T) {
	if cap(schedule_slots) != schedule_concurrency {
		t.Errorf("slot channel holds %d, want schedule_concurrency of %d", cap(schedule_slots), schedule_concurrency)
	}
	// Compared against the constant rather than against the number, or against
	// the source text that declares it: the default has already moved once, and
	// a copy of it here fails for having moved rather than for the bound being
	// wrong.
	if schedule_concurrency >= starlark_concurrency_default {
		t.Errorf("schedule_concurrency is %d, at or above the default Starlark pool of %d",
			schedule_concurrency, starlark_concurrency_default)
	}
}

// schedule_bounds_fill inserts count rows directly for one (app, user) pair,
// bypassing the API so a test can reach a boundary without making the same
// number of Starlark calls.
func schedule_bounds_fill(t *testing.T, app, user string, count int) {
	t.Helper()
	db := db_open("db/schedule.db")
	for i := 0; i < count; i++ {
		db.exec("insert into schedule (user, app, due, event, data, interval, created) values (?, ?, ?, 'filler', '{}', 0, ?)",
			user, app, now()+3600, now())
	}
}

func schedule_bounds_count(app, user string) int {
	return db_open("db/schedule.db").integer("select count(*) from schedule where app=? and user=?", app, user)
}

// TestScheduleHoldsEveryRowAnAppAsksFor. How many rows an app holds for a user
// is not capped: a count cap refuses a user's reminders and polls at an
// arbitrary number, and a refused mochi.schedule call ends the action that made
// it, so the calendars list answered 500 once a user's reminders reached it.
func TestScheduleHoldsEveryRowAnAppAsksFor(t *testing.T) {
	thread := schedule_bounds_setup(t)
	held := 20000
	schedule_bounds_fill(t, "scheduler", "u-schedule", held)

	calls := map[string]func() (sl.Value, error){
		"at": func() (sl.Value, error) {
			return api_schedule_at(thread, sl.NewBuiltin("mochi.schedule.at", api_schedule_at),
				sl.Tuple{sl.String("event"), sl.NewDict(0), sl.MakeInt64(now() + 60)}, nil)
		},
		"after": func() (sl.Value, error) {
			return api_schedule_after(thread, sl.NewBuiltin("mochi.schedule.after", api_schedule_after),
				sl.Tuple{sl.String("event"), sl.NewDict(0), sl.MakeInt(60)}, nil)
		},
		"every": func() (sl.Value, error) {
			return api_schedule_every(thread, sl.NewBuiltin("mochi.schedule.every", api_schedule_every),
				sl.Tuple{sl.String("event"), sl.NewDict(0), sl.MakeInt(86400)}, nil)
		},
	}
	for name, call := range calls {
		value, err := call()
		if err != nil {
			t.Errorf("THE POINT: mochi.schedule.%s was refused for a user whose app holds %d rows: %v", name, held, err)
			continue
		}
		if value == sl.None {
			t.Errorf("THE POINT: mochi.schedule.%s answered None for a user whose app holds %d rows", name, held)
		}
	}
	if got := schedule_bounds_count("scheduler", "u-schedule"); got != held+len(calls) {
		t.Errorf("count = %d, want %d", got, held+len(calls))
	}
}

// TestScheduleEveryHasAnIntervalFloor. The clamp was one second, which is
// 86,400 firings a day for as long as the row lives - and a recurring row lives
// until something cancels it, because schedule_claim re-arms it with
// due = due + interval rather than deleting it.
func TestScheduleEveryHasAnIntervalFloor(t *testing.T) {
	thread := schedule_bounds_setup(t)

	for _, asked := range []int{0, 1, 5, schedule_interval_floor - 1} {
		value, err := api_schedule_every(thread, sl.NewBuiltin("mochi.schedule.every", api_schedule_every),
			sl.Tuple{sl.String("tick"), sl.NewDict(0), sl.MakeInt(asked)}, nil)
		if err != nil {
			t.Fatalf("schedule.every(%d): %v", asked, err)
		}
		event, ok := value.(*SlScheduledEvent)
		if !ok {
			t.Fatalf("schedule.every returned %T", value)
		}
		if event.interval < schedule_interval_floor {
			t.Errorf("asking for %ds produced an interval of %ds, below the %ds floor", asked, event.interval, schedule_interval_floor)
		}
	}

	// A legitimate interval is untouched. The only use of every in the tree is
	// a daily watchdog, so a floor that rounded real intervals up would be
	// changing behaviour rather than bounding abuse.
	value, err := api_schedule_every(thread, sl.NewBuiltin("mochi.schedule.every", api_schedule_every),
		sl.Tuple{sl.String("watchdog"), sl.NewDict(0), sl.MakeInt(86400)}, nil)
	if err != nil {
		t.Fatalf("schedule.every(86400): %v", err)
	}
	if event, ok := value.(*SlScheduledEvent); !ok || event.interval != 86400 {
		t.Errorf("a daily interval came back as %v, want 86400 untouched", value)
	}
}

// TestScheduleCreateBoundsTheInterval. The floor lived in the Starlark builtin,
// so a writer calling schedule_create directly - a restore inserting a
// bundle's events - stored a one-second repeat, or a negative one, which is
// claimed as a one-shot and never deleted.
func TestScheduleCreateBoundsTheInterval(t *testing.T) {
	schedule_bounds_setup(t)
	for asked, want := range map[int64]int64{0: 0, 1: schedule_interval_floor, schedule_interval_floor - 1: schedule_interval_floor, 86400: 86400} {
		id, err := schedule_create("u-schedule", "scheduler", now()+3600, "tick", "{}", asked)
		if err != nil {
			t.Fatalf("schedule_create(interval %d): %v", asked, err)
		}
		if got := schedule_get(id).Interval; got != want {
			t.Errorf("THE POINT: an interval of %d was stored as %d, want %d", asked, got, want)
		}
	}
	if _, err := schedule_create("u-schedule", "scheduler", now()+3600, "tick", "{}", -5); err == nil {
		t.Error("THE POINT: a negative interval was stored")
	}
}

// TestScheduleClaimSkipsMissedRepeats. A recurring row claimed after an outage
// longer than its interval lands strictly after now, on its own phase: one
// firing, not one per missed interval.
func TestScheduleClaimSkipsMissedRepeats(t *testing.T) {
	schedule_bounds_setup(t)
	interval := int64(3600)
	moment := now()
	start := moment - 3*interval
	id, _ := schedule_create("u-schedule", "scheduler", start, "tick", "{}", interval)
	if !schedule_claim(id, interval) {
		t.Fatal("an overdue row was not claimed")
	}
	if schedule_claim(id, interval) {
		t.Error("the row was claimed a second time: every missed interval replays")
	}
	due := schedule_get(id).Due
	if due <= now() {
		t.Errorf("due %d is not after now", due)
	}
	if (due-start)%interval != 0 {
		t.Errorf("due %d left the row's phase", due)
	}
	if due > moment+interval {
		t.Errorf("due %d skipped past the next slot %d", due, moment+interval)
	}

	// Exactly on the boundary: a row due now is claimed once and moves on.
	edge, _ := schedule_create("u-schedule", "scheduler", now(), "tick", "{}", interval)
	if !schedule_claim(edge, interval) {
		t.Fatal("a row due now was not claimed")
	}
	if schedule_claim(edge, interval) {
		t.Error("a row due now was claimed twice")
	}
}

// TestScheduleAtAcceptsADueTimePast2038. The due time is a unix timestamp; an
// int32 parse refused anything past 2038-01-19 and capped delay and interval
// at 68 years.
func TestScheduleAtAcceptsADueTimePast2038(t *testing.T) {
	thread := schedule_bounds_setup(t)
	far := now() + 20*365*24*3600
	at := sl.NewBuiltin("mochi.schedule.at", api_schedule_at)
	value, err := api_schedule_at(thread, at, sl.Tuple{sl.String("tick"), sl.NewDict(0), sl.MakeInt64(far)}, nil)
	if err != nil {
		t.Fatalf("schedule.at twenty years out: %v", err)
	}
	event, ok := value.(*SlScheduledEvent)
	if !ok {
		t.Fatalf("schedule.at returned %T", value)
	}
	if event.due != far {
		t.Errorf("due %d, want %d", event.due, far)
	}
	got, err := api_schedule_get(thread, sl.NewBuiltin("mochi.schedule.get", api_schedule_get), sl.Tuple{sl.MakeInt64(event.id)}, nil)
	if err != nil {
		t.Fatalf("schedule.get: %v", err)
	}
	if stored, ok := got.(*SlScheduledEvent); !ok || stored.due != far {
		t.Errorf("get returned %v, want due %d", got, far)
	}
	if _, err := api_schedule_at(thread, at, sl.Tuple{sl.String("tick"), sl.NewDict(0), sl.String("soon")}, nil); err == nil {
		t.Error("a non-integer due time was accepted")
	}
}
