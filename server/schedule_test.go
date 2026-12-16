// Mochi server: Scheduled Events Tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

// A run is settled as it unwinds, a panicking handler's included, and at
// startup: a settle the database refuses is reported and leaves the row
// started for the next start, not a panic out of the deferred call.
func TestScheduleSettleSurvivesARefusedWrite(t *testing.T) {
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)
	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0)")
	db.exec("insert into schedule (id, user, app, due, event, data, interval, created, started) values (1, 'u1', 'a', 1, 'once', '', 0, 1, 5), (2, 'u1', 'a', 1, 'tick', '', 300, 1, 5)")
	db.exec("create trigger refuse_delete before delete on schedule begin select raise(abort, 'refused'); end")
	db.exec("create trigger refuse_update before update on schedule begin select raise(abort, 'refused'); end")
	for _, se := range []ScheduledEvent{{ID: 1, Interval: 0}, {ID: 2, Interval: 300}} {
		func() {
			defer func() {
				if fault := recover(); fault != nil {
					t.Errorf("THE POINT: settling row %d panicked on a refused write: %v", se.ID, fault)
				}
			}()
			schedule_settle(&se)
		}()
	}
	if count := db.integer("select count(*) from schedule where started=5"); count != 2 {
		t.Errorf("CONTROL: %d rows left started, want both, the writes having been refused", count)
	}
}

// schedule_update_due updates the due time for a scheduled event (test helper)
func schedule_update_due(id int64, due int64) {
	db := schedule_db()
	db.exec("update schedule set due=? where id=?", due, id)
}

func TestScheduleDatabase(t *testing.T) {
	// Setup test environment
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)

	// Create schedule database
	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
	db.exec("create index schedule_due on schedule(due)")
	db.exec("create index schedule_app_event on schedule(app, event)")

	t.Run("create and get", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{"auction": 123})
		id, _ := schedule_create("u1", "test-app", now()+3600, "end_auction", string(data), 0)
		if id == 0 {
			t.Fatal("expected non-zero ID")
		}

		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected scheduled event")
		}
		if se.User != "u1" {
			t.Errorf("expected user u1, got %q", se.User)
		}
		if se.App != "test-app" {
			t.Errorf("expected app test-app, got %s", se.App)
		}
		if se.Event != "end_auction" {
			t.Errorf("expected event end_auction, got %s", se.Event)
		}
		if se.Interval != 0 {
			t.Errorf("expected interval 0, got %d", se.Interval)
		}

		// Verify data
		var data_map map[string]any
		json.Unmarshal([]byte(se.Data), &data_map)
		if data_map["auction"] != float64(123) {
			t.Errorf("expected auction 123, got %v", data_map["auction"])
		}
	})

	t.Run("create recurring", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{})
		id, _ := schedule_create("u1", "test-app", now()+300, "cleanup", string(data), 300)
		if id == 0 {
			t.Fatal("expected non-zero ID")
		}

		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected scheduled event")
		}
		if se.Interval != 300 {
			t.Errorf("expected interval 300, got %d", se.Interval)
		}
	})

	t.Run("list by app and user", func(t *testing.T) {
		// Create events for different apps/users
		data, _ := json.Marshal(map[string]any{})
		schedule_create("u1", "app-a", now()+100, "event1", string(data), 0)
		schedule_create("u1", "app-a", now()+200, "event2", string(data), 0)
		schedule_create("u2", "app-a", now()+300, "event3", string(data), 0)
		schedule_create("u1", "app-b", now()+400, "event4", string(data), 0)

		// List for user 1, app-a
		events, err := schedule_list("app-a", "u1")
		if err != nil {
			t.Fatalf("schedule_list: %v", err)
		}
		count := 0
		for _, e := range events {
			if e.App == "app-a" && e.User == "u1" {
				count++
			}
		}
		if count < 2 {
			t.Errorf("expected at least 2 events for app-a/user-1, got %d", count)
		}
	})

	t.Run("delete", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{})
		id, _ := schedule_create("u1", "test-app", now()+3600, "to_delete", string(data), 0)

		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected scheduled event before delete")
		}

		schedule_delete(id)

		se = schedule_get(id)
		if se != nil {
			t.Error("expected nil after delete")
		}
	})

	t.Run("update due", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{})
		id, _ := schedule_create("u1", "test-app", now()+100, "recurring", string(data), 100)

		se := schedule_get(id)
		original_due := se.Due

		schedule_update_due(id, original_due+100)

		se = schedule_get(id)
		if se.Due != original_due+100 {
			t.Errorf("expected due %d, got %d", original_due+100, se.Due)
		}
	})

	t.Run("due events", func(t *testing.T) {
		// Create some due and future events
		data, _ := json.Marshal(map[string]any{})
		schedule_create("u1", "due-app", now()-10, "past_event", string(data), 0)
		schedule_create("u1", "due-app", now()+3600, "future_event", string(data), 0)

		due_events := schedule_due(now())
		found_past := false
		found_future := false
		for _, e := range due_events {
			if e.Event == "past_event" {
				found_past = true
			}
			if e.Event == "future_event" {
				found_future = true
			}
		}
		if !found_past {
			t.Error("expected to find past_event in due events")
		}
		if found_future {
			t.Error("did not expect to find future_event in due events")
		}
	})

	t.Run("next event", func(t *testing.T) {
		// Clear existing events
		db := schedule_db()
		db.exec("delete from schedule")

		data, _ := json.Marshal(map[string]any{})
		schedule_create("u1", "next-app", now()+200, "second", string(data), 0)
		schedule_create("u1", "next-app", now()+100, "first", string(data), 0)
		schedule_create("u1", "next-app", now()+300, "third", string(data), 0)

		next := schedule_next()
		if next == nil {
			t.Fatal("expected next event")
		}
		if next.Event != "first" {
			t.Errorf("expected first event, got %s", next.Event)
		}
	})
}

func TestScheduleStarlarkObject(t *testing.T) {
	t.Run("SlScheduledEvent properties", func(t *testing.T) {
		se := &ScheduledEvent{
			ID:       123,
			User:     "u1",
			App:      "test-app",
			Due:      1710522000,
			Event:    "test_event",
			Data:     `{"key": "value"}`,
			Interval: 300,
			Created:  1710435600,
		}

		sl_se := new_starlark_scheduled_event(se)

		// Test id
		id_attribute, _ := sl_se.Attr("id")
		if id_attribute.String() != "123" {
			t.Errorf("expected id 123, got %s", id_attribute.String())
		}

		// Test event
		event_attribute, _ := sl_se.Attr("event")
		if event_attribute.String() != `"test_event"` {
			t.Errorf("expected event test_event, got %s", event_attribute.String())
		}

		// Test interval
		interval_attribute, _ := sl_se.Attr("interval")
		if interval_attribute.String() != "300" {
			t.Errorf("expected interval 300, got %s", interval_attribute.String())
		}

		// Test due
		due_attribute, _ := sl_se.Attr("due")
		if due_attribute.String() != "1710522000" {
			t.Errorf("expected due 1710522000, got %s", due_attribute.String())
		}

		// Test created
		created_attribute, _ := sl_se.Attr("created")
		if created_attribute.String() != "1710435600" {
			t.Errorf("expected created 1710435600, got %s", created_attribute.String())
		}

		// Test data
		data_attribute, _ := sl_se.Attr("data")
		if data_attribute == nil {
			t.Error("expected data attribute")
		}
	})

	t.Run("SlScheduledEvent with empty data", func(t *testing.T) {
		se := &ScheduledEvent{
			ID:       124,
			User:     "u1",
			App:      "test-app",
			Due:      1710522000,
			Event:    "test_event",
			Data:     "",
			Interval: 0,
			Created:  1710435600,
		}

		sl_se := new_starlark_scheduled_event(se)
		data_attribute, _ := sl_se.Attr("data")
		if data_attribute == nil {
			t.Error("expected data attribute even for empty data")
		}
	})
}

func TestScheduleEventWrapper(t *testing.T) {
	t.Run("ScheduledEventWrapper properties", func(t *testing.T) {
		se := &ScheduledEvent{
			ID:      125,
			Event:   "test_event",
			Due:     1710522000,
			Created: 1710435600,
		}
		data := map[string]any{"auction": 123, "status": "active"}

		wrapper := &ScheduledEventWrapper{
			se:     se,
			data:   data,
			source: "schedule",
		}

		// Test source
		source_attribute, _ := wrapper.Attr("source")
		if source_attribute.String() != `"schedule"` {
			t.Errorf("expected source schedule, got %s", source_attribute.String())
		}

		// Test due
		due_attribute, _ := wrapper.Attr("due")
		if due_attribute.String() != "1710522000" {
			t.Errorf("expected due 1710522000, got %s", due_attribute.String())
		}

		// Test created
		created_attribute, _ := wrapper.Attr("created")
		if created_attribute.String() != "1710435600" {
			t.Errorf("expected created 1710435600, got %s", created_attribute.String())
		}

		// Test from (should be None for scheduled events)
		from_attribute, _ := wrapper.Attr("from")
		if from_attribute.String() != "None" {
			t.Errorf("expected from None, got %s", from_attribute.String())
		}

		// Test headers (should be None for scheduled events)
		headers_attribute, _ := wrapper.Attr("headers")
		if headers_attribute.String() != "None" {
			t.Errorf("expected headers None, got %s", headers_attribute.String())
		}
	})
}

func TestScheduleCheck(t *testing.T) {
	// Setup test environment
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)

	// Create minimal databases needed
	db_create()

	t.Run("invalid user", func(t *testing.T) {
		se := &ScheduledEvent{
			User: "u99999", // Non-existent user
			App:  "test-app",
		}
		if got := schedule_check(se); got != schedule_user_absent {
			t.Errorf("non-existent user: got %s, want %s", got, schedule_user_absent)
		}
	})

	t.Run("system user with invalid app", func(t *testing.T) {
		se := &ScheduledEvent{
			User: "", // System user (always valid)
			App:  "non-existent-app-12345",
		}
		// System user is valid, but app doesn't exist
		if got := schedule_check(se); got != schedule_app_absent {
			t.Errorf("non-existent app: got %s, want %s", got, schedule_app_absent)
		}
	})
}

// TestScheduleHandleUnrunnable: a recurring row is retired only for a final
// reason - the account, the app or the handler is gone. A pending user's event
// is deferred (its app and data may still be landing), and so is any passing
// state: no active version, a handler behind a load failure, a users row that
// did not resolve. A one-shot is judged the same way: the claim only held its
// row, so a final reason removes it and a passing one leaves it for the retry.
func TestScheduleHandleUnrunnable(t *testing.T) {
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)
	db_create()

	udb := db_open("db/users.db")
	udb.exec("insert into users (uid, username, role, status) values ('active-u', 'au', 'user', 'active')")
	udb.exec("insert into users (uid, username, role, status) values ('pending-u', 'pu', 'user', 'pending-restore')")

	sdb := schedule_db()
	insert := func(user string, interval int64) int64 {
		res := must(sdb.internal.Exec(
			"insert into schedule (user, app, due, event, data, interval, created) values (?, 'gone-app', 1, 'tick', '', ?, 1)",
			user, interval))
		id, _ := res.LastInsertId()
		return id
	}
	exists := func(id int64) bool {
		ok, _ := sdb.exists("select 1 from schedule where id=?", id)
		return ok
	}
	run := func(user string, reason schedule_reason, id, interval int64) {
		schedule_handle_unrunnable(&ScheduledEvent{ID: id, User: user, App: "gone-app", Event: "tick", Interval: interval}, reason)
	}

	cases := []struct {
		name      string
		user      string
		reason    schedule_reason
		interval  int64
		want_kept bool
	}{
		{"absent user recurring -> dropped, nothing can ever run it", "ghost-u", schedule_user_absent, 300, false},
		{"pending user recurring -> deferred", "pending-u", schedule_user_absent, 300, true},
		{"active user whose identity did not resolve -> deferred", "active-u", schedule_user_absent, 300, true},
		{"active user gone-app recurring -> dropped locally", "active-u", schedule_app_absent, 300, false},
		{"system event gone-app recurring -> dropped locally", "", schedule_app_absent, 300, false},
		{"active user, no active version -> deferred through the upgrade window", "active-u", schedule_version_absent, 300, true},
		{"system event, no active version -> deferred", "", schedule_version_absent, 300, true},
		{"active user, handler behind a load failure -> deferred", "active-u", schedule_handler_failed, 300, true},
		{"active user, handler absent from a clean load -> dropped", "active-u", schedule_handler_absent, 300, false},
		{"active user one-shot, app gone -> dropped, nothing will ever run it", "active-u", schedule_app_absent, 0, false},
		{"active user one-shot, no active version -> held for the retry", "active-u", schedule_version_absent, 0, true},
	}
	for _, c := range cases {
		id := insert(c.user, c.interval)
		run(c.user, c.reason, id, c.interval)
		if got := exists(id); got != c.want_kept {
			t.Errorf("%s: row kept=%v, want kept=%v", c.name, got, c.want_kept)
		}
	}
}

func TestScheduleClaimBeforeExecute(t *testing.T) {
	// Setup test environment
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)

	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
	db.exec("create index schedule_due on schedule(due)")

	t.Run("one-shot event held on claim", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{})
		due := now()
		id, _ := schedule_create("u0", "test-app", due, "one_shot", string(data), 0)

		if schedule_get(id) == nil {
			t.Fatal("expected event to exist before claim")
		}
		if !schedule_claim(id, 0) {
			t.Fatal("a due one-shot was not claimed")
		}

		se := schedule_get(id)
		if se == nil {
			t.Fatal("the claim deleted the one-shot; schedule_run deletes it, after the check")
		}
		if se.Claimed < now()+schedule_retry_seconds-1 || se.ready() != se.Claimed {
			t.Errorf("held until %d (ready %d), want at least now+%d", se.Claimed, se.ready(), schedule_retry_seconds)
		}
		if se.Due != due {
			t.Errorf("THE POINT: the claim moved the one-shot's due from %d to %d; the app keys its rows on the due it asked for", due, se.Due)
		}
		if schedule_claim(id, 0) {
			t.Error("a held one-shot was claimed again")
		}
		for _, held := range schedule_due(now()) {
			if held.ID == id {
				t.Error("a held one-shot was answered as due")
			}
		}
		// A job due before the claim lapses is next, though the held one's
		// due is earlier: the manager sleeps until the next one is ready.
		sooner, _ := schedule_create("u0", "test-app", now()+30, "sooner", string(data), 0)
		if next := schedule_next(); next == nil || next.ID != sooner {
			t.Errorf("THE POINT: the next job is %+v, want job %d, ready before the held one's claim lapses", next, sooner)
		}
		schedule_delete(sooner)
	})

	t.Run("recurring event due updated on claim", func(t *testing.T) {
		data, _ := json.Marshal(map[string]any{})
		original_due := now()
		id, _ := schedule_create("u0", "test-app", original_due, "recurring", string(data), 300)

		if schedule_get(id) == nil {
			t.Fatal("expected event to exist before claim")
		}
		if !schedule_claim(id, 300) {
			t.Fatal("a due recurring event was not claimed")
		}

		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected recurring event to still exist after claim")
		}
		if se.Due <= now() || (se.Due-original_due)%300 != 0 {
			t.Errorf("due = %d after claim, want a whole number of intervals past %d and in the future", se.Due, original_due)
		}
		if schedule_claim(id, 300) {
			t.Error("an advanced recurring event was claimed again")
		}
	})
}

func TestScheduleEdgeCases(t *testing.T) {
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)

	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")

	t.Run("empty data", func(t *testing.T) {
		id, _ := schedule_create("u1", "test-app", now()+100, "event", "", 0)
		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected event with empty data")
		}
		if se.Data != "" {
			t.Errorf("expected empty data, got %s", se.Data)
		}
	})

	t.Run("large data payload", func(t *testing.T) {
		large_data := make(map[string]any)
		for i := 0; i < 100; i++ {
			large_data[string(rune('a'+i%26))+string(rune(i))] = i
		}
		data_json, _ := json.Marshal(large_data)

		id, _ := schedule_create("u1", "test-app", now()+100, "large_event", string(data_json), 0)
		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected event with large data")
		}

		var recovered map[string]any
		json.Unmarshal([]byte(se.Data), &recovered)
		if len(recovered) != 100 {
			t.Errorf("expected 100 keys in recovered data, got %d", len(recovered))
		}
	})

	t.Run("past due time", func(t *testing.T) {
		past_time := now() - 3600 // 1 hour ago
		id, _ := schedule_create("u1", "test-app", past_time, "past_event", "{}", 0)
		se := schedule_get(id)
		if se == nil {
			t.Fatal("expected event with past due time")
		}
		if se.Due != past_time {
			t.Errorf("expected due %d, got %d", past_time, se.Due)
		}

		// Should appear in due events
		due_events := schedule_due(now())
		found := false
		for _, e := range due_events {
			if e.ID == id {
				found = true
				break
			}
		}
		if !found {
			t.Error("expected past event to appear in due events")
		}
	})

	t.Run("zero interval treated as one-shot", func(t *testing.T) {
		id, _ := schedule_create("u1", "test-app", now()+100, "zero_interval", "{}", 0)
		se := schedule_get(id)
		if se.Interval != 0 {
			t.Errorf("expected interval 0, got %d", se.Interval)
		}
	})
}

func TestScheduleManagerTiming(t *testing.T) {
	t.Run("next event timing calculation", func(t *testing.T) {
		data_dir = t.TempDir()
		os.MkdirAll(data_dir+"/db", 0755)

		db := db_open("db/schedule.db")
		db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
		db.exec("create index schedule_due on schedule(due)")

		// Create event 30 seconds from now
		due_time := now() + 30
		schedule_create("u1", "test-app", due_time, "soon_event", "{}", 0)

		next := schedule_next()
		if next == nil {
			t.Fatal("expected next event")
		}

		// Check that the event is within 1 minute (scheduler precision window)
		event_time := time.Unix(next.Due, 0)
		if event_time.Before(time.Now().Add(1 * time.Minute)) {
			// This is the condition where scheduler should sleep until exact time
			t.Log("Event is imminent, scheduler would sleep until exact time")
		}
	})
}

func TestScheduleConcurrency(t *testing.T) {
	data_dir = t.TempDir()
	os.MkdirAll(data_dir+"/db", 0755)

	db := db_open("db/schedule.db")
	db.exec("create table schedule (id integer primary key, user int not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
	db.exec("create index schedule_due on schedule(due)")

	t.Run("concurrent creates", func(t *testing.T) {
		// Test sequential creates to verify ID uniqueness
		// (SQLite handles concurrency via locking, so concurrent writes serialize anyway)
		ids := make(map[int64]bool)
		for i := 0; i < 10; i++ {
			data, _ := json.Marshal(map[string]any{"n": i})
			id, _ := schedule_create("u1", "test-app", now()+int64(i*100), "concurrent", string(data), 0)
			if id == 0 {
				t.Errorf("got zero ID for iteration %d", i)
				continue
			}
			if ids[id] {
				t.Errorf("duplicate ID %d at iteration %d", id, i)
			}
			ids[id] = true
		}

		if len(ids) != 10 {
			t.Errorf("expected 10 unique IDs, got %d", len(ids))
		}
	})

	t.Run("list after multiple creates", func(t *testing.T) {
		events, err := schedule_list("test-app", "u1")
		if err != nil {
			t.Fatalf("schedule_list: %v", err)
		}
		if len(events) < 10 {
			t.Errorf("expected at least 10 events, got %d", len(events))
		}
	})
}
