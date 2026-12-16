// Mochi server: a due event that cannot run now is classified, and only a
// final reason retires its recurring row.
//
// The classification has to see what the loader saw. Outside dev_reload the
// version caches its globals once for the process lifetime, so the list of
// files that failed to load is cached beside them; without it a handler
// missing because its file broke reads as "never declared" and the row is
// retired for good.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// reason_app registers an app whose single version executes the given files,
// as the loader builds it at startup.
func reason_app(t *testing.T, id string, files ...string) *App {
	t.Helper()
	av := &AppVersion{Version: "1.0", Execute: files}
	a := &App{id: id, versions: map[string]*AppVersion{"1.0": av}, latest: av}
	apps_lock.Lock()
	apps[id] = a
	apps_lock.Unlock()
	return a
}

func TestScheduleCheckReasons(t *testing.T) {
	create_test_cleanup_env(t)
	log_tables_reset(t)
	defer log_tables_reset(t)
	log_captured(t)
	resolution_invalidate()

	directory := t.TempDir()
	clean := starlark_file(t, directory, "clean.star", "def tick(e):\n    pass\n")
	broken := starlark_file(t, directory, "broken.star", "def digest(e):\n    pass\n\nCONFIG = undefined_name_here\n")

	reason_app(t, "clean-app", clean)
	reason_app(t, "broken-app", clean, broken)
	apps_lock.Lock()
	apps["empty-app"] = &App{id: "empty-app", versions: map[string]*AppVersion{}}
	apps_lock.Unlock()

	cases := []struct {
		name  string
		app   string
		event string
		want  schedule_reason
	}{
		{"handler defined", "clean-app", "tick", schedule_runnable},
		{"handler absent from a clean load", "clean-app", "digest", schedule_handler_absent},
		{"handler absent while a file failed to load", "broken-app", "digest", schedule_handler_failed},
		{"handler in the clean file of a partly failed app", "broken-app", "tick", schedule_runnable},
		{"app with no version", "empty-app", "tick", schedule_version_absent},
		{"app unknown", "no-such-app", "tick", schedule_app_absent},
	}
	for _, c := range cases {
		got := schedule_check(&ScheduledEvent{User: "", App: c.app, Event: c.event, Interval: 300})
		if got != c.want {
			t.Errorf("%s: got %s, want %s", c.name, got, c.want)
		}
	}
}

// TestActiveDoesNotCacheAnAbsentVersion. An app between versions resolves to
// nil; holding that answer for the cache TTL keeps the version that lands
// invisible, so every due event in the window is judged against nothing.
func TestActiveDoesNotCacheAnAbsentVersion(t *testing.T) {
	create_test_cleanup_env(t)
	resolution_invalidate()

	a := &App{id: "landing-app", versions: map[string]*AppVersion{}}
	apps_lock.Lock()
	apps["landing-app"] = a
	apps_lock.Unlock()

	if av := a.active(nil); av != nil {
		t.Fatalf("an app with no versions resolved to %v", av)
	}

	av := &AppVersion{Version: "1.0"}
	apps_lock.Lock()
	a.versions["1.0"] = av
	a.latest = av
	apps_lock.Unlock()

	if got := a.active(nil); got != av {
		t.Errorf("the version that landed is invisible: active() = %v, want %v; the cache is holding the nil answer", got, av)
	}
}

// TestOneShotSurvivesAnUpgradeWindow. The claim used to be the delete, so a
// one-shot that came due while its app had no active version was gone before
// anything looked at it. The claim now holds the row past now, the check
// defers it, and it runs once - and only once - when the version lands.
func TestOneShotSurvivesAnUpgradeWindow(t *testing.T) {
	create_test_cleanup_env(t)
	log_tables_reset(t)
	defer log_tables_reset(t)
	capture := log_captured(t)
	resolution_invalidate()
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 4)
	}
	timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = timeout })
	db_open("db/schedule.db").exec(`create table schedule (id integer primary key,
		user text not null, app text not null, due int not null, event text not null,
		data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)`)

	a := &App{id: "window-app", versions: map[string]*AppVersion{}}
	apps_lock.Lock()
	apps["window-app"] = a
	apps_lock.Unlock()

	scheduled := now() - 1
	id, err := schedule_create("", "window-app", scheduled, "tick", "{}", 0)
	if err != nil || id == 0 {
		t.Fatalf("could not create the one-shot: %v", err)
	}

	if !schedule_claim(id, 0) {
		t.Fatal("the due one-shot was not claimed")
	}
	held := schedule_get(id)
	if held == nil {
		t.Fatal("the claim deleted the one-shot before schedule_check could look at it")
	}
	if held.ready() < now()+schedule_retry_seconds-1 {
		t.Errorf("a held one-shot is ready at %d, want at least now+%d so the scheduler does not spin on it", held.ready(), schedule_retry_seconds)
	}
	if next := schedule_next(); next == nil || next.ID != id || next.ready() < now()+schedule_retry_seconds-1 {
		t.Errorf("the next job is %+v, want the held one-shot ready only when its claim lapses, so the manager sleeps until then", next)
	}
	if schedule_claim(id, 0) {
		t.Error("a held one-shot was claimed a second time; two scheduler passes would both run it")
	}

	// No active version: the check defers, and the row must survive.
	schedule_run(*held)
	if schedule_get(id) == nil {
		t.Fatal("a one-shot due during an upgrade window was dropped; nothing recreates it")
	}
	// What mochi.schedule.get answers while the run is deferred.
	if waiting := schedule_visible(id); waiting == nil || new_starlark_scheduled_event(waiting).due != scheduled {
		t.Errorf("THE POINT: a deferred one-shot reads as %+v, want due %d, the moment the app asked for", waiting, scheduled)
	}

	// The version lands, and the claim lapses.
	file := starlark_file(t, t.TempDir(), "app.star", "def tick(e):\n    mochi.log.debug(\"one-shot ran due=%d\" % e.due)\n")
	av := &AppVersion{Version: "1.0", Execute: []string{file}}
	apps_lock.Lock()
	a.versions["1.0"] = av
	a.latest = av
	apps_lock.Unlock()
	schedule_db().exec("update schedule set claimed=? where id=?", now()-1, id)

	retried := schedule_due(now())
	if len(retried) != 1 || retried[0].ID != id {
		t.Fatalf("the one-shot whose claim lapsed is not due: %+v", retried)
	}
	if !schedule_claim(id, 0) {
		t.Fatal("the retried one-shot was not claimed")
	}
	schedule_run(retried[0])

	if schedule_get(id) != nil {
		t.Error("the one-shot row survived its run; it would fire again after the retry delay")
	}
	lines := strings.Join(capture.lines, "\n")
	if !strings.Contains(lines, "one-shot ran") {
		t.Errorf("the handler did not run once the version landed; log:\n%s", lines)
	} else if !strings.Contains(lines, fmt.Sprintf("one-shot ran due=%d", scheduled)) {
		t.Errorf("THE POINT: the deferred handler was handed another due than %d, the moment the app asked for; log:\n%s", scheduled, lines)
	}
}

// TestOneShotIsKeptThroughItsRun: the row was deleted before the handler ran,
// so a vanished row read as "the job has run" while the handler was still
// working. It is now kept, stamped started, until the handler returns, and a
// started row is neither due, next nor claimable however long the run takes.
func TestOneShotIsKeptThroughItsRun(t *testing.T) {
	create_test_cleanup_env(t)
	log_tables_reset(t)
	defer log_tables_reset(t)
	log_captured(t)
	resolution_invalidate()
	allow_private_for_test(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 4)
	}
	timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = timeout })
	db_open("db/schedule.db").exec(`create table schedule (id integer primary key,
		user text not null, app text not null, due int not null, event text not null,
		data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)`)

	// The handler waits on a request the test answers, so the test looks at
	// the row while the handler is still running.
	asked := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked <- struct{}{}
		<-release
	}))
	defer server.Close()
	file := starlark_file(t, t.TempDir(), "app.star", "def tick(e):\n    mochi.url.get(\""+server.URL+"\")\n")
	av := &AppVersion{Version: "1.0", Execute: []string{file}}
	a := &App{id: "running-app", internal: av}
	av.app = a
	apps_lock.Lock()
	apps["running-app"] = a
	apps_lock.Unlock()

	id, err := schedule_create("", "running-app", now()-1, "tick", "{}", 0)
	if err != nil || !schedule_claim(id, 0) {
		t.Fatalf("CONTROL: the one-shot was not created and claimed: %v", err)
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		schedule_run(*schedule_get(id))
	}()
	select {
	case <-asked:
	case <-time.After(20 * time.Second):
		close(release)
		t.Fatal("CONTROL: the handler never ran")
	}

	running := schedule_get(id)
	if running == nil {
		t.Error("THE POINT: the one-shot's row is gone while its handler is still running")
	} else if running.Started == 0 {
		t.Error("THE POINT: the running one-shot's row is not stamped started")
	}
	// However long it runs, a started row is not run again.
	schedule_update_due(id, now()-1)
	for _, due := range schedule_due(now()) {
		if due.ID == id {
			t.Error("a running row was answered as due")
		}
	}
	if next := schedule_next(); next != nil && next.ID == id {
		t.Error("a running row was answered as next, so the manager would not sleep")
	}
	if schedule_claim(id, 0) {
		t.Error("a running row was claimed a second time")
	}

	close(release)
	<-finished
	if schedule_get(id) != nil {
		t.Error("THE POINT: the one-shot's row survived the handler's return")
	}
}

// TestScheduleSettlesWhatAStopInterrupted: a row still stamped started at
// startup was running when the server stopped. A one-shot fires at most once,
// so it is deleted rather than run again (a handler that brings the server down
// would otherwise do so at every start); a recurring row is kept for its next
// due time.
func TestScheduleSettlesWhatAStopInterrupted(t *testing.T) {
	test_data_directory(t)
	log_captured(t)
	db_open("db/schedule.db").exec(`create table schedule (id integer primary key,
		user text not null, app text not null, due int not null, event text not null,
		data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)`)
	once, _ := schedule_create("u1", "app", now()+60, "tick", "{}", 0)
	every, _ := schedule_create("u1", "app", now()+3600, "watch", "{}", 3600)
	waiting, _ := schedule_create("u1", "app", now()+60, "later", "{}", 0)
	schedule_db().exec("update schedule set started=? where id in (?, ?)", now()-30, once, every)

	schedule_interrupted()

	if schedule_get(once) != nil {
		t.Error("an interrupted one-shot was kept to run again")
	}
	if row := schedule_get(every); row == nil || row.Started != 0 {
		t.Errorf("an interrupted recurring row = %+v, want it kept and no longer started", row)
	}
	if row := schedule_get(waiting); row == nil || row.Started != 0 {
		t.Errorf("a row that was not running = %+v, want it untouched", row)
	}
}

// TestScheduleHidesARunningOneShot: a one-shot is kept through its run, but to
// the app it has already fired. A handler that schedules its next run only
// when none is waiting must not find itself in mochi.schedule.list, and get
// and cancel must neither answer nor remove the row its run settles. A running
// recurring row still waits for its next due time, so it stays visible.
func TestScheduleHidesARunningOneShot(t *testing.T) {
	setup_replication_test(t)
	db_create()

	owner := &User{UID: "victim", Username: "victim@example.com"}
	thread := owner_test_thread("reader", owner, false)
	running := owner_test_row(t, owner.UID, "reader")
	waiting := owner_test_row(t, owner.UID, "reader")
	recurring, _ := schedule_create(owner.UID, "reader", now()+3600, "watch", "{}", 3600)
	if recurring == 0 {
		t.Fatal("CONTROL: the recurring row was not created")
	}
	schedule_db().exec("update schedule set started=? where id in (?, ?)", now(), running, recurring)

	listed := map[int64]*SlScheduledEvent{}
	for _, event := range owner_test_list(t, thread) {
		listed[event.id] = event
	}
	if listed[running] != nil {
		t.Error("THE POINT: a running one-shot is listed, so a handler re-arming itself finds its own row and skips its next run")
	}
	if listed[waiting] == nil || listed[recurring] == nil {
		t.Fatalf("CONTROL: the list %v lacks the waiting one-shot %d or the running recurring row %d", listed, waiting, recurring)
	}
	if owner_test_get(t, thread, running) != sl.None {
		t.Error("THE POINT: get answered a running one-shot")
	}
	if owner_test_get(t, thread, recurring) == sl.None {
		t.Error("CONTROL: get did not answer a running recurring row")
	}
	if owner_test_cancel(t, thread, running) != sl.False {
		t.Error("THE POINT: cancel answered true for a running one-shot")
	}
	if schedule_get(running) == nil {
		t.Error("THE POINT: cancel removed a running one-shot's row, which its run settles")
	}

	// An object listed while its row waited, cancelled once its run has started.
	schedule_db().exec("update schedule set started=? where id=?", now(), waiting)
	if _, err := listed[waiting].sl_cancel(thread, sl.NewBuiltin("cancel", nil), nil, nil); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if schedule_get(waiting) == nil {
		t.Error("THE POINT: a listed object's cancel removed the row of a run under way")
	}

	if owner_test_cancel(t, thread, recurring) != sl.True || schedule_get(recurring) != nil {
		t.Error("CONTROL: cancel did not remove a running recurring row")
	}
}
