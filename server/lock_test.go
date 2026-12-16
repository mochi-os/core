// Mochi server: Claims held for a Starlark call
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// lock_test_thread is a thread as a call for owner in app runs on.
func lock_test_thread(owner *User, app *App) *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("owner", owner)
	thread.SetLocal("app", app)
	return thread
}

// lock_test_ask calls a mochi.lock builtin on a thread and fails the test on
// an error.
func lock_test_ask(t *testing.T, thread *sl.Thread, name string, function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), claim string) bool {
	t.Helper()
	value, err := function(thread, sl.NewBuiltin(name, function), sl.Tuple{sl.String(claim)}, nil)
	if err != nil {
		t.Fatalf("%s(%q): %v", name, claim, err)
	}
	return bool(value.Truth())
}

// TestLockClaimIsOneCallsAtATime: a name one call holds is refused to every
// other and answered True to the holder again; held sees it from any call;
// once the holder's claims are released the name is free. Two apps, or two
// users of one app, never meet.
func TestLockClaimIsOneCallsAtATime(t *testing.T) {
	test_data_directory(t)
	owner := &User{UID: "u-lock"}
	other := &User{UID: "u-other"}
	app := create_external_app("feeds")
	first := lock_test_thread(owner, app)
	second := lock_test_thread(owner, app)
	t.Cleanup(func() { lock_release(first); lock_release(second) })

	if !lock_test_ask(t, first, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Fatal("CONTROL: a free name was not claimed")
	}
	if lock_test_ask(t, second, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Error("THE POINT: a name another call holds was claimed")
	}
	if !lock_test_ask(t, first, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Error("the holder's second claim of its own name was refused")
	}
	if !lock_test_ask(t, second, "mochi.lock.held", api_lock_held, "creating/x") {
		t.Error("held did not see another call's claim")
	}
	if !lock_test_ask(t, first, "mochi.lock.held", api_lock_held, "creating/x") {
		t.Error("held did not see the caller's own claim")
	}
	if lock_test_ask(t, second, "mochi.lock.held", api_lock_held, "creating/y") {
		t.Error("held saw a name nothing claimed")
	}

	elsewhere := lock_test_thread(owner, create_external_app("forums"))
	if !lock_test_ask(t, elsewhere, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Error("another app's claim of the name was refused")
	}
	lock_release(elsewhere)
	stranger := lock_test_thread(other, app)
	if !lock_test_ask(t, stranger, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Error("another user's claim of the name in the app was refused")
	}
	lock_release(stranger)

	lock_release(first)
	if lock_test_ask(t, second, "mochi.lock.held", api_lock_held, "creating/x") {
		t.Error("THE POINT: a released claim is still held")
	}
	if !lock_test_ask(t, second, "mochi.lock.claim", api_lock_claim, "creating/x") {
		t.Error("THE POINT: a released name could not be claimed")
	}

	// A name that is not a string, empty or too long is refused, and a call
	// with no app has no place to claim in.
	builtin := sl.NewBuiltin("mochi.lock.claim", api_lock_claim)
	for _, value := range []sl.Value{sl.None, sl.String(""), sl.String(string(make([]byte, lock_name_maximum+1)))} {
		if _, err := api_lock_claim(second, builtin, sl.Tuple{value}, nil); err == nil {
			t.Errorf("a claim of %v was taken", value)
		}
	}
	if _, err := api_lock_claim(&sl.Thread{}, builtin, sl.Tuple{sl.String("x")}, nil); err == nil {
		t.Error("a call with no app claimed a name")
	}
}

// TestLockClaimsEndWithTheirCall: core releases a call's claims when the call
// ends, whether it returns or raises, and a call given up on while still
// running holds them until it really ends: an aborted create frees its id at
// once, and one still under way keeps it.
func TestLockClaimsEndWithTheirCall(t *testing.T) {
	test_data_directory(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	if starlark_default_timeout == 0 {
		starlark_default_timeout = 90 * time.Second
	}
	original := starlark_cancel_grace
	starlark_cancel_grace = 20 * time.Millisecond
	t.Cleanup(func() { starlark_cancel_grace = original })

	owner := &User{UID: "u-lock"}
	app := create_external_app("feeds")
	path := filepath.Join(t.TempDir(), "lock.star")
	source := `
def claim_then_fail(name, wait):
    if not mochi.lock.claim(name):
        fail("not claimed")
    fail("the create died")

def claim_then_return(name, wait):
    return mochi.lock.claim(name)

def claim_then_wait(name, wait):
    mochi.lock.claim(name)
    wait()
`
	if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded := starlark([]string{path})
	if len(loaded.failed) > 0 {
		t.Fatalf("the test file did not load: %v", loaded.failed)
	}
	release := make(chan struct{})
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})
	// A builtin that does not check for cancellation, so a call stuck in it
	// is given up on rather than stopped.
	wait := sl.NewBuiltin("wait", func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error) {
		<-release
		return sl.None, nil
	})
	call := func(function string, name string, timeout time.Duration) error {
		s := &Starlark{thread: lock_test_thread(owner, app), globals: loaded.globals, timeout: timeout}
		_, err := s.call(function, sl.Tuple{sl.String(name), wait})
		return err
	}
	observer := lock_test_thread(owner, app)

	if err := call("claim_then_fail", "creating/a", 0); err == nil {
		t.Fatal("CONTROL: the call that fails did not fail")
	}
	if lock_test_ask(t, observer, "mochi.lock.held", api_lock_held, "creating/a") {
		t.Error("THE POINT: a call that raised left its claim held")
	}
	if err := call("claim_then_return", "creating/b", 0); err != nil {
		t.Fatalf("CONTROL: the call that returns failed: %v", err)
	}
	if lock_test_ask(t, observer, "mochi.lock.held", api_lock_held, "creating/b") {
		t.Error("THE POINT: a call that returned left its claim held")
	}

	// Given up on at its time limit while stuck in a builtin: the call still
	// runs, so its claim stands until it ends.
	var abandonment *starlark_abandonment
	err := call("claim_then_wait", "creating/c", 50*time.Millisecond)
	if !errors.As(err, &abandonment) {
		t.Fatalf("CONTROL: the stuck call answered %v, not that it was abandoned", err)
	}
	if !lock_test_ask(t, observer, "mochi.lock.held", api_lock_held, "creating/c") {
		t.Error("THE POINT: the claim of a call still running was released when the call was given up on")
	}
	released = true
	close(release)
	select {
	case <-abandonment.finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the abandoned call did not end")
	}
	if lock_test_ask(t, observer, "mochi.lock.held", api_lock_held, "creating/c") {
		t.Error("THE POINT: the claim outlived the abandoned call's end")
	}
}
