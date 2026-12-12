// Mochi server: reservations made at once
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// handles_at_once runs each reservation in a goroutine of its own, released
// together, and reports the errors in order; a panic is reported as an error.
func handles_at_once(reservations []func() error) []error {
	errors := make([]error, len(reservations))
	start := make(chan struct{})
	var done sync.WaitGroup
	for i, reserve := range reservations {
		done.Add(1)
		go func() {
			defer done.Done()
			defer func() {
				if failure := recover(); failure != nil {
					errors[i] = fmt.Errorf("panicked: %v", failure)
				}
			}()
			<-start
			errors[i] = reserve()
		}()
	}
	close(start)
	done.Wait()
	return errors
}

// A user at a limit of one who asks for many names at once keeps one: each
// request used to pass the count before any had inserted.
func TestHandleReserveLimitHoldsAtOnce(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	setting_set("handles", "1")
	// Names on her own domain, which do not count but are each looked at as
	// her names are counted: the count takes long enough that requests made
	// together all count before any inserts, as they do on a loaded server.
	route_normalise_domain(t, "alice.example")
	if _, err := route_create("alice.example", "/", "app", "feeds", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	users := db_open("db/users.db")
	for i := 0; i < 200; i++ {
		users.exec("insert into handles (domain, name, user, created) values ('alice.example', ?, ?, 1)", fmt.Sprintf("own%d", i), alice.UID)
	}

	var reservations []func() error
	for i := 0; i < 16; i++ {
		name := fmt.Sprintf("name%d", i)
		reservations = append(reservations, func() error {
			_, err := handle_reserve(alice, "example.com", name, "handle")
			return err
		})
	}
	kept := 0
	for _, err := range handles_at_once(reservations) {
		if err == nil {
			kept++
		} else if err.Error() != "limit" {
			t.Errorf("a reservation past the limit failed as %q, want limit", err)
		}
	}
	if kept != 1 {
		t.Errorf("THE POINT: a user limited to one name kept %d of 16 asked for at once", kept)
	}
	if n := handle_counted(alice); n != 1 {
		t.Errorf("alice holds %d names, want 1", n)
	}
}

// A name reserved or given under a handle while the handle is released, by its
// holder or as a restore's failed move releases it: the release used to remove
// the handle between the reservation's checks, which found the handle held,
// and its insert, leaving a name under no handle, kept by its holder under
// whoever takes the handle next. The release waits for the reservation now
// (handle_lock), and takes its name with the handle or, for a restore's,
// keeps the handle the name is under.
func TestHandleReserveUnderARelease(t *testing.T) {
	alice, root := create_handles_test_env(t)
	setting_set("handles", "100")
	reserve := func() error { _, err := handle_reserve(alice, "example.com", "alice_blog", "handle"); return err }
	give := func() error {
		_, reason, err := handle_give(root, alice, "example.com", "alice_blog")
		if reason != "" {
			return fmt.Errorf("%s", reason)
		}
		return err
	}
	release := func() error { return handle_release(alice, "example.com", "alice") }
	restore := func() error { restore_release(alice, "example.com", "alice"); return nil }
	// An administrator's own name under alice's handle, and her deletion
	// freeing her handles (handles_purge), which now takes the names others
	// hold under them and so waits for a reservation of one too.
	reserve_root := func() error { _, err := handle_reserve(root, "example.com", "alice_blog", "handle"); return err }
	purge := func() error { return handles_purge(alice.UID) }
	saved := handle_checked
	t.Cleanup(func() { handle_checked = saved })
	for _, c := range []struct {
		what             string
		reserve, release func() error
	}{
		{"reserved as its holder released the handle", reserve, release},
		{"given as its holder released the handle", give, release},
		{"reserved as a restore's failed move released the handle", reserve, restore},
		{"reserved by an administrator as its holder was deleted", reserve_root, purge},
	} {
		name := "alice_blog"
		if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
			t.Fatal(err)
		}
		checked, proceed := make(chan struct{}), make(chan struct{})
		var once sync.Once
		handle_checked = func() {
			once.Do(func() {
				close(checked)
				<-proceed
			})
		}
		reserved := make(chan error, 1)
		go func() { reserved <- c.reserve() }()
		select {
		case <-checked:
		case err := <-reserved:
			t.Fatalf("CONTROL: %s: the reservation ended at its checks: %v", c.what, err)
		}
		released := make(chan error, 1)
		go func() { released <- c.release() }()
		// A release that does not wait for the reservation ends here, before
		// the reservation's insert.
		select {
		case err := <-released:
			released <- err
		case <-time.After(500 * time.Millisecond):
		}
		close(proceed)
		if err := <-reserved; err != nil {
			t.Errorf("%s: the reservation, its checks passed, failed: %v", c.what, err)
		}
		if err := <-released; err != nil {
			t.Fatalf("%s: the release failed: %v", c.what, err)
		}
		if h := handle_get("example.com", name); h != nil && handle_get("example.com", "alice") == nil {
			t.Errorf("THE POINT: %s, %s, is held under no handle: %+v", name, c.what, *h)
		}
		db_open("db/users.db").exec("delete from handles where domain='example.com'")
	}
}

// Two users asking for one name at once: one has it, and the other is told it
// is taken, where the loser's insert used to panic into a server error.
func TestHandleReserveSameNameAtOnce(t *testing.T) {
	alice, root := create_handles_test_env(t)
	setting_set("handles", "100")

	for i := 0; i < 20; i++ {
		name := fmt.Sprintf("shared%d", i)
		errors := handles_at_once([]func() error{
			func() error { _, err := handle_reserve(alice, "example.com", name, "handle"); return err },
			func() error { _, err := handle_reserve(root, "example.com", name, "handle"); return err },
		})
		won := 0
		for _, err := range errors {
			if err == nil {
				won++
			} else if err.Error() != "taken" {
				t.Errorf("THE POINT: the reservation that lost %s failed as %q, want taken", name, err)
			}
		}
		if won != 1 {
			t.Errorf("%d reservations of %s succeeded, want 1", won, name)
		}
	}
}

// A hosted account made on a handle as the handle is released, by its holder
// or as a restore's failed move releases it: the making checked the handle
// under the user's lock alone, so the release went between the check, which
// found the handle held, and the account's row, leaving an account on a name
// no longer held, to answer for whoever takes it next. The release waits for
// the making now (handle_lock), and takes the account with the handle or,
// for a restore's, keeps the handle the account is on.
func TestHostedAccountUnderARelease(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	add := func() error {
		thread := create_test_thread(root, app)
		thread.SetLocal("context", context.Background())
		_, err := api_account_add(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("fediverse")}, []sl.Tuple{{sl.String("handle"), sl.String("rooty")}, {sl.String("domain"), sl.String("example.com")}})
		return err
	}
	// A caller in core hands over the handle it read before the making.
	add_core := func() error {
		h := handle_get("example.com", "rooty")
		if h == nil {
			return fmt.Errorf("the handle was not held when read")
		}
		_, err := account_hosted_add(root, "fediverse", h)
		return err
	}
	release := func() error { return handle_release(root, "example.com", "rooty") }
	restore := func() error { restore_release(root, "example.com", "rooty"); return nil }
	saved := account_hosted_checked
	t.Cleanup(func() { account_hosted_checked = saved })
	for _, c := range []struct {
		what         string
		add, release func() error
	}{
		{"made with mochi.account.add as its holder released the handle", add, release},
		{"made by a caller in core as its holder released the handle", add_core, release},
		{"made with mochi.account.add as a restore's failed move released the handle", add, restore},
	} {
		if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
			t.Fatal(err)
		}
		checked, proceed := make(chan struct{}), make(chan struct{})
		var once sync.Once
		account_hosted_checked = func() {
			once.Do(func() {
				close(checked)
				<-proceed
			})
		}
		added := make(chan error, 1)
		go func() { added <- c.add() }()
		select {
		case <-checked:
		case err := <-added:
			t.Fatalf("CONTROL: %s: the making ended at its checks: %v", c.what, err)
		}
		released := make(chan error, 1)
		go func() { released <- c.release() }()
		// A release that does not wait for the making ends here, before the
		// account's row.
		select {
		case err := <-released:
			released <- err
		case <-time.After(500 * time.Millisecond):
		}
		close(proceed)
		if err := <-added; err != nil {
			t.Errorf("%s: the account, its checks passed, was not made: %v", c.what, err)
		}
		if err := <-released; err != nil {
			t.Fatalf("%s: the release failed: %v", c.what, err)
		}
		account := account_hosted(root, "fediverse", "example.com", "rooty")
		if h := handle_get("example.com", "rooty"); account != nil && (h == nil || h.User != root.UID) {
			t.Errorf("THE POINT: %s, the account is on a name its user no longer holds: %v", c.what, account)
		}
		if account != nil {
			if err := accounts_hosted_remove(root, "example.com", "rooty"); err != nil {
				t.Fatal(err)
			}
		}
		db_open("db/users.db").exec("delete from handles where domain='example.com' and name='rooty'")
	}
}
