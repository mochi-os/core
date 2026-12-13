// Mochi server: reservations made at once
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"hash/fnv"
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
// (handle_hold), and takes its name with the handle or, for a restore's,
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
// the making now (handle_hold), and takes the account with the handle or,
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

// A handle released while a restored Bluesky account on it moves onto it: the
// move holds the identity's hold (plc_hold) from its checks to its end, and
// when the directory fails it releases the name it reserved, under the
// handle's lock; the release held the handle's lock while it waited for that
// hold to remove the account, so each waited for the other for good. The
// release lets the handle's lock go before removing the accounts on its names
// now (handle_free), and both end: the move refused, the account and the name
// gone with the release.
func TestHandleReleaseUnderARestoreMove(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// The identity names this server on example.com with the account's key,
	// under another address, so the move sends the directory an operation.
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["alsoKnownAs"] = []any{"at://alice.old.example"}
	}); err != nil {
		t.Fatal(err)
	}
	// Restored and waiting, its handle not held again here: its user chooses
	// where it goes.
	if err := restore_deactivate(alice.UID); err != nil {
		t.Fatal(err)
	}
	db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
	// The move waits at the directory once it has reserved the name, and the
	// directory then fails it.
	reached, proceed := make(chan struct{}), make(chan struct{})
	var paused sync.Once
	plc.set(func(f *plc_fake) {
		f.hook = func(string) {
			if handle_get("example.com", "alice") == nil {
				return
			}
			paused.Do(func() {
				close(reached)
				<-proceed
				f.down = true
			})
		}
	})
	t.Cleanup(func() { plc.set(func(f *plc_fake) { f.hook, f.down = nil, false }) })
	saved := handle_vacating
	t.Cleanup(func() { handle_vacating = saved })
	vacating := make(chan struct{})
	var once sync.Once
	handle_vacating = func() { once.Do(func() { close(vacating) }) }

	moved := make(chan error, 1)
	go func() { moved <- restore_ask(alice, "b1", "alice", "example.com") }()
	select {
	case <-reached:
	case err := <-moved:
		t.Fatalf("CONTROL: the move ended before asking the directory with the name reserved: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("CONTROL: the move never asked the directory")
	}
	released := make(chan error, 1)
	go func() { released <- handle_release(alice, "example.com", "alice") }()
	select {
	case <-vacating:
	case err := <-released:
		t.Fatalf("CONTROL: the release ended before removing the accounts on the name: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("CONTROL: the release never came to the accounts on the name")
	}
	close(proceed)
	deadline := time.After(20 * time.Second)
	select {
	case err := <-moved:
		if err == nil {
			t.Error("CONTROL: the move the directory failed was made")
		}
	case <-deadline:
		t.Fatal("THE POINT: the move never ended, waiting for the release that waits for it")
	}
	select {
	case err := <-released:
		if err != nil {
			t.Fatalf("the release failed: %v", err)
		}
	case <-deadline:
		t.Fatal("THE POINT: the release never ended, waiting for the move that waits for it")
	}
	if h := handle_get("example.com", "alice"); h != nil {
		t.Errorf("the name is still held once released: %+v", *h)
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Error("the account on the released name was kept")
	}
}

// handle_holding answers how many hold or wait for a handle's lock
// (handle_hold), and whether it is kept at all.
func handle_holding(domain string, name string) (int, bool) {
	handle_families_lock.Lock()
	defer handle_families_lock.Unlock()
	family, found := handle_families[domain+"/"+name]
	if !found {
		return 0, false
	}
	return family.holders, true
}

// handle_taken takes a handle's lock in a goroutine of its own and releases it
// at once, and answers a channel closed once it has.
func handle_taken(domain string, name string) chan struct{} {
	taken := make(chan struct{})
	go func() {
		handle_hold(domain, name)()
		close(taken)
	}()
	return taken
}

// Two handles whose locks were one of 64 shared ones, as a release leaving
// Matrix rooms or an account made at the Bluesky directory held it, so one
// user stalled every handle sharing it: each has its own now, and neither
// waits for the other.
func TestHandleHoldApart(t *testing.T) {
	stripes := map[uint32]string{}
	var first, second string
	for i := 0; second == ""; i++ {
		name := fmt.Sprintf("name%d", i)
		hash := fnv.New32a()
		hash.Write([]byte("example.com/" + name))
		if other, found := stripes[hash.Sum32()%64]; found {
			first, second = other, name
		} else {
			stripes[hash.Sum32()%64] = name
		}
	}
	release := handle_hold("example.com", first)
	taken := handle_taken("example.com", second)
	select {
	case <-taken:
	case <-time.After(5 * time.Second):
		t.Errorf("THE POINT: %s waits for %s, held by someone else", second, first)
	}
	release()
	<-taken
}

// A handle's lock still holds its own operations one at a time: the same
// handle's, and a name's under it with the handle's, as a name under a handle
// is judged on it and goes with it.
func TestHandleHoldExcludes(t *testing.T) {
	for _, c := range []struct{ what, held, asked string }{
		{"the handle taken again", "alicia", "alicia"},
		{"a name under the handle", "alicia", "alicia_news"},
		{"the handle, a name under it held", "alicia_news", "alicia"},
		{"another name under the handle", "alicia_news", "alicia_blog"},
	} {
		release := handle_hold("example.com", c.held)
		taken := handle_taken("example.com", c.asked)
		select {
		case <-taken:
			t.Errorf("THE POINT: %s, %s did not wait for %s", c.what, c.asked, c.held)
		case <-time.After(500 * time.Millisecond):
		}
		release()
		select {
		case <-taken:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: %s not taken once %s was released", c.what, c.asked, c.held)
		}
	}
}

// A handle's lock is kept while held or waited for, and goes with its last
// holder, so the names asked for, refused ones too, keep none for good.
func TestHandleHoldForgotten(t *testing.T) {
	release := handle_hold("example.com", "alicia")
	taken := handle_taken("example.com", "alicia_news")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if holders, _ := handle_holding("example.com", "alicia"); holders == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the second holder never waited")
		}
	}
	release()
	<-taken
	if holders, kept := handle_holding("example.com", "alicia"); kept {
		t.Errorf("THE POINT: the handle's lock kept with %d holders once each released it", holders)
	}
	handle_hold("example.com", "refused")()
	if _, kept := handle_holding("example.com", "refused"); kept {
		t.Error("THE POINT: a name's lock kept once its only holder released it")
	}
}
