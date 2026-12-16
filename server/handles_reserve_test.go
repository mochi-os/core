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
	"slices"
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

// handle_gate answers a channel a test holds a goroutine at, and the function
// that opens it, which may be called again once it is open.
func handle_gate() (chan struct{}, func()) {
	gate := make(chan struct{})
	var once sync.Once
	return gate, func() { once.Do(func() { close(gate) }) }
}

// handle_goroutines are the goroutines a test runs, each waited for as the
// test ends, once the gates the test may still hold them at are opened, so
// none outlives the test's data.
type handle_goroutines struct {
	group sync.WaitGroup
}

func (g *handle_goroutines) run(f func()) {
	g.group.Add(1)
	go func() {
		defer g.group.Done()
		f()
	}()
}

func (g *handle_goroutines) cleanup(t *testing.T, opens ...func()) {
	t.Cleanup(func() {
		for _, open := range opens {
			open()
		}
		ended := make(chan struct{})
		go func() {
			g.group.Wait()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(20 * time.Second):
			t.Error("a goroutine of the test never ended")
		}
	})
}

// handle_marks answers the names marked as being freed now (handle_free).
func handle_marks() []string {
	handle_families_lock.Lock()
	defer handle_families_lock.Unlock()
	marks := []string{}
	for name := range handle_freeing {
		marks = append(marks, name)
	}
	return marks
}

// handle_hook answers a hook that holds its first caller at a gate, closing
// reached as it arrives, and lets every later caller through at once.
func handle_hook(reached chan struct{}, gate chan struct{}) func() {
	var mutex sync.Mutex
	first := true
	return func() {
		mutex.Lock()
		holding := first
		first = false
		mutex.Unlock()
		if holding {
			close(reached)
			<-gate
		}
	}
}

// Releases of one name that overlap, as a double submit or an administrator's
// release beside its holder's makes them, and someone else then taking the
// name. The first lets the handle's lock go to remove the account on the name
// (handle_free), marking the name as being freed; the second goes on beside
// it, never waiting for it, frees the name, and leaves the first's mark,
// which refuses the name to anyone until the first ends. Once it has, alice
// reserves the name, with a name under it, and makes an account on it. A
// third release whose row was read before all this then frees with that row:
// the request that read it before the others ended (handle_release reads the
// row, then frees it), or a demotion that listed the name (handles_demoted).
// No mark stands by then, so what protects alice is that the freeing reads
// the row it was asked to release, by its holder and when it was reserved:
// it read by domain and name alone, and removed alice's account and names.
// There is no hook between that read and the freeing, so the test frees with
// the row directly (handle_delete).
func TestHandleReleaseSparesTheNextHoldersName(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	setting_set("handles", "5")
	h, err := handle_reserve(root, "example.com", "rooty", "handle")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := account_hosted_add(root, "fediverse", h); err != nil {
		t.Fatal(err)
	}
	stale := handle_get("example.com", "rooty")
	if stale == nil {
		t.Fatal("CONTROL: the name was not reserved")
	}
	saved := handle_vacating
	t.Cleanup(func() { handle_vacating = saved })
	vacating := make(chan struct{})
	proceed, unblock := handle_gate()
	handle_vacating = handle_hook(vacating, proceed)
	var goroutines handle_goroutines
	goroutines.cleanup(t, unblock)
	first, second := make(chan error, 1), make(chan error, 1)
	goroutines.run(func() { first <- handle_release(root, "example.com", "rooty") })
	select {
	case <-vacating:
	case err := <-first:
		t.Fatalf("CONTROL: the first release ended before removing the account on the name: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("CONTROL: the first release never came to the account on the name")
	}
	goroutines.run(func() { second <- handle_release(root, "example.com", "rooty") })
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("the second release failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the second release never ended while the first was freeing the name")
	}
	if handle_get("example.com", "rooty") != nil {
		t.Fatal("CONTROL: the second release did not free the name")
	}
	if !handle_releasing("example.com", "rooty") {
		t.Error("the second release took the first's mark away")
	}
	if _, err := handle_reserve(alice, "example.com", "rooty", "handle"); err == nil || err.Error() != "taken" {
		t.Errorf("alice's reservation of a name still being freed was answered %v, want taken", err)
	}
	unblock()
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the first release failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the first release never ended")
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("names are still marked as being freed once every release ended: %v", marks)
	}
	taken, err := handle_reserve(alice, "example.com", "rooty", "handle")
	if err != nil {
		t.Fatalf("CONTROL: alice could not reserve the freed name: %v", err)
	}
	if _, err := handle_reserve(alice, "example.com", "rooty_news", "handle"); err != nil {
		t.Fatalf("CONTROL: alice could not reserve a name under it: %v", err)
	}
	if _, err := account_hosted_add(alice, "fediverse", taken); err != nil {
		t.Fatalf("CONTROL: alice could not make an account on it: %v", err)
	}
	if err := handle_delete(stale); err != nil {
		t.Errorf("the release with the row read before, its name gone, failed: %v", err)
	}
	if h := handle_get("example.com", "rooty"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: alice's name, reserved once the release she had nothing to do with had freed it, is gone: %+v", h)
	}
	if h := handle_get("example.com", "rooty_news"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: the name under alice's handle went with an earlier holder's release: %+v", h)
	}
	if account_hosted(alice, "fediverse", "example.com", "rooty") == nil {
		t.Error("THE POINT: alice's account on the name she now holds was removed by an earlier holder's release")
	}
}

// A handle released while its holder makes an account on a name under it,
// alternating names, each time the release lets the handle's lock go to
// remove the accounts it found (handle_free): the release looked again, found
// the new account, and went round once more, for as long as the holder kept
// at it, so an administrator's release, a demotion or a deletion's purge
// never ended. The handle is marked as being freed now (handle_releasing): no
// account is made on a name under it, by mochi.account.add or a caller in
// core, and no name reserved or given under it, until the release ends, and
// the release ends at its second look.
func TestHandleReleaseEndsWhileAccountsKeepComing(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	var names []*handle
	for _, name := range []string{"rooty", "rooty_news", "rooty_blog"} {
		h, err := handle_reserve(root, "example.com", name, "handle")
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h)
	}
	if _, err := account_hosted_add(root, "fediverse", names[0]); err != nil {
		t.Fatal(err)
	}
	add := func(name string) error {
		thread := create_test_thread(root, app)
		thread.SetLocal("context", context.Background())
		_, err := api_account_add(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("fediverse")}, []sl.Tuple{{sl.String("handle"), sl.String(name)}, {sl.String("domain"), sl.String("example.com")}})
		return err
	}
	// The next of the names with no account on it now, or nil for none.
	empty := func() *handle {
		for _, h := range names {
			if account_hosted(root, "fediverse", h.Domain, h.Name) == nil {
				return h
			}
		}
		return nil
	}
	saved := handle_vacating
	t.Cleanup(func() { handle_vacating = saved })
	// The holder keeps at it until the release ends or the test gives up.
	stop, halt := handle_gate()
	var goroutines handle_goroutines
	goroutines.cleanup(t, halt)
	var mutex sync.Mutex
	rounds := 0
	var made []string
	handle_vacating = func() {
		select {
		case <-stop:
			return
		default:
		}
		mutex.Lock()
		defer mutex.Unlock()
		rounds++
		// An account on a name the last look found none on, each way one
		// is made, while the accounts it found are still there.
		if h := empty(); h != nil {
			if err := add(h.Name); err == nil {
				made = append(made, fmt.Sprintf("round %d: an account on %s by mochi.account.add", rounds, h.Name))
			} else if !refused(err, "errors.handle_not_held", "") {
				t.Errorf("round %d: the account by mochi.account.add on %s was refused as %v, want errors.handle_not_held", rounds, h.Name, err)
			}
		}
		if h := empty(); h != nil {
			if _, err := account_hosted_add(root, "fediverse", h); err == nil {
				made = append(made, fmt.Sprintf("round %d: an account on %s by a caller in core", rounds, h.Name))
			} else if err.Error() != "the handle is not held" {
				t.Errorf("round %d: the account by a caller in core on %s was refused as %v, want the handle not held", rounds, h.Name, err)
			}
		}
		name := fmt.Sprintf("rooty_r%d", rounds)
		if _, err := handle_reserve(root, "example.com", name, "handle"); err == nil {
			made = append(made, fmt.Sprintf("round %d: the name %s reserved", rounds, name))
		} else if err.Error() != "parent" {
			t.Errorf("round %d: the reservation of %s was refused as %v, want parent", rounds, name, err)
		}
		name = fmt.Sprintf("rooty_g%d", rounds)
		if _, reason, err := handle_give(root, root, "example.com", name); err == nil && reason == "" {
			made = append(made, fmt.Sprintf("round %d: the name %s given", rounds, name))
		} else if reason != "parent" {
			t.Errorf("round %d: the gift of %s was refused as %q (%v), want parent", rounds, name, reason, err)
		}
	}
	released := make(chan error, 1)
	goroutines.run(func() { released <- handle_release(root, "example.com", "rooty") })
	select {
	case err := <-released:
		if err != nil {
			t.Errorf("the release failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		mutex.Lock()
		t.Errorf("THE POINT: the release went round %d times in 20s and was still going while accounts kept coming: %v", rounds, made[:min(len(made), 4)])
		mutex.Unlock()
		return
	}
	mutex.Lock()
	defer mutex.Unlock()
	if len(made) > 0 {
		t.Errorf("THE POINT: made under a handle being released: %v", made)
	}
	if rounds != 1 {
		t.Errorf("the release went round %d times, want 1", rounds)
	}
	for _, r := range handles_all() {
		if r.Domain == "example.com" && (r.Name == "rooty" || r.Parent == "rooty") {
			t.Errorf("the name %s is still held once its handle was released", r.Name)
		}
	}
	for _, account := range accounts_hosted(root, "") {
		data := account_data(account)
		name := fmt.Sprint(data["handle"])
		if data["domain"] == "example.com" && (name == "rooty" || handle_parent(name) == "rooty") {
			t.Errorf("an account is still on %s once its handle was released", name)
		}
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("names are still marked as being freed once the release ended: %v", marks)
	}
}

// Releases made from inside a freeing, on its goroutine: removing an account
// tells the notifications app (account_removed), and app code a removal
// reaches may release names in turn, here the name under the handle being
// freed and the handle itself. Such a release found the freeing's mark and
// waited for it to go, which only the freeing it was called from would
// remove, so it waited for good: the mark stood until a restart, refusing
// every account and name under the handle, and every later release of the
// handle, a deletion's purge among them, hung too. It goes on beside the
// freeing now, setting no mark while that one stands: every release ends,
// both names are freed, and no mark is left.
func TestHandleReleaseFromARemovalEnds(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	h, err := handle_reserve(root, "example.com", "rooty", "handle")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(root, "example.com", "rooty_x", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := account_hosted_add(root, "fediverse", h); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{Version: "1.0", Services: []string{"notifications"}, Functions: map[string]AppFunction{account_removal_function: {Function: "function_accounts_removed"}}}
	notifications := &App{id: "notifications-releasing", internal: version}
	version.app = notifications
	apps_lock.Lock()
	apps[notifications.id] = notifications
	apps_lock.Unlock()
	resolution_invalidate()
	var mutex sync.Mutex
	var nested []string
	saved := account_removed_call
	account_removed_call = func(user *User, a *App, function string, args Map) (any, error) {
		for _, name := range []string{"rooty_x", "rooty"} {
			err := handle_release(user, "example.com", name)
			mutex.Lock()
			nested = append(nested, fmt.Sprintf("%s: %v", name, err))
			mutex.Unlock()
		}
		return nil, nil
	}
	t.Cleanup(func() {
		account_removed_call = saved
		apps_lock.Lock()
		delete(apps, notifications.id)
		apps_lock.Unlock()
		resolution_invalidate()
	})
	var goroutines handle_goroutines
	goroutines.cleanup(t)
	released := make(chan error, 1)
	goroutines.run(func() { released <- handle_release(root, "example.com", "rooty") })
	select {
	case err := <-released:
		if err != nil {
			t.Errorf("the release failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		mutex.Lock()
		defer mutex.Unlock()
		t.Fatalf("THE POINT: the release never ended, a release made from inside it waiting for it; those that ended: %v", nested)
	}
	mutex.Lock()
	defer mutex.Unlock()
	if want := []string{"rooty_x: <nil>", "rooty: <nil>"}; fmt.Sprint(nested) != fmt.Sprint(want) {
		t.Errorf("the releases made from inside the freeing answered %v, want %v", nested, want)
	}
	for _, name := range []string{"rooty", "rooty_x"} {
		if h := handle_get("example.com", name); h != nil {
			t.Errorf("the name %s is still held once released: %+v", name, *h)
		}
		if handle_releasing("example.com", name) {
			t.Errorf("THE POINT: %s is still marked as being freed once every release ended", name)
		}
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("THE POINT: names are still marked as being freed once every release ended: %v", marks)
	}
}

// A name under a handle released while its holder goes on using the handle:
// the release marked the whole handle as being freed, so while it removed
// the accounts on the name the holder was refused an account on the handle
// itself, shown as a handle not theirs, and any new name under it, though
// the release reads and frees that one name only and cannot go round on the
// others. It marks the name it frees now (handle_releasing): an account on
// the handle and a new name beside the one going are made meanwhile and
// kept, and only the name being freed refuses an account.
func TestHandleChildReleaseLeavesItsHandle(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	parent, err := handle_reserve(root, "example.com", "rooty", "handle")
	if err != nil {
		t.Fatal(err)
	}
	child, err := handle_reserve(root, "example.com", "rooty_news", "handle")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := account_hosted_add(root, "fediverse", child); err != nil {
		t.Fatal(err)
	}
	saved := handle_vacating
	t.Cleanup(func() { handle_vacating = saved })
	// What the holder tries while the release removes the account on the
	// name: an account on the handle, a new name beside the one going, and
	// an account on another network on the one going.
	var account, sibling, going error
	reached := false
	handle_vacating = func() {
		if reached {
			return
		}
		reached = true
		_, account = account_hosted_add(root, "fediverse", parent)
		_, sibling = handle_reserve(root, "example.com", "rooty_blog", "handle")
		_, going = account_hosted_add(root, "matrix", child)
	}
	if err := handle_release(root, "example.com", "rooty_news"); err != nil {
		t.Fatalf("the release failed: %v", err)
	}
	if !reached {
		t.Fatal("CONTROL: the release never let the handle's lock go to remove the account on the name")
	}
	if account != nil {
		t.Errorf("THE POINT: an account on the handle was refused while a name under it was released: %v", account)
	}
	if sibling != nil {
		t.Errorf("THE POINT: a name beside the one released was refused meanwhile: %v", sibling)
	}
	if going == nil || going.Error() != "the handle is not held" {
		t.Errorf("an account on the name being released was answered %v, want the handle not held", going)
	}
	if h := handle_get("example.com", "rooty_news"); h != nil {
		t.Errorf("the released name is still held: %+v", *h)
	}
	for _, name := range []string{"rooty", "rooty_blog"} {
		if h := handle_get("example.com", name); h == nil || h.User != root.UID {
			t.Errorf("%s went with the release of a name under the handle: %+v", name, h)
		}
	}
	if account_hosted(root, "fediverse", "example.com", "rooty") == nil {
		t.Error("the account made on the handle meanwhile went with the release of a name under it")
	}
	for _, network := range []string{"fediverse", "matrix"} {
		if account_hosted(root, network, "example.com", "rooty_news") != nil {
			t.Errorf("a %s account is still on the released name", network)
		}
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("names are still marked as being freed once the release ended: %v", marks)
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

// handle_test_tellings counts the tellings of a hosted account's network that
// it is gone (account_hosted_going), holding the first at gate, where one is
// given, and closing reached as it arrives. The hook is put back as the test
// ends, after the goroutines a later cleanup waits for.
func handle_test_tellings(t *testing.T, id string, gate chan struct{}) (chan struct{}, func() int) {
	t.Helper()
	saved := account_hosted_going
	t.Cleanup(func() { account_hosted_going = saved })
	reached := make(chan struct{})
	var mutex sync.Mutex
	count := 0
	account_hosted_going = func(user *User, account string) {
		if account != id {
			return
		}
		mutex.Lock()
		count++
		first := count == 1
		mutex.Unlock()
		if first {
			close(reached)
			if gate != nil {
				<-gate
			}
		}
	}
	return reached, func() int {
		mutex.Lock()
		defer mutex.Unlock()
		return count
	}
}

// handle_test_rooty reserves rooty on example.com for root, with a hosted
// fediverse account on it, followed from remote.example, and answers the
// account's id.
func handle_test_rooty(t *testing.T, root *User) string {
	t.Helper()
	h, err := handle_reserve(root, "example.com", "rooty", "handle")
	if err != nil {
		t.Fatal(err)
	}
	id, err := account_hosted_add(root, "fediverse", h)
	if err != nil {
		t.Fatal(err)
	}
	db_user(root, "user").exec("insert into followers (account, actor, inbox, shared, created) values (?, 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', 'https://remote.example/inbox', 1)", id)
	return id
}

// handle_test_unclaimed reports whether no removal holds a hosted account's
// claim (account_hosted_claim), giving back the one it takes to look.
func handle_test_unclaimed(user *User, id string) bool {
	release, claimed := account_hosted_claim(user, id)
	if claimed {
		release()
	}
	return claimed
}

// A row flagged hosted whose type is no network's, as a restored bundle may
// carry, has nothing on a network to end: mochi.account.remove removes it as
// any other row, rather than answering it as no such account and leaving it.
func TestHostedAccountOfNoNetworkRemoved(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	own := db_user(root, "user")
	defer own.close()
	own.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('e9', 'email', '', 'a@example.com', '{\"hosted\":true}', 1, 1)")
	thread := create_test_thread(root, app)
	thread.SetLocal("context", context.Background())
	removed, err := api_account_remove(thread, sl.NewBuiltin("mochi.account.remove", nil), sl.Tuple{sl.String("e9")}, nil)
	if err != nil || removed != sl.True {
		t.Errorf("THE POINT: removing a hosted-flagged row of no network answered %v %v, want True", removed, err)
	}
	if left, _ := own.exists("select 1 from accounts where id='e9'"); left {
		t.Error("THE POINT: the row stays after its removal")
	}
}

// Removals of one hosted account that overlap - a second release of its
// name, as a double submit or an administrator's beside its holder's makes
// one, and mochi.account.remove beside a release - each told the account's
// network it was gone: duplicate Deletes to its followers' servers, and
// duplicate Matrix and XMPP leaves. Each removal claims the account now
// (account_hosted_end): one finding it claimed never waits for the removal
// under way, removes nothing, and is refused as being removed, the name kept,
// so the network is told once, and the release under way frees the name.
func TestHostedAccountRemovedOnce(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	id := handle_test_rooty(t, root)
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	remove := func() error {
		thread := reauthenticated_thread(create_test_thread(root, app))
		thread.SetLocal("context", context.Background())
		_, err := api_account_remove(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id)}, nil)
		return err
	}
	gate, open := handle_gate()
	reached, tellings := handle_test_tellings(t, id, gate)
	var goroutines handle_goroutines
	goroutines.cleanup(t, open)
	first := make(chan error, 1)
	goroutines.run(func() { first <- handle_release(root, "example.com", "rooty") })
	select {
	case <-reached:
	case err := <-first:
		t.Fatalf("CONTROL: the release ended before telling the account's network it is gone: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("CONTROL: the release never came to telling the account's network it is gone")
	}
	for _, c := range []struct {
		what   string
		remove func() error
	}{
		{"a second release of its name", func() error { return handle_release(root, "example.com", "rooty") }},
		{"mochi.account.remove", remove},
	} {
		ended := make(chan error, 1)
		goroutines.run(func() { ended <- c.remove() })
		select {
		case err := <-ended:
			if !refused(err, "errors.account_removing", "") {
				t.Errorf("THE POINT: %s, beside a release removing the account, answered %v, want errors.account_removing", c.what, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("THE POINT: %s never ended beside a release removing the account", c.what)
		}
	}
	if h := handle_get("example.com", "rooty"); h == nil {
		t.Error("THE POINT: the name was freed while the account on it was still being removed")
	}
	open()
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the release failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the release never ended")
	}
	if n := tellings(); n != 1 {
		t.Errorf("THE POINT: the account's network was told %d times it is gone, want once", n)
	}
	deletes := 0
	for _, row := range delivery_rows(t) {
		if row_string(row, "inbox") == "https://remote.example/inbox" {
			deletes++
		}
	}
	if deletes != 1 {
		t.Errorf("THE POINT: %d Deletes queued for the follower's server, want 1", deletes)
	}
	if h := handle_get("example.com", "rooty"); h != nil {
		t.Errorf("the name is still held once the release ended: %+v", *h)
	}
	if account_hosted_get(root, id) != nil {
		t.Error("the account is still there once the release ended")
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("names are still marked as being freed once every removal ended: %v", marks)
	}
	if !handle_test_unclaimed(root, id) {
		t.Error("THE POINT: the account's removal is still claimed once every removal ended")
	}
}

// A hosted account's removal that fails - its network not told, its signing
// key unread - or that panics gives its claim up as it ends, so the next
// removal asked removes the account: a claim kept refused every later
// removal of it, and every release of its name, as being removed, until a
// restart.
func TestHostedAccountClaimGoesWithAFailedRemoval(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	id := handle_test_rooty(t, root)
	plc_test_key(root, id, key_signing, false)
	if err := accounts_hosted_remove(root, "example.com", "rooty"); err == nil {
		t.Fatal("CONTROL: the removal with the account's key unread did not fail")
	}
	if !handle_test_unclaimed(root, id) {
		t.Error("THE POINT: the account's removal is still claimed once a removal that failed ended")
	}
	plc_test_key(root, id, key_signing, true)
	saved := account_hosted_going
	t.Cleanup(func() { account_hosted_going = saved })
	account_hosted_going = func(user *User, account string) {
		if account == id {
			panic("the removal failed")
		}
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		accounts_hosted_remove(root, "example.com", "rooty")
	}()
	account_hosted_going = saved
	if recovered == nil {
		t.Fatal("CONTROL: the removal did not panic")
	}
	if !handle_test_unclaimed(root, id) {
		t.Error("THE POINT: the account's removal is still claimed once a removal that panicked ended")
	}
	if account_hosted_get(root, id) == nil {
		t.Fatal("CONTROL: the account went with removals that failed")
	}
	if err := accounts_hosted_remove(root, "example.com", "rooty"); err != nil {
		t.Fatalf("THE POINT: the removal after those that failed = %v", err)
	}
	if account_hosted_get(root, id) != nil {
		t.Error("THE POINT: the account is still there once removed")
	}
}

// handle_test_notifications registers a notifications app declaring the
// function core calls once an account is gone (account_removed), whose calls
// go to called, and takes it away as the test ends.
func handle_test_notifications(t *testing.T, called func(user *User, args Map)) {
	t.Helper()
	version := &AppVersion{Version: "1.0", Services: []string{"notifications"}, Functions: map[string]AppFunction{account_removal_function: {Function: "function_accounts_removed"}}}
	notifications := &App{id: "notifications-returning", internal: version}
	version.app = notifications
	apps_lock.Lock()
	apps[notifications.id] = notifications
	apps_lock.Unlock()
	resolution_invalidate()
	saved := account_removed_call
	account_removed_call = func(user *User, a *App, function string, args Map) (any, error) {
		called(user, args)
		return nil, nil
	}
	t.Cleanup(func() {
		account_removed_call = saved
		apps_lock.Lock()
		delete(apps, notifications.id)
		apps_lock.Unlock()
		resolution_invalidate()
	})
}

// A hosted account found on its name again once a release has removed it -
// put back, as a removal whose delete did not take leaves it - ends the
// release with why, every name kept, rather than removing it again at each
// look for as long as it comes back (handle_free).
func TestHandleReleaseEndsOnAnAccountBack(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	id := handle_test_rooty(t, root)
	stop, halt := handle_gate()
	var goroutines handle_goroutines
	goroutines.cleanup(t, halt)
	var mutex sync.Mutex
	back := 0
	handle_test_notifications(t, func(user *User, args Map) {
		select {
		case <-stop:
			return
		default:
		}
		if args["id"] != id {
			return
		}
		db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'fediverse', '', '@rooty@example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 1, 1)", id)
		mutex.Lock()
		back++
		mutex.Unlock()
	})
	_, tellings := handle_test_tellings(t, id, nil)
	released := make(chan error, 1)
	goroutines.run(func() { released <- handle_release(root, "example.com", "rooty") })
	select {
	case err := <-released:
		if !refused(err, "errors.account_unreadable", "") {
			t.Errorf("the release with the account back on its name answered %v, want errors.account_unreadable", err)
		}
	case <-time.After(20 * time.Second):
		mutex.Lock()
		defer mutex.Unlock()
		t.Fatalf("THE POINT: the release never ended while the account came back on its name, removed %d times", back)
	}
	if h := handle_get("example.com", "rooty"); h == nil || h.User != root.UID {
		t.Errorf("THE POINT: the name went with an account on it: %+v", h)
	}
	if account_hosted_get(root, id) == nil {
		t.Error("CONTROL: the account was not put back on its name")
	}
	if n := tellings(); n != 1 {
		t.Errorf("THE POINT: the account was removed %d times, want once", n)
	}
	if marks := handle_marks(); len(marks) > 0 {
		t.Errorf("names are still marked as being freed once the release ended: %v", marks)
	}
}

// A name marked as being freed (handle_free), its row gone with a release
// beside the one that marked it, is answered as taken until that one ends,
// as mochi.handle.available tells it: reserved meanwhile, the next holder's
// name would be freed under them as the first release went on.
func TestHandleAvailableUnderAMark(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	setting_set("handles", "5")
	if _, _, reason := handle_available(alice, "example.com", "rooty", "handle"); reason != "" {
		t.Fatalf("CONTROL: the free name unmarked is answered %q", reason)
	}
	handle_families_lock.Lock()
	handle_freeing["example.com/rooty"] = &handle_freer{name: "example.com/rooty"}
	handle_families_lock.Unlock()
	t.Cleanup(func() {
		handle_families_lock.Lock()
		delete(handle_freeing, "example.com/rooty")
		handle_families_lock.Unlock()
	})
	if _, _, reason := handle_available(alice, "example.com", "rooty", "handle"); reason != "taken" {
		t.Errorf("THE POINT: a name being freed, no row of it left, is answered %q, want taken", reason)
	}
}

// A deleted user's purge beside an administrator's release of the same
// handle, with a name under it someone else holds and an account on that.
// Each goes on beside the other, never waiting for it, and the account is
// removed once: where the release has marked the handle and not yet removed
// the account, the purge removes it and frees the names, leaving the
// release's mark for the release to remove, so nothing is reserved there
// until it ends; where the release is removing the account, the purge is
// refused as being removed, keeping the names, for the deletion to be tried
// again, and the release frees them.
func TestHandlePurgeBesideARelease(t *testing.T) {
	for _, c := range []struct {
		what     string
		removing bool
	}{
		{"the release marked the handle", false},
		{"the release removing the account", true},
	} {
		t.Run(c.what, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			root := user_by_uid("u-root")
			setting_set("handles", "5")
			if _, err := handle_reserve(alice, "example.com", "alicia", "handle"); err != nil {
				t.Fatal(err)
			}
			under, err := handle_reserve(root, "example.com", "alicia_x", "handle")
			if err != nil {
				t.Fatal(err)
			}
			id, err := account_hosted_add(root, "fediverse", under)
			if err != nil {
				t.Fatal(err)
			}
			gate, open := handle_gate()
			reached := make(chan struct{})
			var tellings func() int
			if c.removing {
				reached, tellings = handle_test_tellings(t, id, gate)
			} else {
				_, tellings = handle_test_tellings(t, id, nil)
				saved := handle_vacating
				t.Cleanup(func() { handle_vacating = saved })
				handle_vacating = handle_hook(reached, gate)
			}
			var goroutines handle_goroutines
			goroutines.cleanup(t, open)
			released := make(chan error, 1)
			goroutines.run(func() { released <- handle_release(root, "example.com", "alicia") })
			select {
			case <-reached:
			case err := <-released:
				t.Fatalf("CONTROL: the release ended before coming to the account: %v", err)
			case <-time.After(20 * time.Second):
				t.Fatal("CONTROL: the release never came to the account")
			}
			purged := make(chan error, 1)
			goroutines.run(func() { purged <- handles_purge(alice.UID) })
			select {
			case err := <-purged:
				if c.removing && !refused(err, "errors.account_removing", "") {
					t.Errorf("THE POINT: the purge beside the release removing the account answered %v, want errors.account_removing", err)
				}
				if !c.removing && err != nil {
					t.Errorf("THE POINT: the purge beside the release failed: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("THE POINT: the purge never ended beside the release")
			}
			if c.removing {
				if handle_get("example.com", "alicia") == nil || handle_get("example.com", "alicia_x") == nil {
					t.Error("THE POINT: the refused purge freed a name with an account on it")
				}
			} else {
				if handle_get("example.com", "alicia") != nil || handle_get("example.com", "alicia_x") != nil {
					t.Error("CONTROL: the purge did not free the names")
				}
				if !handle_releasing("example.com", "alicia") {
					t.Error("THE POINT: the purge took the release's mark away")
				}
				if _, err := handle_reserve(root, "example.com", "alicia", "handle"); err == nil || err.Error() != "taken" {
					t.Errorf("THE POINT: the name the release is still freeing was reserved: %v", err)
				}
			}
			open()
			select {
			case err := <-released:
				if err != nil {
					t.Fatalf("the release failed: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the release never ended")
			}
			if err := handles_purge(alice.UID); err != nil {
				t.Errorf("the purge tried again failed: %v", err)
			}
			for _, name := range []string{"alicia", "alicia_x"} {
				if r := handle_get("example.com", name); r != nil {
					t.Errorf("%s is still held once the release and the purge ended: %+v", name, *r)
				}
			}
			if account_hosted_get(root, id) != nil {
				t.Error("the account under the handle outlived its release and purge")
			}
			if n := tellings(); n != 1 {
				t.Errorf("THE POINT: the account's network was told %d times it is gone, want once", n)
			}
			if marks := handle_marks(); len(marks) > 0 {
				t.Errorf("names are still marked as being freed once the release and the purge ended: %v", marks)
			}
		})
	}
}

// handle_test_waiting leaves alice's f1 as a restore leaves a fediverse
// account whose handle stayed behind on old.example, waiting for her to move
// it onto her handle on example.com, which she holds here, with the old
// server serving its key; b1 and every actor are gone.
func handle_test_waiting(t *testing.T) *User {
	t.Helper()
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	db.exec("delete from accounts where id='b1'")
	key := keypair_get(alice, "f1", key_signing)
	data := account_data(account_hosted_get(alice, "f1"))
	data["domain"] = "old.example"
	db.account_set("f1", map[string]any{"data": json_encode(data), "identifier": "@alice@old.example"})
	networks_database().exec("delete from actors")
	if err := db.account_data_set("f1", map[string]any{"restoring": map[string]any{"name": "alice"}}); err != nil {
		t.Fatal(err)
	}
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == "https://old.example/~f1" {
			return []byte(`{"id":"https://old.example/~f1","type":"Person","preferredUsername":"alice","inbox":"https://old.example/~f1/inbox","publicKey":{"id":"https://old.example/~f1#main-key","owner":"https://old.example/~f1","publicKeyPem":` + json_encode(key.Public) + `}}`), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch = saved })
	return alice
}

// handle_test_bluesky leaves alice's b1 restored from old.example and
// waiting for her to move it, her names here gone: f1 too unless kept.
func handle_test_bluesky(t *testing.T, kept bool) *User {
	t.Helper()
	alice, _, _ := create_appview_test_env(t)
	restore_test_away(t, alice, atproto_did(account_hosted_get(alice, "b1")))
	if err := restore_deactivate(alice.UID); err != nil {
		t.Fatal(err)
	}
	if !kept {
		db_user(alice, "user").exec("delete from accounts where id='f1'")
	}
	return alice
}

// A restored account moving onto a name, and the name's release: the move
// read the name as still the user's once the directory, or the old server,
// had answered, then put the account on it with the handle's lock let go, so
// a release whose look fell between found no account on the name and freed
// it, leaving the account on a name anyone could reserve next while its old
// address or identity named it. The move reads the name and puts the account
// on it under the handle's lock now (restore_onto): the release waits for it,
// finds the account on the name, and removes it with the name.
func TestRestoreMoveHoldsTheName(t *testing.T) {
	for _, c := range []struct {
		network string
		setup   func(t *testing.T) *User
		account string
	}{
		{"bluesky", func(t *testing.T) *User { return handle_test_bluesky(t, false) }, "b1"},
		{"fediverse", handle_test_waiting, "f1"},
	} {
		t.Run(c.network, func(t *testing.T) {
			alice := c.setup(t)
			saved := restore_checked
			t.Cleanup(func() { restore_checked = saved })
			gate, open := handle_gate()
			reached := make(chan struct{})
			restore_checked = handle_hook(reached, gate)
			var goroutines handle_goroutines
			goroutines.cleanup(t, open)
			moved, released := make(chan error, 1), make(chan error, 1)
			goroutines.run(func() { moved <- restore_ask(alice, c.account, "alice", "example.com") })
			select {
			case <-reached:
			case err := <-moved:
				t.Fatalf("CONTROL: the move ended before putting the account on the name: %v", err)
			case <-time.After(20 * time.Second):
				t.Fatal("CONTROL: the move never came to put the account on the name")
			}
			goroutines.run(func() { released <- handle_release(alice, "example.com", "alice") })
			select {
			case err := <-released:
				t.Errorf("THE POINT: the release ended (%v) between the move's look at the name and the account's arriving on it", err)
				released <- err
			case <-time.After(500 * time.Millisecond):
			}
			open()
			select {
			case err := <-moved:
				if err != nil {
					t.Fatalf("CONTROL: the move failed: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the move never ended")
			}
			select {
			case err := <-released:
				if err != nil {
					t.Fatalf("the release failed: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the release never ended")
			}
			if h := handle_get("example.com", "alice"); h != nil {
				t.Errorf("the name is still held once released: %+v", *h)
			}
			if row := account_hosted_get(alice, c.account); row != nil {
				t.Errorf("THE POINT: the account moved onto the name outlived its release, on %v", account_data(row)["domain"])
			}
		})
	}
}

// A restored account moving onto a name being released - the release having
// let the handle's lock go to remove the accounts its look found
// (handle_free) - is refused as the name not being the user's, and left
// waiting where it was: it arrived on the name the release was freeing.
func TestRestoreMoveRefusedUnderARelease(t *testing.T) {
	for _, c := range []struct {
		network string
		setup   func(t *testing.T) *User
		account string
	}{
		// The name held again, with f1 on it for the release to remove.
		{"bluesky", func(t *testing.T) *User {
			alice := handle_test_bluesky(t, true)
			if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
				t.Fatal(err)
			}
			return alice
		}, "b1"},
		// An XMPP account on the name for the release to remove.
		{"fediverse", func(t *testing.T) *User {
			alice := handle_test_waiting(t)
			restore_test_account(t, alice, "x9", "xmpp", "alice")
			return alice
		}, "f1"},
	} {
		t.Run(c.network, func(t *testing.T) {
			alice := c.setup(t)
			saved := handle_vacating
			t.Cleanup(func() { handle_vacating = saved })
			gate, open := handle_gate()
			vacating := make(chan struct{})
			handle_vacating = handle_hook(vacating, gate)
			var goroutines handle_goroutines
			goroutines.cleanup(t, open)
			released := make(chan error, 1)
			goroutines.run(func() { released <- handle_release(alice, "example.com", "alice") })
			select {
			case <-vacating:
			case err := <-released:
				t.Fatalf("CONTROL: the release ended before removing the accounts on the name: %v", err)
			case <-time.After(20 * time.Second):
				t.Fatal("CONTROL: the release never came to the accounts on the name")
			}
			// Refused before it asks anything elsewhere: the old fediverse
			// server for its key, or the directory to name the address here.
			fetch := resolve_fetch
			asked := 0
			resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
				asked++
				return fetch(ctx, address, accept)
			}
			err := restore_ask(alice, c.account, "alice", "example.com")
			resolve_fetch = fetch
			if !refused(err, "errors.handle_not_held", "") {
				t.Errorf("THE POINT: the move onto a name being released = %v, want errors.handle_not_held", err)
			}
			if row := account_hosted_get(alice, c.account); row == nil || !atproto_restoring(row) || account_data(row)["domain"] != "old.example" {
				t.Errorf("THE POINT: the move refused changed the account: %v", row)
			}
			if c.network == "fediverse" && asked != 0 {
				t.Errorf("THE POINT: the move onto a name being released asked the old server %d times first", asked)
			}
			if c.network == "bluesky" {
				did := atproto_did(account_hosted_get(alice, c.account))
				if op, _, err := plc_fresh(context.Background(), did); err != nil || slices.Contains(object_strings(op["alsoKnownAs"]), "at://alice.example.com") {
					t.Errorf("THE POINT: the move onto a name being released had the directory name it first: %v %v", op["alsoKnownAs"], err)
				}
			}
			open()
			select {
			case err := <-released:
				if err != nil {
					t.Fatalf("the release failed: %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the release never ended")
			}
			if h := handle_get("example.com", "alice"); h != nil {
				t.Errorf("the name is still held once released: %+v", *h)
			}
			if account_hosted_get(alice, c.account) == nil {
				t.Error("the account waiting elsewhere went with the release of a name it never arrived on")
			}
		})
	}
}

// A fediverse account of the user's made on the name a restored one moves
// onto while its old server is asked for its key, with the handle's lock
// let go, refuses the move: the move put the account on the name all the
// same, two fediverse accounts on one address.
func TestRestoreFediverseMoveRefusedOntoAnAccount(t *testing.T) {
	alice := handle_test_waiting(t)
	fetch := resolve_fetch
	var made string
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if address == "https://old.example/~f1" && made == "" {
			id, err := account_hosted_add(alice, "fediverse", handle_get("example.com", "alice"))
			if err != nil {
				t.Errorf("CONTROL: the account on the name was not made: %v", err)
			}
			made = id
		}
		return fetch(ctx, address, accept)
	}
	err := restore_ask(alice, "f1", "alice", "example.com")
	if made == "" {
		t.Fatal("CONTROL: the old server was never asked")
	}
	if !refused(err, "errors.account_exists", "") {
		t.Errorf("THE POINT: the move onto a name a fediverse account was made on meanwhile = %v, want errors.account_exists", err)
	}
	if row := account_hosted_get(alice, "f1"); row == nil || !atproto_restoring(row) || account_data(row)["domain"] != "old.example" {
		t.Errorf("THE POINT: the move refused changed the account: %v", row)
	}
	if account_hosted_get(alice, made) == nil {
		t.Error("the account made on the name went")
	}
}

// TestUserDeleteRefusalKeepsItsStatus: mochi.user.delete hands the app the
// refusal user_delete gave - an account of the user's already being removed -
// with its status and label, not as bare English text.
func TestUserDeleteRefusalKeepsItsStatus(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	release, claimed := account_hosted_claim(alice, "f1")
	if !claimed {
		t.Fatal("CONTROL: the account could not be claimed")
	}
	defer release()
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "users/write"); err != nil {
		t.Fatal(err)
	}
	thread := create_test_thread(root, app)
	thread.SetLocal("context", context.Background())
	_, err := api_user_delete(thread, sl.NewBuiltin("mochi.user.delete", nil), sl.Tuple{sl.String(alice.UID)}, nil)
	if !refused(err, "errors.account_removing", "") {
		t.Errorf("THE POINT: a deletion refused as an account is being removed answered %v, want the refusal errors.account_removing", err)
	}
	if user_by_uid(alice.UID) == nil {
		t.Error("CONTROL: the user was deleted though the deletion was refused")
	}
}

// A user's deletion beside a release of their name: each told the hosted
// account's network it was gone, the deletion ending the accounts it had
// listed whatever else removed them meanwhile. The deletion claims each
// account as a release does now (user_account_gone): where the release is
// removing it, the deletion is refused as being removed, the user kept, and
// tried again once the release has ended; where the deletion is ending it,
// the release is refused. Either way the network is told once and the user
// goes.
func TestUserDeleteBesideARelease(t *testing.T) {
	for _, c := range []struct {
		what  string
		first string
	}{
		{"the release removing the account", "release"},
		{"the deletion ending the account", "deletion"},
	} {
		t.Run(c.what, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			root := user_by_uid("u-root")
			db := db_user(alice, "user")
			db.exec("delete from accounts where id='b1'")
			db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', 'https://remote.example/inbox', 1)")
			// The rest of what a purge clears.
			db_create()
			gate, open := handle_gate()
			reached, tellings := handle_test_tellings(t, "f1", gate)
			var goroutines handle_goroutines
			goroutines.cleanup(t, open)
			release := func() error { return handle_release(root, "example.com", "alice") }
			deletion := func() error {
				_, err := user_delete(alice.UID)
				return err
			}
			held, beside := release, deletion
			if c.first == "deletion" {
				held, beside = deletion, release
			}
			first := make(chan error, 1)
			goroutines.run(func() { first <- held() })
			select {
			case <-reached:
			case err := <-first:
				t.Fatalf("CONTROL: the %s ended before telling the account's network it is gone: %v", c.first, err)
			case <-time.After(20 * time.Second):
				t.Fatalf("CONTROL: the %s never came to telling the account's network it is gone", c.first)
			}
			ended := make(chan error, 1)
			goroutines.run(func() { ended <- beside() })
			select {
			case err := <-ended:
				if !refused(err, "errors.account_removing", "") {
					t.Errorf("THE POINT: beside the %s, the other answered %v, want errors.account_removing", c.first, err)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("THE POINT: beside the %s, the other never ended", c.first)
			}
			if present, _ := db_open("db/users.db").exists("select 1 from users where uid=?", alice.UID); !present && c.first == "release" {
				t.Error("THE POINT: the deletion refused went ahead with the user")
			}
			open()
			select {
			case err := <-first:
				if err != nil {
					t.Fatalf("the %s failed: %v", c.first, err)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("the %s never ended", c.first)
			}
			if c.first == "release" {
				if err := deletion(); err != nil {
					t.Fatalf("the deletion tried again failed: %v", err)
				}
			}
			if present, _ := db_open("db/users.db").exists("select 1 from users where uid=?", alice.UID); present {
				t.Error("the user is still there once deleted")
			}
			if n := tellings(); n != 1 {
				t.Errorf("THE POINT: the account's network was told %d times it is gone, want once", n)
			}
			deletes := 0
			for _, row := range delivery_rows(t) {
				if row_string(row, "inbox") == "https://remote.example/inbox" {
					deletes++
				}
			}
			if deletes != 1 {
				t.Errorf("THE POINT: %d Deletes queued for the follower's server, want 1", deletes)
			}
			if h := handle_get("example.com", "alice"); h != nil {
				t.Errorf("the name is still held once the release and the deletion ended: %+v", *h)
			}
			if marks := handle_marks(); len(marks) > 0 {
				t.Errorf("names are still marked as being freed once both ended: %v", marks)
			}
			if !handle_test_unclaimed(alice, "f1") {
				t.Error("THE POINT: the account's removal is still claimed once both ended")
			}
		})
	}
}

// handle_test_claiming runs act at the first removal of a hosted account to
// come between listing it and claiming it (account_hosted_claiming); a
// removal act makes passes straight through. Answers whether act ran.
func handle_test_claiming(t *testing.T, id string, act func()) func() bool {
	t.Helper()
	saved := account_hosted_claiming
	t.Cleanup(func() { account_hosted_claiming = saved })
	var mutex sync.Mutex
	first, acted := true, false
	account_hosted_claiming = func(user *User, account string) {
		if account != id {
			return
		}
		mutex.Lock()
		run := first
		first = false
		mutex.Unlock()
		if run {
			act()
			mutex.Lock()
			acted = true
			mutex.Unlock()
		}
	}
	return func() bool {
		mutex.Lock()
		defer mutex.Unlock()
		return acted
	}
}

// A user's deletion lists their accounts, then ends each: an account a
// release of its name ended in between was ended again, its network told
// twice. The deletion reads each account again under its claim
// (user_account_gone) and leaves one gone by then alone: the network is told
// once and the user goes.
func TestUserDeleteSkipsAnAccountEndedMeanwhile(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	db.exec("delete from accounts where id='b1'")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', 'https://remote.example/inbox', 1)")
	db_create()
	_, tellings := handle_test_tellings(t, "f1", nil)
	acted := handle_test_claiming(t, "f1", func() {
		if err := accounts_hosted_remove(alice, "example.com", "alice"); err != nil {
			t.Errorf("CONTROL: the removal between the deletion's listing and its claim failed: %v", err)
		}
	})
	if _, err := user_delete(alice.UID); err != nil {
		t.Errorf("THE POINT: the deletion with an account ended meanwhile failed: %v", err)
	}
	if !acted() {
		t.Fatal("CONTROL: nothing ended the account between the deletion's listing and its claim")
	}
	if present, _ := db_open("db/users.db").exists("select 1 from users where uid=?", alice.UID); present {
		t.Error("the user is still there once deleted")
	}
	if n := tellings(); n != 1 {
		t.Errorf("THE POINT: the account's network was told %d times it is gone, want once", n)
	}
	deletes := 0
	for _, row := range delivery_rows(t) {
		if row_string(row, "inbox") == "https://remote.example/inbox" {
			deletes++
		}
	}
	if deletes != 1 {
		t.Errorf("THE POINT: %d Deletes queued for the follower's server, want 1", deletes)
	}
}

// A release lists the accounts on its name, then removes each: one
// mochi.account.remove ended in between was ended again, and one moved onto
// another of its user's names in between was removed from there. The release
// reads each account again under its claim (account_hosted_end) and leaves
// one gone, or no longer on the name, alone, and frees the name.
func TestHandleReleaseSkipsAnAccountChangedMeanwhile(t *testing.T) {
	for _, c := range []struct {
		what  string
		moved bool
	}{
		{"removed by mochi.account.remove", false},
		{"moved onto another name", true},
	} {
		t.Run(c.what, func(t *testing.T) {
			create_activitypub_test_env(t)
			root := user_by_uid("u-root")
			id := handle_test_rooty(t, root)
			if _, err := handle_reserve(root, "example.com", "rootling", "handle"); err != nil {
				t.Fatal(err)
			}
			app := create_external_app("app2")
			if err := permission_grant(root, app.id, "accounts/write"); err != nil {
				t.Fatal(err)
			}
			_, tellings := handle_test_tellings(t, id, nil)
			acted := handle_test_claiming(t, id, func() {
				if c.moved {
					if err := db_user(root, "user").account_data_set(id, map[string]any{"handle": "rootling"}); err != nil {
						t.Errorf("CONTROL: the account was not moved: %v", err)
					}
					return
				}
				thread := reauthenticated_thread(create_test_thread(root, app))
				thread.SetLocal("context", context.Background())
				if _, err := api_account_remove(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id)}, nil); err != nil {
					t.Errorf("CONTROL: mochi.account.remove between the release's listing and its claim failed: %v", err)
				}
			})
			if err := handle_release(root, "example.com", "rooty"); err != nil {
				t.Errorf("THE POINT: the release with the account %s meanwhile failed: %v", c.what, err)
			}
			if !acted() {
				t.Fatal("CONTROL: nothing changed the account between the release's listing and its claim")
			}
			if h := handle_get("example.com", "rooty"); h != nil {
				t.Errorf("the name is still held once released: %+v", *h)
			}
			want := 1
			if c.moved {
				want = 0
				row := account_hosted_get(root, id)
				if row == nil || account_data(row)["handle"] != "rootling" {
					t.Errorf("THE POINT: the account moved onto another name went with the release: %v", row)
				}
			} else if account_hosted_get(root, id) != nil {
				t.Error("CONTROL: the account removed meanwhile is still there")
			}
			if n := tellings(); n != want {
				t.Errorf("THE POINT: the account's network was told %d times it is gone, want %d", n, want)
			}
		})
	}
}
