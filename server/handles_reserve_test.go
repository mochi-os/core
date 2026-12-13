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
