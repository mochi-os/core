// Mochi server: reservations made at once
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"sync"
	"testing"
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
