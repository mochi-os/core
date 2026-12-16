// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"os"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// TestEntitySignNeedsAPermission. Owning the entity is satisfied by every app
// in the user's session, so without a grant any installed app could mint an
// ed25519 signature under the account's identity key.
func TestEntitySignNeedsAPermission(t *testing.T) {
	create_test_routing_env(t)

	user := &User{UID: "u1", Username: "user1@example.com"}
	signer := create_external_app("signer")
	apps[signer.id] = signer
	thread := create_test_thread(user, signer)
	fn := sl.NewBuiltin("mochi.entity.sign", nil)

	_, err := api_entity_sign(thread, fn, sl.Tuple{sl.String(strings.Repeat("1", 44)), sl.String("payload")}, nil)
	if err == nil {
		t.Fatal("an app with no grant was allowed to sign")
	}
	var denied *PermissionError
	if !errors.As(err, &denied) {
		t.Fatalf("refusal is %T (%v), want a *PermissionError", err, err)
	}
	if denied.Permission != "entity/sign" {
		t.Errorf("refused on %q, want entity/sign", denied.Permission)
	}

	// The gate must run before the arguments are read, so an app cannot learn
	// whether an entity exists by watching which error it gets.
	_, err = api_entity_sign(thread, fn, sl.Tuple{sl.String("not-an-entity")}, nil)
	if !errors.As(err, &denied) {
		t.Errorf("a malformed call reported %v rather than the permission refusal, so the gate runs after argument parsing", err)
	}
}

// TestEntitySignIsRestricted. A consent dialog cannot grant a restricted
// permission, which is the point: signing as the user is not something an app
// should be able to ask for at a moment of its choosing. Wikis and Words
// therefore have to arrive holding it, and their apps_default entries are the
// only way they can.
func TestEntitySignIsRestricted(t *testing.T) {
	if !permission_restricted("entity/sign") {
		t.Error("entity/sign is not restricted, so any app can obtain it from a consent dialog")
	}
	if permission_administrator("entity/sign") {
		t.Error("entity/sign is administrator-only; wikis signs comments for ordinary users")
	}

	signers := map[string]string{
		"Wikis": "its comment signing is dead",
		// games.star signs a relayed snapshot only where the app holds the
		// permission, and a replica takes a signed one only from the player
		// it names: without it a words game of three or four lets one player
		// write another's resignation.
		"Words": "THE POINT: its relayed snapshots go unsigned",
	}
	for name, loss := range signers {
		found := false
		for _, app := range apps_default {
			if app.Name != name {
				continue
			}
			for _, g := range app.Permissions {
				if g.Permission == "entity/sign" {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("%s has no entity/sign default grant; with the permission restricted %s and the user cannot re-grant it", name, loss)
		}
	}
}

// TestEntitySignHasALabelEverywhere. The permission is offered to the user by
// name in the Apps permissions tab, so an untranslated key shows English there.
// Regional catalogues that inherit from a present parent are skipped: the
// parent carries the key and language_fallbacks resolves through it.
func TestEntitySignHasALabelEverywhere(t *testing.T) {
	files, err := os.ReadDir("labels")
	if err != nil {
		t.Fatalf("read labels: %v", err)
	}
	checked := 0
	for _, f := range files {
		locale := strings.TrimSuffix(f.Name(), ".conf")
		if !strings.HasSuffix(f.Name(), ".conf") || label_inherits(locale) {
			continue
		}
		body, err := os.ReadFile("labels/" + f.Name())
		if err != nil {
			t.Fatalf("read %s: %v", f.Name(), err)
		}
		checked++
		found := false
		for _, line := range strings.Split(string(body), "\n") {
			if value, ok := strings.CutPrefix(line, "permissions.entity.sign = "); ok && strings.TrimSpace(value) != "" {
				found = true
			}
		}
		if !found {
			t.Errorf("%s has no permissions.entity.sign label", locale)
		}
	}
	if checked < 90 {
		t.Errorf("only %d locales checked; the labels directory is not being read", checked)
	}
}
