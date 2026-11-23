// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests that a public asset route asks the app's own requirements of a caller
// who is signed in: it is public so a page's embedded bytes reach it with the
// URL's token, not so anyone signed in reaches an app that refuses them.

package main

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// asset_require_app gives the bearer fixture's app a require.function answering
// allowed, and Starlark for its avatar and open actions.
func asset_require_app(t *testing.T, allowed bool) (*App, string) {
	t.Helper()
	app, user, session := web_bearer_env(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
		starlark_default_timeout = 90 * time.Second
	}
	answer := "False"
	if allowed {
		answer = "True"
	}
	star := filepath.Join(t.TempDir(), "app.star")
	source := "def app_allowed():\n    return " + answer + "\n\ndef action_avatar(a):\n    a.print(\"avatar\")\n\ndef action_open(a):\n    a.print(\"open\")\n"
	if err := os.WriteFile(star, []byte(source), 0644); err != nil {
		t.Fatal(err)
	}
	av := app.active(user)
	av.Execute = []string{star}
	av.Architecture.Engine = "starlark"
	av.Require.Function = "app_allowed"
	resolution_invalidate()
	t.Cleanup(resolution_invalidate)
	return app, session
}

// TestPublicAssetRouteAsksTheAppOfASignedInCaller: the staff console's person
// images are public so its pages' <img> reach them; a signed-in user the app
// refuses is refused there too, while an anonymous fetch is left to the action.
func TestPublicAssetRouteAsksTheAppOfASignedInCaller(t *testing.T) {
	app, session := asset_require_app(t, false)

	status, body := web_bearer_action(t, app, session, "", "GET", "-/avatar")
	if status != http.StatusForbidden || !strings.Contains(body, "access_denied") {
		t.Errorf("THE POINT: a signed-in caller the app refuses = %d %s, want 403 access_denied", status, body)
	}
	if status, body := web_bearer_action(t, app, "", "", "GET", "-/avatar"); status != http.StatusOK || body != "avatar" {
		t.Errorf("an anonymous caller = %d %q, want the action's own answer", status, body)
	}
	// A public route that serves no asset answers anonymous callers by
	// design, signed in or not, and is not asked.
	if status, body := web_bearer_action(t, app, session, "", "GET", "-/open"); status != http.StatusOK || body != "open" {
		t.Errorf("a signed-in caller of a public non-asset route = %d %q, want the action's answer", status, body)
	}
}

// TestPublicAssetRouteServesASignedInCallerTheAppAdmits: the app's yes lets
// the request through to the action.
func TestPublicAssetRouteServesASignedInCallerTheAppAdmits(t *testing.T) {
	app, session := asset_require_app(t, true)
	if status, body := web_bearer_action(t, app, session, "", "GET", "-/avatar"); status != http.StatusOK || body != "avatar" {
		t.Errorf("a signed-in caller the app admits = %d %q, want the action's answer", status, body)
	}
}
