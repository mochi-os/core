// Mochi server: a suspended account's entities, on every route that serves
// them
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// owner_suspended_env holds an active owner's feed, served by an app whose
// public view answers the feed it was routed to, on its own path and on a
// domain routed to the feed. Returns the router and the feed.
func owner_suspended_env(t *testing.T) (*gin.Engine, *Entity) {
	t.Helper()
	create_web_test_env(t)
	request_starlark()
	users := db_open("db/users.db")
	users.exec("drop table if exists users")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	users.exec("insert into users (uid, username) values ('feed-owner', 'owner@example.com')")
	users.exec("drop table if exists entities")
	users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	person, feed := test_entity_id('p'), test_entity_id('f')
	users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'feed-owner', 'person', 'Owner')", person, fingerprint(person))
	users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'feed-owner', 'feed', 'News')", feed, fingerprint(feed))

	base := t.TempDir()
	star := filepath.Join(base, "feeds.star")
	if err := os.WriteFile(star, []byte("def action_view(a):\n    return {\"feed\": a.input(\"feed\")}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{Version: "1.0", base: base, Execute: []string{star}, Paths: []string{"suspendtest"}, Classes: []string{"feed"},
		Actions: map[string]AppAction{":feed/-/view": {Function: "action_view", Public: true, Read: true}}}
	version.Architecture.Engine = "starlark"
	app := &App{id: "suspendtest", internal: version}
	version.app = app

	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{app.id: app}
	apps_lock.Unlock()
	resolution_invalidate()
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
		apps_bootstrap_ready.Store(ready)
	})

	if _, err := domain_register("news.example"); err != nil {
		t.Fatal(err)
	}
	domain_update("news.example", map[string]any{"verified": 1})
	if _, err := route_create("news.example", "/", "entity", feed, "", "", 0); err != nil {
		t.Fatal(err)
	}

	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(domains_middleware())
	router.NoRoute(web_path)
	e := entity_by_any(feed)
	if e == nil {
		t.Fatal("the feed did not load")
	}
	return router, e
}

// owner_suspended_get runs an anonymous request through the router and
// reports its status and body.
func owner_suspended_get(router *gin.Engine, host string, path string) (int, string) {
	request := httptest.NewRequest("GET", path, nil)
	request.Host = host
	request.Header.Set("Accept", "application/json")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String()
}

// Once an account is suspended, or is closing within its grace period, its
// entities are not found: by the app's path, directly, on a domain routed to
// them, and to an inbound P2P message. Reactivation, or a cancelled closure,
// serves them again. A closing owner can still sign in, since that is how the
// closure is cancelled.
func TestSuspendedOwnersEntitiesAreNotFound(t *testing.T) {
	load_core_labels()
	router, feed := owner_suspended_env(t)
	routes := []struct{ name, host, path string }{
		{"app path", "localhost", "/suspendtest/" + feed.Fingerprint + "/-/view"},
		{"direct", "localhost", "/" + feed.Fingerprint + "/-/view"},
		{"domain", "news.example", "/-/view"},
	}
	served := func(when string) {
		for _, route := range routes {
			code, body := owner_suspended_get(router, route.host, route.path)
			if code != http.StatusOK || !strings.Contains(body, feed.ID) {
				t.Errorf("%s, %s: %d %.200s, want the feed's view", when, route.name, code, body)
			}
		}
		if _, user, reason := target_resolve(feed.ID); reason != "" || user == nil || user.UID != "feed-owner" {
			t.Errorf("%s: an inbound message to the feed did not resolve its owner", when)
		}
	}

	served("active")

	users := db_open("db/users.db")
	for _, state := range []struct{ name, update string }{
		{"suspended", "update users set suspended=1 where uid='feed-owner'"},
		{"closing", "update users set status='closing' where uid='feed-owner'"},
	} {
		users.exec(state.update)
		for _, route := range routes {
			code, body := owner_suspended_get(router, route.host, route.path)
			if code != http.StatusNotFound || strings.Contains(body, feed.ID) {
				t.Errorf("THE POINT: %s, %s: %d %.200s, want 404", state.name, route.name, code, body)
			}
		}
		if _, _, reason := target_resolve(feed.ID); reason != fail_unknown_user {
			t.Errorf("THE POINT: an inbound message to a %s account's feed resolved its owner", state.name)
		}

		users.exec("update users set status='active', suspended=0 where uid='feed-owner'")
		served("back from " + state.name)
	}

	users.exec("update users set status='closing' where uid='feed-owner'")
	if u := user_by_uid("feed-owner"); u == nil {
		t.Error("a closing owner no longer resolves for sign-in, so the closure cannot be cancelled")
	}
}
