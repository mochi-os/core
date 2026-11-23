// Mochi server: API unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	sl "go.starlark.net/starlark"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
)

// Test that URL response size is limited
func TestURLResponseSizeLimit(t *testing.T) {
	// Serves from httptest on 127.0.0.1; url_request blocks non-public
	// destinations by default.
	allow_private_for_test(t)
	// Create a test server that returns more than the limit
	oversized := make([]byte, url_response_size_maximum+1000)
	for i := range oversized {
		oversized[i] = 'X'
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(oversized)
	}))
	defer server.Close()

	// Make the request
	resp, err := url_request(context.Background(), "GET", server.URL, nil, nil, nil)
	if err != nil {
		t.Fatalf("url_request failed: %v", err)
	}
	defer resp.Body.Close()

	// Read with limit (simulating what api_url_request does)
	data, err := io.ReadAll(io.LimitReader(resp.Body, url_response_size_maximum))
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}

	// Verify we got exactly the limit, not the full oversized response
	if len(data) != int(url_response_size_maximum) {
		t.Errorf("Expected %d bytes, got %d", url_response_size_maximum, len(data))
	}

	t.Logf("Response size limit worked: got %d bytes (limit: %d)", len(data), url_response_size_maximum)
}

// url_test_get calls mochi.url.get as an app would and answers the dict.
func url_test_get(t *testing.T, thread *sl.Thread, address string, kwargs ...sl.Tuple) map[string]any {
	t.Helper()
	fn := sl.NewBuiltin("mochi.url.get", api_url_request)
	result, err := api_url_request(thread, fn, sl.Tuple{sl.String(address)}, kwargs)
	if err != nil {
		t.Fatalf("mochi.url.get(%s): %v", address, err)
	}
	return sl_decode(result).(map[string]any)
}

// A redirect to a host no grant covers is refused, and the answer names the
// host, so the app can ask for it; once granted the redirect is followed.
func TestAPIURLRequestNamesARefusedRedirect(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)
	allow_private_for_test(t)
	user := create_permission_test_user(t, "u1")
	app := create_external_app("test-app")
	thread := create_test_thread(user, app)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("BEGIN:VCALENDAR"))
	}))
	defer target.Close()
	address, _ := url.Parse(target.URL)
	start := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+address.Port()+"/feed.ics", http.StatusFound)
	}))
	defer start.Close()
	permission_grant(user, app.id, "url:127.0.0.1")

	out := url_test_get(t, thread, start.URL+"/feed")
	if out["status"] != int64(0) || out["redirect"] != "localhost" {
		t.Fatalf("THE POINT: a refused redirect = %v, want status 0 naming localhost", out)
	}
	permission_grant(user, app.id, "url:localhost")
	out = url_test_get(t, thread, start.URL+"/feed")
	if out["status"] != int64(200) || out["body"] != "BEGIN:VCALENDAR" || out["redirect"] != nil {
		t.Fatalf("after the grant = %v, want the redirected body", out)
	}
	// A request that fails for another reason names no host.
	target.Close()
	if out := url_test_get(t, thread, target.URL+"/gone"); out["status"] != int64(0) || out["redirect"] != nil {
		t.Errorf("a failed request = %v, want status 0 alone", out)
	}
}

// maximum= bounds the body an app takes: one past it is not handed over in
// part but answered as too large; one within it whole. A maximum that is no
// positive integer is the app's error.
func TestAPIURLRequestMaximum(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)
	allow_private_for_test(t)
	user := create_permission_test_user(t, "u1")
	app := create_external_app("test-app")
	thread := create_test_thread(user, app)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("0123456789"))
	}))
	defer server.Close()
	permission_grant(user, app.id, "url:127.0.0.1")

	maximum := func(n int) sl.Tuple { return sl.Tuple{sl.String("maximum"), sl.MakeInt(n)} }
	if out := url_test_get(t, thread, server.URL, maximum(9)); out["status"] != int64(413) || out["large"] != true || out["body"] != "" {
		t.Errorf("THE POINT: a body one past the maximum = %v, want 413 and large", out)
	}
	if out := url_test_get(t, thread, server.URL, maximum(10)); out["status"] != int64(200) || out["body"] != "0123456789" || out["large"] != nil {
		t.Errorf("a body at the maximum = %v, want it whole", out)
	}
	if out := url_test_get(t, thread, server.URL); out["status"] != int64(200) || out["body"] != "0123456789" {
		t.Errorf("no maximum = %v", out)
	}
	fn := sl.NewBuiltin("mochi.url.get", api_url_request)
	for _, bad := range []sl.Value{sl.MakeInt(0), sl.MakeInt(-5), sl.String("10")} {
		if _, err := api_url_request(thread, fn, sl.Tuple{sl.String(server.URL)}, []sl.Tuple{{sl.String("maximum"), bad}}); err == nil {
			t.Errorf("maximum=%v was accepted", bad)
		}
	}
}

// A replay answered from the idempotency cache is held to the maximum as a
// fetched body is.
func TestAPIURLRequestMaximumBoundsAReplay(t *testing.T) {
	create_test_routing_env(t)
	owner := &User{UID: "u-owner", Username: "owner@example.com"}
	test_account(owner.UID)
	app := create_external_app("public-app")
	apps[app.id] = app
	t.Cleanup(func() { delete(apps, app.id) })
	db := db_user(owner, "user")
	db.permissions_setup()
	db.permissions_upsert(app.id, "url", "cache.invalid", 1)
	db.close()
	url_idempotency_store(owner, app, "replay-1", 200, map[string]string{}, []byte(`{"cached":true}`))
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("app", app)
	thread.SetLocal("owner", owner)
	replay := func(maximum int) map[string]any {
		t.Helper()
		fn := sl.NewBuiltin("mochi.url.post", api_url_request)
		result, err := api_url_request(thread, fn, sl.Tuple{sl.String("https://cache.invalid/v1/x")},
			[]sl.Tuple{{sl.String("idempotency_key"), sl.String("replay-1")}, {sl.String("maximum"), sl.MakeInt(maximum)}})
		if err != nil {
			t.Fatalf("api_url_request: %v", err)
		}
		return sl_decode(result).(map[string]any)
	}
	if out := replay(5); out["status"] != int64(413) || out["large"] != true {
		t.Errorf("a cached body past the maximum = %v, want 413 and large", out)
	}
	if out := replay(100); out["status"] != int64(200) || out["body"] != `{"cached":true}` {
		t.Errorf("a cached body within the maximum = %v", out)
	}
}

// Mochi server: api_server_network unit tests
// Application Interface Exception - see license.txt and license-exception.md.
//
// Broadcasts (target='pubsub') count under "queued" and messages with an
// unknown recipient host (empty target) under "unresolved"; neither has a
// target peer.
func TestApiServerNetworkQueueCounts(t *testing.T) {
	tmp := t.TempDir()
	orig := data_dir
	data_dir = tmp
	defer func() { data_dir = orig; os.RemoveAll(tmp) }()

	q := db_open("db/queue.db")
	q.exec("create table if not exists queue ( id text primary key, type text not null default 'direct', target text not null, from_entity text not null, to_entity text not null, service text not null, event text not null, from_app text not null default '', from_services text not null default '', content blob not null default '', data blob not null default '', file text not null default '', expires integer not null default 0, status text not null default 'pending', attempts integer not null default 0, next_retry integer not null, last_error text not null default '', created integer not null, priority integer not null default 20, claimed integer not null default 0 )")
	// One broadcast, two unresolved-target direct rows, one direct row with a
	// known target. unresolved must count only the two empty-target directs;
	// queued must count only the broadcast; the resolved direct counts as
	// neither (it would appear in the per-peer peers() rollup instead).
	q.exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created) values ('b1','broadcast','pubsub','e','t','s','ev',0,0)")
	q.exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created) values ('u1','direct','','e','t1','s','ev',0,0)")
	q.exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created) values ('u2','direct','','e','t2','s','ev',0,0)")
	q.exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created) values ('d1','direct','12D3KooWPeer','e','t3','s','ev',0,0)")

	// mochi.server.network is behind server/read, so drive it the way an app
	// does: a thread carrying a granted app rather than a bare nil.
	os.MkdirAll(data_dir+"/users/u1", 0755)
	user := &User{UID: "u1", Username: "user1@example.com", Role: "administrator"}
	app := create_external_app("status")
	udb := db_user(user, "user")
	udb.permissions_setup()
	udb.permissions_upsert(app.id, "server/read", "", 1)

	result, err := api_server_network(create_test_thread(user, app),
		sl.NewBuiltin("mochi.server.network", nil), nil, nil)
	if err != nil {
		t.Fatalf("api_server_network: %v", err)
	}
	m := sl_decode_map(result)
	if got, _ := m["unresolved"].(int64); got != 2 {
		t.Errorf("unresolved = %v, want 2", m["unresolved"])
	}
	if got, _ := m["queued"].(int64); got != 1 {
		t.Errorf("queued = %v, want 1", m["queued"])
	}
}
