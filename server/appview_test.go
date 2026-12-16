// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// An appview_fake stands in for Bluesky's index: it takes a request only with
// a token signed by the account's signing key, naming it and the method, and
// keeps what it was asked.
type appview_fake struct {
	server   *httptest.Server
	lock     sync.Mutex
	key      string // the signing key's did:key the token must verify against
	did      string
	calls    []map[string]any
	refused  int
	labelers []string
	outage   int // the status every method answers with a gateway's error page
}

func create_appview_fake(t *testing.T) *appview_fake {
	t.Helper()
	f := &appview_fake{}
	mux := http.NewServeMux()
	mux.HandleFunc("/xrpc/", func(w http.ResponseWriter, r *http.Request) {
		if answer_outage(w, &f.lock, &f.outage) {
			return
		}
		method := strings.TrimPrefix(r.URL.Path, "/xrpc/")
		f.lock.Lock()
		defer f.lock.Unlock()
		if err := f.verify(r, method); err != nil {
			f.refused++
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(map[string]any{"error": "AuthMissing", "message": err.Error()})
			return
		}
		f.labelers = strings.Split(r.Header.Get("Atproto-Accept-Labelers"), ", ")
		var body map[string]any
		if r.Body != nil {
			data, _ := io.ReadAll(r.Body)
			json.Unmarshal(data, &body)
		}
		f.calls = append(f.calls, map[string]any{"method": method, "query": r.URL.Query().Encode(), "body": body})
		w.Header().Set("Content-Type", "application/json")
		switch method {
		case "app.bsky.notification.listNotifications":
			json.NewEncoder(w).Encode(map[string]any{"cursor": "n2", "notifications": []any{
				map[string]any{"uri": "at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.feed.like/1", "cid": "bafy1", "reason": "like", "reasonSubject": "at://" + f.did + "/app.bsky.feed.post/p1", "author": map[string]any{"did": "did:plc:bobbobbobbobbobbobbobbob", "handle": "bob.example", "displayName": "Bob"}},
			}})
		case "app.bsky.feed.getTimeline":
			json.NewEncoder(w).Encode(map[string]any{"feed": []any{map[string]any{"post": map[string]any{"uri": "at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.feed.post/t1", "cid": "bafyt1", "author": map[string]any{"did": "did:plc:bobbobbobbobbobbobbobbob", "handle": "bob.example"}, "record": map[string]any{"text": "From the timeline", "createdAt": "2026-10-15T00:00:00Z"}, "labels": []any{map[string]any{"src": "did:plc:ar7c4by46qjdydhdevvrndac", "val": "spam"}}}}}})
		case "app.bsky.feed.getFeed":
			json.NewEncoder(w).Encode(map[string]any{"feed": []any{map[string]any{"post": map[string]any{"uri": "at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.feed.post/g1", "cid": "bafyg1", "author": map[string]any{"did": "did:plc:bobbobbobbobbobbobbobbob", "handle": "bob.example"}, "record": map[string]any{"text": "From a custom feed", "createdAt": "2026-10-15T00:00:00Z"}}}}})
		case "app.bsky.graph.muteActor", "app.bsky.graph.unmuteActor":
			w.WriteHeader(http.StatusOK)
		case "app.bsky.unspecced.getPage":
			// A service that answers a document in place of its data.
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write([]byte("<script>document.cookie</script>"))
		default:
			w.WriteHeader(http.StatusNotImplemented)
			json.NewEncoder(w).Encode(map[string]any{"error": "MethodNotImplemented"})
		}
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// verify checks the request's token: three parts, ES256, signed by the key,
// issued by the account, for the index and the method, not expired.
func (f *appview_fake) verify(r *http.Request, method string) error {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	parts := strings.Split(token, ".")
	if token == "" || len(parts) != 3 {
		return fmt.Errorf("no token")
	}
	var header struct{ Alg, Typ string }
	data, _ := base64.RawURLEncoding.DecodeString(parts[0])
	json.Unmarshal(data, &header)
	if header.Alg != "ES256" {
		return fmt.Errorf("alg %q", header.Alg)
	}
	var claims struct {
		Iss, Aud, Lxm, Jti string
		Exp, Iat           int64
	}
	data, _ = base64.RawURLEncoding.DecodeString(parts[1])
	json.Unmarshal(data, &claims)
	if claims.Iss != f.did || claims.Aud != bluesky_appview_did || claims.Lxm != method || claims.Exp <= now() || claims.Jti == "" {
		return fmt.Errorf("claims %+v", claims)
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return fmt.Errorf("signature not base64url")
	}
	public, err := atcrypto.ParsePublicDIDKey(f.key)
	if err != nil {
		return err
	}
	if err := public.HashAndVerify([]byte(parts[0]+"."+parts[1]), signature); err != nil {
		return fmt.Errorf("signature does not verify")
	}
	return nil
}

// create_appview_test_env makes alice's hosted Bluesky account with its
// identity and repository, the fake index in place of the real one, and bob
// as a person on Bluesky whose documents resolve.
func create_appview_test_env(t *testing.T) (*User, *appview_fake, *plc_fake) {
	t.Helper()
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	f := create_appview_fake(t)
	f.did = atproto_did(row)
	f.key = keypair_get(alice, "b1", key_signing).Public
	saved_appview, saved_fetch := bluesky_appview, resolve_fetch
	bluesky_appview = f.server.URL
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		switch {
		case strings.HasSuffix(address, "/did:plc:bobbobbobbobbobbobbobbob"):
			return []byte(`{"id":"did:plc:bobbobbobbobbobbobbobbob","alsoKnownAs":["at://bob.example"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`), nil
		case strings.HasPrefix(address, "https://pds.example/xrpc/com.atproto.repo.getRecord"):
			return []byte(`{"uri":"at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.actor.profile/self","cid":"bafyprofile","value":{"displayName":"Bob"}}`), nil
		case strings.HasSuffix(address, "bob.example/.well-known/atproto-did"):
			return []byte("did:plc:bobbobbobbobbobbobbobbob"), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	saved_lookup := bluesky_lookup
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return nil, fmt.Errorf("no DNS in tests") }
	t.Cleanup(func() { bluesky_appview, resolve_fetch, bluesky_lookup = saved_appview, saved_fetch, saved_lookup })
	return alice, f, plc
}

// TestAppviewForwarding: a hosted account's notifications, timeline and the
// index's methods go to the index with a token signed by its key, naming the
// labellers; a method that is not the index's is refused; the account's own
// posts come from its repository.
func TestAppviewForwarding(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	did := f.did

	saved := setting_effective("labelers")
	setting_set("labelers", "did:plc:ownerlabelownerlabelowne")
	t.Cleanup(func() { setting_set("labelers", saved) })
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("labelers"), sl.NewList([]sl.Value{sl.String("did:plc:mylabelermylabelermylabe")})}}); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("labelers"), sl.NewList([]sl.Value{sl.String("not-a-did")})}}); err == nil {
		t.Error("a labeller that is not an identifier was accepted")
	}

	value, err := api_account_notifications(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	page := sl_decode_map(value)
	items, _ := page["items"].([]any)
	if len(items) != 1 || page["cursor"] != "n2" {
		t.Errorf("notifications = %v", page)
	}
	if f.refused != 0 {
		t.Fatalf("the index refused %d requests", f.refused)
	}
	if want := []string{"did:plc:ar7c4by46qjdydhdevvrndac", "did:plc:ownerlabelownerlabelowne", "did:plc:mylabelermylabelermylabe"}; strings.Join(f.labelers, ",") != strings.Join(want, ",") {
		t.Errorf("labelers header = %v, want %v", f.labelers, want)
	}

	value, err = api_account_timeline(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if items, _ := sl_decode_map(value)["items"].([]any); len(items) != 1 {
		t.Errorf("timeline = %v", sl_decode_map(value))
	}

	value, err = api_account_request(thread, fn, sl.Tuple{sl.String("b1"), sl.String("GET"), sl.String("app.bsky.feed.getFeed")}, []sl.Tuple{{sl.String("query"), object_dict("feed", "at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.feed.generator/cool")}})
	if err != nil {
		t.Fatal(err)
	}
	answer := sl_decode_map(value)
	if answer["status"] != int64(200) {
		t.Errorf("request = %v", answer)
	}
	last := f.calls[len(f.calls)-1]
	if last["method"] != "app.bsky.feed.getFeed" || !strings.Contains(last["query"].(string), "feed=at%3A%2F%2Fdid%3Aplc%3Abob") {
		t.Errorf("forwarded call = %v", last)
	}
	if _, err := api_account_request(thread, fn, sl.Tuple{sl.String("b1"), sl.String("GET"), sl.String("com.atproto.repo.getRecord")}, nil); err == nil || !strings.Contains(err.Error(), "not forwarded") {
		t.Errorf("a repository method was forwarded: %v", err)
	}

	// The account's own posts: from its repository, in the index's shape.
	r := repository_get(alice, "b1")
	if _, _, err := repository_write(context.Background(), r, "app.bsky.feed.post", "own1", map[string]any{"$type": "app.bsky.feed.post", "text": "Mine", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	value, err = api_account_posts(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	posts, _ := sl_decode_map(value)["items"].([]any)
	if len(posts) != 1 {
		t.Fatalf("posts = %v", posts)
	}
	post, _ := posts[0].(map[string]any)["post"].(map[string]any)
	if post["uri"] != "at://"+did+"/app.bsky.feed.post/own1" || post["record"].(map[string]any)["text"] != "Mine" {
		t.Errorf("post = %v", post)
	}
	calls := len(f.calls)
	api_account_posts(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if len(f.calls) != calls {
		t.Error("reading the account's own posts asked the index")
	}
}

// TestAppviewOutage: while Bluesky's index answers with its gateway's error
// page, a hosted account's notifications and timeline are None rather than an
// error that ends the scheduled poll reading them; once it is back they
// return.
func TestAppviewOutage(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	reads := map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){
		"timeline":      api_account_timeline,
		"notifications": api_account_notifications,
	}

	f.lock.Lock()
	f.outage = http.StatusGatewayTimeout
	f.lock.Unlock()
	for name, read := range reads {
		if value, err := read(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil || value != sl.None {
			t.Errorf("THE POINT: %s while the index is down = %v, %v; want None", name, value, err)
		}
	}

	f.lock.Lock()
	f.outage = 0
	f.lock.Unlock()
	for name, read := range reads {
		value, err := read(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		if err != nil {
			t.Fatalf("%s after the outage: %v", name, err)
		}
		if items, _ := sl_decode_map(value)["items"].([]any); len(items) != 1 {
			t.Errorf("%s after the outage = %v", name, sl_decode_map(value))
		}
	}
}

// TestAppviewToken: a token for another service names it and the method and
// is signed by the account's key, lasting until the time given; a tampered
// token does not verify; a token for no method names none, not an empty one.
func TestAppviewToken(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	row := account_hosted_get(alice, "b1")
	expires := now() + 1234
	token, err := atproto_token(alice, row, bluesky_appview_did, "app.bsky.feed.getTimeline", expires)
	if err != nil {
		t.Fatal(err)
	}
	if exp, _ := xrpc_claims(t, token)["exp"].(float64); int64(exp) != expires {
		t.Errorf("exp = %v, want %d", exp, expires)
	}
	bare, err := atproto_token(alice, row, bluesky_appview_did, "", now()+60)
	if err != nil {
		t.Fatal(err)
	}
	if _, named := xrpc_claims(t, bare)["lxm"]; named {
		t.Errorf("THE POINT: a token for no method names one: %v", xrpc_claims(t, bare))
	}
	request := httptest.NewRequest("GET", "https://api.example/xrpc/app.bsky.feed.getTimeline", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	if err := f.verify(request, "app.bsky.feed.getTimeline"); err != nil {
		t.Errorf("token does not verify: %v", err)
	}
	if err := f.verify(request, "app.bsky.feed.getFeed"); err == nil {
		t.Error("a token for one method passed for another")
	}
	parts := strings.Split(token, ".")
	request.Header.Set("Authorization", "Bearer "+parts[0]+"."+parts[1]+"."+strings.Repeat("A", len(parts[2])))
	if err := f.verify(request, "app.bsky.feed.getTimeline"); err == nil {
		t.Error("a tampered token verified")
	}
}

// TestAtprotoGraph: following a person on Bluesky writes a follow record and
// the following row at once; following again writes nothing more;
// unfollowing deletes both. A block is a record on each account; lifting it
// deletes the record; a mute goes to the index as the account.
func TestAtprotoGraph(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	records := func(collection string) int {
		items, _ := repository_records(alice, "b1", collection, 100, "", false)
		return len(items)
	}

	value, err := api_account_follow(thread, fn, sl.Tuple{sl.String("b1"), sl.String("bob.example")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer := sl_decode_map(value)
	if answer["id"] != "did:plc:bobbobbobbobbobbobbobbob" || answer["accepted"] != true || answer["locked"] != false {
		t.Errorf("follow = %v", answer)
	}
	if records("app.bsky.graph.follow") != 1 {
		t.Fatalf("%d follow records, want 1", records("app.bsky.graph.follow"))
	}
	row, _ := db.row("select activity, accepted from following where account='b1' and actor='did:plc:bobbobbobbobbobbobbobbob'")
	if row == nil || !strings.HasPrefix(row_string(row, "activity"), "at://"+f.did+"/app.bsky.graph.follow/") || row_int(row, "accepted") == 0 {
		t.Errorf("following row = %v", row)
	}
	event := atproto_commit_event(t)
	if len(event.Ops) != 1 || !strings.HasPrefix(event.Ops[0].Path, "app.bsky.graph.follow/") {
		t.Errorf("follow commit ops = %+v", event.Ops)
	}
	if _, err := api_account_follow(thread, fn, sl.Tuple{sl.String("b1"), sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if records("app.bsky.graph.follow") != 1 {
		t.Errorf("following again made %d records", records("app.bsky.graph.follow"))
	}
	following, err := api_account_following(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if list, _ := sl_decode(following).([]any); len(list) != 1 {
		t.Errorf("following list = %v", sl_decode(following))
	}

	if _, err := api_account_unfollow(thread, fn, sl.Tuple{sl.String("b1"), sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if records("app.bsky.graph.follow") != 0 {
		t.Errorf("%d follow records after unfollowing", records("app.bsky.graph.follow"))
	}
	if found, _ := db.exists("select 1 from following where account='b1'"); found {
		t.Error("the following row stayed")
	}
	event = atproto_commit_event(t)
	if len(event.Ops) != 1 || event.Ops[0].Action != "delete" {
		t.Errorf("unfollow commit ops = %+v", event.Ops)
	}

	// Blocks.
	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if records("app.bsky.graph.block") != 1 {
		t.Fatalf("%d block records, want 1", records("app.bsky.graph.block"))
	}
	if !actor_blocked(alice, "did:plc:bobbobbobbobbobbobbobbob") {
		t.Error("bob is not blocked")
	}
	if _, err := api_account_block_remove(thread, fn, sl.Tuple{sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if records("app.bsky.graph.block") != 0 || actor_blocked(alice, "did:plc:bobbobbobbobbobbobbobbob") {
		t.Error("the block stayed")
	}

	// Mutes go to the index.
	calls := len(f.calls)
	if _, err := api_account_mute_add(thread, fn, sl.Tuple{sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != calls+1 || f.calls[calls]["method"] != "app.bsky.graph.muteActor" || f.calls[calls]["body"].(map[string]any)["actor"] != "did:plc:bobbobbobbobbobbobbobbob" {
		t.Errorf("mute calls = %v", f.calls[calls:])
	}
	if !actor_muted(alice, "did:plc:bobbobbobbobbobbobbobbob") {
		t.Error("bob is not muted here")
	}
	if _, err := api_account_mute_remove(thread, fn, sl.Tuple{sl.String("did:plc:bobbobbobbobbobbobbobbob")}, nil); err != nil {
		t.Fatal(err)
	}
	if last := f.calls[len(f.calls)-1]; last["method"] != "app.bsky.graph.unmuteActor" {
		t.Errorf("unmute call = %v", last)
	}
}

// TestAtprotoTakedown: the owner takes an account down: its repository is not
// served, its status says so, the stream tells the relays; restoring undoes
// each; the handle registry shows the account and its status.
func TestAtprotoTakedown(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	root := user_by_uid("u-root")
	app := create_external_app("app3")
	permission_grant(root, app.id, "settings/write")
	permission_grant(root, app.id, "server/read")
	thread := create_test_thread(root, app)
	thread.SetLocal("context", context.Background())
	fn := sl.NewBuiltin("test", nil)

	if _, err := api_server_account_takedown(thread, fn, sl.Tuple{sl.String(f.did)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, status := atproto_json(t, "/xrpc/com.atproto.sync.getRepoStatus?did="+f.did); status["active"] != false || status["status"] != "takendown" {
		t.Errorf("status = %v", status)
	}
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+f.did); w.Code != 400 || answer["error"] != "RepoTakendown" {
		t.Errorf("getRepo of a taken-down account: %d %v", w.Code, answer)
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.repo.listRecords?repo="+f.did+"&collection=app.bsky.feed.post"); w.Code != 400 {
		t.Errorf("listRecords of a taken-down account: %d", w.Code)
	}
	all := stream_events(t, 0)
	final := all[len(all)-1].RepoAccount
	if final == nil || final.Active || final.Status == nil || *final.Status != "takendown" {
		t.Errorf("last event = %+v", all[len(all)-1])
	}
	registry, err := api_handle_registry(thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range sl_decode(registry).([]any) {
		handle, _ := item.(map[string]any)
		for _, account := range handle["accounts"].([]any) {
			entry, _ := account.(map[string]any)
			if entry["did"] == f.did {
				found = true
				if entry["status"] != "takendown" || entry["network"] != "bluesky" {
					t.Errorf("registry entry = %v", entry)
				}
			}
		}
	}
	if !found {
		t.Error("the registry does not list the account")
	}

	if _, err := api_server_account_takedown(thread, fn, sl.Tuple{sl.String(f.did)}, []sl.Tuple{{sl.String("down"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if _, status := atproto_json(t, "/xrpc/com.atproto.sync.getRepoStatus?did="+f.did); status["active"] != true {
		t.Errorf("status after restoring = %v", status)
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+f.did); w.Code != 200 {
		t.Errorf("getRepo after restoring: %d", w.Code)
	}
	all = stream_events(t, 0)
	if restored := all[len(all)-1].RepoAccount; restored == nil || !restored.Active {
		t.Errorf("last event after restoring = %+v", all[len(all)-1])
	}
	if _, err := api_server_account_takedown(thread, fn, sl.Tuple{sl.String("did:plc:nobody")}, nil); err == nil {
		t.Error("an unknown identity was taken down")
	}
	alice_thread := atproto_thread(alice)
	if _, err := api_server_account_takedown(alice_thread, fn, sl.Tuple{sl.String(f.did)}, nil); err == nil {
		t.Error("a user without settings/write took an account down")
	}
}

// TestAtprotoGenerator: a generator record published by an app makes this
// server a feed generator: its did:web document, the feeds it describes, and
// a skeleton the app fills from the record's feed.
func TestAtprotoGenerator(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"$type": "app.bsky.feed.generator", "did": "did:web:example.com", "displayName": "Alice's picks", "createdAt": "2026-10-15T00:00:00Z"})}, nil)
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := sl_decode_map(value)["id"].(string)
	if !strings.HasPrefix(uri, "at://"+f.did+"/app.bsky.feed.generator/") {
		t.Fatalf("generator id = %q", uri)
	}
	// A record naming no service is given this server, at the host the
	// account is reached at.
	value, err = api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"$type": "app.bsky.feed.generator", "displayName": "Unnamed service"})}, nil)
	if err != nil {
		t.Fatal(err)
	}
	unnamed := sl_decode_map(value)["id"].(string)
	items, _ := repository_records(alice, "b1", "app.bsky.feed.generator", 100, "", false)
	filled := false
	for _, item := range items {
		record, _ := item["value"].(map[string]any)
		if record["displayName"] == "Unnamed service" {
			filled = record["did"] == "did:web:example.com"
		}
	}
	if !filled {
		t.Errorf("THE POINT: a generator record naming no service was not given this server at the account's host: %v", items)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("b1"), sl.String(unnamed)}, nil); err != nil {
		t.Fatal(err)
	}

	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function != "atproto/skeleton" || args["feed"] != uri || args["account"] != "b1" {
			t.Errorf("call %s %v", function, args)
		}
		if args["cursor"] == "more" {
			return map[string]any{"posts": []any{"at://" + f.did + "/app.bsky.feed.post/p3"}}, nil
		}
		return map[string]any{"posts": []any{"at://" + f.did + "/app.bsky.feed.post/p1", "at://" + f.did + "/app.bsky.feed.post/p2"}, "cursor": "more"}, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"feeds": {id: "feeds", internal: &AppVersion{Services: []string{"feeds"}, Functions: map[string]AppFunction{"atproto/skeleton": {}}}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})

	_, document := atproto_json(t, "/.well-known/did.json")
	services, _ := document["service"].([]any)
	if document["id"] != "did:web:example.com" || len(services) != 1 || services[0].(map[string]any)["type"] != "BskyFeedGenerator" || services[0].(map[string]any)["serviceEndpoint"] != "https://example.com" {
		t.Errorf("did document = %v", document)
	}
	_, described := atproto_json(t, "/xrpc/app.bsky.feed.describeFeedGenerator")
	if feeds, _ := described["feeds"].([]any); len(feeds) != 1 || feeds[0].(map[string]any)["uri"] != uri || described["did"] != "did:web:example.com" {
		t.Errorf("describeFeedGenerator = %v", described)
	}
	w, skeleton := atproto_json(t, "/xrpc/app.bsky.feed.getFeedSkeleton?feed="+uri)
	page, _ := skeleton["feed"].([]any)
	if w.Code != 200 || len(page) != 2 || page[0].(map[string]any)["post"] != "at://"+f.did+"/app.bsky.feed.post/p1" || skeleton["cursor"] != "more" {
		t.Errorf("skeleton = %d %v", w.Code, skeleton)
	}
	if _, more := atproto_json(t, "/xrpc/app.bsky.feed.getFeedSkeleton?feed="+uri+"&cursor=more"); len(more["feed"].([]any)) != 1 || more["cursor"] != nil {
		t.Errorf("second page = %v", more)
	}
	if w, answer := atproto_json(t, "/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://"+f.did+"/app.bsky.feed.generator/nothing"); w.Code != 400 || answer["error"] != "UnknownFeed" {
		t.Errorf("unknown feed: %d %v", w.Code, answer)
	}

	// Through another domain the server answers, the account's feeds are
	// neither described nor served: its feed is as unknown as one never made.
	var elsewhere map[string]any
	json.Unmarshal(atproto_request(t, "other.example", "/xrpc/app.bsky.feed.describeFeedGenerator").Body.Bytes(), &elsewhere)
	if feeds, ok := elsewhere["feeds"].([]any); !ok || len(feeds) != 0 {
		t.Errorf("THE POINT: describeFeedGenerator through another domain = %v", elsewhere)
	}
	there := atproto_request(t, "other.example", "/xrpc/app.bsky.feed.getFeedSkeleton?feed="+url.QueryEscape(uri))
	never := atproto_request(t, "other.example", "/xrpc/app.bsky.feed.getFeedSkeleton?feed="+url.QueryEscape("at://"+f.did+"/app.bsky.feed.generator/nothing"))
	if there.Code != 400 || there.Body.String() != never.Body.String() {
		t.Errorf("THE POINT: a feed's skeleton through another domain = %d %s, one never made = %s", there.Code, there.Body.String(), never.Body.String())
	}
	// The identities read for a host are those of its domains' accounts
	// alone, and one describeFeedGenerator lists a bounded number of records.
	for _, c := range []struct {
		domain string
		listed bool
	}{{"example.com", true}, {"other.example", false}} {
		found := false
		for _, did := range atproto_identities_here([]any{c.domain}, "") {
			found = found || did == f.did
		}
		if found != c.listed {
			t.Errorf("THE POINT: the identities read for %s name the account: %v, want %v", c.domain, found, c.listed)
		}
	}
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"$type": "app.bsky.feed.generator", "did": "did:web:example.com", "displayName": "More picks", "createdAt": "2026-10-15T00:00:00Z"})}, nil); err != nil {
		t.Fatal(err)
	}
	saved_maximum := atproto_generators_maximum
	atproto_generators_maximum = 1
	t.Cleanup(func() { atproto_generators_maximum = saved_maximum })
	if _, described := atproto_json(t, "/xrpc/app.bsky.feed.describeFeedGenerator"); len(described["feeds"].([]any)) != 1 {
		t.Errorf("THE POINT: describeFeedGenerator past its bound = %v", described)
	}
}

// TestAtprotoGeneratorsRenamed: a generator record made while every record
// named this server's service at one domain it shared, any of its domains but
// the account's own, is renamed to the host its account is reached at, under
// its own key, once, waiting for the relay's budget behind what people write
// themselves; one naming another service, one naming the service on a domain
// registered here but not served, and the records of an account deactivated
// as it stands under the writer, are left as they are.
func TestAtprotoGeneratorsRenamed(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('hub.example', 1, 1, 1), ('unserved.example', 0, 1, 1)")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	made := map[string]string{}
	for _, service := range []string{"did:web:hub.example", "did:web:feeds.elsewhere", "did:web:unserved.example"} {
		value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"$type": "app.bsky.feed.generator", "did": service, "displayName": service, "createdAt": "2026-10-15T00:00:00Z"})}, nil)
		if err != nil {
			t.Fatal(err)
		}
		made[service] = sl_decode_map(value)["id"].(string)
	}
	services := func() map[string]string {
		out := map[string]string{}
		items, _ := repository_records(alice, "b1", "app.bsky.feed.generator", 100, "", false)
		for _, item := range items {
			record, _ := item["value"].(map[string]any)
			out["at://"+f.did+"/app.bsky.feed.generator/"+row_string(item, "rkey")], _ = record["did"].(string)
		}
		return out
	}
	if named := services(); len(named) != 3 || named[made["did:web:hub.example"]] != "did:web:hub.example" {
		t.Fatalf("CONTROL: the records name %v", named)
	}

	user := db_user_brief(alice, "user")
	if err := user.account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	atproto_generators_rename(context.Background(), alice, "b1", map[string]bool{"did:web:hub.example": true}, "did:web:example.com")
	if named := services(); named[made["did:web:hub.example"]] != "did:web:hub.example" {
		t.Errorf("THE POINT: a deactivated account's record was renamed: %v", named)
	}
	if err := user.account_data_set("b1", map[string]any{"deactivated": false}); err != nil {
		t.Fatal(err)
	}

	// The relay's budget spent but for a person's own write.
	used, _ := atproto_budget_used("example.com")
	saved_hour := atproto_budget_hour
	atproto_budget_hour = used + 1
	t.Cleanup(func() { atproto_budget_hour = saved_hour })
	atproto_generators_repair(context.Background())
	// One renaming: the record on the domain not served is not renamed.
	if row, _ := db_user_brief(alice, "networks").row("select count(*) as n, coalesce(sum(sourced), 0) as sourced from waiting where account='b1'"); row_int(row, "n") != 1 || row_int(row, "sourced") != 1 {
		t.Errorf("THE POINT: with the budget spent but for people's own writes, %d renamings wait, %d of them behind those", row_int(row, "n"), row_int(row, "sourced"))
	}
	named := services()
	if named[made["did:web:hub.example"]] != "did:web:example.com" {
		t.Errorf("THE POINT: the record naming another of the server's domains names %q under its key, want did:web:example.com", named[made["did:web:hub.example"]])
	}
	if named[made["did:web:feeds.elsewhere"]] != "did:web:feeds.elsewhere" || len(named) != 3 {
		t.Errorf("the record naming another service, or the records, changed: %v", named)
	}
	if named[made["did:web:unserved.example"]] != "did:web:unserved.example" {
		t.Errorf("THE POINT: the record naming the service on a domain registered but not served was renamed: %v", named)
	}
	// Again, nothing is written.
	head := repository_get(alice, "b1").head
	atproto_generators_repair(context.Background())
	if repository_get(alice, "b1").head != head {
		t.Error("CONTROL: renamed again, a record was written")
	}
}

// TestAtprotoGeneratorsRenamedOnce: the server-wide renaming is made at a
// start until one pass renames every active account whole, and not after; an
// account restored to active is renamed as it is restored.
func TestAtprotoGeneratorsRenamedOnce(t *testing.T) {
	alice, _, _ := create_appview_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('hub.example', 1, 1, 1)")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	create := func() string {
		value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"$type": "app.bsky.feed.generator", "did": "did:web:hub.example", "displayName": "Hub", "createdAt": "2026-10-15T00:00:00Z"})}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _, rkey, _ := bluesky_uri(sl_decode_map(value)["id"].(string))
		return rkey
	}
	names := func(rkey string) string {
		_, value := repository_record(alice, "b1", "app.bsky.feed.generator", rkey)
		named, _ := value["did"].(string)
		return named
	}
	saved := setting_get(atproto_generators_setting, "")
	t.Cleanup(func() { setting_set(atproto_generators_setting, saved) })

	first := create()
	setting_set(atproto_generators_setting, "1")
	atproto_generators_once(context.Background())
	if named := names(first); named != "did:web:hub.example" {
		t.Errorf("THE POINT: with the pass marked done, a start renamed the record to %q", named)
	}
	setting_set(atproto_generators_setting, "")
	atproto_generators_once(context.Background())
	if named := names(first); named != "did:web:example.com" {
		t.Errorf("THE POINT: the pass at a start left the record naming %q", named)
	}
	if setting_get(atproto_generators_setting, "") == "" {
		t.Error("THE POINT: a pass that renamed every account whole was not marked done")
	}

	// Restored from a takedown, an account is renamed as it is restored.
	second := create()
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	atproto_takedown(alice, account_hosted_get(alice, "b1"), false)
	if named := names(second); named != "did:web:example.com" {
		t.Errorf("THE POINT: an account restored to active kept a record naming %q", named)
	}
}

// TestAtprotoSubject: a client signing in to a hosted Bluesky account is told
// the account's identifier as the subject of its tokens, which is how an AT
// Protocol client, and Mochi's own sign-in provider, knows the account.
func TestAtprotoSubject(t *testing.T) {
	alice, f, _ := create_appview_test_env(t)
	db_open("db/users.db").exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	db_open("db/sessions.db").exec("create table if not exists accesses (hash text primary key not null, user text not null, used integer not null default 0)")
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "https://example.com/oauth/token", nil)
	signin_issue(c, &signin_client{ID: "https://app.example/client-metadata.json", Name: "Skies", Network: "bluesky", Method: "none"}, alice, "b1", bluesky_scope, "jkt1", "")
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	if w.Code != 200 || answer["sub"] != f.did || answer["token_type"] != "DPoP" {
		t.Errorf("token answer = %d %v", w.Code, answer)
	}
}

// TestAtprotoRelayStatus: the relay's answer for a host is kept for a few
// minutes for the Status page, read by many requests at once; each has its
// own copy, so one changing what it was given changes no other's. The page is
// given one entry for each host with an active Bluesky account, asked of the
// relay by that host, and no domain stands in for a host with none.
func TestAtprotoRelayStatus(t *testing.T) {
	create_appview_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('quiet.example', 1, 1, 1)")
	var asked atomic.Int64
	var lock sync.Mutex
	hosts := map[string]int{}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getHostStatus" {
			return
		}
		asked.Add(1)
		lock.Lock()
		hosts[r.URL.Query().Get("hostname")]++
		lock.Unlock()
		answer(w, 200, map[string]any{"status": "active", "accountCount": 3, "accountLimit": 10, "seq": 7})
	}))
	t.Cleanup(relay.Close)
	saved := bluesky_relay
	bluesky_relay = relay.URL
	atproto_relay_cache.Clear()
	t.Cleanup(func() {
		bluesky_relay = saved
		atproto_relay_cache.Clear()
	})

	var wait sync.WaitGroup
	answers := make([]map[string]any, 8)
	for i := range answers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			answers[i] = atproto_relay_status(context.Background(), "example.com")
		}()
	}
	wait.Wait()
	for i, a := range answers {
		if a["status"] != "active" || a["accounts"] != int64(3) || a["host"] != "example.com" {
			t.Errorf("answer %d = %v", i, a)
		}
	}
	before := asked.Load()
	given := atproto_relay_status(context.Background(), "example.com")
	given["status"] = "changed by a caller"
	if again := atproto_relay_status(context.Background(), "example.com"); again["status"] != "active" {
		t.Errorf("THE POINT: a caller's change reached the kept answer: %v", again)
	}
	if asked.Load() != before {
		t.Errorf("the kept answer was not used: the relay was asked %d more times", asked.Load()-before)
	}

	relays := atproto_relays(context.Background())
	if len(relays) != 1 || relays[0]["host"] != "example.com" || relays[0]["status"] != "active" {
		t.Errorf("THE POINT: the relays for the hosts with accounts = %v, want example.com's alone", relays)
	}
	lock.Lock()
	defer lock.Unlock()
	for host := range hosts {
		if host != "example.com" {
			t.Errorf("THE POINT: the relay was asked about %q, a host with no account", host)
		}
	}
}

// TestAtprotoRelayHostsAskedAtOnce: the Status page asks the relay about its
// hosts at once, so a slow relay costs it one wait, not one a host, and gives
// them back in the hosts' order; a look whose caller went keeps nothing, so
// the next view asks again, while one the relay was too slow for is kept as
// unknown.
func TestAtprotoRelayHostsAskedAtOnce(t *testing.T) {
	create_appview_test_env(t)
	var lock sync.Mutex
	asking, most := 0, 0
	all := make(chan struct{})
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		asking++
		most = max(most, asking)
		if asking == 3 {
			close(all)
		}
		lock.Unlock()
		// Held until all three are asking, or a second has passed.
		select {
		case <-all:
		case <-time.After(time.Second):
		case <-r.Context().Done():
		}
		lock.Lock()
		asking--
		lock.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status": "active", "accountCount": 1, "accountLimit": 10, "seq": 1}`))
	}))
	t.Cleanup(relay.Close)
	saved := bluesky_relay
	bluesky_relay = relay.URL
	atproto_relay_cache.Clear()
	t.Cleanup(func() {
		bluesky_relay = saved
		atproto_relay_cache.Clear()
	})

	relays := atproto_relay_statuses(context.Background(), []string{"a.example", "b.example", "c.example"})
	lock.Lock()
	defer lock.Unlock()
	if most != 3 {
		t.Errorf("THE POINT: the relay was asked about %d hosts at once, want all 3", most)
	}
	if len(relays) != 3 || relays[0]["host"] != "a.example" || relays[1]["host"] != "b.example" || relays[2]["host"] != "c.example" || relays[0]["status"] != "active" {
		t.Errorf("the hosts' standing came back as %v, want a, b and c in order, active", relays)
	}

	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if answer := atproto_relay_status(gone, "gone.example"); answer["status"] != "unknown" {
		t.Errorf("CONTROL: a look whose caller had gone answered %v", answer)
	}
	if _, kept := atproto_relay_cache.Load("gone.example"); kept {
		t.Error("THE POINT: a look whose caller went was kept, standing for five minutes as the relay's answer")
	}
	slow, done := context.WithTimeoutCause(context.Background(), time.Millisecond, atproto_relay_slow)
	defer done()
	<-slow.Done()
	atproto_relay_status(slow, "slow.example")
	if _, kept := atproto_relay_cache.Load("slow.example"); !kept {
		t.Error("CONTROL: a look the relay was too slow for was not kept")
	}
}
