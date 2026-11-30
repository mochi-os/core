// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/events"
	"github.com/gin-gonic/gin"
	"github.com/ipld/go-car"
	sl "go.starlark.net/starlark"
	"nhooyr.io/websocket"
)

// A plc_fake stands in for the identity directory: it keeps each identity's
// log and takes an operation only when its signature checks against a
// rotation key of the operation before it (or its own, for the first), its
// prev names the last operation, and a first operation's hash is the
// identifier it is posted under - so a mistake in plc.go is refused here as
// the directory would refuse it.
type plc_fake struct {
	server  *httptest.Server
	lock    sync.Mutex
	logs    map[string][]map[string]any
	refused int
	// down refuses every operation, as a directory that cannot be reached
	// or is failing does.
	down bool
	// unreadable answers every read with a failure too.
	unreadable bool
	// lossy takes an operation and answers that it failed, as a directory
	// whose answer is lost does.
	lossy bool
	// blind is lossy, and unreadable from the operation it takes on.
	blind bool
	// deaf answers an operation that it failed without taking it, and is
	// unreadable from then on.
	deaf bool
	// garbled answers a read of the last operation with a log that cannot
	// be read.
	garbled bool
	// reads counts the reads of a last operation.
	reads int
}

func create_plc_fake(t *testing.T) *plc_fake {
	t.Helper()
	f := &plc_fake{logs: map[string][]map[string]any{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		did := parts[0]
		f.lock.Lock()
		defer f.lock.Unlock()
		log := f.logs[did]
		switch {
		case f.unreadable || r.Method == "POST" && len(parts) == 1 && f.down:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case r.Method == "POST" && len(parts) == 1 && f.deaf:
			f.unreadable = true
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case r.Method == "POST" && len(parts) == 1:
			var op map[string]any
			if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
				http.Error(w, "not json", http.StatusBadRequest)
				return
			}
			if err := f.accept(did, log, op); err != nil {
				f.refused++
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.logs[did] = append(log, op)
			if f.blind {
				f.unreadable = true
			}
			if f.lossy || f.blind {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case r.Method == "GET" && len(parts) == 3 && parts[1] == "log" && parts[2] == "last" && f.garbled:
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("not a log"))
		case r.Method == "GET" && len(parts) == 3 && parts[1] == "log" && parts[2] == "last":
			f.reads++
			if len(log) == 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(log[len(log)-1])
		case r.Method == "GET" && len(parts) == 1:
			if len(log) == 0 {
				http.NotFound(w, r)
				return
			}
			last := log[len(log)-1]
			w.Header().Set("Content-Type", "application/did+ld+json")
			json.NewEncoder(w).Encode(map[string]any{"id": did, "alsoKnownAs": last["alsoKnownAs"]})
		default:
			http.NotFound(w, r)
		}
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	plc_lock.Lock()
	plc_cache = map[string]plc_entry{}
	plc_lock.Unlock()
	return f
}

// set changes how the directory answers.
func (f *plc_fake) set(change func(f *plc_fake)) {
	f.lock.Lock()
	defer f.lock.Unlock()
	change(f)
}

// accept checks an operation as the directory does.
func (f *plc_fake) accept(did string, log []map[string]any, op map[string]any) error {
	encoded, _ := op["sig"].(string)
	signature, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(signature) != 64 {
		return fmt.Errorf("signature is not raw base64url")
	}
	unsigned := map[string]any{}
	for key, value := range op {
		if key != "sig" {
			unsigned[key] = value
		}
	}
	data, err := atdata.MarshalCBOR(unsigned)
	if err != nil {
		return err
	}
	signer := op
	if len(log) > 0 {
		signer = log[len(log)-1]
	}
	verified := false
	for _, key := range object_strings(signer["rotationKeys"]) {
		public, err := atcrypto.ParsePublicDIDKey(key)
		if err == nil && public.HashAndVerify(data, signature) == nil {
			verified = true
		}
	}
	if !verified {
		return fmt.Errorf("signature does not check against a rotation key")
	}
	if len(log) == 0 {
		if op["prev"] != nil {
			return fmt.Errorf("a first operation names a prev")
		}
		derived, err := plc_did(op)
		if err != nil || derived != did {
			return fmt.Errorf("did %s is not the hash of the operation (%s)", did, derived)
		}
		return nil
	}
	last, err := plc_cid(log[len(log)-1])
	if err != nil {
		return err
	}
	if previous, _ := op["prev"].(string); previous != last {
		return fmt.Errorf("prev %q is not the last operation %s", previous, last)
	}
	return nil
}

// last is the last operation of an identity, or nil.
func (f *plc_fake) last(did string) map[string]any {
	f.lock.Lock()
	defer f.lock.Unlock()
	log := f.logs[did]
	if len(log) == 0 {
		return nil
	}
	return log[len(log)-1]
}

// create_atproto_test_env makes alice with her hosted Bluesky account b1 on
// alice.example.com, keys and handle, the fake directory in place of the
// real one, and a name resolver under which every host reaches the server.
func create_atproto_test_env(t *testing.T) (*User, *plc_fake) {
	t.Helper()
	alice := create_delivery_test_env(t)
	if _, err := handle_reserve(alice, "", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if err := keypairs_create(alice, "b1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	actor_register(alice, "b1", "bluesky", "example.com", "alice")
	gin.SetMode(gin.TestMode)
	plc := create_plc_fake(t)
	// A relay asked to crawl answers here rather than at the network's.
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(relay.Close)
	saved_plc, saved_lookup, saved_hour, saved_day, saved_relay := bluesky_plc, atproto_lookup, atproto_budget_hour, atproto_budget_day, bluesky_relay
	bluesky_plc, bluesky_relay = plc.server.URL, relay.URL
	atproto_lookup = func(ctx context.Context, host string) ([]string, error) { return []string{"203.0.113.7"}, nil }
	atproto_budget_hour, atproto_budget_day = 1500, 10000
	networks_database().exec("delete from firehose")
	networks_database().exec("delete from identities")
	// Trees kept by another test's writers, under the same user and account,
	// are not this test's.
	repository_trees_lock.Lock()
	repository_trees = map[string]*repository_tree{}
	repository_trees_lock.Unlock()
	// A repair a subscription scheduled is not left to run in another test,
	// against whatever relay it then names.
	atproto_repair_cancel()
	t.Cleanup(func() {
		atproto_repair_cancel()
		bluesky_plc, atproto_lookup, atproto_budget_hour, atproto_budget_day, bluesky_relay = saved_plc, saved_lookup, saved_hour, saved_day, saved_relay
	})
	// Registered last, so it runs first: a crawl the test started finishes
	// against its relay and its data, before either goes.
	t.Cleanup(atproto_crawls.Wait)
	return alice, plc
}

// atproto_repair_cancel stops a scheduled repair.
func atproto_repair_cancel() {
	atproto_repair_lock.Lock()
	defer atproto_repair_lock.Unlock()
	if atproto_repair_timer != nil {
		atproto_repair_timer.Stop()
		atproto_repair_timer = nil
	}
}

// atproto_request drives the engine with one request and returns the
// recorder.
func atproto_request(t *testing.T, host string, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "https://"+host+path, nil)
	c.Request.Host = host
	if !atproto_route(c) {
		t.Fatal("atproto_route did not answer")
	}
	return w
}

// atproto_json fetches a path and decodes the JSON answer.
func atproto_json(t *testing.T, path string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	w := atproto_request(t, "example.com", path)
	var document map[string]any
	json.Unmarshal(w.Body.Bytes(), &document)
	return w, document
}

// stream_events decodes every frame on the stream after a sequence.
func stream_events(t *testing.T, after int64) []*events.XRPCStreamEvent {
	t.Helper()
	var out []*events.XRPCStreamEvent
	for _, row := range stream_after(after, 100) {
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(repository_bytes(row["body"]))); err != nil {
			t.Fatalf("frame %d: %v", row_int(row, "sequence"), err)
		}
		out = append(out, &event)
	}
	return out
}

// atproto_commit_event is the last commit on the stream, verified as a relay
// verifies it: the archive loads, the records named are in it, and where the
// previous root is given the tree inverts to it.
func atproto_commit_event(t *testing.T) *comatproto.SyncSubscribeRepos_Commit {
	t.Helper()
	all := stream_events(t, 0)
	if len(all) == 0 || all[len(all)-1].RepoCommit == nil {
		t.Fatal("the last event is not a commit")
	}
	commit := all[len(all)-1].RepoCommit
	if _, err := atrepo.VerifyCommitMessage(context.Background(), commit); err != nil {
		t.Fatalf("commit event does not verify: %v", err)
	}
	return commit
}

// atproto_thread is a Starlark thread of an app allowed to act as b1.
func atproto_thread(alice *User) *sl.Thread {
	app := create_external_app("app2")
	permission_grant(alice, app.id, "account:b1")
	permission_grant(alice, app.id, "accounts/write")
	permission_grant(alice, app.id, "accounts/read")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	return thread
}

// TestAtprotoAccount: switching Bluesky on registers the identity from the
// account's keys, handle and server, makes the repository with the profile in
// it, announces the identity, the account and the commit on the stream, and
// answers the repository interface and the handle's identifier; the archive
// a relay reads loads and its commit checks against the signing key.
func TestAtprotoAccount(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	created := time.Now().UnixMilli()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	if !strings.HasPrefix(did, "did:plc:") || len(did) != 32 {
		t.Fatalf("did = %q", did)
	}
	if row_string(row, "identifier") != "alice.example.com" {
		t.Errorf("identifier = %q", row_string(row, "identifier"))
	}

	// The first operation: the server's rotation key, the signing key, the
	// handle and the server.
	genesis := plc.last(did)
	if genesis == nil {
		t.Fatal("no operation reached the directory")
	}
	rotation, signing := keypair_get(alice, "b1", key_rotation), keypair_get(alice, "b1", key_signing)
	if keys := object_strings(genesis["rotationKeys"]); len(keys) != 1 || keys[0] != rotation.Public {
		t.Errorf("rotationKeys = %v", genesis["rotationKeys"])
	}
	if methods, _ := genesis["verificationMethods"].(map[string]any); methods["atproto"] != signing.Public {
		t.Errorf("verificationMethods = %v", genesis["verificationMethods"])
	}
	if aliases := object_strings(genesis["alsoKnownAs"]); len(aliases) != 1 || aliases[0] != "at://alice.example.com" {
		t.Errorf("alsoKnownAs = %v", genesis["alsoKnownAs"])
	}
	services, _ := genesis["services"].(map[string]any)
	pds, _ := services["atproto_pds"].(map[string]any)
	if pds["endpoint"] != "https://example.com" || pds["type"] != "AtprotoPersonalDataServer" {
		t.Errorf("services = %v", genesis["services"])
	}

	// The identity is findable with no user, and the repository holds the
	// profile.
	user, _, r := atproto_identity(did)
	if user == nil || r == nil || r.head == "" {
		t.Fatalf("identity %s: user %v repository %v", did, user, r)
	}
	if id, value := repository_record(alice, "b1", "app.bsky.actor.profile", "self"); id == "" || value["displayName"] != "Alice" {
		t.Errorf("profile = %s %v", id, value)
	}

	// The stream: identity, account, commit.
	all := stream_events(t, 0)
	if len(all) != 3 || all[0].RepoIdentity == nil || all[1].RepoAccount == nil || all[2].RepoCommit == nil {
		t.Fatalf("stream = %d events", len(all))
	}
	if all[0].RepoIdentity.Did != did || all[0].RepoIdentity.Handle == nil || *all[0].RepoIdentity.Handle != "alice.example.com" || all[0].RepoIdentity.Seq < created {
		t.Errorf("identity event = %+v", all[0].RepoIdentity)
	}
	if !all[1].RepoAccount.Active || all[1].RepoAccount.Seq <= all[0].RepoIdentity.Seq {
		t.Errorf("account event = %+v", all[1].RepoAccount)
	}

	first := atproto_commit_event(t)
	if first.Repo != did || first.Rev != r.rev || first.Commit.String() != r.head || first.PrevData != nil || first.Since != nil || len(first.Ops) != 1 || first.Ops[0].Path != "app.bsky.actor.profile/self" {
		t.Errorf("commit event = %+v", first)
	}

	// The archive a relay reads back.
	w := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getRepo?did="+did)
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/vnd.ipld.car" {
		t.Fatalf("getRepo: %d %s", w.Code, w.Header().Get("Content-Type"))
	}
	commit, repository, err := atrepo.LoadRepoFromCAR(ctx, bytes.NewReader(w.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	public, err := atcrypto.ParsePublicDIDKey(signing.Public)
	if err != nil {
		t.Fatal(err)
	}
	if err := commit.VerifySignature(public); err != nil {
		t.Errorf("commit signature: %v", err)
	}
	if commit.DID != did || commit.Rev != r.rev {
		t.Errorf("commit = %+v", commit)
	}
	if _, _, err := repository.GetRecordBytes(ctx, syntax.NSID("app.bsky.actor.profile"), syntax.RecordKey("self")); err != nil {
		t.Errorf("profile not in the archive: %v", err)
	}

	// The interface.
	if w := atproto_request(t, "alice.example.com", "/.well-known/atproto-did"); w.Code != 200 || w.Body.String() != did {
		t.Errorf("well-known: %d %q", w.Code, w.Body.String())
	}
	if w := atproto_request(t, "nobody.example.com", "/.well-known/atproto-did"); w.Code != 404 {
		t.Errorf("well-known for an unknown handle: %d", w.Code)
	}
	if _, answer := atproto_json(t, "/xrpc/com.atproto.identity.resolveHandle?handle=alice.example.com"); answer["did"] != did {
		t.Errorf("resolveHandle = %v", answer)
	}
	if _, answer := atproto_json(t, "/xrpc/com.atproto.server.describeServer"); answer["did"] != "did:web:example.com" {
		t.Errorf("describeServer = %v", answer)
	}
	if _, answer := atproto_json(t, "/xrpc/com.atproto.sync.getLatestCommit?did="+did); answer["cid"] != r.head || answer["rev"] != r.rev {
		t.Errorf("getLatestCommit = %v", answer)
	}
	if _, answer := atproto_json(t, "/xrpc/com.atproto.sync.getRepoStatus?did="+did); answer["active"] != true || answer["rev"] != r.rev {
		t.Errorf("getRepoStatus = %v", answer)
	}
	_, repos := atproto_json(t, "/xrpc/com.atproto.sync.listRepos")
	if list, _ := repos["repos"].([]any); len(list) != 1 || list[0].(map[string]any)["did"] != did {
		t.Errorf("listRepos = %v", repos)
	}
	_, record := atproto_json(t, "/xrpc/com.atproto.repo.getRecord?repo=alice.example.com&collection=app.bsky.actor.profile&rkey=self")
	if value, _ := record["value"].(map[string]any); value["displayName"] != "Alice" || record["uri"] != "at://"+did+"/app.bsky.actor.profile/self" {
		t.Errorf("getRecord = %v", record)
	}
	_, described := atproto_json(t, "/xrpc/com.atproto.repo.describeRepo?repo="+did)
	if collections, _ := described["collections"].([]any); len(collections) != 1 || collections[0] != "app.bsky.actor.profile" || described["handle"] != "alice.example.com" {
		t.Errorf("describeRepo = %v", described)
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did=did:plc:nobody"); w.Code != 404 {
		t.Errorf("getRepo of an unknown identity: %d", w.Code)
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.nothing.here"); w.Code != 501 {
		t.Errorf("an unknown method: %d", w.Code)
	}
}

// TestAtprotoPublish: an app publishes a record through the account API,
// once per key; the commit event carries the record and inverts to the
// previous root; an update and a deletion follow with their previous values;
// a blob uploaded is served back.
func TestAtprotoPublish(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	before := repository_get(alice, "b1")

	value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), object_dict("text", "Hello Bluesky")}, []sl.Tuple{{sl.String("key"), sl.String("post-1")}})
	if err != nil {
		t.Fatal(err)
	}
	result := sl_decode_map(value)
	uri, _ := result["id"].(string)
	if !strings.HasPrefix(uri, "at://"+did+"/app.bsky.feed.post/") {
		t.Fatalf("id = %q", uri)
	}
	if page, _ := result["url"].(string); !strings.HasPrefix(page, "https://bsky.app/profile/"+did+"/post/") {
		t.Errorf("url = %q", result["url"])
	}
	if data, _ := result["data"].(map[string]any); data["committed"] != true {
		t.Errorf("data = %v", result["data"])
	}
	again, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), object_dict("text", "Hello again")}, []sl.Tuple{{sl.String("key"), sl.String("post-1")}})
	if err != nil {
		t.Fatal(err)
	}
	if sl_decode_map(again)["id"] != uri {
		t.Error("the same key made a second post")
	}
	_, _, rkey, _ := bluesky_uri(uri)

	// The event inverts to the root before it.
	event := atproto_commit_event(t)
	if event.PrevData == nil || event.PrevData.String() != before.root || event.Since == nil || *event.Since != before.rev {
		t.Errorf("prevData = %v since = %v, want %s %s", event.PrevData, event.Since, before.root, before.rev)
	}
	if len(event.Ops) != 1 || event.Ops[0].Action != "create" || event.Ops[0].Path != "app.bsky.feed.post/"+rkey || event.Ops[0].Prev != nil {
		t.Errorf("ops = %+v", event.Ops[0])
	}
	_, record := atproto_json(t, "/xrpc/com.atproto.repo.getRecord?repo="+did+"&collection=app.bsky.feed.post&rkey="+rkey)
	if v, _ := record["value"].(map[string]any); v["text"] != "Hello Bluesky" || v["$type"] != "app.bsky.feed.post" || v["createdAt"] == nil {
		t.Errorf("record = %v", record)
	}

	// An update carries the previous value; the record changes.
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String("b1"), sl.String(uri), object_dict("text", "Edited")}, nil); err != nil {
		t.Fatal(err)
	}
	event = atproto_commit_event(t)
	if len(event.Ops) != 1 || event.Ops[0].Action != "update" || event.Ops[0].Prev == nil {
		t.Errorf("update ops = %+v", event.Ops[0])
	}
	if _, v := repository_record(alice, "b1", "app.bsky.feed.post", rkey); v["text"] != "Edited" || v["createdAt"] != record["value"].(map[string]any)["createdAt"] {
		t.Errorf("record after the update = %v, want it edited and its creation time kept", v)
	}
	_, listed := atproto_json(t, "/xrpc/com.atproto.repo.listRecords?repo="+did+"&collection=app.bsky.feed.post")
	if records, _ := listed["records"].([]any); len(records) != 1 {
		t.Errorf("listRecords = %v", listed)
	}
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String("b1"), sl.String("at://did:plc:other/app.bsky.feed.post/" + rkey), object_dict("text", "Not mine")}, nil); err == nil {
		t.Error("a record of another identity was updated")
	}

	// A deletion; the record is gone from the interface and the tree.
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("b1"), sl.String(uri)}, nil); err != nil {
		t.Fatal(err)
	}
	event = atproto_commit_event(t)
	if len(event.Ops) != 1 || event.Ops[0].Action != "delete" || event.Ops[0].Prev == nil || event.Ops[0].Cid != nil {
		t.Errorf("delete ops = %+v", event.Ops[0])
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.repo.getRecord?repo="+did+"&collection=app.bsky.feed.post&rkey="+rkey); w.Code != 400 {
		t.Errorf("a deleted record answered %d", w.Code)
	}
	archive := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getRepo?did="+did)
	_, repository, err := atrepo.LoadRepoFromCAR(ctx, bytes.NewReader(archive.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := repository.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(rkey)); err == nil {
		t.Error("the deleted record is still in the archive")
	}
	// Blocks nothing reaches are gone: the archive holds all that is kept.
	n, _ := db_user(alice, "networks").row("select count(*) as n from blocks where account='b1'")
	if row_int(n, "n") > 4 {
		t.Errorf("%d blocks kept for a repository of one record", row_int(n, "n"))
	}
	// Asked again under its key once deleted, the record is made anew: a
	// like taken back and given again.
	anew, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), object_dict("text", "Hello once more")}, []sl.Tuple{{sl.String("key"), sl.String("post-1")}})
	if err != nil {
		t.Fatal(err)
	}
	made, _ := sl_decode_map(anew)["id"].(string)
	if made == uri || !strings.HasPrefix(made, "at://"+did+"/app.bsky.feed.post/") {
		t.Fatalf("the key asked again after the deletion answered %q, want a new record", made)
	}
	if event := atproto_commit_event(t); len(event.Ops) != 1 || event.Ops[0].Action != "create" {
		t.Errorf("ops after asking again = %+v", event.Ops)
	}
	if _, _, again, _ := bluesky_uri(made); again != "" {
		if _, v := repository_record(alice, "b1", "app.bsky.feed.post", again); v["text"] != "Hello once more" {
			t.Errorf("record made anew = %v", v)
		}
	}

	// A blob.
	upload, err := api_account_upload(thread, fn, sl.Tuple{sl.String("b1"), sl.Bytes("\x89PNG\r\n\x1a\nimage"), sl.String("image/png")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob := sl_decode_map(upload)
	id, _ := blob["id"].(string)
	reference, _ := blob["data"].(map[string]any)
	if id == "" || reference["$type"] != "blob" || reference["mimeType"] != "image/png" {
		t.Fatalf("upload = %v", blob)
	}
	if w := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getBlob?did="+did+"&cid="+id); w.Code != 200 || w.Header().Get("Content-Type") != "image/png" || !strings.HasPrefix(w.Body.String(), "\x89PNG") {
		t.Errorf("getBlob: %d %s", w.Code, w.Header().Get("Content-Type"))
	}
	if _, blobs := atproto_json(t, "/xrpc/com.atproto.sync.listBlobs?did="+did); len(blobs["cids"].([]any)) != 1 {
		t.Errorf("listBlobs = %v", blobs)
	}
	posted, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), sl_encode(map[string]any{"text": "With a picture", "embed": map[string]any{"$type": "app.bsky.embed.images", "images": []any{map[string]any{"image": reference, "alt": "A picture"}}}})}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, v := repository_record(alice, "b1", "app.bsky.feed.post", strings.TrimPrefix(sl_decode_map(posted)["id"].(string), "at://"+did+"/app.bsky.feed.post/")); v == nil {
		t.Error("the post with the picture is not in the repository")
	}
	atproto_commit_event(t)
}

// TestAtprotoBudget: a sourced write waits once four fifths of the budget
// is spent while a person's own write still goes, and takes the waiting
// one with it; what waits is readable at once; the manager commits what
// waits when the budget frees.
func TestAtprotoBudget(t *testing.T) {
	// Numbered from the last given alone, as before the stream counted from
	// the time.
	saved_clock := stream_clock
	stream_clock = func() int64 { return 0 }
	t.Cleanup(func() { stream_clock = saved_clock })
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	r := repository_get(alice, "b1")
	db := db_user(alice, "networks")
	waiting := func() int64 {
		n, _ := db.row("select count(*) as n from waiting where account='b1'")
		return row_int(n, "n")
	}
	post := func(text string) map[string]any {
		return map[string]any{"$type": "app.bsky.feed.post", "text": text, "createdAt": time.Now().UTC().Format(time.RFC3339)}
	}
	if _, committed, err := repository_write(ctx, r, "app.bsky.feed.post", "0000", post("First"), false); err != nil || !committed {
		t.Fatalf("first write: committed %v, %v", committed, err)
	}
	// Four events so far; a limit of five leaves room for one own write
	// (under 5) and none for a sourced one (under 4).
	atproto_budget_hour = 5
	_, committed, err := repository_write(ctx, r, "app.bsky.feed.post", "aaaa", post("Sourced"), true)
	if err != nil || committed {
		t.Fatalf("sourced write: committed %v, %v", committed, err)
	}
	if waiting() != 1 {
		t.Fatalf("%d waiting, want 1", waiting())
	}
	if _, v := repository_record(alice, "b1", "app.bsky.feed.post", "aaaa"); v == nil || v["text"] != "Sourced" {
		t.Error("the waiting record is not readable")
	}
	if stream_last() != 4 {
		t.Errorf("stream advanced to %d for a waiting write", stream_last())
	}
	// The person's own write goes, and takes the waiting one with it.
	_, committed, err = repository_write(ctx, r, "app.bsky.feed.post", "bbbb", post("Own"), false)
	if err != nil || !committed {
		t.Fatalf("own write: committed %v, %v", committed, err)
	}
	if waiting() != 0 {
		t.Errorf("%d waiting after the own write, want 0", waiting())
	}
	event := atproto_commit_event(t)
	if len(event.Ops) != 2 {
		t.Errorf("ops = %d, want the waiting one and the own one", len(event.Ops))
	}
	// Five events: nothing more goes, own or sourced, until the budget frees.
	_, committed, _ = repository_write(ctx, r, "app.bsky.feed.post", "cccc", post("Later"), true)
	if committed {
		t.Error("a sourced write went over the budget")
	}
	if made := atproto_drain(ctx); made != 0 {
		t.Errorf("the manager made %d commits over the budget", made)
	}
	atproto_budget_hour = 1500
	if made := atproto_drain(ctx); made != 1 {
		t.Errorf("the manager made %d commits, want 1", made)
	}
	if waiting() != 0 {
		t.Errorf("%d waiting after the drain", waiting())
	}
	event = atproto_commit_event(t)
	if len(event.Ops) != 1 || event.Ops[0].Path != "app.bsky.feed.post/cccc" {
		t.Errorf("drained ops = %+v", event.Ops)
	}
	hour, day := atproto_budget_used()
	if hour != 6 || day != 6 {
		t.Errorf("budget used = %d %d, want 6 6", hour, day)
	}
}

// TestAtprotoSubscribeAfterQuiet: a relay resuming from the last event it was
// sent, after every event has aged out of the stream, is not told its cursor
// is ahead of it, and is sent the next event; a cursor past the last event
// given still is.
func TestAtprotoSubscribeAfterQuiet(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	given := stream_last()
	// Quiet past stream_age: the clean-up takes every event.
	age := stream_age
	stream_age = -60
	stream_cleanup()
	stream_age = age
	if row, _ := networks_database().row("select count(*) as n from firehose"); row_int(row, "n") != 0 {
		t.Fatalf("the stream still holds %d events", row_int(row, "n"))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"
	read := func(conn *websocket.Conn) *events.XRPCStreamEvent {
		t.Helper()
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return &event
	}

	resumed, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(given, 10), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close(websocket.StatusNormalClosure, "")
	r := repository_get(alice, "b1")
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "back", map[string]any{"$type": "app.bsky.feed.post", "text": "Back", "createdAt": "2026-11-22T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	// THE POINT: the next event, not FutureCursor.
	if event := read(resumed); event.RepoCommit == nil || event.RepoCommit.Seq <= given {
		t.Fatalf("resumed frame = %+v", event)
	}

	ahead, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(stream_last()+1000, 10), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ahead.Close(websocket.StatusNormalClosure, "")
	if event := read(ahead); event.Error == nil || event.Error.Error != "FutureCursor" {
		t.Fatalf("ahead frame = %+v", event)
	}
}

// TestAtprotoSubscribe: a subscription from a cursor replays the frames after
// it and then each new one as it happens; a cursor ahead of the stream is
// answered with an error frame.
func TestAtprotoSubscribe(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"

	read := func(conn *websocket.Conn) *events.XRPCStreamEvent {
		t.Helper()
		kind, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if kind != websocket.MessageBinary {
			t.Fatalf("frame is %v, not binary", kind)
		}
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return &event
	}

	conn, _, err := websocket.Dial(ctx, address+"?cursor=0", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	first := read(conn)
	if first.RepoIdentity == nil {
		t.Fatalf("first frame = %+v", first)
	}
	// Each event numbered past the one before, though not always the next
	// number: the numbers follow the time.
	seen := first.RepoIdentity.Seq
	second := read(conn)
	if second.RepoAccount == nil || second.RepoAccount.Seq <= seen {
		t.Fatalf("second frame = %+v", second)
	}
	seen = second.RepoAccount.Seq
	if event := read(conn); event.RepoCommit == nil || event.RepoCommit.Seq <= seen {
		t.Fatalf("third frame = %+v", event)
	} else {
		seen = event.RepoCommit.Seq
	}
	// A new commit arrives live.
	r := repository_get(alice, "b1")
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "live", map[string]any{"$type": "app.bsky.feed.post", "text": "Live", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	if event := read(conn); event.RepoCommit == nil || event.RepoCommit.Seq <= seen || len(event.RepoCommit.Ops) != 1 || event.RepoCommit.Ops[0].Path != "app.bsky.feed.post/live" {
		t.Fatalf("live frame = %+v", event)
	} else {
		seen = event.RepoCommit.Seq
	}

	// From the present: nothing replayed, the next commit comes.
	fresh, _, err := websocket.Dial(ctx, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close(websocket.StatusNormalClosure, "")
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "next", map[string]any{"$type": "app.bsky.feed.post", "text": "Next", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	if event := read(fresh); event.RepoCommit == nil || event.RepoCommit.Seq <= seen || event.RepoCommit.Ops[0].Path != "app.bsky.feed.post/next" {
		t.Fatalf("fresh frame = %+v", event)
	}

	// Ahead of the stream.
	ahead, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(stream_last()+1000, 10), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ahead.Close(websocket.StatusNormalClosure, "")
	if event := read(ahead); event.Error == nil || event.Error.Error != "FutureCursor" {
		t.Fatalf("ahead frame = %+v", event)
	}
	// A subscription open when the owner switches Bluesky off ends, the
	// commit after it not sent.
	setting_set("bluesky", "false")
	t.Cleanup(func() { setting_set("bluesky", "true") })
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "after", map[string]any{"$type": "app.bsky.feed.post", "text": "After", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	if kind, _, err := fresh.Read(ctx); err == nil {
		t.Errorf("THE POINT: a %v frame came on a subscription after Bluesky was switched off", kind)
	}
}

// TestAtprotoStreamRestored: a server restored from an older backup, its
// stream holding fewer events than it gave, numbers the next past every one
// it gave before, which a relay's cursor holds; the numbers never go below
// the time.
func TestAtprotoStreamRestored(t *testing.T) {
	create_atproto_test_env(t)
	saved := stream_clock
	t.Cleanup(func() { stream_clock = saved })
	clock := int64(1000)
	stream_clock = func() int64 { return clock }
	did := "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	if given := stream_append(did, "#identity", map[string]any{"did": did}); given != 1000 {
		t.Errorf("THE POINT: at the time 1000 the stream numbered an event %d", given)
	}
	if next := stream_append(did, "#identity", map[string]any{"did": did}); next != 1001 {
		t.Errorf("the next event in the same moment is %d, want 1001", next)
	}
	// Later, restored from a backup that held none of them.
	clock = 5000
	networks_database().exec("delete from firehose")
	networks_database().exec("update sqlite_sequence set seq=0 where name='firehose'")
	if restored := stream_append(did, "#identity", map[string]any{"did": did}); restored != 5000 {
		t.Errorf("THE POINT: restored, the stream numbers its next event %d, want 5000, past the 1001 it gave before", restored)
	}
	// A clock set back does not take the numbers back with it.
	clock = 10
	if next := stream_append(did, "#identity", map[string]any{"did": did}); next != 5001 {
		t.Errorf("with the clock set back, the next event is %d, want 5001", next)
	}
}

// TestAtprotoNotify: a commit asks the relay to crawl its domain, the first
// after a start at once and then at most every twenty minutes, so a relay
// that gave the server up as offline after a restart follows it again.
func TestAtprotoNotify(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	var lock sync.Mutex
	asked := []string{}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		lock.Lock()
		asked = append(asked, r.URL.Path+" "+string(body))
		lock.Unlock()
	}))
	t.Cleanup(relay.Close)
	saved := bluesky_relay
	bluesky_relay = relay.URL
	t.Cleanup(func() { bluesky_relay = saved })
	// Registered after the relay's restoring, so it runs before it: a crawl
	// the test started still reads the relay's address.
	t.Cleanup(atproto_crawls.Wait)
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		time.Sleep(200 * time.Millisecond)
		lock.Lock()
		defer lock.Unlock()
		return len(asked)
	}
	// A start: nothing asked yet this run.
	atproto_notified_lock.Lock()
	atproto_notified = map[string]time.Time{}
	atproto_notified_lock.Unlock()
	before := count()
	r := repository_get(alice, "b1")
	for _, key := range []string{"one", "two"} {
		if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", key, map[string]any{"$type": "app.bsky.feed.post", "text": key, "createdAt": "2026-10-24T00:00:00Z"}, false); err != nil {
			t.Fatal(err)
		}
	}
	if n := count() - before; n != 1 {
		t.Fatalf("THE POINT: two commits after a start asked the relay %d times, want once", n)
	}
	lock.Lock()
	last := asked[len(asked)-1]
	lock.Unlock()
	if !strings.HasPrefix(last, "/xrpc/com.atproto.sync.requestCrawl ") || !strings.Contains(last, `"hostname"`) {
		t.Errorf("the relay was asked %q", last)
	}
	// Twenty minutes on, the next commit asks again.
	atproto_notified_lock.Lock()
	for domain := range atproto_notified {
		atproto_notified[domain] = time.Now().Add(-atproto_notify_interval)
	}
	atproto_notified_lock.Unlock()
	before = count()
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "three", map[string]any{"$type": "app.bsky.feed.post", "text": "three", "createdAt": "2026-10-24T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	if n := count() - before; n != 1 {
		t.Errorf("THE POINT: a commit twenty minutes on asked the relay %d times, want once", n)
	}
}

// TestAtprotoKeys: a recovery key the user makes is listed above the server's
// own in the identity; a replaced signing key is named in the identity, signs
// a fresh commit and is announced; the account's row says whether a recovery
// key is kept.
func TestAtprotoKeys(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	if present := account_present(alice, row); present["recovery"] != false || present["did"] != did || present["url"] != "https://bsky.app/profile/"+did {
		t.Errorf("present = %v", present)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)

	made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	recovery := sl_decode_map(made)
	last := plc.last(did)
	keys := object_strings(last["rotationKeys"])
	if len(keys) != 2 || keys[0] != recovery["public"] || keys[1] != keypair_get(alice, "b1", key_rotation).Public {
		t.Errorf("rotationKeys after the recovery key = %v", keys)
	}
	if present := account_present(alice, account_hosted_get(alice, "b1")); present["recovery"] != true {
		t.Errorf("present after the recovery key = %v", present)
	}

	old := keypair_get(alice, "b1", key_signing).Public
	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	signing := keypair_get(alice, "b1", key_signing)
	if signing.Public == old {
		t.Fatal("the signing key did not change")
	}
	last = plc.last(did)
	if methods, _ := last["verificationMethods"].(map[string]any); methods["atproto"] != signing.Public {
		t.Errorf("verificationMethods after the replacement = %v", last["verificationMethods"])
	}
	if keys := object_strings(last["rotationKeys"]); len(keys) != 2 || keys[0] != recovery["public"] {
		t.Errorf("rotationKeys after the replacement = %v", keys)
	}
	all := stream_events(t, 0)
	if len(all) < 2 || all[len(all)-1].RepoIdentity == nil || all[len(all)-2].RepoCommit == nil {
		t.Fatalf("the replacement did not end with a commit and an identity event (%d events)", len(all))
	}
	commit, _, err := atrepo.LoadCommitFromCAR(ctx, bytes.NewReader(all[len(all)-2].RepoCommit.Blocks))
	if err != nil {
		t.Fatal(err)
	}
	public, _ := atcrypto.ParsePublicDIDKey(signing.Public)
	if err := commit.VerifySignature(public); err != nil {
		t.Errorf("the fresh commit does not check against the new key: %v", err)
	}
	if plc.refused != 0 {
		t.Errorf("the directory refused %d operations", plc.refused)
	}
}

// TestAtprotoRecoveryRefused: a recovery key the directory does not take is
// never kept, so the key the user already holds stays kept, still reads as
// kept, and is still the one the next identity operation lists.
func TestAtprotoRecoveryRefused(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	held := sl_decode_map(made)["public"]

	plc.lock.Lock()
	plc.down = true
	plc.lock.Unlock()
	if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
		t.Fatal("a recovery key the directory refused was answered as made")
	}
	plc.lock.Lock()
	plc.down = false
	plc.lock.Unlock()
	if kept := keypair_get(alice, "b1", key_recovery); kept == nil || kept.Public != held {
		t.Errorf("THE POINT: after a refused recovery key the key kept is %+v, want the one the user holds, %v", kept, held)
	}
	if present := account_present(alice, account_hosted_get(alice, "b1")); present["recovery"] != true {
		t.Errorf("the account no longer reads as having a recovery key: %v", present["recovery"])
	}

	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if keys := object_strings(plc.last(did)["rotationKeys"]); len(keys) != 2 || keys[0] != held {
		t.Errorf("THE POINT: the next identity operation lists rotation keys %v, want the held recovery key %v first", keys, held)
	}
}

// TestAtprotoRecoveryUnconfirmed: a recovery key the directory was sent and
// may have taken, its answer lost and the identity not to be read again, is
// given to the user all the same, marked unconfirmed, and core keeps nothing
// of it; one never sent, the identity not to be read before it, is refused.
func TestAtprotoRecoveryUnconfirmed(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)

	plc.set(func(f *plc_fake) { f.unreadable = true })
	if made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
		t.Errorf("THE POINT: a recovery key never sent, the identity unreadable, was answered as made: %v", made)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })

	plc.set(func(f *plc_fake) { f.blind = true })
	made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	if err != nil {
		t.Fatalf("THE POINT: a recovery key the directory took, its answer and the read after lost, was refused, its private key lost: %v", err)
	}
	answer := sl_decode_map(made)
	if private, _ := answer["private"].(string); private == "" || answer["confirmed"] != false {
		t.Errorf("THE POINT: the unconfirmed recovery key = %v", answer)
	}
	if public, _ := answer["public"].(string); !slices.Contains(object_strings(plc.last(did)["rotationKeys"]), public) {
		t.Fatalf("CONTROL: the directory does not list the key: %v", plc.last(did)["rotationKeys"])
	}
	if kept := keypair_get(alice, "b1", key_recovery); kept != nil {
		t.Errorf("THE POINT: the unconfirmed recovery key was kept: %+v", kept)
	}

	made, err = api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if answer := sl_decode_map(made); err != nil || answer["confirmed"] != true || keypair_get(alice, "b1", key_recovery) == nil {
		t.Errorf("a recovery key the directory answered for = %v %v", answer, err)
	}
}

// TestAtprotoKeysUnconfirmed: a signing key the directory was sent and may
// have taken, its answer lost and the identity not to be read again, is kept
// aside, private half and all, while the account goes on signing with the key
// it has; once the identity can be read, a key it names is made the account's
// own and announced - by plc_resend, or by the next replacement before it
// names a key of its own - and one it does not name is dropped. A key never
// sent is not kept.
func TestAtprotoKeysUnconfirmed(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	replace := func(mode func(f *plc_fake)) error {
		plc.set(mode)
		_, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		plc.set(func(f *plc_fake) { f.blind, f.deaf, f.unreadable = false, false, false })
		return err
	}
	named := func() any {
		methods, _ := plc.last(did)["verificationMethods"].(map[string]any)
		return methods["atproto"]
	}
	due := func() {
		networks_database().exec("update operations set next=0")
		plc_resend(ctx)
	}

	// Taken, the answer and the read after lost.
	signing := keypair_get(alice, "b1", key_signing).Public
	if err := replace(func(f *plc_fake) { f.blind = true }); err == nil {
		t.Error("a replacement whose answer was lost was answered as made")
	}
	pending := keypair_get(alice, "b1", key_pending)
	if pending == nil || pending.Private == "" || pending.Public != named() {
		t.Fatalf("THE POINT: the key the identity now names was not kept: %+v, the identity names %v", pending, named())
	}
	if keypair_get(alice, "b1", key_signing).Public != signing {
		t.Error("THE POINT: the account signs with a key the identity was not read to name")
	}
	events := stream_last()
	due()
	if now := keypair_get(alice, "b1", key_signing); now.Public != pending.Public || now.Private != pending.Private || keypair_get(alice, "b1", key_pending) != nil {
		t.Errorf("THE POINT: once the identity could be read, the key it names is not the account's: signing %s", now.Public)
	}
	if all := stream_events(t, events); len(all) < 2 || all[len(all)-1].RepoIdentity == nil || all[len(all)-2].RepoCommit == nil {
		t.Errorf("THE POINT: the settled key was not announced with a commit (%d events)", len(all))
	}
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 0 {
		t.Errorf("%d operations kept once settled", n)
	}

	// Not taken, the answer and the read after lost: dropped once read.
	signing = keypair_get(alice, "b1", key_signing).Public
	if err := replace(func(f *plc_fake) { f.deaf = true }); err == nil {
		t.Error("a replacement whose answer was lost was answered as made")
	}
	if keypair_get(alice, "b1", key_pending) == nil {
		t.Fatal("CONTROL: a key whose answer was lost was not kept aside")
	}
	due()
	if keypair_get(alice, "b1", key_pending) != nil || keypair_get(alice, "b1", key_signing).Public != signing || named() != signing {
		t.Error("THE POINT: a key the identity does not name was made the account's, or kept")
	}

	// Never sent, the identity not to be read before it.
	if err := replace(func(f *plc_fake) { f.unreadable = true }); err == nil {
		t.Error("a replacement never sent was answered as made")
	}
	if keypair_get(alice, "b1", key_pending) != nil {
		t.Error("THE POINT: a key never sent was kept aside")
	}

	// Taken and lost twice: the first is settled before the second names a
	// key of its own, so the second's lost answer does not drop it.
	if err := replace(func(f *plc_fake) { f.blind = true }); err == nil {
		t.Error("a replacement whose answer was lost was answered as made")
	}
	first := keypair_get(alice, "b1", key_pending)
	if first == nil {
		t.Fatal("CONTROL: the first key was not kept aside")
	}
	if err := replace(func(f *plc_fake) { f.blind = true }); err == nil {
		t.Error("a replacement whose answer was lost was answered as made")
	}
	if keypair_get(alice, "b1", key_signing).Public != first.Public {
		t.Error("THE POINT: the key the identity named before the second replacement is not the account's")
	}
	due()
	if now := keypair_get(alice, "b1", key_signing).Public; now != named() {
		t.Errorf("the account signs with %s, the identity names %v", now, named())
	}
}

// TestAtprotoKeysUnsigned: a new signing key the identity names whose
// re-signing of the repository fails - taken at once, or settled from pending
// - is the account's all the same, and the replacement says so; the
// re-signing and the relays' being told are tried again as plc_resend falls
// due, until they are made.
func TestAtprotoKeysUnsigned(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	named := func() any {
		methods, _ := plc.last(did)["verificationMethods"].(map[string]any)
		return methods["atproto"]
	}
	due := func() {
		networks_database().exec("update operations set next=0")
		plc_resend(ctx)
	}
	// Commits fail while the repository's blocks cannot be written.
	broken := func(on bool) {
		db := db_user(alice, "networks")
		defer db.close()
		if on {
			db.exec("alter table blocks rename to unwritten")
		} else {
			db.exec("alter table unwritten rename to blocks")
		}
	}
	announced := func(since int64, key string) bool {
		t.Helper()
		all := stream_events(t, since)
		if len(all) < 2 || all[len(all)-1].RepoIdentity == nil || all[len(all)-2].RepoCommit == nil {
			return false
		}
		commit, _, err := atrepo.LoadCommitFromCAR(ctx, bytes.NewReader(all[len(all)-2].RepoCommit.Blocks))
		if err != nil {
			t.Fatal(err)
		}
		public, _ := atcrypto.ParsePublicDIDKey(key)
		return commit.VerifySignature(public) == nil
	}

	for _, c := range []struct {
		name string
		make func()
	}{
		{"taken at once", func() {
			broken(true)
			if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
				t.Errorf("THE POINT: taken at once: a replacement whose key is kept was answered as failed: %v", err)
			}
		}},
		{"settled from pending", func() {
			plc.set(func(f *plc_fake) { f.blind = true })
			api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil)
			plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
			if keypair_get(alice, "b1", key_pending) == nil {
				t.Fatal("CONTROL: settled from pending: no key pending")
			}
			broken(true)
			due()
		}},
	} {
		events, head := stream_last(), repository_get(alice, "b1").head
		c.make()
		if repository_get(alice, "b1").head != head || stream_last() != events {
			t.Fatalf("CONTROL: %s: the repository was re-signed, or the stream told, while its blocks could not be written", c.name)
		}
		if now := keypair_get(alice, "b1", key_signing).Public; now != named() {
			t.Errorf("THE POINT: %s: the account signs with %s, the identity names %v", c.name, now, named())
		}
		if networks_database().integer("select count(*) from operations where did=?", did) != 1 {
			t.Errorf("THE POINT: %s: nothing is kept to re-sign the repository later", c.name)
		}
		broken(false)
		due()
		key, _ := named().(string)
		if !announced(events, key) {
			t.Errorf("THE POINT: %s: once commits could be made, the repository was not re-signed with the new key and announced", c.name)
		}
		if keypair_get(alice, "b1", key_pending) != nil || networks_database().integer("select count(*) from operations where did=?", did) != 0 {
			t.Errorf("%s: a key or operation is still pending once announced", c.name)
		}
	}
}

// atproto_test_pending replaces b1's signing key while the directory takes
// the operation and its answer and the read after are lost, leaving the new
// key pending, and answers it.
func atproto_test_pending(t *testing.T, alice *User, plc *plc_fake) *keypair {
	t.Helper()
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	plc.set(func(f *plc_fake) { f.blind = true })
	api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	pending := keypair_get(alice, "b1", key_pending)
	if pending == nil {
		t.Fatal("CONTROL: no signing key pending")
	}
	return pending
}

// plc_test_resend runs every kept operation now.
func plc_test_resend() {
	networks_database().exec("update operations set next=0")
	plc_resend(context.Background())
}

// TestAtprotoKeySettleGuarded: a pending signing key is not settled while the
// account is taken down, which could not be re-signed, nor from a log the
// directory answered that cannot be read, which says no more than a directory
// not reached; it waits, and is settled once the account is restored and the
// log read.
func TestAtprotoKeySettleGuarded(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	signing := keypair_get(alice, "b1", key_signing).Public
	pending := atproto_test_pending(t, alice, plc)
	waits := func(name string) {
		t.Helper()
		if keypair_get(alice, "b1", key_signing).Public != signing || keypair_get(alice, "b1", key_pending) == nil {
			t.Errorf("THE POINT: %s, the pending key was settled", name)
		}
	}

	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	plc_test_resend()
	waits("the account taken down")
	atproto_takedown(alice, account_hosted_get(alice, "b1"), false)

	plc.set(func(f *plc_fake) { f.garbled = true })
	plc_test_resend()
	plc.set(func(f *plc_fake) { f.garbled = false })
	waits("the directory's log unreadable")

	plc_test_resend()
	if keypair_get(alice, "b1", key_signing).Public != pending.Public || keypair_get(alice, "b1", key_pending) != nil {
		t.Error("CONTROL: restored and read, the pending key was not settled")
	}
}

// TestPlcResendKeepsNewOperation: an operation kept for an identity while
// another of its operations is being tried - a tombstone as its account goes
// - is neither dropped nor moved on when the one tried is done with.
func TestPlcResendKeepsNewOperation(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	atproto_test_pending(t, alice, plc)
	// The pending key's settling holds the identity and waits on the
	// directory.
	plc.lock.Lock()
	settling := make(chan struct{})
	networks_database().exec("update operations set next=0")
	go func() {
		defer close(settling)
		plc_resend(context.Background())
	}()
	hold := lock("identity " + alice.UID + "/b1")
	for deadline := time.Now().Add(10 * time.Second); hold.TryLock(); time.Sleep(10 * time.Millisecond) {
		hold.Unlock()
		if time.Now().After(deadline) {
			plc.lock.Unlock()
			t.Fatal("CONTROL: the settling did not start")
		}
	}
	time.Sleep(100 * time.Millisecond)
	tombstone := map[string]any{"type": "plc_tombstone", "prev": "kept meanwhile", "sig": "unsigned"}
	plc_keep(did, tombstone, keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("example.com"))
	plc.lock.Unlock()
	<-settling
	if keypair_get(alice, "b1", key_pending) != nil {
		t.Fatal("CONTROL: the pending key was not settled")
	}
	row, _ := networks_database().row("select operation, attempts from operations where did=?", did)
	if row_string(row, "operation") != json_encode(tombstone) || row_int(row, "attempts") != 0 {
		t.Errorf("THE POINT: the tombstone kept meanwhile was dropped or moved on: %v", row)
	}
}

// TestAtprotoRecoveryUnconfirmedHeld: a recovery key the directory may have
// taken, its answer lost and the identity not to be read again, is held
// unconfirmed while the key kept before it stays, since the identity may
// still list that one; once the identity can be read, the new key is kept in
// its place where the identity lists it, and dropped where it does not.
func TestAtprotoRecoveryUnconfirmedHeld(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	recovery := func(mode func(f *plc_fake)) string {
		t.Helper()
		plc.set(mode)
		made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		plc.set(func(f *plc_fake) { f.blind, f.deaf, f.unreadable = false, false, false })
		if err != nil {
			t.Fatalf("a recovery key: %v", err)
		}
		public, _ := sl_decode_map(made)["public"].(string)
		return public
	}
	kept := func() string {
		if key := keypair_get(alice, "b1", key_recovery); key != nil {
			return key.Public
		}
		return ""
	}
	old := recovery(func(f *plc_fake) {})
	if kept() != old {
		t.Fatal("CONTROL: the first recovery key was not kept")
	}

	taken := recovery(func(f *plc_fake) { f.blind = true })
	if kept() != old {
		t.Error("THE POINT: an unconfirmed recovery key took the place of the one kept before it")
	}
	if held := keypair_get(alice, "b1", key_unconfirmed); held == nil || held.Public != taken {
		t.Fatalf("THE POINT: the unconfirmed recovery key is not held: %+v", held)
	}
	plc_test_resend()
	if kept() != taken || keypair_get(alice, "b1", key_unconfirmed) != nil {
		t.Errorf("THE POINT: once the identity could be read, the recovery key it lists is not the one kept: %s", kept())
	}

	recovery(func(f *plc_fake) { f.deaf = true })
	plc_test_resend()
	if kept() != taken || keypair_get(alice, "b1", key_unconfirmed) != nil {
		t.Errorf("THE POINT: a recovery key the identity does not list was kept, or held: %s", kept())
	}
}

// TestAtprotoRecoveryTakenDown: an unconfirmed recovery key of an account
// taken down is settled all the same, needing no re-signing, so the next
// recovery key takes its place in the identity's rotation keys rather than
// leaving it there untracked.
func TestAtprotoRecoveryTakenDown(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	recovery := func(mode func(f *plc_fake)) string {
		t.Helper()
		plc.set(mode)
		made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
		if err != nil {
			t.Fatalf("a recovery key: %v", err)
		}
		public, _ := sl_decode_map(made)["public"].(string)
		return public
	}
	unconfirmed := recovery(func(f *plc_fake) { f.blind = true })
	if held := keypair_get(alice, "b1", key_unconfirmed); held == nil || held.Public != unconfirmed {
		t.Fatal("CONTROL: the recovery key is not held unconfirmed")
	}
	next := recovery(func(f *plc_fake) {})
	keys := object_strings(plc.last(did)["rotationKeys"])
	if slices.Contains(keys, unconfirmed) || !slices.Contains(keys, next) {
		t.Errorf("THE POINT: the identity lists rotation keys %v: the unconfirmed %s left untracked beside %s", keys, unconfirmed, next)
	}
	if kept := keypair_get(alice, "b1", key_recovery); kept == nil || kept.Public != next || keypair_get(alice, "b1", key_unconfirmed) != nil {
		t.Errorf("the recovery key kept is %+v", kept)
	}
}

// TestAtprotoRemove: removing the account ends it on the stream, tombstones
// the identity and drops the repository.
func TestAtprotoRemove(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	r := repository_get(alice, "b1")
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "gone", map[string]any{"$type": "app.bsky.feed.post", "text": "Gone", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	upload, err := api_account_upload(thread, fn, sl.Tuple{sl.String("b1"), sl.Bytes("bytes"), sl.String("image/png")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob := sl_decode_map(upload)["id"].(string)

	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if last := plc.last(did); last == nil || last["type"] != "plc_tombstone" {
		t.Errorf("last operation = %v", last)
	}
	all := stream_events(t, 0)
	final := all[len(all)-1].RepoAccount
	if final == nil || final.Active || final.Status == nil || *final.Status != "deleted" {
		t.Errorf("last event = %+v", all[len(all)-1])
	}
	if user, _, _ := atproto_identity(did); user != nil {
		t.Error("the identity is still registered")
	}
	db := db_user(alice, "networks")
	for _, table := range []string{"repositories", "blocks", "records", "blobs"} {
		n, _ := db.row("select count(*) as n from " + table + " where account='b1'")
		if row_int(n, "n") != 0 {
			t.Errorf("%d rows left in %s", row_int(n, "n"), table)
		}
	}
	if _, _, found := repository_blob(alice, "b1", blob); found {
		t.Error("the blob is still served")
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+did); w.Code != 404 {
		t.Errorf("getRepo after the removal: %d", w.Code)
	}
}

// TestAtprotoRemoveHeldElsewhere: removing an account whose identity this
// server no longer holds leaves the identity alone - moved to another server
// by a change that kept this server's rotation key, which the directory would
// let tombstone it, or still naming this server with the user's own key in
// place of the server's, which the directory would refuse.
func TestAtprotoRemoveHeldElsewhere(t *testing.T) {
	cases := []struct {
		name   string
		change func(op map[string]any)
	}{
		{"moved", func(op map[string]any) {
			op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": "https://other.example"}}
		}},
		{"taken", func(op map[string]any) {
			own, _ := atcrypto.GeneratePrivateKeyK256()
			public, _ := own.PublicKey()
			op["rotationKeys"] = []any{public.DIDKey()}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			alice, plc := create_atproto_test_env(t)
			ctx := context.Background()
			if err := atproto_account_create(ctx, alice, "b1"); err != nil {
				t.Fatal(err)
			}
			did := atproto_did(account_hosted_get(alice, "b1"))
			if err := plc_update(ctx, alice, "b1", did, c.change); err != nil {
				t.Fatal(err)
			}
			changed := plc.last(did)
			atproto_account_remove(alice, "b1")
			if last := plc.last(did); last["type"] != "plc_operation" || last["sig"] != changed["sig"] {
				t.Errorf("THE POINT: the identity held elsewhere is left as it is: %v", last)
			}
			if kept := plc_test_kept(); kept != 0 {
				t.Errorf("THE POINT: %d tombstones kept for an identity held elsewhere", kept)
			}
			if plc.refused != 0 {
				t.Errorf("the directory refused %d operations", plc.refused)
			}
		})
	}
}

// TestAtprotoCrawlFinishesWithTheTest: the crawl an account's creation asks
// for runs away from it, and has finished by the time the test's environment
// is gone; one still running then read the next test's data directory, and a
// database refused there panicked the whole test binary.
func TestAtprotoCrawlFinishesWithTheTest(t *testing.T) {
	var arrived, done atomic.Int32
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		time.Sleep(300 * time.Millisecond)
		done.Add(1)
	}))
	t.Cleanup(relay.Close)

	t.Run("create", func(t *testing.T) {
		alice, _ := create_atproto_test_env(t)
		bluesky_relay = relay.URL
		if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); arrived.Load() == 0; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("CONTROL: the account's creation asks the relay to crawl")
			}
		}
	})
	if arrived.Load() == 0 || done.Load() != arrived.Load() {
		t.Errorf("THE POINT: %d of %d crawls had finished when the test's environment went", done.Load(), arrived.Load())
	}
}

// TestAtprotoCreateRefused: a handle whose host does not reach this server
// is refused before anything is registered, and the account is not made;
// once it reaches, the account is made through the API with its identity.
func TestAtprotoCreateRefused(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	db := db_user(alice, "user")
	db.exec("delete from accounts where id='b1'")
	keypairs_delete(db, "b1")
	networks_database().exec("delete from actors where id='b1'")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	add := func() (map[string]any, error) {
		value, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}})
		if err != nil {
			return nil, err
		}
		return sl_decode_map(value), nil
	}

	atproto_lookup = func(ctx context.Context, host string) ([]string, error) {
		if host == "alice.example.com" {
			return []string{"198.51.100.1"}, nil
		}
		return []string{"203.0.113.7"}, nil
	}
	if _, err := add(); !refused(err, "errors.host_elsewhere", "") {
		t.Fatalf("a handle that does not reach the server was accepted: %v", err)
	}
	if len(accounts_hosted(alice, "bluesky")) != 0 {
		t.Error("the refused account was kept")
	}
	if n, _ := networks_database().row("select count(*) as n from identities"); row_int(n, "n") != 0 {
		t.Error("an identity was registered for the refused account")
	}
	if len(plc.logs) != 0 {
		t.Error("the directory heard of the refused account")
	}

	atproto_lookup = func(ctx context.Context, host string) ([]string, error) { return []string{"203.0.113.7"}, nil }
	answer, err := add()
	if err != nil {
		t.Fatal(err)
	}
	id, _ := answer["id"].(string)
	if answer["identifier"] != "alice.example.com" || id == "" {
		t.Errorf("answer = %v", answer)
	}
	row := account_hosted_get(alice, id)
	if row == nil || atproto_did(row) == "" || plc.last(atproto_did(row)) == nil {
		t.Fatalf("the account has no identity: %v", row)
	}
	if r := repository_get(alice, id); r == nil || r.head == "" {
		t.Error("the account has no repository")
	}
	if n, _ := networks_database().row("select count(*) as n from identities"); row_int(n, "n") != 1 {
		t.Errorf("%d identities, want 1", row_int(n, "n"))
	}
}

// TestAtprotoProfileRefresh: when the person's own profile changes, which the
// people app reports, the profile record of their hosted Bluesky account is
// written again with it.
func TestAtprotoProfileRefresh(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	saved := account_change_delay
	account_change_delay = 20 * time.Millisecond
	t.Cleanup(func() { account_change_delay = saved })
	db_open("db/users.db").exec("update entities set name='Alice Liddell' where user=? and class='person'", alice.UID)
	if _, err := sl.Call(atproto_thread(alice), sl.NewBuiltin("mochi.account.refresh", api_account_refresh), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if _, value := repository_record(alice, "b1", "app.bsky.actor.profile", "self"); value["displayName"] != "Alice Liddell" {
		t.Errorf("THE POINT: the profile record follows the person's profile: %v", value)
	}
}

// TestAtprotoProfilePinned: when an app says an account's pins changed, the
// profile record of the hosted Bluesky account is written again pinning the
// first post the apps name that is one of its own, by its address and content
// id, and pinning nothing once none is named; a fediverse account's pins are
// the app's Add and Remove, so nothing is written for it, and an app without
// the account's permission is refused.
func TestAtprotoProfilePinned(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	prefix := "at://" + did + "/app.bsky.feed.post/"
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	permission_grant(alice, "app2", "account:f1")
	var uris, cids []string
	for _, text := range []string{"First", "Second"} {
		value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), object_dict("text", text)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		uri := sl_decode_map(value)["id"].(string)
		c, _ := repository_record(alice, "b1", "app.bsky.feed.post", strings.TrimPrefix(uri, prefix))
		uris, cids = append(uris, uri), append(cids, c)
	}

	var lock sync.Mutex
	var named []any
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function != "atproto/featured" || args["account"] != "b1" {
			t.Errorf("call %s %v", function, args)
			return nil, nil
		}
		lock.Lock()
		defer lock.Unlock()
		return named, nil
	}
	apps_lock.Lock()
	apps["pins"] = &App{id: "pins", internal: &AppVersion{Services: []string{"feeds"}, Functions: map[string]AppFunction{"atproto/featured": {Function: "featured"}}}}
	apps_lock.Unlock()
	resolution_invalidate()
	saved_delay := account_change_delay
	t.Cleanup(func() {
		account_changing_lock.Lock()
		for _, timer := range account_changing {
			timer.Stop()
		}
		clear(account_changing)
		account_changing_lock.Unlock()
		account_change_delay = saved_delay
		activitypub_call = saved_call
		apps_lock.Lock()
		delete(apps, "pins")
		apps_lock.Unlock()
		resolution_invalidate()
	})

	featured := func(thread *sl.Thread, account string) error {
		_, err := sl.Call(thread, sl.NewBuiltin("mochi.account.featured", api_account_featured), sl.Tuple{sl.String(account)}, nil)
		return err
	}
	pinned := func() map[string]any {
		_, value := repository_record(alice, "b1", "app.bsky.actor.profile", "self")
		found, _ := value["pinnedPost"].(map[string]any)
		return found
	}
	pin := func(why string, uris ...any) {
		t.Helper()
		lock.Lock()
		named = uris
		lock.Unlock()
		if err := featured(thread, "b1"); err != nil {
			t.Fatal(err)
		}
		before := fmt.Sprint(pinned())
		wait(t, why, func() bool { return fmt.Sprint(pinned()) != before })
	}

	account_change_delay = time.Hour
	if err := featured(thread, "f1"); err != nil {
		t.Fatal(err)
	}
	account_changing_lock.Lock()
	_, scheduled := account_changing[alice.UID+" f1"]
	account_changing_lock.Unlock()
	if scheduled {
		t.Error("THE POINT: a fediverse account's pins changing sends its document again")
	}
	if err := featured(create_test_thread(alice, create_external_app("app3")), "b1"); err == nil {
		t.Error("THE POINT: an app without the account's permission rewrote its profile")
	}

	account_change_delay = 20 * time.Millisecond
	// Another account's post, under a key this one also has; a post this
	// account does not have; then its own two, the first named first.
	pin("the first pin", "at://did:plc:other/app.bsky.feed.post/"+strings.TrimPrefix(uris[0], prefix), prefix+"missing", uris[0], uris[1])
	if found := pinned(); found["uri"] != uris[0] || found["cid"] != cids[0] {
		t.Errorf("THE POINT: the profile pins %v, want %s %s", found, uris[0], cids[0])
	}
	pin("the second pin", uris[1])
	if found := pinned(); found["uri"] != uris[1] || found["cid"] != cids[1] {
		t.Errorf("THE POINT: after the pins change the profile pins %v, want %s", found, uris[1])
	}
	pin("the unpin")
	if found := pinned(); found != nil {
		t.Errorf("THE POINT: with nothing pinned the profile still pins %v", found)
	}
	if _, value := repository_record(alice, "b1", "app.bsky.actor.profile", "self"); value["$type"] != "app.bsky.actor.profile" || value["displayName"] == nil {
		t.Errorf("the profile record lost the rest of itself: %v", value)
	}
}

// TestAtprotoReaches: the host check itself.
func TestAtprotoReaches(t *testing.T) {
	saved := atproto_lookup
	defer func() { atproto_lookup = saved }()
	atproto_lookup = func(ctx context.Context, host string) ([]string, error) {
		switch host {
		case "example.com":
			return []string{"203.0.113.7", "2001:db8::7"}, nil
		case "alice.example.com":
			return []string{"2001:db8::7"}, nil
		case "bob.example.com":
			return []string{"198.51.100.1"}, nil
		case "dave.nowhere.example":
			return []string{"198.51.100.2"}, nil
		}
		return nil, fmt.Errorf("no such host")
	}
	ctx := context.Background()
	if err := atproto_reaches(ctx, "alice.example.com", "example.com"); err != nil {
		t.Errorf("a host sharing an address was refused: %v", err)
	}
	if err := atproto_reaches(ctx, "bob.example.com", "example.com"); !refused(err, "errors.host_elsewhere", "") {
		t.Errorf("a host elsewhere was accepted: %v", err)
	}
	if err := atproto_reaches(ctx, "carol.example.com", "example.com"); !refused(err, "errors.host_unresolved", "") {
		t.Errorf("a host that does not resolve was accepted: %v", err)
	}
	if err := atproto_reaches(ctx, "dave.nowhere.example", "nowhere.example"); !refused(err, "errors.domain_unresolved", "") {
		t.Errorf("a domain that does not resolve was accepted: %v", err)
	}
	if err := atproto_reaches(ctx, "example.com", "example.com"); err != nil {
		t.Errorf("the domain itself was refused: %v", err)
	}
}

// TestAtprotoReachesHostsFile: a server whose hosts file names its own domain
// as 127.0.1.1, as Debian and Ubuntu write it, is reached at the addresses on
// its interfaces, and a host leading to loopback reaches nobody outside,
// unless the instance is a development one talking to servers beside it.
func TestAtprotoReachesHostsFile(t *testing.T) {
	saved, saved_interfaces, saved_private := atproto_lookup, domain_interfaces, url_allow_private
	defer func() { atproto_lookup, domain_interfaces, url_allow_private = saved, saved_interfaces, saved_private }()
	url_allow_private = false
	atproto_lookup = func(ctx context.Context, host string) ([]string, error) {
		switch host {
		case "self.test":
			return []string{"127.0.1.1"}, nil
		case "dave.self.test":
			return []string{"2001:db8::9", "203.0.113.9"}, nil
		case "erin.self.test":
			return []string{"198.51.100.1"}, nil
		case "loop.self.test":
			return []string{"127.0.1.1"}, nil
		}
		return nil, fmt.Errorf("no such host")
	}
	domain_interfaces = func() []string { return []string{"203.0.113.9", "2001:db8::9"} }
	ctx := context.Background()
	if err := atproto_reaches(ctx, "dave.self.test", "self.test"); err != nil {
		t.Errorf("THE POINT: a host leading to this machine was refused: %v", err)
	}
	if err := atproto_reaches(ctx, "erin.self.test", "self.test"); err == nil {
		t.Error("a host elsewhere was accepted")
	}
	if err := atproto_reaches(ctx, "loop.self.test", "self.test"); err == nil {
		t.Error("THE POINT: a host leading to loopback was accepted")
	}
	// A development instance whose names all lead to loopback, as nip.io
	// names do, is reached there by the servers beside it.
	url_allow_private = true
	if err := atproto_reaches(ctx, "loop.self.test", "self.test"); err != nil {
		t.Errorf("THE POINT: on a development instance reaching private addresses, a host leading to its own loopback address was refused: %v", err)
	}
	if err := atproto_reaches(ctx, "erin.self.test", "self.test"); err == nil {
		t.Error("on a development instance, a host elsewhere was accepted")
	}
}

// TestAtprotoStreamSequence: a sequence number is never given twice - after
// the replay window has emptied the stream the next event carries on from
// the last, and a stream table from before its sequence was AUTOINCREMENT is
// rebuilt with its events, carrying on from their highest.
func TestAtprotoStreamSequence(t *testing.T) {
	// Numbered from the last given alone, as before the stream counted from
	// the time.
	saved_clock := stream_clock
	stream_clock = func() int64 { return 0 }
	t.Cleanup(func() { stream_clock = saved_clock })
	create_atproto_test_env(t)
	db := networks_database()
	var last int64
	for range 3 {
		last = stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"})
	}
	db.exec("delete from firehose")
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != last+1 {
		t.Errorf("after the window emptied the stream, the next event is %d, want %d", next, last+1)
	}

	db.exec("drop table firehose")
	db.exec("create table firehose (sequence integer not null primary key, did text not null, kind text not null, body blob not null, created integer not null)")
	db.exec("insert into firehose (sequence, did, kind, body, created) values (40, 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', '#identity', x'00', 1), (41, 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', '#identity', x'00', 2)")
	db.exec("delete from sqlite_sequence where name='firehose'")
	atproto_firehose_rebuild(db)
	row, _ := db.row("select sql from sqlite_master where type='table' and name='firehose'")
	if !strings.Contains(strings.ToLower(row_string(row, "sql")), "autoincrement") {
		t.Fatalf("the stream table was not rebuilt: %v", row)
	}
	if n, _ := db.row("select count(*) as n from firehose"); row_int(n, "n") != 2 {
		t.Errorf("%d events kept, want 2", row_int(n, "n"))
	}
	if held, _ := db.exists("select 1 from sqlite_master where type='index' and name='firehose_created'"); !held {
		t.Error("the rebuilt table has no index on created")
	}
	db.exec("delete from firehose")
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != 42 {
		t.Errorf("after the rebuild and an empty window, the next event is %d, want 42", next)
	}
	// Rebuilt again once the window has emptied it, the table would lose the
	// last number it gave.
	db.exec("delete from firehose")
	atproto_firehose_rebuild(db)
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != 43 {
		t.Errorf("an AUTOINCREMENT stream table was rebuilt again: the next event is %d, want 43", next)
	}
}

// TestAtprotoRemoveMissing: deleting a record the repository does not hold -
// one an app deleted before Mochi took back what it stood for - commits
// nothing, since a commit deleting nothing is refused by relays.
func TestAtprotoRemoveMissing(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	r := repository_get(alice, "b1")
	head, events := r.head, len(stream_events(t, 0))
	committed, err := repository_remove(ctx, r, "app.bsky.feed.like", "3missing", false)
	if err != nil || committed || r.head != head || len(stream_events(t, 0)) != events {
		t.Errorf("THE POINT: removing a missing record committed: %v %v, %d events after %d", committed, err, len(stream_events(t, 0)), events)
	}
	row := account_hosted_get(alice, "b1")
	if err := atproto_delete(ctx, alice, row, "at://"+atproto_did(row)+"/app.bsky.feed.like/3missing"); err != nil || len(stream_events(t, 0)) != events {
		t.Errorf("deleting a missing record = %v, %d events after %d", err, len(stream_events(t, 0)), events)
	}
}

// TestRestoreHosted: a restored user's hosted accounts on handles held again
// here carry over, each network's registry naming them theirs; restored onto
// another domain, a Bluesky account moves its identity here under the same
// name, and the others, whose addresses stay with their domain, are dropped.
func TestRestoreHosted(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// A server whose registries know nothing of her.
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	restore_hosted(alice.UID)
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Network != "fediverse" {
		t.Errorf("THE POINT: the fediverse account's actor = %+v", a)
	}
	if user, _, _ := atproto_identity(did); user == nil || user.UID != alice.UID {
		t.Errorf("THE POINT: the Bluesky identity is not found as hers: %v", user)
	}

	// Onto another domain: the accounts were on one this server does not
	// serve, which the identity names, and none of her handles came with
	// her. The identity has an alias and a service of its own besides.
	labeler := map[string]any{"type": "AtprotoLabeler", "endpoint": "https://labels.example"}
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["alsoKnownAs"] = []any{"at://alice.old.example", "https://alice.example.net"}
		op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint("old.example")}, "atproto_labeler": labeler}
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"f1", "b1"} {
		data := account_data(account_hosted_get(alice, id))
		data["domain"] = "old.example"
		db_user(alice, "user").account_set(id, map[string]any{"data": json_encode(data)})
	}
	db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	plc.lock.Lock()
	before := len(plc.logs[did])
	plc.lock.Unlock()
	restore_hosted(alice.UID)
	if account_hosted_get(alice, "f1") != nil {
		t.Error("THE POINT: the fediverse account, whose address stays with its domain, was kept")
	}
	row := account_hosted_get(alice, "b1")
	if row == nil || row_string(row, "identifier") != "alice.example.com" || account_data(row)["domain"] != "example.com" {
		t.Fatalf("THE POINT: the Bluesky account carried over = %v", row)
	}
	plc.lock.Lock()
	log := plc.logs[did]
	plc.lock.Unlock()
	if len(log) != before+1 {
		t.Fatalf("THE POINT: operations on the identity = %d, want one more than %d", len(log), before)
	}
	last := log[len(log)-1]
	endpoint := last["services"].(map[string]any)["atproto_pds"].(map[string]any)["endpoint"]
	if fmt.Sprint(last["alsoKnownAs"]) != "[at://alice.example.com https://alice.example.net]" || endpoint != atproto_endpoint("example.com") {
		t.Errorf("THE POINT: the identity moved here = %v at %v, want the handle here first and its own alias kept", last["alsoKnownAs"], endpoint)
	}
	if kept, _ := last["services"].(map[string]any)["atproto_labeler"].(map[string]any); kept["endpoint"] != labeler["endpoint"] {
		t.Errorf("THE POINT: the identity's own service was dropped: %v", last["services"])
	}
	if h := handle_get("example.com", "alice"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: the name here = %+v", h)
	}
	if user, _, _ := atproto_identity(did); user == nil || user.UID != alice.UID {
		t.Errorf("THE POINT: the carried identity is not found as hers")
	}
}

// plc_refusing is an identity directory that answers reads from the fake and
// refuses every operation, as a directory does that will not take a change.
func plc_refusing(t *testing.T, plc *plc_fake) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"message":"operation refused for this test"}`))
			return
		}
		response, err := http.Get(plc.server.URL + r.URL.Path)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		w.Header().Set("Content-Type", response.Header.Get("Content-Type"))
		w.WriteHeader(response.StatusCode)
		io.Copy(w, response.Body)
	}))
	t.Cleanup(server.Close)
	return server
}

// TestAtprotoDirectoryRefused: a directory that refuses an account, or cannot
// be reached, is a refusal naming the directory and passing on its answer,
// for the user to see rather than a server error.
func TestAtprotoDirectoryRefused(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	db := db_user(alice, "user")
	db.exec("delete from accounts where id='b1'")
	keypairs_delete(db, "b1")
	networks_database().exec("delete from actors where id='b1'")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	add := func() error {
		_, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}})
		return err
	}

	bluesky_plc = plc_refusing(t, plc).URL
	if err := add(); !refused(err, "errors.directory_refused", "operation refused for this test") {
		t.Errorf("THE POINT: a directory that refuses: %v", err)
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	bluesky_plc = closed.URL
	closed.Close()
	if err := add(); !refused(err, "errors.directory_unreachable", "") {
		t.Errorf("THE POINT: a directory that cannot be reached: %v", err)
	}
	if len(accounts_hosted(alice, "bluesky")) != 0 {
		t.Error("a refused account was kept")
	}
}

// TestAtprotoKeysTakenDown: an account taken down refuses a new signing key,
// in the user's language, before the directory hears of it: the identity and
// the kept key stay as they were. A write to an account taken down or
// deactivated is refused in the user's language too.
func TestAtprotoKeysTakenDown(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	held := keypair_get(alice, "b1", key_signing)
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); !refused(err, "errors.account_taken_down", "") {
		t.Errorf("THE POINT: a new key for an account taken down: %v", err)
	}
	if methods, _ := plc.last(did)["verificationMethods"].(map[string]any); methods["atproto"] != held.Public {
		t.Errorf("THE POINT: the directory was told of a key for an account taken down: %v", methods)
	}
	if kept := keypair_get(alice, "b1", key_signing); kept.Public != held.Public {
		t.Error("THE POINT: an account taken down kept a new key")
	}
	if !refused(atproto_stopped(map[string]any{"data": map[string]any{"status": "takendown"}}), "errors.account_taken_down", "") {
		t.Error("a write to an account taken down is not refused with its label")
	}
	if !refused(atproto_stopped(map[string]any{"data": map[string]any{"deactivated": true}}), "errors.account_deactivated", "") {
		t.Error("a write to an account deactivated is not refused with its label")
	}
}

// TestAtprotoKeysReplacedUnderTheWriter: a replaced key is announced to the
// directory without waiting for the account's writer, and kept and signed
// with only under it, so no write in progress commits between the two.
func TestAtprotoKeysReplacedUnderTheWriter(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	held := keypair_get(alice, "b1", key_signing)
	release := repository_lock(alice, "b1")
	done := make(chan error, 1)
	go func() { done <- atproto_keys_replaced(ctx, alice, "b1") }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if methods, _ := plc.last(did)["verificationMethods"].(map[string]any); methods["atproto"] != held.Public {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("THE POINT: the directory was not told of the new key while the account's writer was held")
		}
	}
	select {
	case err := <-done:
		release()
		t.Fatalf("THE POINT: the key was replaced while the account's writer was held: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if kept := keypair_get(alice, "b1", key_signing); kept.Public != held.Public {
		t.Error("THE POINT: the new key was kept while the account's writer was held")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if kept := keypair_get(alice, "b1", key_signing); kept.Public == held.Public {
		t.Error("the new key was not kept once the writer was free")
	}
}

// TestAtprotoKeysUnannounced: a key made while the directory refuses to list
// it says so, with the directory's own answer and not its framing twice, and
// is never kept: the key the identity names goes on signing.
func TestAtprotoKeysUnannounced(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	did := atproto_did(account_hosted_get(alice, "b1"))
	held := keypair_get(alice, "b1", key_signing)
	events := len(stream_events(t, 0))
	bluesky_plc = plc_refusing(t, plc).URL

	_, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if !refused(err, "errors.key_not_announced", "operation refused for this test") {
		t.Errorf("THE POINT: a replaced key the directory does not take: %v", err)
	}
	// The key the identity names goes on signing: none was kept in its place,
	// and nothing was signed or announced.
	if kept := keypair_get(alice, "b1", key_signing); kept.Public != held.Public || kept.Private != held.Private {
		t.Error("THE POINT: a key the directory refused replaced the one the identity names")
	}
	if methods, _ := plc.last(did)["verificationMethods"].(map[string]any); methods["atproto"] != held.Public {
		t.Errorf("the identity names %v", methods)
	}
	if after := len(stream_events(t, 0)); after != events {
		t.Errorf("THE POINT: the refused key put %d events on the stream", after-events)
	}
	var refusal *Refusal
	if errors.As(err, &refusal) {
		if reason, _ := refusal.Args["reason"].(string); !strings.HasPrefix(reason, "the server answered 400") {
			t.Errorf("the reason is the directory's answer alone: %q", reason)
		}
	}
	if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); !refused(err, "errors.recovery_not_listed", "operation refused for this test") {
		t.Errorf("THE POINT: a recovery key the directory does not list: %v", err)
	}
}

// TestAtprotoKeysAnswerLost: a replaced key whose identity operation the
// directory took but answered as failed is kept all the same, since the
// identity names it, and announced by a commit signed with it.
func TestAtprotoKeysAnswerLost(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	old := keypair_get(alice, "b1", key_signing).Public
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	plc.set(func(f *plc_fake) { f.lossy = true })
	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatalf("THE POINT: a key the directory took, its answer lost: %v", err)
	}
	signing := keypair_get(alice, "b1", key_signing).Public
	if methods, _ := plc.last(did)["verificationMethods"].(map[string]any); signing == old || methods["atproto"] != signing {
		t.Errorf("THE POINT: the identity names %v and the account keeps %s", methods["atproto"], signing)
	}
	all := stream_events(t, 0)
	if len(all) < 2 || all[len(all)-1].RepoIdentity == nil || all[len(all)-2].RepoCommit == nil {
		t.Fatal("the kept key was not announced")
	}
}

// relay_fake is a relay that holds the accounts it is told of, and records the
// hosts it is asked to crawl and the accounts it is asked after.
type relay_fake struct {
	server  *httptest.Server
	lock    sync.Mutex
	held    map[string]bool
	crawled []string
	asked   int
	// uncounted: the relay does not answer how many of a host's accounts it
	// holds.
	uncounted bool
}

func create_relay_fake(t *testing.T) *relay_fake {
	t.Helper()
	f := &relay_fake{held: map[string]bool{}}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		defer f.lock.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/xrpc/com.atproto.sync.requestCrawl":
			var body struct{ Hostname string }
			json.NewDecoder(r.Body).Decode(&body)
			f.crawled = append(f.crawled, body.Hostname)
		case "/xrpc/com.atproto.sync.getHostStatus":
			if f.uncounted {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"hostname": r.URL.Query().Get("hostname"), "accountCount": len(f.held), "seq": -1, "status": "active"})
		case "/xrpc/com.atproto.sync.getRepoStatus":
			f.asked++
			did := r.URL.Query().Get("did")
			if f.held[did] {
				json.NewEncoder(w).Encode(map[string]any{"did": did, "active": true})
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]any{"error": "RepoNotFound", "message": "account not found"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	saved := bluesky_relay
	bluesky_relay = f.server.URL
	t.Cleanup(func() { bluesky_relay = saved })
	// Registered after the relay's restoring, so it runs before it: a crawl
	// the test started still reads the relay's address.
	t.Cleanup(atproto_crawls.Wait)
	return f
}

// crawls are the hosts the relay was asked to crawl since the last look.
func (f *relay_fake) crawls() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	out := f.crawled
	f.crawled = nil
	return out
}

// settle waits until the crawls asked for in the background have all arrived,
// and forgets them.
func (f *relay_fake) settle() {
	quiet := 0
	for quiet < 10 {
		time.Sleep(20 * time.Millisecond)
		if len(f.crawls()) == 0 {
			quiet++
		} else {
			quiet = 0
		}
	}
}

func (f *relay_fake) hold(did string, held bool) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.held[did] = held
	if !held {
		delete(f.held, did)
	}
}

// TestAtprotoRelayRepair: an account whose first events went out before the
// relay was listening is announced again - its identity, that it is active,
// and its latest commit as a #sync - once a relay is; one the relay holds is
// not, nor one that is deactivated.
func TestAtprotoRelayRepair(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	relay := create_relay_fake(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	r := repository_get(alice, "b1")
	// The relay was not listening when the account's events went out.
	networks_database().exec("delete from firehose")
	relay.settle()

	// No relay listening: it is asked to crawl, and nothing goes out yet.
	atproto_repair(ctx)
	if n := len(stream_events(t, 0)); n != 0 {
		t.Errorf("announced with no relay listening: %d events", n)
	}
	if crawled := relay.crawls(); len(crawled) != 1 || crawled[0] != atproto_host("example.com") {
		t.Errorf("THE POINT: the relay is asked to crawl the host it is short of: %v", crawled)
	}

	// A relay listening: the account goes out as it stands.
	listener := stream_subscribe()
	defer stream_unsubscribe(listener)
	atproto_repair(ctx)
	all := stream_events(t, 0)
	if len(all) != 3 || all[0].RepoIdentity == nil || all[0].RepoIdentity.Did != did || all[1].RepoAccount == nil || !all[1].RepoAccount.Active || all[1].RepoAccount.Did != did || all[2].RepoSync == nil {
		t.Fatalf("THE POINT: the missed account is announced again: %d events", len(all))
	}
	if handle := all[0].RepoIdentity.Handle; handle == nil || *handle != "alice.example.com" {
		t.Errorf("identity handle = %v", handle)
	}
	sync := all[2].RepoSync
	if sync.Did != did || sync.Rev != r.rev {
		t.Errorf("#sync did %q rev %q, want %q %q", sync.Did, sync.Rev, did, r.rev)
	}
	reader, err := car.NewCarReader(bytes.NewReader(sync.Blocks))
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.Header.Roots) != 1 || reader.Header.Roots[0].String() != r.head {
		t.Errorf("the #sync archive is rooted at %v, want the latest commit %s", reader.Header.Roots, r.head)
	}
	block, err := reader.Next()
	if err != nil || block.Cid().String() != r.head {
		t.Fatalf("the #sync archive does not carry the commit: %v", err)
	}
	var commit atrepo.Commit
	if err := commit.UnmarshalCBOR(bytes.NewReader(block.RawData())); err != nil || commit.DID != did || commit.Rev != r.rev {
		t.Errorf("the archived commit is not the account's latest: %v %+v", err, commit)
	}

	// The relay holding it: nothing goes out, and the host's count answers
	// without asking after each account.
	relay.hold(did, true)
	networks_database().exec("delete from firehose")
	relay.lock.Lock()
	asked := relay.asked
	relay.lock.Unlock()
	atproto_repair(ctx)
	if n := len(stream_events(t, 0)); n != 0 {
		t.Errorf("an account the relay holds was announced: %d events", n)
	}
	if relay.asked != asked {
		t.Errorf("the relay was asked after accounts it holds: %d questions", relay.asked-asked)
	}
	// A relay that does not count is asked after each account, and one it
	// holds is still not announced.
	relay.lock.Lock()
	relay.uncounted = true
	relay.lock.Unlock()
	atproto_repair(ctx)
	if n := len(stream_events(t, 0)); n != 0 || relay.asked != asked+1 {
		t.Errorf("an uncounting relay: %d events, %d questions", n, relay.asked-asked)
	}
	relay.lock.Lock()
	relay.uncounted = false
	relay.lock.Unlock()

	// Deactivated: not announced.
	relay.hold(did, false)
	db := db_user(alice, "user")
	data := account_data(account_hosted_get(alice, "b1"))
	data["deactivated"] = true
	encoded, _ := json.Marshal(data)
	db.account_set("b1", map[string]any{"data": string(encoded)})
	atproto_repair(ctx)
	if n := len(stream_events(t, 0)); n != 0 {
		t.Errorf("a deactivated account was announced: %d events", n)
	}
}

// TestAtprotoCrawlAll: at startup and when the owner switches Bluesky on, the
// relay is asked to crawl the server's own domain before any account's events
// go out; with Bluesky off it is not.
func TestAtprotoCrawlAll(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	relay := create_relay_fake(t)

	atproto_crawl_all()
	if crawled := relay.crawls(); len(crawled) != 1 || crawled[0] != atproto_host(server_domain()) {
		t.Errorf("THE POINT: at startup the relay is asked to crawl the server's domain: %v", crawled)
	}

	alice.Role = "administrator"
	app := create_external_app("settings")
	permission_grant(alice, app.id, "settings/write")
	thread, fn := create_test_thread(alice, app), sl.NewBuiltin("mochi.setting.set", nil)
	if _, err := api_setting_set(thread, fn, sl.Tuple{sl.String("bluesky"), sl.String("false")}, nil); err != nil {
		t.Fatal(err)
	}
	atproto_crawl_all()
	if crawled := relay.crawls(); len(crawled) != 0 {
		t.Errorf("a crawl was asked with Bluesky off: %v", crawled)
	}
	if _, err := api_setting_set(thread, fn, sl.Tuple{sl.String("bluesky"), sl.String("true")}, nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var crawled []string
	for len(crawled) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		crawled = relay.crawls()
	}
	if len(crawled) != 1 || crawled[0] != atproto_host(server_domain()) {
		t.Errorf("THE POINT: switching Bluesky on asks the relay to crawl: %v", crawled)
	}
}

// TestAtprotoSubscribeHandshake: a subscription from the present is sent a
// commit made as its handshake is answered, which the subscriber can count
// as after the present, and so never looks for again.
func TestAtprotoSubscribeHandshake(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	r := repository_get(alice, "b1")
	original := atproto_subscribed
	defer func() { atproto_subscribed = original }()
	atproto_subscribed = func() {
		if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "handshake", map[string]any{"$type": "app.bsky.feed.post", "text": "Handshake", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
			t.Error(err)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/xrpc/com.atproto.sync.subscribeRepos", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	// Frames other than the commit, such as the repair's, may come first.
	wait, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		kind, data, err := conn.Read(wait)
		if err != nil {
			t.Fatalf("the commit made at the handshake never came: %v", err)
		}
		if kind != websocket.MessageBinary {
			continue
		}
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if event.RepoCommit != nil && len(event.RepoCommit.Ops) == 1 && event.RepoCommit.Ops[0].Path == "app.bsky.feed.post/handshake" {
			return
		}
	}
}

// TestAtprotoSubscribeRepairs: a relay subscribing from the present has missed
// what went before, so the accounts it lacks are looked for shortly after and
// reach it on its subscription.
func TestAtprotoSubscribeRepairs(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	create_relay_fake(t)
	saved := atproto_repair_delay
	atproto_repair_delay = 50 * time.Millisecond
	t.Cleanup(func() { atproto_repair_delay = saved })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"

	conn, _, err := websocket.Dial(ctx, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	var kinds []string
	for len(kinds) < 3 {
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("THE POINT: the missed account never reached the relay: %v (%v)", err, kinds)
		}
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		switch {
		case event.RepoIdentity != nil && event.RepoIdentity.Did == did:
			kinds = append(kinds, "#identity")
		case event.RepoAccount != nil && event.RepoAccount.Did == did:
			kinds = append(kinds, "#account")
		case event.RepoSync != nil && event.RepoSync.Did == did:
			kinds = append(kinds, "#sync")
		}
	}
	if strings.Join(kinds, " ") != "#identity #account #sync" {
		t.Errorf("events = %v", kinds)
	}
}

// TestAtprotoTakedownUnderTheWriter: a takedown waits for the repository's
// writer, which an activation holds from reading the account to telling the
// relays, so the two reach the stream in the order they were made.
func TestAtprotoTakedownUnderTheWriter(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	events := len(stream_events(t, 0))
	release := repository_lock(alice, "b1")
	done := make(chan struct{})
	go func() {
		atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
		close(done)
	}()
	select {
	case <-done:
		release()
		t.Fatal("THE POINT: the takedown was made while the repository's writer was held")
	case <-time.After(300 * time.Millisecond):
	}
	if atproto_down(account_hosted_get(alice, "b1")) || len(stream_events(t, 0)) != events {
		release()
		t.Fatal("THE POINT: the takedown changed the account or told the relays while the writer was held")
	}
	release()
	<-done
	if !atproto_down(account_hosted_get(alice, "b1")) {
		t.Error("the takedown was not made once the writer was free")
	}
}

// TestAtprotoTakedownStanding: a takedown changes the account's status alone,
// whatever the row it is given held, so a deactivation made since stands; and
// the relays are told the account's standing after it: restored while
// deactivated, it is still not active.
func TestAtprotoTakedownStanding(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	stale := account_hosted_get(alice, "b1")
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	atproto_takedown(alice, stale, true)
	if row := account_hosted_get(alice, "b1"); !atproto_down(row) || !atproto_deactivated(row) {
		t.Errorf("THE POINT: taken down from an earlier row, the account is down %v and deactivated %v", atproto_down(row), atproto_deactivated(row))
	}
	atproto_takedown(alice, stale, false)
	if row := account_hosted_get(alice, "b1"); atproto_down(row) || !atproto_deactivated(row) {
		t.Errorf("THE POINT: restored from an earlier row, the account is down %v and deactivated %v", atproto_down(row), atproto_deactivated(row))
	}
	if standing := xrpc_test_standing(t); standing == nil || standing.Active || standing.Status == nil || *standing.Status != "deactivated" {
		t.Errorf("THE POINT: restored while deactivated, the relays are told %+v", standing)
	}
}

// TestAtprotoAnnounceTakenDown: an account the repair listed as active and
// that was taken down before its turn is not announced as active after the
// takedown's event.
func TestAtprotoAnnounceTakenDown(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	held := atproto_active()
	if len(held) != 1 {
		t.Fatalf("CONTROL: %d accounts active", len(held))
	}
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	events := len(stream_events(t, 0))
	atproto_announce(held[0])
	if n := len(stream_events(t, 0)) - events; n != 0 {
		t.Errorf("THE POINT: an account taken down was announced after its takedown: %d events", n)
	}
}

// TestAtprotoKeysAtOnce: a second replacement of the signing key waits for
// the first to keep its key before naming one to the directory, so the key
// the server keeps is the one the identity names.
func TestAtprotoKeysAtOnce(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	held := keypair_get(alice, "b1", key_signing).Public
	named := func() any {
		methods, _ := plc.last(did)["verificationMethods"].(map[string]any)
		return methods["atproto"]
	}
	// The writer held, the first replacement names its key and waits to
	// keep it.
	release := repository_lock(alice, "b1")
	results := make(chan error, 2)
	go func() { results <- atproto_keys_replaced(ctx, alice, "b1") }()
	for deadline := time.Now().Add(10 * time.Second); named() == held; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			release()
			t.Fatal("CONTROL: the first replacement did not reach the directory")
		}
	}
	first := named()
	go func() { results <- atproto_keys_replaced(ctx, alice, "b1") }()
	time.Sleep(300 * time.Millisecond)
	if second := named(); second != first {
		release()
		<-results
		<-results
		t.Fatalf("THE POINT: a second replacement named its key to the directory while the first's was not yet kept")
	}
	release()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if kept := keypair_get(alice, "b1", key_signing).Public; kept != named() || kept == first {
		t.Errorf("THE POINT: the server keeps %s, the identity names %v, the first replacement named %v", kept, named(), first)
	}
}

// TestAtprotoRecoveryAnswerLost: a recovery key the directory took but
// answered as failed is kept all the same, since the identity lists it, and
// its private half is given to the user: the identity no longer lists the key
// kept before, so throwing the new one away would leave the user none.
func TestAtprotoRecoveryAnswerLost(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.lossy = true })
	made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	plc.set(func(f *plc_fake) { f.lossy = false })
	if err != nil {
		t.Fatalf("THE POINT: a recovery key the directory took, its answer lost: %v", err)
	}
	given := sl_decode_map(made)
	public, _ := given["public"].(string)
	if private, _ := given["private"].(string); private == "" {
		t.Error("THE POINT: the private half was not given")
	}
	if kept := keypair_get(alice, "b1", key_recovery); kept == nil || kept.Public != public {
		t.Errorf("THE POINT: the key kept = %+v, want %s", kept, public)
	}
	listed := false
	for _, key := range object_strings(plc.last(did)["rotationKeys"]) {
		listed = listed || key == public
	}
	if !listed {
		t.Errorf("CONTROL: the identity does not list the new key: %v", plc.last(did)["rotationKeys"])
	}
}

// TestAtprotoSyncReposPassedBy: a page of listRepos whose every row is passed
// by - an identity registered with no repository - still answers, with a
// cursor past it from which the next page goes on.
func TestAtprotoSyncReposPassedBy(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	// The least identifier there can be, so it sorts first.
	ghost := "did:plc:222222222222222222222222"
	atproto_register(ghost, "ghost", alice)
	w, page := atproto_json(t, "/xrpc/com.atproto.sync.listRepos?limit=1")
	if repos, _ := page["repos"].([]any); w.Code != http.StatusOK || page["cursor"] != ghost || len(repos) != 0 {
		t.Errorf("THE POINT: a page passed by whole = %d %v", w.Code, page)
	}
	_, next := atproto_json(t, "/xrpc/com.atproto.sync.listRepos?limit=1&cursor="+ghost)
	if repos, _ := next["repos"].([]any); len(repos) != 1 || repos[0].(map[string]any)["did"] != did {
		t.Errorf("the page after = %v", next)
	}
}

// TestAtprotoSyncRepoIdle: an archive to a client that stops reading gives up
// once a write has waited git_idle, giving back its place among the
// repository's readers and the read it holds open.
func TestAtprotoSyncRepoIdle(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	// Some 8 MB of records, each its own, far past what the connection's
	// buffers hold.
	var ops []repository_operation
	for i := range 4000 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3idle%04d", i), fmt.Sprintf("%04d %s", i, strings.Repeat("x", 2000))))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{}, 1)
	server := git_band_serve(t, func(c *gin.Context) {
		atproto_sync_repo(c)
		done <- struct{}{}
	})
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.(*net.TCPConn).SetReadBuffer(32 << 10)
	if _, err := conn.Write([]byte("GET /pack?did=" + did + " HTTP/1.1\r\nHost: test\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	// The archive begins, and the client reads nothing more.
	status := make([]byte, 12)
	if _, err := io.ReadFull(conn, status); err != nil || string(status) != "HTTP/1.1 200" {
		t.Fatalf("CONTROL: getRepo began %q %v", status, err)
	}
	started := time.Now()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("THE POINT: getRepo is still writing 15s after a 1s git_idle to a client that stopped reading")
	}
	if waited := time.Since(started); waited < 500*time.Millisecond {
		t.Errorf("CONTROL: the archive ended %v after the client stopped reading, before any write waited", waited)
	}
	repository_readers_lock.Lock()
	readers := repository_readers[repository_tree_key(alice, "b1")]
	repository_readers_lock.Unlock()
	if readers != 0 {
		t.Errorf("THE POINT: %d places among the readers still taken", readers)
	}
}

// TestAtprotoSyncRepoPaced: an archive to a client that keeps reading, but
// slower than the pace an archive must keep, gives up once it falls behind,
// though no one write waits git_idle, giving back its place among the
// repository's readers and the read it holds open.
func TestAtprotoSyncRepoPaced(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	var ops []repository_operation
	for i := range 4000 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3pace%04d", i), fmt.Sprintf("%04d %s", i, strings.Repeat("x", 2000))))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	grace, rate := atproto_archive_grace, atproto_archive_rate
	atproto_archive_grace, atproto_archive_rate = time.Second, 1<<20
	t.Cleanup(func() { atproto_archive_grace, atproto_archive_rate = grace, rate })
	done := make(chan struct{}, 1)
	server := git_band_serve(t, func(c *gin.Context) {
		atproto_sync_repo(c)
		done <- struct{}{}
	})
	// Past any one write's wait behind a client reading steadily.
	git_idle = 30 * time.Second
	t.Cleanup(func() { git_idle = time.Second })
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.(*net.TCPConn).SetReadBuffer(32 << 10)
	if _, err := conn.Write([]byte("GET /pack?did=" + did + " HTTP/1.1\r\nHost: test\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	// Some 40 KB a second, a read every 50 ms: no write waits git_idle, and
	// some 8 MB would take minutes.
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		buffer := make([]byte, 2<<10)
		for {
			if _, err := conn.Read(buffer); err != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("THE POINT: getRepo is still writing 15s on to a client reading at 40 KB/s, with a 1 MB/s pace and a 1s grace")
	}
	conn.Close()
	<-reading
	repository_readers_lock.Lock()
	readers := repository_readers[repository_tree_key(alice, "b1")]
	repository_readers_lock.Unlock()
	if readers != 0 {
		t.Errorf("THE POINT: %d places among the readers still taken", readers)
	}
}

// TestRestoreBlueskyWaits: a Bluesky account restored onto this server's
// domain while the directory cannot take the move keeps its keys, waiting
// deactivated, and moves once the directory takes it; one whose answer was
// lost moves at once; one the directory refuses for good is given up.
func TestRestoreBlueskyWaits(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	ctx := context.Background()
	did := atproto_did(account_hosted_get(alice, "b1"))
	away := func() {
		t.Helper()
		restore_test_away(t, alice, did)
	}
	moved := func() bool {
		row := account_hosted_get(alice, "b1")
		services, _ := plc.last(did)["services"].(map[string]any)
		pds, _ := services["atproto_pds"].(map[string]any)
		user, _, _ := atproto_identity(did)
		return row != nil && !atproto_deactivated(row) && account_data(row)["domain"] == "example.com" && row_string(row, "identifier") == "alice.example.com" && pds["endpoint"] == atproto_endpoint("example.com") && user != nil
	}
	due := func() {
		networks_database().exec("update operations set next=0")
		plc_resend(ctx)
	}

	away()
	plc.set(func(f *plc_fake) { f.down = true })
	restore_hosted(alice.UID)
	row := account_hosted_get(alice, "b1")
	if row == nil || !atproto_deactivated(row) || keypair_get(alice, "b1", key_rotation) == nil || account_data(row)["domain"] != "old.example" {
		t.Fatalf("THE POINT: an account whose move the directory could not take = %v", row)
	}
	due()
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_deactivated(row) {
		t.Fatalf("THE POINT: tried again with the directory still failing, the account = %v", row)
	}
	plc.set(func(f *plc_fake) { f.down = false })
	due()
	if !moved() {
		t.Errorf("THE POINT: once the directory took the move, the account = %v", account_hosted_get(alice, "b1"))
	}
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 0 {
		t.Errorf("%d operations kept after the move", n)
	}

	away()
	plc.set(func(f *plc_fake) { f.lossy = true })
	restore_hosted(alice.UID)
	plc.set(func(f *plc_fake) { f.lossy = false })
	if !moved() {
		t.Errorf("THE POINT: the move the directory took, its answer lost, left the account = %v", account_hosted_get(alice, "b1"))
	}

	away()
	if repository_get(alice, "b1") == nil {
		t.Fatal("CONTROL: the account has no repository to give up")
	}
	bluesky_plc = plc_refusing(t, plc).URL
	restore_hosted(alice.UID)
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil {
		t.Error("an account whose move the directory refused was kept")
	}
	if repository_get(alice, "b1") != nil {
		t.Error("THE POINT: the account the restore gave up left its repository")
	}
}

// restore_test_away leaves alice's b1 as it stood on a domain this server
// does not serve, its identity naming that domain's server, and none of her
// handles here.
func restore_test_away(t *testing.T, alice *User, did string) {
	t.Helper()
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["alsoKnownAs"] = []any{"at://alice.old.example"}
		op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint("old.example")}}
	}); err != nil {
		t.Fatal(err)
	}
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"domain": "old.example"}); err != nil {
		t.Fatal(err)
	}
	db_open("db/users.db").exec("delete from handles where user=?", alice.UID)
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
}

// restore_test_waiting restores alice's b1 from old.example while the
// directory cannot take its move, so it waits to move here (restore_wait).
func restore_test_waiting(t *testing.T, alice *User, plc *plc_fake, did string) {
	t.Helper()
	restore_test_away(t, alice, did)
	plc.set(func(f *plc_fake) { f.down = true })
	restore_hosted(alice.UID)
	plc.set(func(f *plc_fake) { f.down = false })
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || repository_get(alice, "b1") == nil {
		t.Fatalf("CONTROL: the account does not wait to move, with its repository: %v", row)
	}
}

// TestRestoreBlueskyWaitingNotHeld: an account restored here and waiting to
// move is not this server's to change or end while the old server holds its
// identity with the same rotation key: its signing key is not replaced nor a
// recovery key added, and removing it ends nothing of its identity and tells
// the relays nothing, while its row, keys, repository and the move kept for
// the directory go.
func TestRestoreBlueskyWaitingNotHeld(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	restore_test_waiting(t, alice, plc, did)
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 1 {
		t.Fatalf("CONTROL: %d operations kept for the move", n)
	}

	before := json_encode(plc.last(did))
	signing := keypair_get(alice, "b1", key_signing).Public
	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
		t.Error("THE POINT: the signing key of an account waiting to move was replaced")
	}
	if json_encode(plc.last(did)) != before || keypair_get(alice, "b1", key_signing).Public != signing {
		t.Error("THE POINT: replacing the key changed the identity of an account waiting to move")
	}
	if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
		t.Error("THE POINT: a recovery key was added to an account waiting to move")
	}
	if json_encode(plc.last(did)) != before || keypair_get(alice, "b1", key_recovery) != nil {
		t.Error("THE POINT: a recovery key changed the identity of an account waiting to move")
	}

	events := stream_last()
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
		t.Error("THE POINT: removing an account waiting to move tombstoned the identity the old server holds")
	}
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 0 {
		t.Errorf("THE POINT: %d operations kept for the removed account", n)
	}
	if stream_last() != events {
		t.Error("THE POINT: removing an account waiting to move told the relays")
	}
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil || repository_get(alice, "b1") != nil {
		t.Error("THE POINT: the removed account left its row, keys or repository")
	}
	if handle_get(server_domain(), "alice") != nil {
		t.Error("THE POINT: the name the restore reserved for the removed account is still reserved")
	}
}

// TestRestoreBlueskyNameShared: removing an account waiting to move keeps the
// name its restore reserved while another of the user's hosted accounts is on
// it, as a fediverse account restored onto the same name is: freeing the name
// would remove that account too.
func TestRestoreBlueskyNameShared(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	restore_test_waiting(t, alice, plc, did)
	if handle_get(server_domain(), "alice") == nil {
		t.Fatal("CONTROL: the restore reserved no name")
	}
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f1', 'fediverse', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account was not removed")
	}
	if handle_get(server_domain(), "alice") == nil || account_hosted_get(alice, "f1") == nil {
		t.Error("THE POINT: removing the account freed a name another account is on, and that account with it")
	}
}

// restore_test_taken leaves alice's b1 waiting to move onto alice@example.com
// after she released that name and root took it with an account of his on
// it; alice is an administrator, who may release any name.
func restore_test_taken(t *testing.T) (*User, *User, *plc_fake, string) {
	t.Helper()
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_waiting(t, alice, plc, did)
	return alice, restore_test_take_name(t, alice), plc, did
}

// restore_test_take_name has alice, an administrator, who may release any
// name, release alice@example.com, and root take it with an account of his
// on it.
func restore_test_take_name(t *testing.T, alice *User) *User {
	t.Helper()
	db_open("db/users.db").exec("update users set role='administrator' where uid=?", alice.UID)
	alice.Role = "administrator"
	if err := handle_release(alice, "example.com", "alice"); err != nil {
		t.Fatal(err)
	}
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	db := db_user(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('r1', 'fediverse', '', '@alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	db.close()
	return root
}

// restore_test_untouched checks root still holds alice@example.com with his
// account on it.
func restore_test_untouched(t *testing.T, root *User, name string) {
	t.Helper()
	if h := handle_get("example.com", "alice"); h == nil || h.User != root.UID || account_hosted_get(root, "r1") == nil {
		t.Errorf("THE POINT: %s took the name another user reserved since, or his account on it", name)
	}
}

// TestRestoreBlueskyNameTakenRemoved: removing an account waiting to move
// whose name was released and reserved by another user since leaves that
// user's name and account as they are.
func TestRestoreBlueskyNameTakenRemoved(t *testing.T) {
	alice, root, _, _ := restore_test_taken(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account was not removed")
	}
	restore_test_untouched(t, root, "removing the account")
}

// TestRestoreBlueskyNameTakenRetried: a try of the move of an account whose
// name was released and reserved by another user since gives the account up
// without moving its identity onto that name, and leaves the name and its
// account as they are.
func TestRestoreBlueskyNameTakenRetried(t *testing.T) {
	alice, root, plc, did := restore_test_taken(t)
	plc_test_resend()
	services, _ := plc.last(did)["services"].(map[string]any)
	if pds, _ := services["atproto_pds"].(map[string]any); pds["endpoint"] != atproto_endpoint("old.example") || slices.Contains(object_strings(plc.last(did)["alsoKnownAs"]), "at://alice.example.com") {
		t.Errorf("THE POINT: the identity was moved onto a name another user reserved: %v", plc.last(did))
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Error("the account that cannot move onto its name was not given up")
	}
	restore_test_untouched(t, root, "trying the move again")
}

// restore_test_moved restores alice's b1 from old.example while the
// directory takes the move but its answer and the read after are lost, so
// the account waits though its identity names this server already.
func restore_test_moved(t *testing.T, alice *User, plc *plc_fake, did string) {
	t.Helper()
	restore_test_away(t, alice, did)
	plc.set(func(f *plc_fake) { f.blind = true })
	restore_hosted(alice.UID)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	services, _ := plc.last(did)["services"].(map[string]any)
	if pds, _ := services["atproto_pds"].(map[string]any); !atproto_restoring(account_hosted_get(alice, "b1")) || pds["endpoint"] != atproto_endpoint("example.com") {
		t.Fatalf("CONTROL: the account does not wait with its identity moved here: %v", account_hosted_get(alice, "b1"))
	}
}

// restore_test_kept checks alice's b1 still waits with what it needs to be
// this server's account once it has a name: its keys and repository.
func restore_test_kept(t *testing.T, alice *User, name string) {
	t.Helper()
	row := account_hosted_get(alice, "b1")
	if row == nil || !atproto_restoring(row) || keypair_get(alice, "b1", key_rotation) == nil || keypair_get(alice, "b1", key_signing) == nil || repository_get(alice, "b1") == nil {
		t.Errorf("THE POINT: %s, the account whose identity names this server was given up, or lost its keys or repository", name)
	}
}

// TestRestoreBlueskyNameTakenMoved: an account whose identity names this
// server already, a move taken with its answer lost, is not given up when
// its name is released and taken by another user since: tried again, it
// waits, keys, repository and all, and is not made the account of that
// name; carried again, it is kept waiting too.
func TestRestoreBlueskyNameTakenMoved(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_moved(t, alice, plc, did)
	root := restore_test_take_name(t, alice)

	plc_test_resend()
	restore_test_kept(t, alice, "tried again")
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 1 {
		t.Errorf("THE POINT: the waiting account's move is no longer tried: %d operations", n)
	}
	unlock := plc_hold(alice, "b1")
	moved := restore_moved(context.Background(), alice, "b1", did, "alice")
	unlock()
	if moved || networks_database().integer("select count(*) from identities where did=?", did) != 0 {
		t.Error("THE POINT: the account was made the account of a name another user reserved")
	}
	restore_test_untouched(t, root, "trying the move again")

	if !restore_carry(alice, account_hosted_get(alice, "b1"), "alice", false) {
		t.Error("THE POINT: carried again without its name, the account whose identity names this server was given up")
	}
	restore_test_kept(t, alice, "carried again")
	restore_test_untouched(t, root, "carrying the account again")
}

// TestRestoreBlueskyCarryNameTaken: carrying an account onto a name another
// user holds moves nothing: its identity, the old server's still, stays as
// it is, and the account is given up.
func TestRestoreBlueskyCarryNameTaken(t *testing.T) {
	alice, root, plc, did := restore_test_taken(t)
	before := json_encode(plc.last(did))
	if restore_carry(alice, account_hosted_get(alice, "b1"), "alice", false) {
		t.Error("an account whose identity is the old server's was kept without its name")
	}
	if json_encode(plc.last(did)) != before {
		t.Errorf("THE POINT: the identity was moved onto a name another user holds: %v", plc.last(did))
	}
	restore_test_untouched(t, root, "carrying the account")
}

// TestRestoreBlueskyRemovedMoved: removing an account that waits though its
// identity names this server already ends that identity, as any account of
// this server's removed does, rather than leaving it naming this server with
// no account and no keys.
func TestRestoreBlueskyRemovedMoved(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_moved(t, alice, plc, did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account was not removed")
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: the identity naming this server was left as it was, its account and keys gone: %v", kind)
	}
}

// TestRestoreBlueskyPendingKey: a signing key a replacement left pending on
// the old server, restored with the account, is not settled while the
// account waits to move, its identity the old server's; once moved, it is
// settled, the identity naming it.
func TestRestoreBlueskyPendingKey(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	signing := keypair_get(alice, "b1", key_signing).Public
	pending := atproto_test_pending(t, alice, plc)
	restore_test_waiting(t, alice, plc, did)
	unlock := plc_hold(alice, "b1")
	err := atproto_key_settle(context.Background(), alice, "b1")
	unlock()
	if err == nil || keypair_get(alice, "b1", key_signing).Public != signing || keypair_get(alice, "b1", key_pending) == nil {
		t.Errorf("THE POINT: the pending key of an account waiting to move was settled: %v", err)
	}
	plc_test_resend()
	if row := account_hosted_get(alice, "b1"); row == nil || atproto_restoring(row) {
		t.Fatalf("CONTROL: the account did not move: %v", row)
	}
	if keypair_get(alice, "b1", key_signing).Public != pending.Public || keypair_get(alice, "b1", key_pending) != nil {
		t.Error("THE POINT: once the account moved, its pending key, which the identity names, was not settled")
	}
}

// TestRestoreBlueskyRemovedWhileMoving: a removal of an account waiting to
// move that comes while a try of the move is making the account this
// server's waits for it, and then removes the account as this server's: its
// identity ended and no registration of it left.
func TestRestoreBlueskyRemovedWhileMoving(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	restore_test_waiting(t, alice, plc, did)
	networks_database().exec("update operations set next=0")
	// The directory takes the move, and making the account this server's
	// waits for the repository's writer, held here.
	release := repository_lock(alice, "b1")
	moving := make(chan struct{})
	go func() {
		defer close(moving)
		plc_resend(context.Background())
	}()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		services, _ := plc.last(did)["services"].(map[string]any)
		if pds, _ := services["atproto_pds"].(map[string]any); pds["endpoint"] == atproto_endpoint("example.com") {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("CONTROL: the directory did not take the move")
		}
	}
	time.Sleep(100 * time.Millisecond)
	removing := make(chan error, 1)
	go func() {
		_, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		removing <- err
	}()
	time.Sleep(300 * time.Millisecond)
	release()
	<-moving
	if err := <-removing; err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account was not removed")
	}
	if n := networks_database().integer("select count(*) from identities where did=?", did); n != 0 {
		t.Error("THE POINT: the account removed while it moved is still registered")
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: the identity moved here before the account was removed was not ended: %v", kind)
	}
}

// TestRestoreBlueskyGivenUp: an account waiting to move whose move the
// directory refuses for good on a later try is given up whole: its row, keys
// and repository.
func TestRestoreBlueskyGivenUp(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_waiting(t, alice, plc, did)
	bluesky_plc = plc_refusing(t, plc).URL
	networks_database().exec("update operations set next=0")
	plc_resend(context.Background())
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil {
		t.Fatal("CONTROL: an account whose move the directory refused was kept")
	}
	if repository_get(alice, "b1") != nil {
		t.Error("THE POINT: the account given up left its repository")
	}
	if n := db_user_brief(alice, "networks").integer("select count(*) from records where account='b1'"); n != 0 {
		t.Errorf("THE POINT: the account given up left %d records", n)
	}
	if handle_get(server_domain(), "alice") != nil {
		t.Error("the name the restore reserved for the account given up is still reserved")
	}
}
