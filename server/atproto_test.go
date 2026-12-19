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
	"runtime"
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
	// forbidden refuses a read of the last operation, as a cache in front
	// of the directory may.
	forbidden bool
	// hook, when set, is called with each identity asked after, before it
	// is answered.
	hook func(did string)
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
		if f.hook != nil {
			f.hook(did)
		}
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
		case r.Method == "GET" && len(parts) == 3 && parts[1] == "log" && parts[2] == "last" && f.forbidden:
			http.Error(w, "forbidden", http.StatusForbidden)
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
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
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

// atproto_repair_cancel stops a scheduled repair, and forgets the hosts it was
// for.
func atproto_repair_cancel() {
	atproto_repair_lock.Lock()
	defer atproto_repair_lock.Unlock()
	if atproto_repair_timer != nil {
		atproto_repair_timer.Stop()
		atproto_repair_timer = nil
	}
	atproto_repair_hosts = map[string]bool{}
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

// stream_kept reads up to a hundred frames after a sequence, of every host.
func stream_kept(after int64) []map[string]any {
	rows, _ := networks_database().rows("select sequence, body from firehose where sequence>? order by sequence limit 100", after)
	return rows
}

// stream_events decodes every frame on the stream after a sequence.
func stream_events(t *testing.T, after int64) []*events.XRPCStreamEvent {
	t.Helper()
	var out []*events.XRPCStreamEvent
	for _, row := range stream_kept(after) {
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

// atproto_thread is a Starlark thread of an app allowed to act as b1, in a
// request that has passed the step-up removing a hosted account asks for
// (reauthentication_mark).
func atproto_thread(alice *User) *sl.Thread {
	app := create_external_app("app2")
	permission_grant(alice, app.id, "account:b1")
	permission_grant(alice, app.id, "accounts/write")
	permission_grant(alice, app.id, "accounts/read")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	reauthentication_mark(thread)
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
	// Asked through another domain the server answers, the handle is
	// answered as one elsewhere is.
	there := atproto_request(t, "other.example", "/xrpc/com.atproto.identity.resolveHandle?handle=alice.example.com")
	elsewhere := atproto_request(t, "other.example", "/xrpc/com.atproto.identity.resolveHandle?handle=nobody.example.org")
	if there.Code != 400 || there.Body.String() != elsewhere.Body.String() {
		t.Errorf("THE POINT: a handle here asked through another domain = %d %s, one elsewhere = %s", there.Code, there.Body.String(), elsewhere.Body.String())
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
		t.Errorf("CONTROL: listRepos through the account's own host = %v", repos)
	}
	// Asked through another domain the server answers, the account is not
	// listed.
	var listed map[string]any
	json.Unmarshal(atproto_request(t, "other.example", "/xrpc/com.atproto.sync.listRepos").Body.Bytes(), &listed)
	if list, ok := listed["repos"].([]any); !ok || len(list) != 0 {
		t.Errorf("THE POINT: listRepos through another domain = %v", listed)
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
	// Every read of the repository, by its identifier or its handle, asked
	// through another domain the server answers, is answered as for a
	// repository this server does not hold; through the account's own host
	// it is answered.
	blob, err := repository_blob_store(alice, "b1", []byte("\x89PNG\r\n\x1a\nimage"), "image/png")
	if err != nil {
		t.Fatal(err)
	}
	for _, read := range []struct{ path, name, unknown string }{
		{"/xrpc/com.atproto.repo.describeRepo?repo=%s", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.repo.describeRepo?repo=%s", "alice.example.com", "nobody.example.org"},
		{"/xrpc/com.atproto.repo.getRecord?repo=%s&collection=app.bsky.actor.profile&rkey=self", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.repo.getRecord?repo=%s&collection=app.bsky.actor.profile&rkey=self", "alice.example.com", "nobody.example.org"},
		{"/xrpc/com.atproto.repo.listRecords?repo=%s&collection=app.bsky.actor.profile", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.getRepo?did=%s", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.getLatestCommit?did=%s", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.getRepoStatus?did=%s", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.getRecord?did=%s&collection=app.bsky.actor.profile&rkey=self", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.getBlob?did=%s&cid=" + blob, did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.sync.listBlobs?did=%s", did, "did:plc:nobodynobodynobodynobody"},
	} {
		if w := atproto_request(t, "example.com", fmt.Sprintf(read.path, read.name)); w.Code != http.StatusOK {
			t.Errorf("CONTROL: %s through the account's own host = %d %.200q", fmt.Sprintf(read.path, read.name), w.Code, w.Body.String())
		}
		there := atproto_request(t, "other.example", fmt.Sprintf(read.path, read.name))
		absent := atproto_request(t, "other.example", fmt.Sprintf(read.path, read.unknown))
		if there.Code == http.StatusOK || there.Code != absent.Code || there.Body.String() != absent.Body.String() {
			t.Errorf("THE POINT: %s through another domain = %d %.200q, a repository not here = %d %.200q", fmt.Sprintf(read.path, read.name), there.Code, there.Body.String(), absent.Code, absent.Body.String())
		}
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.nothing.here"); w.Code != 501 {
		t.Errorf("an unknown method: %d", w.Code)
	}
}

// TestAtprotoQuietByHandle: the repository of a user closing their account,
// or suspended, answers by its handle as by its identifier, as one this
// server does not hold, and its handle resolves neither at its host nor
// through resolveHandle; nor does a domain the user runs whose account took
// the domain itself as its handle. While the user is active each answers.
// The handle hosts keep their certificates either way.
func TestAtprotoQuietByHandle(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	route_normalise_domain(t, "alice.example")
	if _, err := route_create("alice.example", "", "app", "feeds", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b2', 'bluesky', '', 'alice.example', ?, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "boss", "domain": "alice.example", "apex": true, "did": "did:plc:b2"}))
	reads := []struct{ path, name, unknown string }{
		{"/xrpc/com.atproto.repo.describeRepo?repo=%s", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.repo.describeRepo?repo=%s", "alice.example.com", "nobody.example.com"},
		{"/xrpc/com.atproto.repo.getRecord?repo=%s&collection=app.bsky.actor.profile&rkey=self", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.repo.getRecord?repo=%s&collection=app.bsky.actor.profile&rkey=self", "alice.example.com", "nobody.example.com"},
		{"/xrpc/com.atproto.repo.listRecords?repo=%s&collection=app.bsky.actor.profile", did, "did:plc:nobodynobodynobodynobody"},
		{"/xrpc/com.atproto.repo.listRecords?repo=%s&collection=app.bsky.actor.profile", "alice.example.com", "nobody.example.com"},
	}
	resolutions := []struct{ host, path, unknown string }{
		{"alice.example.com", "/.well-known/atproto-did", "nobody.example.com"},
		{"alice.example", "/.well-known/atproto-did", "nobody.example"},
		{"example.com", "/xrpc/com.atproto.identity.resolveHandle?handle=alice.example.com", ""},
	}
	for _, read := range reads {
		if w := atproto_request(t, "example.com", fmt.Sprintf(read.path, read.name)); w.Code != http.StatusOK {
			t.Errorf("CONTROL: %s while active = %d %.200q", fmt.Sprintf(read.path, read.name), w.Code, w.Body.String())
		}
	}
	for _, r := range resolutions {
		if w := atproto_request(t, r.host, r.path); w.Code != http.StatusOK {
			t.Errorf("CONTROL: %s at %s while active = %d %.200q", r.path, r.host, w.Code, w.Body.String())
		}
	}
	certified := func() bool {
		return handle_host_answers("alice.example.com") && atproto_handle_base("alice.example.com") == "example.com" && handle_host_answers("alice.example")
	}
	if !certified() {
		t.Error("CONTROL: the handle host's certificate is not asked for while active")
	}

	for _, state := range []struct{ name, status, suspended string }{
		{"closing", "closing", "0"},
		{"suspended", "active", "1"},
	} {
		db_open("db/users.db").exec("update users set status=?, suspended=? where uid=?", state.status, state.suspended, alice.UID)
		// The handle host keeps its certificate, good when the user returns,
		// though nothing is answered at it meanwhile.
		if !certified() {
			t.Errorf("THE POINT: the handle host's certificate is not asked for while the user is %s", state.name)
		}
		for _, read := range reads {
			here := atproto_request(t, "example.com", fmt.Sprintf(read.path, read.name))
			absent := atproto_request(t, "example.com", fmt.Sprintf(read.path, read.unknown))
			if here.Code == http.StatusOK || here.Code != absent.Code || here.Body.String() != absent.Body.String() {
				t.Errorf("THE POINT: %s while %s = %d %.200q, a repository not here = %d %.200q", fmt.Sprintf(read.path, read.name), state.name, here.Code, here.Body.String(), absent.Code, absent.Body.String())
			}
		}
		for _, r := range resolutions {
			host, path := r.host, r.path
			if r.unknown != "" {
				host = r.unknown
			} else {
				path = "/xrpc/com.atproto.identity.resolveHandle?handle=nobody.example.com"
			}
			here := atproto_request(t, r.host, r.path)
			absent := atproto_request(t, host, path)
			if here.Code == http.StatusOK || here.Code != absent.Code || here.Body.String() != absent.Body.String() {
				t.Errorf("THE POINT: %s at %s while %s = %d %.200q, a handle not here = %d %.200q", r.path, r.host, state.name, here.Code, here.Body.String(), absent.Code, absent.Body.String())
			}
		}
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
	hour, day := atproto_budget_used("example.com")
	if hour != 6 || day != 6 {
		t.Errorf("budget used = %d %d, want 6 6", hour, day)
	}
}

// TestAtprotoSubscribeAfterQuiet: a relay resuming from the last event it was
// sent, after every event has aged out of the stream, is not told its cursor
// is ahead of it, though the clock is behind it, and is sent the next event;
// a cursor past the last event given still is. The clean-up keeps the last
// event of each host, which the cursor is judged by.
func TestAtprotoSubscribeAfterQuiet(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	given := stream_last()
	// Quiet past stream_age: the clean-up takes every event but the host's
	// last.
	age := stream_age
	stream_age = -60
	stream_cleanup()
	stream_age = age
	if row, _ := networks_database().row("select count(*) as n, max(sequence) as last from firehose"); row_int(row, "n") != 1 || row_int(row, "last") != given {
		t.Fatalf("THE POINT: the stream holds %d events, the last %d, want the host's last, %d", row_int(row, "n"), row_int(row, "last"), given)
	}
	// A clock behind the numbers given, as one set back: the time is no
	// guide to what the host told.
	saved_clock := stream_clock
	stream_clock = func() int64 { return 0 }
	t.Cleanup(func() { stream_clock = saved_clock })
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

	// Subscribed through the host the account is reached at.
	resumed, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(given, 10), &websocket.DialOptions{Host: "example.com"})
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

	ahead, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(max(stream_last(), stream_clock())+86400000, 10), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ahead.Close(websocket.StatusNormalClosure, "")
	if event := read(ahead); event.Error == nil || event.Error.Error != "FutureCursor" {
		t.Fatalf("ahead frame = %+v", event)
	}
}

// TestStreamCleanupSurvivesARefusedWrite: the hourly clean-up writes in the
// background form, so a stream it cannot clean is reported, not a panic that
// ends the manager and every later repair with it.
func TestStreamCleanupSurvivesARefusedWrite(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	if row, _ := networks_database().row("select count(*) as n from firehose"); row_int(row, "n") < 2 {
		t.Fatalf("CONTROL: the stream holds %d events, none for the clean-up to take", row_int(row, "n"))
	}
	networks_database().exec("create trigger refuse_cleanup before delete on firehose begin select raise(abort, 'refused'); end")
	t.Cleanup(func() { networks_database().exec("drop trigger if exists refuse_cleanup") })
	age := stream_age
	stream_age = -60
	t.Cleanup(func() { stream_age = age })
	defer func() {
		if fault := recover(); fault != nil {
			t.Fatalf("THE POINT: stream_cleanup panicked on a write it was refused: %v", fault)
		}
	}()
	stream_cleanup()
}

// TestAtprotoSubscribe: a subscription from a cursor replays the frames after
// it and then each new one as it happens; a cursor ahead of the stream is
// answered with an error frame. A subscriber is sent only the frames of the
// accounts reached at the host it subscribed through, replayed and live.
func TestAtprotoSubscribe(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	// An account reached at another host the server answers, told of after
	// alice's.
	stranger := "did:plc:" + strings.Repeat("s", 24)
	stream_append(stranger, "other.example", "#identity", map[string]any{"did": stranger, "handle": "stranger.other.example"})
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

	// Subscribed through the host alice's account is reached at.
	here := &websocket.DialOptions{Host: "example.com"}
	conn, _, err := websocket.Dial(ctx, address+"?cursor=0", here)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	first := read(conn)
	if first.RepoIdentity == nil || first.RepoIdentity.Did != did {
		t.Fatalf("CONTROL: first frame = %+v, want alice's identity", first)
	}
	// The subscription listens through its host, and no other.
	if !stream_listened("example.com") || stream_listened("other.example") {
		t.Errorf("THE POINT: listened through alice's host %v, through another %v", stream_listened("example.com"), stream_listened("other.example"))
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
	// The stranger's identity, kept between alice's frames and this commit,
	// is not replayed.
	if event := read(conn); event.RepoCommit == nil || event.RepoCommit.Seq <= seen || len(event.RepoCommit.Ops) != 1 || event.RepoCommit.Ops[0].Path != "app.bsky.feed.post/live" {
		t.Fatalf("THE POINT: the frame after alice's own through her host = %+v, want the live commit and not the stranger's identity", event)
	} else {
		seen = event.RepoCommit.Seq
	}

	// From the present: nothing replayed, the next commit comes, and not the
	// stranger's event told before it.
	fresh, _, err := websocket.Dial(ctx, address, here)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close(websocket.StatusNormalClosure, "")
	stream_append(stranger, "other.example", "#account", map[string]any{"did": stranger, "active": true})
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "next", map[string]any{"$type": "app.bsky.feed.post", "text": "Next", "createdAt": "2026-10-15T00:00:00Z"}, false); err != nil {
		t.Fatal(err)
	}
	if event := read(fresh); event.RepoCommit == nil || event.RepoCommit.Seq <= seen || event.RepoCommit.Ops[0].Path != "app.bsky.feed.post/next" {
		t.Fatalf("THE POINT: the first live frame through alice's host = %+v, want her commit and not the stranger's account", event)
	}

	// Through the stranger's host, from the start: the stranger's frames
	// alone, none of alice's before, between or after them.
	elsewhere, _, err := websocket.Dial(ctx, address+"?cursor=0", &websocket.DialOptions{Host: "other.example"})
	if err != nil {
		t.Fatal(err)
	}
	defer elsewhere.Close(websocket.StatusNormalClosure, "")
	if event := read(elsewhere); event.RepoIdentity == nil || event.RepoIdentity.Did != stranger {
		t.Fatalf("THE POINT: the first frame through another host = %+v, want the stranger's identity and not alice's", event)
	}
	if event := read(elsewhere); event.RepoAccount == nil || event.RepoAccount.Did != stranger {
		t.Fatalf("THE POINT: the second frame through another host = %+v, want the stranger's account and none of alice's commits", event)
	}
	// An event of no host is read through none.
	stream_append(stranger, "", "#identity", map[string]any{"did": stranger, "handle": "stranger.other.example"})
	if rows := stream_after("", 0, 100); len(rows) != 0 {
		t.Errorf("THE POINT: %d frames read through no host", len(rows))
	}
	if rows := stream_after("other.example", 0, 100); len(rows) != 2 {
		t.Errorf("CONTROL: %d frames read through the stranger's host, want 2", len(rows))
	}

	// Ahead of the stream.
	ahead, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(max(stream_last(), stream_clock())+86400000, 10), nil)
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

// TestAtprotoCommitTimeKept: a commit is stamped with the time it is kept on
// the stream, as its number is, not the time it was made before waiting for
// the stream: the difference would show a relay how long it waited, and so
// the other hosts' events it waited behind.
func TestAtprotoCommitTimeKept(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	r := repository_get(alice, "b1")
	after := stream_last()
	stream_lock.Lock()
	written := make(chan error, 1)
	go func() {
		release := repository_lock(alice, "b1")
		defer release()
		_, _, err := repository_write(ctx, r, "app.bsky.feed.post", "kept", map[string]any{"$type": "app.bsky.feed.post", "text": "Kept", "createdAt": "2026-10-15T00:00:00Z"}, false)
		written <- err
	}()
	time.Sleep(300 * time.Millisecond)
	released := time.Now()
	stream_lock.Unlock()
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	var commit *comatproto.SyncSubscribeRepos_Commit
	for _, event := range stream_events(t, after) {
		if event.RepoCommit != nil {
			commit = event.RepoCommit
		}
	}
	if commit == nil {
		t.Fatal("CONTROL: no commit on the stream")
	}
	kept, err := time.Parse(time.RFC3339Nano, commit.Time)
	if err != nil {
		t.Fatal(err)
	}
	if kept.Before(released) {
		t.Errorf("THE POINT: the commit kept after %s is stamped %s, before it", released.UTC().Format(time.RFC3339Nano), commit.Time)
	}
}

// TestAtprotoSubscribeCursorOfAnotherHost: a cursor is ahead of the stream
// through a host past the last event told through it and past the time, not
// past the last of every host: a subscriber sending through one host the
// number of an event it was sent through another is answered as by a server
// holding the first host's accounts alone. The numbers run past the time
// here as on a clock set back; on a sound clock the time is past them all.
func TestAtprotoSubscribeCursorOfAnotherHost(t *testing.T) {
	create_atproto_test_env(t)
	saved_clock, saved_sleep := stream_clock, stream_sleep
	t.Cleanup(func() { stream_clock, stream_sleep = saved_clock, saved_sleep })
	stream_clock = func() int64 { return 1000 }
	stream_sleep = func(time.Duration) {}
	did := "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	stranger := "did:plc:" + strings.Repeat("s", 24)
	here := stream_append(did, "example.com", "#identity", map[string]any{"did": did})
	elsewhere := stream_append(stranger, "other.example", "#identity", map[string]any{"did": stranger})
	if here != 1000 || elsewhere != 1001 {
		t.Fatalf("CONTROL: the events are numbered %d and %d, want 1000 and 1001", here, elsewhere)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"
	read := func(host string, cursor int64) *events.XRPCStreamEvent {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(cursor, 10), &websocket.DialOptions{Host: host})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("through %s from %d: %v", host, cursor, err)
		}
		var event events.XRPCStreamEvent
		if err := event.Deserialize(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return &event
	}

	// Through the stranger's host, the cursor before its event is taken and
	// the event sent.
	if event := read("other.example", here); event.RepoIdentity == nil || event.RepoIdentity.Did != stranger {
		t.Fatalf("CONTROL: through the stranger's host from %d = %+v, want its identity", here, event)
	}
	// Through alice's host, the stranger's number is ahead of the stream.
	if event := read("example.com", elsewhere); event.Error == nil || event.Error.Error != "FutureCursor" {
		t.Errorf("THE POINT: through alice's host from the stranger's number %d = %+v, want FutureCursor", elsewhere, event)
	}
	// Through a host whose accounts have told nothing kept, a cursor no later
	// than the time, as a relay's from before the stream was told host by
	// host, is taken, and the host's next event sent.
	third := "did:plc:" + strings.Repeat("t", 24)
	go func() {
		time.Sleep(300 * time.Millisecond)
		stream_append(third, "third.example", "#identity", map[string]any{"did": third})
	}()
	if event := read("third.example", 999); event.RepoIdentity == nil || event.RepoIdentity.Did != third {
		t.Errorf("THE POINT: through a host that has told nothing from %d, before the time = %+v, want its next event", 999, event)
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
	if given := stream_append(did, "example.com", "#identity", map[string]any{"did": did}); given != 1000 {
		t.Errorf("THE POINT: at the time 1000 the stream numbered an event %d", given)
	}
	if next := stream_append(did, "example.com", "#identity", map[string]any{"did": did}); next != 1001 {
		t.Errorf("the next event in the same moment is %d, want 1001", next)
	}
	// Later, restored from a backup that held none of them.
	clock = 5000
	networks_database().exec("delete from firehose")
	networks_database().exec("update sqlite_sequence set seq=0 where name='firehose'")
	if restored := stream_append(did, "example.com", "#identity", map[string]any{"did": did}); restored != 5000 {
		t.Errorf("THE POINT: restored, the stream numbers its next event %d, want 5000, past the 1001 it gave before", restored)
	}
	// A clock set back does not take the numbers back with it.
	clock = 10
	if next := stream_append(did, "example.com", "#identity", map[string]any{"did": did}); next != 5001 {
		t.Errorf("with the clock set back, the next event is %d, want 5001", next)
	}
}

// TestAtprotoStreamNumbersAreTheTime: an event told in the millisecond the
// last was numbered waits for the next, so each number is the time it was
// kept at. Numbered one past the last, another host's event told just after
// a burst showed the burst to a relay subscribed through that host.
func TestAtprotoStreamNumbersAreTheTime(t *testing.T) {
	create_atproto_test_env(t)
	saved_clock, saved_sleep := stream_clock, stream_sleep
	t.Cleanup(func() { stream_clock, stream_sleep = saved_clock, saved_sleep })
	clock := int64(1000)
	stream_clock = func() int64 { return clock }
	stream_sleep = func(wait time.Duration) { clock += wait.Milliseconds() }
	did := "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	// A burst of one host's events, told in one moment.
	for range 3 {
		if given := stream_append(did, "example.com", "#identity", map[string]any{"did": did}); given != clock {
			t.Errorf("THE POINT: an event kept at the time %d is numbered %d", clock, given)
		}
	}
	if clock != 1002 {
		t.Errorf("CONTROL: the burst ended at the time %d, want 1002", clock)
	}
	// Another host's event in the moment after.
	stranger := "did:plc:" + strings.Repeat("s", 24)
	if given := stream_append(stranger, "other.example", "#identity", map[string]any{"did": stranger}); given != clock || given != 1003 {
		t.Errorf("THE POINT: the other host's event kept at the time %d is numbered %d, want 1003", clock, given)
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

	plc.set(func(f *plc_fake) { f.forbidden = true })
	plc_test_resend()
	plc.set(func(f *plc_fake) { f.forbidden = false })
	waits("the directory refusing to be read")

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
	kept := plc_keep(alice.UID, "b1", did, tombstone, keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("example.com"))
	plc.lock.Unlock()
	<-settling
	if kept != nil {
		t.Fatalf("CONTROL: the tombstone was not kept: %v", kept)
	}
	if keypair_get(alice, "b1", key_pending) != nil {
		t.Fatal("CONTROL: the pending key was not settled")
	}
	tombstone["user"], tombstone["account"] = alice.UID, "b1"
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
		value, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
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
		last = stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "example.com", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"})
	}
	db.exec("delete from firehose")
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "example.com", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != last+1 {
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
	// The steps after bring the rebuilt table to the shape events are kept in.
	db_upgrade_54()
	db.exec("delete from firehose")
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "example.com", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != 42 {
		t.Errorf("after the rebuild and an empty window, the next event is %d, want 42", next)
	}
	// Rebuilt again once the window has emptied it, the table would lose the
	// last number it gave.
	db.exec("delete from firehose")
	atproto_firehose_rebuild(db)
	if next := stream_append("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "example.com", "#identity", map[string]any{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"}); next != 43 {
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
// here carry over, each network's registry naming them theirs - a Bluesky
// account, its identity naming this server already, with nothing asked of
// the directory; restored onto another domain, a Bluesky account moves its
// identity here under the same name, and the others, whose addresses stay
// with their domain, are dropped.
func TestRestoreHosted(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// A server whose registries know nothing of her.
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	plc.lock.Lock()
	held := len(plc.logs[did])
	plc.lock.Unlock()
	restore_test_restored(t, alice)
	if row := account_hosted_get(alice, "b1"); row == nil || atproto_restoring(row) || atproto_deactivated(row) || row_string(row, "identifier") != "alice.example.com" {
		t.Errorf("THE POINT: the Bluesky account on a handle held again = %v", row)
	}
	plc.lock.Lock()
	if len(plc.logs[did]) != held {
		t.Errorf("THE POINT: the identity naming this server already was changed: %d operations after %d", len(plc.logs[did]), held)
	}
	plc.lock.Unlock()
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
	restore_test_restored(t, alice)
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
		_, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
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

	// A relay listening through another host only: the account, sent
	// through its own host alone, is not announced.
	elsewhere := stream_subscribe("other.example")
	atproto_repair(ctx)
	stream_unsubscribe(elsewhere)
	if n := len(stream_events(t, 0)); n != 0 {
		t.Errorf("THE POINT: announced with a relay listening through another host only: %d events", n)
	}

	// A relay listening: the account goes out as it stands.
	listener := stream_subscribe("example.com")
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

// TestAtprotoRepairBudgeted: the accounts a relay lacks are announced within
// the relay's budget, as many as it holds, and the rest are left for the next
// repair, which announces them once the budget frees.
func TestAtprotoRepairBudgeted(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	relay := create_relay_fake(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	dids := []string{atproto_did(account_hosted_get(alice, "b1")), atproto_did(account_hosted_get(root, "c1"))}
	// The relay was not listening when the accounts' events went out.
	networks_database().exec("delete from firehose")
	relay.settle()
	listener := stream_subscribe("example.com")
	defer stream_unsubscribe(listener)
	announced := func() map[string]int {
		out := map[string]int{}
		rows, _ := networks_database().rows("select did from firehose")
		for _, row := range rows {
			out[row_string(row, "did")]++
		}
		return out
	}

	saved, hour := atproto_budget_share, atproto_budget_hour
	atproto_budget_share = 1
	t.Cleanup(func() { atproto_budget_share, atproto_budget_hour = saved, hour })
	asked := func() int {
		relay.lock.Lock()
		defer relay.lock.Unlock()
		return relay.asked
	}

	// The whole budget is room for one account's three events, but a repair
	// takes four fifths of it, as a sourced write does: none goes, and the
	// relay is asked after one account only, the budget refusing.
	atproto_budget_hour = 3
	before := asked()
	atproto_repair(ctx)
	if got := announced(); len(got) != 0 {
		t.Errorf("THE POINT: with four fifths of the budget short of one account, the repair announced %v", got)
	}
	if n := asked() - before; n != 1 {
		t.Errorf("THE POINT: with the budget spent the relay was asked after %d accounts, want the one refused", n)
	}

	// Four fifths of it is room for one account's three events.
	atproto_budget_hour = 4
	atproto_repair(ctx)
	first := announced()
	if len(first) != 1 {
		t.Fatalf("THE POINT: with room for one account, the repair announced %v", first)
	}
	for did := range first {
		relay.hold(did, true)
	}

	atproto_budget_hour = 1500
	atproto_repair(ctx)
	for _, did := range dids {
		if announced()[did] != 3 {
			t.Errorf("THE POINT: once the budget freed, %s is announced %d times, want once", did, announced()[did])
		}
	}
}

// TestAtprotoCrawlAll: at startup and when the owner switches Bluesky on, the
// relay is asked to crawl each host an account is on, and none other, no
// domain being the server's own; with Bluesky off it is not.
func TestAtprotoCrawlAll(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	relay := create_relay_fake(t)

	atproto_crawl_all()
	if crawled := relay.crawls(); len(crawled) != 0 {
		t.Errorf("THE POINT: with no account the relay is asked to crawl %v", crawled)
	}
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	relay.settle()
	atproto_crawl_all()
	if crawled := relay.crawls(); len(crawled) != 1 || crawled[0] != atproto_host("example.com") {
		t.Errorf("THE POINT: at startup the relay is asked to crawl the account's host: %v", crawled)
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
	if len(crawled) != 1 || crawled[0] != atproto_host("example.com") {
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
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/xrpc/com.atproto.sync.subscribeRepos", &websocket.DialOptions{Host: "example.com"})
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

// TestAtprotoSubscribeBounded: the stream holds at most
// stream_subscribers_maximum subscriptions, stream_address_maximum of one
// address and stream_site_maximum of one IPv6 /48; past an address's or a
// /48's a subscription is refused with 429 before its socket is accepted,
// past the server's a newcomer takes the oldest place of the class holding
// the most, never one of a relay holding a single place, even beside another
// in its /48, and one that ends gives its place back, once.
func TestAtprotoSubscribeBounded(t *testing.T) {
	create_atproto_test_env(t)
	var releases []func()
	t.Cleanup(func() {
		for _, release := range releases {
			release()
		}
	})
	ended := map[string]int{}
	take := func(address string, site string) bool {
		t.Helper()
		release, admitted := stream_admit(address, site, func() { ended[address]++ })
		if admitted {
			releases = append(releases, release)
		}
		return admitted
	}
	for range stream_address_maximum {
		if !take("192.0.2.1", "") {
			t.Fatal("CONTROL: a subscription under the bounds was refused")
		}
	}
	if take("192.0.2.1", "") {
		t.Error("THE POINT: an address's subscription past its bound was admitted")
	}
	// The /64s of one /48 each hold their own four, and the /48 its sixteen.
	for i := range stream_site_maximum {
		if !take(fmt.Sprintf("2001:db8:1:%x::/64", i/stream_address_maximum), "2001:db8:1::/48") {
			t.Fatalf("CONTROL: the /48's subscription %d, under the bounds, was refused", i)
		}
	}
	if take("2001:db8:1:ffff::/64", "2001:db8:1::/48") {
		t.Error("THE POINT: a /48's subscription past its bound, from a /64 holding none, was admitted")
	}
	// The release of the first gives one place back, however often it runs.
	releases[0]()
	releases[0]()
	if !take("192.0.2.1", "") || take("192.0.2.1", "") {
		t.Error("THE POINT: a released place was not given back once")
	}
	admitted := func() int {
		stream_lock.Lock()
		defer stream_lock.Unlock()
		return stream_admitted
	}
	for i := 0; admitted() < stream_subscribers_maximum; i++ {
		if !take(fmt.Sprintf("198.51.%d.%d", i/250, i%250), "") {
			t.Fatalf("CONTROL: subscription %d under the bounds was refused", admitted())
		}
	}
	// Every place held: the /48 holds the most, sixteen, so a newcomer takes
	// its oldest place, and the server still holds no more than its bound.
	if !take("203.0.113.9", "") || ended["2001:db8:1:0::/64"] != 1 || len(ended) != 1 || admitted() != stream_subscribers_maximum {
		t.Errorf("THE POINT: a newcomer past the server's bound did not take the oldest place of the class holding the most: ended %v, admitted %d", ended, admitted())
	}
	stream_lock.Lock()
	site := stream_holders["2001:db8:1::/48"]
	stream_lock.Unlock()
	if site != stream_site_maximum-1 {
		t.Errorf("THE POINT: the displaced place was not given back from its /48: holds %d", site)
	}
	// Its own release, when its subscription ends, gives back nothing more.
	releases[stream_address_maximum]()
	if admitted() != stream_subscribers_maximum {
		t.Errorf("THE POINT: a displaced place's release gave a place back twice: admitted %d", admitted())
	}

	// Every place held by a class of one, as relays hold them: nothing is
	// displaced.
	for _, release := range releases {
		release()
	}
	releases = nil
	for i := 0; admitted() < stream_subscribers_maximum; i++ {
		if !take(fmt.Sprintf("198.18.%d.%d", i/250, i%250), "") {
			t.Fatalf("CONTROL: relay %d under the bounds was refused", admitted())
		}
	}
	if take("203.0.113.10", "") {
		t.Error("THE POINT: a newcomer displaced a relay holding a single place")
	}

	// Relays at one hosting provider share a /48 while each holds one place
	// in its own /64: the /48 is no class to displace from, and a newcomer
	// takes a place of a client holding two in its one address instead.
	for _, release := range releases {
		release()
	}
	releases = nil
	clear(ended)
	take("2001:db8:2:1::/64", "2001:db8:2::/48")
	take("2001:db8:2:2::/64", "2001:db8:2::/48")
	// An address sorting after the /48, which a tie would otherwise choose.
	take("203.0.113.200", "")
	take("203.0.113.200", "")
	for i := 0; admitted() < stream_subscribers_maximum; i++ {
		if !take(fmt.Sprintf("198.18.%d.%d", i/250, i%250), "") {
			t.Fatalf("CONTROL: relay %d under the bounds was refused", admitted())
		}
	}
	if !take("203.0.113.11", "") || ended["203.0.113.200"] != 1 || len(ended) != 1 {
		t.Errorf("THE POINT: a newcomer took a relay's place for the /48 it shares with another: ended %v", ended)
	}

	// The handler asks for its place before it accepts the socket.
	for _, release := range releases {
		release()
	}
	releases = nil
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		atproto_route(c)
	}))
	defer server.Close()
	for range stream_address_maximum {
		take("127.0.0.1", "")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"
	if _, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{Host: "example.com"}); err == nil || response == nil || response.StatusCode != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a subscription past the address's bound was not refused with 429: %v", err)
	}
	releases[0]()
	conn, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{Host: "example.com"})
	if err != nil {
		t.Fatalf("THE POINT: a subscription with a place free was refused: %v", err)
	}
	conn.Close(websocket.StatusNormalClosure, "")
}

// TestAtprotoSubscribeRepairs: a relay subscribing from the present has missed
// what went before, so the accounts it lacks are looked for shortly after and
// reach it on its subscription; one subscribing through another host has the
// accounts of that host alone looked for, and a subscriber of this host is
// sent nothing for it.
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

	// Listening through alice's host from where the stream is, which asks
	// for no repair; then a relay subscribing through another host from the
	// present.
	watching, _, err := websocket.Dial(ctx, address+"?cursor="+strconv.FormatInt(stream_last(), 10), &websocket.DialOptions{Host: "example.com"})
	if err != nil {
		t.Fatal(err)
	}
	defer watching.Close(websocket.StatusNormalClosure, "")
	elsewhere, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{Host: "other.example"})
	if err != nil {
		t.Fatal(err)
	}
	defer elsewhere.Close(websocket.StatusNormalClosure, "")
	quiet, stop := context.WithTimeout(ctx, 20*atproto_repair_delay)
	if kind, data, err := watching.Read(quiet); err == nil {
		t.Errorf("THE POINT: a relay subscribing through another host had alice's account announced through hers: %v %x", kind, data)
	}
	stop()

	conn, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{Host: "example.com"})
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

// TestAtprotoSyncReposPassedBy: listRepos reads past the identities it
// passes by - one registered with no repository, an account reached at
// another host - until it has listed a page, and its cursor is the last it
// listed: through another domain the server answers, no page names an account
// reached elsewhere, in its list or its cursor.
func TestAtprotoSyncReposPassedBy(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	// The least identifier there can be, so it sorts first, and the greatest,
	// so it sorts last.
	ghost := "did:plc:222222222222222222222222"
	atproto_register(ghost, "ghost", alice)
	atproto_register("did:plc:zzzzzzzzzzzzzzzzzzzzzzzz", "ghost", alice)
	w, page := atproto_json(t, "/xrpc/com.atproto.sync.listRepos?limit=1")
	if repos, _ := page["repos"].([]any); w.Code != http.StatusOK || len(repos) != 1 || repos[0].(map[string]any)["did"] != did || page["cursor"] != did {
		t.Errorf("THE POINT: the first page, read past the identity before the account = %d %v", w.Code, page)
	}
	_, next := atproto_json(t, "/xrpc/com.atproto.sync.listRepos?limit=1&cursor="+did)
	if repos, _ := next["repos"].([]any); len(repos) != 0 || next["cursor"] != nil {
		t.Errorf("the page after, of the identity passed by alone = %v", next)
	}
	// Only this host's domains are read.
	here, _ := gin.CreateTestContext(httptest.NewRecorder())
	here.Request = httptest.NewRequest("GET", "http://example.com/xrpc/com.atproto.sync.listRepos", nil)
	there, _ := gin.CreateTestContext(httptest.NewRecorder())
	there.Request = httptest.NewRequest("GET", "http://other.example/xrpc/com.atproto.sync.listRepos", nil)
	if domains := atproto_domains_here(here); len(domains) != 1 || domains[0] != "example.com" {
		t.Errorf("CONTROL: the domains reached through alice's host = %v", domains)
	}
	if domains := atproto_domains_here(there); len(domains) != 0 {
		t.Errorf("THE POINT: the domains reached through another host = %v", domains)
	}
	// Through another domain, the account reached elsewhere is named nowhere.
	var passed map[string]any
	json.Unmarshal(atproto_request(t, "other.example", "/xrpc/com.atproto.sync.listRepos?limit=1").Body.Bytes(), &passed)
	if repos, ok := passed["repos"].([]any); !ok || len(repos) != 0 || passed["cursor"] != nil {
		t.Errorf("THE POINT: listRepos through another domain = %v, want no repositories and no cursor", passed)
	}
	var later map[string]any
	json.Unmarshal(atproto_request(t, "other.example", "/xrpc/com.atproto.sync.listRepos?limit=1&cursor="+ghost).Body.Bytes(), &later)
	if repos, ok := later["repos"].([]any); !ok || len(repos) != 0 || later["cursor"] != nil {
		t.Errorf("THE POINT: listRepos through another domain after the first identity = %v, want no repositories and no cursor", later)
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
	if _, err := conn.Write([]byte("GET /pack?did=" + did + " HTTP/1.1\r\nHost: example.com\r\n\r\n")); err != nil {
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
	if _, err := conn.Write([]byte("GET /pack?did=" + did + " HTTP/1.1\r\nHost: example.com\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	status := make([]byte, 12)
	if _, err := io.ReadFull(conn, status); err != nil || string(status) != "HTTP/1.1 200" {
		t.Fatalf("CONTROL: getRepo began %q %v", status, err)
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
	// What this server told of the account before is not the restore's.
	networks_database().exec("delete from firehose")
}

// restore_test_home leaves alice's b1 as a bundle brings it from a server
// that served it on example.com, its own domain, whose handle she holds again
// here: its identity naming example.com's endpoint, nothing of it registered
// here. Its restore's settling moves it onto its own name there, no domain
// being the server's own to move it onto otherwise.
func restore_test_home(t *testing.T, alice *User) {
	t.Helper()
	if h := handle_get("example.com", "alice"); h == nil || h.User != alice.UID || h.Kind != "handle" {
		t.Fatalf("CONTROL: alice does not hold her handle on example.com: %+v", h)
	}
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	networks_database().exec("delete from firehose")
}

// restore_test_restored brings alice's accounts across as a restore does once
// her user.db is in place: each Bluesky account kept inactive
// (restore_deactivate), then settled once she is active (restore_hosted);
// b1, left waiting for no domain, she then moves onto its name on
// example.com, as she would on the Networks page (restore_test_chosen), no
// domain being the server's own.
func restore_test_restored(t *testing.T, alice *User) {
	t.Helper()
	if err := restore_deactivate(alice.UID); err != nil {
		t.Fatal(err)
	}
	restore_hosted(alice)
	restore_test_chosen(alice)
}

// restore_test_chosen moves each of a user's Bluesky accounts restored and
// waiting for no domain onto the name it waits for on example.com, as they
// would choose it on the Networks page (restore_ask), and answers the last
// refusal; an account not waiting, or waiting for a domain, is left alone.
func restore_test_chosen(user *User) error {
	var refused error
	for _, row := range accounts_hosted(user, "bluesky") {
		if !atproto_restoring(row) || restore_target(user, row) != "" {
			continue
		}
		restoring, _ := account_data(row)["restoring"].(map[string]any)
		name, _ := restoring["name"].(string)
		if err := restore_ask(user, row_string(row, "id"), name, "example.com"); err != nil {
			refused = err
		}
	}
	return refused
}

// restore_test_inactive restores alice's b1 from old.example while the
// directory cannot be read, so it stays inactive for her to move.
func restore_test_inactive(t *testing.T, alice *User, plc *plc_fake, did string) {
	t.Helper()
	restore_test_away(t, alice, did)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	restore_test_kept(t, alice, did, 0, "CONTROL: restored while the directory could not be read")
}

// restore_test_events counts the stream's events naming an identity.
func restore_test_events(t *testing.T, did string) int {
	t.Helper()
	n := 0
	for _, event := range stream_events(t, 0) {
		switch {
		case event.RepoAccount != nil && event.RepoAccount.Did == did,
			event.RepoIdentity != nil && event.RepoIdentity.Did == did,
			event.RepoCommit != nil && event.RepoCommit.Repo == did:
			n++
		}
	}
	return n
}

// restore_test_kept checks alice's b1 is kept inactive with its keys and
// repository, and nothing of it is here beside: no registration of hers for
// the identity, no actor, no operation kept for the directory, no event on
// the stream, and of the names here only the handles she held before.
func restore_test_kept(t *testing.T, alice *User, did string, handles int, name string) {
	t.Helper()
	row := account_hosted_get(alice, "b1")
	if row == nil || !atproto_restoring(row) || !atproto_deactivated(row) || keypair_get(alice, "b1", key_rotation) == nil || repository_get(alice, "b1") == nil {
		t.Errorf("THE POINT: %s, the account is not kept inactive with its keys and repository: %v", name, row)
	}
	networks := networks_database()
	if n := networks.integer("select count(*) from identities where did=? and user=?", did, alice.UID); n != 0 {
		t.Errorf("THE POINT: %s, the identity is registered as hers", name)
	}
	if a := actor_get("b1"); a != nil && a.Deleted == 0 {
		t.Errorf("THE POINT: %s, the account is an actor here: %+v", name, a)
	}
	if n := networks.integer("select count(*) from operations"); n != 0 {
		t.Errorf("THE POINT: %s, %d operations kept for the directory", name, n)
	}
	if n := restore_test_events(t, did); n != 0 {
		t.Errorf("THE POINT: %s, the stream was told of the identity %d times", name, n)
	}
	if n := len(handles_user(alice.UID)); n != handles {
		t.Errorf("THE POINT: %s, she holds %d names, want %d", name, n, handles)
	}
}

// restore_test_unlisted leaves alice's b1's identity listing another rotation
// key in place of the one the account holds.
func restore_test_unlisted(t *testing.T, alice *User, did string) {
	t.Helper()
	other, _, err := keypair_recovery()
	if err != nil {
		t.Fatal(err)
	}
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["rotationKeys"] = []any{other}
	}); err != nil {
		t.Fatal(err)
	}
}

// restore_test_forged gives alice's b1 a rotation key whose private half is
// another key's than the public half beside it, which the identity lists.
func restore_test_forged(t *testing.T, alice *User) {
	t.Helper()
	_, private, err := key_generate(key_p256)
	if err != nil {
		t.Fatal(err)
	}
	db_user_brief(alice, "user").exec("update keys set private=? where account='b1' and kind=?", private, key_rotation)
}

// restore_test_occupier puts another Bluesky account of alice's on
// alice@example.com.
func restore_test_occupier(t *testing.T, alice *User) {
	t.Helper()
	data := json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.com", "did": "did:plc:b3"})
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b3', 'bluesky', '', 'alice.example.com', ?, 1, 1)", data)
}

// restore_test_moved checks alice's b1 is this server's account on name, its
// identity naming this server and that address first, registered as hers,
// an actor here, and the relays told.
func restore_test_moved(t *testing.T, alice *User, plc *plc_fake, did string, name string) {
	t.Helper()
	address := handle_bluesky(name) + ".example.com"
	row := account_hosted_get(alice, "b1")
	if row == nil || atproto_restoring(row) || atproto_deactivated(row) || account_data(row)["domain"] != "example.com" || account_data(row)["handle"] != name || row_string(row, "identifier") != address {
		t.Fatalf("THE POINT: the account did not move here as %s: %v", address, row)
	}
	last := plc.last(did)
	if aliases := object_strings(last["alsoKnownAs"]); len(aliases) == 0 || aliases[0] != "at://"+address || !plc_holds(last, keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("example.com")) {
		t.Errorf("THE POINT: the identity moved here = %v", last)
	}
	if user, _, _ := atproto_identity(did); user == nil || user.UID != alice.UID {
		t.Error("THE POINT: the identity is not registered as hers")
	}
	if a := actor_get("b1"); a == nil || a.User != alice.UID || a.Deleted != 0 {
		t.Errorf("THE POINT: the account's actor = %+v", a)
	}
	if restore_test_events(t, did) == 0 {
		t.Error("THE POINT: the relays were not told the account is here")
	}
	if h := handle_get("example.com", name); h == nil || h.User != alice.UID || h.Kind != "handle" {
		t.Errorf("THE POINT: the name here = %+v", h)
	}
}

// restore_test_decoded is a kept operation's text as a map, empty for one
// that does not read.
func restore_test_decoded(text string) map[string]any {
	op := map[string]any{}
	json.Unmarshal([]byte(text), &op)
	return op
}

// restore_test_refused says whether err is the refusal named, with its status.
func restore_test_refused(err error, key string, status int) bool {
	var refusal *Refusal
	return errors.As(err, &refusal) && refusal.Key == key && refusal.Status == status
}

// TestRestoreBlueskyInactive: a restored Bluesky account moves here at once
// only where the directory lists the rotation key the account holds - the
// key its private half is, whatever public half is kept beside it - no one
// else here holds its identity, and its name is the user's own handle, or
// free, with no other Bluesky account of theirs on it. Failing any of these,
// in turn, it is kept inactive with its own rows alone, and its identity is
// left as it was.
func TestRestoreBlueskyInactive(t *testing.T) {
	for _, c := range []struct {
		name    string
		handles int
		before  func(t *testing.T, alice *User, root *User, did string)
		during  func(f *plc_fake, on bool)
	}{
		{"directory unreadable", 0, nil, func(f *plc_fake, on bool) { f.unreadable = on }},
		{"directory refusing reads", 0, nil, func(f *plc_fake, on bool) { f.forbidden = on }},
		{"key not listed", 0, func(t *testing.T, alice *User, root *User, did string) { restore_test_unlisted(t, alice, did) }, nil},
		{"key forged", 0, func(t *testing.T, alice *User, root *User, did string) { restore_test_forged(t, alice) }, nil},
		{"identity held here", 0, func(t *testing.T, alice *User, root *User, did string) {
			networks_database().exec("insert into identities (did, account, user, created) values (?, 'r1', ?, 1)", did, root.UID)
		}, nil},
		{"name another's", 0, func(t *testing.T, alice *User, root *User, did string) {
			if _, err := handle_reserve(root, "example.com", "alice", "handle"); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"name a community", 1, func(t *testing.T, alice *User, root *User, did string) {
			if _, err := handle_reserve(alice, "example.com", "alice", "community"); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"name occupied", 0, func(t *testing.T, alice *User, root *User, did string) { restore_test_occupier(t, alice) }, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			root := user_by_uid("u-root")
			did := atproto_did(account_hosted_get(alice, "b1"))
			restore_test_away(t, alice, did)
			if c.before != nil {
				c.before(t, alice, root, did)
			}
			before := json_encode(plc.last(did))
			if c.during != nil {
				plc.set(func(f *plc_fake) { c.during(f, true) })
			}
			restore_test_restored(t, alice)
			if c.during != nil {
				plc.set(func(f *plc_fake) { c.during(f, false) })
			}
			restore_test_kept(t, alice, did, c.handles, c.name)
			if json_encode(plc.last(did)) != before || plc.refused != 0 {
				t.Errorf("THE POINT: the identity was changed, or asked to change (%d refused): %v", plc.refused, plc.last(did))
			}
			present, _ := account_present(alice, account_hosted_get(alice, "b1"))["restoring"].(map[string]any)
			if present == nil || present["name"] != "alice" || present["domain"] != "" || len(present) != 2 {
				t.Errorf("THE POINT: the inactive account reads as %v, want its name and no domain, none being the server's own", present)
			}
			if c.name == "identity held here" {
				if row, _ := networks_database().row("select account, user from identities where did=?", did); row_string(row, "user") != root.UID || row_string(row, "account") != "r1" {
					t.Errorf("THE POINT: the identity another user holds here is now %v", row)
				}
			}
			if c.name == "name another's" {
				if h := handle_get("example.com", "alice"); h == nil || h.User != root.UID {
					t.Errorf("THE POINT: the name another user holds is now %+v", h)
				}
			}
		})
	}
}

// restore_test_victim makes root a hosted Bluesky account of his own, r1 on
// rooty@example.com, registered here, and answers its identifier.
func restore_test_victim(t *testing.T, root *User) string {
	t.Helper()
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	db_user_brief(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('r1', 'bluesky', '', 'rooty.example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(root, "r1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	if err := atproto_account_create(context.Background(), root, "r1"); err != nil {
		t.Fatal(err)
	}
	return atproto_did(account_hosted_get(root, "r1"))
}

// TestRestoreBlueskyStolenIdentity: a bundle whose account names another
// user's identity here, as a crafted one may, registers nothing: the
// identity stays the other user's, and removing the restored account, with
// the directory read or not, tells the stream nothing of it, keeps nothing
// for it and leaves the other user's registration and identity as they are.
func TestRestoreBlueskyStolenIdentity(t *testing.T) {
	for _, unreadable := range []bool{false, true} {
		t.Run(fmt.Sprintf("directory unreadable on removal %v", unreadable), func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			root := user_by_uid("u-root")
			restore_test_away(t, alice, atproto_did(account_hosted_get(alice, "b1")))
			victim := restore_test_victim(t, root)
			if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"did": victim}); err != nil {
				t.Fatal(err)
			}
			events, before := restore_test_events(t, victim), json_encode(plc.last(victim))
			intact := func(name string) {
				t.Helper()
				if row, _ := networks_database().row("select account, user from identities where did=?", victim); row_string(row, "user") != root.UID || row_string(row, "account") != "r1" {
					t.Errorf("THE POINT: %s, the victim's registration is %v", name, row)
				}
				if json_encode(plc.last(victim)) != before || plc.refused != 0 {
					t.Errorf("THE POINT: %s, the victim's identity was changed or asked to change: %v", name, plc.last(victim))
				}
				if n := restore_test_events(t, victim); n != events {
					t.Errorf("THE POINT: %s, the stream was told of the victim's identity %d more times", name, n-events)
				}
				if n := restore_test_deleted(t, victim); n != 0 {
					t.Errorf("THE POINT: %s, the stream was told the victim's account is deleted", name)
				}
				if n := networks_database().integer("select count(*) from operations where did=?", victim); n != 0 {
					t.Errorf("THE POINT: %s, %d operations kept for the victim's identity", name, n)
				}
			}
			restore_test_restored(t, alice)
			if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) {
				t.Fatalf("THE POINT: the account naming another's identity moved: %v", row)
			}
			intact("restored")

			if unreadable {
				plc.set(func(f *plc_fake) { f.unreadable = true })
			}
			thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
			if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
				t.Fatal(err)
			}
			plc.set(func(f *plc_fake) { f.unreadable = false })
			if account_hosted_get(alice, "b1") != nil || repository_get(alice, "b1") != nil {
				t.Fatal("CONTROL: the account was not removed")
			}
			if keypair_get(alice, victim, key_rotation) != nil {
				t.Error("THE POINT: the account's key was kept for a tombstone of the victim's identity")
			}
			plc_test_resend()
			intact("removed")
			if user, _, _ := atproto_identity(victim); user == nil || user.UID != root.UID {
				t.Error("THE POINT: the victim's identity no longer resolves to him")
			}
		})
	}
}

// TestRestoreBlueskyOwedElsewhere: a tombstone another user's account owes
// for an identity, its registration gone with the account, is not replaced
// by the owed tombstone of a restored account naming the same identity,
// removed while the directory cannot be read: the other user's is kept as it
// was, and the restored account goes all the same, its key with it.
func TestRestoreBlueskyOwedElsewhere(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	root := user_by_uid("u-root")
	restore_test_away(t, alice, atproto_did(account_hosted_get(alice, "b1")))
	victim := restore_test_victim(t, root)
	plc_head_forget(victim)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(atproto_thread(root), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("r1")}, nil); err != nil {
		t.Fatal(err)
	}
	kept, _ := networks_database().row("select operation, rotation from operations where did=?", victim)
	if restore_test_decoded(row_string(kept, "operation"))["user"] != root.UID {
		t.Fatalf("CONTROL: the victim owes no tombstone: %v", kept)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"did": victim}); err != nil {
		t.Fatal(err)
	}
	restore_test_restored(t, alice)
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) {
		t.Fatalf("CONTROL: the account naming another's identity moved: %v", row)
	}
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if account_hosted_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account was not removed")
	}
	if now, _ := networks_database().row("select operation, rotation from operations where did=?", victim); row_string(now, "operation") != row_string(kept, "operation") || row_string(now, "rotation") != row_string(kept, "rotation") {
		t.Errorf("THE POINT: the tombstone the victim owes was replaced: %v", now)
	}
	if keypair_get(alice, victim, key_rotation) != nil {
		t.Error("THE POINT: the restored account's key was kept under the victim's identity")
	}
	plc_test_resend()
	if kind, _ := plc.last(victim)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: the tombstone the victim owes did not end his identity: %v", kind)
	}
}

// TestRestoreBlueskyMove: an account left inactive by its restore moves here
// when its user asks, onto the name they give: reserved for them where it is
// free, the identity moved, the account registered, an actor here, and the
// relays told; it then reads as no longer restoring.
func TestRestoreBlueskyMove(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_inactive(t, alice, plc, did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alicia")}, {sl.String("domain"), sl.String("example.com")}}); err != nil {
		t.Fatalf("THE POINT: the move was refused: %v", err)
	}
	restore_test_moved(t, alice, plc, did, "alicia")
	if _, restoring := account_present(alice, account_hosted_get(alice, "b1"))["restoring"]; restoring {
		t.Error("THE POINT: the account moved here still reads as restoring")
	}
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alison")}, {sl.String("domain"), sl.String("example.com")}}); !restore_test_refused(err, "errors.account_not_waiting", http.StatusConflict) {
		t.Errorf("THE POINT: an account moved here already was moved again: %v", err)
	}
}

// TestRestoreBlueskyMoveRefusals: a move the user asks for that cannot be
// made changes nothing - the account inactive, its identity as it was,
// nothing registered, kept, told or reserved - and says why, in the user's
// language, with its status.
func TestRestoreBlueskyMoveRefusals(t *testing.T) {
	for _, c := range []struct {
		name    string
		key     string
		status  int
		handles int
		target  string
		before  func(t *testing.T, alice *User, root *User, plc *plc_fake, did string)
		after   func(t *testing.T, alice *User, plc *plc_fake)
	}{
		{"not waiting", "errors.account_not_waiting", http.StatusConflict, 0, "b4", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b4', 'bluesky', '', 'other.example.com', '{\"hosted\":true,\"handle\":\"other\",\"domain\":\"example.com\",\"did\":\"did:plc:b4\"}', 1, 1)")
		}, nil},
		{"name another's", "errors.handle_not_held", http.StatusForbidden, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			if _, err := handle_reserve(root, "example.com", "alice", "handle"); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"name a community", "errors.handle_not_held", http.StatusForbidden, 1, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			if _, err := handle_reserve(alice, "example.com", "alice", "community"); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"limit", "errors.handle_limit", http.StatusForbidden, 1, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			if _, err := handle_reserve(alice, "example.com", "alicia", "handle"); err != nil {
				t.Fatal(err)
			}
			saved := setting_effective("handles")
			setting_set("handles", "1")
			t.Cleanup(func() { setting_set("handles", saved) })
		}, nil},
		{"occupied", "errors.account_exists", http.StatusConflict, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			restore_test_occupier(t, alice)
		}, nil},
		{"directory unreachable", "errors.directory_unreachable", http.StatusBadGateway, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			plc.set(func(f *plc_fake) { f.unreadable = true })
		}, func(t *testing.T, alice *User, plc *plc_fake) { plc.set(func(f *plc_fake) { f.unreadable = false }) }},
		{"directory refusing reads", "errors.directory_refused", http.StatusBadGateway, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			plc.set(func(f *plc_fake) { f.forbidden = true })
		}, func(t *testing.T, alice *User, plc *plc_fake) { plc.set(func(f *plc_fake) { f.forbidden = false }) }},
		{"directory refusing the move", "errors.directory_refused", http.StatusBadGateway, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			bluesky_plc = plc_refusing(t, plc).URL
		}, func(t *testing.T, alice *User, plc *plc_fake) { bluesky_plc = plc.server.URL }},
		{"key not listed", "errors.identity_not_held", http.StatusForbidden, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			restore_test_unlisted(t, alice, did)
		}, nil},
		{"key forged", "errors.identity_not_held", http.StatusForbidden, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			restore_test_forged(t, alice)
		}, nil},
		{"tombstoned", "errors.identity_not_held", http.StatusForbidden, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			if err := plc_tombstone(context.Background(), alice, "b1", did, atproto_endpoint("old.example"), ""); err != nil || plc.last(did)["type"] != "plc_tombstone" {
				t.Fatalf("CONTROL: the identity was not tombstoned: %v", err)
			}
		}, nil},
		{"identity held here", "errors.identity_taken", http.StatusConflict, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			networks_database().exec("insert into identities (did, account, user, created) values (?, 'r1', ?, 1)", did, root.UID)
		}, func(t *testing.T, alice *User, plc *plc_fake) { networks_database().exec("delete from identities") }},
		{"id another's actor", "errors.identity_taken", http.StatusConflict, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			// A tombstone of root's: the id is still his.
			networks_database().exec("insert or replace into actors (id, user, domain, handle, network, created, deleted) values ('b1', ?, 'example.com', 'root', 'fediverse', 1, 1)", root.UID)
		}, nil},
		{"identity elsewhere", "errors.account_elsewhere", http.StatusConflict, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
				op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": "https://other.example"}}
			}); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"key unreadable", "errors.account_unreadable", http.StatusInternalServerError, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			plc_test_key(alice, "b1", key_rotation, false)
		}, func(t *testing.T, alice *User, plc *plc_fake) { plc_test_key(alice, "b1", key_rotation, true) }},
		// A domain registered here but not served, which an administrator
		// or the user running it may reserve on: the identity would name a
		// data server nothing answers for. Alice runs it, so nothing else
		// refuses the move.
		{"domain not served", "errors.domain_unavailable", http.StatusBadRequest, 0, "b1", func(t *testing.T, alice *User, root *User, plc *plc_fake, did string) {
			domains := db_open("db/domains.db")
			domains.exec("update domains set verified=0 where domain='example.com'")
			domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values ('example.com', '/', 'app', 'feeds', ?, 1, 1)", alice.UID)
			if !handle_domain_allowed(alice, "example.com") {
				t.Fatal("CONTROL: she may not reserve on the domain she runs")
			}
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			root := user_by_uid("u-root")
			did := atproto_did(account_hosted_get(alice, "b1"))
			restore_test_inactive(t, alice, plc, did)
			c.before(t, alice, root, plc, did)
			before, log := json_encode(plc.last(did)), len(plc.logs[did])
			thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
			_, err := api_account_update(thread, fn, sl.Tuple{sl.String(c.target)}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
			if c.after != nil {
				c.after(t, alice, plc)
			}
			if !restore_test_refused(err, c.key, c.status) {
				t.Errorf("THE POINT: the move was refused as %v, want %s (%d)", err, c.key, c.status)
			}
			restore_test_kept(t, alice, did, c.handles, c.name)
			if json_encode(plc.last(did)) != before || len(plc.logs[did]) != log {
				t.Errorf("THE POINT: the refused move changed the identity: %v", plc.last(did))
			}
			if target := restore_target(alice, account_hosted_get(alice, "b1")); target != "" {
				t.Errorf("THE POINT: the refused move left the account waiting to move onto %q", target)
			}
		})
	}
}

// TestRestoreRefusedMoveLeavesNoTarget: a move whose operation the directory
// refuses for good leaves the account waiting for no domain, as it was, so
// its user may move it onto another; one the directory may still take keeps
// the domain it was begun on, as an operation naming it may have gone, and
// the account moves onto no other until it has moved there.
func TestRestoreRefusedMoveLeavesNoTarget(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_inactive(t, alice, plc, did)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	move := func(domain string) error {
		_, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String(domain)}})
		return err
	}
	shown := func() any {
		present, _ := account_present(alice, account_hosted_get(alice, "b1"))["restoring"].(map[string]any)
		return present["domain"]
	}
	t.Cleanup(func() { bluesky_plc = plc.server.URL })

	bluesky_plc = plc_refusing(t, plc).URL
	if err := move("other.example"); !restore_test_refused(err, "errors.directory_refused", http.StatusBadGateway) {
		t.Fatalf("CONTROL: the move = %v", err)
	}
	if target := restore_target(alice, account_hosted_get(alice, "b1")); target != "" || shown() != "" {
		t.Errorf("THE POINT: a move the directory refused left the account waiting to move onto %q, shown %v", target, shown())
	}

	// The directory failing as it is sent the operation, which it may yet
	// take: the domain stays, and a move onto another is refused.
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			http.Error(w, "busy", http.StatusServiceUnavailable)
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
	t.Cleanup(busy.Close)
	bluesky_plc = busy.URL
	if err := move("example.com"); !restore_test_refused(err, "errors.directory_refused", http.StatusBadGateway) {
		t.Fatalf("CONTROL: the move = %v", err)
	}
	if target := restore_target(alice, account_hosted_get(alice, "b1")); target != "example.com" || shown() != "example.com" {
		t.Errorf("THE POINT: a move the directory may still take left the account waiting for %q, shown %v; want example.com", target, shown())
	}
	if err := move("other.example"); !restore_test_refused(err, "errors.account_target_changed", http.StatusConflict) {
		t.Errorf("THE POINT: a move onto another domain while one may have gone = %v", err)
	}
	bluesky_plc = plc.server.URL
	if err := move("example.com"); err != nil {
		t.Fatalf("THE POINT: the move onto the domain recorded was refused: %v", err)
	}
	restore_test_moved(t, alice, plc, did, "alice")
}

// TestRestorePresentsTheTarget: a restored account waiting to move reads as
// moving onto the domain a move would take it to (restore_target), not the
// one last recorded: none where that is its own domain but its handle there
// is not held here again, and its own once it is.
func TestRestorePresentsTheTarget(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_inactive(t, alice, plc, did)
	if err := restore_note(alice, "b1", "domain", "old.example"); err != nil {
		t.Fatal(err)
	}
	shown := func() any {
		present, _ := account_present(alice, account_hosted_get(alice, "b1"))["restoring"].(map[string]any)
		return present["domain"]
	}
	if got := shown(); got != "" {
		t.Errorf("THE POINT: the account reads as moving onto %v, which no move would take it to", got)
	}
	db_open("db/users.db").exec("insert into handles (domain, name, user, created) values ('old.example', 'alice', ?, 1)", alice.UID)
	if got := shown(); got != "old.example" {
		t.Errorf("THE POINT: with its own handle held here again, the account reads as moving onto %v", got)
	}
}

// TestRestoreNamedHereExactly: an identity names this server only on a
// domain it serves by a row of its own: one a wildcard row matches is a
// name anyone under that domain may point anywhere.
func TestRestoreNamedHereExactly(t *testing.T) {
	create_domains_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.wild.example', 1, 1, 1), ('exact.example', 1, 1, 1), ('unserved.example', 0, 1, 1)")
	saved := atproto_endpoint_override
	atproto_endpoint_override = ""
	t.Cleanup(func() { atproto_endpoint_override = saved })
	named := func(host string) map[string]any {
		return map[string]any{"rotationKeys": []any{"did:key:k"}, "services": map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint(host)}}}
	}
	if got := restore_named_here(named("exact.example"), "did:key:k", "old.example"); got != "exact.example" {
		t.Errorf("CONTROL: an identity naming a domain served = %q", got)
	}
	for _, host := range []string{"pds.wild.example", "unserved.example"} {
		if got := restore_named_here(named(host), "did:key:k", "old.example"); got != "" {
			t.Errorf("THE POINT: an identity naming %s was taken for this server's: %q", host, got)
		}
	}
	// With verification switched off, a registered domain is served as
	// domain_match serves it; a wildcard's match still is not a row.
	db_open("db/settings.db").exec("insert or replace into settings (name, value) values ('domains_verification', 'false')")
	if got := restore_named_here(named("unserved.example"), "did:key:k", "old.example"); got != "unserved.example" {
		t.Errorf("THE POINT: with verification off, an identity naming a registered domain = %q", got)
	}
	if got := restore_named_here(named("pds.wild.example"), "did:key:k", "old.example"); got != "" {
		t.Errorf("THE POINT: with verification off, an identity naming a wildcard's match = %q", got)
	}
}

// TestRestoreBlueskyRemovedInactive: an account restored here and not moved
// is not this server's to change or end: its keys are not replaced, and
// removing it takes only its own rows - nothing ended, kept for the
// directory or told - unless the directory, read as it goes, says its
// identity names this server with the account's key already, as a move the
// directory took leaves it when the account did not then arrive: that one
// is ended as any account here is. With the directory not to be read, a
// tombstone is owed, keyed to the user and the account, and sent only once
// the identity is found to name this server.
func TestRestoreBlueskyRemovedInactive(t *testing.T) {
	for _, c := range []struct {
		name       string
		here       bool
		unreadable bool
	}{
		{"its identity the old server's", false, false},
		{"its identity the old server's, the directory unreadable", false, true},
		{"its identity naming this server", true, false},
		{"its identity naming this server, the directory unreadable", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			did := atproto_did(account_hosted_get(alice, "b1"))
			thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
			if c.here {
				// The directory takes the move, and its answer and the read
				// after are lost.
				restore_test_away(t, alice, did)
				plc.set(func(f *plc_fake) { f.blind = true })
				restore_test_restored(t, alice)
				plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
				services, _ := plc.last(did)["services"].(map[string]any)
				if pds, _ := services["atproto_pds"].(map[string]any); !atproto_restoring(account_hosted_get(alice, "b1")) || pds["endpoint"] != atproto_endpoint("example.com") {
					t.Fatalf("CONTROL: the account is not inactive with its identity naming this server: %v", account_hosted_get(alice, "b1"))
				}
			} else {
				restore_test_inactive(t, alice, plc, did)
			}
			before := json_encode(plc.last(did))
			signing := keypair_get(alice, "b1", key_signing).Public
			if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
				t.Error("THE POINT: the signing key of an inactive restored account was replaced")
			}
			if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
				t.Error("THE POINT: a recovery key was added to an inactive restored account")
			}
			if json_encode(plc.last(did)) != before || keypair_get(alice, "b1", key_signing).Public != signing {
				t.Error("THE POINT: the identity of an inactive restored account was changed")
			}

			rotation := keypair_get(alice, "b1", key_rotation)
			plc.set(func(f *plc_fake) { f.unreadable = c.unreadable })
			if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
				t.Fatal(err)
			}
			plc.set(func(f *plc_fake) { f.unreadable = false })
			if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil || repository_get(alice, "b1") != nil {
				t.Fatal("THE POINT: the removed account left its row, keys or repository")
			}
			owed, _ := networks_database().row("select operation from operations where did=?", did)
			// A tombstone is owed only where a move of it went from here,
			// its domain recorded first: one never moved cannot name this
			// server, no domain being the server's own.
			if c.unreadable && c.here {
				op := restore_test_decoded(row_string(owed, "operation"))
				if op["user"] != alice.UID || op["account"] != "b1" || keypair_get(alice, did, key_rotation) == nil || keypair_get(alice, did, key_rotation).Public != rotation.Public {
					t.Errorf("THE POINT: no tombstone owed, keyed to her and the account, with its key: %v", owed)
				}
				if n := restore_test_deleted(t, did); n != 0 {
					t.Error("THE POINT: the stream was told of an identity the directory could not read")
				}
				plc_test_resend()
			} else if owed != nil {
				t.Errorf("THE POINT: an operation kept for the removed account: %v", owed)
			}
			kind, _ := plc.last(did)["type"].(string)
			if c.here && kind != "plc_tombstone" {
				t.Errorf("THE POINT: the identity naming this server was left as it was, its account gone: %v", kind)
			}
			if !c.here && kind == "plc_tombstone" {
				t.Error("THE POINT: the identity the old server holds was tombstoned")
			}
			// The stream is told only of an identity the directory said, as
			// the account went, names this server.
			if n, told := restore_test_deleted(t, did), c.here && !c.unreadable; told != (n == 1) || n > 1 {
				t.Errorf("THE POINT: the stream was told %d times the account is deleted", n)
			}
			if networks_database().integer("select count(*) from operations") != 0 || keypair_get(alice, did, key_rotation) != nil {
				t.Error("an operation or a key outlived the account's identity")
			}
		})
	}
}

// TestRestoreBlueskyInactiveUnserved: an account kept inactive on a handle held
// again here is no host's account - its handle does not resolve to its
// identity - until its user moves it, when it is.
func TestRestoreBlueskyInactiveUnserved(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || account_data(row)["domain"] != "example.com" {
		t.Fatalf("CONTROL: the account is not inactive on its handle held again: %v", row)
	}
	if _, row := atproto_host_account("alice.example.com"); row != nil {
		t.Errorf("THE POINT: the handle of an inactive account resolves to it: %v", row)
	}
	if _, err := api_account_update(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}}); err != nil {
		t.Fatal(err)
	}
	if _, row := atproto_host_account("alice.example.com"); row == nil || atproto_did(row) != did {
		t.Errorf("CONTROL: moved, the account is not its handle's: %v", row)
	}
}

// TestAtprotoRemoveKeepsOthersRegistration: removing an account whose identity
// another user's account holds here, however it came to be, takes its own rows
// alone: the other user's registration stays, and the identity is not
// tombstoned, kept for or announced deleted.
func TestAtprotoRemoveKeepsOthersRegistration(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	networks_database().exec("update identities set user='u-root', account='r1' where did=?", did)
	if err := atproto_account_remove(alice, "b1"); err != nil {
		t.Fatal(err)
	}
	if repository_get(alice, "b1") != nil {
		t.Fatal("CONTROL: the account's repository was not removed")
	}
	if row, _ := networks_database().row("select user, account from identities where did=?", did); row_string(row, "user") != "u-root" || row_string(row, "account") != "r1" {
		t.Errorf("THE POINT: another user's registration went with the account: %v", row)
	}
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
		t.Error("THE POINT: the identity another user's account holds was tombstoned")
	}
	if n := restore_test_deleted(t, did); n != 0 {
		t.Error("THE POINT: the stream was told the identity another user's account holds is deleted")
	}
	if n := plc_test_kept(); n != 0 {
		t.Errorf("THE POINT: %d operations kept for the identity another user's account holds", n)
	}
}

// TestPlcOwedForgedKey: an owed tombstone of an account whose kept public half
// is not its private half's is judged by the key its private half is: an
// identity listing the public half alone is not this account's to end, and
// the directory is sent nothing.
func TestPlcOwedForgedKey(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// The directory takes the move, and its answer and the read after are
	// lost: the identity names this server with the account's key.
	restore_test_away(t, alice, did)
	plc.set(func(f *plc_fake) { f.blind = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	restore_test_forged(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if plc_test_kept() != 1 {
		t.Fatalf("CONTROL: %d tombstones owed", plc_test_kept())
	}
	plc_test_resend()
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" || plc.refused != 0 || plc_test_kept() != 0 {
		t.Errorf("THE POINT: the owed tombstone of a forged key was sent: %v, %d refused, %d kept", kind, plc.refused, plc_test_kept())
	}
}

// TestPlcOwedNoUser: an owed tombstone that names no user is dropped without
// its key being looked for, which would make a database for no user.
func TestPlcOwedNoUser(t *testing.T) {
	create_atproto_test_env(t)
	networks_database().exec("insert into operations (did, operation, rotation, endpoint, attempts, next, created) values ('did:plc:nobodynobodynobodynobody', '{\"type\":\"plc_tombstone\"}', '', '', 0, 0, 1)")
	plc_test_resend()
	if n := plc_test_kept(); n != 0 {
		t.Errorf("CONTROL: an owed tombstone naming no user is kept: %d", n)
	}
	if file_exists(data_dir + "/users/user.db") {
		t.Error("THE POINT: a database was made for no user")
	}
}

// TestPlcKeepOwner: an operation kept for an identity replaces the one kept
// before only where that names the same user, and the same account where it
// names one: another user's, another account's, or one from before kept
// operations named theirs, is never replaced.
func TestPlcKeepOwner(t *testing.T) {
	create_atproto_test_env(t)
	networks := networks_database()
	did := "did:plc:keepkeepkeepkeepkeepkeep"
	kept := func() map[string]any {
		row, _ := networks.row("select operation from operations where did=?", did)
		return restore_test_decoded(row_string(row, "operation"))
	}
	if err := plc_keep("u-alice", "b1", did, map[string]any{"type": "plc_key"}, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := plc_keep("u-alice", "b1", did, map[string]any{"type": "plc_tombstone"}, "", ""); err != nil || kept()["type"] != "plc_tombstone" {
		t.Errorf("CONTROL: an operation of the same account's was not replaced: %v", err)
	}
	if op := kept(); op["user"] != "u-alice" || op["account"] != "b1" {
		t.Errorf("THE POINT: the kept operation does not name its user and account: %v", op)
	}
	if err := plc_keep("u-root", "b1", did, map[string]any{"type": "plc_key"}, "", ""); !errors.Is(err, plc_others) || kept()["user"] != "u-alice" {
		t.Errorf("THE POINT: another user's operation replaced the one kept: %v %v", err, kept())
	}
	if err := plc_keep("u-alice", "b2", did, map[string]any{"type": "plc_key"}, "", ""); !errors.Is(err, plc_others) || kept()["account"] != "b1" {
		t.Errorf("THE POINT: another account's operation replaced the one kept: %v %v", err, kept())
	}
	// One owed before kept operations named their account names its user.
	networks.exec("update operations set operation=? where did=?", `{"type":"plc_tombstone","user":"u-alice"}`, did)
	if err := plc_keep("u-root", "r1", did, map[string]any{"type": "plc_key"}, "", ""); !errors.Is(err, plc_others) {
		t.Errorf("THE POINT: another user's operation replaced one owed from before: %v", err)
	}
	if err := plc_keep("u-alice", "b1", did, map[string]any{"type": "plc_tombstone"}, "", ""); err != nil {
		t.Errorf("CONTROL: the user's own operation did not replace one they owed from before: %v", err)
	}
	// A signed tombstone from before names no one.
	networks.exec("update operations set operation=? where did=?", `{"type":"plc_tombstone","prev":"bafyprevious","sig":"signed"}`, did)
	if err := plc_keep("u-alice", "b1", did, map[string]any{"type": "plc_key"}, "", ""); !errors.Is(err, plc_others) || kept()["sig"] != "signed" {
		t.Errorf("THE POINT: a tombstone from before was replaced: %v %v", err, kept())
	}
}

// TestPlcRestoreDropped: a restored account's move kept by an earlier
// version, which tried it again in the background, is dropped when it falls
// due, asking the directory nothing; the account it names stays inactive for
// its user to move.
func TestPlcRestoreDropped(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_inactive(t, alice, plc, did)
	rotation := keypair_get(alice, "b1", key_rotation).Public
	networks_database().exec("insert into operations (did, operation, rotation, endpoint, attempts, next, created) values (?, ?, ?, ?, 0, 0, 1)", did, json_encode(map[string]any{"type": "plc_restore", "user": alice.UID, "account": "b1", "name": "alice"}), rotation, atproto_endpoint("old.example"))
	before, reads := json_encode(plc.last(did)), plc.reads
	plc_test_resend()
	if n := plc_test_kept(); n != 0 {
		t.Errorf("THE POINT: the move kept from before is still kept: %d", n)
	}
	if json_encode(plc.last(did)) != before || plc.reads != reads {
		t.Errorf("THE POINT: the move kept from before was acted on: %v", plc.last(did))
	}
	restore_test_kept(t, alice, did, 0, "its move from before dropped")
}

// restore_test_apply runs a restore's apply for alice, made pending, from an
// empty bundle with a person of its own, so her own user.db, with b1 on
// old.example, is the one restored. A person that is not its key's fails
// the restore.
func restore_test_apply(t *testing.T, alice *User, tampered bool) {
	t.Helper()
	users := db_open("db/users.db")
	users.exec("alter table users add column restore_source text not null default ''")
	users.exec("alter table users add column restore_passkeys integer not null default 0")
	users.exec("update users set status='pending-restore' where uid=?", alice.UID)
	person, private := restore_test_key(t)
	if tampered {
		_, private = restore_test_key(t)
	}
	account := export_account{Entities: []export_entity{{ID: person, Class: "person", Name: "Alice", Privacy: "private"}}}
	restore_apply(alice.UID, t.TempDir(), export_manifest{}, account, map[string]string{person: private}, nil)
}

// TestRestoreMovesAfterActivation: a restore asks the directory nothing of a
// Bluesky account, so neither moves nor registers it, until its user is
// active; then it moves the account here, onto its own domain. From before
// the user is active until the account is settled, its settling is marked
// owed on disk, so a process that stops between the two settles it at its
// next start (TestRestoreResume); the mark goes once it is settled.
func TestRestoreMovesAfterActivation(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_home(t, alice)
	asked, pending, unmarked := 0, 0, 0
	plc.set(func(f *plc_fake) {
		f.hook = func(identity string) {
			if identity != did {
				return
			}
			asked++
			if row, _ := db_open("db/users.db").row("select status from users where uid=?", alice.UID); row_string(row, "status") != "active" {
				pending++
			}
			if !file_exists(restore_mark(alice.UID)) {
				unmarked++
			}
		}
	})
	restore_test_apply(t, alice, false)
	plc.set(func(f *plc_fake) { f.hook = nil })
	if asked == 0 || pending != 0 {
		t.Errorf("THE POINT: the directory was asked of the account %d times, %d of them before the user was active", asked, pending)
	}
	if unmarked != 0 {
		t.Errorf("THE POINT: the account's settling was asked of the directory %d times unmarked as owed", unmarked)
	}
	if file_exists(restore_mark(alice.UID)) {
		t.Error("THE POINT: the settled restore left its mark")
	}
	restore_test_moved(t, alice, plc, did, "alice")
}

// TestRestoreAddressesBeforeActivation: a restore rewrites or drops each
// hosted account of another network than Bluesky before the user is active,
// as the bundle writes each row and may name another's address: by the time
// the user is active, and before the settling reaches them, an XMPP account on
// a name of hers whose identifier named root's address carries the address
// her name makes, and a Matrix account on root's name is gone; once settled,
// the XMPP account is hers on her name.
func TestRestoreAddressesBeforeActivation(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_home(t, alice)
	users := db_open("db/users.db")
	users.exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'alicia', ?, 'handle', 1)", alice.UID)
	users.exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'rooty', 'u-root', 'handle', 1)")
	db := db_user_brief(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'rooty@example.com', '{\"hosted\":true,\"handle\":\"alicia\",\"domain\":\"example.com\"}', 5, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m9', 'matrix', '', '@rooty:example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 6, 1)")
	// The accounts as they are when the settling first asks the directory,
	// moving b1, which it reaches before them.
	asked, active, identifier, dropped := false, false, "", false
	plc.set(func(f *plc_fake) {
		f.hook = func(identity string) {
			if identity != did || asked {
				return
			}
			asked = true
			row, _ := db_open("db/users.db").row("select status from users where uid=?", alice.UID)
			active = row_string(row, "status") == "active"
			identifier = row_string(account_network_get(alice, "x9"), "identifier")
			dropped = account_network_get(alice, "m9") == nil
		}
	})
	restore_test_apply(t, alice, false)
	plc.set(func(f *plc_fake) { f.hook = nil })
	if !asked || !active {
		t.Fatalf("CONTROL: the directory was asked %v, the user active %v", asked, active)
	}
	if identifier != "alicia@example.com" || !dropped {
		t.Errorf("THE POINT: when the user was active, the XMPP account was %q and the Matrix one dropped %v", identifier, dropped)
	}
	x9 := account_network_get(alice, "x9")
	if a := actor_get("x9"); a == nil || a.User != alice.UID || row_string(x9, "identifier") != "alicia@example.com" || hosted_identifier(alice, x9) != "alicia@example.com" {
		t.Errorf("THE POINT: the XMPP account settled as %v, its actor %v", x9, a)
	}
	if account_network_get(alice, "m9") != nil || actor_get("m9") != nil {
		t.Error("THE POINT: the Matrix account on root's name was kept")
	}
	if h := handle_get("example.com", "rooty"); h == nil || h.User != "u-root" {
		t.Errorf("CONTROL: root's name = %v", h)
	}
}

// restore_test_deleted counts the stream's events saying an identity's
// account is deleted.
func restore_test_deleted(t *testing.T, did string) int {
	t.Helper()
	n := 0
	for _, event := range stream_events(t, 0) {
		if account := event.RepoAccount; account != nil && account.Did == did && account.Status != nil && *account.Status == "deleted" {
			n++
		}
	}
	return n
}

// TestRestoreResume: a user made active by a restore that stopped before
// settling their accounts, its mark left on disk, has them settled at the
// next start: the Bluesky account moved here, the people the server blocks
// told their follows have ended and gone from the user's rows, and the mark
// removed. One with no mark is left as it is.
func TestRestoreResume(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// Her handle is hers again, so her fediverse account f1 is carried over
	// rather than dropped with its followers, and b1 moves onto it.
	restore_test_home(t, alice)
	if err := restore_deactivate(alice.UID); err != nil {
		t.Fatal(err)
	}
	blocked := "https://blocked.example/u/erin"
	networks_database().exec("insert into blocked (actor, created) values (?, 1)", blocked)
	db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, 'https://blocked.example/u/erin/inbox', '', 1)", blocked)

	restore_resume()
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) {
		t.Fatalf("CONTROL: an unmarked user's account was settled: %v", row)
	}
	if found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", blocked); !found {
		t.Fatal("CONTROL: an unmarked user's blocked follower was removed")
	}

	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}
	restore_resume()
	restore_test_moved(t, alice, plc, did, "alice")
	if found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", blocked); found {
		t.Error("THE POINT: the follower the server blocks was not removed as the accounts were settled")
	}
	if file_exists(restore_mark(alice.UID)) {
		t.Error("THE POINT: the mark outlived the settling")
	}
}

// TestRestoreResumeMovedAccount: a settling begun again over an account an
// earlier one moved here, the process having stopped before the mark went,
// leaves it this server's whether the directory can be read or not: it is
// not marked restoring again, its handle resolves to it, its actor outlives
// the next start's rebuild, its identity is left as it is, and the mark goes.
func TestRestoreResumeMovedAccount(t *testing.T) {
	for _, unreadable := range []bool{true, false} {
		t.Run(fmt.Sprintf("directory unreadable %v", unreadable), func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			did := atproto_did(account_hosted_get(alice, "b1"))
			restore_test_away(t, alice, did)
			restore_test_restored(t, alice)
			restore_test_moved(t, alice, plc, did, "alice")
			before := json_encode(plc.last(did))
			if err := restore_owe(alice.UID); err != nil {
				t.Fatal(err)
			}
			plc.set(func(f *plc_fake) { f.unreadable = unreadable })
			restore_resume()
			plc.set(func(f *plc_fake) { f.unreadable = false })
			if row := account_hosted_get(alice, "b1"); row == nil || atproto_restoring(row) || atproto_deactivated(row) {
				t.Errorf("THE POINT: the account moved here reads as %v", row)
			}
			if _, row := atproto_host_account("alice.example.com"); row == nil || atproto_did(row) != did {
				t.Errorf("THE POINT: the moved account's handle no longer resolves to it: %v", row)
			}
			actors_rebuild()
			if a := actor_get("b1"); a == nil || a.User != alice.UID || a.Deleted != 0 {
				t.Errorf("THE POINT: the moved account's actor after the next start's rebuild = %+v", a)
			}
			if json_encode(plc.last(did)) != before {
				t.Errorf("THE POINT: the settling begun again changed the identity: %v", plc.last(did))
			}
			if file_exists(restore_mark(alice.UID)) {
				t.Error("THE POINT: the mark outlived a settling with nothing left to move")
			}
		})
	}
}

// TestRestoreCarryMovedAccount: a settling's move of an account its user
// moved meanwhile - after the settling read the account as waiting, while
// the settling waited for the holds a move takes - is refused under those
// holds as not waiting (restore_carry): the account stays on the name its
// user moved it onto, its identity as that move left it, and nothing is
// recorded on it, so it does not read as restoring again.
func TestRestoreCarryMovedAccount(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	// Restored onto its own domain while the directory could not be read,
	// it waits to move there.
	restore_test_home(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) {
		t.Fatalf("CONTROL: the account restored while the directory could not be read is not waiting: %v", row)
	}
	// Both names are hers, so neither move reserves one.
	for _, name := range []string{"alice", "ally"} {
		db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', ?, ?, 'handle', 1)", name, alice.UID)
	}
	unlock := restore_lock(alice)
	settled := make(chan error, 1)
	go func() { settled <- restore_hosted(alice) }()
	deadline := time.Now().Add(10 * time.Second)
	for !restore_test_carrying("TestRestoreCarryMovedAccount") {
		if time.Now().After(deadline) {
			unlock()
			t.Fatal("CONTROL: the settling never waited to move the account")
		}
		time.Sleep(time.Millisecond)
	}
	// The user's move, as restore_ask makes it under the holds the settling
	// waits for, onto another name than the settling's.
	release := plc_hold(alice, "b1")
	row, err := restore_waiting(alice, "b1")
	if err == nil {
		err = restore_moving(alice, row, "example.com", "ally")
	}
	before, events := json_encode(plc.last(did)), restore_test_events(t, did)
	release()
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
	restore_test_moved(t, alice, plc, did, "ally")
	if json_encode(plc.last(did)) != before || restore_test_events(t, did) != events {
		t.Errorf("THE POINT: the settling moved the account its user had moved: %v", plc.last(did))
	}
	if row := account_hosted_get(alice, "b1"); row == nil || atproto_restoring(row) {
		t.Errorf("THE POINT: the account moved here reads as restoring again: %v", row)
	}
}

// restore_test_carrying reports whether a goroutine the named test started
// waits, in a settling's move of an account, for the holds it takes.
func restore_test_carrying(test string) bool {
	buffer := make([]byte, 1<<22)
	for {
		n := runtime.Stack(buffer, true)
		if n < len(buffer) {
			for _, routine := range strings.Split(string(buffer[:n]), "\n\n") {
				if strings.Contains(routine, "Mutex") && strings.Contains(routine, ".restore_carry(") && strings.Contains(routine, test) {
					return true
				}
			}
			return false
		}
		buffer = make([]byte, 2*len(buffer))
	}
}

// restore_test_named leaves alice's b1's identity as a server that served
// it on her own domain, alice.example, leaves it: naming that domain's
// endpoint with the account's key, under alias.
func restore_test_named(t *testing.T, alice *User, did string, alias string) {
	t.Helper()
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["alsoKnownAs"] = []any{alias}
		op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint("alice.example")}}
	}); err != nil {
		t.Fatal(err)
	}
}

// restore_test_own puts alice's b1 on her own domain, alice.example, which
// she runs and holds her handle on again here, claiming the domain itself as
// its handle, as a bundle from a server that served it holds it; nothing of
// it is registered here.
func restore_test_own(t *testing.T, alice *User) {
	t.Helper()
	route_normalise_domain(t, "alice.example")
	if _, err := route_create("alice.example", "", "app", "feeds", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(alice, "alice.example", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"domain": "alice.example", "apex": true}); err != nil {
		t.Fatal(err)
	}
	networks_database().exec("delete from actors")
	networks_database().exec("delete from identities")
	networks_database().exec("delete from firehose")
}

// TestRestoreOwnDomainTarget: a restored account whose own domain's handle is
// held again here, which its restore could not move, waits to move onto its
// own domain, reads so, and moves there when its user asks, taking the domain
// itself as its handle again.
func TestRestoreOwnDomainTarget(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_named(t, alice, did, "at://alice.example")
	restore_test_own(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	row := account_hosted_get(alice, "b1")
	if row == nil || !atproto_restoring(row) {
		t.Fatalf("CONTROL: the account is not inactive: %v", row)
	}
	present, _ := account_present(alice, row)["restoring"].(map[string]any)
	if present == nil || present["name"] != "alice" || present["domain"] != "alice.example" {
		t.Errorf("THE POINT: the account waiting to move onto its own domain reads as %v", present)
	}
	if _, err := api_account_update(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}}); err != nil {
		t.Fatalf("THE POINT: the move was refused: %v", err)
	}
	row = account_hosted_get(alice, "b1")
	if data := account_data(row); atproto_restoring(row) || data["domain"] != "alice.example" || data["apex"] != true || row_string(row, "identifier") != "alice.example" {
		t.Errorf("THE POINT: the account did not move onto its own domain itself: %v", row)
	}
	last := plc.last(did)
	if aliases := object_strings(last["alsoKnownAs"]); len(aliases) == 0 || aliases[0] != "at://alice.example" || !plc_holds(last, keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("alice.example")) {
		t.Errorf("THE POINT: the identity moved = %v", last)
	}
}

// TestRestoreTargetChanged: an account its user was shown moving onto its own
// domain, whose handle there is released meanwhile, waits for no domain - no
// domain being the server's own to fall back on - and moves where its user
// asks: with no domain named, onto the one they were shown, the name asked
// reserved again there; a move naming no domain of an account shown none is
// refused, nothing moved, reserved or asked of the directory.
func TestRestoreTargetChanged(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_named(t, alice, did, "at://alice.example")
	restore_test_own(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	shown := func() string {
		present, _ := account_present(alice, account_hosted_get(alice, "b1"))["restoring"].(map[string]any)
		domain, _ := present["domain"].(string)
		return domain
	}
	if domain := shown(); domain != "alice.example" {
		t.Fatalf("CONTROL: the account reads as moving onto %q", domain)
	}
	db_open("db/users.db").exec("delete from handles where user=? and domain='alice.example'", alice.UID)
	if target := restore_target(alice, account_hosted_get(alice, "b1")); target != "" {
		t.Errorf("THE POINT: with its own handle released, the account waits to move onto %q", target)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)

	// Shown none, and naming none, it is refused.
	db_user_brief(alice, "user").exec("update accounts set data=json_remove(data, '$.restoring.domain') where id='b1'")
	before, reads, held := json_encode(plc.last(did)), plc.reads, len(handles_user(alice.UID))
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alicia")}}); !restore_test_refused(err, "errors.invalid_request", http.StatusBadRequest) {
		t.Errorf("THE POINT: a move naming no domain, the account shown none, = %v", err)
	}
	if json_encode(plc.last(did)) != before || plc.reads != reads || len(handles_user(alice.UID)) != held || !atproto_restoring(account_hosted_get(alice, "b1")) {
		t.Errorf("THE POINT: the refused move moved the account, asked the directory or reserved a name: %v", plc.last(did))
	}

	// Shown its own domain, it moves there when asked, the name reserved.
	db_user_brief(alice, "user").exec("update accounts set data=json_set(data, '$.restoring.domain', 'alice.example') where id='b1'")
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alicia")}}); err != nil {
		t.Fatalf("THE POINT: the move onto the domain shown was refused: %v", err)
	}
	row := account_hosted_get(alice, "b1")
	if data := account_data(row); atproto_restoring(row) || data["domain"] != "alice.example" || data["handle"] != "alicia" {
		t.Errorf("THE POINT: the account did not move onto the name asked on the domain shown: %v", row)
	}
	if h := handle_get("alice.example", "alicia"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: the name asked was not reserved for her: %+v", h)
	}
}

// TestRestoreTargetShown: a move asked for with the domain its user was shown
// is refused as changed for as long as the account moves onto another, not
// only the first time, whichever order the keywords come in, and nothing is
// moved, reserved or asked of the directory; asked with the domain it moves
// onto, it moves there.
func TestRestoreTargetShown(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_named(t, alice, did, "at://alice.example")
	restore_test_own(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	before, reads, held := json_encode(plc.last(did)), plc.reads, len(handles_user(alice.UID))
	for _, kwargs := range [][]sl.Tuple{
		{{sl.String("handle"), sl.String("alicia")}, {sl.String("domain"), sl.String("example.com")}},
		{{sl.String("domain"), sl.String("example.com")}, {sl.String("handle"), sl.String("alicia")}},
	} {
		_, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, kwargs)
		if !restore_test_refused(err, "errors.account_target_changed", http.StatusConflict) {
			t.Errorf("THE POINT: the move onto a domain the user was not shown, asked as %v, = %v", kwargs, err)
		}
	}
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || account_data(row)["domain"] != "alice.example" {
		t.Fatalf("THE POINT: a refused move moved the account: %v", row)
	}
	if json_encode(plc.last(did)) != before || plc.reads != reads || len(handles_user(alice.UID)) != held {
		t.Errorf("THE POINT: a refused move asked the directory or reserved a name: %v", plc.last(did))
	}
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("domain"), sl.String("alice.example")}, {sl.String("handle"), sl.String("alice")}}); err != nil {
		t.Fatalf("THE POINT: the move asked with the domain it moves onto was refused: %v", err)
	}
	if row := account_hosted_get(alice, "b1"); atproto_restoring(row) || account_data(row)["domain"] != "alice.example" || row_string(row, "identifier") != "alice.example" {
		t.Errorf("THE POINT: the account did not move onto its own domain: %v", row)
	}
}

// TestRestoreOwnDomainRemoved: on its own domain, held again here, a restored
// account's identity names the same endpoint with the same key whether its
// old server still serves it or this server moved it, so it is this
// server's only while the operation this server sent to move it is its last.
// One whose move the directory took, its answer lost, is ended as it is
// removed: at once with the directory read, and by the tombstone it owes
// with the directory not to be read. One never moved from here is removed,
// or its user deleted, with its identity left to the old server, nothing
// sent or owed for it.
func TestRestoreOwnDomainRemoved(t *testing.T) {
	for _, c := range []struct {
		name       string
		moved      bool
		unreadable bool
		deleted    bool
	}{
		{"moved, removed", true, false, false},
		{"moved, removed with the directory unreadable", true, true, false},
		{"never moved, removed", false, false, false},
		{"never moved, removed with the directory unreadable", false, true, false},
		{"never moved, its user deleted", false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			did := atproto_did(account_hosted_get(alice, "b1"))
			// The old server served the account on the domain itself. One it
			// served under another alias is moved by changing that, which
			// the directory takes and whose answer is lost; one under the
			// domain itself is restored while the directory cannot be read,
			// and nothing of it is sent.
			if c.moved {
				restore_test_named(t, alice, did, "at://alice.alice.example")
			} else {
				restore_test_named(t, alice, did, "at://alice.example")
			}
			restore_test_own(t, alice)
			plc.set(func(f *plc_fake) { f.blind, f.unreadable = c.moved, !c.moved })
			restore_test_restored(t, alice)
			plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
			if !atproto_restoring(account_hosted_get(alice, "b1")) || !plc_holds(plc.last(did), keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("alice.example")) {
				t.Fatalf("CONTROL: the account is not inactive with its identity naming its own domain: %v", plc.last(did))
			}
			before := json_encode(plc.last(did))
			plc.lock.Lock()
			log := len(plc.logs[did])
			plc.lock.Unlock()
			plc.set(func(f *plc_fake) { f.unreadable = c.unreadable })
			var err error
			if c.deleted {
				db_create()
				_, err = user_delete(alice.UID)
			} else {
				_, err = api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil)
			}
			plc.set(func(f *plc_fake) { f.unreadable = false })
			if err != nil {
				t.Fatal(err)
			}
			if account_hosted_get(alice, "b1") != nil {
				t.Fatal("CONTROL: the account was not removed")
			}
			plc_test_resend()
			if kind, _ := plc.last(did)["type"].(string); c.moved && kind != "plc_tombstone" {
				t.Errorf("THE POINT: the identity this server moved, on the account's own domain, was left as it was: %v", kind)
			}
			after := json_encode(plc.last(did))
			plc.lock.Lock()
			sent := len(plc.logs[did])
			plc.lock.Unlock()
			if !c.moved && (after != before || sent != log) {
				t.Errorf("THE POINT: the old server's identity was changed: %s", after)
			}
			if plc_test_kept() != 0 || keypair_get(alice, did, key_rotation) != nil {
				t.Error("an operation or a key outlived the account's identity")
			}
		})
	}
}

// TestRestoreOwnDomainOvertaken: on its own domain, a restored account whose
// identity this server moved, as the operation it sent being the last
// confirms, is tombstoned only after that operation: one its old server
// writes between that read and the tombstone's, naming the same endpoint with
// the same key, is not this server's to end, and the identity is left as it
// is.
func TestRestoreOwnDomainOvertaken(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_named(t, alice, did, "at://alice.alice.example")
	restore_test_own(t, alice)
	plc.set(func(f *plc_fake) { f.blind = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	rotation := keypair_get(alice, "b1", key_rotation)
	if !atproto_restoring(account_hosted_get(alice, "b1")) || !plc_holds(plc.last(did), rotation.Public, atproto_endpoint("alice.example")) {
		t.Fatalf("CONTROL: the account is not inactive with its identity moved onto its own domain: %v", plc.last(did))
	}
	// The old server's operation lands once the removal has read the
	// identity as this server's.
	var written map[string]any
	plc.set(func(f *plc_fake) {
		f.hook = func(identity string) {
			if identity != did || written != nil {
				return
			}
			log := f.logs[did]
			last := log[len(log)-1]
			previous, _ := plc_cid(last)
			op := map[string]any{"type": "plc_operation", "prev": previous, "rotationKeys": last["rotationKeys"], "verificationMethods": last["verificationMethods"], "services": last["services"], "alsoKnownAs": []any{"at://alice.alice.example"}}
			if plc_sign(op, rotation.Private) == nil {
				written = op
				f.logs[did] = append(log, op)
			}
		}
	})
	_, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil)
	plc.set(func(f *plc_fake) { f.hook = nil })
	if err != nil {
		t.Fatal(err)
	}
	if written == nil {
		t.Fatal("CONTROL: the old server's operation was not written")
	}
	plc_test_resend()
	if json_encode(plc.last(did)) != json_encode(written) {
		t.Errorf("THE POINT: the identity its old server wrote to since was changed: %v", plc.last(did))
	}
	if plc_test_kept() != 0 {
		t.Error("an operation was kept for the identity")
	}
}

// TestRestoreOwedEveryMove: a restored account whose identity one settling
// moved onto this server's domain, and a later one tried to move onto its
// own domain without the directory taking it, owes its tombstone after each
// operation sent: removed with the directory unreadable, it is ended once the
// directory reads, the identity's last operation being the first move's.
func TestRestoreOwedEveryMove(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_named(t, alice, did, "at://alice.alice.example")
	restore_test_own(t, alice)
	// The first settling, the handle on its own domain not held here,
	// moves it onto this server's domain; the directory takes the move and
	// its answer is lost.
	db_open("db/users.db").exec("delete from handles where user=? and domain='alice.example'", alice.UID)
	plc.set(func(f *plc_fake) { f.blind = true })
	restore_test_restored(t, alice)
	plc.set(func(f *plc_fake) { f.blind, f.unreadable = false, false })
	rotation := keypair_get(alice, "b1", key_rotation).Public
	if !atproto_restoring(account_hosted_get(alice, "b1")) || !plc_holds(plc.last(did), rotation, atproto_endpoint("example.com")) {
		t.Fatalf("CONTROL: the first move did not leave the identity naming this server's domain: %v", plc.last(did))
	}
	moved := json_encode(plc.last(did))
	// The handle held again, the next settling moves it onto its own
	// domain; the directory answers that it failed, not taking it.
	if _, err := handle_reserve(alice, "alice.example", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.deaf = true })
	if err := restore_hosted(alice); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.deaf = false })
	if sent := restore_operations(account_hosted_get(alice, "b1")); len(sent) != 2 || json_encode(plc.last(did)) != moved {
		t.Fatalf("CONTROL: the moves sent %v, the identity %v", sent, plc.last(did))
	}
	if _, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if plc_test_kept() != 1 {
		t.Fatal("CONTROL: no tombstone owed")
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_resend()
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: the identity naming this server was left as it is: %v", plc.last(did))
	}
}

// TestRestoreApexChecked: a restored account takes the domain itself as its
// handle only as an account made here would: not on this server's domain,
// which a bundle may claim, nor where another account of the user's took it.
func TestRestoreApexChecked(t *testing.T) {
	t.Run("this server's domain", func(t *testing.T) {
		alice, _, plc := create_appview_test_env(t)
		did := atproto_did(account_hosted_get(alice, "b1"))
		networks_database().exec("delete from actors")
		networks_database().exec("delete from identities")
		if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"apex": true}); err != nil {
			t.Fatal(err)
		}
		restore_test_restored(t, alice)
		restore_test_moved(t, alice, plc, did, "alice")
		if row := account_hosted_get(alice, "b1"); account_data(row)["apex"] != nil {
			t.Errorf("THE POINT: the account took this server's domain as its handle: %v", row)
		}
	})
	t.Run("taken by another account", func(t *testing.T) {
		alice, _, plc := create_appview_test_env(t)
		did := atproto_did(account_hosted_get(alice, "b1"))
		restore_test_named(t, alice, did, "at://alice.example")
		restore_test_own(t, alice)
		if err := restore_deactivate(alice.UID); err != nil {
			t.Fatal(err)
		}
		// Moved here first, on the domain itself.
		db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b3', 'bluesky', '', 'alice.example', ?, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "boss", "domain": "alice.example", "apex": true, "did": "did:plc:b3"}))
		restore_hosted(alice)
		row := account_hosted_get(alice, "b1")
		if atproto_restoring(row) || account_data(row)["domain"] != "alice.example" {
			t.Fatalf("CONTROL: the account did not move onto its own domain: %v", row)
		}
		if account_data(row)["apex"] != nil || row_string(row, "identifier") != "alice.alice.example" {
			t.Errorf("THE POINT: the account took the domain another account of hers took: %v", row)
		}
		if aliases := object_strings(plc.last(did)["alsoKnownAs"]); len(aliases) == 0 || aliases[0] != "at://alice.alice.example" {
			t.Errorf("THE POINT: the identity moved as %v", aliases)
		}
	})
}

// TestRestoreArrivedRegistersFirst: an account whose actor cannot be
// registered as it arrives - its id taken meanwhile by another user's - is
// left waiting to move, not marked moved, and moves when asked again once the
// id is free.
func TestRestoreArrivedRegistersFirst(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	root := user_by_uid("u-root")
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_inactive(t, alice, plc, did)
	asked := 0
	plc.set(func(f *plc_fake) {
		f.hook = func(identity string) {
			if identity != did {
				return
			}
			// After the registrations are checked, before the move is sent.
			if asked++; asked == 2 {
				networks_database().exec("insert into actors (id, user, domain, handle, network, created) values ('b1', ?, 'example.com', 'root', 'fediverse', 1)", root.UID)
			}
		}
	})
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	_, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
	plc.set(func(f *plc_fake) { f.hook = nil })
	if err == nil {
		t.Fatal("CONTROL: the move was not refused")
	}
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || !atproto_deactivated(row) {
		t.Errorf("THE POINT: an account registered nowhere was marked moved: %v", row)
	}
	networks_database().exec("delete from actors where id='b1' and user=?", root.UID)
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}}); err != nil {
		t.Fatalf("THE POINT: the account could not be moved again: %v", err)
	}
	restore_test_moved(t, alice, plc, did, "alice")
}

// TestRestoreReleaseOwnHandle: a name reserved for a move that failed is
// released only while it is still the user's handle: one released meanwhile
// and reserved by someone else stays theirs, though the user is an
// administrator, and a community name of the user's stays.
func TestRestoreReleaseOwnHandle(t *testing.T) {
	alice, root := create_handles_test_env(t)
	if _, err := handle_reserve(alice, "example.com", "zed", "handle"); err != nil {
		t.Fatal(err)
	}
	restore_release(root, "example.com", "zed")
	if h := handle_get("example.com", "zed"); h == nil || h.User != alice.UID {
		t.Errorf("THE POINT: another user's name was released: %+v", h)
	}
	if _, err := handle_reserve(root, "example.com", "zoe", "community"); err != nil {
		t.Fatal(err)
	}
	restore_release(root, "example.com", "zoe")
	if h := handle_get("example.com", "zoe"); h == nil || h.User != root.UID {
		t.Errorf("THE POINT: a community name was released: %+v", h)
	}
	if _, err := handle_reserve(root, "example.com", "zak", "handle"); err != nil {
		t.Fatal(err)
	}
	restore_release(root, "example.com", "zak")
	if h := handle_get("example.com", "zak"); h != nil {
		t.Errorf("CONTROL: the user's own handle was not released: %+v", h)
	}
}

// restore_test_carried puts a copy of alice's b1 in root's database as id, on
// rooty@example.com, as root's restore of a bundle holding it brings it: its
// keys and its identity.
func restore_test_carried(t *testing.T, alice *User, root *User, id string) {
	t.Helper()
	var keys []keypair
	if err := db_user_brief(alice, "user").scans(&keys, "select * from keys where account='b1'"); err != nil || len(keys) == 0 {
		t.Fatalf("alice's keys not read: %v", err)
	}
	db := db_user_brief(root, "user")
	for _, k := range keys {
		db.exec("insert into keys (account, kind, algorithm, public, private, created) values (?, ?, ?, ?, ?, ?)", id, k.Kind, k.Algorithm, k.Public, k.Private, k.Created)
	}
	data := json_encode(map[string]any{"hosted": true, "handle": "rooty", "domain": "example.com", "did": atproto_did(account_hosted_get(alice, "b1"))})
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'bluesky', '', 'rooty.example.com', ?, 1, 1)", id, data)
}

// TestRestoreOwedTombstoneReclaimed: an identity whose tombstone an account
// removed here owes, moved here again by another user's restore, is that
// user's: the tombstone and the key kept for it go as the identity is
// registered, and the identity is not ended.
func TestRestoreOwedTombstoneReclaimed(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	root := user_by_uid("u-root")
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_carried(t, alice, root, "r9")
	plc_head_forget(did)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	if owed, _ := networks_database().row("select operation from operations where did=?", did); restore_test_decoded(row_string(owed, "operation"))["user"] != alice.UID || keypair_get(alice, did, key_rotation) == nil {
		t.Fatalf("CONTROL: no tombstone owed for the removed account: %v", owed)
	}

	restore_test_restored(t, root)
	if row := account_hosted_get(root, "r9"); row == nil || atproto_restoring(row) {
		t.Fatalf("CONTROL: root's restored account did not move here: %v", row)
	}
	if user, _, _ := atproto_identity(did); user == nil || user.UID != root.UID {
		t.Fatal("CONTROL: the identity is not registered as root's")
	}
	if n := plc_test_kept(); n != 0 {
		t.Errorf("THE POINT: %d operations still kept for the identity root holds", n)
	}
	if keypair_get(alice, did, key_rotation) != nil {
		t.Error("THE POINT: the key kept for the tombstone outlived it")
	}
	plc_test_resend()
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
		t.Error("THE POINT: the identity root holds was ended by the tombstone another account owed")
	}
}

// TestPlcOwedHeldHere: a tombstone owed for an identity another account here
// holds by the time it can be sent is dropped with its key, and the identity
// is not ended.
func TestPlcOwedHeldHere(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	root := user_by_uid("u-root")
	did := atproto_did(account_hosted_get(alice, "b1"))
	atproto_register(did, "r9", root)
	if err := plc_owe(alice, "b1", did, keypair_get(alice, "b1", key_rotation).Public, atproto_endpoint("example.com"), nil); err != nil {
		t.Fatal(err)
	}
	if plc_test_kept() != 1 || keypair_get(alice, did, key_rotation) == nil {
		t.Fatal("CONTROL: no tombstone owed")
	}
	plc_test_resend()
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
		t.Error("THE POINT: the identity another account holds was ended by an owed tombstone")
	}
	if plc_test_kept() != 0 || keypair_get(alice, did, key_rotation) != nil {
		t.Error("THE POINT: the owed tombstone or its key outlived it")
	}
}

// TestPlcClaimSquatted: an operation a crafted bundle's account left kept
// for an identity it never held does not keep the identity's own account,
// once registered here, from keeping its own.
func TestPlcClaimSquatted(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	root := user_by_uid("u-root")
	restore_test_away(t, alice, atproto_did(account_hosted_get(alice, "b1")))
	victim := restore_test_victim(t, root)
	// The victim's account is not here yet.
	networks_database().exec("delete from identities where did=?", victim)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"did": victim}); err != nil {
		t.Fatal(err)
	}
	restore_test_restored(t, alice)
	// A move onto example.com begun, as one is noted before its operation
	// goes, so the removal owes the identity's tombstone there.
	if err := restore_note(alice, "b1", "domain", "example.com"); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	kept := func() map[string]any {
		row, _ := networks_database().row("select operation from operations where did=?", victim)
		return restore_test_decoded(row_string(row, "operation"))
	}
	if kept()["user"] != alice.UID {
		t.Fatalf("CONTROL: the crafted account kept nothing for the identity: %v", kept())
	}
	atproto_register(victim, "r1", root)
	if err := plc_keep(root.UID, "r1", victim, map[string]any{"type": "plc_key"}, "", ""); err != nil || kept()["user"] != root.UID {
		t.Errorf("THE POINT: the identity's own account could not keep its operation: %v %v", err, kept())
	}
}

// TestUserDeleteAccountsUnread: a user whose accounts cannot be read is not
// deleted, since their hosted accounts would go without being ended: the
// deletion is refused, and ends them once they can be read.
func TestUserDeleteAccountsUnread(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	db_create()
	// The list's read fails while the table and its columns are there.
	accounts_test_unreadable(t, alice, true)
	_, err := user_delete(alice.UID)
	accounts_test_unreadable(t, alice, false)
	if err == nil {
		t.Error("THE POINT: the user was deleted though their accounts could not be read")
	}
	if found, _ := db_open("db/users.db").exists("select 1 from users where uid=?", alice.UID); !found {
		t.Fatal("THE POINT: the user is gone")
	}
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
		t.Error("CONTROL: the identity was ended by a refused deletion")
	}
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("CONTROL: the deletion did not end the identity: %v", kind)
	}
}

// TestUserDeleteAccountsUnusable: a user whose accounts or keys table lacks a
// column it is read from, as a crafted restore bundle's user.db may, holds
// nothing those tables could end, and is deleted all the same rather than
// refused at every attempt.
func TestUserDeleteAccountsUnusable(t *testing.T) {
	for _, c := range []struct {
		name      string
		statement string
	}{
		{"accounts lacking a column", "alter table accounts rename column enabled to hidden"},
		{"keys lacking a column", "alter table keys rename column private to secret"},
		{"keys lacking their account", "alter table keys rename column account to holder"},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _ := create_atproto_test_env(t)
			if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
				t.Fatal(err)
			}
			// A fediverse account reads its key as it goes, and a tombstone
			// owed from before reads the key kept for it.
			actor_register(alice, "f1", "fediverse", "example.com", "alice")
			if err := plc_keep(alice.UID, "b9", "did:plc:owedowedowedowedowedowed", map[string]any{"type": "plc_tombstone"}, "", ""); err != nil {
				t.Fatal(err)
			}
			db_create()
			db_user_brief(alice, "user").exec(c.statement)
			if _, err := user_delete(alice.UID); err != nil {
				t.Errorf("THE POINT: the deletion was refused: %v", err)
			}
			if found, _ := db_open("db/users.db").exists("select 1 from users where uid=?", alice.UID); found {
				t.Error("THE POINT: the user is still there")
			}
		})
	}
}

// TestKeypairsCreateUnusable: an account's keys made over a keys table that
// lacks a column a key is read from, which reads as holding none, fail with
// the error rather than a panic.
func TestKeypairsCreateUnusable(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	db_user_brief(alice, "user").exec("alter table keys rename column private to secret")
	var err error
	fault := func() (fault any) {
		defer func() { fault = recover() }()
		err = keypairs_create(alice, "b7", "bluesky")
		return nil
	}()
	if fault != nil || err == nil {
		t.Errorf("THE POINT: keys made over a keys table not usable = %v, panic %v", err, fault)
	}
}
