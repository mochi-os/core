// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/repo/mst"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/events"
	"github.com/gin-gonic/gin"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car"
	carutil "github.com/ipld/go-car/util"
	sl "go.starlark.net/starlark"
)

// repository_test_post is a post record saying text.
func repository_test_post(text string) map[string]any {
	return map[string]any{"$type": "app.bsky.feed.post", "text": text, "createdAt": "2026-11-23T00:00:00Z"}
}

// repository_test_operation is the operation writing a post at a path.
func repository_test_operation(t *testing.T, path string, text string) repository_operation {
	t.Helper()
	_, data, c, err := repository_encode(repository_test_post(text))
	if err != nil {
		t.Fatal(err)
	}
	return repository_operation{path: path, cid: &c, data: data}
}

// repository_test_commit makes a change under the repository's writer.
func repository_test_commit(user *User, account string, ops []repository_operation) (*repository_event, error) {
	release := repository_lock(user, account)
	defer release()
	return repository_commit(context.Background(), repository_get(user, account), ops)
}

// repository_test_write writes a post under the repository's writer, answering
// whether it was committed now.
func repository_test_write(t *testing.T, user *User, account string, rkey string, text string, sourced bool) bool {
	t.Helper()
	release := repository_lock(user, account)
	defer release()
	_, committed, err := repository_write(context.Background(), repository_get(user, account), "app.bsky.feed.post", rkey, repository_test_post(text), sourced)
	if err != nil {
		t.Fatalf("writing %s: %v", rkey, err)
	}
	return committed
}

// repository_test_waiting counts an account's waiting operations.
func repository_test_waiting(user *User, account string) int64 {
	row, _ := db_user_brief(user, "networks").row("select count(*) as n from waiting where account=?", account)
	return row_int(row, "n")
}

// repository_test_events decodes every frame on the stream after a sequence.
func repository_test_events(t *testing.T, after int64) []*events.XRPCStreamEvent {
	t.Helper()
	var out []*events.XRPCStreamEvent
	for {
		rows := stream_kept(after)
		if len(rows) == 0 {
			return out
		}
		for _, row := range rows {
			var event events.XRPCStreamEvent
			if err := event.Deserialize(bytes.NewReader(repository_bytes(row["body"]))); err != nil {
				t.Fatalf("frame %d: %v", row_int(row, "sequence"), err)
			}
			out = append(out, &event)
			after = row_int(row, "sequence")
		}
	}
}

// repository_test_commits is the commit events of an identifier after a
// sequence.
func repository_test_commits(t *testing.T, did string, after int64) []*comatproto.SyncSubscribeRepos_Commit {
	t.Helper()
	var out []*comatproto.SyncSubscribeRepos_Commit
	for _, event := range repository_test_events(t, after) {
		if event.RepoCommit != nil && event.RepoCommit.Repo == did {
			out = append(out, event.RepoCommit)
		}
	}
	return out
}

// repository_test_chain checks commits as a relay does - each verifies, and
// each follows on from the one before, its prevData the root that one made
// and its since that one's revision - from the root and revision before the
// first. Answers the root and revision after the last.
func repository_test_chain(t *testing.T, commits []*comatproto.SyncSubscribeRepos_Commit, root string, rev string) (string, string) {
	t.Helper()
	for _, c := range commits {
		if _, err := atrepo.VerifyCommitMessage(context.Background(), c); err != nil {
			t.Errorf("THE POINT: commit %s does not verify: %v", c.Rev, err)
		}
		commit, _, err := atrepo.LoadCommitFromCAR(context.Background(), bytes.NewReader(c.Blocks))
		if err != nil {
			t.Fatalf("commit %s: %v", c.Rev, err)
		}
		prior, since := "", ""
		if c.PrevData != nil {
			prior = c.PrevData.String()
		}
		if c.Since != nil {
			since = *c.Since
		}
		if prior != root || since != rev {
			t.Errorf("THE POINT: commit %s follows %q %q, not the %q %q before it", c.Rev, prior, since, root, rev)
		}
		if rev != "" && c.Rev <= rev {
			t.Errorf("THE POINT: revision %s does not rise past %s", c.Rev, rev)
		}
		root, rev = commit.Data.String(), c.Rev
	}
	return root, rev
}

// repository_test_archive is the repository a relay reads with getRepo.
func repository_test_archive(t *testing.T, did string) (*atrepo.Commit, *atrepo.Repo, []byte) {
	t.Helper()
	w := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getRepo?did="+did)
	if w.Code != http.StatusOK {
		t.Fatalf("getRepo = %d %s", w.Code, w.Body.String())
	}
	commit, repo, err := atrepo.LoadRepoFromCAR(context.Background(), bytes.NewReader(w.Body.Bytes()))
	if err != nil {
		t.Fatalf("the archive does not load: %v", err)
	}
	return commit, repo, w.Body.Bytes()
}

// repository_test_blocks is the set of blocks an archive holds.
func repository_test_blocks(t *testing.T, archive []byte) map[string]bool {
	t.Helper()
	reader, err := car.NewCarReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	for {
		block, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return set
		}
		if err != nil {
			t.Fatal(err)
		}
		set[block.Cid().String()] = true
	}
}

// repository_test_kept is the set of blocks an account keeps.
func repository_test_kept(user *User, account string) map[string]bool {
	rows, _ := db_user_brief(user, "networks").rows("select cid from blocks where account=?", account)
	set := map[string]bool{}
	for _, row := range rows {
		set[row_string(row, "cid")] = true
	}
	return set
}

// repository_test_xrpc drives one request to the data server, safely from
// any goroutine, and answers its status and decoded answer.
func repository_test_xrpc(method string, name string, token string, body any) (int, map[string]any, http.Header) {
	var reader io.Reader = bytes.NewReader(nil)
	switch b := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(b)
	default:
		reader = strings.NewReader(json_encode(b))
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, "https://example.com/xrpc/"+name, reader)
	c.Request.Host = "example.com"
	if _, raw := body.([]byte); !raw && body != nil {
		c.Request.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		c.Request.Header.Set("Authorization", "Bearer "+token)
	}
	if !atproto_route(c) {
		return 0, nil, nil
	}
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	return w.Code, answer, w.Header()
}

// repository_test_xrpc_typed is repository_test_xrpc for raw bytes a client
// declares the type of, as an upload does.
func repository_test_xrpc_typed(method string, name string, token string, body []byte, kind string) (int, map[string]any, http.Header) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, "https://example.com/xrpc/"+name, bytes.NewReader(body))
	c.Request.Host = "example.com"
	c.Request.Header.Set("Content-Type", kind)
	if token != "" {
		c.Request.Header.Set("Authorization", "Bearer "+token)
	}
	if !atproto_route(c) {
		return 0, nil, nil
	}
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	return w.Code, answer, w.Header()
}

// repository_test_second gives root a hosted Bluesky account c1, a second
// repository on the server.
func repository_test_second(t *testing.T) *User {
	t.Helper()
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "carol", "handle"); err != nil {
		t.Fatal(err)
	}
	db_user_brief(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('c1', 'bluesky', '', 'carol.example.com', '{\"hosted\":true,\"handle\":\"carol\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(root, "c1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	actor_register(root, "c1", "bluesky", "example.com", "carol")
	if err := atproto_account_create(context.Background(), root, "c1"); err != nil {
		t.Fatal(err)
	}
	return root
}

// TestRepositoryConcurrentWrites: writes made at once to one account - an
// app's posts through the account and a Bluesky client's likes - each commit
// from the root the one before left: every record is in the tree a relay
// reads, and the commits on the stream follow on from one another.
func TestRepositoryConcurrentWrites(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	ctx := context.Background()
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	access, _ := xrpc_signin(t, alice)
	before := repository_get(alice, "b1")
	after := stream_last()
	const writers = 16
	var wg sync.WaitGroup
	failures := make(chan string, 2*writers)
	for i := range writers {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := atproto_create(ctx, alice, row, map[string]any{"text": fmt.Sprintf("From Mochi %d", i)}, "", false); err != nil {
				failures <- err.Error()
			}
		}()
		go func() {
			defer wg.Done()
			like := map[string]any{"$type": "app.bsky.feed.like", "subject": map[string]any{"uri": fmt.Sprintf("at://did:plc:bobbobbobbobbobbobbobbob/app.bsky.feed.post/3p%d", i), "cid": "bafyreigwtffq5rlqskq6f4xx2t5vakrwrcytiffms7krlk53yxh4gcjok4"}, "createdAt": "2026-11-23T00:00:00Z"}
			if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.like", "record": like}); code != http.StatusOK {
				failures <- fmt.Sprintf("%d %v", code, answer)
			}
		}()
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Errorf("a write failed: %s", failure)
	}

	_, repo, _ := repository_test_archive(t, did)
	held := 0
	for _, collection := range []string{"app.bsky.feed.post", "app.bsky.feed.like"} {
		items, _ := repository_records(alice, "b1", collection, 1000, "", false)
		for _, item := range items {
			_, c, err := repo.GetRecordBytes(ctx, syntax.NSID(collection), syntax.RecordKey(item["rkey"].(string)))
			if err != nil || c.String() != item["cid"] {
				t.Errorf("THE POINT: record %s/%s is in the index and not in the tree: %v", collection, item["rkey"], err)
			}
			held++
		}
	}
	if held != 2*writers {
		t.Errorf("THE POINT: %d records held, want %d", held, 2*writers)
	}
	commits := repository_test_commits(t, did, after)
	if len(commits) != 2*writers {
		t.Errorf("THE POINT: %d commits for %d writes", len(commits), 2*writers)
	}
	root, rev := repository_test_chain(t, commits, before.root, before.rev)
	if r := repository_get(alice, "b1"); r.root != root || r.rev != rev {
		t.Errorf("THE POINT: the repository stands at %s %s, the stream at %s %s", r.root, r.rev, root, rev)
	}

	// A caller's copy of the row that another commit has passed since is read
	// afresh: the commit starts from the repository as it stands.
	stale := repository_get(alice, "b1")
	repository_test_write(t, alice, "b1", "3fresh", "Fresh", false)
	release := repository_lock(alice, "b1")
	_, err := repository_commit(ctx, stale, []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3stale", "Stale")})
	release()
	if err != nil {
		t.Fatalf("THE POINT: a commit from a copy of the row passed since: %v", err)
	}
	_, repo, _ = repository_test_archive(t, did)
	for _, rkey := range []string{"3fresh", "3stale"} {
		if _, _, err := repo.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(rkey)); err != nil {
			t.Errorf("THE POINT: %s is not in the tree: %v", rkey, err)
		}
	}
}

// TestRepositoryWaitingKept: what waits for the budget is dropped only with
// the commit that makes it; an account whose commit fails keeps its waits
// for the next pass, and the account after it is drained still.
func TestRepositoryWaitingKept(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	for _, rkey := range []string{"3aaa", "3aab"} {
		if repository_test_write(t, alice, "b1", rkey, "Waits "+rkey, true) {
			t.Fatal("CONTROL: a sourced write went with the budget spent")
		}
	}
	if repository_test_write(t, root, "c1", "3caa", "Waits too", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	atproto_budget_hour = 1500

	// b1 cannot commit: its signing key is gone for now.
	keys := db_user(alice, "user")
	defer keys.close()
	key, _ := keys.row("select * from keys where account='b1' and kind=?", key_signing)
	keys.exec("delete from keys where account='b1' and kind=?", key_signing)
	if made := atproto_drain(ctx); made != 1 {
		t.Errorf("THE POINT: the pass made %d commits, want c1's after b1's failed", made)
	}
	if n := repository_test_waiting(alice, "b1"); n != 2 {
		t.Errorf("THE POINT: %d of b1's 2 waits kept after its commit failed", n)
	}
	if n := repository_test_waiting(root, "c1"); n != 0 {
		t.Errorf("c1 still has %d waits", n)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3aab"); id == "" {
		t.Error("a waiting record is no longer readable")
	}

	keys.exec("insert into keys (account, kind, algorithm, public, private, created) values (?, ?, ?, ?, ?, ?)", key["account"], key["kind"], key["algorithm"], key["public"], key["private"], key["created"])
	if made := atproto_drain(ctx); made != 1 {
		t.Errorf("the next pass made %d commits, want b1's", made)
	}
	if n := repository_test_waiting(alice, "b1"); n != 0 {
		t.Errorf("%d waits left after b1's commit", n)
	}
	_, repo, _ := repository_test_archive(t, atproto_did(account_hosted_get(alice, "b1")))
	for _, rkey := range []string{"3aaa", "3aab"} {
		if _, _, err := repo.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(rkey)); err != nil {
			t.Errorf("THE POINT: the kept wait %s did not reach the tree: %v", rkey, err)
		}
	}
}

// TestRepositoryBudgetByHost: the relay's budget is each host's. With the
// budget of one host spent by a burst of its events, the drain commits what
// waits for an account of another host, though an account of the spent host
// waits from before it, and the repair announces the account of the other
// host; the owner is shown the busiest host's use of the budget, not the
// server's.
func TestRepositoryBudgetByHost(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	relay := create_relay_fake(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := user_by_uid("u-root")
	db_user_brief(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('c1', 'bluesky', '', 'carol.other.example', '{\"hosted\":true,\"handle\":\"carol\",\"domain\":\"other.example\"}', 1, 1)")
	if err := keypairs_create(root, "c1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	actor_register(root, "c1", "bluesky", "other.example", "carol")
	if err := atproto_account_create(ctx, root, "c1"); err != nil {
		t.Fatal(err)
	}
	relay.settle()
	carol := atproto_did(account_hosted_get(root, "c1"))
	saved := atproto_budget_share
	atproto_budget_share = 1
	t.Cleanup(func() { atproto_budget_share = saved })

	atproto_budget_hour = 0
	if repository_test_write(t, alice, "b1", "3aaa", "Waits at example.com", false) || repository_test_write(t, root, "c1", "3caa", "Waits at other.example", false) {
		t.Fatal("CONTROL: a write went with the budget spent")
	}
	db_user_brief(alice, "networks").exec("update waiting set created=created-60 where account='b1'")
	stranger := "did:plc:" + strings.Repeat("s", 24)
	for range 100 {
		stream_append(stranger, "example.com", "#account", map[string]any{"did": stranger, "active": true})
	}
	atproto_budget_hour = 50
	// The events of each host, counted here apart from the budget's own
	// count.
	used := func(host string) int64 {
		return networks_database().integer64("select count(*) from firehose where host=?", host)
	}
	if used("other.example")+1 > atproto_budget_hour || used("example.com") <= atproto_budget_hour {
		t.Fatalf("CONTROL: other.example has used %d of %d, example.com %d", used("other.example"), atproto_budget_hour, used("example.com"))
	}

	if made := atproto_drain(ctx); made != 1 || repository_test_waiting(root, "c1") != 0 || repository_test_waiting(alice, "b1") != 1 {
		t.Errorf("THE POINT: with example.com's budget spent the drain made %d commits, leaving %d waits at other.example and %d at example.com, want 1, 0 and 1", made, repository_test_waiting(root, "c1"), repository_test_waiting(alice, "b1"))
	}

	busiest := used("example.com")
	if hour, day := atproto_budget_busiest(); hour != busiest || day != busiest {
		t.Errorf("THE POINT: the owner is shown %d this hour and %d today, want the busiest host's %d", hour, day, busiest)
	}

	// Each repair asks after b1 and c1 in an order of its own; c1 is
	// announced whichever it asks after first.
	here, there := stream_subscribe("example.com"), stream_subscribe("other.example")
	defer stream_unsubscribe(here)
	defer stream_unsubscribe(there)
	announced := func() int {
		return networks_database().integer("select count(*) from firehose where did=? and kind='#identity'", carol)
	}
	before := announced()
	for round := 1; round <= 8; round++ {
		atproto_repair(ctx)
		if n := announced() - before; n != round {
			t.Fatalf("THE POINT: with example.com's budget spent, %d repairs announced c1 at other.example %d times", round, n)
		}
	}
}

// TestRepositoryWaitingUnread: the drain drops what waits only for an account
// or a repository that is gone, never for one it could not read: with the
// user's accounts unreadable, or the repository, the waits stay for the next
// pass, which commits them.
func TestRepositoryWaitingUnread(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if repository_test_write(t, alice, "b1", "3aaa", "Waits", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	atproto_budget_hour = 1500
	waits := map[string]any{"user": alice.UID, "account": "b1", "own": 0}
	for _, c := range []struct {
		name     string
		database string
		table    string
	}{
		{"the user's accounts", "user", "accounts"},
		{"the repository", "networks", "repositories"},
	} {
		db := db_user(alice, c.database)
		restore := signin_test_failing(db, c.table)
		atproto_drain_account(ctx, waits, map[string]bool{})
		restore()
		db.close()
		if n := repository_test_waiting(alice, "b1"); n != 1 {
			t.Errorf("THE POINT: with %s unreadable the drain left %d of the 1 wait", c.name, n)
		}
	}
	if made := atproto_drain(ctx); made != 1 || repository_test_waiting(alice, "b1") != 0 {
		t.Errorf("CONTROL: readable again, the drain made %d commits", made)
	}
}

// TestRepositoryTreesBounded: the trees the writers keep are held to an
// estimate of the memory they take, from the keys each holds, the least
// lately used going first; the tree just used is kept even alone past the
// bound; and a tree's count of keys follows its commits.
func TestRepositoryTreesBounded(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	kept := func(user *User, account string) *repository_tree {
		repository_trees_lock.Lock()
		defer repository_trees_lock.Unlock()
		return repository_trees[repository_tree_key(user, account)]
	}
	if _, err := repository_test_commit(alice, "b1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3one", "One"), repository_test_operation(t, "app.bsky.feed.post/3two", "Two")}); err != nil {
		t.Fatal(err)
	}
	if _, err := repository_test_commit(alice, "b1", []repository_operation{{path: "app.bsky.feed.post/3one"}}); err != nil {
		t.Fatal(err)
	}
	records, _ := db_user_brief(alice, "networks").row("select count(*) as n from records where account='b1'")
	tree := kept(alice, "b1")
	if tree == nil {
		t.Fatal("CONTROL: no tree kept")
	}
	if keys := tree.keys.Load(); keys != row_int(records, "n") {
		t.Fatalf("THE POINT: the kept tree counts %d keys, the repository holds %d records", keys, row_int(records, "n"))
	}
	saved := repository_trees_bytes
	t.Cleanup(func() { repository_trees_bytes = saved })
	repository_trees_bytes = kept(alice, "b1").size()
	if _, err := repository_test_commit(root, "c1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3three", "Three")}); err != nil {
		t.Fatal(err)
	}
	if kept(alice, "b1") != nil || kept(root, "c1") == nil {
		t.Error("THE POINT: past the bound the tree used least lately was kept")
	}
	repository_trees_bytes = 1
	if _, err := repository_test_commit(alice, "b1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3four", "Four")}); err != nil {
		t.Fatal(err)
	}
	if kept(alice, "b1") == nil || kept(root, "c1") != nil {
		t.Error("THE POINT: the tree just used was not kept alone past the bound")
	}
}

// TestRepositoryTreesMeasuredAtOnce: two accounts' writers committing at once
// each change their own tree's count of keys while the other measures every
// tree kept; run with -race, which reports a count read and written unguarded.
func TestRepositoryTreesMeasuredAtOnce(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	var ops []repository_operation
	for i := range 40 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3race%02d", i), "At once"))
	}
	var wg sync.WaitGroup
	for _, writer := range []struct {
		user    *User
		account string
	}{{alice, "b1"}, {root, "c1"}} {
		wg.Go(func() {
			for _, op := range ops {
				if _, err := repository_test_commit(writer.user, writer.account, []repository_operation{op}); err != nil {
					t.Errorf("%s: %v", writer.account, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// TestAtprotoDrainPassesBusy: the drain, one for the whole server, passes by
// an account whose writer another holds - an import committing, an export -
// rather than wait on it, drains the others, and comes back to it on a later
// pass.
func TestAtprotoDrainPassesBusy(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if repository_test_write(t, alice, "b1", "3busy", "Busy", true) || repository_test_write(t, root, "c1", "3free", "Free", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	atproto_budget_hour = 1500
	release := repository_lock(alice, "b1")
	finished := make(chan int, 1)
	go func() { finished <- atproto_drain(ctx) }()
	select {
	case made := <-finished:
		if made != 1 || repository_test_waiting(root, "c1") != 0 || repository_test_waiting(alice, "b1") != 1 {
			t.Errorf("THE POINT: past the busy account the drain made %d commits, %d and %d waiting", made, repository_test_waiting(alice, "b1"), repository_test_waiting(root, "c1"))
		}
	case <-time.After(10 * time.Second):
		release()
		<-finished
		t.Fatal("THE POINT: the drain waited on an account whose writer another held")
	}
	release()
	if made := atproto_drain(ctx); made != 1 || repository_test_waiting(alice, "b1") != 0 {
		t.Errorf("the next pass, the writer free, made %d commits", made)
	}
}

// TestAtprotoDrainRecovers: a pass of the drain survives an account's commit
// failing as no error does - here its event's telling panicking - and goes
// on to the next account; and an event the stream cannot keep is reported,
// the commit standing, rather than taking the pass down.
func TestAtprotoDrainRecovers(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	root := repository_test_second(t)
	wait := func(rkey string) {
		used, _ := atproto_budget_used("example.com")
		atproto_budget_hour = used
		repository_test_write(t, alice, "b1", rkey, "Waits", true)
		repository_test_write(t, root, "c1", rkey, "Waits", true)
		atproto_budget_hour = 1500
	}

	wait("3one")
	closed := make(chan struct{})
	close(closed)
	stream_lock.Lock()
	stream_subscribers[closed] = "example.com"
	stream_lock.Unlock()
	atproto_drain(ctx)
	stream_lock.Lock()
	delete(stream_subscribers, closed)
	stream_lock.Unlock()
	if repository_test_waiting(alice, "b1") != 0 || repository_test_waiting(root, "c1") != 0 {
		t.Errorf("THE POINT: after one account's commit panicked the next was not drained: %d and %d waiting", repository_test_waiting(alice, "b1"), repository_test_waiting(root, "c1"))
	}

	wait("3two")
	networks_database().exec("create trigger firehose_refused before insert on firehose begin select raise(abort, 'refused for the test'); end")
	made := atproto_drain(ctx)
	networks_database().exec("drop trigger firehose_refused")
	if made != 2 {
		t.Errorf("THE POINT: with the stream refusing its events, the pass made %d commits, want 2", made)
	}
}

// TestRepositoryRemoveWaiting: deleting a record that only ever waited drops
// its wait and commits no deletion, which relays refuse; a commit never
// deletes a key its tree does not hold; and a client deleting such a record
// takes its wait with it, so it does not come back when the budget frees.
func TestRepositoryRemoveWaiting(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	ctx := context.Background()
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	release := repository_lock(alice, "b1")
	r := repository_get(alice, "b1")
	c, committed, err := repository_write(ctx, r, "app.bsky.feed.post", "3waits", repository_test_post("Waits"), false)
	if err != nil || committed {
		release()
		t.Fatalf("CONTROL: an own write with the budget spent: %v %v", committed, err)
	}
	events := stream_last()
	removed, err := repository_remove(ctx, r, "app.bsky.feed.post", "3waits", false)
	release()
	if removed || err != nil {
		t.Errorf("removing a waiting record = %v %v", removed, err)
	}
	if n := repository_test_waiting(alice, "b1"); n != 0 {
		t.Errorf("THE POINT: removing a record that only waited left %d waits", n)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3waits"); id != "" {
		t.Error("the removed record is still readable")
	}
	if repository_test_kept(alice, "b1")[c] {
		t.Error("the removed record's block is kept")
	}
	atproto_budget_hour = 1500
	if made := atproto_drain(ctx); made != 0 || stream_last() != events {
		t.Errorf("THE POINT: the drain made %d commits for a record removed before it went", made)
	}

	if event, err := repository_test_commit(alice, "b1", []repository_operation{{path: "app.bsky.feed.post/3never"}}); event != nil || err != nil || stream_last() != events {
		t.Errorf("THE POINT: deleting a key the tree does not hold committed: %v %v", event, err)
	}

	used, _ = atproto_budget_used("example.com")
	atproto_budget_hour = used + 1
	saved := atproto_budget_share
	atproto_budget_share = 1
	t.Cleanup(func() { atproto_budget_share = saved })
	if repository_test_write(t, alice, "b1", "3later", "Waits for later", true) {
		t.Fatal("CONTROL: the sourced write went")
	}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.deleteRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": "3later"}); code != http.StatusOK {
		t.Fatalf("deleteRecord = %d %v", code, answer)
	}
	if n := repository_test_waiting(alice, "b1"); n != 0 {
		t.Errorf("THE POINT: the client's deletion left %d waits", n)
	}
	atproto_budget_hour = 1500
	atproto_drain(ctx)
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3later"); id != "" {
		t.Error("THE POINT: the record a client deleted came back when the budget freed")
	}
	if len(repository_test_commits(t, did, events)) != 0 {
		t.Error("THE POINT: a commit went out for records that never went")
	}
}

// TestRepositoryCommitNormalised: a change names each path once, its last
// word; past what a relay takes in one commit - operations or bytes - it goes
// out as several, each following on from the one before; a re-signing is a
// commit of nothing, while a change that changes nothing makes no commit; and
// the drain sends a long wait as several commits.
func TestRepositoryCommitNormalised(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	saved_maximum, saved_size := repository_commit_maximum, repository_commit_size
	t.Cleanup(func() { repository_commit_maximum, repository_commit_size = saved_maximum, saved_size })

	r := repository_get(alice, "b1")
	after := stream_last()
	if _, err := repository_test_commit(alice, "b1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3one", "First"), repository_test_operation(t, "app.bsky.feed.post/3one", "Second"), {path: "app.bsky.feed.post/3none"}}); err != nil {
		t.Fatal(err)
	}
	commits := repository_test_commits(t, did, after)
	if len(commits) != 1 || len(commits[0].Ops) != 1 || commits[0].Ops[0].Action != "create" || commits[0].Ops[0].Path != "app.bsky.feed.post/3one" {
		t.Fatalf("THE POINT: two writes to a path and a deletion of nothing made %d commits: %+v", len(commits), commits)
	}
	repository_test_chain(t, commits, r.root, r.rev)
	if _, v := repository_record(alice, "b1", "app.bsky.feed.post", "3one"); v["text"] != "Second" {
		t.Errorf("THE POINT: the path holds %v, not its last write", v)
	}

	repository_commit_maximum = 3
	r = repository_get(alice, "b1")
	after = stream_last()
	var ops []repository_operation
	for i := range 7 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3m%d", i), fmt.Sprintf("Many %d", i)))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	commits = repository_test_commits(t, did, after)
	var sizes []int
	for _, c := range commits {
		sizes = append(sizes, len(c.Ops))
	}
	if fmt.Sprint(sizes) != "[3 3 1]" {
		t.Errorf("THE POINT: seven operations at three a commit went as %v", sizes)
	}
	repository_test_chain(t, commits, r.root, r.rev)
	repository_commit_maximum = saved_maximum

	repository_commit_size = 6000
	r = repository_get(alice, "b1")
	after = stream_last()
	repository_trees_lock.Lock()
	before := repository_trees[repository_tree_key(alice, "b1")]
	repository_trees_lock.Unlock()
	if before == nil {
		t.Fatal("CONTROL: no tree kept before the change")
	}
	kept := before.tree
	ops = nil
	for i := range 6 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3b%d", i), strings.Repeat(strconv.Itoa(i), 1500)))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	commits = repository_test_commits(t, did, after)
	carried := 0
	for _, c := range commits {
		if len(c.Blocks) > repository_commit_size && len(c.Ops) > 1 {
			t.Errorf("THE POINT: a commit of %d operations carries %d bytes of blocks, past %d", len(c.Ops), len(c.Blocks), repository_commit_size)
		}
		carried += len(c.Ops)
	}
	if len(commits) < 2 || carried != 6 {
		t.Errorf("THE POINT: six large records went as %d commits carrying %d", len(commits), carried)
	}
	repository_test_chain(t, commits, r.root, r.rev)
	// The kept tree is changed in place, each part given up undone, so it
	// stands at the root committed.
	repository_trees_lock.Lock()
	held := repository_trees[repository_tree_key(alice, "b1")]
	repository_trees_lock.Unlock()
	if held == nil {
		t.Fatal("CONTROL: no tree kept after the change")
	}
	if held.tree != kept {
		t.Error("THE POINT: the change was made on a copy of the kept tree")
	}
	copied := held.tree.Copy()
	if root, err := copied.RootCID(); err != nil || root.String() != repository_get(alice, "b1").root || held.root != root.String() {
		t.Errorf("THE POINT: the kept tree stands at %v (%v), the repository at %s", root, err, repository_get(alice, "b1").root)
	}
	repository_commit_size = saved_size

	r = repository_get(alice, "b1")
	after = stream_last()
	event, err := repository_test_commit(alice, "b1", nil)
	if err != nil || event == nil {
		t.Fatalf("re-signing = %v %v", event, err)
	}
	commits = repository_test_commits(t, did, after)
	if len(commits) != 1 || len(commits[0].Ops) != 0 || commits[0].Rev == r.rev {
		t.Errorf("THE POINT: re-signing made %d commits", len(commits))
	}
	repository_test_chain(t, commits, r.root, r.rev)
	r = repository_get(alice, "b1")
	after = stream_last()
	event, err = repository_test_commit(alice, "b1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3one", "Second")})
	if err != nil || event != nil || stream_last() != after || repository_get(alice, "b1").rev != r.rev {
		t.Errorf("THE POINT: writing a record as it stands made a commit: %v %v", event, err)
	}

	repository_commit_maximum = 3
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	for i := range 5 {
		repository_test_write(t, alice, "b1", fmt.Sprintf("3w%d", i), "Waits", true)
	}
	atproto_budget_hour = 1500
	r = repository_get(alice, "b1")
	after = stream_last()
	if made := atproto_drain(ctx); made != 1 {
		t.Errorf("the drain made %d commits of accounts, want 1", made)
	}
	commits = repository_test_commits(t, did, after)
	if len(commits) != 2 || len(commits[0].Ops) != 3 || len(commits[1].Ops) != 2 {
		t.Errorf("THE POINT: five waits at three a commit drained as %d commits", len(commits))
	}
	repository_test_chain(t, commits, r.root, r.rev)
}

// TestXrpcApplyAtomic: a client's writes are all made or none: a record the
// data model refuses, late in a batch, leaves the earlier ones unmade, and a
// commit failing in its transaction leaves the index, the blocks and the
// tree as they were, the next write committing on from the root as it
// stands.
func TestXrpcApplyAtomic(t *testing.T) {
	alice, feeds, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	keep := map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": "3keep", "record": repository_test_post("Kept")}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.createRecord", access, keep); code != http.StatusOK {
		t.Fatalf("createRecord = %d %v", code, answer)
	}
	before := repository_get(alice, "b1")
	after := stream_last()
	told := feeds.count()
	held := func() bool {
		id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3keep")
		return id != ""
	}

	batch := func(value map[string]any) (int, map[string]any) {
		code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.applyWrites", access, map[string]any{"repo": did, "writes": []any{
			map[string]any{"$type": "com.atproto.repo.applyWrites#delete", "collection": "app.bsky.feed.post", "rkey": "3keep"},
			map[string]any{"$type": "com.atproto.repo.applyWrites#create", "collection": "app.bsky.feed.post", "rkey": "3new", "value": value},
		}})
		return code, answer
	}
	if code, _ := batch(map[string]any{"text": "Weighed", "weight": 1.5, "createdAt": "2026-11-23T00:00:00Z"}); code != http.StatusBadRequest {
		t.Errorf("CONTROL: a record with a fraction was taken: %d", code)
	}
	if !held() {
		t.Error("THE POINT: a batch refused for its last record deleted its first")
	}
	if stream_last() != after || feeds.count() != told || repository_get(alice, "b1").head != before.head {
		t.Error("THE POINT: a refused batch committed or was mirrored")
	}

	networks := db_user(alice, "networks")
	defer networks.close()
	networks.exec("create trigger repositories_refused before update on repositories begin select raise(abort, 'refused for the test'); end")
	code, _ := batch(repository_test_post("New"))
	networks.exec("drop trigger repositories_refused")
	if code == http.StatusOK {
		t.Fatal("CONTROL: the commit was not refused")
	}
	if !held() {
		t.Error("THE POINT: a batch whose commit failed deleted its first record")
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3new"); id != "" {
		t.Error("THE POINT: a batch whose commit failed indexed its record")
	}
	if r := repository_get(alice, "b1"); r.head != before.head || stream_last() != after {
		t.Error("THE POINT: a commit that failed moved the repository on")
	}

	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": "3after", "record": repository_test_post("After")}); code != http.StatusOK {
		t.Fatalf("createRecord after = %d %v", code, answer)
	}
	repository_test_chain(t, repository_test_commits(t, did, after), before.root, before.rev)
	_, repo, _ := repository_test_archive(t, did)
	for rkey, want := range map[string]bool{"3keep": true, "3after": true, "3new": false} {
		if _, _, err := repo.GetRecordBytes(context.Background(), syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(rkey)); (err == nil) != want {
			t.Errorf("THE POINT: %s in the tree = %v, want %v", rkey, err == nil, want)
		}
	}
}

// TestRepositoryTreeKept: the tree is kept between commits, so a commit reads
// none of it back; and the blocks a change leaves unreached go by difference,
// so what an account keeps is what its repository reaches.
func TestRepositoryTreeKept(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	var ops []repository_operation
	for i := range 40 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3k%02d", i), fmt.Sprintf("Kept %d", i)))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		repository_test_write(t, alice, "b1", fmt.Sprintf("3k%02d", i), "Changed", false)
	}
	release := repository_lock(alice, "b1")
	for i := 10; i < 20; i++ {
		if _, err := repository_remove(ctx, repository_get(alice, "b1"), "app.bsky.feed.post", fmt.Sprintf("3k%02d", i), false); err != nil {
			t.Fatal(err)
		}
	}
	release()
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	repository_test_write(t, alice, "b1", "3pend", "First thought", true)
	repository_test_write(t, alice, "b1", "3pend", "Second thought", true)
	atproto_budget_hour = 1500
	atproto_drain(ctx)

	_, _, archive := repository_test_archive(t, did)
	reached, kept := repository_test_blocks(t, archive), repository_test_kept(alice, "b1")
	for c := range kept {
		if !reached[c] {
			t.Errorf("THE POINT: block %s is kept and reached by nothing", c)
		}
	}
	for c := range reached {
		if !kept[c] {
			t.Errorf("block %s is reached and not kept", c)
		}
	}

	// Every node but the root gone from the database: a commit that read the
	// tree back would fail, and one made from the tree kept does not.
	r := repository_get(alice, "b1")
	repository_trees_lock.Lock()
	tree := repository_trees[repository_tree_key(alice, "b1")]
	repository_trees_lock.Unlock()
	if tree == nil || tree.root != r.root {
		t.Fatal("CONTROL: the tree is not kept")
	}
	networks := db_user(alice, "networks")
	defer networks.close()
	gone := 0
	for c := range tree.nodes {
		if c.String() != r.root {
			networks.exec("delete from blocks where account='b1' and cid=?", c.String())
			gone++
		}
	}
	if gone == 0 {
		t.Fatal("CONTROL: a tree of 30 records is one node")
	}
	if _, err := repository_test_commit(alice, "b1", []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3zzz", "Last")}); err != nil {
		t.Errorf("THE POINT: a commit read the tree back: %v", err)
	}
}

// TestXrpcBudget: a client's writes are held to the account's share of the
// relay's budget and refused past it, with the rate-limit headers clients
// wait by, while the apps' own posts still go; past the server's allowance a
// client is refused whatever its share; and commits made at once across
// accounts are held to the allowance together.
func TestXrpcBudget(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	ctx := context.Background()
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	access, _ := xrpc_signin(t, alice)
	create := func(rkey string) (int, map[string]any, http.Header) {
		return repository_test_xrpc("POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey, "record": repository_test_post("From a client")})
	}

	mine, _ := atproto_budget_spent(did)
	atproto_budget_hour = 2 * (mine + 2)
	for _, rkey := range []string{"3c1", "3c2"} {
		if code, answer, _ := create(rkey); code != http.StatusOK {
			t.Fatalf("CONTROL: a write within the share = %d %v", code, answer)
		}
	}
	code, answer, headers := create("3c3")
	if code != http.StatusTooManyRequests || answer["error"] != "RateLimitExceeded" {
		t.Errorf("THE POINT: a write past the account's share = %d %v", code, answer)
	}
	limit, _ := strconv.ParseInt(headers.Get("RateLimit-Limit"), 10, 64)
	reset, _ := strconv.ParseInt(headers.Get("RateLimit-Reset"), 10, 64)
	retry, _ := strconv.Atoi(headers.Get("Retry-After"))
	if limit != mine+2 || headers.Get("RateLimit-Remaining") != "0" || reset <= now() || retry < 1 || !strings.HasPrefix(headers.Get("RateLimit-Policy"), strconv.FormatInt(limit, 10)+";w=3600") {
		t.Errorf("THE POINT: the refusal's headers = %v", headers)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3c3"); id != "" {
		t.Error("the refused write was kept")
	}
	result, err := atproto_create(ctx, alice, row, map[string]any{"text": "From an app"}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if data, _ := result["data"].(map[string]any); data["committed"] != true {
		t.Errorf("THE POINT: an app's own post did not go within the server's allowance: %v", result["data"])
	}

	saved := atproto_budget_share
	atproto_budget_share = 1
	t.Cleanup(func() { atproto_budget_share = saved })
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if code, answer, _ := create("3c4"); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a write past the server's allowance = %d %v", code, answer)
	}

	// Two accounts writing at once, with room for five commits.
	atproto_budget_hour = 1500
	root := repository_test_second(t)
	used, _ = atproto_budget_used("example.com")
	atproto_budget_hour = used + 5
	after := stream_last()
	var wg sync.WaitGroup
	var lock sync.Mutex
	committed := 0
	for i := range 12 {
		for _, account := range []struct {
			user *User
			id   string
		}{{alice, "b1"}, {root, "c1"}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				result, err := atproto_create(ctx, account.user, account_hosted_get(account.user, account.id), map[string]any{"text": fmt.Sprintf("At once %d", i)}, "", false)
				if err != nil {
					t.Error(err)
					return
				}
				if data, _ := result["data"].(map[string]any); data["committed"] == true {
					lock.Lock()
					committed++
					lock.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	if sent := len(repository_test_events(t, after)); committed != 5 || sent != 5 {
		t.Errorf("THE POINT: with room for five, %d writes committed and %d events went", committed, sent)
	}
}

// repository_test_car is an archive of a repository holding records under
// keys - any the tree takes, which is any short enough - its commit naming
// did and signed by a key of its own. A record's content id is its bytes' as
// DAG-CBOR whatever they are; missing leaves a record's block out.
func repository_test_car(t *testing.T, did string, records map[string][]byte, missing string) []byte {
	t.Helper()
	var keys []string
	for key := range records {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	tree := mst.NewEmptyTree()
	ids := map[string]cid.Cid{}
	for _, key := range keys {
		ids[key] = repository_cid(cid_dagcbor, records[key])
		if _, err := tree.Insert([]byte(key), ids[key]); err != nil {
			t.Fatal(err)
		}
	}
	nodes := repository_store_new()
	root, err := tree.WriteDiffBlocks(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	commit := atrepo.Commit{DID: did, Version: atrepo.ATPROTO_REPO_VERSION, Data: *root, Rev: syntax.NewTIDNow(0).String()}
	if err := commit.Sign(key); err != nil {
		t.Fatal(err)
	}
	var signed bytes.Buffer
	if err := commit.MarshalCBOR(&signed); err != nil {
		t.Fatal(err)
	}
	head := repository_cid(cid_dagcbor, signed.Bytes())
	var archive bytes.Buffer
	car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{head}, Version: 1}, &archive)
	carutil.LdWrite(&archive, head.Bytes(), signed.Bytes())
	for _, c := range nodes.order {
		carutil.LdWrite(&archive, c.Bytes(), nodes.blocks[c])
	}
	for _, key := range keys {
		if key != missing {
			carutil.LdWrite(&archive, ids[key].Bytes(), records[key])
		}
	}
	return archive.Bytes()
}

// TestXrpcImportChecked: an archive is read as it arrives and checked whole
// before anything is written - every path, node and record - and refused at
// its first fault, leaving the repository as it was; a valid one is written
// in batches that go to no relay; what it staged goes either way; one import
// runs for an account at once and a few on the server; and an archive past
// its bound or the storage left is refused.
func TestXrpcImportChecked(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	data := account_data(account_hosted_get(alice, "b1"))
	data["deactivated"] = true
	db_user_brief(alice, "user").account_set("b1", map[string]any{"data": json_encode(data)})
	post := func(text string) []byte {
		_, encoded, _, err := repository_encode(repository_test_post(text))
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	before := repository_get(alice, "b1")
	kept := repository_test_kept(alice, "b1")
	staged := func() int64 {
		row, _ := db_user_brief(alice, "networks").row("select count(*) as n from imports")
		return row_int(row, "n")
	}
	unchanged := func(name string) {
		t.Helper()
		if r := repository_get(alice, "b1"); r.head != before.head {
			t.Errorf("THE POINT: %s: the repository moved on", name)
		}
		if now := repository_test_kept(alice, "b1"); len(now) != len(kept) {
			t.Errorf("THE POINT: %s: %d blocks kept, %d before", name, len(now), len(kept))
		}
		if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3aaa"); id != "" {
			t.Errorf("THE POINT: %s: a record before the fault was written", name)
		}
		if n := staged(); n != 0 {
			t.Errorf("THE POINT: %s: %d staged blocks left", name, n)
		}
	}
	send := func(archive []byte) (int, map[string]any) {
		code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive)
		return code, answer
	}

	for _, c := range []struct {
		name    string
		records map[string][]byte
		missing string
		owner   string
	}{
		{"a path of three parts", map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "app.bsky.feed.post/b/c": post("B")}, "", did},
		{"a collection that is no name", map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "not a name/3bbb": post("B")}, "", did},
		{"a record that is not DAG-CBOR", map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "app.bsky.feed.post/3bbb": []byte("not cbor")}, "", did},
		{"a record missing", map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "app.bsky.feed.post/3bbb": post("B")}, "app.bsky.feed.post/3bbb", did},
		{"another identity's", map[string][]byte{"app.bsky.feed.post/3aaa": post("A")}, "", "did:plc:otherotherotherotherother"},
	} {
		if code, answer := send(repository_test_car(t, c.owner, c.records, c.missing)); code != http.StatusBadRequest || answer["error"] != "InvalidRequest" {
			t.Errorf("THE POINT: %s = %d %v", c.name, code, answer)
		}
		unchanged(c.name)
	}

	key := alice.UID + "/b1"
	xrpc_importing.Store(key, true)
	if code, answer := send(repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3aaa": post("A")}, "")); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a second import of the account at once = %d %v", code, answer)
	}
	xrpc_importing.Delete(key)
	for range cap(xrpc_import_slots) {
		xrpc_import_slots <- struct{}{}
	}
	if code, answer := send(repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3aaa": post("A")}, "")); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: an import past the server's = %d %v", code, answer)
	}
	for range cap(xrpc_import_slots) {
		<-xrpc_import_slots
	}
	unchanged("refused as busy")

	archive := repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "app.bsky.feed.post/3bbb": post("B")}, "")
	take := func() (*repository, error) { return repository_get(alice, "b1"), nil }
	err := repository_import(context.Background(), alice, "b1", bytes.NewReader(archive), int64(len(archive)-1), 1<<30, take)
	var refusal *repository_refusal
	if !errors.As(err, &refusal) || refusal.name != "PayloadTooLarge" {
		t.Errorf("THE POINT: an archive past its bound = %v", err)
	}
	for _, maximum := range []int64{int64(len(archive) - 1), 1 << 30} {
		capped := http.MaxBytesReader(httptest.NewRecorder(), io.NopCloser(bytes.NewReader(archive)), int64(len(archive)-1))
		err = repository_import(context.Background(), alice, "b1", capped, maximum, 1<<30, take)
		if !errors.As(err, &refusal) || refusal.name != "PayloadTooLarge" {
			t.Errorf("THE POINT: an archive past the server's bound on a body, read to %d = %v", maximum, err)
		}
	}
	err = repository_import(context.Background(), alice, "b1", bytes.NewReader(archive), 1<<30, 100, take)
	if !errors.As(err, &refusal) || refusal.name != "PayloadTooLarge" {
		t.Errorf("THE POINT: an archive past the storage left = %v", err)
	}
	unchanged("too large")

	saved := repository_import_operations
	repository_import_operations = 1
	t.Cleanup(func() { repository_import_operations = saved })
	after := stream_last()
	records := map[string][]byte{"app.bsky.feed.post/3aaa": post("A"), "app.bsky.feed.post/3bbb": post("B"), "app.bsky.feed.like/3ccc": post("C")}
	if code, answer := send(repository_test_car(t, did, records, "")); code != http.StatusOK {
		t.Fatalf("a valid import = %d %v", code, answer)
	}
	for path := range records {
		collection, rkey, _ := strings.Cut(path, "/")
		if id, _ := repository_record(alice, "b1", collection, rkey); id == "" {
			t.Errorf("THE POINT: the imported %s is not held", path)
		}
	}
	if stream_last() != after {
		t.Error("THE POINT: the import of a deactivated account went out on the stream")
	}
	if n := staged(); n != 0 {
		t.Errorf("THE POINT: %d staged blocks left after the import", n)
	}
	data["deactivated"] = false
	db_user_brief(alice, "user").account_set("b1", map[string]any{"data": json_encode(data)})
	_, repo, _ := repository_test_archive(t, did)
	if _, _, err := repo.GetRecordBytes(context.Background(), syntax.NSID("app.bsky.feed.like"), syntax.RecordKey("3ccc")); err != nil {
		t.Errorf("THE POINT: the imported records are not in the tree: %v", err)
	}
}

// TestXrpcImportStagedFirst: an import's archive is staged as it comes before
// the repository's writer is taken, so a client sending it slowly holds no
// writer, and the drain and an activation are not kept waiting on it; once it
// has come it is taken.
func TestXrpcImportStagedFirst(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	_, record, _, err := repository_encode(repository_test_post("Sent slowly"))
	if err != nil {
		t.Fatal(err)
	}
	archive := repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3slow": record}, "")
	body, sending := io.Pipe()
	done := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "https://example.com/xrpc/com.atproto.repo.importRepo", body)
		c.Request.Host = "example.com"
		c.Request.Header.Set("Authorization", "Bearer "+access)
		atproto_route(c)
		done <- w.Code
	}()
	// The import has read the first half of the archive, and waits for the
	// rest.
	if _, err := sending.Write(archive[:len(archive)/2]); err != nil {
		t.Fatal(err)
	}
	release, free := repository_lock_try(alice, "b1")
	if free {
		release()
	} else {
		t.Error("THE POINT: the import holds the repository's writer while its archive comes")
	}
	if _, err := sending.Write(archive[len(archive)/2:]); err != nil {
		t.Fatal(err)
	}
	sending.Close()
	if code := <-done; code != http.StatusOK {
		t.Errorf("the import once its archive came = %d", code)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3slow"); id == "" {
		t.Error("the import did not write its record")
	}
}

// TestXrpcImportIdle: an import whose client stops sending part way through
// its archive is given up once a read has waited xrpc_import_idle, giving
// back its place among the imports.
func TestXrpcImportIdle(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	_, record, _, err := repository_encode(repository_test_post("Never finished"))
	if err != nil {
		t.Fatal(err)
	}
	archive := repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3idle": record}, "")
	idle := xrpc_import_idle
	xrpc_import_idle = time.Second
	t.Cleanup(func() { xrpc_import_idle = idle })
	done := make(chan struct{}, 1)
	engine := gin.New()
	engine.POST("/xrpc/*name", func(c *gin.Context) {
		atproto_route(c)
		done <- struct{}{}
	})
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)
	t.Cleanup(server.CloseClientConnections)
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	request := fmt.Sprintf("POST /xrpc/com.atproto.repo.importRepo HTTP/1.1\r\nHost: example.com\r\nAuthorization: Bearer %s\r\nContent-Type: application/vnd.ipld.car\r\nContent-Length: %d\r\n\r\n", access, len(archive))
	if _, err := conn.Write(append([]byte(request), archive[:len(archive)/2]...)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		conn.Close()
		t.Fatal("THE POINT: the import still waits 15s on a client that stopped sending, with a 1s idle")
	}
	if _, busy := xrpc_importing.Load(alice.UID + "/b1"); busy || len(xrpc_import_slots) != 0 {
		t.Error("THE POINT: the import given up kept its place")
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3idle"); id != "" {
		t.Error("the import given up wrote its record")
	}
}

// TestXrpcImportPaced: an import whose client keeps sending, but a byte at a
// time, slower than the pace an archive must keep, is given up once it falls
// behind, though no read waits xrpc_import_idle, giving back its place among
// the imports.
func TestXrpcImportPaced(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	records := map[string][]byte{}
	for i := range 20 {
		_, record, _, err := repository_encode(repository_test_post(fmt.Sprintf("Trickled %d", i)))
		if err != nil {
			t.Fatal(err)
		}
		records[fmt.Sprintf("app.bsky.feed.post/3trickle%02d", i)] = record
	}
	archive := repository_test_car(t, did, records, "")
	idle, grace, rate := xrpc_import_idle, atproto_archive_grace, atproto_archive_rate
	xrpc_import_idle, atproto_archive_grace, atproto_archive_rate = 30*time.Second, time.Second, 1<<20
	t.Cleanup(func() { xrpc_import_idle, atproto_archive_grace, atproto_archive_rate = idle, grace, rate })
	done := make(chan struct{}, 1)
	engine := gin.New()
	engine.POST("/xrpc/*name", func(c *gin.Context) {
		atproto_route(c)
		done <- struct{}{}
	})
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)
	t.Cleanup(server.CloseClientConnections)
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	request := fmt.Sprintf("POST /xrpc/com.atproto.repo.importRepo HTTP/1.1\r\nHost: example.com\r\nAuthorization: Bearer %s\r\nContent-Type: application/vnd.ipld.car\r\nContent-Length: %d\r\n\r\n", access, len(archive))
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	// A byte every 100 ms: never a second between reads, and the archive
	// would take minutes.
	sending := make(chan struct{})
	go func() {
		defer close(sending)
		for _, b := range archive {
			if _, err := conn.Write([]byte{b}); err != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		conn.Close()
		<-sending
		t.Fatal("THE POINT: the import still reads 15s on from a client sending a byte every 100 ms, with a 1 MB/s pace and a 1s grace")
	}
	conn.Close()
	<-sending
	if _, busy := xrpc_importing.Load(alice.UID + "/b1"); busy || len(xrpc_import_slots) != 0 {
		t.Error("THE POINT: the import given up kept its place")
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3trickle00"); id != "" {
		t.Error("the import given up wrote its record")
	}
}

// TestXrpcImportPacedDeclared: an import whose archive declares a large block
// and then sends it a byte at a time is paced on the bytes that came, not on
// what the reader asked for, so it is given up as soon as it falls behind.
func TestXrpcImportPacedDeclared(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	// The archive's header, then a block declared 16 MiB long.
	var prefix bytes.Buffer
	root, _ := cid.Decode(repository_get(alice, "b1").head)
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{root}, Version: 1}, &prefix); err != nil {
		t.Fatal(err)
	}
	length := make([]byte, binary.MaxVarintLen64)
	prefix.Write(length[:binary.PutUvarint(length, 16<<20)])
	idle, grace, rate := xrpc_import_idle, atproto_archive_grace, atproto_archive_rate
	xrpc_import_idle, atproto_archive_grace, atproto_archive_rate = 30*time.Second, time.Second, 1<<20
	t.Cleanup(func() { xrpc_import_idle, atproto_archive_grace, atproto_archive_rate = idle, grace, rate })
	done := make(chan struct{}, 1)
	engine := gin.New()
	engine.POST("/xrpc/*name", func(c *gin.Context) {
		atproto_route(c)
		done <- struct{}{}
	})
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)
	t.Cleanup(server.CloseClientConnections)
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	request := fmt.Sprintf("POST /xrpc/com.atproto.repo.importRepo HTTP/1.1\r\nHost: example.com\r\nAuthorization: Bearer %s\r\nContent-Type: application/vnd.ipld.car\r\nContent-Length: %d\r\n\r\n", access, prefix.Len()+16<<20)
	if _, err := conn.Write(append([]byte(request), prefix.Bytes()...)); err != nil {
		t.Fatal(err)
	}
	sending := make(chan struct{})
	go func() {
		defer close(sending)
		for {
			if _, err := conn.Write([]byte{0}); err != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		conn.Close()
		<-sending
		t.Fatal("THE POINT: the import still reads 10s on from a client sending a declared 16 MiB block a byte every 100 ms, with a 1 MB/s pace and a 1s grace")
	}
	conn.Close()
	<-sending
}

// TestAtprotoPacedFloor: the pace an archive must keep lets a slow link
// finish: one moving 5 KB a second is never behind, however long it takes.
func TestAtprotoPacedFloor(t *testing.T) {
	started := time.Now()
	for seconds := range 3600 {
		at := started.Add(time.Duration(seconds) * time.Second)
		if deadline := atproto_paced(started, int64(seconds)*5<<10, 0, 2*time.Hour); deadline.Before(at) {
			t.Fatalf("THE POINT: a transfer at 5 KB a second is cut %d seconds in", seconds)
		}
	}
}

// TestRepositoryTransferPerAddress: an address holds one transfer of a
// repository at once, an export or an import, so one client cannot take
// every place; another address takes the place left.
func TestRepositoryTransferPerAddress(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	// What httptest's requests come from.
	address := "192.0.2.1"
	held, allowed := repository_reading(alice, "b1", address)
	if !allowed {
		t.Fatal("CONTROL: a first reader was refused")
	}
	if _, again := repository_reading(alice, "b1", address); again {
		t.Error("THE POINT: one address took a second place among a repository's readers")
	}
	if w := repository_test_read(t, "/xrpc/com.atproto.sync.getRepo?did="+did, ""); w.Code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: getRepo from an address exporting the repository already = %d", w.Code)
	}
	other, allowed := repository_reading(alice, "b1", "198.51.100.7")
	if !allowed {
		t.Error("THE POINT: another address was refused the place left")
	} else {
		other()
	}

	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	archive := repository_test_car(t, did, map[string][]byte{}, "")
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: an import from an address exporting the repository = %d %v", code, answer)
	}
	held()
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive); code != http.StatusOK {
		t.Errorf("CONTROL: an import once the address's export was done = %d %v", code, answer)
	}
}

// TestXrpcImportOnePerAddress: an address holds one of the server's import
// places at once, so a client importing two accounts it controls is refused
// the second while the first goes on; another address takes the place left.
func TestXrpcImportOnePerAddress(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	root := repository_test_second(t)
	other := repository_test_session(t, root, "c1", "carol.example.com")
	for _, c := range []struct {
		user    *User
		account string
	}{{alice, "b1"}, {root, "c1"}} {
		if err := db_user_brief(c.user, "user").account_data_set(c.account, map[string]any{"deactivated": true}); err != nil {
			t.Fatal(err)
		}
	}
	importing := func(token string, address string, body io.Reader) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "https://example.com/xrpc/com.atproto.repo.importRepo", body)
		c.Request.Host = "example.com"
		c.Request.RemoteAddr = address + ":1234"
		c.Request.Header.Set("Authorization", "Bearer "+token)
		atproto_route(c)
		return w.Code
	}
	// alice's import from one address waits on its archive.
	archive := repository_test_car(t, did, map[string][]byte{}, "")
	body, sending := io.Pipe()
	done := make(chan int, 1)
	go func() { done <- importing(access, "192.0.2.1", body) }()
	if _, err := sending.Write(archive[:len(archive)/2]); err != nil {
		t.Fatal(err)
	}
	empty := repository_test_car(t, atproto_did(account_hosted_get(root, "c1")), map[string][]byte{}, "")
	if code := importing(other, "192.0.2.1", bytes.NewReader(empty)); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a second import from an address importing already = %d", code)
	}
	if code := importing(other, "198.51.100.7", bytes.NewReader(empty)); code != http.StatusOK {
		t.Errorf("THE POINT: an import from another address = %d", code)
	}
	if _, err := sending.Write(archive[len(archive)/2:]); err != nil {
		t.Fatal(err)
	}
	sending.Close()
	if code := <-done; code != http.StatusOK {
		t.Errorf("CONTROL: the first import = %d", code)
	}
}

// TestRepositoryTransferPerPrefix: an IPv6 client is one client across its
// /64, as every per-address limiter takes it: while one address of it
// imports an account's repository, another of the same /64 neither exports
// that repository nor takes the server's other import place; an address of
// another /64 does.
func TestRepositoryTransferPerPrefix(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	root := repository_test_second(t)
	other := repository_test_session(t, root, "c1", "carol.example.com")
	for _, c := range []struct {
		user    *User
		account string
	}{{alice, "b1"}, {root, "c1"}} {
		if err := db_user_brief(c.user, "user").account_data_set(c.account, map[string]any{"deactivated": true}); err != nil {
			t.Fatal(err)
		}
	}
	request := func(method string, path string, token string, remote string, body io.Reader) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(method, "https://example.com"+path, body)
		c.Request.Host = "example.com"
		c.Request.RemoteAddr = remote
		c.Request.Header.Set("Authorization", "Bearer "+token)
		atproto_route(c)
		return w.Code
	}
	archive := repository_test_car(t, did, map[string][]byte{}, "")
	body, sending := io.Pipe()
	done := make(chan int, 1)
	go func() {
		done <- request("POST", "/xrpc/com.atproto.repo.importRepo", access, "[2001:db8::1]:1234", body)
	}()
	if _, err := sending.Write(archive[:len(archive)/2]); err != nil {
		t.Fatal(err)
	}
	if code := request("GET", "/xrpc/com.atproto.sync.getRepo?did="+did, access, "[2001:db8::2]:1234", nil); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: an export from the /64 importing the repository = %d", code)
	}
	empty := repository_test_car(t, atproto_did(account_hosted_get(root, "c1")), map[string][]byte{}, "")
	if code := request("POST", "/xrpc/com.atproto.repo.importRepo", other, "[2001:db8::2]:1234", bytes.NewReader(empty)); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a second import from the /64 importing already = %d", code)
	}
	if code := request("POST", "/xrpc/com.atproto.repo.importRepo", other, "[2001:db8:0:1::1]:1234", bytes.NewReader(empty)); code != http.StatusOK {
		t.Errorf("an import from another /64 = %d", code)
	}
	if _, err := sending.Write(archive[len(archive)/2:]); err != nil {
		t.Fatal(err)
	}
	sending.Close()
	if code := <-done; code != http.StatusOK {
		t.Errorf("CONTROL: the first import = %d", code)
	}
}

// TestXrpcImportRecordsBounded: an import that would take the repository past
// repository_import_records - counting the records it holds already - is
// refused before anything is written, however small the archive, as one whose
// keys all name one record is; one within it is taken.
func TestXrpcImportRecordsBounded(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	_, record, _, err := repository_encode(repository_test_post("Shared"))
	if err != nil {
		t.Fatal(err)
	}
	saved := repository_import_records
	t.Cleanup(func() { repository_import_records = saved })
	held, _ := db_user_brief(alice, "networks").row("select count(*) as n from records where account='b1'")
	repository_import_records = int(row_int(held, "n")) + 2
	archive := func(count int) []byte {
		records := map[string][]byte{}
		for i := range count {
			records[fmt.Sprintf("app.bsky.feed.like/3k%03d", i)] = record
		}
		return repository_test_car(t, did, records, "")
	}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive(3)); code != http.StatusRequestEntityTooLarge || answer["error"] != "PayloadTooLarge" {
		t.Errorf("THE POINT: an import past the records the server takes = %d %v", code, answer)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.like", "3k000"); id != "" {
		t.Error("THE POINT: the refused import wrote a record")
	}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive(2)); code != http.StatusOK {
		t.Errorf("an import within the bound = %d %v", code, answer)
	}
}

// repository_test_read drives one read of the data server at example.com,
// with a bearer token where one is given.
func repository_test_read(t *testing.T, path string, token string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "https://example.com"+path, nil)
	c.Request.Host = "example.com"
	if token != "" {
		c.Request.Header.Set("Authorization", "Bearer "+token)
	}
	if !atproto_route(c) {
		t.Fatalf("%s was not answered", path)
	}
	return w
}

// repository_test_session signs a hosted account in with a password minted
// for it, and answers the session's token.
func repository_test_session(t *testing.T, user *User, account string, identifier string) string {
	t.Helper()
	password := password_mint(user, account, "bluesky", "Export")
	w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": identifier, "password": password}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("createSession for %s = %d %s", identifier, w.Code, w.Body.String())
	}
	access, _ := answer["accessJwt"].(string)
	return access
}

// TestAtprotoSyncDeactivatedOwn: a deactivated repository - its archive, its
// latest commit and a record's proof - is served to the account itself and
// to the server's administrator, and refused to anyone else, signed in or
// not; one taken down is refused to the account and the administrator too.
func TestAtprotoSyncDeactivatedOwn(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	own, _ := xrpc_signin(t, alice)
	root := repository_test_second(t)
	other := repository_test_session(t, root, "c1", "carol.example.com")
	role := func(name string) {
		db_open("db/users.db").exec("update users set role=? where uid='u-root'", name)
	}
	t.Cleanup(func() { role("administrator") })
	upload, err := api_account_upload(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1"), sl.Bytes("\x89PNG\r\n\x1a\nimage"), sl.String("image/png")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob, _ := sl_decode_map(upload)["id"].(string)
	if w := repository_test_read(t, "/xrpc/com.atproto.sync.getBlob?did="+did+"&cid="+blob, ""); w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "public, max-age=31536000, immutable" {
		t.Errorf("a blob of a repository served to anyone = %d, Cache-Control %q", w.Code, w.Header().Get("Cache-Control"))
	}
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	paths := []string{
		"/xrpc/com.atproto.sync.getRepo?did=" + did,
		"/xrpc/com.atproto.sync.getLatestCommit?did=" + did,
		"/xrpc/com.atproto.sync.getRecord?did=" + did + "&collection=app.bsky.actor.profile&rkey=self",
		"/xrpc/com.atproto.sync.getBlob?did=" + did + "&cid=" + blob,
	}
	role("user")
	// Served to the account alone, its blob is kept by no cache.
	if w := repository_test_read(t, paths[3], own); w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "private, no-store" {
		t.Errorf("THE POINT: a blob of a deactivated repository, read by the account itself = %d, Cache-Control %q", w.Code, w.Header().Get("Cache-Control"))
	}
	for _, path := range paths {
		for _, reader := range []struct{ name, token string }{{"anyone", ""}, {"another account", other}} {
			if w := repository_test_read(t, path, reader.token); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "RepoDeactivated") {
				t.Errorf("THE POINT: %s of a deactivated repository, read by %s = %d %s", path, reader.name, w.Code, w.Body.String())
			}
		}
		if w := repository_test_read(t, path, own); w.Code != http.StatusOK {
			t.Errorf("THE POINT: %s of a deactivated repository, read by the account itself = %d %s", path, w.Code, w.Body.String())
		}
	}
	role("administrator")
	for _, path := range paths {
		if w := repository_test_read(t, path, other); w.Code != http.StatusOK {
			t.Errorf("THE POINT: %s of a deactivated repository, read by the administrator = %d %s", path, w.Code, w.Body.String())
		}
	}
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	for _, path := range paths {
		for _, reader := range []struct{ name, token string }{{"the account itself", own}, {"the administrator", other}} {
			if w := repository_test_read(t, path, reader.token); w.Code == http.StatusOK {
				t.Errorf("THE POINT: %s of a repository taken down, read by %s = %d", path, reader.name, w.Code)
			}
		}
	}
}

// TestAtprotoSyncRepoOwnCommitsWaiting: the account's own getRepo first
// commits what waits, so its archive holds it: while the account is active
// as far as the relay's budget allows and on to the relay, the rest left
// waiting; while it is deactivated all of it, past the budget, to no relay.
// Anyone else reads the repository as it stands, and makes the server commit
// nothing; and a getRepo refused its place among the readers commits nothing.
func TestAtprotoSyncRepoOwnCommitsWaiting(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	ctx := context.Background()
	did := atproto_did(account_hosted_get(alice, "b1"))
	own, _ := xrpc_signin(t, alice)
	root := repository_test_second(t)
	other := repository_test_session(t, root, "c1", "carol.example.com")
	held := func(w *httptest.ResponseRecorder, rkey string) bool {
		t.Helper()
		_, repo, err := atrepo.LoadRepoFromCAR(ctx, bytes.NewReader(w.Body.Bytes()))
		if err != nil {
			t.Fatalf("the archive does not load: %v (%d %s)", err, w.Code, w.Body.String())
		}
		_, _, err = repo.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(rkey))
		return err == nil
	}
	path := "/xrpc/com.atproto.sync.getRepo?did=" + did
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if repository_test_write(t, alice, "b1", "3waits", "Waits", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	events := stream_last()
	for _, reader := range []struct{ name, token string }{{"anyone", ""}, {"another account", other}} {
		w := repository_test_read(t, path, reader.token)
		if w.Code != http.StatusOK || held(w, "3waits") || repository_test_waiting(alice, "b1") != 1 || stream_last() != events {
			t.Errorf("THE POINT: getRepo read by %s committed what waits: %d, %d waiting", reader.name, w.Code, repository_test_waiting(alice, "b1"))
		}
	}
	w := repository_test_read(t, path, own)
	if w.Code != http.StatusOK || held(w, "3waits") || repository_test_waiting(alice, "b1") != 1 || stream_last() != events {
		t.Errorf("THE POINT: the account's own getRepo with the budget spent committed past it: %d, %d waiting", w.Code, repository_test_waiting(alice, "b1"))
	}
	// A person's own write waiting past the budget: an archive without it
	// would lose it to a move, so the export waits for the budget.
	atproto_budget_hour = 0
	if repository_test_write(t, alice, "b1", "3mine", "Mine", false) {
		t.Fatal("CONTROL: an own write went with the budget spent")
	}
	w = repository_test_read(t, path, own)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || repository_test_waiting(alice, "b1") != 2 || stream_last() != events {
		t.Errorf("THE POINT: the account's own getRepo with its own write waiting past the budget = %d (Retry-After %q), %d waiting", w.Code, w.Header().Get("Retry-After"), repository_test_waiting(alice, "b1"))
	}
	atproto_budget_hour = 1500
	w = repository_test_read(t, path, own)
	if w.Code != http.StatusOK || !held(w, "3waits") || !held(w, "3mine") || repository_test_waiting(alice, "b1") != 0 {
		t.Errorf("THE POINT: the account's own getRepo within the budget = %d, %d waiting", w.Code, repository_test_waiting(alice, "b1"))
	}
	if len(repository_test_commits(t, did, events)) == 0 {
		t.Error("THE POINT: the active account's commit of what waited did not go on to the relay")
	}

	// Deactivated, with a write waiting from before, and the budget spent.
	if err := db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true}); err != nil {
		t.Fatal(err)
	}
	release := repository_lock(alice, "b1")
	err := repository_hold(ctx, repository_get(alice, "b1"), []repository_operation{repository_test_operation(t, "app.bsky.feed.post/3quiet", "Quiet")}, true, true)
	release()
	if err != nil || repository_test_waiting(alice, "b1") != 1 {
		t.Fatalf("CONTROL: the deactivated account's wait = %v", err)
	}
	used, _ = atproto_budget_used("example.com")
	atproto_budget_hour = used
	var releases []func()
	for i := range repository_readers_maximum {
		release, allowed := repository_reading(alice, "b1", fmt.Sprintf("198.51.100.%d", i))
		if !allowed {
			t.Fatal("CONTROL: a reader within the bound was refused")
		}
		releases = append(releases, release)
	}
	if w := repository_test_read(t, path, own); w.Code != http.StatusTooManyRequests || repository_test_waiting(alice, "b1") != 1 {
		t.Errorf("THE POINT: the account's own getRepo refused a reader's place = %d, %d waiting", w.Code, repository_test_waiting(alice, "b1"))
	}
	for _, release := range releases {
		release()
	}
	events = stream_last()
	w = repository_test_read(t, path, own)
	if w.Code != http.StatusOK || !held(w, "3quiet") || repository_test_waiting(alice, "b1") != 0 {
		t.Errorf("THE POINT: the deactivated account's own getRepo = %d, %d waiting", w.Code, repository_test_waiting(alice, "b1"))
	}
	if stream_last() != events {
		t.Error("THE POINT: the deactivated account's commit went to the relay")
	}
}

// TestAtprotoSyncRecordProof: getRecord answers the commit, the nodes on the
// way to the record and the record alone - which load and prove it - and a
// record that only waits for the budget is in no commit yet, so not found.
func TestAtprotoSyncRecordProof(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	var ops []repository_operation
	for i := range 60 {
		ops = append(ops, repository_test_operation(t, fmt.Sprintf("app.bsky.feed.post/3p%02d", i), fmt.Sprintf("Proved %d", i)))
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	w := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getRecord?did="+did+"&collection=app.bsky.feed.post&rkey=3p17")
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/vnd.ipld.car" {
		t.Fatalf("getRecord = %d %s", w.Code, w.Body.String())
	}
	commit, repo, err := atrepo.LoadRepoFromCAR(ctx, bytes.NewReader(w.Body.Bytes()))
	if err != nil {
		t.Fatalf("THE POINT: the proof does not load: %v", err)
	}
	if commit.DID != did || commit.Rev != repository_get(alice, "b1").rev {
		t.Errorf("the proof's commit = %+v", commit)
	}
	if _, value, err := repo.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey("3p17")); err != nil || value == nil {
		t.Errorf("THE POINT: the proof does not prove its record: %v", err)
	}
	blocks := repository_test_blocks(t, w.Body.Bytes())
	if len(blocks) > 2+repository_depth || len(blocks) >= len(ops) {
		t.Errorf("THE POINT: the proof of one record of %d carries %d blocks", len(ops), len(blocks))
	}
	records := 0
	for _, op := range ops {
		if blocks[op.cid.String()] {
			records++
		}
	}
	if records != 1 {
		t.Errorf("THE POINT: the proof carries %d records", records)
	}

	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	repository_test_write(t, alice, "b1", "3waits", "Waits", true)
	atproto_budget_hour = 1500
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.getRecord?did="+did+"&collection=app.bsky.feed.post&rkey=3waits"); w.Code != http.StatusNotFound || answer["error"] != "RecordNotFound" {
		t.Errorf("THE POINT: a record only waiting = %d %v", w.Code, answer)
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.sync.getRecord?did="+did+"&collection=app.bsky.feed.post&rkey=3none"); w.Code != http.StatusNotFound {
		t.Errorf("a record not held = %d", w.Code)
	}
}

// TestAtprotoArchiveSnapshot: the archive of a repository is of one state of
// it, however it changes as it is written; and a repository's archives are
// written a few at once.
func TestAtprotoArchiveSnapshot(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	for i := range 20 {
		repository_test_write(t, alice, "b1", fmt.Sprintf("3s%02d", i), "Before", false)
	}
	before := repository_get(alice, "b1")
	var archive bytes.Buffer
	err := repository_archive(ctx, alice, "b1", func() io.Writer {
		if _, err := atproto_create(ctx, alice, row, map[string]any{"text": "Meanwhile"}, "", false); err != nil {
			t.Errorf("CONTROL: a write while the archive is read: %v", err)
		}
		return &archive
	})
	if err != nil {
		t.Fatalf("THE POINT: the archive of a repository changing as it is read: %v", err)
	}
	if repository_get(alice, "b1").head == before.head {
		t.Fatal("CONTROL: the repository did not move on")
	}
	commit, repo, err := atrepo.LoadRepoFromCAR(ctx, bytes.NewReader(archive.Bytes()))
	if err != nil {
		t.Fatalf("THE POINT: the archive does not load: %v", err)
	}
	if commit.Rev != before.rev {
		t.Errorf("THE POINT: the archive is of revision %s, not %s as it was read", commit.Rev, before.rev)
	}
	for i := range 20 {
		if _, _, err := repo.GetRecordBytes(ctx, syntax.NSID("app.bsky.feed.post"), syntax.RecordKey(fmt.Sprintf("3s%02d", i))); err != nil {
			t.Errorf("THE POINT: 3s%02d is missing from the archive: %v", i, err)
		}
	}

	var releases []func()
	for i := range repository_readers_maximum {
		release, allowed := repository_reading(alice, "b1", fmt.Sprintf("198.51.100.%d", i))
		if !allowed {
			t.Fatal("CONTROL: an archive within the bound was refused")
		}
		releases = append(releases, release)
	}
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+did); w.Code != http.StatusTooManyRequests || answer["error"] != "RateLimitExceeded" {
		t.Errorf("THE POINT: an archive past the bound = %d %v", w.Code, answer)
	}
	for _, release := range releases {
		release()
	}
	if w, _ := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+did); w.Code != http.StatusOK {
		t.Errorf("an archive once the others finished = %d", w.Code)
	}
}

// TestAtprotoListBlobsRefused: listBlobs refuses a repository taken down or
// deactivated, as the other reads do.
func TestAtprotoListBlobsRefused(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	if _, err := repository_blob_store(alice, "b1", []byte("\x89PNG\r\n\x1a\nimage"), "image/png"); err != nil {
		t.Fatal(err)
	}
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.listBlobs?did="+did); w.Code != http.StatusOK || len(answer["cids"].([]any)) != 1 {
		t.Fatalf("CONTROL: listBlobs = %d %v", w.Code, answer)
	}
	atproto_takedown(alice, row, true)
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.listBlobs?did="+did); w.Code != http.StatusBadRequest || answer["error"] != "RepoTakendown" {
		t.Errorf("THE POINT: listBlobs of a taken-down repository = %d %v", w.Code, answer)
	}
	atproto_takedown(alice, account_hosted_get(alice, "b1"), false)
	data := account_data(account_hosted_get(alice, "b1"))
	data["deactivated"] = true
	db_user_brief(alice, "user").account_set("b1", map[string]any{"data": json_encode(data)})
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.listBlobs?did="+did); w.Code != http.StatusBadRequest || answer["error"] != "RepoDeactivated" {
		t.Errorf("THE POINT: listBlobs of a deactivated repository = %d %v", w.Code, answer)
	}
}

// TestRepositoryBlobShared: a blob two of a user's accounts store is one
// file, kept while either names it: removing one account leaves the other's
// served, and the file goes with the last, given back to the user's storage.
func TestRepositoryBlobShared(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	image := []byte("\x89PNG\r\n\x1a\n the same picture on both accounts")
	id, err := repository_blob_store(alice, "b1", image, "image/png")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := repository_blob_store(alice, "b2", image, "image/png"); err != nil || again != id {
		t.Fatalf("CONTROL: the second account's blob = %s %v", again, err)
	}
	storage_forget(alice.UID)
	t.Cleanup(func() { storage_forget(alice.UID) })
	before, err := storage_remaining(nil, alice)
	if err != nil {
		t.Fatal(err)
	}
	repository_delete(alice, "b2")
	if _, data, found := repository_blob(alice, "b1", id); !found || !bytes.Equal(data, image) {
		t.Error("THE POINT: removing one account took the blob another still names")
	}
	repository_delete(alice, "b1")
	if _, err := os.Stat(repository_blob_path(alice, id)); err == nil {
		t.Error("THE POINT: the blob no account names is still stored")
	}
	if after, _ := storage_remaining(nil, alice); after-before != int64(len(image)) {
		t.Errorf("THE POINT: removing the blob gave back %d bytes, want %d", after-before, len(image))
	}
}

// TestRepositoryBlobMetered: a blob is written through the user's storage
// quota: past it, refused, nothing kept under its id, and answered to a
// client as the protocol names it; within it, charged.
// TestRepositoryBlobNotActivityPub: a blob is never kept as an ActivityPub
// document, which, served from the account's host, could pass there for an
// actor or a key; by the client's upload or any other way in.
func TestRepositoryBlobNotActivityPub(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	document := []byte(`{"@context":"https://www.w3.org/ns/activitystreams","type":"Person","id":"https://example.org/x"}`)
	for _, kind := range []string{"application/activity+json", "application/ld+json; profile=\"https://www.w3.org/ns/activitystreams\""} {
		if _, err := repository_blob_store(alice, "b1", document, kind); err == nil {
			t.Errorf("THE POINT: a blob was kept as %s", kind)
		}
	}
	if _, _, found := repository_blob(alice, "b1", repository_cid(cid_raw, document).String()); found {
		t.Error("THE POINT: the refused blob is kept")
	}
	if code, answer, _ := repository_test_xrpc_typed("POST", "com.atproto.repo.uploadBlob", access, document, "application/activity+json"); code < 400 {
		t.Errorf("THE POINT: a client's upload of an ActivityPub document = %d %v", code, answer)
	}
	if _, err := repository_blob_store(alice, "b1", []byte("\x89PNG\r\n\x1a\nimage"), "image/png"); err != nil {
		t.Errorf("CONTROL: an image = %v", err)
	}
}

func TestRepositoryBlobMetered(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	saved := file_maximum_storage
	t.Cleanup(func() { file_maximum_storage = saved; storage_forget(alice.UID) })
	storage_forget(alice.UID)
	used, err := dir_size(user_storage_dir(alice))
	if err != nil {
		t.Fatal(err)
	}
	file_maximum_storage = used + 100
	image := []byte("\x89PNG\r\n\x1a\n" + strings.Repeat("p", 200))
	id := repository_cid(cid_raw, image).String()
	if _, err := repository_blob_store(alice, "b1", image, "image/png"); !errors.Is(err, storage_exceeded) {
		t.Errorf("THE POINT: a blob past the quota = %v", err)
	}
	entries, _ := os.ReadDir(user_storage_dir(alice) + "/blobs")
	for _, entry := range entries {
		t.Errorf("THE POINT: a refused blob left %s", entry.Name())
	}
	if _, _, found := repository_blob(alice, "b1", id); found {
		t.Error("THE POINT: the refused blob is served")
	}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.uploadBlob", access, image); code != http.StatusRequestEntityTooLarge || answer["error"] != "BlobTooLarge" {
		t.Errorf("THE POINT: a client's upload past the quota = %d %v", code, answer)
	}

	file_maximum_storage = used + 10000
	storage_forget(alice.UID)
	before, _ := storage_remaining(nil, alice)
	if _, err := repository_blob_store(alice, "b1", image, "image/png"); err != nil {
		t.Fatalf("CONTROL: a blob that fits = %v", err)
	}
	if after, _ := storage_remaining(nil, alice); before-after != int64(len(image)) {
		t.Errorf("THE POINT: the blob kept was charged %d, want %d", before-after, len(image))
	}
	if _, data, found := repository_blob(alice, "b1", id); !found || !bytes.Equal(data, image) {
		t.Error("the blob that fits is not served")
	}
}

// TestAtprotoGraphPast500: a follow or a block older than the account's 500
// newest is found, so it can be lifted: by the follow's row where it has one,
// and else by the person the records index keeps beside it.
func TestAtprotoGraphPast500(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	subject := func(collection string, i int) string {
		return fmt.Sprintf("did:plc:%s%021d", collection[len(collection)-1:], i)
	}
	for _, collection := range []string{"app.bsky.graph.follow", "app.bsky.graph.block"} {
		var ops []repository_operation
		for i := range 510 {
			_, data, c, err := repository_encode(map[string]any{"$type": collection, "subject": subject(collection, i), "createdAt": "2026-11-23T00:00:00Z"})
			if err != nil {
				t.Fatal(err)
			}
			ops = append(ops, repository_operation{path: fmt.Sprintf("%s/3g%03d", collection, i), cid: &c, data: data})
		}
		if _, err := repository_test_commit(alice, "b1", ops); err != nil {
			t.Fatal(err)
		}
	}
	held := func(collection string, rkey string) bool {
		id, _ := repository_record(alice, "b1", collection, rkey)
		return id != ""
	}

	// The oldest follow, with no following row, as for an account imported.
	if err := atproto_unfollow(ctx, alice, row, subject("app.bsky.graph.follow", 0)); err != nil {
		t.Fatal(err)
	}
	if held("app.bsky.graph.follow", "3g000") {
		t.Error("THE POINT: unfollowing kept a follow older than the newest 500")
	}
	// One with its row, which names the record: that record, though a newer
	// one a client wrote names the person too.
	_, data, c, _ := repository_encode(map[string]any{"$type": "app.bsky.graph.follow", "subject": subject("app.bsky.graph.follow", 1), "createdAt": "2026-11-23T00:00:00Z", "via": "a client"})
	if _, err := repository_test_commit(alice, "b1", []repository_operation{{path: "app.bsky.graph.follow/3g999", cid: &c, data: data}}); err != nil {
		t.Fatal(err)
	}
	db_user_brief(alice, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values ('b1', ?, '', ?, 1, 1)", subject("app.bsky.graph.follow", 1), "at://"+did+"/app.bsky.graph.follow/3g001")
	if rkey, err := atproto_graph(alice, "b1", "app.bsky.graph.follow", subject("app.bsky.graph.follow", 1)); err != nil || rkey != "3g001" {
		t.Errorf("THE POINT: the follow its row names = %q (%v)", rkey, err)
	}
	if err := atproto_unfollow(ctx, alice, row, subject("app.bsky.graph.follow", 1)); err != nil || held("app.bsky.graph.follow", "3g001") {
		t.Errorf("THE POINT: unfollowing by the row kept the record: %v", err)
	}
	if found, _ := db_user_brief(alice, "user").exists("select 1 from following where account='b1' and actor=?", subject("app.bsky.graph.follow", 1)); found {
		t.Error("the following row outlived the unfollow")
	}
	atproto_block(ctx, alice, subject("app.bsky.graph.block", 0), false)
	if held("app.bsky.graph.block", "3g000") {
		t.Error("THE POINT: lifting a block older than the newest 500 kept it")
	}
}

// TestAtprotoGraphLiftsEveryRecord: an unfollow or an unblock deletes every
// record of the collection naming the person, not the one the lookup finds
// first, so a second follow or block a client or an import wrote does not
// keep the person followed or blocked on the network.
func TestAtprotoGraphLiftsEveryRecord(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	bob, carol, dave := "did:plc:bobbobbobbobbobbobbobbob", "did:plc:carolcarolcarolcarolcaro", "did:plc:davedavedavedavedavedave"
	if _, err := atproto_follow(ctx, alice, row, bob); err != nil {
		t.Fatal(err)
	}
	if err := atproto_block_account(ctx, alice, "b1", carol, true); err != nil {
		t.Fatal(err)
	}
	var ops []repository_operation
	for _, written := range []struct{ collection, rkey, subject string }{
		{"app.bsky.graph.follow", "3g998", bob},
		{"app.bsky.graph.follow", "3g999", bob},
		{"app.bsky.graph.follow", "3g997", dave},
		{"app.bsky.graph.block", "3g998", carol},
		{"app.bsky.graph.block", "3g997", dave},
	} {
		_, data, c, err := repository_encode(map[string]any{"$type": written.collection, "subject": written.subject, "createdAt": "2026-11-23T00:00:00Z", "via": "a client"})
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, repository_operation{path: written.collection + "/" + written.rkey, cid: &c, data: data})
	}
	if _, err := repository_test_commit(alice, "b1", ops); err != nil {
		t.Fatal(err)
	}
	networks := repository_database(alice)
	defer networks.close()
	naming := func(collection, did string) int {
		return networks.integer("select count(*) from records where account='b1' and collection=? and subject=?", collection, did)
	}
	if naming("app.bsky.graph.follow", bob) != 3 || naming("app.bsky.graph.block", carol) != 2 {
		t.Fatalf("CONTROL: %d follows of bob and %d blocks of carol, want 3 and 2", naming("app.bsky.graph.follow", bob), naming("app.bsky.graph.block", carol))
	}

	if err := atproto_unfollow(ctx, alice, row, bob); err != nil {
		t.Fatal(err)
	}
	if n := naming("app.bsky.graph.follow", bob); n != 0 {
		t.Errorf("THE POINT: unfollowing bob left %d follow records naming him", n)
	}
	if err := atproto_block_account(ctx, alice, "b1", carol, false); err != nil {
		t.Fatal(err)
	}
	if n := naming("app.bsky.graph.block", carol); n != 0 {
		t.Errorf("THE POINT: unblocking carol left %d block records naming her", n)
	}
	if naming("app.bsky.graph.follow", dave) != 1 || naming("app.bsky.graph.block", dave) != 1 {
		t.Error("lifting bob and carol deleted a record naming someone else")
	}
}

// TestAtprotoGraphByTheIndex: a follow or a block is found by the person the
// records index keeps beside it, which its writing sets, so a new follow or a
// block reads no record of the collection; a repository that came without the
// subjects (moved from user.db) has them filled as it is first asked of; and
// networks_upgrade_6 fills them for the records held before it.
func TestAtprotoGraphByTheIndex(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	row := account_hosted_get(alice, "b1")
	bob, carol := "did:plc:bobbobbobbobbobbobbobbob", "did:plc:carolcarolcarolcarolcaro"
	if _, err := atproto_follow(ctx, alice, row, bob); err != nil {
		t.Fatal(err)
	}
	if err := atproto_block_account(ctx, alice, "b1", carol, true); err != nil {
		t.Fatal(err)
	}
	networks := repository_database(alice)
	defer networks.close()
	subjects := func() map[string]string {
		rows, _ := networks.rows("select collection, subject from records where account='b1' and collection in ('app.bsky.graph.follow', 'app.bsky.graph.block')")
		out := map[string]string{}
		for _, r := range rows {
			out[row_string(r, "collection")] = row_string(r, "subject")
		}
		return out
	}
	if got := subjects(); got["app.bsky.graph.follow"] != bob || got["app.bsky.graph.block"] != carol {
		t.Fatalf("THE POINT: the records index keeps the subjects %v, want the follow's bob and the block's carol", got)
	}

	// The lookup reads the index, not the records: a block whose subject the
	// index does not hold is not found, though its record names carol.
	networks.exec("update records set subject='' where account='b1' and collection='app.bsky.graph.block'")
	if rkey, err := atproto_graph(alice, "b1", "app.bsky.graph.block", carol); err != nil || rkey != "" {
		t.Errorf("THE POINT: the block was found as %q (%v) with its subject gone from the index, so the collection was read", rkey, err)
	}
	// A repository that came without its subjects has them filled when first
	// asked of.
	networks.exec("update repositories set graphed=0 where account='b1'")
	if rkey, err := atproto_graph(alice, "b1", "app.bsky.graph.block", carol); err != nil || rkey == "" {
		t.Errorf("THE POINT: the block of a repository moved without its subjects was not found: %q (%v)", rkey, err)
	}
	if found, _ := networks.exists("select 1 from repositories where account='b1' and graphed=1"); !found {
		t.Error("the repository was not marked whole once its subjects were filled")
	}
	if err := atproto_block_account(ctx, alice, "b1", carol, false); err != nil {
		t.Fatal(err)
	}
	if rkey, _ := atproto_graph(alice, "b1", "app.bsky.graph.block", carol); rkey != "" {
		t.Errorf("CONTROL: the block outlived lifting it: %q", rkey)
	}

	// The step fills the subjects of the records held before it.
	networks.exec("update records set subject='' where account='b1'")
	if err := networks_upgrade_6(networks); err != nil {
		t.Fatal(err)
	}
	if got := subjects(); got["app.bsky.graph.follow"] != bob {
		t.Errorf("THE POINT: networks_upgrade_6 left the follow's subject %q, want bob", got["app.bsky.graph.follow"])
	}
}

// TestUserUpgradeSixMovesRepositories: a repository kept in user.db, as a
// release before this one kept it - a backup it made restored - moves to the
// user's networks.db when the file is next opened, its blocks' bytes as they
// were, the tables dropped from user.db, and is read and written there.
func TestUserUpgradeSixMovesRepositories(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	request_remember(alice, "b1", "key-1", map[string]any{"id": "at://" + did + "/app.bsky.feed.post/3x"})
	if _, err := repository_blob_store(alice, "b1", []byte("a blob"), "text/plain"); err != nil {
		t.Fatal(err)
	}
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	repository_test_write(t, alice, "b1", "3waits", "Waits", true)
	atproto_budget_hour = 1500
	head := repository_get(alice, "b1").head

	// Back as it was: the rows in user.db, networks.db before its fourth step.
	moves := map[string]string{"repositories": "repositories", "blocks": "nodes", "records": "records", "blobs": "blobs", "waiting": "waiting", "requests": "requests"}
	users, networks := db_user(alice, "user"), db_user(alice, "networks")
	defer users.close()
	defer networks.close()
	networks_tables(users)
	counts := map[string]int{}
	for to, from := range moves {
		// Only the columns the old table had: a later step's (repositories.cited)
		// is not there to copy into.
		old := map[string]bool{}
		infos, _ := users.rows("select name from pragma_table_info(?)", from)
		for _, info := range infos {
			old[row_string(info, "name")] = true
		}
		var kept []string
		infos, _ = networks.rows("select name from pragma_table_info(?)", to)
		for _, info := range infos {
			if name := row_string(info, "name"); old[name] {
				kept = append(kept, name)
			}
		}
		rows, err := networks.internal.Query("select " + strings.Join(kept, ", ") + " from " + to)
		if err != nil {
			t.Fatal(err)
		}
		columns, _ := rows.Columns()
		for rows.Next() {
			values := make([]any, len(columns))
			pointers := make([]any, len(columns))
			for i := range values {
				pointers[i] = &values[i]
			}
			rows.Scan(pointers...)
			users.exec("insert into "+from+" ("+strings.Join(columns, ", ")+") values ("+strings.TrimSuffix(strings.Repeat("?, ", len(columns)), ", ")+")", values...)
			counts[to]++
		}
		rows.Close()
		networks.exec("drop table " + to)
	}
	networks.exec("drop table imports")
	networks.exec("pragma user_version=3")
	users.exec("pragma user_version=5")
	if counts["blocks"] == 0 || counts["waiting"] != 1 || counts["requests"] != 1 || counts["blobs"] != 1 {
		t.Fatalf("CONTROL: the rows put back = %v", counts)
	}
	networks.versioned.Store(false)
	users.versioned.Store(false)
	repository_trees_lock.Lock()
	repository_trees = map[string]*repository_tree{}
	repository_trees_lock.Unlock()

	db_user_brief(alice, "user")
	for to, from := range moves {
		if users.holds(from) {
			t.Errorf("THE POINT: user.db still holds %s", from)
		}
		if n := networks.integer("select count(*) from " + to); n != counts[to] {
			t.Errorf("THE POINT: networks.db holds %d rows of %s, want %d", n, to, counts[to])
		}
	}
	if n := networks.integer("select count(*) from blocks where typeof(data)!='blob'"); n != 0 {
		t.Errorf("THE POINT: %d blocks moved as other than bytes", n)
	}
	if r := repository_get(alice, "b1"); r == nil || r.head != head {
		t.Fatalf("THE POINT: the moved repository = %v", r)
	}
	if id, value := repository_record(alice, "b1", "app.bsky.actor.profile", "self"); id == "" || value == nil {
		t.Error("THE POINT: the moved profile is not read")
	}
	if request_remembered(alice, "b1", "key-1") == nil {
		t.Error("THE POINT: the moved answer is not remembered")
	}
	repository_test_archive(t, did)
	if !repository_test_write(t, alice, "b1", "3after", "After the move", false) {
		t.Error("THE POINT: the moved repository does not commit")
	}
	if repository_test_waiting(alice, "b1") != 0 {
		t.Error("the moved wait was not committed with the next write")
	}

	orphan := db_open("db/orphan.db")
	if err := user_upgrade_1(orphan); err != nil {
		t.Fatal(err)
	}
	orphan.exec("insert into repositories (account, did, created) values ('x', 'did:plc:x', 1)")
	if err := user_upgrade_6(orphan); err == nil {
		t.Error("THE POINT: a user.db naming no user moved its repositories nowhere")
	}
}

// TestAtprotoTakedownStops: an account taken down writes nothing - neither
// through Mochi's apps nor its clients - activates or deactivates nothing of
// its own, imports nothing, and has what waits left untried; nothing goes on
// the stream until it is restored.
func TestAtprotoTakedownStops(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	ctx := context.Background()
	row := account_hosted_get(alice, "b1")
	did := atproto_did(row)
	access, _ := xrpc_signin(t, alice)
	post, err := atproto_create(ctx, alice, row, map[string]any{"text": "Before"}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := post["id"].(string)
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	repository_test_write(t, alice, "b1", "3waits", "Waits", true)
	atproto_budget_hour = 1500

	atproto_takedown(alice, row, true)
	row = account_hosted_get(alice, "b1")
	events := stream_last()
	if _, err := atproto_create(ctx, alice, row, map[string]any{"text": "During"}, "", false); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: publishing = %v", err)
	}
	if _, err := atproto_update(ctx, alice, row, uri, map[string]any{"text": "Edited"}); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: updating = %v", err)
	}
	if err := atproto_delete(ctx, alice, row, uri); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: deleting = %v", err)
	}
	if _, err := atproto_follow(ctx, alice, row, "did:plc:bobbobbobbobbobbobbobbob"); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: following = %v", err)
	}
	if err := atproto_unfollow(ctx, alice, row, "did:plc:bobbobbobbobbobbobbobbob"); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: unfollowing = %v", err)
	}
	atproto_block(ctx, alice, "did:plc:bobbobbobbobbobbobbobbob", true)
	if items, _ := repository_records(alice, "b1", "app.bsky.graph.block", 10, "", false); len(items) != 0 {
		t.Error("THE POINT: blocking wrote a record")
	}

	atproto_budget_hour = used
	release := repository_lock(alice, "b1")
	r := repository_get(alice, "b1")
	if _, _, err := repository_write(ctx, r, "app.bsky.feed.post", "3held", repository_test_post("Held"), true); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: a write that would wait = %v", err)
	}
	atproto_budget_hour = 1500
	if _, err := repository_remove(ctx, r, "app.bsky.feed.post", "3waits", false); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: removing = %v", err)
	}
	if _, err := repository_commit(ctx, r, nil); !errors.Is(err, atproto_takendown) {
		t.Errorf("THE POINT: re-signing = %v", err)
	}
	release()
	if n := repository_test_waiting(alice, "b1"); n != 1 {
		t.Errorf("THE POINT: %d waits, want the one from before", n)
	}

	for _, method := range []string{"com.atproto.repo.createRecord", "com.atproto.server.activateAccount", "com.atproto.server.deactivateAccount"} {
		code, answer, _ := repository_test_xrpc("POST", method, access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": repository_test_post("A client's")})
		if answer["error"] != "AccountTakedown" {
			t.Errorf("THE POINT: %s = %d %v", method, code, answer)
		}
	}
	if code, answer, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, repository_test_car(t, did, map[string][]byte{}, "")); answer["error"] != "AccountTakedown" {
		t.Errorf("THE POINT: importRepo = %d %v", code, answer)
	}
	if !atproto_down(account_hosted_get(alice, "b1")) || atproto_deactivated(account_hosted_get(alice, "b1")) {
		t.Error("THE POINT: the account's own client changed its standing")
	}
	atproto_drain(ctx)
	if _, warned := atproto_drain_warned.Load(repository_tree_key(alice, "b1")); warned || repository_test_waiting(alice, "b1") != 1 {
		t.Error("THE POINT: the drain tried what waits on a taken-down account")
	}
	if stream_last() != events {
		t.Errorf("THE POINT: %d events went out for a taken-down account", stream_last()-events)
	}

	atproto_takedown(alice, row, false)
	if _, err := atproto_create(ctx, alice, account_hosted_get(alice, "b1"), map[string]any{"text": "After"}, "", false); err != nil {
		t.Errorf("a restored account does not publish: %v", err)
	}
}

// TestAtprotoTestArchiveLoads: the archives repository_test_car makes load as
// a relay loads one, so the refusals of TestXrpcImportChecked are of their
// faults alone.
func TestAtprotoTestArchiveLoads(t *testing.T) {
	_, data, _, err := repository_encode(repository_test_post("A"))
	if err != nil {
		t.Fatal(err)
	}
	archive := repository_test_car(t, "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", map[string][]byte{"app.bsky.feed.post/3aaa": data, "app.bsky.feed.post/3aab": data}, "")
	_, repo, err := atrepo.LoadRepoFromCAR(context.Background(), bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("CONTROL: the test's archive does not load: %v", err)
	}
	if _, value, err := repo.GetRecordBytes(context.Background(), syntax.NSID("app.bsky.feed.post"), syntax.RecordKey("3aab")); err != nil || value == nil {
		t.Fatalf("CONTROL: the test's archive does not hold its records: %v", err)
	}
	if _, err := atdata.UnmarshalCBOR(data); err != nil {
		t.Fatal(err)
	}
}
