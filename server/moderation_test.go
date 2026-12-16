// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// TestActivityPubBlockedMuted: a blocked person's signed Follow is taken and
// dropped, with no follower recorded and nothing queued; a muted person's
// Follow is accepted and handed to the apps, while their Like is taken and
// dropped; unmuting lets the next Like through.
func TestActivityPubBlockedMuted(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app4")
	thread := create_test_thread(alice, app)
	permission_grant(alice, app.id, "accounts/write")
	permission_grant(alice, app.id, "accounts/read")
	db := db_user(alice, "user")
	queue := networks_database()
	queued := func() int64 {
		n, _ := queue.row("select count(*) as n from inbound")
		return row_int(n, "n")
	}

	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String(bob.id)}, nil); err != nil {
		t.Fatal(err)
	}
	value, _ := api_account_block_list(thread, fn, nil, nil)
	if list := sl_decode(value).([]any); len(list) != 1 || list[0].(map[string]any)["actor"] != bob.id {
		t.Errorf("blocks = %v", list)
	}
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/b1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("blocked follow: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1'"); found {
		t.Error("a blocked person was recorded as a follower")
	}
	if queued() != 0 || len(delivery_rows(t)) != 0 {
		t.Error("a blocked person's Follow was queued or accepted")
	}
	if _, err := api_account_block_remove(thread, fn, sl.Tuple{sl.String(bob.id)}, nil); err != nil {
		t.Fatal(err)
	}

	if _, err := api_account_mute_add(thread, fn, sl.Tuple{sl.String(bob.id)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_mute_add(thread, fn, sl.Tuple{sl.String("not an actor")}, nil); err == nil {
		t.Error("a bare name was muted")
	}
	value, _ = api_account_mute_list(thread, fn, nil, nil)
	if list := sl_decode(value).([]any); len(list) != 1 || list[0].(map[string]any)["actor"] != bob.id {
		t.Errorf("mutes = %v", list)
	}
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/m1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("muted follow: %d", w.Code)
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Error("a muted person could not follow")
	}
	if queued() != 1 {
		t.Errorf("queued %d after a muted person's Follow, want the Follow for the apps", queued())
	}
	like := map[string]any{"@context": activitystreams, "id": "https://remote.example/likes/m1", "type": "Like", "actor": bob.id, "object": "https://example.com/~f1/post1"}
	if w := signed_post(t, bob, "/~f1/inbox", like, nil); w.Code != http.StatusAccepted {
		t.Fatalf("muted like: %d", w.Code)
	}
	if queued() != 1 {
		t.Error("a muted person's Like reached the queue")
	}
	if _, err := api_account_mute_remove(thread, fn, sl.Tuple{sl.String(bob.id)}, nil); err != nil {
		t.Fatal(err)
	}
	like["id"] = "https://remote.example/likes/m2"
	signed_post(t, bob, "/~f1/inbox", like, nil)
	if queued() != 2 {
		t.Error("an unmuted person's Like did not reach the queue")
	}

	// Blocking a follower forgets them.
	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String(bob.id)}, nil); err != nil {
		t.Fatal(err)
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); found {
		t.Error("a blocked person stayed a follower")
	}
}

// TestAccountFollowers: the followers of a hosted account are listed, one
// person is found by their id, and the list is behind the account permission.
func TestAccountFollowers(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/l1"), nil)

	plain := create_test_thread(alice, create_external_app("app5"))
	if _, err := api_account_followers(plain, fn, sl.Tuple{sl.String("f1")}, nil); err == nil {
		t.Error("followers listed without the account permission")
	}
	thread := create_acting_thread(alice)
	value, err := api_account_followers(thread, fn, sl.Tuple{sl.String("f1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	list := sl_decode(value).([]any)
	if len(list) != 1 || list[0].(map[string]any)["actor"] != bob.id || list[0].(map[string]any)["inbox"] != bob.inbox {
		t.Errorf("followers = %v", list)
	}
	value, _ = api_account_followers(thread, fn, sl.Tuple{sl.String("f1")}, []sl.Tuple{{sl.String("actor"), sl.String(bob.id)}})
	if list := sl_decode(value).([]any); len(list) != 1 {
		t.Errorf("follower by id = %v", list)
	}
	value, _ = api_account_followers(thread, fn, sl.Tuple{sl.String("f1")}, []sl.Tuple{{sl.String("actor"), sl.String("https://remote.example/u/carol")}})
	if list := sl_decode(value).([]any); len(list) != 0 {
		t.Errorf("a stranger listed as a follower: %v", list)
	}
}

// TestAccountFollowerRemove: a community drops a person it bans from its
// followers, as Lemmy unsubscribes them, so nothing more goes to them; the
// answer says whether they followed, and the call is behind the account
// permission.
func TestAccountFollowerRemove(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/l1"), nil)
	db := db_user(alice, "user")
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Fatal("prelude: bob does not follow")
	}

	plain := create_test_thread(alice, create_external_app("app5"))
	if _, err := api_account_follower_remove(plain, fn, sl.Tuple{sl.String("f1"), sl.String(bob.id)}, nil); err == nil {
		t.Error("a follower removed without the account permission")
	}
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); !found {
		t.Fatal("a refused call removed the follower")
	}

	thread := create_acting_thread(alice)
	value, err := api_account_follower_remove(thread, fn, sl.Tuple{sl.String("f1"), sl.String(bob.id)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if value != sl.True {
		t.Errorf("removing a follower answered %v, want True", value)
	}
	// THE POINT: he is no longer a follower, so the account's activities stop going to him.
	if found, _ := db.exists("select 1 from followers where account='f1' and actor=?", bob.id); found {
		t.Error("the follower is still listed")
	}
	if value, _ := api_account_follower_remove(thread, fn, sl.Tuple{sl.String("f1"), sl.String(bob.id)}, nil); value != sl.False {
		t.Errorf("removing someone who does not follow answered %v, want False", value)
	}
}

// TestAccountReport: a report goes out as a Flag to the person's shared
// inbox, naming them and the objects complained of, from the server's own
// account on the reporting account's domain and queued as that account, so
// their server never learns who reported; an object on another server, or a
// person who does not resolve, is refused.
func TestAccountReport(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	thread := create_acting_thread(alice)
	// The lookups made in forwarding, by whose key they are signed.
	var keys []string
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if sign := resolve_signed_by(ctx); sign != nil {
			r := httptest.NewRequest("GET", address, nil)
			sign(r)
			keys = append(keys, r.Header.Get("Signature"))
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	objects := sl.NewList([]sl.Value{sl.String("https://remote.example/notes/9")})
	if _, err := api_account_report(thread, fn, sl.Tuple{sl.String("f1"), sl.String(bob.id)}, []sl.Tuple{{sl.String("objects"), objects}, {sl.String("content"), sl.String("Spam")}}); err != nil {
		t.Fatal(err)
	}
	rows := delivery_rows(t)
	if len(rows) != 1 || rows[0]["inbox"] != "https://remote.example/inbox" {
		t.Fatalf("deliveries = %v, want the Flag at the shared inbox", rows)
	}
	_, flag := delivery_body(t)
	named := object_strings(flag["object"])
	if flag["type"] != "Flag" || flag["actor"] != "https://example.com/~/actor" || flag["content"] != "Spam" || len(named) != 2 || named[0] != bob.id || named[1] != "https://remote.example/notes/9" {
		t.Errorf("THE POINT: Flag = %v", flag)
	}
	if id, _ := flag["id"].(string); !strings.HasPrefix(id, "https://example.com/~/actor#flags/") {
		t.Errorf("THE POINT: Flag id = %q", id)
	}
	if row, _ := db_open("db/networks.db").row("select account from deliveries"); row_string(row, "account") != "server:example.com" {
		t.Errorf("THE POINT: the Flag is queued as %v, not the server's account", row)
	}
	if strings.Contains(json_encode(flag), "~f1") {
		t.Errorf("THE POINT: the Flag names the reporting account: %v", flag)
	}
	if len(keys) == 0 || !strings.Contains(strings.Join(keys, " "), `keyId="https://example.com/~/actor#main-key"`) || strings.Contains(strings.Join(keys, " "), "~f1") {
		t.Errorf("THE POINT: the lookups were not signed as the server's account: %v", keys)
	}

	elsewhere := sl.NewList([]sl.Value{sl.String("https://other.example/notes/1")})
	if _, err := api_account_report(thread, fn, sl.Tuple{sl.String("f1"), sl.String(bob.id)}, []sl.Tuple{{sl.String("objects"), elsewhere}}); err == nil {
		t.Error("an object on another server was reported")
	}
	if _, err := api_account_report(thread, fn, sl.Tuple{sl.String("f1"), sl.String("https://remote.example/u/nobody")}, nil); err == nil {
		t.Error("a person who does not resolve was reported")
	}
}

// TestTextClean: HTML from elsewhere keeps its text formatting and links and
// loses scripts, handlers and styles.
func TestTextClean(t *testing.T) {
	fn := sl.NewBuiltin("test", nil)
	value, err := api_text_clean(nil, fn, sl.Tuple{sl.String(`<p>Hi <a href="https://example.com/" onclick="x()">there</a><script>alert(1)</script><style>p{}</style> <b>bold</b></p>`)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := string(value.(sl.String))
	if strings.Contains(out, "script") || strings.Contains(out, "onclick") || strings.Contains(out, "style") || !strings.Contains(out, `<a href="https://example.com/"`) || !strings.Contains(out, "<b>bold</b>") {
		t.Errorf("clean = %q", out)
	}
}

// TestBlockRefusesWhatIsNotADomain: a name with no dot is neither a domain nor
// a person's address, and is refused in the user's words, for the user and
// for the server alike, where it used to fail the action as a server error.
func TestBlockRefusesWhatIsNotADomain(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app4")
	thread := create_test_thread(alice, app)
	permission_grant(alice, app.id, "accounts/write")

	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("foo")}, nil); !refused(err, "errors.block_invalid", "") {
		t.Errorf("blocking foo should be refused as no domain: %v", err)
	}
	if err := block_add(networks_database(), "foo"); !refused(err, "errors.block_invalid", "") {
		t.Errorf("the server blocking foo should be refused as no domain: %v", err)
	}
	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("remote.example")}, nil); err != nil {
		t.Errorf("a domain should be blocked: %v", err)
	}
	load_core_labels()
	if label := resolve_core_label("en", "errors.block_invalid", nil); label == "" || label == "errors.block_invalid" {
		t.Errorf("the refusal has no words: %q", label)
	}
}

// TestMuteRemoveReadsAsAddKeeps: unmuting reads the person as muting does, so
// an XMPP address written otherwise unmutes them; a mute kept in a form the
// reading refuses is removed as given.
func TestMuteRemoveReadsAsAddKeeps(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app4")
	thread := create_test_thread(alice, app)
	permission_grant(alice, app.id, "accounts/write")
	db := db_user(alice, "user")
	muted := func(actor string) bool {
		found, _ := db.exists("select 1 from muted where actor=?", actor)
		return found
	}

	if _, err := api_account_mute_add(thread, fn, sl.Tuple{sl.String("xmpp:Carol@Remote.Example")}, nil); err != nil {
		t.Fatal(err)
	}
	if !muted("xmpp:carol@remote.example") {
		t.Fatal("CONTROL: the mute was not kept as the XMPP engine keeps the address")
	}
	if _, err := api_account_mute_remove(thread, fn, sl.Tuple{sl.String(" xmpp:CAROL@remote.example ")}, nil); err != nil {
		t.Fatal(err)
	}
	if muted("xmpp:carol@remote.example") {
		t.Error("THE POINT: an XMPP address written otherwise did not unmute the person muted")
	}

	db.exec("insert into muted (actor, created) values ('http://plain.example/u/dave', 1)")
	saved := url_allow_private
	url_allow_private = false
	defer func() { url_allow_private = saved }()
	if _, ok := actor_target("http://plain.example/u/dave"); ok {
		t.Fatal("CONTROL: actor_target takes the http id")
	}
	if _, err := api_account_mute_remove(thread, fn, sl.Tuple{sl.String("http://plain.example/u/dave")}, nil); err != nil {
		t.Fatal(err)
	}
	if muted("http://plain.example/u/dave") {
		t.Error("THE POINT: a mute kept in a form actor_target refuses was not removed")
	}
}

// TestBlockEndsFollowsAtTheirServer: blocking a person sends their server the
// Undo of each Follow a hosted fediverse account sent them and a Reject of
// theirs, as their server reads one; a Bluesky account's follow is not the
// fediverse's to undo; and the account the client interface kept of them
// stays, for a client's block list to show them once their server no longer
// answers for them (mastodon_forget keeps one the user's lists name).
func TestBlockEndsFollowsAtTheirServer(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	follow := "https://example.com/~f1/follows/x1"
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, ?, ?, 1, 1)", bob.id, bob.inbox, follow)
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', ?, ?, 'https://remote.example/inbox', 1)", bob.id, bob.inbox)
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('b1', ?, 'https://remote.example/u/bob/inbox', 'at://did:plc:alice/app.bsky.graph.follow/1', 1, 1)", bob.id)
	db_user_brief(alice, "networks").exec("insert into snapshots (kind, key, document, created, updated) values ('account', ?, '{}', 1, 1)", bob.id)

	blocked_add(alice, bob.id)

	rows, _ := networks_database().rows("select account, inbox, body from deliveries order by rowid")
	sent := map[string]map[string]any{}
	for _, row := range rows {
		var activity map[string]any
		json.Unmarshal([]byte(row_string(row, "body")), &activity)
		if row_string(row, "account") != "f1" || row_string(row, "inbox") != bob.inbox {
			t.Errorf("THE POINT: %v sent as %s to %s", activity["type"], row_string(row, "account"), row_string(row, "inbox"))
		}
		sent[fmt.Sprint(activity["type"])] = activity
	}
	if len(rows) != 2 {
		t.Errorf("THE POINT: %d activities sent, want the Undo and the Reject: %v", len(rows), sent)
	}
	undo := sent["Undo"]
	undone, _ := undo["object"].(map[string]any)
	if undo == nil || undo["actor"] != "https://example.com/~f1" || undone["id"] != follow || undone["type"] != "Follow" || undone["object"] != bob.id {
		t.Errorf("THE POINT: the Undo = %v", undo)
	}
	reject := sent["Reject"]
	rejected, _ := reject["object"].(map[string]any)
	if reject == nil || reject["actor"] != "https://example.com/~f1" || rejected["type"] != "Follow" || rejected["actor"] != bob.id || rejected["object"] != "https://example.com/~f1" {
		t.Errorf("THE POINT: the Reject = %v", reject)
	}
	if found, _ := db.exists("select 1 from following where actor=? union all select 1 from followers where actor=?", bob.id, bob.id); found {
		t.Error("a blocked person stayed followed or a follower")
	}
	if found, _ := db_user_brief(alice, "networks").exists("select 1 from snapshots where kind='account' and key=?", bob.id); !found {
		t.Error("THE POINT: the account a client's block list shows for a blocked person was forgotten")
	}
}

// TestBlockEndsFollowsOnlyFromAccountsHere: the blocks applied to a user's
// accounts tell the person's server the follows have ended only from an
// account whose actor is live here as the user's, at the address the account
// names: not from one a restore brought and did not carry over, naming its
// old server's address with no actor here (f2); nor one whose id another
// user's actor holds (f3); nor one whose actor here is at another address
// than the account names (f4); nor one whose actor is a tombstone (f5). The
// follows of each are dropped all the same. A block made while the actors
// cannot be read queues every account's ends for the delivery queue, which
// sends f1's alone.
func TestBlockEndsFollowsOnlyFromAccountsHere(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db := db_user(alice, "user")
	for _, account := range []struct{ id, domain string }{{"f2", "old.example"}, {"f3", "example.com"}, {"f4", "old.example"}, {"f5", "example.com"}} {
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'fediverse', '', ?, ?, 2, 1)", account.id, "@alice@"+account.domain, json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": account.domain}))
	}
	networks := networks_database()
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('f3', 'u-root', 'example.com', 'rooty', 'fediverse', 1)")
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('f4', ?, 'example.com', 'alicia', 'fediverse', 1)", alice.UID)
	networks.exec("insert into actors (id, user, domain, handle, network, created, deleted) values ('f5', ?, 'example.com', 'alicib', 'fediverse', 1, 1)", alice.UID)
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Domain != "example.com" || a.Deleted != 0 {
		t.Fatalf("CONTROL: f1 is not live here: %+v", a)
	}
	if actor_get("f2") != nil || actor_get("f3") == nil || actor_get("f4") == nil || actor_get("f5") == nil {
		t.Fatal("CONTROL: the actors are not as laid")
	}
	for _, id := range []string{"f1", "f2", "f3", "f4", "f5"} {
		db.exec("insert into following (account, actor, inbox, activity, accepted, created) values (?, ?, ?, ?, 1, 1)", id, bob.id, bob.inbox, "https://example.com/~"+id+"/follows/1")
		db.exec("insert into followers (account, actor, inbox, shared, created) values (?, ?, ?, '', 1)", id, bob.id, bob.inbox)
	}
	networks.exec("insert or ignore into blocked (actor, created) values (?, 1)", bob.id)

	server_blocked_apply(alice, true)

	rows, _ := networks.rows("select account, body from deliveries order by rowid")
	types := []string{}
	for _, row := range rows {
		var activity map[string]any
		json.Unmarshal([]byte(row_string(row, "body")), &activity)
		if row_string(row, "account") != "f1" || activity["actor"] != "https://example.com/~f1" {
			t.Errorf("THE POINT: a %v sent as account %s, actor %v", activity["type"], row_string(row, "account"), activity["actor"])
		}
		types = append(types, fmt.Sprint(activity["type"]))
	}
	if len(rows) != 2 {
		t.Errorf("THE POINT: %d activities sent, want f1's Undo and Reject alone: %v", len(rows), types)
	}
	if found, _ := db.exists("select 1 from following where actor=? union all select 1 from followers where actor=?", bob.id, bob.id); found {
		t.Error("THE POINT: the follows of an account not served here were kept")
	}

	// A block made while the actors cannot be read queues the ends of every
	// account's follows as the address it names, for the queue to judge once
	// it can read them: f1's go, the rest are dropped.
	networks.exec("delete from deliveries")
	box := create_inbox(t, alice)
	carol := "https://remote.example/u/carol"
	for _, id := range []string{"f1", "f2", "f3", "f4", "f5"} {
		db.exec("insert into following (account, actor, inbox, activity, accepted, created) values (?, ?, ?, ?, 1, 1)", id, carol, box.server.URL+"/inbox", "https://example.com/~"+id+"/follows/2")
		db.exec("insert into followers (account, actor, inbox, shared, created) values (?, ?, ?, '', 1)", id, carol, box.server.URL+"/inbox")
	}
	networks.exec("alter table actors rename to hidden")
	blocked_add(alice, carol)
	networks.exec("alter table hidden rename to actors")
	if found, _ := db.exists("select 1 from following where actor=? union all select 1 from followers where actor=?", carol, carol); found {
		t.Error("CONTROL: the follows of a person blocked while the actors could not be read were kept")
	}
	rows, _ = networks.rows("select account, body from deliveries")
	for _, row := range rows {
		var activity map[string]any
		json.Unmarshal([]byte(row_string(row, "body")), &activity)
		if address := "https://example.com/~" + row_string(row, "account"); activity["actor"] != address && activity["actor"] != "https://old.example/~"+row_string(row, "account") {
			t.Errorf("THE POINT: a %v queued as account %s names actor %v", activity["type"], row_string(row, "account"), activity["actor"])
		}
	}
	if len(rows) != 10 {
		t.Errorf("THE POINT: %d ends queued while the actors could not be read, want each account's Undo and Reject", len(rows))
	}
	delivery_process()
	box.lock.Lock()
	for i, body := range box.bodies {
		if !strings.Contains(string(body), `"actor":"https://example.com/~f1"`) || box.errors[i] != nil {
			t.Errorf("THE POINT: sent as an account not live here: %s, signature %v", body, box.errors[i])
		}
	}
	box.lock.Unlock()
	if n := len(delivery_rows(t)); box.count() != 2 || n != 0 {
		t.Errorf("THE POINT: %d requests, want f1's Undo and Reject alone, and %d rows kept", box.count(), n)
	}
}

// TestBlockRemoveReadsAsAddKeeps: unblocking a person kept in a form
// actor_target refuses, as a block a client interface made may be, removes
// them as given, as unmuting does; a domain is still unblocked by name.
func TestBlockRemoveReadsAsAddKeeps(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app4")
	thread := create_test_thread(alice, app)
	permission_grant(alice, app.id, "accounts/write")
	db := db_user(alice, "user")
	saved := url_allow_private
	url_allow_private = false
	defer func() { url_allow_private = saved }()

	db.exec("insert into blocked (actor, created) values ('http://plain.example/u/dave', 1)")
	if _, ok := actor_target("http://plain.example/u/dave"); ok {
		t.Fatal("CONTROL: actor_target takes the http id")
	}
	if _, err := api_account_block_remove(thread, fn, sl.Tuple{sl.String(" http://plain.example/u/dave ")}, nil); err != nil {
		t.Fatal(err)
	}
	if actor_blocked(alice, "http://plain.example/u/dave") {
		t.Error("THE POINT: a block kept in a form actor_target refuses was not removed")
	}

	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("spam.example")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_block_remove(thread, fn, sl.Tuple{sl.String("Spam.Example")}, nil); err != nil {
		t.Fatal(err)
	}
	if found, _ := db.exists("select 1 from blocks where domain='spam.example'"); found {
		t.Error("a domain was no longer unblocked")
	}
}

// TestBlockDropsCopies: blocking a person drops the copies the user's
// accounts took of what they sent, since their Deletes are dropped from then
// on and would never remove them; another person's copies, and another
// user's copies of the same person, stay.
func TestBlockDropsCopies(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	carol := "https://remote.example/u/carol"
	copies := networks_database()
	copies.exec("insert into copies (object, account, actor, created) values (?, 'f1', ?, ?)", bob.id+"/notes/1", bob.id, now())
	copies.exec("insert into copies (object, account, actor, created) values (?, 'f1', ?, ?)", carol+"/notes/1", carol, now())
	copies.exec("insert into copies (object, account, actor, created) values (?, 'g1', ?, ?)", bob.id+"/notes/2", bob.id, now())
	kept := func(object string, account string) bool {
		found, _ := copies.exists("select 1 from copies where object=? and account=?", object, account)
		return found
	}

	blocked_add(alice, bob.id)

	if kept(bob.id+"/notes/1", "f1") {
		t.Error("THE POINT: a copy of what a blocked person sent the user's account was kept")
	}
	if !kept(carol+"/notes/1", "f1") {
		t.Error("a copy of another person's was dropped")
	}
	if !kept(bob.id+"/notes/2", "g1") {
		t.Error("another user's copy of the blocked person's was dropped")
	}
}
