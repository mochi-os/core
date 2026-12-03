// Mochi server: a user's own moderation on other networks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// What a user does about people on other networks, kept in the user's own
// database beside their domain blocks: a blocked person is nobody to any of
// the user's accounts - their activities are taken and dropped, as a blocked
// domain's are, and they are no longer a follower - while a muted person may
// still follow and receive but nothing they send reaches the apps. A report
// goes out as a Flag from one of the user's accounts to the person's server,
// which is how a fediverse server tells another's moderators about one of
// its people.

package main

import (
	"context"
	"fmt"
	"strings"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

var api_account_mute = sls.FromStringDict(sl.String("mochi.account.mute"), sl.StringDict{
	"add":    sl.NewBuiltin("mochi.account.mute.add", api_account_mute_add),
	"list":   sl.NewBuiltin("mochi.account.mute.list", api_account_mute_list),
	"remove": sl.NewBuiltin("mochi.account.mute.remove", api_account_mute_remove),
})

// actor_target reads a person's id on another network from an API argument,
// trimmed - a fediverse id, a Bluesky identifier, or an XMPP address as
// xmpp:name@host, lowercased as the XMPP engine keeps it; false for anything
// that is not one, such as a domain.
func actor_target(target string) (string, bool) {
	target = strings.TrimSpace(target)
	if rest, found := strings.CutPrefix(target, "xmpp:"); found {
		address, err := xmpp_address(rest)
		if err != nil {
			return "", false
		}
		return "xmpp:" + strings.ToLower(address.String()), true
	}
	if !activitypub_remote_ok(target) && !resolve_did_re.MatchString(target) {
		return "", false
	}
	return target, true
}

// actor_blocked says whether the user has blocked a person.
func actor_blocked(user *User, actor string) bool {
	found, _ := db_user_brief(user, "user").exists("select 1 from blocked where actor=?", actor)
	return found
}

// actor_muted says whether the user has muted a person.
func actor_muted(user *User, actor string) bool {
	found, _ := db_user_brief(user, "user").exists("select 1 from muted where actor=?", actor)
	return found
}

// actor_list reads a table of people, oldest first.
func actor_list(db *DB, table string) []map[string]any {
	rows, _ := db.rows("select actor, created from " + table + " order by created")
	if rows == nil {
		rows = []map[string]any{}
	}
	return rows
}

// blocked_add blocks a person for the user: they are forgotten as a follower
// of every account of the user's, and as someone followed, and on the
// fediverse their server is told each follow has ended; the copies of what
// they sent the user's accounts go too, as their Deletes are dropped from now
// on and would never remove them; a person on Bluesky is blocked by a record
// of each of the user's accounts there.
func blocked_add(user *User, actor string) {
	db := db_user(user, "user")
	defer db.close()
	db.exec("insert or ignore into blocked (actor, created) values (?, ?)", actor, now())
	blocked_unfollow(user, db, actor)
	db.exec("delete from followers where actor=?", actor)
	db.exec("delete from following where actor=?", actor)
	follows_index(user, "", actor)
	for _, row := range accounts_hosted(user, "fediverse") {
		networks_database().exec("delete from copies where account=? and actor=?", row_string(row, "id"), actor)
	}
	mastodon_forget(user, actor)
	if strings.HasPrefix(actor, "did:") {
		atproto_block(context.Background(), user, actor, true)
	}
}

// blocked_unfollow sends a person's server the end of each follow between
// them and the user's hosted fediverse accounts: the Undo of each Follow an
// account sent them, and a Reject of each of theirs. Their Follow's id is not
// kept, so the Reject names it by its actor and object, as Mastodon reads one.
// Only an account live here sends (account_live): one a restore brought and
// did not carry over names the address it had on another server, and its
// follows are that server's to end. The callers drop the rows of every
// account alike, so an account whose actor could not be read, which may be
// live, has its ends queued as the address it names all the same, for the
// delivery queue to send once it reads the actor live, put off while it
// cannot, and drop if it is not (delivery_attempt).
func blocked_unfollow(user *User, db *DB, remote string) {
	actors := map[string]string{}
	for _, row := range accounts_hosted(user, "fediverse") {
		id, _ := row["id"].(string)
		actor, err := account_live(user, id)
		if err != nil {
			info("Block of %s: account %s or its actor not read, so its ends are queued for the delivery queue to judge: %v", remote, id, err)
			if domain, _ := account_data(row)["domain"].(string); domain != "" {
				actor = account_url(domain, id)
			}
		}
		if actor != "" {
			actors[id] = actor
		}
	}
	following, _ := db.rows("select account, inbox, activity from following where actor=?", remote)
	for _, row := range following {
		account, inbox := row_string(row, "account"), row_string(row, "inbox")
		if actor := actors[account]; actor != "" && inbox != "" {
			deliver(user, account, "fediverse", []string{inbox}, []byte(json_encode(follow_undo(actor, remote, row_string(row, "activity")))))
		}
	}
	followers, _ := db.rows("select account, inbox, shared from followers where actor=?", remote)
	for _, row := range followers {
		account, inbox := row_string(row, "account"), row_string(row, "inbox")
		if inbox == "" {
			inbox = row_string(row, "shared")
		}
		actor := actors[account]
		if actor == "" || inbox == "" {
			continue
		}
		reject := map[string]any{
			"@context": activitystreams,
			"id":       actor + "#rejects/follows/" + uid(),
			"type":     "Reject",
			"actor":    actor,
			"to":       []string{remote},
			"object":   map[string]any{"type": "Follow", "actor": remote, "object": actor},
		}
		deliver(user, account, "fediverse", []string{inbox}, []byte(json_encode(reject)))
	}
}

// blocked_remove lifts a block on a person, and the records that made it.
func blocked_remove(user *User, actor string) {
	db_user_brief(user, "user").exec("delete from blocked where actor=?", actor)
	if strings.HasPrefix(actor, "did:") {
		atproto_block(context.Background(), user, actor, false)
	}
}

// muted_set mutes or unmutes a person for the user, and at Bluesky's index
// for each of the user's accounts there, which keeps mutes for an account.
func muted_set(ctx context.Context, user *User, actor string, on bool) {
	db := db_user(user, "user")
	defer db.close()
	if on {
		db.exec("insert or ignore into muted (actor, created) values (?, ?)", actor, now())
	} else {
		db.exec("delete from muted where actor=?", actor)
	}
	if !strings.HasPrefix(actor, "did:") {
		return
	}
	for _, row := range accounts_hosted(user, "bluesky") {
		if atproto_did(row) == "" {
			continue
		}
		if err := atproto_mute(ctx, user, row, actor, on); err != nil {
			debug("Bluesky account %s: mute of %s not sent: %v", row["id"], actor, err)
		}
	}
}

// mochi.account.mute.list() -> list: The people the user has muted, each with
// the person's id and when. A muted person may follow and receive, but nothing
// they send to the user's accounts reaches the apps.
func api_account_mute_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, _, err := block_call(t, fn, args, "accounts/read", "")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(actor_list(db_user_brief(user, "user"), "muted")), nil
}

// mochi.account.mute.add(actor) -> None: Mute a person, by their id on their
// network.
func api_account_mute_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, target, err := block_call(t, fn, args, "accounts/write", "<actor: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	actor, ok := actor_target(target)
	if !ok {
		return sl_error(fn, "invalid actor")
	}
	muted_set(thread_context(t), user, actor, true)
	return sl.None, nil
}

// mochi.account.mute.remove(actor) -> None: Unmute a person.
func api_account_mute_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, target, err := block_call(t, fn, args, "accounts/write", "<actor: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	// Read as mute.add reads it; a form actor_target refuses is removed as
	// given, since a mute kept through a client interface may hold one.
	actor, ok := actor_target(target)
	if !ok {
		actor = strings.TrimSpace(target)
	}
	muted_set(thread_context(t), user, actor, false)
	return sl.None, nil
}

// mochi.account.followers(account, actor="") -> list: The people following a
// hosted account, each with their id, their inbox and when they followed;
// with actor, only that person, so an app can ask whether someone follows.
// Behind the account permission
func api_account_followers(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, actor string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "actor?", &actor); err != nil {
		return nil, err
	}
	user, _, id, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if id == "" {
		return sl_error(fn, "a linked account's followers are read through mochi.account.request")
	}
	db := db_user(user, "user")
	defer db.close()
	var rows []map[string]any
	if actor != "" {
		rows, _ = db.rows("select actor, inbox, created from followers where account=? and actor=?", account, actor)
	} else {
		rows, _ = db.rows("select actor, inbox, created from followers where account=? order by created", account)
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	return sl_encode(rows), nil
}

var api_account_follower = sls.FromStringDict(sl.String("mochi.account.follower"), sl.StringDict{
	"remove": sl.NewBuiltin("mochi.account.follower.remove", api_account_follower_remove),
})

// mochi.account.follower.remove(account, actor) -> bool: Stop counting someone
// as a follower of a hosted account, as a community does with a person it
// bans, so nothing more is delivered to them; True when they followed. Their
// server is not told, as Lemmy tells no one when it unsubscribes a person it
// bans. Behind the account permission
func api_account_follower_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, actor string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "actor", &actor); err != nil {
		return nil, err
	}
	user, _, id, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if id == "" {
		return sl_error(fn, "a linked account's followers are kept by its own server")
	}
	actor = strings.TrimSpace(actor)
	if actor == "" {
		return sl_error(fn, "actor is required")
	}
	db := db_user(user, "user")
	defer db.close()
	found, _ := db.exists("select 1 from followers where account=? and actor=?", account, actor)
	db.exec("delete from followers where account=? and actor=?", account, actor)
	follows_index(user, account, actor)
	return sl.Bool(found), nil
}

// mochi.account.following(account, actor="") -> list: The people a hosted
// account follows, each with their id, when the follow was sent and when
// their server accepted it (0 while it waits, as a locked account's does);
// with actor, only that person. Behind the account permission
func api_account_following(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, actor string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "actor?", &actor); err != nil {
		return nil, err
	}
	user, _, id, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if id == "" {
		return sl_error(fn, "a linked account's follows are read through mochi.account.request")
	}
	db := db_user(user, "user")
	defer db.close()
	var rows []map[string]any
	if actor != "" {
		rows, _ = db.rows("select actor, accepted, created from following where account=? and actor=?", account, actor)
	} else {
		rows, _ = db.rows("select actor, accepted, created from following where account=? order by created", account)
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	return sl_encode(rows), nil
}

// mochi.account.report(account, actor, objects=[], content="") -> None: Report
// a person on another network to their server's moderators, through a hosted
// account: a Flag naming the person and the objects of theirs complained of,
// with the reason, sent to their inbox from the server's own account on the
// account's domain, so their server does not learn who reported. Behind the
// account permission
func api_account_report(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, address, content string
	var objects *sl.List
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "actor", &address, "objects?", &objects, "content?", &content); err != nil {
		return nil, err
	}
	user, _, actor, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if actor == "" {
		return sl_error(fn, "a linked account reports through mochi.account.request")
	}
	var named []string
	if objects != nil {
		for i := 0; i < objects.Len(); i++ {
			object, ok := sl.AsString(objects.Index(i))
			if !ok {
				return sl_error(fn, "objects must be ids on the person's network")
			}
			named = append(named, object)
		}
	}
	if err := account_flag(thread_context(t), user, actor, address, named, content); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// account_flag reports a person on the fediverse to their server's
// moderators for a hosted account: a Flag naming them and the objects of
// theirs complained of, with the reason, sent to their inbox as the server's
// own account on the hosted account's domain, as Mastodon forwards a report,
// and with the lookups it makes signed by that account too, so their server
// never learns who made the report.
func account_flag(ctx context.Context, user *User, actor string, address string, objects []string, content string) error {
	if len(content) > 2048 {
		return fmt.Errorf("content must be at most 2048 characters")
	}
	domain := activitypub_host_of(actor)
	server := activitypub_server_actor(domain)
	ctx = activitypub_server_signing(ctx, domain)
	r, err := author_resolve(ctx, address)
	if err != nil || r.Network != "fediverse" || r.ID == "" || r.Inbox == "" {
		return fmt.Errorf("cannot resolve %s", address)
	}
	if err := host_allowed(user, "fediverse", identifier_host(r.ID)); err != nil {
		return err
	}
	named := []string{r.ID}
	for _, object := range objects {
		if !activitypub_remote_ok(object) {
			return fmt.Errorf("objects must be ids on the person's network")
		}
		if activitypub_host_of(object) != activitypub_host_of(r.ID) {
			return fmt.Errorf("an object must be on the person's own server")
		}
		named = append(named, object)
	}
	flag := map[string]any{
		"@context": activitystreams,
		"id":       server + "#flags/" + uid(),
		"type":     "Flag",
		"actor":    server,
		"to":       []string{r.ID},
		"object":   named,
		"content":  content,
	}
	inbox := r.Inbox
	if r.Shared != "" {
		inbox = r.Shared
	}
	if deliver(user, activitypub_server_account+domain, "fediverse", []string{inbox}, []byte(json_encode(flag))) == 0 {
		return fmt.Errorf("cannot deliver to %s", inbox)
	}
	return nil
}
