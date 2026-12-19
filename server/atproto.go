// Mochi server: AT Protocol engine
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The Bluesky side of a hosted account: this server as the account's data
// server. It answers the repository interface under /xrpc/ - the records, the
// repository as an archive, its blobs, its latest commit - and the update
// stream relays subscribe to, serves each handle's identifier at its host,
// registers the account's did:plc identity when the account is made (plc.go)
// and writes its profile into its repository (repository.go). An app
// publishes through mochi.account.object.create as it does to the fediverse,
// with the object already a record; core gives it its key, commits it and
// paces the commit under the relay's budget. Off with the bluesky setting.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"nhooyr.io/websocket"
)

// bluesky_relay is the relay told of this server's repositories; a
// development setting points it at one on this machine.
var bluesky_relay = "https://bsky.network"

// atproto_endpoint_override names this server's repository endpoint in place
// of https on the account's domain: a development setting for a reference
// relay on this machine, which reaches only localhost.
var atproto_endpoint_override = ""

// atproto_lookup resolves a host name to its addresses, for the check that
// a handle's host reaches this server. A variable so tests need no DNS.
var atproto_lookup = func(ctx context.Context, host string) ([]string, error) {
	return net.DefaultResolver.LookupHost(ctx, host)
}

// stream_age is how long the update stream keeps events for replay: the
// relay's own window is a day; three days covers a relay that was away.
var stream_age int64 = 3 * 86400

// atproto_engine is the engine's registration: the repository interface, the
// handle's identifier and the interface signed-in apps use (xrpc.go), whose
// blobs and imported repositories are the largest bodies; each method reads
// no more than its own bound. Off with the bluesky setting.
func atproto_engine() *engine {
	return &engine{
		name:     "atproto",
		prefixes: []string{"/xrpc/", "/.well-known/atproto-did", "/.well-known/did.json"},
		setting:  "bluesky",
		body:     xrpc_import_maximum,
		handler:  atproto_route,
	}
}

// atproto_tables lays the server-wide tables the engine keeps in networks.db,
// part of networks_create: the identities by did, for a request that names no
// user, and the update stream.
func atproto_tables(db *DB) {
	db.exec("create table if not exists identities (did text not null primary key, account text not null, user text not null, created integer not null)")
	// A relay resumes from the last sequence it read, so a number is never
	// given twice: AUTOINCREMENT keeps the last one even when the replay
	// window has emptied the table. Each event keeps the host its account is
	// reached at, the one host it is sent through (atproto_subscribe).
	db.exec("create table if not exists firehose (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null, host text not null default '')")
	db.exec("create index if not exists firehose_created on firehose(created)")
	db.exec("create index if not exists firehose_host on firehose(host, sequence)")
	db.exec("create index if not exists firehose_host_created on firehose(host, created)")
	db.exec("create index if not exists firehose_did_created on firehose(did, created)")
}

// atproto_firehose_rebuild moves an update stream table made before its
// sequence was AUTOINCREMENT onto one that is, keeping its events; their
// highest number becomes the last given. Run once, by db_upgrade_18.
func atproto_firehose_rebuild(db *DB) {
	row, _ := db.row("select sql from sqlite_master where type='table' and name='firehose'")
	if row == nil || strings.Contains(strings.ToLower(row_string(row, "sql")), "autoincrement") {
		return
	}
	db.exec("drop table if exists firehose_rebuilt")
	db.exec("create table firehose_rebuilt (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null)")
	db.exec("insert into firehose_rebuilt (sequence, did, kind, body, created) select sequence, did, kind, body, created from firehose")
	db.exec("drop table firehose")
	db.exec("alter table firehose_rebuilt rename to firehose")
	db.exec("create index if not exists firehose_created on firehose(created)")
}

// atproto_endpoint is the address other services reach an account's
// repository at: the development override, else https on the account's
// domain.
func atproto_endpoint(domain string) string {
	if atproto_endpoint_override != "" {
		return strings.TrimSuffix(atproto_endpoint_override, "/")
	}
	return "https://" + strings.ToLower(domain)
}

// atproto_cut keeps the first n characters of a string.
func atproto_cut(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return strings.TrimSpace(string(runes[:n]))
}

// === Identities ===

// atproto_register records an account's identifier for requests that arrive
// with no user. The identity is the account's from now: what other accounts
// keep for it goes (plc_claim).
func atproto_register(did string, account string, user *User) {
	networks_database().exec("insert into identities (did, account, user, created) values (?, ?, ?, ?) on conflict(did) do update set account=excluded.account, user=excluded.user", did, account, user.UID, now())
	plc_claim(did, user, account)
}

// atproto_identity resolves an identifier to its user, account row and
// repository, or nil for one this server does not hold.
func atproto_identity(did string) (*User, map[string]any, *repository) {
	row, _ := networks_database().row("select account, user from identities where did=?", did)
	if row == nil {
		return nil, nil, nil
	}
	user := user_by_uid(row_string(row, "user"))
	if user == nil || user_quiet(user) {
		return nil, nil, nil
	}
	account := account_hosted_get(user, row_string(row, "account"))
	if account == nil {
		return nil, nil, nil
	}
	return user, account, repository_get(user, row_string(row, "account"))
}

// domain_owner is the user who runs a domain, through the route over its
// whole (route_root), or nil: suspended or not (user_held), for what is kept
// for the domain, never for letting someone in.
func domain_owner(name string) *User {
	r := route_root(name)
	if r == nil {
		return nil
	}
	return user_held(r.Owner)
}

// atproto_host_account finds the hosted Bluesky account whose handle is a
// host: a name under a domain, through the handle registry, or a domain a
// user runs whose account took the domain itself as its handle. An account
// restored here and not moved yet (atproto_restoring) is no host's, whatever
// name its bundle gave it; nor is a quiet user's, closing, being restored or
// suspended, whose addresses answer as no one's, as by its identifier
// (atproto_identity).
func atproto_host_account(host string) (*User, map[string]any) {
	user, row := atproto_host_holder(host)
	if user == nil || user_quiet(user) || user.Suspended {
		return nil, nil
	}
	return user, row
}

// atproto_host_holder finds the hosted Bluesky account whose handle is a host
// as atproto_host_account does, whether or not its user is quiet, suspended
// included (user_held): the host's certificate is kept while they are
// (atproto_handle_base, handle_host_answers), so that it is good when they
// return, though nothing is answered at the host meanwhile. A quiet user's
// handle host so answers a TLS handshake where a handle no one holds does
// not, which shows the handle held; that is taken for the certificate to go
// on renewing, and the handle is public in the certificate transparency logs
// anyway.
func atproto_host_holder(host string) (*User, map[string]any) {
	host = strings.ToLower(host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if owner := domain_owner(host); owner != nil {
		for _, row := range accounts_hosted(owner, "bluesky") {
			data, _ := row["data"].(map[string]any)
			if apex, _ := data["apex"].(bool); apex && data["domain"] == host && !atproto_restoring(row) {
				return owner, row
			}
		}
	}
	i := strings.IndexByte(host, '.')
	if i <= 0 {
		return nil, nil
	}
	h := handle_lookup(host[i+1:], handle_normalise(host[:i]))
	if h == nil {
		return nil, nil
	}
	holder := user_held(h.User)
	if holder == nil {
		return nil, nil
	}
	for _, row := range accounts_hosted(holder, "bluesky") {
		data, _ := row["data"].(map[string]any)
		if data["domain"] == h.Domain && data["handle"] == h.Name && !atproto_restoring(row) {
			return holder, row
		}
	}
	return nil, nil
}

// atproto_handle_base is the domain a hosted Bluesky account's handle host
// is under, which its certificate is asked under (domain_certified), or ""
// for a host that is no account's handle, or with Bluesky off.
func atproto_handle_base(host string) string {
	if !network_enabled("bluesky") {
		return ""
	}
	_, row := atproto_host_holder(host)
	if row == nil {
		return ""
	}
	domain, _ := account_data(row)["domain"].(string)
	return domain
}

// atproto_repository resolves what a request names a repository by, an
// identifier or a handle, to its user, account and repository, asked of the
// data server its account is reached at (signin_arrived): asked through
// another domain the server answers, it is nil, as for a repository this
// server does not hold, so that no one can tell from the answer which
// domains share the server.
func atproto_repository(c *gin.Context, name string) (*User, map[string]any, *repository) {
	name = strings.TrimSpace(name)
	var user *User
	var row map[string]any
	var r *repository
	if strings.HasPrefix(name, "did:") {
		user, row, r = atproto_identity(name)
	} else if user, row = atproto_host_account(name); user != nil {
		r = repository_get(user, row_string(row, "id"))
	}
	if r == nil || !signin_arrived(c, row) {
		return nil, nil, nil
	}
	return user, row, r
}

// atproto_did is a hosted account's identifier, from its data.
func atproto_did(row map[string]any) string {
	did, _ := account_data(row)["did"].(string)
	return did
}

// atproto_apex_taken says whether another of a user's accounts on a domain
// than id already took the domain itself as its handle.
func atproto_apex_taken(user *User, domain string, id string) bool {
	for _, row := range accounts_hosted(user, "bluesky") {
		data, _ := row["data"].(map[string]any)
		if apex, _ := data["apex"].(bool); apex && data["domain"] == domain && row_string(row, "id") != id {
			return true
		}
	}
	return false
}

// atproto_apex_allowed says whether a user's account id on a domain may take
// the domain itself as its handle: a domain the user runs, where no other
// account of theirs took it already.
func atproto_apex_allowed(user *User, domain string, id string) bool {
	return domain_owned(user, domain) && !atproto_apex_taken(user, domain, id)
}

// atproto_reaches checks that a handle's host reaches this server before
// Bluesky is switched on for it: the host resolves to an address the
// account's domain is reached at, which catches a missing wildcard record and
// a clashing one.
func atproto_reaches(ctx context.Context, host string, domain string) error {
	if host == domain {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	addresses, err := atproto_lookup(ctx, host)
	if err != nil || len(addresses) == 0 {
		return refuse(http.StatusConflict, "errors.host_unresolved", map[string]any{"host": host, "domain": domain})
	}
	own, err := atproto_lookup(ctx, domain)
	if err != nil || len(own) == 0 {
		return refuse(http.StatusConflict, "errors.domain_unresolved", map[string]any{"domain": domain})
	}
	own = domain_addresses(own)
	for _, a := range addresses {
		for _, b := range own {
			if a == b {
				return nil
			}
		}
	}
	return refuse(http.StatusConflict, "errors.host_elsewhere", map[string]any{"host": host, "addresses": strings.Join(addresses, ", "), "domain": domain, "own": strings.Join(own, ", ")})
}

// === Accounts ===

// atproto_account_create switches Bluesky on for a hosted account just made
// (accounts.go): checks the handle's host reaches this server, registers the
// identity, makes the repository with the account's profile in it and tells
// the relay. On a user's own domain the first account takes the domain
// itself as its handle. An error leaves the caller to undo the account.
func atproto_account_create(ctx context.Context, user *User, id string) error {
	row := account_hosted_get(user, id)
	if row == nil {
		return fmt.Errorf("no such account")
	}
	data := account_data(row)
	handle, _ := data["handle"].(string)
	domain, _ := data["domain"].(string)
	address := network_address("bluesky", handle, domain)
	apex := false
	if atproto_apex_allowed(user, domain, id) {
		apex = true
		address = domain
	}
	if err := atproto_reaches(ctx, address, domain); err != nil {
		return err
	}
	did, err := plc_create(ctx, user, id, address, atproto_endpoint(domain))
	if err != nil {
		return err
	}
	changes := map[string]any{"did": did}
	if apex {
		changes["apex"] = true
	}
	db := db_user(user, "user")
	defer db.close()
	if err := db.account_data_set(id, changes); err != nil {
		return err
	}
	db.account_set(id, map[string]any{"identifier": address})
	atproto_register(did, id, user)
	r := repository_create(user, id, did)

	// The relays are told of the account as of its other changes of
	// standing, held to its share and its host's budget; past them the
	// account is made all the same, and the hourly repair announces it once
	// the relay is found not to hold it (atproto_repair).
	if held, refused := atproto_budget_reserve(did, domain, 2, false, true); refused == nil {
		stream_append(did, domain, "#identity", map[string]any{"did": did, "handle": address})
		stream_append(did, domain, "#account", map[string]any{"did": did, "active": true})
		held()
	} else {
		info("Bluesky account %s made; the relays are told later, the budget spent for now", did)
	}
	row = account_hosted_get(user, id)
	// The record is built, asking the apps, before the repository's writer is
	// taken: an app may publish through the account meanwhile.
	record := atproto_profile_record(ctx, user, row)
	release := repository_lock(user, id)
	if r = repository_get(user, id); r == nil {
		release()
		return fmt.Errorf("account has no repository")
	}
	_, _, err = repository_write(ctx, r, "app.bsky.actor.profile", "self", record, false)
	release()
	if err != nil {
		return err
	}
	atproto_crawl_later(domain)
	return nil
}

// atproto_account_remove ends a hosted Bluesky account: the identity is
// tombstoned where the directory answers and this server still holds it - not
// once the account has moved away - the stream says the account is deleted,
// its registration here goes, and the repository goes with its blobs. An
// identity another user or account here holds (restore_taken) is theirs, and
// the account goes with its own rows alone, the directory and the stream told
// nothing. An account restored here and not moved yet (atproto_restoring) was
// never registered here, and goes with its own rows alone - unless the
// directory, read now, says its identity names this server and the account's
// rotation key already (restore_here), as a move the directory took leaves it
// when the account did not then arrive here: that one is ended as any account
// here is, on its own domain only by a tombstone following the operation of
// this server's that restore_here found last, as one another server writes
// since is not this server's to end. With the directory not to be read, its
// tombstone is owed (plc_owe), keyed to the user and the account, and sent
// only once the identity is found to be this server's (plc_owed): naming
// this server on the domain recorded as the one it moves onto, other than its
// own, with that key (restore_recorded), or with one of the operations this
// server sent to move it as its last, which on the account's own domain alone
// tells it from its old server's; with none sent there, nothing is owed. The stream is told nothing
// of it. The account is read under the identity's hold, which a move takes
// until it has made the account this server's (restore_carry), so it goes as
// the move left it. The error is a registration that could not be read, or a
// tombstone that could not be kept or owed, for the removal to be refused and
// tried again; the event is sent whatever the budget, as an identifier leaves
// this server once.
func atproto_account_remove(user *User, id string) error {
	unlock := plc_hold(user, id)
	defer unlock()
	row := account_hosted_get(user, id)
	if row == nil {
		return nil
	}
	did := atproto_did(row)
	domain, _ := account_data(row)["domain"].(string)
	ctx, cancel := context.WithTimeout(context.Background(), plc_timeout)
	defer cancel()
	if did != "" && !atproto_restoring(row) {
		if taken, err := restore_taken(user, id, did); err != nil {
			return err
		} else if taken {
			info("Bluesky identity %s of a removed account is held by another account here; left as it is", did)
			did = ""
		}
	}
	confirmed := ""
	if did != "" && atproto_restoring(row) {
		here, operation, certain := restore_here(ctx, user, row, did)
		switch {
		case !certain:
			// On the domain recorded as the one it moves onto, other than
			// its own, the identity naming it is this server's; on the
			// account's own, which its old server's identity names as well,
			// only the identity whose last operation is one this server sent
			// to move it (restore_operations), and with none sent nothing is
			// owed.
			endpoint, sent := "", restore_operations(row)
			own, _ := account_data(row)["domain"].(string)
			if recorded := restore_recorded(row); recorded != "" && recorded != own {
				endpoint = atproto_endpoint(recorded)
			} else if len(sent) == 0 {
				info("Bluesky identity %s of a restored account removed: nothing owed, no move of it sent from here", did)
				did = ""
				break
			}
			rotation, _ := restore_key(user, id)
			if err := plc_owe(user, id, did, rotation, endpoint, sent); err != nil {
				return err
			}
			info("Bluesky identity %s of a restored account removed: tombstone owed in case it names this server", did)
			did = ""
		case here == "":
			did = ""
		default:
			domain, confirmed = here, operation
		}
	}
	if did != "" {
		if err := plc_tombstone(ctx, user, id, did, atproto_endpoint(domain), confirmed); err != nil {
			return err
		}
		stream_append(did, domain, "#account", map[string]any{"did": did, "active": false, "status": "deleted"})
		networks_database().exec("delete from identities where did=? and user=? and account=?", did, user.UID, id)
	}
	repository_delete(user, id)
	return nil
}

// atproto_profile_media asks the app that describes people (the people
// service's, through profile/media) for the person's avatar and banner as
// bytes, each {data, type}, for the profile record's blobs.
func atproto_profile_media(user *User) map[string]any {
	person := ""
	if identity := user.identity(); identity != nil {
		person = identity.ID
	}
	a := app_for_function(user, "profile/media")
	if a == nil {
		return map[string]any{}
	}
	result, err := activitypub_call(user, a, "profile/media", Map{"person": person})
	if err != nil {
		debug("Profile media from %s: %v", a.id, err)
		return map[string]any{}
	}
	if media, ok := result.(map[string]any); ok {
		return media
	}
	return map[string]any{}
}

// atproto_profile_pinned is the post an account's profile pins, as the
// reference the record carries: the first of the posts the feeds service's app
// names through atproto/featured, newest pin first, that is a post in the
// account's own repository. Bluesky pins one post; nil when there is none.
func atproto_profile_pinned(user *User, id string, did string) map[string]any {
	prefix := "at://" + did + "/app.bsky.feed.post/"
	a := app_for_function(user, "atproto/featured")
	if a == nil {
		return nil
	}
	result, err := activitypub_call(user, a, "atproto/featured", app_call_on(actor_domain(user, id), Map{"account": id}))
	if err != nil {
		debug("Bluesky featured from %s: %v", a.id, err)
		return nil
	}
	for _, uri := range object_strings(result) {
		rkey, found := strings.CutPrefix(uri, prefix)
		if !found {
			continue
		}
		if c, _ := repository_record(user, id, "app.bsky.feed.post", rkey); c != "" {
			return map[string]any{"uri": uri, "cid": c}
		}
	}
	return nil
}

// atproto_profile_record builds an account's profile record from the name it
// has, the person's profile text, their avatar and banner, stored as blobs of
// the account, and the post the apps pin.
func atproto_profile_record(ctx context.Context, user *User, row map[string]any) map[string]any {
	id, _ := row["id"].(string)
	profile := activitypub_profile(user, id)
	name, _ := row["label"].(string)
	if name == "" {
		name, _ = profile["name"].(string)
	}
	if name == "" {
		if identity := user.identity(); identity != nil {
			name = identity.Name
		}
	}
	record := map[string]any{"$type": "app.bsky.actor.profile", "displayName": atproto_cut(name, 64), "createdAt": time.Unix(row_int(row, "created"), 0).UTC().Format(time.RFC3339)}
	if summary, _ := profile["summary"].(string); summary != "" {
		if text := atproto_cut(html_text(summary), 256); text != "" {
			record["description"] = text
		}
	}
	media := atproto_profile_media(user)
	for _, slot := range []string{"avatar", "banner"} {
		item, _ := media[slot].(map[string]any)
		if item == nil {
			continue
		}
		data := repository_bytes(item["data"])
		kind, _ := item["type"].(string)
		if len(data) == 0 || !strings.HasPrefix(kind, "image/") {
			continue
		}
		blob, err := repository_blob_store(user, id, data, kind)
		if err != nil {
			debug("Profile %s of %s: %v", slot, id, err)
			continue
		}
		record[slot] = repository_blob_reference(blob, kind, len(data))
	}
	if pinned := atproto_profile_pinned(user, id, atproto_did(row)); pinned != nil {
		record["pinnedPost"] = pinned
	}
	return record
}

// atproto_profile_write puts the account's profile as it stands into its
// repository: after the account is renamed, or the person's profile changes.
func atproto_profile_write(ctx context.Context, user *User, id string) error {
	row := account_hosted_get(user, id)
	if row == nil {
		return fmt.Errorf("no such account")
	}
	// Built, asking the apps, before the repository's writer is taken.
	record := atproto_profile_record(ctx, user, row)
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return fmt.Errorf("no such account")
	}
	_, _, err := repository_write(ctx, r, "app.bsky.actor.profile", "self", record, false)
	return err
}

// atproto_keys_replaced replaces an account's signing key: a new one is made
// and the identity told of it, and only once the directory has taken it is
// the key kept, a commit signed with it sent and the stream told the identity
// changed, so relays read it again. Until then the key the identity names
// goes on signing; one the directory refuses is never kept. One the directory
// was sent and may have taken, its answer lost and the identity not to be
// read again, is kept aside as the account's pending key, private half and
// all, and settled once the identity can be read (atproto_key_settle): by
// plc_resend, or by the next replacement, which settles it before naming a
// key of its own. One change of the identity is made at a time (plc_hold), so
// a second replacement does not name its key to the directory while the
// first is yet to keep its own.
func atproto_keys_replaced(ctx context.Context, user *User, id string) error {
	unlock := plc_hold(user, id)
	defer unlock()
	row := account_hosted_get(user, id)
	if row == nil || repository_get(user, id) == nil {
		return fmt.Errorf("no such account")
	}
	// Taken down, its repository could not be re-signed with the new key,
	// so the directory is not told of one.
	if atproto_down(row) {
		return atproto_takendown
	}
	if atproto_restoring(row) {
		return atproto_moving
	}
	did := atproto_did(row)
	if did == "" {
		return fmt.Errorf("account has no identity")
	}
	if err := atproto_key_settle(ctx, user, id); err != nil {
		return refuse(http.StatusBadGateway, "errors.key_not_announced", map[string]any{"reason": refusal_reason(err)})
	}
	key, err := keypair_next(user, id)
	if err != nil {
		return err
	}
	if err := plc_update(ctx, user, id, did, func(op map[string]any) {
		methods := map[string]any{}
		if last, ok := op["verificationMethods"].(map[string]any); ok {
			for name, method := range last {
				methods[name] = method
			}
		}
		methods["atproto"] = key.Public
		op["verificationMethods"] = methods
	}); err != nil {
		// An answer lost on its way back leaves the identity naming the
		// new key all the same, which is then kept as if it had come.
		last, _, unread := plc_fresh(ctx, did)
		var unsettled *plc_unsettled
		if unread != nil && errors.As(err, &unsettled) && unsettled.sent {
			if err := keypair_pending_keep(user, key); err != nil {
				warn("Bluesky identity %s: a new signing key the directory may name could not be kept: %v", did, err)
				return err
			}
			atproto_key_later(user, row)
			info("Bluesky identity %s: a new signing key may be named, the directory's answer lost; kept until it can be read: %v", did, err)
			return refuse(http.StatusBadGateway, "errors.directory_unreachable", map[string]any{"reason": refusal_reason(unread)})
		}
		if methods, _ := last["verificationMethods"].(map[string]any); unread != nil || methods["atproto"] != key.Public {
			return refuse(http.StatusBadGateway, "errors.key_not_announced", map[string]any{"reason": refusal_reason(err)})
		}
	}
	return atproto_key_announce(ctx, user, row, key)
}

// atproto_key_announce makes a signing key the identity names the account's
// own: the key is kept and the repository re-signed with it together, from
// the repository as it now stands, so no commit is signed between the two
// with the key the identity no longer names - under the account's writer,
// taken only now, so its writes do not wait out the directory - and the
// stream is told the identity changed. A key pending for the account goes
// once announced. A re-signing that fails leaves the key kept and pending
// both, and the announcing is tried again as plc_resend falls due
// (atproto_key_settle): the key is the account's either way, so this is no
// failure of the replacement. A key that cannot be kept is: it is answered as
// the error, the key kept pending where that can be done, for the resend to
// settle.
func atproto_key_announce(ctx context.Context, user *User, row map[string]any, key *keypair) error {
	id, did := row_string(row, "id"), atproto_did(row)
	release := repository_lock(user, id)
	defer release()
	if err := keypair_keep(user, key); err != nil {
		warn("Bluesky account %s: the signing key the identity names could not be kept; tried again later: %v", id, err)
		if err := keypair_pending_keep(user, key); err == nil {
			atproto_key_later(user, row)
		}
		return err
	}
	r := repository_get(user, id)
	var err error
	if r == nil {
		err = fmt.Errorf("no such repository")
	} else {
		_, err = repository_commit(ctx, r, nil)
	}
	if err != nil {
		warn("Bluesky account %s: the new signing key kept, the repository not re-signed with it; tried again later: %v", id, err)
		if err := keypair_pending_keep(user, key); err != nil {
			warn("Bluesky account %s: the new signing key not kept pending for the re-signing: %v", id, err)
			return nil
		}
		atproto_key_later(user, row)
		return nil
	}
	if err := keypair_pending_forget(user, id); err != nil {
		warn("Bluesky account %s: the pending signing key, now kept, not dropped: %v", id, err)
	}
	domain, _ := account_data(row)["domain"].(string)
	stream_append(did, domain, "#identity", map[string]any{"did": did, "handle": row_string(row, "identifier")})
	return nil
}

// atproto_key_later has plc_resend settle the account's pending key as it
// falls due (atproto_key_resend), which needs no rotation key: one that could
// not be read is no reason not to.
func atproto_key_later(user *User, row map[string]any) {
	id, did := row_string(row, "id"), atproto_did(row)
	rotation, err := keypair_read(user, id, key_rotation)
	if rotation == nil && err == nil || did == "" {
		return
	}
	public := ""
	if rotation != nil {
		public = rotation.Public
	}
	domain, _ := account_data(row)["domain"].(string)
	if err := plc_keep(user.UID, id, did, map[string]any{"type": "plc_key"}, public, atproto_endpoint(domain)); err != nil {
		warn("Bluesky identity %s: the pending keys not kept for settling later: %v", did, err)
	}
}

// atproto_key_settle settles the signing key a replacement left pending
// (atproto_keys_replaced) once the identity can be read: a pending key the
// identity names is made the account's own (atproto_key_announce), as if the
// directory's answer had come - or announced again, kept already, where the
// re-signing failed before - and one it does not name is dropped, as is one
// of an account gone or an identity the directory no longer has. A recovery
// key held unconfirmed (atproto_recovery_added) is settled from the same
// read: kept in place of the one before it where the identity lists it, and
// dropped where it does not, the one before it staying. A signing key the
// identity names is not made the account's while the account is taken down,
// whose repository could not be re-signed - a recovery key, which needs no
// re-signing, is settled all the same - and nothing is settled on an account
// restored here and not moved yet, whose identity is the old server's
// (restore_carry settles it once moved). Nil once the identity has been read,
// or with nothing pending; the error is a directory or a key not to be read
// now, a key's write that failed, or an account not to be settled yet, what
// waits kept for the next try.
// The caller holds plc_hold.
func atproto_key_settle(ctx context.Context, user *User, id string) error {
	pending, err := keypair_read(user, id, key_pending)
	if err != nil {
		return err
	}
	unconfirmed, err := keypair_read(user, id, key_unconfirmed)
	if err != nil {
		return err
	}
	if pending == nil && unconfirmed == nil {
		return nil
	}
	// Both dropped, the first write that fails answered: what it left waits
	// for the next try.
	forget := func() error {
		return errors.Join(keypair_pending_forget(user, id), keypair_unconfirmed_forget(user, id))
	}
	row := account_hosted_get(user, id)
	did := atproto_did(row)
	if row == nil || did == "" {
		return forget()
	}
	if atproto_restoring(row) {
		return atproto_moving
	}
	last, _, _, status, err := plc_read(ctx, did)
	if err != nil {
		if !plc_absent(status) {
			return err
		}
		return forget()
	}
	if unconfirmed != nil {
		if slices.Contains(object_strings(last["rotationKeys"]), unconfirmed.Public) {
			info("Bluesky identity %s: the unconfirmed recovery key is listed, and is kept", did)
			if err := keypair_recovery_keep(user, id, unconfirmed.Public); err != nil {
				return err
			}
		} else {
			info("Bluesky identity %s: the unconfirmed recovery key is not listed, and is dropped", did)
		}
		if err := keypair_unconfirmed_forget(user, id); err != nil {
			return err
		}
	}
	if pending == nil {
		return nil
	}
	if methods, _ := last["verificationMethods"].(map[string]any); methods["atproto"] != pending.Public {
		info("Bluesky identity %s: the pending signing key was not taken, and is dropped", did)
		return keypair_pending_forget(user, id)
	}
	// Taken down, the repository could not be re-signed with it: the key
	// waits until the account is restored.
	if atproto_down(row) {
		return atproto_takendown
	}
	key := *pending
	key.Kind = key_signing
	info("Bluesky identity %s: the pending signing key is named, and is the account's", did)
	return atproto_key_announce(ctx, user, row, &key)
}

// atproto_key_resend settles a pending signing key or unconfirmed recovery
// key (atproto_key_settle) as plc_resend tries it again. True once nothing is
// pending - settled and announced, or dropped - or the user is gone; false is
// a directory or a key to read, a repository to re-sign, or an account taken
// down or still moving here, or whose user is suspended, to try again later.
func atproto_key_resend(ctx context.Context, op map[string]any) bool {
	uid, _ := op["user"].(string)
	id, _ := op["account"].(string)
	user := user_by_uid(uid)
	if user == nil {
		return uid == "" || user_absent(uid)
	}
	unlock := plc_hold(user, id)
	defer unlock()
	if err := atproto_key_settle(ctx, user, id); err != nil {
		debug("Bluesky account %s: the pending keys not settled: %v", id, err)
	}
	pending, err := keypair_read(user, id, key_pending)
	unconfirmed, failed := keypair_read(user, id, key_unconfirmed)
	return err == nil && failed == nil && pending == nil && unconfirmed == nil
}

// atproto_recovery_added puts the recovery key the user has just made among
// the identity's rotation keys in place of the one core kept, where that one
// stood, or else just above the server's own; every other key the identity
// lists stays as it is. Once the identity lists it the key is kept, in the
// same change of the identity (plc_hold); an answer lost on its way back
// leaves the identity listing it all the same, and it is kept as if the
// answer had come. True once the identity is known to list it; false with no
// error for an operation the directory was sent and may have taken, whose
// answer was lost and which could not be read again: the user is given the
// key all the same, since the identity may now list it, and core holds its
// public half unconfirmed beside the key kept before it, which stays until
// the identity can be read to say which it lists (atproto_key_settle). One
// held unconfirmed from before is settled first, so the key this change
// replaces is the one the identity lists.
func atproto_recovery_added(ctx context.Context, user *User, id string, recovery string) (bool, error) {
	unlock := plc_hold(user, id)
	defer unlock()
	row := account_hosted_get(user, id)
	did := atproto_did(row)
	if row == nil || did == "" {
		return false, fmt.Errorf("account has no identity")
	}
	if atproto_restoring(row) {
		return false, atproto_moving
	}
	rotation := keypair_get(user, id, key_rotation)
	if rotation == nil {
		return false, fmt.Errorf("account has no rotation key")
	}
	if err := atproto_key_settle(ctx, user, id); err != nil && !errors.Is(err, atproto_takendown) {
		return false, err
	}
	// One not read is not one never made: the new key would join it on the
	// identity rather than replace it.
	kept := ""
	held, err := keypair_read(user, id, key_recovery)
	if err != nil {
		return false, err
	}
	if held != nil {
		kept = held.Public
	}
	err = plc_update(ctx, user, id, did, func(op map[string]any) {
		op["rotationKeys"] = plc_recovery(object_strings(op["rotationKeys"]), kept, recovery, rotation.Public)
	})
	if err != nil {
		last, _, unread := plc_fresh(ctx, did)
		if unread != nil {
			var unsettled *plc_unsettled
			if errors.As(err, &unsettled) && unsettled.sent {
				info("Bluesky identity %s: a new recovery key may be listed, the directory's answer lost: %v", did, err)
				if err := keypair_unconfirmed_keep(user, id, recovery); err != nil {
					return false, err
				}
				atproto_key_later(user, row)
				return false, nil
			}
			return false, err
		}
		if !slices.Contains(object_strings(last["rotationKeys"]), recovery) {
			return false, err
		}
	}
	if err := keypair_recovery_keep(user, id, recovery); err != nil {
		return false, err
	}
	if err := keypair_unconfirmed_forget(user, id); err != nil {
		warn("Bluesky identity %s: the recovery key kept, its unconfirmed copy not dropped: %v", did, err)
	}
	return true, nil
}

// atproto_notified is when a commit on each domain last asked the relays to
// crawl it: at most every atproto_notify_interval, as Bluesky's own data
// server asks. A relay that gave the server up as offline - after a restart
// it did not wait out - follows it again only when asked, so without this a
// server's posts would stop reaching the network for good; the first commit
// after a start always asks.
var atproto_notified = map[string]time.Time{}
var atproto_notified_lock sync.Mutex

const atproto_notify_interval = 20 * time.Minute

// atproto_notify asks the relays to crawl a domain when it is due.
func atproto_notify(domain string) {
	if domain == "" {
		return
	}
	atproto_notified_lock.Lock()
	last, found := atproto_notified[domain]
	due := !found || time.Since(last) >= atproto_notify_interval
	if due {
		atproto_notified[domain] = time.Now()
	}
	atproto_notified_lock.Unlock()
	if due {
		atproto_crawl_later(domain)
	}
}

// atproto_crawls counts the crawl requests under way away from what asked for
// them, so a test can let those it started finish before its relay and its
// data go.
var atproto_crawls sync.WaitGroup

// atproto_crawl_later asks the relay to read a domain's repositories without
// waiting for the answer.
func atproto_crawl_later(domain string) {
	atproto_crawls.Go(func() { atproto_crawl(domain) })
}

// atproto_crawl asks the relay to read this server's repositories, once an
// account is made on a domain and as commits are made (atproto_notify). Best effort: a relay that already knows the
// host, or refuses, costs nothing but a line in the log.
func atproto_crawl(domain string) {
	host := atproto_host(domain)
	if host == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), plc_timeout)
	defer cancel()
	body := strings.NewReader(json_encode(map[string]any{"hostname": host}))
	request, err := http.NewRequestWithContext(ctx, "POST", strings.TrimSuffix(bluesky_relay, "/")+"/xrpc/com.atproto.sync.requestCrawl", body)
	if err != nil {
		return
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := network_request(ctx, nil, "", request, 0)
	if err != nil {
		debug("Relay %s: crawl of %s not requested: %v", bluesky_relay, host, err)
		return
	}
	defer response.Body.Close()
	answer, _ := read_limited(response.Body, 4096)
	debug("Relay %s: crawl of %s requested: %d %s", bluesky_relay, host, response.StatusCode, strings.TrimSpace(string(answer)))
}

// atproto_host is the host name a relay knows a domain's repositories by, or
// empty.
func atproto_host(domain string) string {
	endpoint, err := url.Parse(atproto_endpoint(domain))
	if err != nil {
		return ""
	}
	return endpoint.Host
}

// atproto_crawl_all asks the relay to read every host this server keeps
// Bluesky repositories on: each domain an account is on. At startup and when
// the owner switches Bluesky on; a domain's first account asks for its own
// crawl as it is made.
func atproto_crawl_all() {
	if !network_enabled("bluesky") {
		return
	}
	domains := map[string]bool{}
	for _, a := range atproto_active() {
		domains[a.domain] = true
	}
	for domain := range domains {
		atproto_crawl(domain)
	}
}

// atproto_held is a hosted Bluesky account whose repository this server
// serves as active.
type atproto_held struct {
	did        string
	domain     string
	identifier string
	r          *repository
}

// atproto_active lists the hosted Bluesky accounts that are active, with a
// commit made: the ones a relay should hold.
func atproto_active() []atproto_held {
	rows, _ := networks_database().rows("select did from identities")
	var out []atproto_held
	for _, row := range rows {
		did := row_string(row, "did")
		_, account, r := atproto_identity(did)
		if account == nil || r == nil || r.head == "" || atproto_status(account) != "" {
			continue
		}
		domain, _ := account_data(account)["domain"].(string)
		out = append(out, atproto_held{did: did, domain: domain, identifier: row_string(account, "identifier"), r: r})
	}
	return out
}

// atproto_repair announces again each active account the relay does not hold.
// Its first events went out before the relay was listening - a crawl is asked
// for only once an account is made - or while the relay was away, and nothing
// after them told it. Asked host by host, so a host whose every account the
// relay holds costs one request; on a host it is short of, each account is
// asked after, and the host is asked to be crawled. The announcement goes out
// only while a relay is listening, since one connecting later starts after it,
// and within the relay's budget (atproto_announce); the next pass announces
// the rest.
func atproto_repair(ctx context.Context) {
	atproto_repair_for(ctx, nil)
}

// atproto_repair_for repairs the accounts reached at the hosts given
// (signin_reached), or every account for none.
func atproto_repair_for(ctx context.Context, only map[string]bool) {
	if !network_enabled("bluesky") {
		return
	}
	hosts := map[string][]atproto_held{}
	for _, a := range atproto_active() {
		if only != nil && !only[signin_reached("bluesky", a.domain)] {
			continue
		}
		host := atproto_host(a.domain)
		hosts[host] = append(hosts[host], a)
	}
	for host, accounts := range hosts {
		if atproto_relay_count(ctx, host) >= len(accounts) {
			continue
		}
		atproto_crawl(accounts[0].domain)
		// Announced only to a relay listening where they are sent.
		if !stream_listened(signin_reached("bluesky", accounts[0].domain)) {
			continue
		}
		for _, a := range accounts {
			if held, known := atproto_relay_holds(ctx, a.did); known && !held && atproto_announce(a) {
				// The host's budget spent: the rest of its accounts wait for
				// the next repair, the relay asked nothing more of them
				// meanwhile; the other hosts' go on.
				break
			}
		}
	}
}

// atproto_repair_delay is how long after a relay subscribes from the present
// the accounts it may have missed are looked for: time for it to settle in.
var atproto_repair_delay = time.Minute

var atproto_repair_timer *time.Timer
var atproto_repair_lock sync.Mutex

// atproto_repair_hosts are the hosts relays subscribed through from the
// present since the last repair the timer ran.
var atproto_repair_hosts = map[string]bool{}

// atproto_repair_soon looks for the missed accounts reached at a host a relay
// subscribed through shortly, once however many relays subscribe meanwhile.
// Those of the other hosts are left for the hourly repair: announced because
// a relay subscribed through another host, they would show a subscriber of
// their own host that the two share the server.
func atproto_repair_soon(host string) {
	atproto_repair_lock.Lock()
	defer atproto_repair_lock.Unlock()
	if host == "" {
		return
	}
	atproto_repair_hosts[host] = true
	if atproto_repair_timer != nil {
		return
	}
	atproto_repair_timer = time.AfterFunc(atproto_repair_delay, func() {
		atproto_repair_lock.Lock()
		atproto_repair_timer = nil
		only := atproto_repair_hosts
		atproto_repair_hosts = map[string]bool{}
		atproto_repair_lock.Unlock()
		guard("Bluesky relay repair", nil, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			atproto_repair_for(ctx, only)
		})
	})
}

// atproto_announce puts an account on the stream again as it stands: its
// identity, that it is active, and its latest commit as a #sync, from which a
// relay that lacks it reads its repository. Under the repository's writer,
// from the account as it stands then, so one taken down or deactivated since
// it was listed is not announced as active after the event that told so. The
// events are held to four fifths of the relay's budget and to the account's
// share: past them the account waits for the next repair, hourly or as a
// relay subscribes, which asks after it again. True is the budget of the
// account's host spent, when the repair stops for this round at that host.
func atproto_announce(a atproto_held) bool {
	release := repository_lock(a.r.user, a.r.account)
	defer release()
	if row := account_hosted_get(a.r.user, a.r.account); row == nil || atproto_status(row) != "" {
		return false
	}
	// Reserved as a sourced write is, four fifths of the host's budget, so
	// repairing leaves the rest to people's own writes; before the
	// repository is read, which a refusal spares.
	held, refused := atproto_budget_reserve(a.did, a.domain, 3, true, true)
	if refused != nil {
		debug("Bluesky account %s not announced yet: the relay's budget is spent for now", a.did)
		return refused.server
	}
	defer held()
	blocks, rev, err := repository_head(context.Background(), a.r.user, a.r.account)
	if err != nil {
		debug("Bluesky account %s not announced: %v", a.did, err)
		return false
	}
	stream_append(a.did, a.domain, "#identity", map[string]any{"did": a.did, "handle": a.identifier})
	stream_append(a.did, a.domain, "#account", map[string]any{"did": a.did, "active": true})
	stream_append(a.did, a.domain, "#sync", map[string]any{"did": a.did, "blocks": atdata.Bytes(blocks), "rev": rev})
	info("Bluesky account %s announced again: the relay did not hold it", a.did)
	return false
}

// atproto_relay_get asks the relay one of its sync methods, answering the
// status and the decoded answer.
func atproto_relay_get(ctx context.Context, method string, query url.Values) (int, map[string]any, error) {
	request, err := http.NewRequestWithContext(ctx, "GET", strings.TrimSuffix(bluesky_relay, "/")+"/xrpc/"+method+"?"+query.Encode(), nil)
	if err != nil {
		return 0, nil, err
	}
	response, err := network_request(ctx, nil, "", request, 0)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	data, _ := read_limited(response.Body, 65536)
	var answer map[string]any
	json.Unmarshal(data, &answer)
	return response.StatusCode, answer, nil
}

// atproto_relay_count is how many of a host's accounts the relay holds, or -1
// when it does not say.
func atproto_relay_count(ctx context.Context, host string) int {
	status, answer, err := atproto_relay_get(ctx, "com.atproto.sync.getHostStatus", url.Values{"hostname": {host}})
	if err != nil || status != http.StatusOK {
		return -1
	}
	count, ok := answer["accountCount"].(float64)
	if !ok {
		return -1
	}
	return int(count)
}

// atproto_relay_holds says whether the relay holds an account, and whether it
// said either way.
func atproto_relay_holds(ctx context.Context, did string) (bool, bool) {
	status, answer, err := atproto_relay_get(ctx, "com.atproto.sync.getRepoStatus", url.Values{"did": {did}})
	switch {
	case err != nil:
		return false, false
	case status == http.StatusOK:
		return true, true
	case answer["error"] == "RepoNotFound":
		return false, true
	}
	return false, false
}

// === Publishing ===

// request_remembered answers what an account's request under a key was
// answered with, if it was made: a post is made once however often an app
// asks with the same key. Kept a day in the user's networks.db.
func request_remembered(user *User, account string, key string) map[string]any {
	if key == "" {
		return nil
	}
	row, _ := db_user_brief(user, "networks").row("select result from requests where account=? and key=?", account, key)
	if row == nil {
		return nil
	}
	var result map[string]any
	json.Unmarshal([]byte(row_string(row, "result")), &result)
	return result
}

// request_remember keeps a key's answer for a day, and drops the day-old
// ones.
func request_remember(user *User, account string, key string, result map[string]any) {
	if key == "" {
		return
	}
	db := db_user(user, "networks")
	defer db.close()
	db.exec("delete from requests where created<?", now()-86400)
	db.exec("insert or replace into requests (account, key, result, created) values (?, ?, ?, ?)", account, key, json_encode(result), now())
}

// request_forget drops the answers that named an object the account has since
// deleted: a key makes one object while it lasts, so asking again once it is
// gone makes it anew - a like taken back and given again, a feed published
// again.
func request_forget(user *User, account string, object string) {
	db := db_user(user, "networks")
	defer db.close()
	rows, _ := db.rows("select key, result from requests where account=?", account)
	for _, row := range rows {
		var result map[string]any
		json.Unmarshal([]byte(row_string(row, "result")), &result)
		if id, _ := result["id"].(string); id == object {
			db.exec("delete from requests where account=? and key=?", account, row_string(row, "key"))
		}
	}
}

// atproto_result shapes what a record write answers for an app: the record's
// URI as its id, its page on Bluesky for a post, its content id, and whether
// the commit went out or waits for the budget.
func atproto_result(did string, collection string, rkey string, c string, committed bool) map[string]any {
	uri := "at://" + did + "/" + collection + "/" + rkey
	result := bluesky_result(map[string]any{"uri": uri, "cid": c}, did)
	result["data"] = map[string]any{"uri": uri, "cid": c, "committed": committed}
	return result
}

// atproto_create writes a record to a hosted account's repository: the object
// is the record, with $type naming its collection (app.bsky.feed.post when
// absent) and createdAt filled in; sourced says the write may wait for the
// budget. Once per key: the key is looked for and kept under the repository's
// writer, so two asking at once make one record.
func atproto_create(ctx context.Context, user *User, row map[string]any, object map[string]any, key string, sourced bool) (map[string]any, error) {
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	if result := request_remembered(user, id, key); result != nil {
		return result, nil
	}
	if err := atproto_stopped(row); err != nil {
		return nil, err
	}
	r := repository_get(user, id)
	if r == nil {
		return nil, fmt.Errorf("account has no repository")
	}
	collection, _ := object["$type"].(string)
	if collection == "" {
		collection = "app.bsky.feed.post"
		object["$type"] = collection
	}
	if _, err := syntax.ParseNSID(collection); err != nil {
		return nil, fmt.Errorf("invalid collection %q", collection)
	}
	if _, set := object["createdAt"]; !set {
		object["createdAt"] = time.Now().UTC().Format(time.RFC3339Nano)
	}
	// A generator record names this server as the service, at the host the
	// account is reached at, unless the app names another.
	if collection == "app.bsky.feed.generator" {
		if did, _ := object["did"].(string); did == "" {
			domain, _ := account_data(row)["domain"].(string)
			object["did"] = atproto_generator_did(domain)
		}
	}
	rkey := repository_clock.Next().String()
	c, committed, err := repository_write(ctx, r, collection, rkey, object, sourced)
	if err != nil {
		return nil, err
	}
	result := atproto_result(r.did, collection, rkey, c, committed)
	request_remember(user, id, key, result)
	return result, nil
}

// atproto_record_of reads an at:// URI naming a record of the account.
func atproto_record_of(r *repository, uri string) (string, string, error) {
	did, collection, rkey, err := bluesky_uri(uri)
	if err != nil {
		return "", "", err
	}
	if did != r.did {
		return "", "", fmt.Errorf("the record is not the account's")
	}
	return collection, rkey, nil
}

// atproto_update writes a new version of a record the account holds.
func atproto_update(ctx context.Context, user *User, row map[string]any, uri string, object map[string]any) (map[string]any, error) {
	if err := atproto_stopped(row); err != nil {
		return nil, err
	}
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return nil, fmt.Errorf("account has no repository")
	}
	collection, rkey, err := atproto_record_of(r, uri)
	if err != nil {
		return nil, err
	}
	if _, set := object["$type"]; !set {
		object["$type"] = collection
	}
	if _, set := object["createdAt"]; !set {
		_, current := repository_record(user, id, collection, rkey)
		object["createdAt"] = atproto_created(current)
	}
	c, committed, err := repository_write(ctx, r, collection, rkey, object, false)
	if err != nil {
		return nil, err
	}
	return atproto_result(r.did, collection, rkey, c, committed), nil
}

// atproto_created is the creation time a new version of a record keeps: the
// current version's, else now. Bluesky requires one of a post, and its view
// passes over a version without it, so an edit would never show.
func atproto_created(current map[string]any) any {
	if created, _ := current["createdAt"].(string); created != "" {
		return created
	}
	return time.Now().UTC().Format(time.RFC3339Nano)
}

// atproto_delete deletes a record the account holds.
func atproto_delete(ctx context.Context, user *User, row map[string]any, uri string) error {
	if err := atproto_stopped(row); err != nil {
		return err
	}
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return fmt.Errorf("account has no repository")
	}
	collection, rkey, err := atproto_record_of(r, uri)
	if err != nil {
		return err
	}
	if _, err := repository_remove(ctx, r, collection, rkey, false); err != nil {
		return err
	}
	request_forget(user, id, "at://"+r.did+"/"+collection+"/"+rkey)
	return nil
}

// atproto_upload stores a blob for a hosted account and answers the
// reference a record names it by, as the linked account's upload does.
func atproto_upload(user *User, row map[string]any, data []byte, kind string) (map[string]any, error) {
	id, _ := row["id"].(string)
	did := atproto_did(row)
	if did == "" {
		return nil, fmt.Errorf("account has no identity")
	}
	blob, err := repository_blob_store(user, id, data, kind)
	if err != nil {
		return nil, err
	}
	domain, _ := account_data(row)["domain"].(string)
	return map[string]any{"id": blob, "url": bluesky_blob(atproto_endpoint(domain), did, blob), "data": repository_blob_reference(blob, kind, len(data))}, nil
}

// === The update stream ===
//
// Every event this server sends - a commit, an identity or account change -
// is a row of the stream in networks.db with the server-wide sequence number
// relays resume from, kept for stream_age, and the host its account is
// reached at, the one host it is sent through. A frame is the event's header
// and body as DAG-CBOR, one after the other, sent as one binary message.

var stream_lock sync.Mutex

// stream_subscribers holds each subscription's wakeups and the host it
// subscribed through.
var stream_subscribers = map[chan struct{}]string{}

// stream_subscribers_maximum bounds the subscriptions to the stream held at
// once, stream_address_maximum those of one address (an IPv6 one by its /64,
// rate_limit_client_key) and stream_site_maximum those of one IPv6 /48
// (rate_limit_site). subscribeRepos asks for no account, and each subscription
// is a socket, a reader and a writer polling the stream for as long as its
// subscriber holds it, given back by the in-flight count once accepted. A
// relay holds one a host it crawls, so 256 leaves every relay of the network
// room on each host served, four an address leaves a relay room to reconnect
// while its last connection is not yet seen closed, and sixteen a /48 holds
// one holder of 65,536 /64s to four addresses' worth. Once every place is
// held a newcomer takes one from the class holding the most (stream_admit),
// so clients holding many addresses or /48s displace one another, not the
// relays holding one place each.
const (
	stream_subscribers_maximum = 256
	stream_address_maximum     = 4
	stream_site_maximum        = 16
)

// stream_place is one admitted subscription: the classes it is counted in
// (its address, and its /48 for IPv6), the order it was admitted in, and how
// to end it when a newcomer takes its place.
type stream_place struct {
	classes []string
	order   int64
	end     func()
}

// stream_admitted counts the subscriptions admitted (stream_admit),
// stream_holders those of each address and each /48, stream_places the places
// held and stream_order the next place's order; under stream_lock.
var (
	stream_admitted int
	stream_holders  = map[string]int{}
	stream_places   = map[*stream_place]bool{}
	stream_order    int64
)

// stream_admit takes a place for a subscription from an address and the /48
// it lies in ("" for IPv4), under the bounds above, before the socket is
// accepted, so a refusal is an HTTP status. With every place held, it takes
// the oldest place of the class holding the most, whose end is called, but
// only from a class holding at least two more than the newcomer's own: a
// relay holding one place is never displaced, and whoever holds many
// addresses displaces only their own. Answers the place's release, run once
// however often it is called and nothing once displaced, or false when there
// is no place.
func stream_admit(address string, site string, end func()) (func(), bool) {
	stream_lock.Lock()
	defer stream_lock.Unlock()
	if stream_holders[address] >= stream_address_maximum || (site != "" && stream_holders[site] >= stream_site_maximum) {
		return nil, false
	}
	// A /48's text ends /48 and a /64's /64, and an IPv4 address carries no
	// length, so an address and a site never share a count.
	classes := []string{address}
	if site != "" {
		classes = append(classes, site)
	}
	if stream_admitted >= stream_subscribers_maximum {
		held := 0
		for _, class := range classes {
			held = max(held, stream_holders[class])
		}
		victim := stream_displaced(held)
		if victim == nil {
			return nil, false
		}
		stream_vacate(victim)
		victim.end()
	}
	stream_order++
	place := &stream_place{classes: classes, order: stream_order, end: end}
	stream_places[place] = true
	stream_admitted++
	for _, class := range classes {
		stream_holders[class]++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			stream_lock.Lock()
			defer stream_lock.Unlock()
			if stream_places[place] {
				stream_vacate(place)
			}
		})
	}, true
}

// stream_displaced is the place a newcomer whose classes hold at most held
// places takes once every place is held: the oldest of the class holding the
// most, ties going to the least class, or nil when that class holds fewer
// than held+2. A /48 is a class only once it holds more than one address
// may, acting as many addresses: relays at one hosting provider share a /48
// while each holds one place. The oldest place of a class is a relay's stale
// connection before its live one. Under stream_lock.
func stream_displaced(held int) *stream_place {
	largest, chosen := 0, ""
	for class, count := range stream_holders {
		if strings.HasSuffix(class, "/48") && count <= stream_address_maximum {
			continue
		}
		if count > largest || (count == largest && class < chosen) {
			largest, chosen = count, class
		}
	}
	if largest < held+2 {
		return nil
	}
	var victim *stream_place
	for place := range stream_places {
		if slices.Contains(place.classes, chosen) && (victim == nil || place.order < victim.order) {
			victim = place
		}
	}
	return victim
}

// stream_vacate gives a place back to the counts. Under stream_lock.
func stream_vacate(place *stream_place) {
	delete(stream_places, place)
	stream_admitted--
	for _, class := range place.classes {
		if stream_holders[class]--; stream_holders[class] <= 0 {
			delete(stream_holders, class)
		}
	}
}

// stream_frame encodes an event for the wire.
func stream_frame(kind string, body map[string]any) ([]byte, error) {
	header, err := atdata.MarshalCBOR(map[string]any{"op": int64(1), "t": kind})
	if err != nil {
		return nil, err
	}
	encoded, err := atdata.MarshalCBOR(body)
	if err != nil {
		return nil, err
	}
	return append(header, encoded...), nil
}

// stream_error encodes an error frame, which ends a subscription.
func stream_error(name string, message string) []byte {
	header, _ := atdata.MarshalCBOR(map[string]any{"op": int64(-1)})
	body, _ := atdata.MarshalCBOR(map[string]any{"error": name, "message": message})
	return append(header, body...)
}

// stream_append gives an event of an account on a domain the next sequence
// number, keeps its frame with the host the account is reached at
// (signin_reached), and wakes the subscribers. The host is the account's as
// the event is made, so an account that leaves this server, whose
// registration goes with it, is still told of through the host it was
// reached at. Answers the sequence, or zero for an event that could not be
// kept, which is reported: a relay finds the gap and reads the repository
// afresh.
func stream_append(did string, domain string, kind string, body map[string]any) int64 {
	stream_lock.Lock()
	defer stream_lock.Unlock()
	db := networks_database()
	// The frame carries its number, so it is chosen here: after the last
	// given, which the table keeps even when it holds no events, and never
	// below the time in milliseconds, so a server restored from an older
	// backup goes on past every number it gave before instead of giving them
	// again, which a relay holding a cursor past them would never read; the
	// relay then finds each repository's commits no longer follow on from
	// the one it holds, and reads the repository afresh. An event in the
	// millisecond the last was numbered waits for the next, so a number is
	// the time it was kept and says nothing of the events of other hosts
	// before it: numbered one past the last, an account's event told in the
	// moment after a burst of another host's events showed that burst to a
	// relay subscribed through each host (atproto_subscribe). A clock behind
	// the last number, set back or restored past, is not waited for.
	last := stream_last()
	if last == stream_clock() {
		stream_sleep(time.Millisecond)
	}
	sequence := max(last+1, stream_clock())
	body["seq"] = sequence
	// The time it is kept, as its number is: one the caller read before the
	// wait would show the wait, and the other hosts' events it was for.
	body["time"] = time.Now().UTC().Format(time.RFC3339Nano)
	frame, err := stream_frame(kind, body)
	if err != nil {
		warn("Stream event %s not encoded: %v", kind, err)
		return 0
	}
	if err := db.exec_e("insert into firehose (sequence, did, kind, body, created, host) values (?, ?, ?, ?, ?, ?)", sequence, did, kind, frame, now(), signin_reached("bluesky", domain)); err != nil {
		warn("Stream event %s not kept: %v", kind, err)
		return 0
	}
	for ch := range stream_subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return sequence
}

// stream_clock is the floor stream_append numbers events from: the time in
// milliseconds. A variable so tests set the time.
var stream_clock = func() int64 { return time.Now().UnixMilli() }

// stream_sleep waits for stream_append's next millisecond. A variable so tests
// move their clock on.
var stream_sleep = time.Sleep

// stream_last is the sequence of the last event given, of any host, zero
// before any. The table keeps it once every event has aged out of the stream,
// as on a server quiet for longer than stream_age, so the next event is still
// numbered past it. Never told to a subscriber, which would learn from it of
// other hosts' events (atproto_subscribe).
func stream_last() int64 {
	row, _ := networks_database().row("select max(coalesce((select max(sequence) from firehose), 0), coalesce((select seq from sqlite_sequence where name='firehose'), 0)) as last")
	return row_int(row, "last")
}

// stream_host_last is the sequence of the last event kept of the accounts
// reached at a host, zero before any or once they have aged out.
func stream_host_last(host string) int64 {
	row, _ := networks_database().row("select coalesce(max(sequence), 0) as last from firehose where host=?", host)
	return row_int(row, "last")
}

// stream_after reads up to limit frames after a sequence of the accounts
// reached at a host, in order; none for no host, which no account is reached
// at.
func stream_after(host string, sequence int64, limit int) []map[string]any {
	if host == "" {
		return nil
	}
	rows, _ := networks_database().rows("select sequence, body from firehose where host=? and sequence>? order by sequence limit ?", host, sequence, limit)
	return rows
}

// stream_subscribe registers a subscription through a host for wakeups on
// new events.
func stream_subscribe(host string) chan struct{} {
	ch := make(chan struct{}, 1)
	stream_lock.Lock()
	stream_subscribers[ch] = host
	stream_lock.Unlock()
	return ch
}

// stream_unsubscribe ends the wakeups.
func stream_unsubscribe(ch chan struct{}) {
	stream_lock.Lock()
	delete(stream_subscribers, ch)
	stream_lock.Unlock()
}

// stream_listened says whether a relay is subscribed now through a host,
// which alone is sent the events of the accounts reached there.
func stream_listened(host string) bool {
	stream_lock.Lock()
	defer stream_lock.Unlock()
	for _, through := range stream_subscribers {
		if host != "" && through == host {
			return true
		}
	}
	return false
}

// stream_cleanup drops events past the replay window, but for the last of
// each host, which stream_host_last reads: a relay resuming from it through a
// host quiet for longer is not told its cursor is ahead of the stream.
func stream_cleanup() {
	networks_database().exec_bg("stream cleanup", "delete from firehose where created<? and sequence not in (select max(sequence) from firehose group by host)", now()-stream_age)
}

// atproto_subscribed, where set, runs once a subscription's handshake is
// answered: a test commits there, in the window a subscriber from the present
// must still be sent.
var atproto_subscribed func()

// atproto_subscribe serves com.atproto.sync.subscribeRepos: the frames after
// the cursor given, else from now, then each new one as it happens. A cursor
// ahead of the stream is answered with an error frame, as the protocol says.
// A subscriber is sent only the events of the accounts reached at the host it
// subscribed through (signin_here), as a relay crawling a data server's host
// expects, so that no one learns from the stream which domains share the
// server; the numbers are the server's, and run on past those sent.
func atproto_subscribe(c *gin.Context) {
	host := url_host(activitypub_host(c))
	cursor := int64(-1)
	if text := c.Query("cursor"); text != "" {
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil || value < 0 {
			atproto_error(c, http.StatusBadRequest, "InvalidRequest")
			return
		}
		cursor = value
	}
	// The present is fixed before the handshake is answered: once it is, the
	// subscriber can act, and a commit made then would fall before a present
	// read after it and never be sent.
	last := stream_last()
	// A cursor is ahead of the stream past the last event told through this
	// host and past the time, which the numbers follow (stream_append). The
	// last of every host would tell a subscriber, sending the number of an
	// event of another host as its cursor, whether that host shares the
	// server.
	ahead := max(stream_host_last(host), stream_clock())
	// A newcomer taking this place ends the subscription through its context.
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	release, admitted := stream_admit(rate_limit_client_key(c), rate_limit_site(c.RemoteIP()), cancel)
	if !admitted {
		atproto_error(c, http.StatusTooManyRequests, "RateLimitExceeded")
		return
	}
	defer release()
	ws, err := websocket.Accept(c.Writer, c.Request, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	rate_limit_flight_leave(c)
	defer ws.Close(websocket.StatusNormalClosure, "")
	if atproto_subscribed != nil {
		atproto_subscribed()
	}
	if cursor > ahead {
		ws.Write(ctx, websocket.MessageBinary, stream_error("FutureCursor", "the cursor is ahead of the stream"))
		return
	}
	position := last
	if cursor >= 0 {
		position = cursor
	}
	wake := stream_subscribe(host)
	defer stream_unsubscribe(wake)
	// A relay starting from the present has missed whatever went before: an
	// account made before it was listening is looked for once it settles.
	if cursor < 0 {
		atproto_repair_soon(host)
	}
	// A relay sends nothing; reading tells when it has gone.
	go func() {
		for {
			if _, _, err := ws.Read(ctx); err != nil {
				cancel()
				return
			}
		}
	}()
	keepalive := time.NewTicker(30 * time.Second)
	defer keepalive.Stop()
	for {
		// A subscription open when the owner switches Bluesky off ends by the
		// next keepalive at the latest.
		if !network_enabled("bluesky") {
			return
		}
		rows := stream_after(host, position, 100)
		for _, row := range rows {
			// The switch is read again before each frame, after the rows were:
			// an event kept after Bluesky was switched off, read on a pass that
			// began before, would otherwise go out.
			if !network_enabled("bluesky") {
				return
			}
			if err := ws.Write(ctx, websocket.MessageBinary, repository_bytes(row["body"])); err != nil {
				return
			}
			position = row_int(row, "sequence")
		}
		if len(rows) == 100 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-keepalive.C:
			if err := ws.Ping(ctx); err != nil {
				return
			}
		}
	}
}

// === Routing ===

// atproto_error answers an XRPC error: the protocol's own name for it, which
// clients read, not a sentence for a person.
func atproto_error(c *gin.Context, status int, name string) {
	c.JSON(status, map[string]any{"error": name}) // i18n-ok: XRPC error names are protocol tokens, not text for people
}

// atproto_route dispatches one request on the engine's paths.
func atproto_route(c *gin.Context) bool {
	path, method := c.Request.URL.Path, c.Request.Method
	c.Header("Access-Control-Allow-Origin", "*")
	if method == "OPTIONS" {
		c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Accept, Accept-Language, Content-Type, Authorization, DPoP, Atproto-Proxy, Atproto-Accept-Labelers")
		c.Header("Access-Control-Expose-Headers", "DPoP-Nonce, WWW-Authenticate, Atproto-Content-Labelers")
		c.AbortWithStatus(http.StatusNoContent)
		return true
	}
	debug("AT Protocol %s %s from %s (%s)", method, path, c.ClientIP(), c.Request.UserAgent())
	if path == "/.well-known/atproto-did" || path == "/.well-known/did.json" {
		if method != "GET" {
			atproto_error(c, http.StatusMethodNotAllowed, "InvalidRequest")
			return true
		}
		if path == "/.well-known/did.json" {
			atproto_generator_document(c)
		} else {
			atproto_well_known(c)
		}
		return true
	}
	name := strings.TrimPrefix(path, "/xrpc/")
	// What a signed-in app asks of its data server; the methods the engine
	// serves to the network itself are answered below.
	if !atproto_served[name] && xrpc_dispatch(c, name) {
		return true
	}
	if method != "GET" {
		atproto_error(c, http.StatusMethodNotAllowed, "InvalidRequest")
		return true
	}
	switch name {
	case "app.bsky.feed.getFeedSkeleton":
		atproto_skeleton(c)
	case "app.bsky.feed.describeFeedGenerator":
		atproto_describe_generator(c)
	case "com.atproto.server.describeServer":
		atproto_describe_server(c)
	case "com.atproto.identity.resolveHandle":
		atproto_resolve_handle(c)
	case "com.atproto.repo.describeRepo":
		atproto_describe_repo(c)
	case "com.atproto.repo.getRecord":
		atproto_get_record(c)
	case "com.atproto.repo.listRecords":
		atproto_list_records(c)
	case "com.atproto.sync.getRepo":
		atproto_sync_repo(c)
	case "com.atproto.sync.getLatestCommit":
		atproto_sync_commit(c)
	case "com.atproto.sync.getRepoStatus":
		atproto_sync_status(c)
	case "com.atproto.sync.getRecord":
		atproto_sync_record(c)
	case "com.atproto.sync.getBlob":
		atproto_sync_blob(c)
	case "com.atproto.sync.listBlobs":
		atproto_sync_blobs(c)
	case "com.atproto.sync.listRepos":
		atproto_sync_repos(c)
	case "com.atproto.sync.subscribeRepos":
		atproto_subscribe(c)
	default:
		atproto_error(c, http.StatusNotImplemented, "MethodNotImplemented")
	}
	return true
}

// atproto_served are the methods the engine answers anyone: the feed
// generator's, which the index asks, and the reads of repositories.
var atproto_served = map[string]bool{
	"app.bsky.feed.getFeedSkeleton": true, "app.bsky.feed.describeFeedGenerator": true,
	"com.atproto.server.describeServer": true, "com.atproto.repo.describeRepo": true, "com.atproto.repo.getRecord": true, "com.atproto.repo.listRecords": true,
	"com.atproto.sync.getRepo": true, "com.atproto.sync.getLatestCommit": true, "com.atproto.sync.getRepoStatus": true, "com.atproto.sync.getRecord": true,
	"com.atproto.sync.getBlob": true, "com.atproto.sync.listBlobs": true, "com.atproto.sync.listRepos": true, "com.atproto.sync.subscribeRepos": true,
	"com.atproto.identity.resolveHandle": true,
}

// atproto_well_known answers a handle's identifier at the handle's host.
func atproto_well_known(c *gin.Context) {
	_, row := atproto_host_account(c.Request.Host)
	if row == nil || atproto_did(row) == "" {
		atproto_error(c, http.StatusNotFound, "NotFound")
		return
	}
	c.Data(http.StatusOK, "text/plain; charset=utf-8", []byte(atproto_did(row)))
}

// atproto_describe_server describes this server as a data server: its own
// identifier as the data server of the accounts on the domain asked, one of
// its own (xrpc_server_did, which a token for this server must name), the
// domain handles are made under, and that accounts are not made through the
// protocol. Asked through a host that is not its own, it describes nothing.
func atproto_describe_server(c *gin.Context) {
	domain := activitypub_host(c)
	if !domain_ours(domain) {
		domain = ""
	}
	did := xrpc_server_did(domain)
	if domain == "" || did == "" {
		atproto_error(c, http.StatusBadRequest, "InvalidRequest")
		return
	}
	c.JSON(http.StatusOK, map[string]any{
		"did":                  did,
		"availableUserDomains": []string{"." + domain},
		"inviteCodeRequired":   true,
		"links":                map[string]any{},
	})
}

// atproto_resolve_handle answers the identifier of a handle this server
// hosts, asked of the data server its account is reached at
// (signin_arrived): asked through another domain the server answers, it is
// answered as a handle elsewhere is, so that no one can tell from the answer
// which domains share the server.
func atproto_resolve_handle(c *gin.Context) {
	handle := strings.ToLower(strings.TrimSpace(c.Query("handle")))
	_, row := atproto_host_account(handle)
	if row != nil && atproto_did(row) != "" && signin_arrived(c, row) {
		c.JSON(http.StatusOK, map[string]any{"did": atproto_did(row)})
		return
	}
	// A handle elsewhere is resolved as the network resolves one, for an app
	// signed in to an account here, as a data server does for its own
	// accounts' apps; a token that does not verify is refused, so the app
	// can sign in again, and anyone else is told the handle is not here.
	if _, raw := xrpc_bearer(c); raw != "" {
		session := xrpc_authorize(c, xrpc_level_none, "")
		if session == nil {
			return
		}
		if resolve_handle_form(handle) && resolve_allowed(session.user, handle) == nil {
			if did, err := resolve_handle_kept(c.Request.Context(), handle); err == nil && did != "" {
				c.JSON(http.StatusOK, map[string]any{"did": did})
				return
			}
		}
	}
	atproto_error(c, http.StatusBadRequest, "HandleNotFound")
}

// atproto_refused answers for a repository the owner has taken down, or that
// is deactivated, and says so; false for one that is served. Who reads is
// asked only of a deactivated repository (atproto_withheld).
func atproto_refused(c *gin.Context, row map[string]any) bool {
	if atproto_down(row) || !atproto_deactivated(row) {
		return atproto_withheld(c, row, nil)
	}
	reader, ok := atproto_reader(c)
	return !ok || atproto_withheld(c, row, reader)
}

// atproto_withheld answers for a repository withheld from a reader, and says
// so: one the owner has taken down from everyone, the account itself too,
// and one deactivated from all but the account itself and the server's
// administrator, as Bluesky's own data server serves them. Reader is nil for
// anyone.
func atproto_withheld(c *gin.Context, row map[string]any, reader *xrpc_session) bool {
	if atproto_down(row) {
		atproto_error(c, http.StatusBadRequest, "RepoTakendown")
		return true
	}
	if atproto_deactivated(row) && !atproto_own(reader, row) && (reader == nil || !reader.user.administrator()) {
		atproto_error(c, http.StatusBadRequest, "RepoDeactivated")
		return true
	}
	return false
}

// atproto_reader is the session a read anyone may make presents: nil, and
// true, for a request presenting none, which reads as anyone does; else the
// session, checked as every session of a client is (xrpc_authorize), or
// false once the request is refused for the one it presents.
func atproto_reader(c *gin.Context) (*xrpc_session, bool) {
	if c.GetHeader("Authorization") == "" {
		return nil, true
	}
	reader := xrpc_authorize(c, xrpc_level_none, "")
	return reader, reader != nil
}

// atproto_own says whether a reader is the repository's own account.
func atproto_own(reader *xrpc_session, row map[string]any) bool {
	return reader != nil && reader.did != "" && reader.did == atproto_did(row)
}

// atproto_describe_repo describes a repository: its handle, identifier and
// collections.
func atproto_describe_repo(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("repo"))
	if r == nil {
		atproto_error(c, http.StatusBadRequest, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	collections := []string{}
	rows, _ := db_user_brief(user, "networks").rows("select distinct collection from records where account=? order by collection", r.account)
	for _, item := range rows {
		collections = append(collections, row_string(item, "collection"))
	}
	c.JSON(http.StatusOK, map[string]any{
		"handle":          row_string(row, "identifier"),
		"did":             r.did,
		"didDoc":          map[string]any{"id": r.did},
		"collections":     collections,
		"handleIsCorrect": true,
	})
}

// atproto_get_record answers one record.
func atproto_get_record(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("repo"))
	if r == nil {
		atproto_error(c, http.StatusBadRequest, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	collection, rkey := c.Query("collection"), c.Query("rkey")
	id, value := repository_record(user, r.account, collection, rkey)
	if value == nil {
		atproto_error(c, http.StatusBadRequest, "RecordNotFound")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"uri": "at://" + r.did + "/" + collection + "/" + rkey, "cid": id, "value": value})
}

// atproto_list_records answers a page of a collection.
func atproto_list_records(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("repo"))
	if r == nil {
		atproto_error(c, http.StatusBadRequest, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	collection := c.Query("collection")
	if _, err := syntax.ParseNSID(collection); err != nil {
		atproto_error(c, http.StatusBadRequest, "InvalidRequest")
		return
	}
	limit := atproto_limit(c, 50, 100)
	items, cursor := repository_records(user, r.account, collection, limit, c.Query("cursor"), c.Query("reverse") == "true")
	records := []map[string]any{}
	for _, item := range items {
		records = append(records, map[string]any{"uri": "at://" + r.did + "/" + collection + "/" + item["rkey"].(string), "cid": item["cid"], "value": item["value"]})
	}
	answer := map[string]any{"records": records}
	if cursor != "" {
		answer["cursor"] = cursor
	}
	c.JSON(http.StatusOK, answer)
}

// atproto_limit reads a page size within bounds.
func atproto_limit(c *gin.Context, fallback int, maximum int) int {
	limit := fallback
	if text := c.Query("limit"); text != "" {
		if value, err := strconv.Atoi(text); err == nil && value > 0 {
			limit = value
		}
	}
	if limit > maximum {
		limit = maximum
	}
	return limit
}

// atproto_sync_repo answers the whole repository as an archive, written as it
// is read; a few at once for each repository, one for each address
// (repository_reading), and one deactivated to the account itself and the
// administrator alone (atproto_withheld). The archive
// is paced (atproto_paced_writer), so a client that stops reading, or reads
// a few bytes at a time, gives back its place and the read it holds open.
func atproto_sync_repo(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("did"))
	if r == nil || r.head == "" {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	reader, ok := atproto_reader(c)
	if !ok || atproto_withheld(c, row, reader) {
		return
	}
	done, allowed := repository_reading(user, r.account, rate_limit_client_key(c))
	if !allowed {
		c.Header("Retry-After", "1")
		atproto_error(c, http.StatusTooManyRequests, "RateLimitExceeded")
		return
	}
	defer done()
	// The account's own export holds what waits as far as it may: all of it
	// while the account is deactivated, whose commits go to no relay, and
	// otherwise what the relay's budget allows (atproto_waiting_export), the
	// export refused for now while a person's own write still waits past it.
	// Anyone else reads the repository as it stands, and makes the server
	// commit nothing.
	if atproto_own(reader, row) {
		release := repository_lock(user, r.account)
		err := atproto_waiting_export(c.Request.Context(), user, r.account)
		release()
		var budget *atproto_budget_refusal
		if errors.As(err, &budget) {
			c.Header("Retry-After", strconv.FormatInt(max(budget.reset-now(), 1), 10))
			atproto_error(c, http.StatusTooManyRequests, "RateLimitExceeded")
			return
		}
		if err != nil {
			warn("Repository %s: waiting writes not committed for its export: %v", r.account, err)
			atproto_error(c, http.StatusInternalServerError, "InternalError")
			return
		}
	}
	started := false
	err := repository_archive(c.Request.Context(), user, r.account, func() io.Writer {
		started = true
		c.Header("Content-Type", "application/vnd.ipld.car")
		c.Status(http.StatusOK)
		return &atproto_paced_writer{writer: c.Writer, controller: http.NewResponseController(c.Writer), started: time.Now()}
	})
	switch {
	case err == nil:
	case started:
		debug("Repository %s: archive cut short: %v", r.account, err)
	case errors.Is(err, repository_uncommitted):
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
	default:
		warn("Repository %s: %v", r.account, err)
		atproto_error(c, http.StatusInternalServerError, "InternalError")
	}
}

// atproto_archive_grace and atproto_archive_rate bound how long an archive
// may take to go either way, to a client (atproto_paced_writer) or from one
// (xrpc_paced_reader): the grace, and a second more for each
// atproto_archive_rate bytes moved, about 32 kbit/s, so a slow link still
// finishes while a client a few bytes at a time does not. Vars so a test can
// shorten them.
var atproto_archive_grace = time.Minute
var atproto_archive_rate int64 = 4 << 10

// atproto_paced is the deadline of the next move of size bytes of an archive
// begun at started, moved bytes in: the pace the archive must keep, or idle
// from now if sooner. A write counts the bytes it sends; a read counts none
// until they have come, since what a reader asks for says nothing of what
// the client will send.
func atproto_paced(started time.Time, moved int64, size int, idle time.Duration) time.Time {
	paced := started.Add(atproto_archive_grace + time.Duration(float64(moved+int64(size))/float64(atproto_archive_rate)*float64(time.Second)))
	if deadline := time.Now().Add(idle); deadline.Before(paced) {
		return deadline
	}
	return paced
}

// An atproto_paced_writer bounds each write of an archive to the client by
// git_idle, as a git pack's is, and by the pace the archive must keep
// (atproto_archive_rate), so a reader holds its place among the repository's
// readers, and the read of the repository it holds open, for no longer than
// the archive's size allows, however it takes it. The deadline is lifted as
// each write returns, as git_idle_writer's is.
type atproto_paced_writer struct {
	writer     io.Writer
	controller *http.ResponseController
	started    time.Time
	written    int64
}

func (w *atproto_paced_writer) Write(p []byte) (int, error) {
	_ = w.controller.SetWriteDeadline(atproto_paced(w.started, w.written, len(p), git_idle))
	defer w.controller.SetWriteDeadline(time.Time{})
	n, err := w.writer.Write(p)
	w.written += int64(n)
	return n, err
}

// atproto_sync_commit answers the latest commit's id and revision.
func atproto_sync_commit(c *gin.Context) {
	_, row, r := atproto_repository(c, c.Query("did"))
	if r == nil || r.head == "" {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	c.JSON(http.StatusOK, map[string]any{"cid": r.head, "rev": r.rev})
}

// atproto_sync_status answers whether a repository is active and its
// revision, or that the owner has taken it down.
func atproto_sync_status(c *gin.Context) {
	_, row, r := atproto_repository(c, c.Query("did"))
	if r == nil {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	answer := map[string]any{"did": r.did, "active": true}
	if status := atproto_status(row); status != "" {
		answer["active"] = false
		answer["status"] = status
	}
	if r.rev != "" {
		answer["rev"] = r.rev
	}
	c.JSON(http.StatusOK, answer)
}

// atproto_sync_record answers a record with the commit and the nodes of the
// tree that prove it, as an archive. A record that only waits for the budget
// is in no commit yet, and is not found.
func atproto_sync_record(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("did"))
	if r == nil || r.head == "" {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	path := c.Query("collection") + "/" + c.Query("rkey")
	if _, _, err := syntax.ParseRepoPath(path); err != nil {
		atproto_error(c, http.StatusNotFound, "RecordNotFound")
		return
	}
	archive, found, err := repository_proof(c.Request.Context(), user, r.account, path)
	switch {
	case errors.Is(err, repository_uncommitted):
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
	case err != nil:
		warn("Repository %s: %v", r.account, err)
		atproto_error(c, http.StatusInternalServerError, "InternalError")
	case !found:
		atproto_error(c, http.StatusNotFound, "RecordNotFound")
	default:
		c.Data(http.StatusOK, "application/vnd.ipld.car", archive)
	}
}

// atproto_sync_blob answers a blob's bytes.
func atproto_sync_blob(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("did"))
	if r == nil {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	kind, data, found := repository_blob(user, r.account, c.Query("cid"))
	if !found {
		atproto_error(c, http.StatusNotFound, "BlobNotFound")
		return
	}
	content_headers(c, kind, "", nil)
	// A deactivated repository's blob is served only to the account itself
	// and the administrator, so no cache may keep it for anyone else.
	if atproto_deactivated(row) {
		c.Header("Cache-Control", "private, no-store")
	} else {
		c.Header("Cache-Control", "public, max-age=31536000, immutable")
	}
	c.Data(http.StatusOK, kind, data)
}

// atproto_sync_blobs lists a repository's blobs.
func atproto_sync_blobs(c *gin.Context) {
	user, row, r := atproto_repository(c, c.Query("did"))
	if r == nil {
		atproto_error(c, http.StatusNotFound, "RepoNotFound")
		return
	}
	if atproto_refused(c, row) {
		return
	}
	limit := atproto_limit(c, 500, 1000)
	query, args := "select cid from blobs where account=?", []any{r.account}
	if cursor := c.Query("cursor"); cursor != "" {
		query += " and cid>?"
		args = append(args, cursor)
	}
	query += " order by cid limit ?"
	args = append(args, limit+1)
	rows, _ := db_user_brief(user, "networks").rows(query, args...)
	ids := []string{}
	answer := map[string]any{}
	for i, row := range rows {
		if i == limit {
			answer["cursor"] = ids[len(ids)-1]
			break
		}
		ids = append(ids, row_string(row, "cid"))
	}
	answer["cids"] = ids
	c.JSON(http.StatusOK, answer)
}

// atproto_sync_repos lists the repositories this server holds of the accounts
// reached where the request arrived (signin_arrived): those of another domain
// the server answers are passed by, so that no one can tell from the list
// which domains share the server. Only the identities of the accounts on the
// domains reached there are read, so the work, and the time it takes, are
// that host's alone; they are read past those passed by until a page is
// listed, and the cursor is the last listed: one passed by would name an
// account reached elsewhere.
func atproto_sync_repos(c *gin.Context) {
	limit := atproto_limit(c, 500, 1000)
	after := c.Query("cursor")
	repos := []map[string]any{}
	answer := map[string]any{}
	domains := atproto_domains_here(c)
	for len(repos) < limit {
		dids := atproto_identities_here(domains, after)
		for _, did := range dids {
			after = did
			_, account, r := atproto_identity(after)
			if r == nil || !signin_arrived(c, account) {
				continue
			}
			repo := map[string]any{"did": r.did, "head": r.head, "rev": r.rev, "active": true}
			if status := atproto_status(account); status != "" {
				repo["active"] = false
				repo["status"] = status
			}
			repos = append(repos, repo)
			if len(repos) == limit {
				answer["cursor"] = r.did
				break
			}
		}
		if len(dids) < atproto_identities_page {
			break
		}
	}
	answer["repos"] = repos
	c.JSON(http.StatusOK, answer)
}

// atproto_domains_here lists the domains whose Bluesky accounts are reached
// where the request arrived (signin_here), as the actors record them.
func atproto_domains_here(c *gin.Context) []any {
	rows, _ := networks_database().rows("select distinct domain from actors where network='bluesky'")
	domains := []any{}
	for _, row := range rows {
		if domain := row_string(row, "domain"); signin_here(c, signin_reached("bluesky", domain)) {
			domains = append(domains, domain)
		}
	}
	return domains
}

// atproto_identities_page is how many identities atproto_identities_here
// reads at once.
const atproto_identities_page = 500

// atproto_identities_here lists, a page at a time after a did, the
// identities of the Bluesky accounts on domains (atproto_domains_here), so a
// read answered at one host opens no account reached at another, and its
// work, and the time it takes, are that host's alone.
func atproto_identities_here(domains []any, after string) []string {
	if len(domains) == 0 {
		return nil
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(domains)), ",")
	rows, _ := networks_database().rows("select identities.did as did from identities join actors on actors.id=identities.account and actors.user=identities.user and actors.network='bluesky' where actors.domain in ("+marks+") and identities.did>? order by identities.did limit ?", append(append([]any{}, domains...), after, atproto_identities_page)...)
	dids := make([]string, 0, len(rows))
	for _, row := range rows {
		dids = append(dids, row_string(row, "did"))
	}
	return dids
}

// === Following and the graph (phase 19) ===
//
// A hosted account's follows, blocks, likes and reposts are records of its
// repository, public as everything on the network is; the apps write likes,
// reposts and replies through mochi.account.object.create, and core writes
// follows and blocks here so the following and blocked tables stay the one
// account of them.

// atproto_graph finds the account's record of a graph collection naming a
// person: the record key, or empty. A follow is found by the record its
// following row names, while that record still names the person; one with no
// such row - written before, imported or written by an app - and a block are
// found by the person the records index keeps beside each (records.subject),
// the newest first, without reading the collection. The caller holds the
// repository's writer. A read that fails is its error, never no record.
func atproto_graph(user *User, account string, collection string, did string) (string, error) {
	if collection == "app.bsky.graph.follow" {
		row, _ := db_user_brief(user, "user").row("select activity from following where account=? and actor=?", account, did)
		if _, kind, rkey, err := bluesky_uri(row_string(row, "activity")); err == nil && kind == collection {
			if _, value := repository_record(user, account, collection, rkey); value != nil && value["subject"] == did {
				return rkey, nil
			}
		}
	}
	db := repository_database(user)
	if db == nil {
		return "", fmt.Errorf("the user's networks.db could not be opened")
	}
	defer db.close()
	if err := repository_graphed(db, account); err != nil {
		return "", err
	}
	row, err := db.row("select rkey from records where account=? and collection=? and subject=? order by rkey desc limit 1", account, collection, did)
	if err != nil {
		return "", err
	}
	return row_string(row, "rkey"), nil
}

// atproto_graphs is every record of a graph collection the account holds
// naming a person: the one atproto_graph finds first, then each other the
// records index keeps beside the person, so an unfollow or an unblock lifts
// them all where a client or an import wrote more than one. The caller holds
// the repository's writer. A read that fails is its error, never no record.
func atproto_graphs(user *User, account string, collection string, did string) ([]string, error) {
	first, err := atproto_graph(user, account, collection, did)
	if err != nil {
		return nil, err
	}
	db := repository_database(user)
	if db == nil {
		return nil, fmt.Errorf("the user's networks.db could not be opened")
	}
	defer db.close()
	rows, err := db.rows("select rkey from records where account=? and collection=? and subject=?", account, collection, did)
	if err != nil {
		return nil, err
	}
	var rkeys []string
	if first != "" {
		rkeys = append(rkeys, first)
	}
	for _, row := range rows {
		if rkey := row_string(row, "rkey"); rkey != "" && rkey != first {
			rkeys = append(rkeys, rkey)
		}
	}
	return rkeys, nil
}

// atproto_follow follows a person as a hosted Bluesky account: a follow record,
// and the following row the apps read, accepted at once since the network
// has no acceptance. Following them again writes nothing. Answers the
// record's URI.
func atproto_follow(ctx context.Context, user *User, row map[string]any, did string) (string, error) {
	if err := atproto_stopped(row); err != nil {
		return "", err
	}
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return "", fmt.Errorf("account has no repository")
	}
	rkey, err := atproto_graph(user, id, "app.bsky.graph.follow", did)
	if err != nil {
		return "", err
	}
	if rkey != "" {
		// A record an app wrote (xrpc.go) has its row already; one from
		// before is given it.
		uri := "at://" + r.did + "/app.bsky.graph.follow/" + rkey
		db_user_brief(user, "user").exec("insert or ignore into following (account, actor, inbox, activity, accepted, created) values (?, ?, '', ?, ?, ?)", id, did, uri, now(), now())
		follows_index(user, id, did)
		return uri, nil
	}
	rkey = repository_clock.Next().String()
	record := map[string]any{"$type": "app.bsky.graph.follow", "subject": did, "createdAt": time.Now().UTC().Format(time.RFC3339Nano)}
	if _, _, err := repository_write(ctx, r, "app.bsky.graph.follow", rkey, record, false); err != nil {
		return "", err
	}
	uri := "at://" + r.did + "/app.bsky.graph.follow/" + rkey
	db_user_brief(user, "user").exec("insert into following (account, actor, inbox, activity, accepted, created) values (?, ?, '', ?, ?, ?) on conflict(account, actor) do update set activity=excluded.activity, accepted=excluded.accepted", id, did, uri, now(), now())
	follows_index(user, id, did)
	return uri, nil
}

// atproto_unfollow deletes every follow record naming the person, found by
// the row before it goes and by the records index (atproto_graphs), and then
// the row.
func atproto_unfollow(ctx context.Context, user *User, row map[string]any, did string) error {
	if err := atproto_stopped(row); err != nil {
		return err
	}
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return fmt.Errorf("account has no repository")
	}
	rkeys, err := atproto_graphs(user, id, "app.bsky.graph.follow", did)
	if err != nil {
		return err
	}
	for _, rkey := range rkeys {
		if _, err := repository_remove(ctx, r, "app.bsky.graph.follow", rkey, false); err != nil {
			return err
		}
	}
	db_user_brief(user, "user").exec("delete from following where account=? and actor=?", id, did)
	follows_index(user, id, did)
	return nil
}

// atproto_block writes or deletes a block record for a person on each of the
// user's hosted Bluesky accounts that is not stopped: a block is public on
// the network.
func atproto_block(ctx context.Context, user *User, did string, on bool) {
	for _, row := range accounts_hosted(user, "bluesky") {
		id, _ := row["id"].(string)
		if atproto_did(row) == "" || atproto_stopped(row) != nil {
			continue
		}
		if err := atproto_block_account(ctx, user, id, did, on); err != nil {
			warn("Bluesky account %s: block of %s not written: %v", id, did, err)
		}
	}
}

// atproto_block_account writes one account's block record for a person, or
// deletes every one naming them (atproto_graphs), under the repository's
// writer.
func atproto_block_account(ctx context.Context, user *User, id string, did string, on bool) error {
	release := repository_lock(user, id)
	defer release()
	r := repository_get(user, id)
	if r == nil {
		return nil
	}
	if !on {
		rkeys, err := atproto_graphs(user, id, "app.bsky.graph.block", did)
		if err != nil {
			return err
		}
		for _, rkey := range rkeys {
			if _, err := repository_remove(ctx, r, "app.bsky.graph.block", rkey, false); err != nil {
				return err
			}
		}
		return nil
	}
	rkey, err := atproto_graph(user, id, "app.bsky.graph.block", did)
	if err != nil || rkey != "" {
		return err
	}
	record := map[string]any{"$type": "app.bsky.graph.block", "subject": did, "createdAt": time.Now().UTC().Format(time.RFC3339Nano)}
	_, _, err = repository_write(ctx, r, "app.bsky.graph.block", repository_clock.Next().String(), record, false)
	return err
}

// atproto_posts is a hosted account's own posts from its repository, newest
// first, in the form the index gives a feed item, so an app reads them as it
// reads a linked account's.
func atproto_posts(user *User, row map[string]any, cursor string, limit int) *linked_page {
	id, _ := row["id"].(string)
	did := atproto_did(row)
	handle := row_string(row, "identifier")
	name, _ := row["label"].(string)
	items, next := repository_records(user, id, "app.bsky.feed.post", limit, cursor, false)
	page := &linked_page{Items: []any{}, Cursor: next}
	author := map[string]any{"did": did, "handle": handle, "displayName": name}
	for _, item := range items {
		rkey, _ := item["rkey"].(string)
		page.Items = append(page.Items, map[string]any{"post": map[string]any{"uri": "at://" + did + "/app.bsky.feed.post/" + rkey, "cid": item["cid"], "author": author, "record": item["value"]}})
	}
	return page
}

// === Account status (phase 19) ===
//
// The owner takes a hosted account down: its repository stops being served
// and written, relays are told, and its identity stays, so restoring it is one
// event.

// atproto_takendown refuses a write to an account the owner has taken down,
// and atproto_inactive one to an account deactivated.
var atproto_takendown = refuse(http.StatusForbidden, "errors.account_taken_down", nil)
var atproto_inactive = refuse(http.StatusForbidden, "errors.account_deactivated", nil)

// atproto_stopped refuses a write to an account taken down or deactivated,
// and answers nil for one that writes.
func atproto_stopped(row map[string]any) error {
	if atproto_down(row) {
		return atproto_takendown
	}
	if atproto_deactivated(row) {
		return atproto_inactive
	}
	return nil
}

// atproto_down says whether the owner has taken an account down.
func atproto_down(row map[string]any) bool {
	status, _ := account_data(row)["status"].(string)
	return status == "takendown"
}

// atproto_deactivated says whether an account is deactivated: moved to
// another server, or arrived from one and not yet activated (xrpc.go).
func atproto_deactivated(row map[string]any) bool {
	deactivated, _ := account_data(row)["deactivated"].(bool)
	return deactivated
}

// atproto_restoring says whether an account restored here is not moved here
// yet, kept inactive for its user to move (restore_deactivate, restore_carry).
// Until it is, the identity is the old server's, which holds the same
// rotation key, so nothing here changes or ends it, and nothing here
// registers or serves it.
func atproto_restoring(row map[string]any) bool {
	_, waiting := account_data(row)["restoring"].(map[string]any)
	return waiting
}

// atproto_moving refuses a change of the identity of an account restored
// here and not moved yet (atproto_restoring).
var atproto_moving = refuse(http.StatusConflict, "errors.account_restoring", nil)

// atproto_status is why an account's repository is not active, as the sync
// methods answer it, or empty.
func atproto_status(row map[string]any) string {
	if atproto_down(row) {
		return "takendown"
	}
	if atproto_deactivated(row) {
		return "deactivated"
	}
	return ""
}

// atproto_takedown takes an account down or restores it: its status alone is
// changed, whatever else its data holds by now, and the stream is told the
// account's standing after it - a restored account that is deactivated is
// still not active. Made under the repository's writer, which an activation
// takes too, so the two are told in the order they were made.
func atproto_takedown(user *User, row map[string]any, down bool) {
	id, _ := row["id"].(string)
	release := repository_lock(user, id)
	defer release()
	var status any
	if down {
		status = "takendown"
	}
	if err := db_user_brief(user, "user").account_data_set(id, map[string]any{"status": status}); err != nil {
		warn("Bluesky account %s: takedown not changed: %v", id, err)
		return
	}
	current := account_hosted_get(user, id)
	did := atproto_did(current)
	if did == "" {
		return
	}
	event := map[string]any{"did": did, "active": true}
	if standing := atproto_status(current); standing != "" {
		event["active"] = false
		event["status"] = standing
	}
	domain, _ := account_data(current)["domain"].(string)
	stream_append(did, domain, "#account", event)
	// An account restored to active has its feed generator records renamed,
	// as atproto_generators_repair renamed those active when it ran.
	if event["active"] == true {
		if r := repository_get(user, id); r != nil {
			atproto_generators_renaming(context.Background(), r, atproto_generators_formers(), atproto_generator_did(domain))
		}
	}
}

var api_server_account = sls.FromStringDict(sl.String("mochi.server.account"), sl.StringDict{
	"takedown": sl.NewBuiltin("mochi.server.account.takedown", api_server_account_takedown),
})

// mochi.server.account.takedown(did, down=True) -> None: Take a hosted Bluesky
// account on this server down by its identifier, or restore it with
// down=False: a taken-down repository is not served, nothing is written to it
// and relays are told.
// Requires settings/write
func api_server_account_takedown(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var did string
	down := true
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "did", &did, "down?", &down); err != nil {
		return nil, err
	}
	if err := require_permission(t, fn, "settings/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, row, _ := atproto_identity(strings.TrimSpace(did))
	if row == nil {
		return sl_error(fn, "no such account")
	}
	atproto_takedown(user, row, down)
	return sl.None, nil
}

// === Feed generators (phase 19) ===
//
// A feed an app ranks is published as a Bluesky feed generator: a record in
// the account's repository naming this server as the generator service, which
// the index asks for the feed's skeleton - the URIs of the posts, which the
// index fills in. The service's identity is did:web on the host the account
// is reached at, so that no feed names one server for the accounts of every
// domain it serves.

// atproto_generator_did is this server's identity as a feed generator
// service for an account on a domain: did:web on the host the account's data
// server is reached at.
func atproto_generator_did(domain string) string {
	host := domain
	if endpoint, err := url.Parse(atproto_endpoint(domain)); err == nil && endpoint.Host != "" {
		host = endpoint.Host
	}
	return "did:web:" + strings.ReplaceAll(host, ":", "%3A")
}

// atproto_generator_document answers the did:web document of this server as
// a feed generator service.
func atproto_generator_document(c *gin.Context) {
	host := activitypub_host(c)
	c.JSON(http.StatusOK, map[string]any{
		"@context": []string{"https://www.w3.org/ns/did/v1"},
		"id":       "did:web:" + host,
		"service": []map[string]any{{
			"id":              "#bsky_fg",
			"type":            "BskyFeedGenerator",
			"serviceEndpoint": "https://" + host,
		}},
	})
}

// atproto_generators_maximum bounds the generator records one
// describeFeedGenerator lists, which has no pages.
var atproto_generators_maximum = 1000

// atproto_generators lists the generator records of the accounts reached
// where the request arrived (signin_arrived), as describeFeedGenerator wants
// them, up to atproto_generators_maximum: those of another domain the server
// answers are not listed, nor their accounts read (atproto_identities_here).
func atproto_generators(c *gin.Context) []map[string]any {
	feeds := []map[string]any{}
	domains := atproto_domains_here(c)
	after := ""
	for len(feeds) < atproto_generators_maximum {
		dids := atproto_identities_here(domains, after)
		for _, did := range dids {
			after = did
			user, account, r := atproto_identity(did)
			if r == nil || atproto_status(account) != "" || !signin_arrived(c, account) {
				continue
			}
			items, _ := repository_records(user, r.account, "app.bsky.feed.generator", min(100, atproto_generators_maximum-len(feeds)), "", false)
			for _, item := range items {
				feeds = append(feeds, map[string]any{"uri": "at://" + r.did + "/app.bsky.feed.generator/" + item["rkey"].(string)})
			}
			if len(feeds) >= atproto_generators_maximum {
				break
			}
		}
		if len(dids) < atproto_identities_page {
			break
		}
	}
	return feeds
}

// atproto_generators_repair names this server's service at the host each
// account is reached at in the generator records made while every record
// named it at one domain the server shared: the index asks that host for the
// feed, which answers no account reached at another (atproto_skeleton), and
// the record showed every domain's accounts as the one server's. A record
// naming the service on any of the server's domains but the account's own is
// renamed to the account's; rewritten under its own key, a feed keeps its
// address. A record naming another service is left as it is, as is one
// naming the service on a domain registered here but not served (not
// verified).
// The pass answers whether every account active then was renamed whole; an
// account that becomes active later - activated, as an imported one is, or
// restored from a takedown - is renamed as it does (atproto_generators_renaming).
func atproto_generators_repair(ctx context.Context) bool {
	if !network_enabled("bluesky") {
		return false
	}
	formers := atproto_generators_formers()
	finished := true
	for _, a := range atproto_active() {
		if !atproto_generators_rename(ctx, a.r.user, a.r.account, formers, atproto_generator_did(a.domain)) {
			finished = false
		}
	}
	return finished && ctx.Err() == nil
}

// atproto_generators_setting is set once a pass of atproto_generators_repair
// has renamed every active account's generator records whole, after which the
// pass is not made again.
const atproto_generators_setting = "bluesky_generators_renamed"

// atproto_generators_once makes the server-wide pass at a start until one has
// finished (atproto_generators_setting): the records it renames were made
// before a release, so no later write needs it.
func atproto_generators_once(ctx context.Context) {
	if setting_get(atproto_generators_setting, "") != "" {
		return
	}
	if atproto_generators_repair(ctx) {
		setting_set(atproto_generators_setting, "1")
	}
}

// atproto_generators_formers are the services a generator record may name at
// a domain of this server's other than its account's: one for each domain
// served.
func atproto_generators_formers() map[string]bool {
	formers := map[string]bool{}
	for _, d := range domain_list() {
		if d.Verified == 1 && !strings.HasPrefix(d.Domain, "*.") {
			formers[atproto_generator_did(d.Domain)] = true
		}
	}
	return formers
}

// atproto_generators_rename gives an account's generator records naming any
// of the former services the one named, under the repository's writer, and
// answers whether it renamed them whole.
func atproto_generators_rename(ctx context.Context, user *User, account string, formers map[string]bool, named string) bool {
	release := repository_lock(user, account)
	defer release()
	r := repository_get(user, account)
	if r == nil {
		return true
	}
	return atproto_generators_renaming(ctx, r, formers, named)
}

// atproto_generators_renaming is atproto_generators_rename for a caller that
// holds the repository's writer: an account that has just become active
// (xrpc_activation, atproto_takedown). An account not active as it stands is
// left as it is, and is not renamed whole.
func atproto_generators_renaming(ctx context.Context, r *repository, formers map[string]bool, named string) bool {
	// As the account stands under the writer: one deactivated or taken down
	// since it was listed is left as it is.
	if _, row, held := atproto_identity(r.did); row == nil || held == nil || atproto_status(row) != "" {
		return false
	}
	cursor := ""
	for {
		items, next := repository_records(r.user, r.account, "app.bsky.feed.generator", 100, cursor, true)
		for _, item := range items {
			value, _ := item["value"].(map[string]any)
			if did, _ := value["did"].(string); did == named || !formers[did] {
				continue
			}
			value["did"] = named
			// Sourced, as an announcement is: it waits for the budget behind
			// what people write themselves.
			if _, _, err := repository_write(ctx, r, "app.bsky.feed.generator", row_string(item, "rkey"), value, true); err != nil {
				info("Bluesky feed %s of %s not renamed: %v", row_string(item, "rkey"), r.did, err)
				return false
			}
		}
		if next == "" {
			return true
		}
		cursor = next
	}
}

// atproto_describe_generator answers what feeds this server generates.
func atproto_describe_generator(c *gin.Context) {
	c.JSON(http.StatusOK, map[string]any{"did": "did:web:" + activitypub_host(c), "feeds": atproto_generators(c)})
}

// atproto_skeleton answers a feed's skeleton: the feeds service's app, which
// publishes the generator records, names the posts through the manifest
// function atproto/skeleton, given the account, the feed's URI, the cursor and
// the limit, and answers {posts: [uri, ...], cursor}. Asked through a host the
// account is not reached at, the feed is unknown, as the index asks the host
// the record names.
func atproto_skeleton(c *gin.Context) {
	feed := strings.TrimSpace(c.Query("feed"))
	did, collection, rkey, err := bluesky_uri(feed)
	if err != nil || collection != "app.bsky.feed.generator" {
		atproto_error(c, http.StatusBadRequest, "UnknownFeed")
		return
	}
	user, row, r := atproto_identity(did)
	if r == nil || atproto_status(row) != "" || !signin_arrived(c, row) {
		atproto_error(c, http.StatusBadRequest, "UnknownFeed")
		return
	}
	if id, _ := repository_record(user, r.account, "app.bsky.feed.generator", rkey); id == "" {
		atproto_error(c, http.StatusBadRequest, "UnknownFeed")
		return
	}
	limit := atproto_limit(c, 50, 100)
	answer := map[string]any{"feed": []any{}}
	if a := app_for_function(user, "atproto/skeleton"); a != nil {
		result, err := activitypub_call(user, a, "atproto/skeleton", app_call_on(actor_domain(user, r.account), Map{"account": r.account, "feed": feed, "cursor": c.Query("cursor"), "limit": limit}))
		if err != nil {
			debug("Feed skeleton from %s: %v", a.id, err)
		} else if skeleton, ok := result.(map[string]any); ok {
			posts := []any{}
			for _, uri := range object_strings(skeleton["posts"]) {
				posts = append(posts, map[string]any{"post": uri})
			}
			answer["feed"] = posts
			if cursor, _ := skeleton["cursor"].(string); cursor != "" {
				answer["cursor"] = cursor
			}
		}
	}
	c.JSON(http.StatusOK, answer)
}
