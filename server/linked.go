// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Linked accounts
//
// A linked account is the user's existing account on a server someone else
// runs: a Mastodon or Lemmy account, a Bluesky account, an XMPP or Matrix
// account. It is a row of the user's accounts table like a hosted one, of the
// provider type the network's client protocol names, with the credential the
// server issued in its data, which never reaches an app. Core acts on the
// account for the app: mochi.account.link connects one, and the account
// functions post, read and fetch through it, each request under the owner's
// and the user's domain blocks, the limiter per host and account, and the
// private-address check. The owner's protocol setting does not apply, since a
// linked account only makes requests as the user. A chat account (XMPP,
// Matrix) and a Mastodon account also have a long-lived session, held by the
// manager at the end.

package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
)

// linked_kinds are the provider types a linked account may have, in the order
// the providers are listed.
var linked_kinds = []string{"bluesky", "lemmy", "mastodon", "matrix", "xmpp"}

// linked_kind reports whether a provider type is one a linked account has.
func linked_kind(kind string) bool {
	return slices.Contains(linked_kinds, kind)
}

// linked_chat reports whether a kind is a chat network.
func linked_chat(kind string) bool {
	return kind == "xmpp" || kind == "matrix"
}

// linked_held reports whether a kind's account has a session the manager
// holds: a chat network's, and a Mastodon account's stream of its direct
// messages.
func linked_held(kind string) bool {
	return linked_chat(kind) || kind == "mastodon"
}

// provider_network reports whether a provider type is a network's: a hosted
// account's (fediverse, bluesky, xmpp, matrix) or a linked one's (those and
// mastodon, lemmy).
func provider_network(ptype string) bool {
	return network_known(ptype) || linked_kind(ptype)
}

// linked_signed_out is the error a protocol answers when the server no longer
// accepts the account's credential: the user links the account again.
var linked_signed_out = errors.New("the server no longer accepts this account's sign-in; link it again")

// linked_closed is how a session ends when the server closes it, or the
// connection drops, after it was up.
var linked_closed = errors.New("the connection ended")

// linked_unreachable is a connection that could not be made at all.
var linked_unreachable = errors.New("the server could not be reached")

// linked_body_maximum caps what a server may answer with: a page of a
// timeline runs to a few hundred kilobytes. A variable so tests can lower it.
var linked_body_maximum int64 = 8 << 20

// network_scheme is how another server is reached: HTTPS, as the host policy
// requires. A variable so tests can serve from a plain server of their own.
var network_scheme = "https://"

// linked_timeout bounds one request to the account's server, short of
// network_timeout so a Matrix sync's long poll (matrix_sync_timeout) fits
// inside it with room to answer.
const linked_timeout = 45 * time.Second

// A linked_bucket names the share of an account's request budget a request
// draws on: an app's calls draw on one, and the session's own - its syncs, its
// presence, its first reading of what it missed - on another, so a busy
// conversation's syncs never leave the user unable to send.
type linked_bucket struct{}

// linked_session_context is a session's context, its requests drawing on the
// session's share of the budget.
func linked_session_context(ctx context.Context) context.Context {
	return context.WithValue(ctx, linked_bucket{}, "session")
}

// A linked is one linked account loaded with its data. A session and an
// app's call may each hold one for the same account, so what changes is
// written key by key (save).
type linked struct {
	user       *User
	id         string
	kind       string
	label      string
	identifier string
	data       map[string]any
	lock       sync.Mutex
	changed    map[string]bool
}

// A linked_profile is what a server says about the account linked on it.
type linked_profile struct {
	ID      string // the account's permanent identifier on its network
	Address string // readable: @alice@mastodon.social, alice.bsky.social, @alice:matrix.org, alice@example.org
	Name    string
	Avatar  string
	URL     string // the account's page
	Server  string // the host the account is on
}

// A linked_page is one page of a timeline, of an account's posts or of its
// notifications: the items in the network's own form and the cursor for the
// next page, empty at the end.
type linked_page struct {
	Items  []any
	Cursor string
}

// account_data decodes an account row's data column.
func account_data(row map[string]any) map[string]any {
	if data, ok := row["data"].(map[string]any); ok {
		return data
	}
	data := map[string]any{}
	if text, _ := row["data"].(string); text != "" {
		json.Unmarshal([]byte(text), &data)
	}
	return data
}

// account_hosted_flag reads whether a network row is a hosted account.
func account_hosted_flag(row map[string]any) bool {
	hosted, _ := account_data(row)["hosted"].(bool)
	return hosted
}

// accounts_network lists a user's accounts of network types, each with its data
// decoded: every network type when kinds is empty, else those named.
func accounts_network(user *User, kinds ...string) []map[string]any {
	out, _ := accounts_network_read(user, kinds...)
	return out
}

// accounts_network_read is accounts_network with the error of a list that
// could not be read, for whatever would be given up for good for want of an
// account that may be there. A database whose accounts table is absent, or
// lacks a column the list is read from, as a crafted restore bundle may
// bring, holds none to use, and the list is empty (DB.lacks).
func accounts_network_read(user *User, kinds ...string) ([]map[string]any, error) {
	db := db_user(user, "user")
	defer db.close()
	if db == nil {
		return nil, fmt.Errorf("the user's database could not be opened")
	}
	rows, err := db.rows("select id, type, label, identifier, data, created, verified, enabled from accounts order by created")
	if err != nil {
		if lacking, problem := db.lacks("accounts", "id", "type", "label", "identifier", "data", "created", "verified", "enabled"); problem == nil && lacking {
			info("User %s: accounts table not usable, read as holding none: %v", user.UID, err)
			return nil, nil
		}
		return nil, err
	}
	var out []map[string]any
	for _, row := range rows {
		ptype, _ := row["type"].(string)
		if !provider_network(ptype) || (len(kinds) > 0 && !slices.Contains(kinds, ptype)) {
			continue
		}
		row["data"] = account_data(row)
		out = append(out, row)
	}
	return out, nil
}

// linked_from reads a linked account from its row, or nil for a hosted one or
// a row of another type.
func linked_from(user *User, row map[string]any) *linked {
	if row == nil {
		return nil
	}
	kind, _ := row["type"].(string)
	if !linked_kind(kind) || account_hosted_flag(row) {
		return nil
	}
	l := &linked{user: user, kind: kind, data: account_data(row)}
	l.id, _ = row["id"].(string)
	l.label, _ = row["label"].(string)
	l.identifier, _ = row["identifier"].(string)
	return l
}

// linked_get loads a user's linked account by id, or nil.
func linked_get(user *User, id string) *linked {
	row, _ := db_user_brief(user, "user").row("select id, type, label, identifier, data from accounts where id=?", id)
	return linked_from(user, row)
}

// get reads a string from the account's data.
func (l *linked) get(key string) string {
	value, _ := l.value(key).(string)
	return value
}

// value reads a value from the account's data.
func (l *linked) value(key string) any {
	l.lock.Lock()
	defer l.lock.Unlock()
	return l.data[key]
}

// set changes the account's data in memory; save writes it.
func (l *linked) set(key string, value any) {
	l.lock.Lock()
	defer l.lock.Unlock()
	if value == nil || value == "" {
		delete(l.data, key)
	} else {
		l.data[key] = value
	}
	if l.changed == nil {
		l.changed = map[string]bool{}
	}
	l.changed[key] = true
}

// take changes the account's data in memory to what its row holds already,
// a nil or empty value removing its key: no save writes them again.
func (l *linked) take(values map[string]any) {
	l.lock.Lock()
	defer l.lock.Unlock()
	for key, value := range values {
		if value == nil || value == "" {
			delete(l.data, key)
		} else {
			l.data[key] = value
		}
		delete(l.changed, key)
	}
}

// replace changes the account's data in memory to what a link wrote to its
// row, every key of it, a key the link left out going: no save writes them
// again.
func (l *linked) replace(data map[string]any) {
	l.lock.Lock()
	defer l.lock.Unlock()
	if l.data == nil {
		l.data = map[string]any{}
	}
	clear(l.data)
	maps.Copy(l.data, data)
	l.changed = nil
}

// save writes the keys changed since the last save to the account's row,
// leaving every other key as the row has it. A session saves on its own
// goroutine, where a panicking write would end the server, so a failed write
// is answered: the keys stay changed, for the next save to write. A copy of
// an account linked again since it was read, such as a session stopped by the
// link or a renewal under way, writes nothing: the row is written only while
// it holds the link the copy was read from (linked_store), so that what the
// copy holds of the old link, a credential renewed included, is never written
// over the new one, however the two fall.
func (l *linked) save() error {
	l.lock.Lock()
	changed := l.changed
	changes := map[string]any{}
	for key := range changed {
		changes[key] = l.data[key]
	}
	generation, _ := l.data["generation"].(string)
	l.changed = nil
	l.lock.Unlock()
	if len(changes) == 0 {
		return nil
	}
	written, err := db_user_brief(l.user, "user").account_data_swap(l.id, "generation", generation, changes)
	if err == nil && !written {
		debug("Linked %s account %s: linked again or removed since this copy was read, so nothing saved", l.kind, l.id)
		return fmt.Errorf("the account has been linked again or removed")
	}
	if err != nil {
		warn("Linked %s account %s: saving its data failed: %v", l.kind, l.id, err)
		l.lock.Lock()
		if l.changed == nil {
			l.changed = map[string]bool{}
		}
		for key := range changed {
			l.changed[key] = true
		}
		l.lock.Unlock()
	}
	return err
}

// store changes one key and writes it.
func (l *linked) store(key string, value any) error {
	l.set(key, value)
	return l.save()
}

// linked_stores holds a lock for each user while linked_store finds or makes
// the row of an account linked.
var linked_stores sync.Map

// linked_store keeps a newly linked account: the row of the same kind and
// identifier is updated when the account was linked before, so a second link
// renews the credential and keeps the id apps hold, else a row is made. The
// credential a second link replaces is ended on its server as an unlink ends
// one (linked_supersede). The chat manager is started for a chat account.
// Returns the row, decoded.
func linked_store(user *User, kind string, profile *linked_profile, data map[string]any) map[string]any {
	db := db_user(user, "user")
	defer db.close()
	data["id"] = profile.ID
	data["url"] = profile.URL
	data["name"] = profile.Name
	data["avatar"] = profile.Avatar
	data["server"] = profile.Server
	delete(data, "hosted")
	delete(data, "error")
	// Found or made with the user's other links held off, so that two links
	// of one account at once make one row.
	id, previous := func() (string, map[string]any) {
		value, _ := linked_stores.LoadOrStore(user.UID, &sync.Mutex{})
		lock := value.(*sync.Mutex)
		lock.Lock()
		defer lock.Unlock()
		id := ""
		for _, row := range accounts_network(user, kind) {
			if !account_hosted_flag(row) && account_data(row)["id"] == profile.ID {
				id, _ = row["id"].(string)
			}
		}
		// A link of another session than the account holds is a generation
		// of its own, and a copy of the account read before it saves nothing
		// over it (save). One bringing the session the account has keeps the
		// generation, so a copy renewing that session meanwhile still saves.
		generation := func(previous map[string]any) {
			generation := uid()
			if previous != nil && linked_continued(kind, previous, data) {
				generation, _ = previous["generation"].(string)
			}
			data["generation"] = generation
			if generation == "" {
				delete(data, "generation")
			}
		}
		if id == "" {
			generation(nil)
			id = uid()
			db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, ?, ?, ?, ?, ?)", id, kind, profile.Name, profile.Address, json_encode(data), now(), now())
			return id, nil
		}
		// What is ended (linked_supersede) is what the write replaced: the
		// row is read again and written in one transaction holding the write
		// lock, so a copy renewing its session in between saves before the
		// read, and its new credential is ended, or after the write, onto a
		// generation it no longer holds.
		previous, err := linked_replace(db, id, kind, profile.Name, profile.Address, data, generation)
		// A failure ends the request with the server's error, as the write
		// it replaces did (exec), and nothing is ended or started.
		must(err)
		return id, previous
	}()
	// A Matrix account's open encryption device takes up the new sign-in
	// before the one it replaces is ended.
	if kind == "matrix" && previous != nil {
		encryption_relinked(user, id, data)
	}
	// Before the new Mastodon registration is recorded, while the linked
	// table still cites the old one and the trim keeps its secret, which
	// revokes the token replaced.
	linked_supersede(user, id, kind, previous, data)
	if kind == "mastodon" {
		mastodon_issued(user, id, data)
	}
	row, _ := db.row("select id, type, label, identifier, data, created, verified, enabled, \"default\", device from accounts where id=?", id)
	if l := linked_from(user, row); l != nil && linked_held(kind) {
		linked_stop(user.UID, id)
		linked_start(l)
	}
	return row
}

// linked_replace writes a second link's data over account id's in one
// transaction that takes the write lock before it reads, settling the new
// data's generation from the data it replaces (generation) between the two.
// It answers the data replaced, none where the account was unlinked since it
// was found and is linked again under the same id.
func linked_replace(db *DB, id string, kind string, name string, address string, data map[string]any, generation func(map[string]any)) (map[string]any, error) {
	// An absent user's handle has nowhere to write (exec).
	if db.absent {
		generation(nil)
		return nil, nil
	}
	tx, err := db.internal.BeginTxx(context.Background(), db_transaction_options)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var held string
	if err := tx.Get(&held, "select coalesce(data, '') from accounts where id=?", id); errors.Is(err, sql.ErrNoRows) {
		// Unlinked since it was found: linked afresh.
		generation(nil)
		if _, err := tx.Exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, ?, ?, ?, ?, ?)", id, kind, name, address, json_encode(data), now(), now()); err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	} else if err != nil {
		return nil, err
	}
	previous := account_data(map[string]any{"data": held})
	generation(previous)
	linked_carry(kind, previous, data)
	if _, err := tx.Exec("update accounts set identifier=?, data=?, verified=?, enabled=1 where id=?", address, json_encode(data), now(), id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return previous, nil
}

// linked_kept are the keys of an account's data that hold its state rather
// than its credential: the conversations the user hid, the XMPP rooms joined
// and left and the archive read so far, and the Mastodon notifications read.
var linked_kept = []string{"hidden", "rooms", "withdrawals", "archive", "position"}

// linked_carry carries into a second link's data the state the account's
// data held (linked_kept), which a link does not bring, so linking again
// loses none of it. A Matrix sync position is the device's, so it goes on
// only where the device does (linked_continued).
func linked_carry(kind string, previous map[string]any, data map[string]any) {
	kept := linked_kept
	if kind == "matrix" && linked_continued(kind, previous, data) {
		kept = append(slices.Clone(kept), "since")
	}
	for _, key := range kept {
		if _, brought := data[key]; brought {
			continue
		}
		if value, held := previous[key]; held {
			data[key] = value
		}
	}
}

// linked_endings counts the replaced credentials still being ended
// (linked_supersede), which a test waits for before its servers and
// databases go.
var linked_endings sync.WaitGroup

// linked_supersede ends on its server the credential a second link of an
// account replaced, with what an unlink ends one with (linked_forget), best
// effort and within ten seconds: a Mastodon token is revoked with the
// registration that issued it, a Bluesky session is revoked or deleted, and a
// Lemmy sign-in or a Matrix device is logged out. previous is the account's
// data before the link, nil for an account first linked, and data what the
// link brought: where that is the session the account already had, nothing
// is ended (linked_continued). The session using the credential is stopped
// first, so that it does not take the ending for the server signing the
// account out. The ending runs on its own goroutine, so the link does not
// wait on the old credential's server, with what it ends read now, before
// anything else changes: previous, and a Mastodon registration's secret. It
// acts under no account id, so one renewed on its way to being ended is
// written to no row (save).
//
// A Matrix link signs in as the device the account already is (matrix_link),
// whose earlier tokens the server ends itself, so a device is ended only
// where the server made another. The device the account's encryption acts
// as (encryption_open) is never ended, nor any where that cannot be read:
// logging it out would take away the keys the account encrypts with.
func linked_supersede(user *User, id string, kind string, previous map[string]any, data map[string]any) {
	if previous == nil || linked_continued(kind, previous, data) {
		return
	}
	var end func(context.Context, *linked)
	switch kind {
	case "mastodon":
		server, _ := previous["server"].(string)
		client, _ := previous["client"].(string)
		secret := mastodon_secret(server, client)
		end = func(ctx context.Context, l *linked) {
			mastodon_token_revoke(ctx, l.user, server, client, secret, l.get("token"))
		}
	case "bluesky":
		end = bluesky_forget
	case "lemmy":
		end = lemmy_logout
	case "matrix":
		device, _ := previous["device"].(string)
		acting, err := encryption_device_read(user, id)
		if device == "" || err != nil || device == acting {
			return
		}
		end = matrix_logout
	}
	if end == nil {
		return
	}
	linked_stop(user.UID, id)
	l := &linked{user: user, kind: kind, data: previous}
	linked_endings.Add(1)
	go guard("linked supersede", nil, func() {
		defer linked_endings.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		end(ctx, l)
	})
}

// linked_continued reports whether what a second link of an account brought
// is the session the account already had, which ending would end the new
// credential too: the same token; the same Matrix device at the same client
// interface, signed in again (matrix_link), whose logout would sign out the
// new sign-in with it and
// whose earlier tokens the server ended as it did; or the same Bluesky
// session with its tokens renewed, which keeps its refresh token until that
// is next used, and under OAuth its key for as long as it lasts.
func linked_continued(kind string, previous map[string]any, data map[string]any) bool {
	same := func(key string) bool {
		held, _ := previous[key].(string)
		brought, _ := data[key].(string)
		return held != "" && held == brought
	}
	if same("token") {
		return true
	}
	switch kind {
	case "matrix":
		return same("device") && same("base")
	case "bluesky":
		return same("refresh") || (previous["oauth"] == true && data["oauth"] == true && same("key"))
	}
	return false
}

// linked_signin makes a Mastodon or Bluesky account the user has signed in to
// Mochi with a way to sign in (network_login_apply). A link alone never makes
// one: its consent lets Mochi act on the remote account, not the remote
// account, its server's operator or whoever later takes it over act on Mochi.
// An identity another user already signs in with stays theirs, and a user's
// own is left as it is. It is removed where the user's sign-in methods are
// listed, or with the account as it is unlinked (linked_signin_end), each with
// the guard against removing the last. Taken in one statement, so of two
// sign-ins racing for one identity exactly one has it; answers whether the
// identity is now the user's, or whether there is none to hold.
func linked_signin(user *User, kind string, profile *linked_profile) bool {
	if !linked_signs_in(kind) {
		return true
	}
	subject := linked_subject(kind, profile)
	if subject == "" {
		return true
	}
	users := db_open("db/users.db")
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, ?, ?, ?, 1, ?, ?) on conflict(provider, subject) do nothing",
		user.UID, kind, subject, user.Username, profile.Name, now())
	holder, _ := users.row("select user from oauth where provider=? and subject=?", kind, subject)
	return row_string(holder, "user") == user.UID
}

// linked_signin_end takes away, as a linked Mastodon or Bluesky account is
// unlinked, the sign-in the user holds with it (linked_signin): the link and
// the sign-in go together. A sign-in that is the user's last way in stays, under the guard
// unlinking a sign-in has (api_user_oauth_unlink).
func linked_signin_end(l *linked) {
	subject := l.get("id")
	if !linked_signs_in(l.kind) || subject == "" {
		return
	}
	users := db_open("db/users.db")
	row, _ := users.row("select id from oauth where user=? and provider=? and subject=?", l.user.UID, l.kind, subject)
	if row == nil {
		return
	}
	if remaining, _ := users.exists("select 1 from oauth where user=? and not (provider=? and subject=?)", l.user.UID, l.kind, subject); !remaining && user_factor_removal_blocked(l.user, "oauth") != "" {
		info("Unlinking %s account %s for %s: its sign-in is the last way in, and stays", l.kind, subject, l.user.UID)
		return
	}
	users.exec("delete from oauth where user=? and provider=? and subject=?", l.user.UID, l.kind, subject)
	if id, ok := row["id"].(int64); ok {
		db_open("db/sessions.db").exec("delete from verifications where oauth=?", id)
	}
	audit_authentication_changed(l.user.Username, "oauth_unlinked_"+l.kind)
}

// linked_signs_in reports whether a linked account of a network is also a way
// to sign in.
func linked_signs_in(kind string) bool {
	return kind == "mastodon" || kind == "bluesky"
}

// linked_forget ends a linked account: the server is told where the protocol
// has a way to say so, and the chat session is stopped. The row is removed by
// the caller.
func linked_forget(ctx context.Context, l *linked) {
	// Core's OMEMO device leaves the account's lists while the session can
	// still say so.
	if l.kind == "xmpp" {
		omemo_withdraw(ctx, l.user, l.id)
	}
	// The session ends before the caller removes the account's rows: one
	// still starting would write its devices and keys again after them. None
	// starts again until the caller has (linked_removed): telling the server
	// may renew the account's sign-in, and a renewal or test meanwhile would
	// otherwise start one.
	linked_lock.Lock()
	linked_removing[linked_session_key(l.user.UID, l.id)] = true
	linked_lock.Unlock()
	linked_halt(l.user.UID, l.id)
	switch l.kind {
	case "matrix":
		matrix_logout(ctx, l)
	case "bluesky":
		bluesky_forget(ctx, l)
	case "mastodon":
		mastodon_unlink(ctx, l)
	case "lemmy":
		lemmy_logout(ctx, l)
	}
}

// === Linking ===

// provider_link is how an existing account of a provider is linked through a
// request: the provider's link as declared, except that a Bluesky account
// links by OAuth only where the request came by a domain that publishes the
// client document the remote server fetches (bluesky_client_base), and by app
// password elsewhere, and with no request.
func provider_link(p *Provider, c *gin.Context) *ProviderLink {
	if p.Link == nil {
		return nil
	}
	if p.Type == "bluesky" && bluesky_client_base(c) == "" {
		return &ProviderLink{Flow: "form", Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice.bsky.social"},
			{Name: "password", Label: "accounts.field.app", Type: "password", Required: true, Placeholder: "xxxx-xxxx-xxxx-xxxx"},
		}}
	}
	return p.Link
}

// mochi.account.link(type, target=..., scheme=..., challenge=..., ...fields) -> dict: Link an existing account on another network. A form provider (lemmy, xmpp, matrix, and bluesky where the request did not come over HTTPS by a domain the server serves) takes its fields, signs in to the server with them and returns the account as mochi.account.get does. An OAuth provider (mastodon, and bluesky where the request came over HTTPS by a domain the server serves) takes the server or the handle and returns {url}, a path on this server the browser visits at the top window; the remote server's consent returns the browser to target with linked=<account id>, or link_error=<code>. A native app passes its deep-link scheme and PKCE challenge as mochi.account.grant does, is answered {url, nonce}, and lands the link at the exchange
func api_account_link(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <type: string>, [target=...], [scheme=...], [challenge=...], fields...")
	}
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	kind, _ := sl.AsString(args[0])
	provider := provider_get(kind)
	if provider == nil || !linked_kind(kind) {
		return sl_error(fn, "unknown provider type %q", kind)
	}
	fields := map[string]string{}
	var target, scheme, challenge string
	for _, kv := range kwargs {
		key := string(kv[0].(sl.String))
		value, _ := sl.AsString(kv[1])
		switch key {
		case "target":
			target = value
		case "scheme":
			scheme = value
		case "challenge":
			challenge = value
		default:
			fields[key] = strings.TrimSpace(value)
		}
	}
	link := provider_link(provider, thread_request(t))
	for _, f := range link.Fields {
		if f.Required && fields[f.Name] == "" {
			return sl_error(fn, "required field %q is missing", f.Name)
		}
	}
	if link.Flow == "oauth" {
		return linked_oauth_begin(t, fn, user, kind, fields, target, scheme, challenge)
	}
	ctx, cancel := context.WithTimeout(thread_context(t), linked_timeout)
	defer cancel()
	var profile *linked_profile
	var data map[string]any
	var err error
	switch kind {
	case "lemmy":
		profile, data, err = lemmy_link(ctx, user, fields)
	case "bluesky":
		profile, data, err = bluesky_link_password(ctx, user, fields)
	case "matrix":
		var release func()
		profile, data, release, err = matrix_link(ctx, user, fields)
		if release != nil {
			defer release()
		}
	case "xmpp":
		profile, data, err = xmpp_link(ctx, user, fields)
	}
	if err != nil {
		return sl_error(fn, "%v", linked_refusal(kind, err))
	}
	return sl_encode(account_present(user, linked_store(user, kind, profile, data))), nil
}

// linked_refusal is a link that did not go through: the user's own server said
// no, could not be reached or answered something else, and the user is told so
// with its reason. A limiter's refusal keeps its own answer.
func linked_refusal(kind string, err error) error {
	var limit *RateLimitError
	if errors.As(err, &limit) {
		return err
	}
	return refuse(http.StatusBadGateway, "errors.link_failed", map[string]any{"reason": err.Error()}).named("network", "account.display."+kind)
}

// linked_fault is a failure of this server's own while an account on another
// network signs in or is linked, as against anything the account's server did
// or was not: the one kind the administrator is mailed about
// (linked_consent_failed).
type linked_fault struct {
	err error
}

func (f *linked_fault) Error() string {
	return f.err.Error()
}

func (f *linked_fault) Unwrap() error {
	return f.err
}

// linked_consent_failed logs a consent with an account on another network that
// came to nothing, naming the server or handle it was with. Somebody chose
// that name, signed in or not, so a server that is no such server, cannot be
// reached, is blocked or refuses is not a warning, which mails the
// administrator; only a linked_fault is. The name and the server's answer are
// others' text, escaped to one line. No error means the server answered with
// no account.
func linked_consent_failed(doing string, kind string, name string, err error) {
	if err == nil {
		err = fmt.Errorf("the server named no account")
	}
	name, reason := log_escape(linked_name(name)), log_escape(err.Error())
	var fault *linked_fault
	if errors.As(err, &fault) {
		warn("%s a %s account (%s): %s", doing, kind, name, reason)
		return
	}
	info("%s a %s account (%s): %s", doing, kind, name, reason)
}

// linked_name is the server or handle somebody typed as it is shown back: the
// host read from it where it names one (mastodon_host), else as typed, and no
// longer than a host can be.
func linked_name(typed string) string {
	if host, err := mastodon_host(typed); err == nil {
		return host
	}
	typed = strings.TrimSpace(typed)
	if len(typed) > 253 {
		typed = strings.ToValidUTF8(typed[:253], "")
	}
	return typed
}

// linked_reason is what went wrong as the person signing in is told it: the
// failure's own text, without the request net/http puts before it or the
// resolver a name was looked up with.
func linked_reason(err error) string {
	var missing *net.DNSError
	if errors.As(err, &missing) {
		return missing.Err
	}
	var request *url.Error
	if errors.As(err, &request) {
		return request.Err.Error()
	}
	return path_scrub(err.Error())
}

// linked_oauth_begin starts the consent of a Mastodon or Bluesky server for a
// link: the ceremony is prepared, the protocol registers or pushes what it
// must and names the consent URL, and the ceremony is stored bound to the
// session as a grant's is.
func linked_oauth_begin(t *sl.Thread, fn *sl.Builtin, user *User, kind string, fields map[string]string, target, scheme, challenge string) (sl.Value, error) {
	action, _ := t.Local("action").(*Action)
	if action == nil || action.web == nil {
		return sl_error(fn, "no request context")
	}
	mode := "account"
	if scheme != "" || challenge != "" {
		if !oauth_valid_mobile_scheme(scheme) {
			return sl_error(fn, "invalid scheme")
		}
		if len(challenge) < 32 || len(challenge) > 128 {
			return sl_error(fn, "invalid challenge")
		}
		mode = "mobile"
	}
	if redirect_local(target) == "" {
		return sl_error(fn, "invalid target")
	}
	provider, ok := oauth_providers()[kind]
	if !ok || !oauth_enabled(kind) {
		return sl_error(fn, "unknown provider")
	}
	ctx, cancel := context.WithTimeout(thread_context(t), linked_timeout)
	defer cancel()
	state, st := oauth_ceremony_prepare(action.web, kind, user.UID, target, mode, scheme, challenge, "")
	// A network provider has no callback on a host the server does not answer
	// for (oauth_redirect), and nothing is registered or pushed for one.
	if st.Redirect == "" {
		return sl_error(fn, "%v", refuse(http.StatusNotFound, "errors.unknown_provider", nil))
	}
	var err error
	switch kind {
	case "mastodon":
		err = mastodon_prepare(ctx, user, st, fields["server"])
	case "bluesky":
		err = bluesky_prepare(ctx, user, st, fields["handle"], bluesky_client_base(action.web))
	}
	if err != nil {
		return sl_error(fn, "%v", linked_refusal(kind, err))
	}
	url, returned, err := oauth_ceremony_begin(action.web, provider, kind, user.UID, state, st)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if mode == "mobile" {
		return sl_encode(map[string]any{"url": url, "nonce": returned}), nil
	}
	return sl_encode(map[string]any{"url": url}), nil
}

// linked_callback completes a Mastodon or Bluesky consent: the protocol
// exchanges the code, reads the account and answers what to store. A web link
// stores it and sends the browser back to the target with the account's id; a
// native app's is stashed under its PKCE challenge and landed at the exchange,
// as a grant's is, since the callback's browser proves neither the app nor the
// user.
func linked_callback(c *gin.Context, kind string, st *oauth_state, user_id string, code string) {
	user := user_by_uid(user_id)
	if user == nil {
		linked_link_failed(c, st, "provider_error")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), linked_timeout)
	defer cancel()
	var profile *linked_profile
	var data map[string]any
	var err error
	switch kind {
	case "mastodon":
		profile, data, err = mastodon_callback(ctx, user, st, code)
	case "bluesky":
		profile, data, err = bluesky_callback(ctx, user, st, code, c.Query("iss"))
	}
	if err != nil {
		linked_consent_failed("Linking", kind, st.Server, err)
		linked_link_failed(c, st, "provider_error")
		return
	}
	if st.Mode == "mobile" {
		exchange, err := oauth_mobile_store(st.Challenge, map[string]any{
			"linked":  true,
			"user":    user_id,
			"kind":    kind,
			"profile": profile,
			"data":    data,
		})
		if err != nil {
			oauth_mobile_error_named(c, st, oauth_link_return, "server_error", nil)
			return
		}
		oauth_mobile_redirect_named(c, st, oauth_link_return, exchange, "", nil)
		return
	}
	row := linked_store(user, kind, profile, data)
	c.Redirect(http.StatusFound, linked_target(st.Target, "linked", row_string(row, "id")))
}

// linked_link_failed sends the browser, or the app, back with why the link
// did not happen.
func linked_link_failed(c *gin.Context, st *oauth_state, code string) {
	if st.Mode == "mobile" {
		oauth_mobile_error_named(c, st, oauth_link_return, code, nil)
		return
	}
	c.Redirect(http.StatusFound, linked_target(st.Target, "link_error", code))
}

// linked_target is the app's target with one query parameter added.
func linked_target(target string, key string, value string) string {
	target = redirect_local(target)
	if target == "" {
		target = "/"
	}
	sep := "?"
	if strings.Contains(target, "?") {
		sep = "&"
	}
	return target + sep + key + "=" + url.QueryEscape(value)
}

// linked_exchange lands the link a native app began, once the PKCE verifier
// has proved the app and the bearer token the user. Answers {linked: <id>}.
func linked_exchange(c *gin.Context, data map[string]any) {
	link_user, _ := data["user"].(string)
	kind, _ := data["kind"].(string)
	stored, _ := data["data"].(map[string]any)
	var profile linked_profile
	if raw, err := json.Marshal(data["profile"]); err == nil {
		json.Unmarshal(raw, &profile)
	}
	if link_user == "" || !linked_kind(kind) || stored == nil || profile.ID == "" {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	token := strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer ")
	if token == "" {
		respond_error(c, http.StatusUnauthorized, "not_authenticated", "errors.not_authenticated", nil)
		return
	}
	uid, _, err := jwt_verify(token)
	if err != nil || uid == "" || uid != link_user {
		audit_login_failed(link_user, rate_limit_client_ip(c), "oauth_link_user_mismatch")
		respond_error(c, http.StatusForbidden, "link_user_mismatch", "errors.link_user_mismatch", nil)
		return
	}
	user := user_by_uid(link_user)
	if user == nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	row := linked_store(user, kind, &profile, stored)
	c.JSON(http.StatusOK, map[string]any{"linked": row_string(row, "id")})
}

// === Signing in to Mochi with an account on another network ===
//
// A Mastodon or Bluesky account signs its holder in to Mochi: the login page
// begins the same consent a link does, with no user yet, and the callback
// completes it in the protocol. An identity seen before signs its user in and
// refreshes the linked account's credential. A new one, where sign-up is open,
// is kept for ten minutes as a pending identity while the browser goes to the
// login page to give an email address, which the code sent to it proves; the
// login that follows - by that code or any other factor - creates or names the
// user, and the identity joins them as a linked account and as a way to sign
// in. The provider's email is never trusted for this (decision 6): the user
// proves the address themselves.
//
// A native app signs in the same way, with the mobile mode, scheme and PKCE
// challenge an ordinary provider's sign-in takes. Its callback ends on the page
// a mobile sign-in shows (oauth_mobile_confirm), whose button sends the app a
// one-time exchange code. For an identity seen before the exchange makes the
// session, as for any provider; for a new one it keeps the pending identity,
// only now that the app's verifier has proved the app that began the sign-in,
// and answers {pending, network, token}. The app holds no cookie, so its login
// carries the token in the body in the cookie's place (network_login_carry).
// The token is bound to the PKCE challenge the exchange proved: it joins only
// beside that challenge's verifier, so whoever reads the token alone gains
// nothing. A browser's pending identity, named by its cookie, has no verifier
// to be bound to.

const network_login_cookie = "mochi_network"
const network_login_lifetime = 600

// network_login_grace is how long the browser keeps the cookie naming a
// pending identity past the identity's own lifetime, so a login made after it
// lapsed still carries it and is answered that it was not joined, rather than
// carrying nothing and being told nothing.
const network_login_grace = 3600

// network_login_offered reports whether a network's accounts may sign users
// in here: while sign-in through other providers is allowed; for Mastodon on
// a host with a callback (oauth_redirect; with no request, anywhere), and for
// Bluesky only where its client document is published for the request
// (bluesky_offered; with no request, on some domain), since its consent is by
// OAuth as a link's is.
func network_login_offered(name string, c *gin.Context) bool {
	if !oauth_enabled(name) || !auth_method_allowed("oauth") {
		return false
	}
	switch name {
	case "mastodon":
		return c == nil || oauth_redirect(c, name) != ""
	case "bluesky":
		return bluesky_offered(c)
	}
	return false
}

// network_login_begin starts a sign-in: the ceremony is prepared as a web
// login's is, bound to the browser, or as a native app's is, bound to its PKCE
// challenge, the mode being "" or "mobile" (web_oauth_begin checks which); the
// protocol registers or pushes what it must with no user yet, and the browser
// is sent to the server's consent. A native app is answered the return nonce
// beside it. The server or handle is the visitor's choice, with no user
// signed in, so the protocol's requests are a stranger's (network_stranger),
// charged to the visitor's address's share, and one it cannot begin with is
// answered with what is wrong with it (network_login_failed).
func network_login_begin(c *gin.Context, provider *oauth_provider, target string, mode string, scheme string, challenge string, server string, handle string) {
	ctx, cancel := context.WithTimeout(network_stranger(context.Background(), rate_limit_client_ip(c)), linked_timeout)
	defer cancel()
	state, st := oauth_ceremony_prepare(c, provider.name, "", target, mode, scheme, challenge, "")
	var err error
	name := server
	switch provider.network {
	case "mastodon":
		if strings.TrimSpace(server) == "" {
			respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			return
		}
		err = mastodon_prepare(ctx, nil, st, server)
	case "bluesky":
		if strings.TrimSpace(handle) == "" {
			respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			return
		}
		name = handle
		err = bluesky_prepare(ctx, nil, st, handle, bluesky_client_base(c))
	}
	returned := ""
	if err == nil {
		if _, returned, err = oauth_ceremony_begin(c, provider, provider.name, "", state, st); err != nil {
			err = &linked_fault{err}
		}
	}
	if err != nil {
		linked_consent_failed("Signing in with", provider.name, name, err)
		network_login_failed(c, name, err)
		return
	}
	if mode == "mobile" {
		c.JSON(http.StatusOK, gin.H{"url": st.Consent, "nonce": returned})
		return
	}
	c.JSON(http.StatusOK, gin.H{"url": st.Consent})
}

// network_login_failed answers a sign-in that could not begin with the server
// or handle the visitor named and the reason, so a mistyped one can be put
// right. A limiter's refusal keeps its own answer.
func network_login_failed(c *gin.Context, name string, err error) {
	var limit *RateLimitError
	if errors.As(err, &limit) {
		if limit.Retry > 0 {
			c.Header("Retry-After", strconv.Itoa(limit.Retry))
		}
		respond_error(c, http.StatusTooManyRequests, "rate_limit_exceeded_please_try_again_later", "errors.rate_limit_exceeded", nil)
		return
	}
	respond_error(c, http.StatusBadGateway, "provider_unavailable", "errors.login_failed", map[string]any{"name": linked_name(name), "reason": linked_reason(err)})
}

// linked_reauthentication_begin starts a step-up through a Mastodon or
// Bluesky account linked as a way to sign in: the ceremony is the user's own,
// in the step-up mode, and the consent is on the server of the account they
// linked, which its identity names (a Mastodon account's address lies on its
// server; a Bluesky DID resolves to its PDS). A user who linked more than one
// account of the network is sent to the latest; the callback accepts any of
// theirs. It answers the consent and the nonce a native app's return carries,
// or a refusal with the reason the account's server could not be asked.
func linked_reauthentication_begin(c *gin.Context, provider *oauth_provider, user *User, challenge string, session string, scheme string) (string, string, error) {
	row, _ := db_open("db/users.db").row("select subject from oauth where user=? and provider=? order by id desc limit 1", user.UID, provider.name)
	subject := row_string(row, "subject")
	if subject == "" {
		return "", "", fmt.Errorf("provider not linked")
	}
	ctx, cancel := context.WithTimeout(context.Background(), linked_timeout)
	defer cancel()
	state, st := oauth_ceremony_prepare(c, provider.name, user.UID, "", "reauthentication", scheme, challenge, "")
	st.Session = session
	var err error
	switch provider.network {
	case "mastodon":
		address, perr := url.Parse(subject)
		if perr != nil || address.Host == "" {
			err = fmt.Errorf("the linked account names no server")
		} else {
			err = mastodon_prepare(ctx, user, st, address.Host)
		}
	case "bluesky":
		err = bluesky_prepare(ctx, user, st, subject, bluesky_client_base(c))
	default:
		return "", "", fmt.Errorf("unknown provider")
	}
	if err != nil {
		linked_consent_failed("Step-up with", provider.network, subject, err)
		var limit *RateLimitError
		if errors.As(err, &limit) {
			return "", "", err
		}
		return "", "", refuse(http.StatusBadGateway, "errors.login_failed", map[string]any{"reason": linked_reason(err)}).named("name", "account.display."+provider.network)
	}
	return oauth_ceremony_begin(c, provider, provider.name, user.UID, state, st)
}

// linked_reauthenticate completes a step-up through a Mastodon or Bluesky
// account once its server has consented: the account must be one the user
// linked as a way to sign in, as an OIDC step-up's identity must
// (oauth_reauthenticate), and the proof is bound to the session that began
// the step-up on its own device as an OIDC step-up's is
// (oauth_reauthentication_complete). Anything else, a refusal included,
// proves nothing.
func linked_reauthenticate(c *gin.Context, kind string, st *oauth_state, user_id string, code string, refused string) {
	user := user_by_uid(user_id)
	if user == nil || refused != "" {
		oauth_reauthentication_refused(c, st)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), linked_timeout)
	defer cancel()
	var profile *linked_profile
	var data map[string]any
	var err error
	switch kind {
	case "mastodon":
		profile, data, err = mastodon_callback(ctx, user, st, code)
	case "bluesky":
		profile, data, err = bluesky_callback(ctx, user, st, code, c.Query("iss"))
	default:
		err = fmt.Errorf("unknown provider")
	}
	// A step-up proves the account and keeps nothing, so the credential the
	// exchange minted is ended on the account's server, proved or not.
	if data != nil {
		defer linked_reauthentication_discard(ctx, user, kind, st, data)
	}
	if err != nil || profile == nil || profile.ID == "" {
		linked_consent_failed("Step-up with", kind, st.Server, err)
		oauth_reauthentication_refused(c, st)
		return
	}
	subject := linked_subject(kind, profile)
	users := db_open("db/users.db")
	owned := oauth_reauthentication_owned(users, kind, subject, user)
	if owned {
		users.exec("update oauth set name=? where provider=? and subject=? and name!=?", profile.Name, kind, subject, profile.Name)
	}
	oauth_reauthentication_complete(c, users, kind, subject, user, st, owned)
}

// linked_reauthentication_discard revokes the credential a step-up's exchange
// minted, best effort: a Mastodon access token, or a Bluesky OAuth session.
func linked_reauthentication_discard(ctx context.Context, user *User, kind string, st *oauth_state, data map[string]any) {
	switch kind {
	case "mastodon":
		token, _ := data["token"].(string)
		mastodon_revoke(ctx, user, st.Server, st.Client, token)
	case "bluesky":
		bluesky_forget(ctx, &linked{user: user, kind: kind, data: data})
	}
}

// linked_subject is the identity a sign-in is keyed by: the account's
// permanent identifier on its network, its actor URI on the fediverse and its
// DID on Bluesky, which outlive a change of handle.
func linked_subject(kind string, profile *linked_profile) string {
	return profile.ID
}

// linked_login completes a sign-in once the account's server has consented.
// A native app's is completed through the page a mobile sign-in shows and the
// app's exchange, and is refused to the app's scheme.
func linked_login(c *gin.Context, kind string, st *oauth_state, code string) {
	ctx, cancel := context.WithTimeout(context.Background(), linked_timeout)
	defer cancel()
	var profile *linked_profile
	var data map[string]any
	var err error
	switch kind {
	case "mastodon":
		profile, data, err = mastodon_callback(ctx, nil, st, code)
	case "bluesky":
		profile, data, err = bluesky_callback(ctx, nil, st, code, c.Query("iss"))
	}
	if err != nil || profile == nil || profile.ID == "" {
		linked_consent_failed("Signing in with", kind, st.Server, err)
		network_login_refuse(c, st, "provider_error")
		return
	}
	subject := linked_subject(kind, profile)
	users := db_open("db/users.db")
	if row, _ := users.row("select user from oauth where provider=? and subject=?", kind, subject); row != nil {
		uid := row_string(row, "user")
		user := user_entering(uid)
		if user == nil {
			if user_suspended(uid) {
				audit_login_failed(profile.Address, rate_limit_client_ip(c), "suspended")
				network_login_refuse(c, st, "suspended")
				return
			}
			audit_login_failed(profile.Address, rate_limit_client_ip(c), "oauth_user_missing")
			network_login_refuse(c, st, "provider_error")
			return
		}
		if !user_method_allowed(user, "oauth") {
			audit_login_failed(user.Username, rate_limit_client_ip(c), "oauth_disabled")
			network_login_refuse(c, st, "oauth_disallowed")
			return
		}
		linked_store(user, kind, profile, data)
		users.exec("update oauth set name=? where provider=? and subject=?", profile.Name, kind, subject)
		if st.Mode == "mobile" {
			oauth_mobile_login_complete(c, st, user)
			return
		}
		oauth_login_complete(c, user, st.Target)
		return
	}
	// The identity waits for the user to prove a login, which joins it to
	// them (network_login_apply), even where signup is closed: an existing
	// user adds the account as a way to sign in, and only making a new user
	// is refused, where signup itself refuses it.
	pending := map[string]any{"kind": kind, "subject": subject, "profile": profile, "data": data}
	if st.Mode == "mobile" {
		// Kept only at the exchange, once the app's verifier has proved the
		// app that began the sign-in; until then the page and the exchange
		// code hold it. The page names the account, as there is no user yet.
		name := profile.Address
		if name == "" {
			name = profile.Name
		}
		oauth_mobile_confirm_page(c, st, "", name, request_language(c, nil), map[string]any{"pending": pending})
		return
	}
	pending["target"] = st.Target
	network_login_set(c, network_login_keep(pending))
	c.Redirect(http.StatusFound, app_login_route("")+"?network="+kind)
}

// network_login_refuse ends a sign-in with an account on another network,
// saying why: the browser goes to the login page, and a native app is sent
// back to its scheme with the code, as for an ordinary provider.
func network_login_refuse(c *gin.Context, st *oauth_state, code string) {
	if st.Mode == "mobile" {
		oauth_mobile_error(c, st, code, nil)
		return
	}
	oauth_error_redirect(c, code, nil)
}

// network_login_keep keeps a pending identity for the login that follows, for
// network_login_lifetime, and answers its id: the value of the browser's
// cookie, or the token a native app's login carries.
func network_login_keep(pending map[string]any) string {
	id := random_alphanumeric(32)
	db_open("db/sessions.db").exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'network_login', '', ?, ?, ?)",
		id, []byte(id), json_encode(pending), now()+network_login_lifetime)
	return id
}

// network_login_exchange keeps the pending identity a native app's sign-in
// reached, now that the PKCE verifier (checked by the caller) has proved the
// app that began it, and hands the app the token its login then carries in
// place of the browser's cookie. The identity is kept bound to challenge, the
// one the exchange's verifier proved, and joins only a login carrying that
// verifier as well (network_login_join). Answers {pending, network, token};
// no session is made.
func network_login_exchange(c *gin.Context, pending map[string]any, challenge string) {
	kind, _ := pending["kind"].(string)
	subject, _ := pending["subject"].(string)
	if !linked_signs_in(kind) || subject == "" || challenge == "" {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	pending["challenge"] = challenge
	c.JSON(http.StatusOK, gin.H{"pending": true, "network": kind, "token": network_login_keep(pending)})
}

// network_login_carry holds, for the session the request may establish, the
// pending identity's token a native app's login sent in its body, and proof,
// the verifier of the challenge the token is bound to: the app has no cookie
// to keep them in (network_login_exchange). Every login completion that
// establishes a session calls it with its body's network and proof fields
// before it makes or signs in anyone, and stops if it answers false: the
// token names a waiting identity bound to a challenge proof is not the
// verifier of, and the login has been refused. Going on would sign the user
// in, or make them, without joining the identity and without saying so, as
// for an app from before the binding, which sends no proof. The identity
// waits on for the app that holds it.
func network_login_carry(c *gin.Context, token string, proof string, join bool) bool {
	// The browser's own pending identity joins only a login the user asked to
	// join it to: the login page sends join with each sign-in it makes while
	// it shows the notice, and network_login_apply joins nothing without it.
	if join {
		c.Set("network_login_join", true)
	}
	if token == "" {
		return true
	}
	if pending := network_login_waiting(token); pending != nil && !pending.proves(proof) {
		name := resolve_core_label(request_language(c, web_user(c)), "account.display."+pending.Kind, nil)
		respond_error(c, http.StatusForbidden, "app_update_required", "errors.app_update_required", map[string]any{"network": name})
		return false
	}
	c.Set("network_login", token)
	c.Set("network_login_proof", proof)
	return true
}

// network_login_set keeps the pending identity's id with the browser for the
// login that follows, as a credential (web_credentials): one another host
// tossed in would join its identity to whoever signs in next. Lax, as the
// binding cookie is: the login page is reached by a redirect from the
// account's server. It outlives the identity (network_login_grace): the
// identity's own lifetime decides whether it joins.
func network_login_set(c *gin.Context, id string) {
	web_cookie_write(c, network_login_cookie, id, network_login_lifetime+network_login_grace)
}

// network_login_unset clears the pending identity's cookie.
func network_login_unset(c *gin.Context) {
	web_cookie_unset(c, network_login_cookie)
}

// network_login_apply joins a pending identity to the user a login has just
// proved (auth_establish_session): the identity becomes a way to sign in and
// the account a linked account, and the ceremony is spent. The identity is the
// one the browser's cookie names, or the one whose token a native app's login
// carried (network_login_carry), with the proof it carried beside it; without
// either nothing happens. Where the login carried one, whether it joined is
// kept on the request for the login's answer (network_login_answer): one that
// did not, having expired or been spent, or being another user's, leaves the
// login made all the same, and the answer says so, naming the network of one
// that did not join where the login carried two.
func network_login_apply(c *gin.Context, user *User) {
	if user == nil {
		return
	}
	carried, joined, missed, named := false, true, "", ""
	join := func(id string, proof string) {
		carried = true
		done, kind := network_login_join(user, id, proof)
		if done {
			if named == "" {
				named = kind
			}
			return
		}
		joined = false
		if missed == "" {
			missed = kind
		}
	}
	// The cookie's identity joins only a login that asked for it (join, by
	// network_login_carry or a provider ceremony begun with it): one any
	// other sign-in in the browser made would hand the identity to whoever
	// signed in there next. It is cleared either way.
	if id := web_cookie_get(c, network_login_cookie, ""); id != "" {
		network_login_unset(c)
		if c.GetBool("network_login_join") {
			join(id, "")
		}
	}
	if token := c.GetString("network_login"); token != "" {
		join(token, c.GetString("network_login_proof"))
	}
	if carried {
		c.Set("network_login_joined", joined)
		network := named
		if !joined {
			network = missed
		}
		if network != "" {
			c.Set("network_login_network", network)
		}
	}
}

// network_login_answer adds to a login's JSON answer whether the pending
// identity it carried joined the user it proved (network_login_apply): joined
// true or false, and no key where it carried none; and network, the
// identity's network where it was read. A native app holding the identity
// tells the user, once signed in, that an account the login did not add was
// not added; a browser, whose cookie names the last identity any of its tabs
// began, also that one a tab held was not, where another tab's was joined in
// its place. A browser's redirect has no answer, and goes by the login page
// to be told (network_login_redirect).
func network_login_answer(c *gin.Context, answer gin.H) {
	if joined, carried := c.Get("network_login_joined"); carried {
		answer["joined"] = joined
		if network := c.GetString("network_login_network"); network != "" {
			answer["network"] = network
		}
	}
}

// network_login_redirect is where a browser's login made by redirect
// (auth_redirect_login) goes in place of target when it carried a pending
// identity: the login page, which spends what the tab held and says, as for a
// login answered in JSON (network_login_answer), that an account was not
// added - the one carried, not joined (missed, its network or "network"
// where it was not read), or the tab's own where another tab's was joined in
// its place (joined, the network joined) - and then goes on to target. It is
// target where the login carried nothing.
func network_login_redirect(c *gin.Context, target string) string {
	joined, carried := c.Get("network_login_joined")
	if !carried {
		return target
	}
	network := c.GetString("network_login_network")
	key := "joined"
	if joined != true {
		key = "missed"
		if network == "" {
			network = "network"
		}
	} else if network == "" {
		return target
	}
	page := app_login_route("") + "?" + key + "=" + url.QueryEscape(network)
	if target != app_login_route("identity") {
		page += "&redirect=" + url.QueryEscape(target)
	}
	return page
}

// network_login_pending is a pending identity as network_login_keep kept it:
// the account, its profile and credential, and for a native app's the
// challenge it is bound to (network_login_exchange).
type network_login_pending struct {
	Kind      string         `json:"kind"`
	Subject   string         `json:"subject"`
	Profile   linked_profile `json:"profile"`
	Data      map[string]any `json:"data"`
	Challenge string         `json:"challenge"`
}

// network_login_waiting reads the pending identity id names, if it is still
// waiting and whole enough to join; nil otherwise.
func network_login_waiting(id string) *network_login_pending {
	row, _ := db_open("db/sessions.db").row("select data from ceremonies where id=? and type='network_login' and user='' and expires>?", id, now())
	if row == nil {
		return nil
	}
	var pending network_login_pending
	if err := json.Unmarshal([]byte(row_string(row, "data")), &pending); err != nil || !linked_kind(pending.Kind) || pending.Subject == "" || pending.Profile.ID == "" || pending.Data == nil {
		return nil
	}
	return &pending
}

// proves reports whether proof is the verifier of the challenge the identity
// is bound to; any proof, or none, does for one bound to none, as a
// browser's is.
func (p *network_login_pending) proves(proof string) bool {
	return p.Challenge == "" || subtle.ConstantTimeCompare([]byte(oauth_challenge(proof)), []byte(p.Challenge)) == 1
}

// network_login_join joins the pending identity id names, if it is still
// waiting, to user, spending it. A native app's, kept bound to the challenge
// its exchange proved (network_login_exchange), joins only with proof, the
// challenge's verifier: without it, or with another, nothing happens and the
// identity waits on for the app that holds it. A browser's cookie carries no
// proof, so an app's token set as the cookie joins nothing either; a
// browser's own identity, kept with no challenge, joins by its cookie alone.
// It answers whether the identity joined user: not for one past its lifetime
// or spent, one whose proof is wanting, or one another user holds; and the
// identity's network where it was read, none for one gone or unproved.
func network_login_join(user *User, id string, proof string) (bool, string) {
	sessions := db_open("db/sessions.db")
	pending := network_login_waiting(id)
	if pending == nil {
		// One this user's own login joined already is answered joined
		// again: a login whose answer its client never heard, and sends
		// again carrying the same identity.
		row, _ := sessions.row("select data from ceremonies where id=? and type='network_login' and user=? and expires>?", id, user.UID, now())
		var joined struct {
			Kind   string `json:"kind"`
			Joined bool   `json:"joined"`
		}
		if row != nil && json.Unmarshal([]byte(row_string(row, "data")), &joined) == nil && joined.Joined && linked_kind(joined.Kind) {
			return true, joined.Kind
		}
		return false, ""
	}
	if !pending.proves(proof) {
		return false, ""
	}
	// Spent by the login that takes it: of two racing, only one goes on. The
	// claim keeps the row as the user's who took it, its credential dropped,
	// and only the network kept; it is the record of a join (below) only once
	// the identity is the user's.
	claimed, _ := sessions.row("update ceremonies set user=?, data=? where id=? and type='network_login' and user='' and expires>? returning id", user.UID, json_encode(map[string]any{"kind": pending.Kind}), id, now())
	if claimed == nil {
		return false, pending.Kind
	}
	// As the user signed in with the identity, it becomes a way to sign in,
	// claimed before anything else so that of two sign-ins racing for it one
	// has it; one another user holds joins nobody, and only its holder has the
	// account linked, so the claim goes.
	if !linked_signin(user, pending.Kind, &pending.Profile) {
		sessions.exec("delete from ceremonies where id=? and type='network_login'", id)
		return false, pending.Kind
	}
	linked_store(user, pending.Kind, &pending.Profile, pending.Data)
	// The record of the join, for a login whose answer its client never heard
	// and sends again carrying the same identity: as long as the cookie
	// naming it lasts (network_login_grace).
	sessions.exec("update ceremonies set data=?, expires=expires+? where id=? and type='network_login' and user=?", json_encode(map[string]any{"kind": pending.Kind, "joined": true}), network_login_grace, id, user.UID)
	network_login_notice(user, pending)
	return true, pending.Kind
}

// network_login_notices counts the join notices still being sent
// (network_login_notice), which a test waits for before its databases go.
var network_login_notices sync.WaitGroup

// network_login_notice tells the owner by email that an account on another
// network has become a way to sign in to theirs, so a join they did not make
// does not pass unseen.
func network_login_notice(user *User, pending *network_login_pending) {
	network_login_notices.Add(1)
	go guard("network join notice", nil, func() {
		defer network_login_notices.Done()
		language := user_language(user)
		account := pending.Profile.Address
		if account == "" {
			account = pending.Profile.ID
		}
		email_notice(user, user.Username, "network:"+pending.Kind+":"+pending.Subject, "email.network_joined.subject", "email.network_joined.body",
			map[string]any{"network": resolve_core_label(language, "account.display."+pending.Kind, nil), "account": account})
	})
}

// === Requests ===

// request sends one request as the account: the method, the full address, the
// headers, and a body; the account's credential is added by its protocol, and
// every request goes through the host policy for the user with the limiter
// keyed by the host and the account, since that is how the server limits the
// account. A credential the server says has expired is renewed and the
// request sent again, once, or twice for a Matrix account, whose first
// renewal may take up a token another copy of the account renewed, which may
// itself have run out since; a nonce a server demands is taken up the same
// way. It answers the status, the body up to linked_body_maximum and the
// headers.
func (l *linked) request(ctx context.Context, method string, address string, headers map[string]string, body []byte) (int, []byte, http.Header, error) {
	renewals, nonced := 1, false
	if l.kind == "matrix" {
		renewals = 2
	}
	for {
		request, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
		if err != nil {
			return 0, nil, nil, err
		}
		for name, value := range headers {
			request.Header.Set(name, value)
		}
		if request.Header.Get("Accept") == "" {
			request.Header.Set("Accept", "application/json")
		}
		if err := l.authorize(request, body); err != nil {
			return 0, nil, nil, err
		}
		key := strings.ToLower(request.URL.Hostname()) + "|" + l.id
		if bucket, _ := ctx.Value(linked_bucket{}).(string); bucket != "" {
			key += "|" + bucket
		}
		response, err := network_send(ctx, l.user, "", key, request, 0)
		if err != nil {
			return 0, nil, nil, err
		}
		data, err := io.ReadAll(io.LimitReader(response.Body, linked_body_maximum+1))
		response.Body.Close()
		if err != nil {
			return 0, nil, nil, err
		}
		if int64(len(data)) > linked_body_maximum {
			return 0, nil, nil, fmt.Errorf("the server's answer is over %d bytes", linked_body_maximum)
		}
		if l.kind == "bluesky" {
			if nonce := response.Header.Get("DPoP-Nonce"); nonce != "" {
				bluesky_nonce_set(request.URL.Host, nonce)
				if !nonced && bluesky_wants_nonce(response, data) {
					nonced = true
					continue
				}
			}
		}
		if renewals > 0 && l.expired(request, response.StatusCode, data) {
			renewals--
			token, refresh := l.get("token"), l.get("refresh")
			// The token the refused request went with follows the scheme its
			// header names: a bearer's, or an OAuth Bluesky session's DPoP.
			_, sent, _ := strings.Cut(request.Header.Get("Authorization"), " ")
			err := l.renew(ctx, sent)
			if err == nil {
				// The renewed request is a new one: the server may demand a
				// nonce of it again, as after a renewal its nonce has moved.
				nonced = false
				continue
			}
			// A Matrix or Bluesky renewal keeps a refused sign-in on the
			// account itself (matrix_renew, bluesky_renew). Elsewhere the
			// account is marked here, and only while it still holds the
			// credential refused: one linked again since, or renewed by
			// another copy, holds one this copy never tried, and what the
			// failed renewal left of this copy's is not written over it.
			if l.kind != "matrix" && l.kind != "bluesky" && errors.Is(err, linked_signed_out) {
				l.refused(token, refresh, err)
			}
			// A renewal that failed for a reason that may pass is the
			// request's failure, with its own cause: the answer that asked
			// for it would read as the account signed out.
			return response.StatusCode, data, response.Header, err
		}
		return response.StatusCode, data, response.Header, nil
	}
}

// refused keeps a refused sign-in on the account, why its reason, in one
// write that holds only while the row still has the credential refused: its
// refresh token, or with none its access token. Read and written apart, a
// copy renewed in between would have its working credential marked signed
// out. A copy with no account id, as a credential being ended has
// (linked_supersede), is no row's. It answers whether the mark was written.
func (l *linked) refused(token string, refresh string, why error) (bool, error) {
	if l.id == "" {
		return false, nil
	}
	marked := map[string]any{"error": why.Error()}
	key, held := "refresh", refresh
	if refresh == "" {
		key, held = "token", token
	}
	kept, err := db_user_brief(l.user, "user").account_data_swap(l.id, key, held, marked)
	if err != nil {
		warn("Linked %s account %s: keeping its refused sign-in failed: %v", l.kind, l.id, err)
	}
	if kept {
		l.take(marked)
	}
	return kept, err
}

// json sends a request whose body, when not nil, is JSON, and decodes a 2xx
// answer into into when given. It answers the status and the raw body.
func (l *linked) json(ctx context.Context, method string, address string, body any, into any) (int, []byte, error) {
	var encoded []byte
	headers := map[string]string{}
	if body != nil {
		encoded = []byte(json_encode(body))
		headers["Content-Type"] = "application/json"
	}
	status, data, _, err := l.request(ctx, method, address, headers, encoded)
	if err != nil {
		return status, data, err
	}
	if into != nil && status >= 200 && status < 300 && len(data) > 0 {
		if err := json.Unmarshal(data, into); err != nil {
			return status, data, fmt.Errorf("the server's answer is not JSON: %v", err)
		}
	}
	return status, data, nil
}

// form sends a form-encoded POST and decodes a 2xx answer.
func (l *linked) form(ctx context.Context, address string, values url.Values, into any) (int, []byte, error) {
	status, data, _, err := l.request(ctx, "POST", address, map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []byte(values.Encode()))
	if err != nil {
		return status, data, err
	}
	if into != nil && status >= 200 && status < 300 && len(data) > 0 {
		if err := json.Unmarshal(data, into); err != nil {
			return status, data, fmt.Errorf("the server's answer is not JSON: %v", err)
		}
	}
	return status, data, nil
}

// multipart sends a file as a multipart form, under the field name given with
// the other fields beside it, and decodes a 2xx answer.
func (l *linked) multipart(ctx context.Context, address string, field string, name string, kind string, content []byte, fields map[string]string, into any) (int, []byte, error) {
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	for key, value := range fields {
		if value != "" {
			writer.WriteField(key, value)
		}
	}
	// The name is a file someone attached, possibly someone elsewhere: reduced
	// to its last element and written as mime/multipart writes one, its quotes
	// and backslashes escaped and its line breaks encoded, so it cannot end the
	// part's headers early, add one, or escape its own closing quote.
	header := make(map[string][]string)
	header["Content-Disposition"] = []string{multipart.FileContentDisposition(field, path.Base(strings.ReplaceAll(name, `\`, "/")))}
	header["Content-Type"] = []string{kind}
	part, err := writer.CreatePart(header)
	if err != nil {
		return 0, nil, err
	}
	part.Write(content)
	writer.Close()
	status, data, _, err := l.request(ctx, "POST", address, map[string]string{"Content-Type": writer.FormDataContentType()}, buffer.Bytes())
	if err != nil {
		return status, data, err
	}
	if into != nil && status >= 200 && status < 300 && len(data) > 0 {
		if err := json.Unmarshal(data, into); err != nil {
			return status, data, fmt.Errorf("the server's answer is not JSON: %v", err)
		}
	}
	return status, data, nil
}

// authorize adds the account's credential to a request to the account's own
// server. A request anywhere else, such as for a file whose address a message
// gave, goes without it.
func (l *linked) authorize(request *http.Request, body []byte) error {
	switch l.kind {
	case "mastodon", "lemmy", "matrix":
		// No token yet, as at the sign-in: the request goes plain.
		token := l.get("token")
		if token == "" || !l.home(request.URL) {
			return nil
		}
		request.Header.Set("Authorization", "Bearer "+token)
		if l.kind == "lemmy" {
			// The image store reads the sign-in from the cookie.
			request.AddCookie(&http.Cookie{Name: "jwt", Value: token})
		}
	case "bluesky":
		return bluesky_authorize(l, request, body)
	}
	return nil
}

// home reports whether an address is on the account's own server: the server
// a Matrix account's well-known document named, else the account's server.
func (l *linked) home(address *url.URL) bool {
	server := l.get("server")
	if l.kind == "matrix" {
		base, err := url.Parse(l.get("base"))
		if err != nil {
			return false
		}
		server = base.Host
	}
	return server != "" && strings.EqualFold(address.Host, server)
}

// expired reports whether the answer to a request says the credential it went
// with has run out, so that renew should be tried. A refused sign-in is not
// one: only a request made with a token has one to renew, or a Matrix
// account's request to its server that went without the token the account
// lost while it kept its refresh token, which the server answers missing.
// Whatever a Matrix refusal's soft_logout says, the refresh token is tried:
// a session the server ended refuses it too.
func (l *linked) expired(request *http.Request, status int, body []byte) bool {
	switch l.kind {
	case "matrix":
		if status != http.StatusUnauthorized {
			return false
		}
		sent := request.Header.Get("Authorization") != ""
		switch matrix_error_code(body) {
		case "M_UNKNOWN_TOKEN":
			return sent
		case "M_MISSING_TOKEN":
			return !sent && l.home(request.URL) && l.get("refresh") != ""
		}
		return false
	case "bluesky":
		return l.get("token") != "" && bluesky_expired(status, body)
	}
	return false
}

// linked_renewals holds each linked account's renewal slot while a
// renewal holds it or waits for it, by user and account.
var linked_renewals = struct {
	sync.Mutex
	slots map[string]*linked_slot
}{slots: map[string]*linked_slot{}}

// A linked_slot is one account's renewal slot, held by sending into its
// channel. count is how many renewals hold it or wait for it, counted under
// linked_renewals' lock, so the slot goes once none does.
type linked_slot struct {
	channel chan struct{}
	count   int
}

// linked_hold waits for an account's renewal slot for as long as the context
// lasts, and answers the function that lets it go. Only the account's own
// renewals wait for it: one whose server stalls holds up no other account.
func linked_hold(ctx context.Context, l *linked) (func(), error) {
	key := l.user.UID + "\x00" + l.id
	linked_renewals.Lock()
	slot := linked_renewals.slots[key]
	if slot == nil {
		slot = &linked_slot{channel: make(chan struct{}, 1)}
		linked_renewals.slots[key] = slot
	}
	slot.count++
	linked_renewals.Unlock()
	leave := func() {
		linked_renewals.Lock()
		slot.count--
		if slot.count == 0 {
			delete(linked_renewals.slots, key)
		}
		linked_renewals.Unlock()
	}
	select {
	case slot.channel <- struct{}{}:
		return func() {
			<-slot.channel
			leave()
		}, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// linked_take takes an account's renewal slot only where no renewal holds it
// or waits for it, and answers the function that lets it go, or nil where the
// slot is taken. A re-link takes it so a renewal starting meanwhile waits for
// the new credential, without itself waiting on a renewal already under way.
func linked_take(l *linked) func() {
	key := l.user.UID + "\x00" + l.id
	linked_renewals.Lock()
	defer linked_renewals.Unlock()
	if linked_renewals.slots[key] != nil {
		return nil
	}
	slot := &linked_slot{channel: make(chan struct{}, 1), count: 1}
	slot.channel <- struct{}{}
	linked_renewals.slots[key] = slot
	return func() {
		<-slot.channel
		linked_renewals.Lock()
		slot.count--
		if slot.count == 0 {
			delete(linked_renewals.slots, key)
		}
		linked_renewals.Unlock()
	}
}

// linked_stored reads the account's data as its row holds it now.
func linked_stored(l *linked) (map[string]any, error) {
	row, err := db_user_brief(l.user, "user").row("select data from accounts where id=?", l.id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, fmt.Errorf("the account is no longer linked")
	}
	return account_data(row), nil
}

// renew gets a fresh credential where the protocol has a way: a Matrix
// refresh token, a Bluesky refresh, or the app password again. It answers
// linked_signed_out when nothing works, which marks the account for the user
// to link again. sent is the token the refused request went with.
func (l *linked) renew(ctx context.Context, sent string) error {
	switch l.kind {
	case "matrix":
		return matrix_renew(ctx, l, sent)
	case "bluesky":
		return bluesky_renew(ctx, l, sent)
	}
	return linked_signed_out
}

// A linked_answer is a server's refusal: the status it answered and what it
// said.
type linked_answer struct {
	status  int
	message string
}

func (a *linked_answer) Error() string {
	return fmt.Sprintf("the server answered %d: %s", a.status, a.message)
}

// failure turns a non-2xx answer into an error naming the status and what the
// server said, within reason. An empty answer, or a page of markup such as a
// proxy's own error page, says nothing its status does not, so the status's
// name stands in.
func linked_failure(status int, body []byte) error {
	message := strings.TrimSpace(string(body))
	if message == "" || strings.HasPrefix(message, "<") {
		message = http.StatusText(status)
	}
	if len(message) > 200 {
		message = message[:200]
	}
	var answer struct {
		Error       string `json:"error"`
		Description string `json:"error_description"`
		Message     string `json:"message"`
	}
	if json.Unmarshal(body, &answer) == nil {
		switch {
		case answer.Description != "":
			message = answer.Description
		case answer.Message != "":
			message = answer.Message
		case answer.Error != "":
			message = answer.Error
		}
	}
	return &linked_answer{status: status, message: message}
}

// json_decode decodes a server's JSON answer, naming the fault when it is not
// JSON.
func json_decode(data []byte, into any) error {
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("the server's answer is not JSON: %v", err)
	}
	return nil
}

// read_limited reads a body up to a cap, refusing one over it.
func read_limited(reader io.Reader, maximum int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, maximum+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maximum {
		return nil, fmt.Errorf("the answer is over %d bytes", maximum)
	}
	return data, nil
}

// linked_decode decodes a server's answer for an app: JSON as it is, anything
// else as text.
func linked_decode(body []byte) any {
	var value any
	if len(body) > 0 && json.Unmarshal(body, &value) == nil {
		return value
	}
	return string(body)
}

// === Idempotency ===
//
// A post is made once however many times an app asks with the same key: the
// network's answer is kept for a day against the key, and a repeat is answered
// from it. Mastodon keeps the same promise itself through its Idempotency-Key
// header, which the key is also sent as.

// remembered answers what a key's post was answered with, if it was made.
func (l *linked) remembered(key string) map[string]any {
	return request_remembered(l.user, l.id, key)
}

// remember keeps a key's answer, and drops the day-old ones.
func (l *linked) remember(key string, result map[string]any) {
	request_remember(l.user, l.id, key, result)
}

// === The functions ===

// linked_failed notes what a linked account's server would not do and answers
// None, as an app finds a server it cannot reach: the app learns of the
// failure from the empty answer rather than having its action ended, so a
// message is not left half sent and a list of accounts is not left half
// published to.
func linked_failed(l *linked, fn *sl.Builtin, err error) (sl.Value, error) {
	info("Linked %s account %s: %s: %v", l.kind, l.id, fn.Name(), err)
	return sl.None, nil
}

// account_unread notes a page a social account's server, or Bluesky's index
// for a hosted account, would not give and answers None, so that a scheduled
// poll of many accounts goes on past the one whose server is down or has
// signed it out, rather than ending there on every run until that server
// recovers. The limiter's own refusal keeps its answer.
func account_unread(account string, fn *sl.Builtin, err error) (sl.Value, error) {
	var limit *RateLimitError
	if errors.As(err, &limit) {
		return sl_error(fn, "%v", err)
	}
	info("Account %s: %s: %v", account, fn.Name(), err)
	return sl.None, nil
}

// linked_flight is the keyed creates under way, by user, account and key.
var linked_flight = struct {
	sync.Mutex
	calls map[string]*linked_call
}{calls: map[string]*linked_call{}}

// A linked_call is a keyed create under way: another asking under its key
// waits for it and takes its answer. waiting is how many do, counted under
// linked_flight's lock.
type linked_call struct {
	done    chan struct{}
	result  map[string]any
	err     error
	waiting int
}

// linked_create publishes an object through a linked social account, once per
// key, and answers the remote id, the page and the network's own answer. A
// create asked for under a key one still under way holds waits for that one
// and takes its answer: a request sent again after its answer was lost
// arrives while the first still waits on the network, and would otherwise
// publish twice.
func linked_create(ctx context.Context, l *linked, object map[string]any, key string) (map[string]any, error) {
	if result := l.remembered(key); result != nil {
		return result, nil
	}
	if key == "" {
		return linked_publish(ctx, l, object, key)
	}
	name := l.user.UID + "\x00" + l.id + "\x00" + key
	linked_flight.Lock()
	if call, ok := linked_flight.calls[name]; ok {
		call.waiting++
		linked_flight.Unlock()
		select {
		case <-call.done:
			return call.result, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &linked_call{done: make(chan struct{})}
	linked_flight.calls[name] = call
	linked_flight.Unlock()
	defer func() {
		linked_flight.Lock()
		delete(linked_flight.calls, name)
		linked_flight.Unlock()
		close(call.done)
	}()
	// Answered by a create that ended between the look above and this turn.
	if result := l.remembered(key); result != nil {
		call.result = result
		return result, nil
	}
	call.result, call.err = linked_publish(ctx, l, object, key)
	return call.result, call.err
}

// linked_publish publishes an object through the account's network, and keeps
// the answer under its key.
func linked_publish(ctx context.Context, l *linked, object map[string]any, key string) (map[string]any, error) {
	var result map[string]any
	var err error
	switch l.kind {
	case "mastodon":
		result, err = mastodon_create(ctx, l, object, key)
	case "lemmy":
		result, err = lemmy_create(ctx, l, object)
	case "bluesky":
		result, err = bluesky_create(ctx, l, object)
	case "matrix":
		result, err = matrix_create(ctx, l, object, key)
	case "xmpp":
		result, err = xmpp_create(ctx, l, object, key)
	default:
		return nil, fmt.Errorf("a %s account cannot publish", l.kind)
	}
	if err != nil {
		return nil, err
	}
	l.remember(key, result)
	return result, nil
}

// linked_update publishes a new version of an object the account published.
func linked_update(ctx context.Context, l *linked, id string, object map[string]any) (map[string]any, error) {
	switch l.kind {
	case "mastodon":
		return mastodon_update(ctx, l, id, object)
	case "lemmy":
		return lemmy_update(ctx, l, id, object)
	case "bluesky":
		return bluesky_update(ctx, l, id, object)
	case "matrix":
		return matrix_update(ctx, l, id, object)
	case "xmpp":
		return xmpp_update(ctx, l, id, object)
	}
	return nil, fmt.Errorf("a %s account cannot publish", l.kind)
}

// linked_delete deletes an object the account published: on a chat network,
// a message of the conversation named.
func linked_delete(ctx context.Context, l *linked, id string, conversation string) error {
	switch l.kind {
	case "mastodon":
		return mastodon_delete(ctx, l, id)
	case "lemmy":
		return lemmy_delete(ctx, l, id)
	case "bluesky":
		return bluesky_delete(ctx, l, id)
	case "matrix":
		return matrix_delete(ctx, l, id, conversation)
	case "xmpp":
		c, err := linked_client(l)
		if err != nil {
			return err
		}
		return c.retract(ctx, conversation, id)
	}
	return fmt.Errorf("a %s account cannot publish", l.kind)
}

// linked_timeline reads a page of the account's home timeline.
func linked_timeline(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	switch l.kind {
	case "mastodon":
		return mastodon_timeline(ctx, l, cursor, limit)
	case "lemmy":
		return lemmy_timeline(ctx, l, cursor, limit)
	case "bluesky":
		return bluesky_timeline(ctx, l, cursor, limit)
	}
	return nil, fmt.Errorf("a %s account has no timeline", l.kind)
}

// linked_posts reads a page of the account's own posts.
func linked_posts(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	switch l.kind {
	case "mastodon":
		return mastodon_posts(ctx, l, cursor, limit)
	case "lemmy":
		return lemmy_posts(ctx, l, cursor, limit)
	case "bluesky":
		return bluesky_posts(ctx, l, cursor, limit)
	}
	return nil, fmt.Errorf("a %s account has no posts", l.kind)
}

// linked_notifications reads a page of the account's notifications.
func linked_notifications(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	switch l.kind {
	case "mastodon":
		return mastodon_notifications(ctx, l, cursor, limit)
	case "lemmy":
		return lemmy_notifications(ctx, l, cursor, limit)
	case "bluesky":
		return bluesky_notifications(ctx, l, cursor, limit)
	}
	return nil, fmt.Errorf("a %s account has no notifications here", l.kind)
}

// linked_upload uploads a file for a post and answers the reference the post
// names it by.
func linked_upload(ctx context.Context, l *linked, content []byte, kind string, name string, description string) (map[string]any, error) {
	switch l.kind {
	case "mastodon":
		return mastodon_upload(ctx, l, content, kind, name, description)
	case "lemmy":
		return lemmy_upload(ctx, l, content, kind, name)
	case "bluesky":
		return bluesky_upload(ctx, l, content, kind)
	case "matrix":
		return matrix_upload(ctx, l, content, kind, name)
	case "xmpp":
		c, err := linked_client(l)
		if err != nil {
			return nil, err
		}
		return c.upload(ctx, content, kind, name)
	}
	return nil, fmt.Errorf("a %s account cannot upload here", l.kind)
}

// linked_request sends a request of the app's own to the account's server, on
// the protocol's interface, and answers the status and the decoded body.
func linked_request(ctx context.Context, l *linked, method string, path string, query map[string]string, body any) (map[string]any, error) {
	var status int
	var data []byte
	var err error
	link := ""
	switch l.kind {
	case "mastodon":
		// Mastodon pages a list by its Link header alone, so the header comes
		// back with the answer.
		var encoded []byte
		headers := map[string]string{}
		if body != nil {
			encoded = []byte(json_encode(body))
			headers["Content-Type"] = "application/json"
		}
		var header http.Header
		status, data, header, err = l.request(ctx, method, mastodon_api(l, path, query), headers, encoded)
		if err == nil {
			link = header.Get("Link")
		}
	case "lemmy":
		status, data, err = lemmy_request(ctx, l, method, path, query, body)
	case "bluesky":
		status, data, err = bluesky_request(ctx, l, method, path, query, body)
	case "matrix":
		status, data, err = matrix_request(ctx, l, method, path, query, body)
	default:
		return nil, fmt.Errorf("a %s account takes no requests", l.kind)
	}
	if err != nil {
		return nil, err
	}
	result := map[string]any{"status": status, "data": linked_decode(data)}
	if link != "" {
		result["link"] = link
	}
	return result, nil
}

// linked_verify checks that the server still accepts the account.
func linked_verify(ctx context.Context, l *linked) error {
	switch l.kind {
	case "mastodon":
		_, err := mastodon_profile(ctx, l)
		return err
	case "lemmy":
		_, err := lemmy_profile(ctx, l)
		return err
	case "bluesky":
		return bluesky_verify(ctx, l)
	case "matrix":
		return matrix_verify(ctx, l)
	case "xmpp":
		return xmpp_verify(ctx, l)
	}
	return fmt.Errorf("unknown kind")
}

// linked_media fetches a file as the account: with its credential where the
// network needs one for media, as Matrix does, and plainly elsewhere.
func linked_media(ctx context.Context, l *linked, address string) (int, string, []byte, error) {
	headers := map[string]string{"Accept": "*/*"}
	var status int
	var data []byte
	var header http.Header
	var err error
	if l.kind == "matrix" {
		status, data, header, err = l.request(ctx, "GET", address, headers, nil)
	} else {
		request, e := http.NewRequestWithContext(ctx, "GET", address, nil)
		if e != nil {
			return 0, "", nil, e
		}
		request.Header.Set("Accept", "*/*")
		response, e := network_send(ctx, l.user, "", strings.ToLower(request.URL.Hostname())+"|"+l.id, request, 5)
		if e != nil {
			return 0, "", nil, e
		}
		defer response.Body.Close()
		data, err = io.ReadAll(io.LimitReader(response.Body, int64(media_maximum)+1))
		status, header = response.StatusCode, response.Header
	}
	if err != nil {
		return 0, "", nil, err
	}
	if len(data) > media_maximum {
		return 0, "", nil, fmt.Errorf("over %d bytes", media_maximum)
	}
	return status, header.Get("Content-Type"), data, nil
}

// linked_page_arguments reads the cursor and limit of a page function.
func linked_page_arguments(fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (string, string, int, string, error) {
	var account, cursor, signer string
	var limit int
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "cursor?", &cursor, "limit?", &limit, "signer?", &signer); err != nil {
		return "", "", 0, "", err
	}
	if limit <= 0 {
		limit = 40
	}
	return account, cursor, limit, signer, nil
}

// linked_page_encode writes a page for Starlark.
func linked_page_encode(page *linked_page) sl.Value {
	items := page.Items
	if items == nil {
		items = []any{}
	}
	return sl_encode(map[string]any{"items": items, "cursor": page.Cursor})
}

// hosted_bluesky reads a hosted Bluesky account from an acting row, or nil:
// its timeline, notifications and the index's methods go through Bluesky's
// index as the account (appview.go).
func hosted_bluesky(row map[string]any) map[string]any {
	if row != nil && account_hosted_flag(row) && row["type"] == "bluesky" && atproto_did(row) != "" {
		return row
	}
	return nil
}

// mochi.account.timeline(account, cursor="", limit=40) -> dict: A page of a social account's home timeline, {items, cursor}: the items in the network's own form (Mastodon statuses, Bluesky feed items, Lemmy post views), newest first, and the cursor for the next page, empty at the end; a hosted Bluesky account's from Bluesky's index. Behind the account permission; None when the server does not give it
func api_account_timeline(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	account, cursor, limit, _, err := linked_page_arguments(fn, args, kwargs)
	if err != nil {
		return nil, err
	}
	user, row, _, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if hosted := hosted_bluesky(row); hosted != nil {
		page, err := appview_page(thread_context(t), user, hosted, "app.bsky.feed.getTimeline", map[string]string{}, "feed", cursor, limit)
		if err != nil {
			return account_unread(account, fn, err)
		}
		return linked_page_encode(page), nil
	}
	l := linked_from(user, row)
	if l == nil {
		return sl_error(fn, "a hosted account has no such function yet")
	}
	page, err := linked_timeline(thread_context(t), l, cursor, limit)
	if err != nil {
		return account_unread(account, fn, err)
	}
	return linked_page_encode(page), nil
}

// mochi.account.posts(account, cursor="", limit=40, signer="") -> dict: A page of a linked social account's own posts, {items, cursor}, in the network's own form, newest first. Behind the account permission. A Bluesky identifier in place of the account reads that account's public posts from its own server, which needs no sign-in, in the same form; a fediverse id or handle reads the person's outbox, the posts as their server gives them and each boost as {type: Announce, object}, the cursor the next page's address, with signer naming a hosted account of the caller's to sign the reading as, for a server that gives its documents to signed requests only; None when the server does not answer
func api_account_posts(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	account, cursor, limit, signer, err := linked_page_arguments(fn, args, kwargs)
	if err != nil {
		return nil, err
	}
	if author_network(account) == "fediverse" || resolve_acct_re.MatchString(account) && !strings.HasPrefix(account, "xmpp:") {
		user := principal_caller(t)
		if user == nil {
			return sl_error(fn, "no user")
		}
		if err := resolve_allowed(user, account); err != nil {
			return sl_error(fn, "%v", err)
		}
		ctx := thread_context(t)
		if signer != "" {
			signing, _, _, err := account_acting(t, fn, signer)
			if err != nil {
				return sl_error(fn, "%v", err)
			}
			ctx = activitypub_signing(ctx, signing, signer)
		}
		page, err := fediverse_public_posts(ctx, account, cursor)
		if err != nil {
			debug("Outbox of %s not read: %v", account, err)
			return sl.None, nil
		}
		return linked_page_encode(page), nil
	}
	if author_network(account) == "bluesky" {
		user := principal_caller(t)
		if user == nil {
			return sl_error(fn, "no user")
		}
		if err := resolve_allowed(user, account); err != nil {
			return sl_error(fn, "%v", err)
		}
		// A server that does not answer is None, as a lookup of the person is:
		// a scheduled poll of a public account must not die with it.
		page, err := bluesky_public_posts(thread_context(t), account, cursor, limit)
		if err != nil {
			return sl.None, nil
		}
		return linked_page_encode(page), nil
	}
	user, row, _, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	// A hosted Bluesky account's posts are its own repository's.
	if hosted := hosted_bluesky(row); hosted != nil {
		return linked_page_encode(atproto_posts(user, hosted, cursor, limit)), nil
	}
	l := linked_from(user, row)
	if l == nil {
		return sl_error(fn, "a hosted account has no such function yet")
	}
	page, err := linked_posts(thread_context(t), l, cursor, limit)
	if err != nil {
		return account_unread(account, fn, err)
	}
	return linked_page_encode(page), nil
}

// mochi.account.notifications(account, cursor="", limit=40) -> dict: A page of a social account's notifications, {items, cursor}, in the network's own form, newest first; on Lemmy each item carries kind, "reply" or "mention"; a hosted Bluesky account's from Bluesky's index, without those from anyone the owner blocks. Behind the account permission; None when the server does not give it
func api_account_notifications(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	account, cursor, limit, _, err := linked_page_arguments(fn, args, kwargs)
	if err != nil {
		return nil, err
	}
	user, row, _, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if hosted := hosted_bluesky(row); hosted != nil {
		page, err := appview_page(thread_context(t), user, hosted, "app.bsky.notification.listNotifications", map[string]string{}, "notifications", cursor, limit)
		if err != nil {
			return account_unread(account, fn, err)
		}
		page.Items = slices.DeleteFunc(page.Items, func(item any) bool {
			entry, _ := item.(map[string]any)
			author, _ := entry["author"].(map[string]any)
			did, _ := author["did"].(string)
			return server_blocked(did)
		})
		return linked_page_encode(page), nil
	}
	l := linked_from(user, row)
	if l == nil {
		return sl_error(fn, "a hosted account has no such function yet")
	}
	page, err := linked_notifications(thread_context(t), l, cursor, limit)
	if err != nil {
		return account_unread(account, fn, err)
	}
	return linked_page_encode(page), nil
}

// mochi.account.upload(account, data, type, name="", description="", conversation="", unencrypted=False) -> dict: Upload a file through an account for a post to carry, and return the reference the post names it by: {id, url, data} with the network's own answer in data - a Mastodon media attachment, a Bluesky blob, a Lemmy image; for a hosted fediverse account the file is kept here and served under the account, data being the Document an object may list it as; for a hosted Matrix account {url, name, type, size} with url its mxc address, and for a hosted XMPP account the same with url the address the upload service serves it at. description is the alternative text where the network takes one at upload. conversation names the conversation the file is for: one encrypted gets it encrypted, its key sent with the message. unencrypted is the user's choice to send the file's message in the clear, as the object's own unencrypted is: an XMPP conversation that was encrypted and can no longer be encrypted to everyone in it then gets the file in the clear, as its message goes; one that can still be encrypted gets it encrypted whatever the choice, as it gets the message. A linked account's upload that fails answers {error: {reason, status, server, message}} for the app to say why: reason is timeout, status (with the status the server answered), unreachable, blocked, closed or failed; server the host it went to; message the reason as a sentence in the user's language. Behind the account permission
func api_account_upload(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, kind, name, description, conversation string
	var unencrypted bool
	var content sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "data", &content, "type", &kind, "name?", &name, "description?", &description, "conversation?", &conversation, "unencrypted?", &unencrypted); err != nil {
		return nil, err
	}
	var data []byte
	switch value := content.(type) {
	case sl.Bytes:
		data = []byte(value)
	case sl.String:
		data = []byte(value)
	default:
		return sl_error(fn, "data must be bytes")
	}
	if len(data) == 0 || len(data) > media_maximum {
		return sl_error(fn, "data must be between 1 and %d bytes", media_maximum)
	}
	user, row, _, err := account_acting_on(t, fn, account, "fediverse", "bluesky", "matrix", "xmpp")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	// A file for an encrypted conversation is encrypted with a key of its
	// own, kept here until the message naming it is sent: in a Matrix room
	// the message carries the key (encryption.go), on XMPP the address it is
	// shared by (omemo.go).
	var sealed any
	plain, given := data, kind
	if conversation != "" {
		switch row["type"] {
		case "matrix":
			// Where whether the room is encrypted cannot be read, nothing
			// goes up: a file sent in the clear to an encrypted room is
			// readable by its servers.
			encrypted, err := encryption_room_encrypted(thread_context(t), user, account, conversation)
			if err != nil {
				if h := matrix_hosted_of(user, row); h != nil {
					return hosted_failed(h, fn, err)
				}
				if l := linked_from(user, row); l != nil {
					return linked_upload_failed(t, l, fn, err)
				}
				return sl_error(fn, "%v", err)
			}
			if encrypted {
				data, sealed = encryption_sealed(data)
			}
		case "xmpp":
			if to, err := xmpp_target(conversation); err == nil && omemo_encrypted(thread_context(t), user, account, to, omemo_room(user, account, to), unencrypted) {
				var key string
				data, key = omemo_file_seal(data)
				sealed = map[string]string{"aesgcm": key}
			}
		}
		if sealed != nil {
			kind = "application/octet-stream"
		}
	}
	kept := func(result map[string]any) map[string]any {
		if sealed != nil {
			// Bound to no event until the message naming it is sent
			// (encryption_bound). One kept for an account that went as
			// the file was uploaded goes (encryption_strays).
			if address, _ := result["url"].(string); address != "" {
				encryption_database(user).exec("insert or replace into files (account, url, event, file, created) values (?, ?, ?, ?, ?)", account, address, encryption_unsent, json_encode(sealed), now())
				encryption_strays(user, account, "files")
			}
			result["type"], result["size"] = given, len(plain)
		}
		return result
	}
	// A hosted XMPP account's files are its upload service's, sent as the
	// address they are fetched from (uploads.go).
	if x := xmpp_hosted_of(user, row); x != nil {
		result, err := xmpp_upload_store(user, x.id, x.address.Domainpart(), data, kind, name)
		if err != nil {
			return xmpp_failed(x, fn, err)
		}
		return sl_encode(kept(result)), nil
	}
	// A hosted Matrix account's files are the engine's, named by their mxc
	// address (content.go).
	if h := matrix_hosted_of(user, row); h != nil {
		mine, _ := spec.NewUserID(h.address, true)
		if name == "" {
			name = "file"
		}
		result, err := content_store(user, string(mine.Domain()), data, kind, name)
		if err != nil {
			return hosted_failed(h, fn, err)
		}
		return sl_encode(kept(result)), nil
	}
	// A hosted Bluesky account's blobs live in its own repository; a hosted
	// fediverse account's files are served under its actor.
	if account_hosted_flag(row) && row["type"] == "bluesky" {
		result, err := atproto_upload(user, row, data, kind)
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(result), nil
	}
	if account_hosted_flag(row) && row["type"] == "fediverse" {
		result, err := media_store(user, row, data, kind, name, description)
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(result), nil
	}
	l := linked_from(user, row)
	if l == nil {
		return sl_error(fn, "a hosted account has no such function yet")
	}
	if name == "" {
		name = "file"
	}
	// A file is far more to carry than an ordinary request, so its upload has
	// a deadline of its own rather than network_timeout's.
	ctx, cancel := context.WithTimeout(thread_context(t), linked_upload_timeout)
	defer cancel()
	result, err := linked_upload(ctx, l, data, kind, name, description)
	if err != nil {
		return linked_upload_failed(t, l, fn, err)
	}
	return sl_encode(kept(result)), nil
}

// linked_upload_timeout bounds a linked account's upload.
var linked_upload_timeout = 2 * time.Minute

// linked_upload_failed answers a failed upload with why, for the app to tell
// the user rather than go on without the file: a reason the account's page
// also translates (linked_cause), or timeout where the server did not answer
// in time; the status a server answered; the server; and message, the reason
// as a sentence in the caller's language for the app to put after its own.
func linked_upload_failed(t *sl.Thread, l *linked, fn *sl.Builtin, err error) (sl.Value, error) {
	info("Linked %s account %s: %s: %v", l.kind, l.id, fn.Name(), err)
	reason, status := linked_cause(err)
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		reason = "timeout"
	}
	server := l.get("server")
	failure := map[string]any{"reason": reason, "server": server}
	if reason == "status" {
		failure["status"] = status
	}
	key := "upload." + reason
	switch reason {
	case "timeout", "status", "unreachable", "blocked":
	default:
		key = "upload.failed"
	}
	language := "en"
	if user := principal_caller(t); user != nil {
		language = user_language(user)
	} else if given, ok := t.Local("language").(string); ok && given != "" {
		language = given
	}
	failure["message"] = resolve_core_label(language, key, map[string]any{"server": server, "status": status})
	return sl_encode(map[string]any{"error": failure}), nil
}

// mochi.account.request(account, method, path, body=None, query=None) -> dict: A request of the app's own through an account, on its server's interface: a path under /api/ on Mastodon ("v1/bookmarks"), under /api/v3/ on Lemmy ("community/list", or under /api/ for Lemmy 1.0's own routes: "v4/account/settings/export"), under /_matrix/ on Matrix ("client/v3/joined_rooms"), or an XRPC method name on Bluesky ("app.bsky.graph.getFollows"); for a hosted Bluesky account the index's methods (app.bsky.*, chat.bsky.*) are forwarded to Bluesky's index as the account. query is a dict of query parameters, body a dict sent as JSON. Returns {status, data} with the answer decoded. Behind the account permission
func api_account_request(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, method, path string
	var body, query sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "method", &method, "path", &path, "body?", &body, "query?", &query); err != nil {
		return nil, err
	}
	method = strings.ToUpper(method)
	switch method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return sl_error(fn, "invalid method")
	}
	path = strings.TrimLeft(path, "/")
	if path == "" || strings.Contains(path, "..") || strings.Contains(path, "?") {
		return sl_error(fn, "invalid path")
	}
	user, row, _, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	var sent any
	if body != nil && body != sl.None {
		sent = sl_decode(body)
	}
	parameters := map[string]string{}
	if query != nil && query != sl.None {
		parameters = sl_decode_strings(query)
	}
	if hosted := hosted_bluesky(row); hosted != nil {
		result, err := appview_forward(thread_context(t), user, hosted, method, path, parameters, sent)
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(result), nil
	}
	l := linked_from(user, row)
	if l == nil {
		return sl_error(fn, "a hosted account has no such function yet")
	}
	result, err := linked_request(thread_context(t), l, method, path, parameters, sent)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(result), nil
}

// === The chat manager ===
//
// A linked XMPP account has a connection to its server for as long as it is
// linked and enabled, a linked Matrix account a sync loop, and a linked
// Mastodon account a stream of its direct messages; what arrives is handed to
// linked_inbound (conversations.go). The manager starts one session per
// account at startup and keeps it, reconnecting on failure at a growing
// interval, until the account is unlinked or disabled, or the server stops
// accepting its credential, which waits for the user to link it again.

// A linked_session is one account's running session: whether it is
// connected and why not, the client an XMPP session sends through, and a
// signal that the user's presence or what they share of it changed.
type linked_session struct {
	cancel    context.CancelFunc
	ended     chan struct{} // closed once the session and what it started end
	connected atomic.Bool
	outage    atomic.Pointer[linked_outage] // why it is not connected
	client    atomic.Pointer[xmpp_client]
	presence  chan struct{}
}

// A linked_outage is why an account's session is down, as the account's page
// says it: a reason the page translates, the status the server answered where
// it answered one, when the session tries again, and the error itself for the
// log.
type linked_outage struct {
	reason string // unreachable, status, closed, blocked or failed
	status int
	retry  time.Time // zero while it is trying
	err    error
}

// String is the error behind the outage.
func (o *linked_outage) String() string {
	if o == nil || o.err == nil {
		return ""
	}
	return o.err.Error()
}

// shape is the outage as an account's failure field answers it.
func (o *linked_outage) shape() map[string]any {
	out := map[string]any{"reason": o.reason}
	if o.reason == "status" {
		out["status"] = o.status
	}
	if !o.retry.IsZero() {
		out["retry"] = o.retry.Unix()
	}
	return out
}

// linked_cause sorts why a session ended into a reason the account's page
// translates, with the status a server answered where it answered one.
func linked_cause(err error) (string, int) {
	var answer *linked_answer
	var refusal *host_refusal
	var network net.Error
	switch {
	case err == nil, errors.Is(err, linked_closed):
		return "closed", 0
	case errors.As(err, &answer):
		return "status", answer.status
	case errors.As(err, &refusal):
		return "blocked", 0
	case errors.Is(err, linked_unreachable), errors.As(err, &network):
		return "unreachable", 0
	}
	return "failed", 0
}

var linked_sessions = map[string]*linked_session{}
var linked_lock sync.Mutex

// linked_session_key names a session.
func linked_session_key(uid string, id string) string {
	return uid + "/" + id
}

// linked_manager starts a session for every linked account that holds one at
// startup. A Mastodon account's
// session keeps its server's limits fresh itself (mastodon_limits_kept).
func linked_manager() {
	linked_resume()
}

// linked_resume starts a session for every enabled linked account of every
// active user that holds one.
func linked_resume() {
	linked_each(func(user *User, l *linked) {
		if linked_held(l.kind) {
			linked_start(l)
		}
	})
}

// linked_resume_user starts a session for each enabled linked account of one
// user that holds one: a user made active again (reactivated, restored) has
// them as one active at start does.
func linked_resume_user(user *User) {
	linked_user_each(user, func(user *User, l *linked) {
		if linked_held(l.kind) {
			linked_start(l)
		}
	})
}

// linked_each calls fn for every enabled linked account of every active user.
func linked_each(fn func(user *User, l *linked)) {
	rows, _ := db_open("db/users.db").rows("select uid from users where status='active' and suspended=0")
	for _, row := range rows {
		if user := user_by_uid(row_string(row, "uid")); user != nil {
			linked_user_each(user, fn)
		}
	}
}

// linked_user_each calls fn for every enabled linked account of a user.
func linked_user_each(user *User, fn func(user *User, l *linked)) {
	for _, account := range accounts_network(user) {
		if enabled, _ := account["enabled"].(int64); enabled == 0 {
			continue
		}
		if l := linked_from(user, account); l != nil {
			fn(user, l)
		}
	}
}

// linked_start begins an account's session, unless one is running or its
// user is quiet (user_quiet) - suspended, closing or being restored - of whom
// nothing is taken in. That is read under linked_lock, and user_suspend and
// user_close write it before ending the user's sessions under the same lock,
// so a start that reads the user as not quiet is ended by the suspension or
// the closing, whoever began it: a settling of a restore (restore_complete),
// an activation, a sign-in with the account (linked_store), or a request
// either overtook.
func linked_start(l *linked) {
	if !linked_held(l.kind) {
		return
	}
	key := linked_session_key(l.user.UID, l.id)
	linked_lock.Lock()
	defer linked_lock.Unlock()
	if _, running := linked_sessions[key]; running || linked_removing[key] {
		return
	}
	if user_quiet_now(l.user.UID) {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &linked_session{cancel: cancel, ended: make(chan struct{}), presence: make(chan struct{}, 1)}
	linked_sessions[key] = s
	go func() {
		defer close(s.ended)
		linked_run(ctx, l, s)
	}()
}

// linked_removing holds the accounts being removed, from linked_forget until
// their rows are gone (linked_removed): none of them starts a session.
var linked_removing = map[string]bool{}

// linked_removed ends what linked_forget held of an account once its rows
// are gone, or of all a user's with no id.
func linked_removed(uid string, id string) {
	linked_lock.Lock()
	defer linked_lock.Unlock()
	if id != "" {
		delete(linked_removing, linked_session_key(uid, id))
		return
	}
	for key := range linked_removing {
		if strings.HasPrefix(key, uid+"/") {
			delete(linked_removing, key)
		}
	}
}

// linked_stop ends an account's session.
func linked_stop(uid string, id string) {
	key := linked_session_key(uid, id)
	linked_lock.Lock()
	s := linked_sessions[key]
	delete(linked_sessions, key)
	linked_lock.Unlock()
	if s != nil {
		s.cancel()
	}
}

// linked_stop_user ends every session of a user's accounts, as the user goes,
// and waits a while for them to end, since what they write goes in the
// user's databases.
func linked_stop_user(uid string) {
	linked_lock.Lock()
	var running []*linked_session
	for key, s := range linked_sessions {
		if strings.HasPrefix(key, uid+"/") {
			running = append(running, s)
			delete(linked_sessions, key)
		}
	}
	linked_lock.Unlock()
	linked_end(running, 10*time.Second)
}

// linked_halt ends an account's session and waits a while for it to end,
// with all it started, as linked_stop does not: for a caller about to remove
// what the session writes. A session cannot halt itself. Reports whether it
// ended in time.
func linked_halt(uid string, id string) bool {
	key := linked_session_key(uid, id)
	linked_lock.Lock()
	s := linked_sessions[key]
	delete(linked_sessions, key)
	linked_lock.Unlock()
	if s == nil {
		return true
	}
	return linked_end([]*linked_session{s}, 10*time.Second)
}

// linked_end cancels sessions and waits up to a limit for them to end.
// Reports whether they all did.
func linked_end(sessions []*linked_session, limit time.Duration) bool {
	for _, s := range sessions {
		s.cancel()
	}
	deadline := time.After(limit)
	for _, s := range sessions {
		if s.ended == nil {
			continue
		}
		select {
		case <-s.ended:
		case <-deadline:
			return false
		}
	}
	return true
}

// linked_refresh starts or stops an account's session after its row changed:
// an enabled chat account has one, any other has none.
func linked_refresh(user *User, id string) {
	row, _ := db_user_brief(user, "user").row("select id, type, label, identifier, data, enabled from accounts where id=?", id)
	l := linked_from(user, row)
	enabled, _ := row["enabled"].(int64)
	if l == nil || !linked_held(l.kind) || enabled == 0 {
		linked_stop(user.UID, id)
		return
	}
	linked_start(l)
}

// linked_refused keeps on the account that its server no longer accepts its
// sign-in, and answers whether it did: only where its row still holds the
// session's credential (refused). One linked again, or renewed by another
// copy, holds another, and the session runs again with what the row holds,
// so the session a link started is not stopped for its predecessor's refusal.
func linked_refused(l *linked, err error) bool {
	why := err
	if l.kind == "matrix" {
		why = linked_signed_out
	}
	kept, _ := l.refused(l.get("token"), l.get("refresh"), why)
	return kept
}

// linked_retry is how long a session waits before its first retry. A variable
// so tests can lower it.
var linked_retry = time.Minute

// linked_connected reports whether an account's session is up, and why not.
func linked_connected(uid string, id string) (bool, *linked_outage) {
	linked_lock.Lock()
	s := linked_sessions[linked_session_key(uid, id)]
	linked_lock.Unlock()
	if s == nil {
		return false, nil
	}
	return s.connected.Load(), s.outage.Load()
}

// linked_run keeps one account's session up: it runs the protocol's session,
// which returns when the connection ends, and runs it again after a wait that
// doubles from a minute to an hour while the failures continue, reset by a
// session that lasted. A refused credential ends the loop.
func linked_run(ctx context.Context, l *linked, s *linked_session) {
	wait := linked_retry
	for {
		fresh := linked_get(l.user, l.id)
		if fresh == nil {
			linked_stop(l.user.UID, l.id)
			return
		}
		started := time.Now()
		// A session whose running panics has failed, and is run again after
		// the wait a failure brings: nothing above it would recover the
		// panic, which would end the server.
		var err error
		guard("linked session", func() { err = fmt.Errorf("the session failed") }, func() {
			switch fresh.kind {
			case "xmpp":
				err = xmpp_run(ctx, fresh, s)
			case "matrix":
				err = matrix_run(ctx, fresh, s)
			case "mastodon":
				err = mastodon_run(ctx, fresh, s)
			}
		})
		s.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			debug("Linked %s account %s: %v", fresh.kind, fresh.id, err)
		}
		if errors.Is(err, linked_signed_out) && linked_refused(fresh, err) {
			linked_stop(l.user.UID, l.id)
			// A Matrix renewal or test that ended the mark between the two
			// found this session still running and started none: the row
			// says. No other kind's mark is ended but by linking again,
			// which starts its own session.
			if fresh.kind == "matrix" {
				if again := linked_get(l.user, l.id); again != nil && again.get("error") == "" {
					linked_refresh(l.user, l.id)
				}
			}
			return
		}
		if time.Since(started) > 5*time.Minute {
			wait = linked_retry
		}
		delay := wait + time.Duration(rand.Int63n(int64(wait/4)))
		reason, status := linked_cause(err)
		s.outage.Store(&linked_outage{reason: reason, status: status, retry: time.Now().Add(delay), err: err})
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		// Trying again: the reason stands until the session is up, with no
		// time left to wait.
		s.outage.Store(&linked_outage{reason: reason, status: status, err: err})
		if wait < time.Hour {
			wait *= 2
		}
	}
}
