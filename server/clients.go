// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix clients
//
// Other Matrix clients signing in to a hosted Matrix account (the federation
// plan, phase 28): Element X first, signing in through the sign-in server's
// OAuth login and syncing by sliding sync, then the apps that still sign in
// the old way, with a password minted for the device, and sync by /sync.
// Each client is a device of the account beside core's own: its keys in the
// key store (keyring.go), the rooms it sees those the engine holds
// (rooms.go), and what it sends taken into them as the account, so chat and
// the client see the same conversations.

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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// clients_api_scopes are the scopes that let a client use the whole client
// interface: the stable one and MSC2967's.
var clients_api_scopes = []string{"urn:matrix:client:api:*", "urn:matrix:org.matrix.msc2967.client:api:*"}

// clients_scoped says whether a token holds a scope of clients_api_scopes, or
// one wider (signin_scopes_check).
func clients_scoped(t *Token) bool {
	return slices.ContainsFunc(clients_api_scopes, func(scope string) bool { return signin_scopes_check(t, scope) })
}

// clients_tables lays, as part of federation_create, what the client interface
// keeps in the server's networks.db beside the engine's rooms, looked up across
// users: the order events entered the rooms' timelines, which sync's positions
// count in; read receipts; each user's presence; each pusher's app and key, so
// a phone's token is taken from any other account; room aliases and the room
// directory. What it keeps of one account is in its owner's networks.db
// (networks_upgrade_3).
func clients_tables(db *DB) {
	db.exec("create table if not exists stream (position integer primary key autoincrement, room text not null, event text not null unique)")
	db.exec("create index if not exists stream_room on stream(room, position)")
	db.exec("create table if not exists receipts (position integer primary key autoincrement, room text not null, user text not null, type text not null, thread text not null default '', event text not null, ts integer not null, unique (room, user, type, thread))")
	// The presence clients are shown of each user, local or not, at the
	// position it last changed.
	db.exec("create table if not exists presences (position integer primary key autoincrement, user text not null unique, presence text not null, message text not null default '', active integer not null default 0, updated integer not null)")
	db.exec("create table if not exists pushers (app text not null, key text not null, user text not null, primary key (app, key, user))")
	db.exec("create index if not exists events_member on events(key, type)")
	db.exec("create table if not exists aliases (alias text not null primary key, room text not null, creator text not null, created integer not null)")
	db.exec("create table if not exists published (room text not null primary key, created integer not null)")
}

// clients_forget forgets what a hosted Matrix account kept as it goes, by its
// address, its id or its user's: its account data, push rules, pushers and
// notifications, filters, rooms marked direct, knocks and leaves waiting, the
// presence it showed, the transactions it sent, its notices room, and every
// device it had with their keys, its cross-signing keys and its key backup.
// A released handle is free for anyone, and an account made later at the same
// address would otherwise take them over: its messages pushed to the earlier
// owner's devices. The receipts it left in rooms stay with the rooms, and its
// device list's change stream stays so the address's stream numbers go on
// rising for the servers that follow it.
func clients_forget(user *User, id string, address string) {
	db := networks_database()
	devices, _ := db.rows("select device from devices where user=?", address)
	for _, row := range devices {
		must(keyring_delete(address, row_string(row, "device")))
	}
	for _, table := range []string{"pushers", "presences", "onetime", "fallbacks", "messages", "signing", "signatures", "backups", "sessions"} {
		db.exec("delete from "+table+" where user=?", address)
	}
	db.exec("delete from presence where account=?", id)
	own := db_user(user, "networks")
	defer own.close()
	for _, table := range []string{"settings", "rules", "pushers", "notifications", "sieves", "directs", "pending"} {
		own.exec("delete from "+table+" where user=?", address)
	}
	own.exec("delete from sent where account=? or account=?", id, address)
	own.exec("delete from notices where account=?", id)
}

// clients_database is the networks.db of the user who holds a hosted Matrix
// address, where what the client interface keeps of that account is
// (networks_upgrade_3), open until the caller closes it; nil for an address
// no one here holds, or one whose holder's files a restore is replacing. A
// holder suspended or closing keeps what is theirs as anyone does, so what
// is taken from their account, or kept of it, is not lost when they return.
func clients_database(address string) *DB {
	id, err := spec.NewUserID(address, true)
	if err != nil {
		return nil
	}
	row, _ := networks_database().row("select user from actors where network='matrix' and domain=? and handle=? and deleted=0", strings.ToLower(string(id.Domain())), id.Local())
	if row == nil {
		return nil
	}
	var holder User
	if !db_open("db/users.db").scan(&holder, "select uid, username, role, methods, disabled, status from users where uid=?", row_string(row, "user")) || user_pending(&holder) {
		return nil
	}
	return db_user(&holder, "networks") // handle-ok: the caller closes it
}

// database is the networks.db of the session's user, for one call at once.
func (s *clients_session) database() *DB {
	return db_user_brief(s.user, "networks")
}

// clients_upload_maximum bounds a file a client uploads, as mochi.account.upload
// bounds one an app does.
func clients_upload_maximum() int64 {
	return int64(media_maximum)
}

// clients_engine answers the client interface's paths and the client's
// discovery document, on the server's Matrix domains.
func clients_engine() *engine {
	return &engine{
		name:     "matrix-client",
		prefixes: []string{"/_matrix/client/", "/_matrix/media/", "/.well-known/matrix/client"},
		setting:  "matrix",
		body:     clients_upload_maximum() + 1<<20,
		handler:  clients_route,
	}
}

// === Errors and answers ===

// clients_error answers a Matrix error.
func clients_error(c *gin.Context, status int, code string, message string) {
	c.JSON(status, map[string]any{"errcode": code, "error": message}) // i18n-ok: Matrix error codes and their text are protocol, read by clients
}

// clients_refuse answers a request that failed: where another server refused
// it, with that server's own status, code and message, and otherwise as
// forbidden, with the reason.
func clients_refuse(c *gin.Context, err error) {
	var remote gomatrix.HTTPError
	if errors.As(err, &remote) {
		var answer gomatrix.RespError
		if json.Unmarshal(remote.Contents, &answer) == nil && answer.ErrCode != "" && remote.Code >= 400 && remote.Code < 500 {
			clients_error(c, remote.Code, answer.ErrCode, answer.Err)
			return
		}
		clients_error(c, http.StatusBadGateway, "M_UNKNOWN", federation_refusal(remote))
		return
	}
	clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
}

// clients_answer writes a key store's answer.
func clients_answer(c *gin.Context, answer keyring_answer) {
	c.JSON(answer.status, answer.body)
}

// clients_body reads a request's JSON body, an empty one as {}.
func clients_body(c *gin.Context, into any) bool {
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, keyring_body_maximum+1))
	if err != nil || len(raw) > keyring_body_maximum {
		clients_error(c, http.StatusRequestEntityTooLarge, "M_TOO_LARGE", "The request is too large")
		return false
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		raw = []byte("{}")
	}
	if json.Unmarshal(raw, into) != nil {
		clients_error(c, http.StatusBadRequest, "M_NOT_JSON", "The content is not JSON")
		return false
	}
	return true
}

// clients_raw reads a request's body as it came, for the key store.
func clients_raw(c *gin.Context) (json.RawMessage, bool) {
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, keyring_body_maximum+1))
	if err != nil || len(raw) > keyring_body_maximum {
		clients_error(c, http.StatusRequestEntityTooLarge, "M_TOO_LARGE", "The request is too large")
		return nil, false
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		raw = []byte("{}")
	}
	return raw, true
}

// === Waking ===
//
// A client's sync waits for something new for its user. Something new wakes
// the syncs of the users it concerns, which look again: an event, typing or a
// receipt the members of its room, a setting its user, a presence everyone
// sharing a room with its user. A change whose reach is not worked out wakes
// every sync. Each rebuild costs its user's every room, so waking everyone for
// each event cost the server a rebuild per waiting client per event.

// A clients_wait is what a user's syncs wait on: a channel closed to wake
// them, and how many syncs wait on it, so the last to stop waiting unwoken
// takes it away rather than leave it to every wake's walk.
type clients_wait struct {
	channel chan struct{}
	waiters int
}

// clients_waking holds each waiting user's wait.
var clients_waking = map[string]*clients_wait{}
var clients_waking_lock sync.Mutex

// clients_woken, where a test sets it, is told of each user as their syncs
// are woken, before the waker goes on.
var clients_woken func(user string)

// clients_rouse wakes one user's syncs; the caller holds clients_waking_lock.
func clients_rouse(user string, waiting *clients_wait) {
	close(waiting.channel)
	delete(clients_waking, user)
	if clients_woken != nil {
		clients_woken(user)
	}
}

// clients_wake wakes the syncs of the users named, or of every user where
// none is.
func clients_wake(users ...string) {
	clients_waking_lock.Lock()
	defer clients_waking_lock.Unlock()
	if len(users) == 0 {
		for user, waiting := range clients_waking {
			clients_rouse(user, waiting)
		}
		return
	}
	for _, user := range users {
		if waiting := clients_waking[user]; waiting != nil {
			clients_rouse(user, waiting)
		}
	}
}

// clients_wake_room wakes the syncs of a room's members, whatever their
// membership, and of the users named: those an event concerns before the
// room's state names them.
func clients_wake_room(room string, users ...string) {
	clients_waking_lock.Lock()
	idle := len(clients_waking) == 0
	clients_waking_lock.Unlock()
	if idle {
		return
	}
	state := rooms_current_view(room)
	clients_waking_lock.Lock()
	defer clients_waking_lock.Unlock()
	for user, waiting := range clients_waking {
		if _, member := state[rooms_key(spec.MRoomMember, user)]; member || slices.Contains(users, user) {
			clients_rouse(user, waiting)
		}
	}
}

// clients_wake_sharing wakes the syncs of a user and of everyone here joined
// to a room the user is joined or invited to: whose syncs show the user's
// presence and the changes to their devices. The user's rooms are found once,
// and each waiting sync is looked for in them.
func clients_wake_sharing(user string) {
	clients_waking_lock.Lock()
	waiting := make([]string, 0, len(clients_waking))
	for other := range clients_waking {
		if other != user {
			waiting = append(waiting, other)
		}
	}
	clients_waking_lock.Unlock()
	concerned := []string{user}
	joined := func(id string) bool {
		row, _ := networks_database().row("select membership from events where id=?", id)
		return row_string(row, "membership") == spec.Join
	}
	if len(waiting) > 0 {
		// The member events of any kind: a room joined over federation keeps
		// those of the members already there as outliers.
		var states []rooms_state
		rows, _ := networks_database().rows("select distinct room from events where type='m.room.member' and key=?", user)
		for _, row := range rows {
			room := row_string(row, "room")
			if membership := rooms_membership(room, user); membership == spec.Join || membership == spec.Invite {
				states = append(states, rooms_current_view(room))
			}
		}
		for _, other := range waiting {
			for _, state := range states {
				if id, member := state[rooms_key(spec.MRoomMember, other)]; member && joined(id) {
					concerned = append(concerned, other)
					break
				}
			}
		}
	}
	clients_wake(concerned...)
}

// clients_waiter is what a user's sync waits on until a wake concerns them,
// and what it calls once it stops waiting.
func clients_waiter(user string) (chan struct{}, func()) {
	clients_waking_lock.Lock()
	defer clients_waking_lock.Unlock()
	waiting := clients_waking[user]
	if waiting == nil {
		waiting = &clients_wait{channel: make(chan struct{})}
		clients_waking[user] = waiting
	}
	waiting.waiters++
	return waiting.channel, func() {
		clients_waking_lock.Lock()
		defer clients_waking_lock.Unlock()
		waiting.waiters--
		if waiting.waiters == 0 && clients_waking[user] == waiting {
			delete(clients_waking, user)
		}
	}
}

// === Sessions ===

// A clients_session is a request's signed-in device: its token, the user,
// the hosted account and the device.
type clients_session struct {
	token  *Token
	user   *User
	h      *matrix_hosted
	device string
}

// clients_locked answers a suspended user's client as the specification has
// a locked account's answered: refused, with soft_logout set, so the client
// keeps its device and its keys and asks again until the suspension is
// lifted, where a refusal of its token would have it discard them. A
// suspension serves the user nothing, as a lock does; the specification's
// own suspension (M_USER_SUSPENDED) still serves their rooms, and refuses
// only what they would send.
func clients_locked(c *gin.Context) {
	c.JSON(http.StatusUnauthorized, map[string]any{"errcode": "M_USER_LOCKED", "error": "The account is suspended", "soft_logout": true}) // i18n-ok: Matrix error codes and their text are protocol, read by clients
}

// clients_authenticate reads a request's token - the Authorization header or
// the old access_token parameter - and answers its session, or writes the
// refusal. A token past its life is refused as a soft logout, which tells
// the client to refresh, and a suspended user's as their account locked
// (clients_locked).
func clients_authenticate(c *gin.Context) *clients_session {
	raw := clients_credential(c)
	if raw == "" {
		clients_error(c, http.StatusUnauthorized, "M_MISSING_TOKEN", "Missing access token")
		return nil
	}
	refuse := func(soft bool) *clients_session {
		c.JSON(http.StatusUnauthorized, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "Unknown or expired access token", "soft_logout": soft}) // i18n-ok: Matrix error codes and their text are protocol, read by clients
		return nil
	}
	busy := func() *clients_session {
		clients_busy(c)
		return nil
	}
	// A token of an account on another domain is refused as one never given
	// (signin_arrived).
	t, err := signin_token_find(clients_token_query, token_hash(raw))
	if err != nil {
		return busy()
	}
	if t == nil || t.Kind != token_signin {
		return refuse(false)
	}
	arrived, err := signin_token_arrived_read(c, t.User, t.Account)
	if err != nil {
		return busy()
	}
	if !arrived {
		return refuse(false)
	}
	if t.Expires > 0 && now() > t.Expires {
		// One that expired is still in the store: the client refreshes it,
		// once its user is no longer suspended.
		if user_suspended(t.User) {
			clients_locked(c)
			return nil
		}
		return refuse(true)
	}
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)
	if t.Network != "matrix" || t.Device == "" {
		return refuse(false)
	}
	if !clients_scoped(t) {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The token does not allow the client interface")
		return nil
	}
	// A user gone ends the device; a suspended one keeps it, refused. One
	// read of the user decides, so a suspension lifted as the request is
	// answered never has a suspended user's device taken for one gone. A read
	// that fails asks the client to come back, its session kept.
	user, err := signin_user(t.User)
	clients_deciding()
	if err != nil {
		return busy()
	}
	if user == nil {
		return refuse(false)
	}
	if user.Suspended {
		clients_locked(c)
		return nil
	}
	// A user whose files a restore is replacing is asked to come back, as
	// every other way in asks them, and their client keeps its session: a
	// Matrix client syncs without pause, and would open their files mid-swap.
	// One closing keeps signing in, as their account's data is still theirs.
	if user_pending(user) {
		c.Header("Retry-After", "60")
		clients_error(c, http.StatusServiceUnavailable, "M_UNKNOWN", "The account is being restored")
		return nil
	}
	account, err := account_hosted_read(user, t.Account)
	if err != nil {
		return busy()
	}
	h, err := matrix_hosted_read(user, account)
	if err != nil {
		return busy()
	}
	if h == nil {
		return refuse(false)
	}
	clients_authenticating()
	sessions := db_open("db/sessions.db")
	sessions.exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used", t.Hash, t.User, now())
	db := networks_database()
	made := must(db.row("insert or ignore into devices (user, device, name, created) values (?, ?, ?, ?) returning device", h.address, t.Device, t.Name, now())) != nil
	// A device signed out since its token was read here is not made again:
	// the row this request made goes, with its record of use, unless another
	// sign-in names the device, and the request is refused, its token gone. A
	// row it did not make is the sign-out's to take, and is left to it. A
	// read that fails leaves the request as it was. The device is held
	// (signin_device_hold) across the look and the delete, so a sign-in
	// naming it, or a refresh between ending its old token and minting its
	// new one, does not lose the row it found made.
	if made {
		release := signin_device_hold(t.User, t.Account, t.Device)
		defer release()
		users := db_open("db/users.db")
		if live, err := users.exists("select 1 from tokens where hash=?", t.Hash); err == nil && !live {
			if named, err := users.exists("select 1 from tokens where user=? and account=? and kind=? and device=?", t.User, t.Account, token_signin, t.Device); err == nil && !named {
				db.exec("delete from devices where user=? and device=?", h.address, t.Device)
			}
			sessions.exec("delete from accesses where hash=?", t.Hash)
			return refuse(false)
		}
	}
	db.exec("update devices set seen=? where user=? and device=?", now(), h.address, t.Device)
	return &clients_session{token: t, user: user, h: h, device: t.Device}
}

// clients_authenticating runs as a request's token has been read and before
// its device is recorded; tests sign the device out there.
var clients_authenticating = func() {}

// clients_deciding runs as a request's user has been read and before what
// was read is answered; tests lift the user's suspension there.
var clients_deciding = func() {}

// clients_held answers the session of a suspended user's device for signing
// it out, which a suspension leaves them (clients_logout), or nil, writing
// nothing, for any other, which clients_authenticate answers. Its token may
// be past its life: a suspended user's is kept for the client to renew once
// the suspension is lifted (clients_locked), so it is still the device's. A
// user whose files a restore is replacing is not answered, as
// clients_authenticate asks them to come back. A read that fails answers its
// error, on which the request is asked to come back (clients_busy), not
// answered as one clients_authenticate refuses.
func clients_held(c *gin.Context) (*clients_session, error) {
	raw := clients_credential(c)
	if raw == "" {
		return nil, nil
	}
	t, err := signin_token_find(clients_token_query, token_hash(raw))
	if err != nil || t == nil || t.Kind != token_signin || t.Network != "matrix" || t.Device == "" {
		return nil, err
	}
	arrived, err := signin_token_arrived_read(c, t.User, t.Account)
	if err != nil || !arrived {
		return nil, err
	}
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)
	if !clients_scoped(t) {
		return nil, nil
	}
	user, err := signin_user(t.User)
	if err != nil || user == nil || !user.Suspended || user_pending(user) {
		return nil, err
	}
	// signin_user reads no more of a suspended user; their device's account
	// is read through their identity.
	identity, err := user.identity_read()
	if err != nil || identity == nil {
		return nil, err
	}
	user.Identity, user.Preferences = identity, user_preferences_load(user)
	account, err := account_hosted_read(user, t.Account)
	if err != nil {
		return nil, err
	}
	h, err := matrix_hosted_read(user, account)
	if err != nil || h == nil {
		return nil, err
	}
	return &clients_session{token: t, user: user, h: h, device: t.Device}, nil
}

// clients_token_query reads the sign-in a request's token names.
const clients_token_query = "select hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device, scram, password from tokens where hash=?"

// clients_busy asks a client to come back, its session kept, after a read
// that failed - of the token, where its account is reached, the user or the
// account: an unknown token would tell it its session is gone, and it would
// discard its keys with it.
func clients_busy(c *gin.Context) {
	c.Header("Retry-After", strconv.Itoa(signin_busy))
	clients_error(c, http.StatusServiceUnavailable, "M_UNKNOWN", "The account could not be read now")
}

// clients_logout signs the session's device out, or every device signed in
// to its account. A list of the devices that cannot be read fails the
// request, rather than answer them signed out (clients_device_delete).
func clients_logout(c *gin.Context, s *clients_session, all bool) {
	devices := []string{s.device}
	if all {
		devices = nil
		rows := must(db_open("db/users.db").rows("select device from tokens where user=? and account=? and kind=? and network='matrix'", s.user.UID, s.h.id, token_signin))
		for _, row := range rows {
			devices = append(devices, row_string(row, "device"))
		}
	}
	for _, device := range devices {
		clients_device_delete(s, device)
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// === Routing ===

// clients_route answers one request of a Matrix client.
func clients_route(c *gin.Context) bool {
	c.Header("Access-Control-Allow-Origin", "*")
	c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
	c.Header("Access-Control-Allow-Headers", "X-Requested-With, Content-Type, Authorization")
	if c.Request.Method == "OPTIONS" {
		c.AbortWithStatus(http.StatusOK)
		return true
	}
	domain := federation_domain(c)
	clients_adopt(domain)
	if !federation_local(domain) {
		clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "No Matrix server here")
		return true
	}
	path := url_escaped(c.Request.URL)
	if path == "/.well-known/matrix/client" {
		c.JSON(http.StatusOK, map[string]any{"m.homeserver": map[string]any{"base_url": clients_base(domain)}})
		return true
	}
	area, parts := clients_parts(path)
	switch {
	// The authenticated media paths are the client interface's, under
	// client/v1/media.
	case area == "media" || (area == "client" && len(parts) > 0 && parts[0] == "media"):
		clients_media(c, parts)
	case area == "client":
		clients_dispatch(c, domain, parts)
	default:
		clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "Unrecognised request")
	}
	return true
}

// clients_base is the address clients reach a domain's server at.
func clients_base(domain spec.ServerName) string {
	return strings.TrimSuffix(network_scheme, "://") + "://" + string(domain)
}

// clients_parts splits a request's path after /_matrix/client/ or
// /_matrix/media/ and its version - v1, v3, r0, or unstable with or without
// its namespace - into its parts, each unescaped as a part, so an escaped
// slash in an id stays in it. A trailing slash is dropped, an empty state key
// being the same as none; a path with an empty part within it is not one, so
// no two readers of a route can disagree about it.
func clients_parts(path string) (string, []string) {
	area := ""
	rest := ""
	for _, prefix := range []string{"client", "media"} {
		if r, ok := strings.CutPrefix(path, "/_matrix/"+prefix+"/"); ok {
			area, rest = prefix, r
		}
	}
	if area == "" {
		return "", nil
	}
	parts := strings.Split(rest, "/")
	if len(parts) > 0 {
		switch {
		case parts[0] == "unstable" && len(parts) > 1 && strings.Contains(parts[1], "."):
			parts = parts[2:]
		case parts[0] == "v1", parts[0] == "v3", parts[0] == "r0", parts[0] == "unstable":
			parts = parts[1:]
		}
	}
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	if slices.Contains(parts, "") {
		return "", nil
	}
	for i, part := range parts {
		if unescaped, err := url.PathUnescape(part); err == nil {
			parts[i] = unescaped
		}
	}
	return area, parts
}

// clients_match matches a request's parts to a pattern of parts, "*" taking
// any one part, and answers those it took.
func clients_match(parts []string, pattern ...string) ([]string, bool) {
	if len(parts) != len(pattern) {
		return nil, false
	}
	var taken []string
	for i, p := range pattern {
		switch {
		case p == "*":
			taken = append(taken, parts[i])
		case p != parts[i]:
			return nil, false
		}
	}
	return taken, true
}

// clients_methods are the methods the client interface's fixed paths take.
var clients_methods = map[string][]string{
	"versions": {"GET"}, "login": {"GET", "POST"}, "refresh": {"POST"}, "auth_metadata": {"GET"}, "auth_issuer": {"GET"},
	"register": {"GET", "POST"}, "register/available": {"GET"}, "account/whoami": {"GET"}, "logout": {"POST"},
	"logout/all": {"POST"}, "capabilities": {"GET"}, "devices": {"GET"}, "delete_devices": {"POST"},
	"account/3pid": {"GET"}, "account/password": {"POST"}, "account/deactivate": {"POST"}, "voip/turnServer": {"GET"},
	"thirdparty/protocols": {"GET"}, "user_directory/search": {"POST"}, "keys/changes": {"GET"},
}

// clients_closing_allowed reports whether a closing user's client may make a
// request: every read, POSTs that only read included, and the writes that stay
// with the user - account data, tags, filters, pushers and their rules, the
// key backup, private receipts, forgetting a room, removing devices and
// signing out, and reports to this server. Whatever would reach other people
// (an event, a membership, a public receipt, typing, presence, a profile, a
// device's name or the keys other devices fetch or claim, a message to
// devices, the room directory) is refused, and so is any route not named
// here, so one added later is refused until it is. A sync keeps reading but
// sets no presence (clients_present), and an upload is refused
// (clients_media).
func clients_closing_allowed(method string, parts []string) bool {
	if method == "GET" || method == "HEAD" {
		return true
	}
	switch method + " " + strings.Join(parts, "/") {
	case "POST sync", "POST search", "POST publicRooms", "POST user_directory/search", "POST keys/query",
		"POST logout", "POST logout/all", "POST delete_devices", "POST pushers/set":
		return true
	}
	if len(parts) == 0 {
		return false
	}
	switch parts[0] {
	case "room_keys", "pushrules":
		return true
	case "devices":
		// Removing a device signs it out; renaming one is told to every
		// server sharing a room (keyring_changed), so is not.
		return len(parts) == 2 && method == "DELETE"
	case "users":
		return len(parts) == 3 && parts[2] == "report"
	case "user":
		if len(parts) == 3 && parts[2] == "filter" || len(parts) == 4 && parts[2] == "account_data" {
			return true
		}
		return len(parts) >= 5 && parts[2] == "rooms" && (parts[4] == "account_data" || parts[4] == "tags")
	case "rooms":
		if len(parts) == 3 && parts[2] == "forget" || len(parts) >= 3 && parts[2] == "report" {
			return true
		}
		return len(parts) == 5 && parts[2] == "receipt" && parts[3] == "m.read.private"
	}
	return false
}

// clients_dispatch answers a client request by its method and parts: first
// those that need no sign-in, then the signed-in device's.
func clients_dispatch(c *gin.Context, domain spec.ServerName, parts []string) {
	method := c.Request.Method
	route := method + " " + strings.Join(parts, "/")
	switch route {
	case "GET versions":
		clients_versions(c)
		return
	case "GET login":
		c.JSON(http.StatusOK, map[string]any{"flows": []any{map[string]any{"type": "m.login.password"}}})
		return
	case "POST login":
		clients_login(c, domain)
		return
	case "POST refresh":
		clients_refresh(c)
		return
	case "GET auth_metadata":
		document := signin_document(c)
		if document["issuer"] == "" {
			clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "No sign-in server here")
			return
		}
		document["account_management_uri"] = signin_issuer(c) + "/settings/user/networks"
		c.JSON(http.StatusOK, document)
		return
	case "GET auth_issuer":
		issuer := signin_issuer(c)
		if issuer == "" {
			clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "No sign-in server here")
			return
		}
		c.JSON(http.StatusOK, map[string]any{"issuer": issuer})
		return
	case "GET register", "POST register", "GET register/available":
		switch {
		case !clients_registration:
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Accounts are made in Mochi")
		case route == "POST register":
			clients_register(c, domain)
		case route == "GET register/available":
			clients_register_available(c, domain)
		default:
			c.JSON(http.StatusOK, clients_register_flows())
		}
		return
	}
	// A fixed path asked with a method it does not take is told so, signed
	// in or not, as Synapse answers it.
	if methods, known := clients_methods[strings.Join(parts, "/")]; known && !slices.Contains(methods, method) {
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
		return
	}
	if taken, ok := clients_match(parts, "profile", "*"); ok && method == "GET" {
		clients_profile_get(c, domain, taken[0], "")
		return
	}
	if taken, ok := clients_match(parts, "profile", "*", "*"); ok && method == "GET" {
		clients_profile_get(c, domain, taken[0], taken[1])
		return
	}
	// A suspended user may still sign their devices out, which
	// clients_authenticate refuses them (clients_held).
	if route == "POST logout" || route == "POST logout/all" {
		s, err := clients_held(c)
		if err != nil {
			clients_busy(c)
			return
		}
		if s != nil {
			clients_logout(c, s, route == "POST logout/all")
			return
		}
	}
	s := clients_authenticate(c)
	if s == nil {
		return
	}
	// A closing user keeps reading their account but sends nothing, as
	// nothing of a closing user is published (user_quiet); a mid-restore one
	// was asked to come back above.
	if user_quiet(s.user) && !clients_closing_allowed(method, parts) {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The account is closing")
		return
	}
	if clients_rooms_dispatch(c, s, parts) || sync_dispatch(c, s, parts) || pushers_dispatch(c, s, parts) {
		return
	}
	switch route {
	case "GET account/whoami":
		c.JSON(http.StatusOK, map[string]any{"user_id": s.h.address, "device_id": s.device, "is_guest": false})
		return
	case "POST logout", "POST logout/all":
		clients_logout(c, s, route == "POST logout/all")
		return
	case "GET capabilities":
		clients_capabilities(c)
		return
	case "GET devices":
		clients_devices(c, s)
		return
	case "POST delete_devices":
		var body struct {
			Devices []string        `json:"devices"`
			Auth    json.RawMessage `json:"auth"`
		}
		if !clients_body(c, &body) || !clients_interactive(c, s, body.Auth) {
			return
		}
		for _, device := range body.Devices {
			if !clients_device_delete(s, device) {
				clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Mochi's own device cannot be removed here")
				return
			}
		}
		c.JSON(http.StatusOK, map[string]any{})
		return
	case "GET account/3pid":
		c.JSON(http.StatusOK, map[string]any{"threepids": []any{}})
		return
	case "POST account/password", "POST account/deactivate":
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "This is done in Mochi")
		return
	case "GET voip/turnServer", "GET thirdparty/protocols":
		c.JSON(http.StatusOK, map[string]any{})
		return
	case "POST user_directory/search":
		clients_directory_search(c, s)
		return
	case "GET keys/changes":
		clients_key_changes(c, s)
		return
	}
	if taken, ok := clients_match(parts, "devices", "*"); ok {
		clients_device(c, s, taken[0])
		return
	}
	if taken, ok := clients_match(parts, "profile", "*", "*"); ok && method == "PUT" {
		clients_profile_set(c, s, taken[0], taken[1])
		return
	}
	if taken, ok := clients_match(parts, "users", "*", "report"); ok && method == "POST" {
		clients_report_user(c, s, taken[0])
		return
	}
	if taken, ok := clients_match(parts, "presence", "*", "status"); ok {
		clients_presence(c, s, taken[0])
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "filter"); ok && method == "POST" {
		clients_filter_create(c, s, taken[0])
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "filter", "*"); ok && method == "GET" {
		clients_filter_get(c, s, taken[0], taken[1])
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "account_data", "*"); ok {
		clients_data(c, s, taken[0], "", taken[1])
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "rooms", "*", "account_data", "*"); ok {
		clients_data(c, s, taken[0], taken[1], taken[2])
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "rooms", "*", "tags"); ok && method == "GET" {
		clients_tags(c, s, taken[0], taken[1], "")
		return
	}
	if taken, ok := clients_match(parts, "user", "*", "rooms", "*", "tags", "*"); ok {
		clients_tags(c, s, taken[0], taken[1], taken[2])
		return
	}
	// The key store's own: device and one-time keys, cross-signing, what is
	// sent to devices, and the key backup.
	if len(parts) > 0 && (parts[0] == "keys" || parts[0] == "sendToDevice" || parts[0] == "room_keys") {
		body, ok := clients_raw(c)
		if !ok {
			return
		}
		escaped := make([]string, len(parts))
		for i, part := range parts {
			escaped[i] = url.PathEscape(part)
		}
		path := strings.Join(escaped, "/")
		if c.Request.URL.RawQuery != "" {
			path += "?" + c.Request.URL.RawQuery
		}
		answer := keyring_request(c.Request.Context(), s.h.id, s.h.address, s.device, method, path, body, false)
		// What the key store refuses until the account's password confirms
		// it - replacing the master cross-signing key, which replaces the
		// account's identity - is asked again with the password, as the
		// specification has it. A device signed in through the sign-in
		// server has no password to give and is refused, until the
		// specification's m.oauth stage, which approves the reset at the
		// account's management page, is offered.
		if answer.interactive {
			var request struct {
				Auth json.RawMessage `json:"auth"`
			}
			json.Unmarshal(body, &request)
			if !clients_interactive(c, s, request.Auth) {
				return
			}
			answer = keyring_request(c.Request.Context(), s.h.id, s.h.address, s.device, method, path, body, true)
		}
		clients_answer(c, answer)
		return
	}
	clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "Unrecognised request")
}

// clients_versions is what the server speaks: the specification's versions,
// and sliding sync, which Element X needs.
func clients_versions(c *gin.Context) {
	c.JSON(http.StatusOK, map[string]any{
		"versions": []string{"r0.6.1", "v1.1", "v1.2", "v1.3", "v1.4", "v1.5", "v1.6", "v1.7", "v1.8", "v1.9", "v1.10", "v1.11", "v1.12"},
		"unstable_features": map[string]any{
			"org.matrix.simplified_msc3575": true,
			"org.matrix.msc3916.stable":     true,
			"org.matrix.e2e_cross_signing":  true,
			"org.matrix.msc2965":            true,
		},
	})
}

// clients_capabilities is what the server lets a client do.
func clients_capabilities(c *gin.Context) {
	available := map[string]string{}
	for _, version := range rooms_supported() {
		if v, err := gomatrixserverlib.GetRoomVersion(version); err == nil && v.Stable() {
			available[string(version)] = "stable"
		} else {
			available[string(version)] = "unstable"
		}
	}
	c.JSON(http.StatusOK, map[string]any{"capabilities": map[string]any{
		"m.change_password": map[string]any{"enabled": false},
		"m.room_versions":   map[string]any{"default": string(rooms_version_default), "available": available},
		"m.set_displayname": map[string]any{"enabled": true},
		"m.set_avatar_url":  map[string]any{"enabled": true},
		"m.3pid_changes":    map[string]any{"enabled": false},
		"m.get_login_token": map[string]any{"enabled": false},
	}})
}

// === Signing in the old way ===

// clients_login signs a device in with a password minted for it: the
// account's address, or its name on the domain asked, and the password.
// The client may ask for a token that expires, with a refresh token.
func clients_login(c *gin.Context, domain spec.ServerName) {
	var body struct {
		Type       string `json:"type"`
		Identifier struct {
			Type string `json:"type"`
			User string `json:"user"`
		} `json:"identifier"`
		User     string `json:"user"`
		Password string `json:"password"`
		Device   string `json:"device_id"`
		Name     string `json:"initial_device_display_name"`
		Refresh  bool   `json:"refresh_token"`
	}
	if !clients_body(c, &body) {
		return
	}
	if body.Type != "m.login.password" {
		clients_error(c, http.StatusBadRequest, "M_UNKNOWN", "Sign in with the password Mochi made for the device")
		return
	}
	name := body.Identifier.User
	if name == "" {
		name = body.User
	}
	if (body.Identifier.Type != "" && body.Identifier.Type != "m.id.user") || name == "" {
		clients_error(c, http.StatusBadRequest, "M_UNKNOWN", "Sign in with the account's address")
		return
	}
	address := name
	if !strings.HasPrefix(address, "@") {
		address = "@" + name + ":" + string(domain)
	}
	ip := rate_limit_client_ip(c)
	if !rate_limit_password(ip, activitypub_host(c), "matrix") {
		clients_limited(c, ip)
		return
	}
	// An address on another domain is not one to sign in to here
	// (password_check_here).
	user, row, password := password_check_here(c, "matrix", address, clients_password(address, body.Password))
	if user == nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The address or the password is wrong")
		return
	}
	h := matrix_hosted_of(user, row)
	if h == nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The address or the password is wrong")
		return
	}
	rate_limit_password_refund(ip, activitypub_host(c))
	label := strings.TrimSpace(body.Name)
	if label == "" {
		label = password.Name
	}
	if len(body.Device) > 100 || strings.ContainsAny(body.Device, "/ ") {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid device id")
		return
	}
	if mine := encryption_device_of(user, h.id); body.Device != "" && body.Device == mine {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "That device is Mochi's own")
		return
	}
	// A device a client's sign-in holds is not a password's to sign in as,
	// since the token would read that device's messages and could sign it
	// out; a password sign-in is no client's, so one signing in again as a
	// device a password sign-in holds keeps it (signin_device_free). The
	// device is held from the check to the minting, as a client's is
	// (signin_issue).
	release := signin_device_hold(user.UID, h.id, body.Device)
	defer release()
	if body.Device != "" && !signin_device_free(user, "", h.id, body.Device) {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "That device is another client's")
		return
	}
	if err := clients_reclaim(user, h.id, body.Device); err != nil {
		c.Header("Retry-After", strconv.Itoa(signin_busy))
		clients_error(c, http.StatusServiceUnavailable, "M_UNKNOWN", "The device could not be signed in now")
		return
	}
	m, err := signin_mint(user, "", label, "matrix", h.id, clients_api_scopes[0], "", body.Device, body.Refresh, password.Hash)
	if err == signin_revoked {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The address or the password is wrong")
		return
	}
	if m == nil {
		clients_error(c, http.StatusInternalServerError, "M_UNKNOWN", "No token")
		return
	}
	// A sign-in naming a device it already holds ends the device's earlier
	// tokens, as the specification asks; the device stays, and its keys with
	// it. Still under the device's hold, so no other sign-in to it is between.
	if body.Device != "" {
		rows, _ := db_open("db/users.db").rows("select hash from tokens where user=? and account=? and kind=? and network='matrix' and device=? and hash!=?", user.UID, h.id, token_signin, m.device, token_hash(m.token))
		for _, row := range rows {
			token_delete(row_string(row, "hash"))
		}
	}
	answer := map[string]any{
		"user_id":      h.address,
		"access_token": m.token,
		"device_id":    m.device,
		"home_server":  string(domain),
		"well_known":   map[string]any{"m.homeserver": map[string]any{"base_url": clients_base(domain)}},
	}
	if m.refresh != "" {
		answer["refresh_token"] = m.refresh
		answer["expires_in_ms"] = (m.expires - now()) * 1000
	}
	c.JSON(http.StatusOK, answer)
}

// === Registering, in development only ===
//
// Accounts are made in Mochi. A development server with [development]
// registration on makes them through the client interface too, so a test
// suite that registers its people, as Complement does, can drive the engine:
// each registration is a user, their handle on the domain the registration
// came by, one the server serves, and a hosted Matrix account on it, the
// password given kept as one minted for it.

// clients_registration is whether the client interface takes registrations.
var clients_registration = false

// clients_adopt registers the host a request came by as a verified domain,
// where it has none, while registrations are taken: a test suite reaches the
// server it drives by the name it gave it, which its people register on and
// other servers send to, and no owner is there to add it first. A host that
// is no domain name, localhost or an address, is left alone.
func clients_adopt(domain spec.ServerName) {
	if !clients_registration {
		return
	}
	name := domain_normalise(federation_host(domain))
	if name == "" || name == "localhost" || net.ParseIP(name) != nil || !domain_name_valid(name) || strings.HasPrefix(name, "*.") || domain_lookup(name) != nil {
		return
	}
	held := lock("domains automatic")
	held.Lock()
	defer held.Unlock()
	if domain_lookup(name) != nil {
		return
	}
	if _, err := domain_register(name); err != nil {
		warn("Unable to register domain %s for registrations: %v", name, err)
		return
	}
	if err := domain_update(name, map[string]any{"verified": 1}); err != nil {
		warn("Unable to mark domain %s verified: %v", name, err)
	}
	info("Registered domain %s, which registrations came by", name)
}

// clients_localpart is the form of a name registered: a Matrix localpart of
// letters, digits, hyphens and underscores. A registration records its handle
// itself, so the names a test suite gives, such as user-1-alice, are taken
// though Mochi's own rules for a handle a person reserves are narrower.
var clients_localpart = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// clients_register_flows is the one stage a registration asks.
func clients_register_flows() map[string]any {
	return map[string]any{"flows": []any{map[string]any{"stages": []string{"m.login.dummy"}}}, "params": map[string]any{}, "session": random_alphanumeric(24)}
}

// clients_register makes an account for a name on the domain the request came
// by, one the server serves, once the client has answered the dummy stage,
// and signs a device in to it unless asked not to.
func clients_register(c *gin.Context, domain spec.ServerName) {
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
		Device   string `json:"device_id"`
		Name     string `json:"initial_device_display_name"`
		Inhibit  bool   `json:"inhibit_login"`
		Refresh  bool   `json:"refresh_token"`
		Auth     struct {
			Type string `json:"type"`
		} `json:"auth"`
	}
	if !clients_body(c, &body) {
		return
	}
	if c.Query("kind") == "guest" {
		clients_error(c, http.StatusForbidden, "M_GUEST_ACCESS_FORBIDDEN", "Guests are not taken")
		return
	}
	if !domain_served(string(domain)) {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Accounts are registered on a domain the server serves")
		return
	}
	if body.Auth.Type != "m.login.dummy" {
		c.JSON(http.StatusUnauthorized, clients_register_flows())
		return
	}
	name := strings.ToLower(strings.TrimSpace(body.Username))
	if name == "" {
		name = "user" + strings.ToLower(random_alphanumeric(10))
	}
	if !clients_localpart.MatchString(name) {
		clients_error(c, http.StatusBadRequest, "M_INVALID_USERNAME", "The name is not one Mochi can hold")
		return
	}
	if len(body.Device) > 100 || strings.ContainsAny(body.Device, "/ ") {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid device id")
		return
	}
	// Mochi holds user-1 and user_1 as one name, written the second way,
	// which is the account's address.
	name = handle_normalise(name)
	user, account, err := clients_register_account(string(domain), name, body.Password)
	if err != nil {
		if err == clients_taken {
			clients_error(c, http.StatusBadRequest, "M_USER_IN_USE", "The name is taken")
			return
		}
		clients_error(c, http.StatusBadRequest, "M_UNKNOWN", err.Error())
		return
	}
	address := network_address("matrix", name, string(domain))
	if body.Inhibit {
		c.JSON(http.StatusOK, map[string]any{"user_id": address, "home_server": string(domain)})
		return
	}
	label := strings.TrimSpace(body.Name)
	if label == "" {
		label = name
	}
	// The sign-in ends with the password the registration chose.
	password := ""
	if body.Password != "" {
		password = token_hash(clients_password(address, body.Password))
	}
	m, err := signin_mint(user, "", label, "matrix", account, clients_api_scopes[0], "", body.Device, body.Refresh, password)
	if err == signin_revoked {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The password was revoked")
		return
	}
	if m == nil {
		clients_error(c, http.StatusInternalServerError, "M_UNKNOWN", "No token")
		return
	}
	answer := map[string]any{"user_id": address, "access_token": m.token, "device_id": m.device, "home_server": string(domain)}
	if m.refresh != "" {
		answer["refresh_token"] = m.refresh
		answer["expires_in_ms"] = (m.expires - now()) * 1000
	}
	c.JSON(http.StatusOK, answer)
}

// clients_taken is the error of a name someone holds already.
var clients_taken = fmt.Errorf("taken")

// clients_register_account makes a registration's user, with an identity
// named for them, their handle and a hosted Matrix account on it, and keeps
// the password given for it. Answers the user and the account's id.
func clients_register_account(domain string, name string, password string) (*User, string, error) {
	if handle_get(domain, handle_normalise(name)) != nil {
		return nil, "", clients_taken
	}
	address := email_address(name + "@" + domain)
	if address == "" {
		address = name + "@registration.invalid"
	}
	if user_by_username(address) != nil {
		return nil, "", clients_taken
	}
	user, problem := user_create(address)
	if user == nil {
		return nil, "", fmt.Errorf("cannot make the user: %s", problem)
	}
	if _, err := entity_create(user, "person", name, "public", ""); err != nil {
		return nil, "", fmt.Errorf("cannot make the identity: %v", err)
	}
	// Each name registered is a person's own: a test suite's user-1 and
	// user-2 are two people, not names under one person's user.
	h := &handle{Domain: domain, Name: handle_normalise(name), User: user.UID, Kind: "handle", Created: now()}
	db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values (?, ?, ?, '', ?, ?)", h.Domain, h.Name, h.User, h.Kind, h.Created)
	account, err := account_hosted_add(user, "matrix", h)
	if err != nil {
		return nil, "", fmt.Errorf("cannot make the account: %v", err)
	}
	if password != "" {
		password_store(user, account, "matrix", "registration", clients_password(network_address("matrix", h.Name, domain), password))
	}
	return user, account, nil
}

// clients_password is a password as Mochi keeps it for the account at an
// address: one a registration in development chose is kept with the prefix
// every minted password carries and the account's id, since a test suite
// gives every person the same one, and found again by them.
func clients_password(address string, password string) string {
	if !clients_registration || password == "" || strings.HasPrefix(password, "mochi-") {
		return password
	}
	_, row := account_by_address("matrix", address)
	if row == nil {
		return password
	}
	return "mochi-" + row_string(row, "id") + "-" + password
}

// clients_register_available says whether a name may be registered.
func clients_register_available(c *gin.Context, domain spec.ServerName) {
	name := strings.ToLower(strings.TrimSpace(c.Query("username")))
	if !clients_localpart.MatchString(name) {
		clients_error(c, http.StatusBadRequest, "M_INVALID_USERNAME", "The name is not one Mochi can hold")
		return
	}
	if handle_get(string(domain), handle_normalise(name)) != nil {
		clients_error(c, http.StatusBadRequest, "M_USER_IN_USE", "The name is taken")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"available": true})
}

// clients_refresh renews a token a device signed in for the old way, by its
// refresh token: the old tokens end, and the device keeps its id. The refresh
// token lasts so long unused (token_idle), the time a suspension holds it not
// counted (tokens_restart).
func clients_refresh(c *gin.Context) {
	var body struct {
		Refresh string `json:"refresh_token"`
	}
	if !clients_body(c, &body) {
		return
	}
	// A read that fails, of the token, the user, the account or when the
	// token was last used, keeps the sign-in and asks the client to come
	// back, as a failed ending does (signin_busy), rather than telling it the
	// token is gone.
	busy := func() {
		c.Header("Retry-After", strconv.Itoa(signin_busy))
		clients_error(c, http.StatusServiceUnavailable, "M_UNKNOWN", "The refresh token could not be renewed now")
	}
	if body.Refresh == "" {
		clients_error(c, http.StatusUnauthorized, "M_UNKNOWN_TOKEN", "Unknown refresh token")
		return
	}
	t, err := signin_token_find("select hash, user, name, scopes, created, kind, client, account, network, device, password from tokens where refresh=? and kind=? and network='matrix' and client=''", token_hash(body.Refresh), token_signin)
	if err != nil {
		busy()
		return
	}
	// One of an account on another domain is refused as one never given,
	// and not ended (signin_arrived).
	arrived := false
	if t != nil {
		if arrived, err = signin_token_arrived_read(c, t.User, t.Account); err != nil {
			busy()
			return
		}
	}
	if !arrived {
		clients_error(c, http.StatusUnauthorized, "M_UNKNOWN_TOKEN", "Unknown refresh token")
		return
	}
	// A suspended user's sign-in is kept, and renews once the suspension is
	// lifted (clients_locked); so does that of a user whose files a restore
	// is replacing, asked to come back as clients_authenticate asks them.
	user, err := signin_user(t.User)
	if err != nil {
		busy()
		return
	}
	if user != nil && user.Suspended {
		clients_locked(c)
		return
	}
	if user_pending(user) {
		c.Header("Retry-After", "60")
		clients_error(c, http.StatusServiceUnavailable, "M_UNKNOWN", "The account is being restored")
		return
	}
	var row map[string]any
	if user != nil {
		if row, err = account_hosted_read(user, t.Account); err != nil {
			busy()
			return
		}
	}
	idle, err := token_idle(t.Hash, t.Created)
	if err != nil {
		busy()
		return
	}
	if idle > signin_refresh_lifetime || row == nil {
		token_delete(t.Hash)
		clients_error(c, http.StatusUnauthorized, "M_UNKNOWN_TOKEN", "The refresh token has expired")
		return
	}
	// The device is held from the old tokens' end to the new ones' minting,
	// so no client's sign-in finds it free between (signin_issue). A redeem
	// of the same refresh token that ended them first leaves this one
	// nothing to renew (signin_spend).
	release := signin_device_hold(t.User, t.Account, t.Device)
	defer release()
	spent, err := signin_spend(t.Hash)
	if err != nil {
		busy()
		return
	}
	if !spent {
		clients_error(c, http.StatusUnauthorized, "M_UNKNOWN_TOKEN", "Unknown refresh token")
		return
	}
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)
	m, err := signin_mint(user, "", t.Name, "matrix", t.Account, strings.Join(t.Scopes, " "), "", t.Device, true, t.Password)
	if err == signin_revoked {
		clients_error(c, http.StatusUnauthorized, "M_UNKNOWN_TOKEN", "The refresh token has expired")
		return
	}
	if m == nil {
		clients_error(c, http.StatusInternalServerError, "M_UNKNOWN", "No token")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"access_token": m.token, "refresh_token": m.refresh, "expires_in_ms": (m.expires - now()) * 1000})
}

// clients_interactive checks the user-interactive authentication an action
// asks for: a password minted for the account. Without one, the client is
// told what to send; writes the refusal.
func clients_interactive(c *gin.Context, s *clients_session, raw json.RawMessage) bool {
	var auth struct {
		Type       string `json:"type"`
		Password   string `json:"password"`
		Session    string `json:"session"`
		Identifier struct {
			User string `json:"user"`
		} `json:"identifier"`
	}
	flows := map[string]any{"flows": []any{map[string]any{"stages": []string{"m.login.password"}}}, "params": map[string]any{}, "session": random_alphanumeric(24)}
	if len(raw) == 0 || string(raw) == "null" || json.Unmarshal(raw, &auth) != nil || auth.Type == "" {
		c.JSON(http.StatusUnauthorized, flows)
		return false
	}
	if auth.Type != "m.login.password" {
		flows["errcode"], flows["error"] = "M_UNRECOGNIZED", "Use the password Mochi made for a device" // i18n-ok: Matrix error codes and their text are protocol, read by clients
		c.JSON(http.StatusUnauthorized, flows)
		return false
	}
	ip := rate_limit_client_ip(c)
	if !rate_limit_password(ip, activitypub_host(c), "matrix") {
		clients_limited(c, ip)
		return false
	}
	if user, row, _ := password_check("matrix", s.h.address, clients_password(s.h.address, auth.Password)); user == nil || user.UID != s.user.UID || row_string(row, "id") != s.h.id {
		flows["errcode"], flows["error"] = "M_FORBIDDEN", "The password is wrong" // i18n-ok: Matrix error codes and their text are protocol, read by clients
		c.JSON(http.StatusUnauthorized, flows)
		return false
	}
	rate_limit_password_refund(ip, activitypub_host(c))
	return true
}

// clients_limited refuses a password tried from an address that has had its
// tries on the domain asked (rate_limit_password), saying when it may try
// again.
func clients_limited(c *gin.Context, ip string) {
	wait := rate_limit_password_retry(ip, activitypub_host(c))
	c.Header("Retry-After", strconv.Itoa(wait))
	c.JSON(http.StatusTooManyRequests, map[string]any{"errcode": "M_LIMIT_EXCEEDED", "error": "Too many sign-in attempts", "retry_after_ms": wait * 1000}) // i18n-ok: Matrix error codes and their text are protocol, read by clients
}

// === Devices ===

// clients_devices answers the account's devices: each client signed in, and
// Mochi's own.
func clients_devices(c *gin.Context, s *clients_session) {
	rows, _ := networks_database().rows("select device, name, seen from devices where user=? order by created", s.h.address)
	devices := []map[string]any{}
	for _, row := range rows {
		devices = append(devices, clients_device_json(row))
	}
	c.JSON(http.StatusOK, map[string]any{"devices": devices})
}

// clients_device_json is a device as clients see it.
func clients_device_json(row map[string]any) map[string]any {
	device := map[string]any{"device_id": row_string(row, "device"), "display_name": row_string(row, "name")}
	if seen := row_int(row, "seen"); seen > 0 {
		device["last_seen_ts"] = seen * 1000
	}
	return device
}

// clients_device answers one device: reading it, renaming it, or removing it
// with the user's password.
func clients_device(c *gin.Context, s *clients_session, device string) {
	db := networks_database()
	row, _ := db.row("select device, name, seen from devices where user=? and device=?", s.h.address, device)
	if row == nil {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such device")
		return
	}
	switch c.Request.Method {
	case "GET":
		c.JSON(http.StatusOK, clients_device_json(row))
	case "PUT":
		var body struct {
			Name *string `json:"display_name"`
		}
		if !clients_body(c, &body) {
			return
		}
		if body.Name != nil {
			if len(*body.Name) > 100 {
				clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "The name is too long")
				return
			}
			db.exec("update devices set name=? where user=? and device=?", *body.Name, s.h.address, device)
			keys, _ := db.row("select keys from devices where user=? and device=?", s.h.address, device)
			var held json.RawMessage
			if raw := row_string(keys, "keys"); raw != "" {
				held = json.RawMessage(raw)
			}
			must(keyring_changed(s.h.address, device, held, false))
			clients_wake()
		}
		c.JSON(http.StatusOK, map[string]any{})
	case "DELETE":
		var body struct {
			Auth json.RawMessage `json:"auth"`
		}
		if !clients_body(c, &body) || !clients_interactive(c, s, body.Auth) {
			return
		}
		if !clients_device_delete(s, device) {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Mochi's own device cannot be removed here")
			return
		}
		c.JSON(http.StatusOK, map[string]any{})
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
	}
}

// encryption_device_of is the device core holds for a Matrix account, or "".
func encryption_device_of(user *User, account string) string {
	device, _ := encryption_device_read(user, account)
	return device
}

// encryption_device_read is encryption_device_of telling a read that failed
// from an account core holds no device for, for what a device that is
// Mochi's own must never be taken for another: the device, "" for none, or
// the error that kept it from being read.
func encryption_device_read(user *User, account string) (string, error) {
	db := encryption_database(user)
	if db == nil {
		return "", nil
	}
	row, err := db.row("select device from devices where account=?", account)
	return row_string(row, "device"), err
}

// clients_device_delete signs a device of the account out: its tokens end,
// its keys go and its pushers with them. Mochi's own device is refused. A
// suspended user's device keeps its keys until the suspension is lifted
// (clients_departing), as nothing changes of a suspended user for those who
// share a room with them. Whether the user is suspended is read afresh with
// their closure held (closure_holding), under which an activation lifts the
// suspension and deletes the keys waiting (clients_departed), so a device is
// never left waiting for an activation that has been. The device is held
// throughout (signin_device_hold), so a refresh that has ended the device's
// old tokens and not yet minted its new ones finishes first and its new ones
// end too, and no sign-in naming the device lands while its keys go. The
// closure is taken first and the device's hold under it, so a sign-out
// waiting on a closure holds none of the holds other users' devices share;
// no holder of a device's hold takes a closure. A read that fails, of
// Mochi's own device, of the device's tokens or of a suspended user's device
// as it stands, fails the request, as a write that fails does, rather than
// sign out Mochi's device, answer a device signed out whose tokens still
// work, or leave its keys waiting with no record of which they are.
func clients_device_delete(s *clients_session, device string) bool {
	return must(clients_device_end(s, device))
}

// clients_device_end ends a device as clients_device_delete does, answering
// a read that failed as its error, for a caller that answers it as a failure
// to come back from (clients_revoke).
func clients_device_end(s *clients_session, device string) (bool, error) {
	if device == "" {
		return true, nil
	}
	own, err := encryption_device_read(s.user, s.h.id)
	if err != nil {
		return false, err
	}
	if device == own {
		return false, nil
	}
	unlock := closure_holding(s.user.UID)
	defer unlock()
	release := signin_device_hold(s.user.UID, s.h.id, device)
	defer release()
	rows, err := db_open("db/users.db").rows("select hash from tokens where user=? and account=? and kind=? and device=?", s.user.UID, s.h.id, token_signin, device)
	if err != nil {
		return false, err
	}
	suspended := user_suspended(s.user.UID)
	var made map[string]any
	if suspended {
		if made, err = networks_database().row("select created from devices where user=? and device=?", s.h.address, device); err != nil {
			return false, err
		}
	}
	for _, row := range rows {
		token_delete(row_string(row, "hash"))
	}
	pushers_device_forget(s, device)
	if suspended {
		clients_departing(s, device, row_int(made, "created"))
		return true, nil
	}
	must(keyring_delete(s.h.address, device))
	clients_wake()
	return true, nil
}

// clients_revoke ends the device of a sign-in to a hosted Matrix account its
// client has revoked (signin_revoke), as signing out ends it
// (clients_device_delete): every token of the device, its pushers and its
// keys, a suspended user's keys once the suspension is lifted. Answers false
// where it ends nothing - an account on another network, no device, the user
// gone or their files being restored, the account gone, or Mochi's own
// device - for the caller to end the token alone; and the error of a read of
// the user or the account that failed, which tells nothing of them, for the
// caller to ask the client to come back rather than end the token alone and
// leave the device's other tokens working.
func clients_revoke(uid string, account string, device string) (bool, error) {
	if device == "" {
		return false, nil
	}
	user, err := signin_user(uid)
	if err != nil {
		return false, err
	}
	if user == nil || user_pending(user) {
		return false, nil
	}
	row, err := account_hosted_read(user, account)
	if err != nil {
		return false, err
	}
	h, err := matrix_hosted_read(user, row)
	if err != nil || h == nil {
		return false, err
	}
	return clients_device_end(&clients_session{user: user, h: h, device: device}, device)
}

// clients_departing records a device a suspended user signed out, whose keys
// wait for the suspension to be lifted (clients_departed): the device as it
// stands, made at created. The record is the user's alone, among the
// internal settings of their own database, so a user deleted meanwhile
// leaves none of it behind, and the deletion takes their devices
// (clients_forget).
func clients_departing(s *clients_session, device string, created int64) {
	db := db_user(s.user, "user")
	defer db.close()
	if db == nil {
		return
	}
	db.exec("replace into settings (key, text, number) values (?, ?, ?)", "logout/"+s.h.id+"/"+device, json_encode(map[string]any{"account": s.h.id, "address": s.h.address, "device": device, "created": created}), now())
}

// clients_departed deletes the keys of the devices a user signed out while
// suspended (clients_departing), telling those who share a room with them as
// signing out tells them. An activation runs it with the user's closure held
// before it lifts the suspension, while no sign-in can name a device and the
// user's devices are refused (clients_locked), so a sign-in naming one once
// it is lifted finds its keys gone and makes it again. Only the device as it
// was signed out goes, by when it was made (keyring_retire): one made again
// since, where a record outlived the activation that was to take it, is a
// later session's and keeps its keys. The device as it was signed out goes
// though a sign-in names it again: its keys are the session signed out's,
// and a device's stored keys never change (keyring_upload), so the new
// session could never put up its own beside them. A device whose account has
// gone since went with it (clients_forget), and its address may be another
// account's now, so it is left alone. One whose deletion fails stays
// recorded, for the next activation or the account's next sign-in
// (clients_reclaim), and so does one whose record cannot be dropped. A
// restoring user's wait for their restore's settling (restore_complete).
func clients_departed(user *User) {
	db := db_user(user, "user")
	defer db.close()
	if db == nil {
		return
	}
	rows, _ := db.rows("select key, text from settings where key like 'logout/%'")
	deleted := false
	for _, row := range rows {
		clients_retiring()
		gone, _ := clients_settle(user, db, row_string(row, "key"), row_string(row, "text"))
		deleted = gone || deleted
	}
	if deleted {
		clients_wake()
	}
}

// clients_retiring runs as a device signed out while its user was suspended
// is about to lose its keys; tests try signing in as it there.
var clients_retiring = func() {}

// clients_reclaim settles the record of a device signed out while its user
// was suspended (clients_departing) as a sign-in names the device again, its
// hold taken (signin_device_hold), before its tokens are minted: a record
// that outlived the activation that was to take it, whose deletion failed or
// waited on a restore, would otherwise leave the keys of the session signed
// out, which the new session could never replace (keyring_upload). It takes
// no closure, as no holder of a device's hold does. A record that cannot be
// read or settled is answered, and the sign-in asked to come back rather
// than minted over the keys it was to take. The account's other records,
// whose settling failed or waited on a restore and whose devices a client
// choosing a new id each time never names again, are settled too, as far as
// they can be, for any sign-in to the account, device given or not: each
// takes only its device as it was signed out (keyring_retire), so a later
// session of that id, whose own sign-in settles its record first, keeps its
// keys, and needs no hold of that device's.
func clients_reclaim(user *User, account string, device string) error {
	db := db_user(user, "user")
	defer db.close()
	if db == nil {
		if device == "" {
			return nil
		}
		return fmt.Errorf("the user's database could not be opened")
	}
	key := "logout/" + account + "/" + device
	deleted := false
	if device != "" {
		row, err := db.row("select text from settings where key=?", key)
		if err != nil {
			return err
		}
		if row != nil {
			gone, err := clients_settle(user, db, key, row_string(row, "text"))
			if gone {
				clients_wake()
			}
			if err != nil {
				return err
			}
		}
	}
	rows, _ := db.rows("select key, text from settings where key like 'logout/%'")
	for _, row := range rows {
		other := row_string(row, "key")
		if other == key || !strings.HasPrefix(other, "logout/"+account+"/") {
			continue
		}
		gone, _ := clients_settle(user, db, other, row_string(row, "text"))
		deleted = gone || deleted
	}
	if deleted {
		clients_wake()
	}
	return nil
}

// clients_settle deletes the device one record of clients_departing names
// as it was signed out (keyring_retire), and drops the record, answering
// whether the device was deleted. A record whose account has gone, or whose
// address is another account's now, is dropped with the device left alone
// (clients_departed). A read of the account or a deletion that fails keeps
// the record and is answered, as is a failed drop, which the next settling
// drops, finding the device gone.
func clients_settle(user *User, db *DB, key string, text string) (bool, error) {
	var departed struct {
		Account string `json:"account"`
		Address string `json:"address"`
		Device  string `json:"device"`
		Created int64  `json:"created"`
	}
	json.Unmarshal([]byte(text), &departed)
	row, err := account_hosted_read(user, departed.Account)
	if err != nil {
		info("Matrix device %s of %s, signed out while suspended, kept its keys: %v", departed.Device, departed.Address, err)
		return false, err
	}
	h, err := matrix_hosted_read(user, row)
	if err != nil {
		info("Matrix device %s of %s, signed out while suspended, kept its keys: %v", departed.Device, departed.Address, err)
		return false, err
	}
	deleted := false
	if h != nil && h.address == departed.Address && departed.Device != "" {
		gone, err := keyring_retire(h.address, departed.Device, departed.Created)
		if err != nil {
			info("Matrix device %s of %s, signed out while suspended, kept its keys: %v", departed.Device, h.address, err)
			return false, err
		}
		deleted = gone
	}
	// Dropped only as it was settled: a later sign-out of the device under
	// the same key, written while this one was settled with no hold of the
	// device (a sign-in's sweep, clients_reclaim), stays for its own settling.
	if err := db.exec_e("delete from settings where key=? and text=?", key, text); err != nil {
		warn("Matrix device %s of %s, signed out while suspended, kept its record: %v", departed.Device, departed.Address, err)
		return deleted, err
	}
	return deleted, nil
}

// clients_key_changes answers whose devices changed between two of sync's
// positions, of those the user shares a room with.
func clients_key_changes(c *gin.Context, s *clients_session) {
	from, to := sync_parse(c.Query("from")), sync_parse(c.Query("to"))
	rows, _ := networks_database().rows("select user, viewer, gone from changes where id>? and id<=? order by id", from.changes, to.changes)
	changed, left := keyring_tally(s.h.address, rows)
	c.JSON(http.StatusOK, map[string]any{"changed": changed, "left": left})
}

// clients_credential is the access token a request carries, or "".
func clients_credential(c *gin.Context) string {
	if scheme, value, found := strings.Cut(c.GetHeader("Authorization"), " "); found && strings.EqualFold(scheme, "Bearer") {
		if raw := strings.TrimSpace(value); raw != "" {
			return raw
		}
	}
	return c.Query("access_token")
}

// clients_identified says whether a request carries the access token of a
// device signed in here, to an account on the domain the request arrived on
// (signin_arrived), answering it nothing either way.
func clients_identified(c *gin.Context) bool {
	raw := clients_credential(c)
	if raw == "" {
		return false
	}
	t := token_lookup(raw)
	return t != nil && t.Kind == token_signin && t.Network == "matrix" && t.Device != "" && signin_token_arrived(c, t.User, t.Account)
}

// === Profiles ===

// clients_profile_get answers someone's profile, or one field of it: an
// account here from Mochi, someone elsewhere from their server.
func clients_profile_get(c *gin.Context, domain spec.ServerName, person string, field string) {
	address, err := spec.NewUserID(person, true)
	if err != nil {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid user id")
		return
	}
	profile := map[string]any{}
	if federation_local(address.Domain()) {
		name, avatar, found := rooms_profile_local(person)
		if !found {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No one is at that address")
			return
		}
		profile["displayname"] = name
		if avatar != "" {
			profile["avatar_url"] = avatar
		}
	} else {
		// Asking a server the caller names: anyone may, as the
		// specification has it, but one not signed in only so often.
		if !clients_identified(c) && !rate_limit_profile.allow(rate_limit_client_key(c)) {
			clients_error(c, http.StatusTooManyRequests, "M_LIMIT_EXCEEDED", "Too many profile lookups")
			return
		}
		found, err := federation_client().LookupProfile(c.Request.Context(), domain, address.Domain(), person, "")
		if err != nil {
			debug("Matrix profile of %s not read: %v", person, err)
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "The profile could not be read")
			return
		}
		if found.DisplayName != "" {
			profile["displayname"] = found.DisplayName
		}
		if found.AvatarURL != "" {
			profile["avatar_url"] = found.AvatarURL
		}
	}
	switch field {
	case "":
		c.JSON(http.StatusOK, profile)
	case "displayname", "avatar_url":
		if profile[field] == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such field")
			return
		}
		c.JSON(http.StatusOK, map[string]any{field: profile[field]})
	default:
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such field")
	}
}

// clients_avatar is the picture a hosted account shows on Matrix, an mxc
// address, or "".
func clients_avatar(user *User, account string) string {
	avatar, _ := account_data(account_hosted_get(user, account))["avatar"].(string)
	return avatar
}

// clients_profile_set changes the account's name or picture on Matrix - its
// name in Mochi is the account's label - and tells its rooms.
func clients_profile_set(c *gin.Context, s *clients_session, person string, field string) {
	if person != s.h.address {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot change another user's profile")
		return
	}
	var body map[string]any
	if !clients_body(c, &body) {
		return
	}
	value, _ := body[field].(string)
	switch field {
	case "displayname":
		if strings.TrimSpace(value) == "" || len(value) > 100 {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid name")
			return
		}
		db_user_brief(s.user, "user").account_set(s.h.id, map[string]any{"label": strings.TrimSpace(value)})
	case "avatar_url":
		if value != "" && !strings.HasPrefix(value, "mxc://") {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "The picture must be an mxc address")
			return
		}
		if err := db_user_brief(s.user, "user").account_data_set(s.h.id, map[string]any{"avatar": value}); err != nil {
			clients_error(c, http.StatusInternalServerError, "M_UNKNOWN", "The picture could not be kept")
			return
		}
	default:
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such field")
		return
	}
	// Each room the account is in is told the new name and picture.
	for _, room := range signals_rooms(s.h.address) {
		key := s.h.address
		rooms_send(context.Background(), room, s.h.address, spec.MRoomMember, &key, rooms_member_content(s.h.address, spec.Join))
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// === Presence ===

// clients_presence answers someone's presence - an account here shows its
// user's in Mochi, or nothing where the user does not share it - to the user
// themselves and to those they share a joined room with, as /sync shows it,
// or takes a client's word on its own, which Mochi's presence is made of
// elsewhere.
func clients_presence(c *gin.Context, s *clients_session, person string) {
	if c.Request.Method == "PUT" {
		if person != s.h.address {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot set another user's presence")
			return
		}
		var body struct {
			Presence string `json:"presence"`
			Message  string `json:"status_msg"`
		}
		if !clients_body(c, &body) {
			return
		}
		if body.Presence != "online" && body.Presence != "unavailable" && body.Presence != "offline" {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Unknown presence")
			return
		}
		clients_present(s, body.Presence, body.Message, false)
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	if person != s.h.address && !signals_sharing(s.h.address)[person] {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not allowed to see their presence")
		return
	}
	answer := map[string]any{"presence": "offline"}
	if row, _ := networks_database().row("select presence, message, active from presences where user=?", person); row != nil && federation_user_absent(person) {
		answer["presence"] = row_string(row, "presence")
		if message := row_string(row, "message"); message != "" {
			answer["status_msg"] = message
		}
		if row_int(row, "active") == 1 {
			answer["currently_active"] = true
		}
	} else if user, account := federation_user(person); user != nil {
		row, _ := networks_database().row("select hidden from presence where account=?", account)
		if row_int(row, "hidden") == 0 {
			status, _, connections := presence_user(user.UID)
			switch status {
			case "online":
				answer["presence"], answer["currently_active"] = "online", true
			case "away", "busy":
				answer["presence"] = "unavailable"
			}
			for _, connection := range connections {
				if connection.Message != "" {
					answer["status_msg"] = connection.Message
				}
			}
		}
	}
	c.JSON(http.StatusOK, answer)
}

// federation_user_absent says whether an address is no account here, whose
// presence is what its server last told.
func federation_user_absent(address string) bool {
	user, _ := federation_user(address)
	return user == nil
}

// clients_presence_lapsed is how long a client's presence stands without it
// syncing or setting it again.
const clients_presence_lapsed = 5 * 60

// clients_present records a client's presence for its account's user, as a
// connection of the device's, which Mochi's own presence and the account's
// rooms then show: online, unavailable as away, offline as gone. A sync
// keeps it, its status text as it was, telling no one where it is as it was.
func clients_present(s *clients_session, presence string, message string, syncing bool) {
	// A closing user's client shows them as nothing, as nothing of a
	// closing user is published (user_quiet), though it syncs.
	if user_quiet(s.user) {
		return
	}
	connection := "matrix:" + s.h.id + ":" + s.device
	if presence == "offline" {
		presence_disconnect(s.user.UID, connection)
		return
	}
	status := "online"
	if presence == "unavailable" {
		status = "away"
	}
	_, _, connections := presence_user(s.user.UID)
	index := slices.IndexFunc(connections, func(c presence_connection) bool { return c.ID == connection })
	if index < 0 {
		presence_connect(s.user.UID, connection, "", "matrix", s.device)
	} else if syncing {
		if connections[index].Status == status {
			presence_touch(s.user.UID, connection)
			return
		}
		message = connections[index].Message
	}
	presence_set(s.user.UID, "", connection, status, message)
}

// clients_presence_lapse lets go of the presence of clients that have not
// synced or set it within the lapse, as Synapse lets a user idle out.
func clients_presence_lapse() {
	presence_lock.Lock()
	var lapsed [][2]string
	for uid, connections := range presence_connections {
		for id, c := range connections {
			if c.Kind == "matrix" && now()-c.Seen > clients_presence_lapsed {
				lapsed = append(lapsed, [2]string{uid, id})
			}
		}
	}
	presence_lock.Unlock()
	for _, l := range lapsed {
		presence_disconnect(l[0], l[1])
	}
}

// clients_presence_record keeps the presence clients are shown of a user, at
// a new position, where it changed.
func clients_presence_record(user string, presence string, message string, active bool) {
	db := networks_database()
	if row, _ := db.row("select presence, message, active from presences where user=?", user); row != nil && row_string(row, "presence") == presence && row_string(row, "message") == message && (row_int(row, "active") == 1) == active {
		return
	}
	// Replaced in one statement, at a new position: two changes at once
	// must not both delete and insert.
	db.exec("insert or replace into presences (user, presence, message, active, updated) values (?, ?, ?, ?, ?)", user, presence, message, active, now())
	clients_wake_sharing(user)
}

// === Finding people ===

// clients_directory_search finds people by name or address: those the user
// shares a room with, and the server's own accounts by their handle.
func clients_directory_search(c *gin.Context, s *clients_session) {
	var body struct {
		Term  string `json:"search_term"`
		Limit int    `json:"limit"`
	}
	if !clients_body(c, &body) {
		return
	}
	term := strings.ToLower(strings.TrimSpace(body.Term))
	limit := body.Limit
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	found := map[string]map[string]any{}
	var order []string
	add := func(address string, name string, avatar string) {
		if found[address] != nil || len(order) > limit {
			return
		}
		if term != "" && !strings.Contains(strings.ToLower(address), term) && !strings.Contains(strings.ToLower(name), term) {
			return
		}
		result := map[string]any{"user_id": address}
		if name != "" {
			result["display_name"] = name
		}
		if avatar != "" {
			result["avatar_url"] = avatar
		}
		found[address] = result
		order = append(order, address)
	}
	for _, room := range signals_rooms(s.h.address) {
		state, _ := rooms_current(room)
		names := rooms_names(room, state)
		for member, membership := range rooms_members(state) {
			if membership == spec.Join {
				add(member, names[room+" "+member], "")
			}
		}
	}
	if term != "" {
		rows, _ := networks_database().rows("select user, id, domain, handle from actors where network='matrix' and deleted=0 and handle like ? limit 50", "%"+term+"%")
		for _, row := range rows {
			if user := user_by_uid(row_string(row, "user")); user != nil {
				add("@"+row_string(row, "handle")+":"+row_string(row, "domain"), rooms_display(user, row_string(row, "id")), clients_avatar(user, row_string(row, "id")))
			}
		}
	}
	results := []map[string]any{}
	for _, address := range order {
		if len(results) < limit {
			results = append(results, found[address])
		}
	}
	c.JSON(http.StatusOK, map[string]any{"results": results, "limited": len(order) > limit})
}

// === Account data ===

// clients_data answers the account's data of a type, global or for a room.
func clients_data(c *gin.Context, s *clients_session, person string, room string, kind string) {
	if person != s.h.address {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot touch another user's data")
		return
	}
	switch c.Request.Method {
	case "GET":
		content := clients_setting(s.h.address, room, kind)
		if content == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such data")
			return
		}
		c.Data(http.StatusOK, "application/json", content)
	case "PUT":
		raw, ok := clients_raw(c)
		if !ok {
			return
		}
		var object map[string]any
		if json.Unmarshal(raw, &object) != nil {
			clients_error(c, http.StatusBadRequest, "M_NOT_JSON", "The content is not a JSON object")
			return
		}
		if kind == "m.fully_read" || kind == "m.push_rules" {
			clients_error(c, http.StatusBadRequest, "M_BAD_JSON", "That data is set by its own request")
			return
		}
		clients_setting_set(s.h.address, room, kind, raw)
		c.JSON(http.StatusOK, map[string]any{})
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
	}
}

// clients_setting is a piece of an account's data, or nil.
func clients_setting(user string, room string, kind string) json.RawMessage {
	db := clients_database(user)
	if db == nil {
		return nil
	}
	defer db.close()
	row, _ := db.row("select content from settings where user=? and room=? and type=?", user, room, kind)
	if row == nil {
		return nil
	}
	return json.RawMessage(row_string(row, "content"))
}

// clients_setting_set keeps a piece of an account's data at a new position,
// so the account's syncs are given it.
func clients_setting_set(user string, room string, kind string, content json.RawMessage) {
	db := clients_database(user)
	if db == nil {
		return
	}
	defer db.close()
	db.exec("delete from settings where user=? and room=? and type=?", user, room, kind)
	db.exec("insert into settings (user, room, type, content) values (?, ?, ?, ?)", user, room, kind, string(content))
	clients_wake(user)
}

// clients_tags answers a room's tags for the account, or adds or removes
// one: kept as the room's m.tag data.
func clients_tags(c *gin.Context, s *clients_session, person string, room string, tag string) {
	if person != s.h.address {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot touch another user's tags")
		return
	}
	var held struct {
		Tags map[string]any `json:"tags"`
	}
	if content := clients_setting(s.h.address, room, "m.tag"); content != nil {
		json.Unmarshal(content, &held)
	}
	if held.Tags == nil {
		held.Tags = map[string]any{}
	}
	switch c.Request.Method {
	case "GET":
		c.JSON(http.StatusOK, map[string]any{"tags": held.Tags})
		return
	case "PUT":
		var body map[string]any
		if !clients_body(c, &body) {
			return
		}
		if len(tag) > 255 {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "The tag is too long")
			return
		}
		held.Tags[tag] = body
	case "DELETE":
		delete(held.Tags, tag)
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
		return
	}
	clients_setting_set(s.h.address, room, "m.tag", json.RawMessage(json_encode(held)))
	c.JSON(http.StatusOK, map[string]any{})
}

// === Filters ===

// clients_filter_create keeps a filter a client will name in its syncs.
func clients_filter_create(c *gin.Context, s *clients_session, person string) {
	if person != s.h.address {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot make another user's filter")
		return
	}
	raw, ok := clients_raw(c)
	if !ok {
		return
	}
	var filter sync_filter
	if json.Unmarshal(raw, &filter) != nil {
		clients_error(c, http.StatusBadRequest, "M_NOT_JSON", "The filter is not JSON")
		return
	}
	result, err := s.database().internal.Exec("insert into sieves (user, body) values (?, ?)", s.h.address, string(raw))
	if err != nil {
		clients_error(c, http.StatusInternalServerError, "M_UNKNOWN", "The filter could not be kept")
		return
	}
	id, _ := result.LastInsertId()
	c.JSON(http.StatusOK, map[string]any{"filter_id": strconv.FormatInt(id, 10)})
}

// clients_filter_get answers a filter the account kept.
func clients_filter_get(c *gin.Context, s *clients_session, person string, id string) {
	row, _ := s.database().row("select body from sieves where id=? and user=?", id, s.h.address)
	if row == nil || person != s.h.address {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such filter")
		return
	}
	c.Data(http.StatusOK, "application/json", []byte(row_string(row, "body")))
}

// === Media ===

// clients_media answers the media paths: the upload limit, an upload, and a
// file or its thumbnail - the account's own and other servers' fetched as
// it - which the authenticated paths and the old ones answer alike.
func clients_media(c *gin.Context, parts []string) {
	// The client interface's media paths are under "media", the old ones
	// directly under /_matrix/media/.
	if len(parts) > 0 && parts[0] == "media" {
		parts = parts[1:]
	}
	if len(parts) == 1 && parts[0] == "config" && c.Request.Method == "GET" {
		if clients_authenticate(c) == nil {
			return
		}
		c.JSON(http.StatusOK, map[string]any{"m.upload.size": clients_upload_maximum()})
		return
	}
	if len(parts) == 1 && parts[0] == "preview_url" {
		if clients_authenticate(c) == nil {
			return
		}
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	if len(parts) == 1 && parts[0] == "upload" && c.Request.Method == "POST" {
		s := clients_authenticate(c)
		if s == nil {
			return
		}
		// A closing user uploads nothing, as their client sends nothing
		// (clients_closing_allowed).
		if user_quiet(s.user) {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "The account is closing")
			return
		}
		data, err := io.ReadAll(io.LimitReader(c.Request.Body, clients_upload_maximum()+1))
		if err != nil || int64(len(data)) > clients_upload_maximum() {
			clients_error(c, http.StatusRequestEntityTooLarge, "M_TOO_LARGE", "The file is too large")
			return
		}
		address, _ := spec.NewUserID(s.h.address, true)
		kind := c.ContentType()
		stored, err := content_store(s.user, string(address.Domain()), data, kind, c.Query("filename"))
		if errors.Is(err, storage_exceeded) {
			clients_error(c, http.StatusForbidden, "M_RESOURCE_LIMIT_EXCEEDED", "The file does not fit the storage left to the account")
			return
		}
		if err != nil {
			clients_error(c, http.StatusBadRequest, "M_UNKNOWN", "The file could not be kept")
			return
		}
		c.JSON(http.StatusOK, map[string]any{"content_uri": stored["url"]})
		return
	}
	if len(parts) >= 3 && (parts[0] == "download" || parts[0] == "thumbnail") && c.Request.Method == "GET" {
		s := clients_authenticate(c)
		if s == nil {
			return
		}
		server, id := parts[1], parts[2]
		if !content_id_re.MatchString(id) {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such file")
			return
		}
		// A file this server holds is sent from its descriptor; one it does
		// not is fetched, kept and sent from the bytes fetched.
		address := content_address("mxc://" + server + "/" + id)
		file, information, kind := content_open(s.h, address)
		var data []byte
		if file != nil {
			defer file.Close()
		} else {
			ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
			defer cancel()
			status, fetched, body, err := content_fetch(ctx, s.h, address)
			if err != nil || status != 200 {
				clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "The file could not be fetched")
				return
			}
			kind, data = fetched, body
		}
		if kind == "" {
			kind = "application/octet-stream"
		}
		name := ""
		if len(parts) >= 4 {
			name = parts[3]
		} else {
			name = content_name(s.h.user, server, id)
		}
		content_headers(c, kind, name, content_inline)
		if file != nil {
			// A file's id names its bytes for good, so the id is its
			// validator; the cache's copy is touched on every read.
			media_send(c, file, information, kind, `"`+server+"/"+id+`"`)
			return
		}
		c.Data(http.StatusOK, kind, data)
		return
	}
	// A media path asked with a method it does not take is told so.
	if (len(parts) == 1 && (parts[0] == "config" || parts[0] == "preview_url" || parts[0] == "upload")) || (len(parts) >= 3 && (parts[0] == "download" || parts[0] == "thumbnail")) {
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
		return
	}
	clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "Unrecognised request")
}
