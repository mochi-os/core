// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Bluesky clients
//
// What an AT Protocol app does with a hosted Bluesky account, as its data
// server (the federation plan, phase 28): it signs in - by OAuth, or the old
// way with a password Mochi minted for it - writes, changes and deletes
// records of any type in the account's repository, uploads blobs, keeps its
// preferences here, and has everything else it asks of the network - the
// index, the chat service, the labellers - forwarded with a token signed as
// the account. A post record it writes is mirrored into the account's home
// feed, a like or a repost of a post a feed holds is that post's reaction or
// boost, and a follow is a source of the home feed (decision 42), through
// the functions the feeds app declares (atproto/written). An account moves
// here from another server, and away again, by the protocol's own steps.

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/gin-gonic/gin"
)

// xrpc_access_lifetime and xrpc_refresh_lifetime bound an old-style
// session's tokens.
const xrpc_access_lifetime = 2 * 3600
const xrpc_refresh_lifetime = 90 * 86400

// xrpc_record_maximum bounds a record a client writes.
const xrpc_record_maximum = 1 << 20

// xrpc_import_maximum bounds a repository a client imports.
const xrpc_import_maximum = 512 << 20

// xrpc_commit_maximum is the most operations the stream carries in one
// commit.
const xrpc_commit_maximum = 200

// === Errors ===

// xrpc_fail answers an XRPC error with its message.
func xrpc_fail(c *gin.Context, status int, name string, message string) {
	c.JSON(status, map[string]any{"error": name, "message": message}) // i18n-ok: XRPC errors are protocol, read by clients
}

// xrpc_password_allowed says whether the client's address may try a
// password on the host asked (rate_limit_password), and refuses it where it
// has had its tries.
func xrpc_password_allowed(c *gin.Context) bool {
	ip := rate_limit_client_ip(c)
	if rate_limit_password(ip, activitypub_host(c), "bluesky") {
		return true
	}
	c.Header("Retry-After", strconv.Itoa(rate_limit_password_retry(ip, activitypub_host(c))))
	xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "Too many sign-in attempts")
	return false
}

// === Sessions ===

// An xrpc_session is a request of an app's signed in to a hosted Bluesky
// account.
type xrpc_session struct {
	token *Token
	user  *User
	row   map[string]any
	id    string
	did   string
}

// xrpc_jwt is a token in the shape clients read a session's tokens in: a
// JWT naming the account, what it may do and when it expires. The server
// knows it by its hash, as any other token, so its signature is only
// shape.
func xrpc_jwt(did string, scope string, audience string, expires int64) string {
	encode := func(v map[string]any) string {
		return base64.RawURLEncoding.EncodeToString([]byte(json_encode(v)))
	}
	signature := make([]byte, 32)
	rand.Read(signature)
	return encode(map[string]any{"typ": "at+jwt", "alg": "HS256"}) + "." + encode(map[string]any{"scope": scope, "sub": did, "aud": audience, "iat": now(), "exp": expires, "jti": uid()}) + "." + base64.RawURLEncoding.EncodeToString(signature)
}

// xrpc_mint mints an old-style session for an account: an access token that
// expires within hours and the refresh token that renews it, both kept as
// any sign-in's tokens are, with the hash of the password it was made with;
// none where that password was revoked meanwhile. Both are for this server as
// the account's data server (xrpc_server_did), whatever host was asked.
func xrpc_mint(user *User, row map[string]any, name string, password string) (string, string, error) {
	id, _ := row["id"].(string)
	did := atproto_did(row)
	domain, _ := account_data(row)["domain"].(string)
	audience := xrpc_server_did(domain)
	access := xrpc_jwt(did, "com.atproto.access", audience, now()+xrpc_access_lifetime)
	refresh := xrpc_jwt(did, "com.atproto.refresh", audience, now()+xrpc_refresh_lifetime)
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device, password) values (?, ?, '', ?, ?, '', '', ?, ?, ?, '', ?, 'bluesky', '', ?, '', ?)",
		token_hash(access), user.UID, name, json_encode([]string{"atproto", "transition:generic", "transition:chat.bsky"}), now(), now()+xrpc_access_lifetime, token_signin, id, token_hash(refresh), password)
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?)", token_hash(access), user.UID, now())
	if password_outlived(password, token_hash(access)) {
		return "", "", signin_revoked
	}
	return access, refresh, nil
}

// xrpc_bearer is the token a request carries, and its scheme.
func xrpc_bearer(c *gin.Context) (string, string) {
	scheme, raw, _ := strings.Cut(c.GetHeader("Authorization"), " ")
	return strings.TrimSpace(scheme), strings.TrimSpace(raw)
}

// xrpc_token is the token a request carries: one OAuth gave, or an old-style
// session's, which is shaped as a JWT rather than as Mochi's tokens are and
// so is found by its hash alone.
func xrpc_token(raw string) *Token {
	if t := token_lookup(raw); t != nil {
		return t
	}
	if strings.Count(raw, ".") != 2 {
		return nil
	}
	var t Token
	if !db_open("db/users.db").scan(&t, "select hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device, scram, password from tokens where hash=? and network='bluesky' and client=''", token_hash(raw)) {
		return nil
	}
	if t.Expires > 0 && now() > t.Expires {
		return nil
	}
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)
	return &t
}

// An xrpc_level is what a request needs of the session it comes in.
type xrpc_level int

const (
	// xrpc_level_none needs a session and nothing more: the session's own
	// reads.
	xrpc_level_none xrpc_level = iota
	// xrpc_level_generic needs the account's data, read or written:
	// transition:generic, or the rpc: or repo: scope naming the request.
	xrpc_level_generic
	// xrpc_level_chat needs the account's direct messages:
	// transition:chat.bsky, or the rpc: scope naming the chat method.
	xrpc_level_chat
	// xrpc_level_account needs the account itself, to move it or take it
	// off the network: a session made with a password the user minted, as
	// no OAuth client's grant stands for that.
	xrpc_level_account
)

// xrpc_allowed says whether a session's token reaches a level; scope is the
// rpc: or repo: scope that names the request, which reaches it too, and for
// direct messages only an rpc: scope the token holds itself, which no wider
// grant stands in for.
func xrpc_allowed(t *Token, level xrpc_level, scope string) bool {
	switch level {
	case xrpc_level_generic:
		return signin_scopes_check(t, "transition:generic") || (scope != "" && signin_scopes_check(t, scope))
	case xrpc_level_chat:
		if signin_scopes_check(t, "transition:chat.bsky") {
			return true
		}
		for _, held := range t.Scopes {
			if strings.HasPrefix(held, "rpc") && signin_rpc_covers(held, scope) {
				return true
			}
		}
		return false
	case xrpc_level_account:
		return t.Client == "" && t.Password != ""
	}
	return true
}

// xrpc_writes says whether a token lets an app change anything on the
// account, as xrpc_allowed reads it: write records (repo:*), send direct
// messages, upload a blob a blob: scope names, or call a method an rpc: scope
// names, which may write. atproto alone reads the session.
func xrpc_writes(t *Token) bool {
	if xrpc_allowed(t, xrpc_level_generic, "repo:*") || xrpc_allowed(t, xrpc_level_chat, "") {
		return true
	}
	for _, held := range t.Scopes {
		for _, family := range []string{"blob:", "blob?", "rpc:", "rpc?"} {
			if strings.HasPrefix(held, family) {
				return true
			}
		}
	}
	return false
}

// xrpc_authorize checks a request's token is a Bluesky app's, signed in to a
// hosted account the owner has not taken down whose data server the request
// arrived at (signin_arrived), and reaches the level the request needs
// (xrpc_allowed), and writes the refusal. A token bound to a key needs its
// proof. One of a quiet user's, closing, being restored or suspended, is
// refused as one never given, as nothing of them goes out and their
// addresses answer as no one's; it is kept, for the app to go on with once
// they are not quiet.
func xrpc_authorize(c *gin.Context, level xrpc_level, scope string) *xrpc_session {
	scheme, raw := xrpc_bearer(c)
	if raw == "" || (!strings.EqualFold(scheme, "Bearer") && !strings.EqualFold(scheme, "DPoP")) {
		xrpc_fail(c, http.StatusUnauthorized, "AuthenticationRequired", "Authentication Required")
		return nil
	}
	t := xrpc_token(raw)
	if t == nil {
		var held Token
		if db_open("db/users.db").scan(&held, "select hash, user, account, kind from tokens where hash=?", token_hash(raw)) && held.Kind == token_signin && signin_token_arrived(c, held.User, held.Account) {
			xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
			return nil
		}
		xrpc_fail(c, http.StatusUnauthorized, "InvalidToken", "Token could not be verified")
		return nil
	}
	if t.Kind != token_signin || t.Network != "bluesky" {
		xrpc_fail(c, http.StatusUnauthorized, "InvalidToken", "Token could not be verified")
		return nil
	}
	user := user_by_uid(t.User)
	var row map[string]any
	if user != nil && !user_quiet(user) {
		row = account_hosted_get(user, t.Account)
	}
	if row == nil || row["type"] != "bluesky" || atproto_did(row) == "" || !signin_arrived(c, row) {
		xrpc_fail(c, http.StatusUnauthorized, "InvalidToken", "Token could not be verified")
		return nil
	}
	if t.JKT != "" {
		key, ok := signin_proof(c, raw, true, t.JKT)
		if !ok {
			return nil
		}
		if key != t.JKT {
			xrpc_fail(c, http.StatusUnauthorized, "InvalidToken", "The proof is not by the token's key")
			return nil
		}
	}
	if !xrpc_allowed(t, level, scope) {
		xrpc_fail(c, http.StatusForbidden, "InsufficientScope", "The token does not allow this")
		return nil
	}
	if atproto_down(row) {
		xrpc_fail(c, http.StatusUnauthorized, "AccountTakedown", "The account has been taken down")
		return nil
	}
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used", t.Hash, t.User, now())
	return &xrpc_session{token: t, user: user, row: row, id: t.Account, did: atproto_did(row)}
}

// xrpc_session_answer is what a session's sign-in and reads answer: the
// account, its identity document and its standing.
func xrpc_session_answer(c *gin.Context, user *User, row map[string]any) map[string]any {
	did := atproto_did(row)
	handle := row_string(row, "identifier")
	answer := map[string]any{"did": did, "handle": handle, "email": "", "emailConfirmed": true, "emailAuthFactor": false, "active": !atproto_deactivated(row)}
	if atproto_deactivated(row) {
		answer["status"] = "deactivated"
	}
	if document := xrpc_did_document(c, row); document != nil {
		answer["didDoc"] = document
	}
	return answer
}

// xrpc_did_document is the account's identity document as the directory
// would answer it, from its last operation.
func xrpc_did_document(c *gin.Context, row map[string]any) map[string]any {
	did := atproto_did(row)
	if !strings.HasPrefix(did, "did:plc:") {
		return nil
	}
	op, _, err := plc_last(c.Request.Context(), did)
	if err != nil {
		return nil
	}
	document := map[string]any{"@context": []string{"https://www.w3.org/ns/did/v1", "https://w3id.org/security/multikey/v1", "https://w3id.org/security/suites/secp256k1-2019/v1"}, "id": did, "alsoKnownAs": object_strings(op["alsoKnownAs"])}
	if methods, ok := op["verificationMethods"].(map[string]any); ok {
		if key, _ := methods["atproto"].(string); key != "" {
			document["verificationMethod"] = []any{map[string]any{"id": did + "#atproto", "type": "Multikey", "controller": did, "publicKeyMultibase": strings.TrimPrefix(key, "did:key:")}}
		}
	}
	if services, ok := op["services"].(map[string]any); ok {
		if pds, ok := services["atproto_pds"].(map[string]any); ok {
			document["service"] = []any{map[string]any{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": pds["endpoint"]}}
		}
	}
	return document
}

// xrpc_body reads a request's JSON body.
func xrpc_body(c *gin.Context, into any) bool {
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, xrpc_record_maximum+1))
	if err != nil || len(raw) > xrpc_record_maximum {
		xrpc_fail(c, http.StatusRequestEntityTooLarge, "PayloadTooLarge", "The request is too large")
		return false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}
	if err := json.Unmarshal(raw, into); err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The body is not JSON")
		return false
	}
	return true
}

// === Routing ===

// xrpc_dispatch answers what a signed-in app asks, reporting whether the
// request was one of its methods; the engine's own reads answer the rest.
func xrpc_dispatch(c *gin.Context, name string) bool {
	method := c.Request.Method
	switch method + " " + name {
	case "POST com.atproto.server.createSession":
		xrpc_create_session(c)
	case "POST com.atproto.server.refreshSession":
		xrpc_refresh_session(c)
	case "GET com.atproto.server.getSession":
		if s := xrpc_authorize(c, xrpc_level_none, ""); s != nil {
			c.JSON(http.StatusOK, xrpc_session_answer(c, s.user, s.row))
		}
	case "POST com.atproto.server.deleteSession":
		_, raw := xrpc_bearer(c)
		// A session of an account reached elsewhere is not this one's to
		// end (signin_arrived).
		if raw != "" {
			rows, _ := db_open("db/users.db").rows("select hash, user, account from tokens where (hash=? or refresh=?) and network='bluesky' and kind=?", token_hash(raw), token_hash(raw), token_signin)
			for _, row := range rows {
				if signin_token_arrived(c, row_string(row, "user"), row_string(row, "account")) {
					token_delete(row_string(row, "hash"))
				}
			}
		}
		c.JSON(http.StatusOK, map[string]any{})
	case "GET com.atproto.server.getServiceAuth":
		xrpc_service_auth(c)
	case "GET com.atproto.server.checkAccountStatus":
		xrpc_account_status(c)
	case "POST com.atproto.server.activateAccount", "POST com.atproto.server.deactivateAccount":
		xrpc_activation(c, name == "com.atproto.server.activateAccount")
	case "POST com.atproto.server.createAccount":
		xrpc_create_account(c)
	case "GET com.atproto.server.listAppPasswords":
		c.JSON(http.StatusOK, map[string]any{"passwords": []any{}})
	case "POST com.atproto.server.createAppPassword", "POST com.atproto.server.requestEmailUpdate", "POST com.atproto.server.updateEmail", "POST com.atproto.server.requestAccountDelete", "POST com.atproto.server.deleteAccount":
		if s := xrpc_authorize(c, xrpc_level_generic, ""); s != nil {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "This is done in Mochi")
		}
	case "POST com.atproto.identity.updateHandle":
		// A hosted account's handle is kept for good (the federation plan,
		// decision 13), changed only by moving the account elsewhere.
		if s := xrpc_authorize(c, xrpc_level_generic, ""); s != nil {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "A handle on this server cannot be changed")
		}
	case "GET com.atproto.identity.getRecommendedDidCredentials":
		xrpc_recommended(c)
	case "POST com.atproto.identity.requestPlcOperationSignature":
		xrpc_plc_request(c)
	case "POST com.atproto.identity.signPlcOperation":
		xrpc_plc_sign(c)
	case "POST com.atproto.identity.submitPlcOperation":
		xrpc_plc_submit(c)
	case "POST com.atproto.repo.createRecord", "POST com.atproto.repo.putRecord", "POST com.atproto.repo.deleteRecord":
		xrpc_record(c, strings.TrimPrefix(name, "com.atproto.repo."))
	case "POST com.atproto.repo.applyWrites":
		xrpc_apply_writes(c)
	case "POST com.atproto.repo.uploadBlob":
		xrpc_upload_blob(c)
	case "POST com.atproto.repo.importRepo":
		xrpc_import(c)
	case "GET com.atproto.repo.listMissingBlobs":
		xrpc_missing_blobs(c)
	case "GET app.bsky.actor.getPreferences":
		if s := xrpc_authorize(c, xrpc_level_generic, xrpc_rpc(name, xrpc_proxy(c, name))); s != nil {
			preferences := []any{}
			if held := mastodon_snapshot_get(s.user, "preferences", s.id); held != nil {
				if list, ok := held["preferences"].([]any); ok {
					preferences = list
				}
			}
			c.JSON(http.StatusOK, map[string]any{"preferences": preferences})
		}
	case "POST app.bsky.actor.putPreferences":
		if s := xrpc_authorize(c, xrpc_level_generic, xrpc_rpc(name, xrpc_proxy(c, name))); s != nil {
			var body struct {
				Preferences []any `json:"preferences"`
			}
			if !xrpc_body(c, &body) {
				return true
			}
			if body.Preferences == nil {
				body.Preferences = []any{}
			}
			mastodon_snapshot(s.user, "preferences", s.id, map[string]any{"preferences": body.Preferences})
			c.JSON(http.StatusOK, map[string]any{})
		}
	default:
		// The network's methods are forwarded as the account: the index's,
		// the chat service's, a labeller's, whatever the app names.
		if name == "com.atproto.moderation.createReport" || strings.HasPrefix(name, "app.bsky.") || strings.HasPrefix(name, "chat.bsky.") || strings.HasPrefix(name, "tools.ozone.") || c.GetHeader("Atproto-Proxy") != "" {
			xrpc_forward(c, name)
			return true
		}
		return false
	}
	return true
}

// xrpc_create_session signs an app in the old way: the account's handle or
// identifier, and a password Mochi minted for it.
func xrpc_create_session(c *gin.Context) {
	var body struct {
		Identifier string `json:"identifier"`
		Password   string `json:"password"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	if !xrpc_password_allowed(c) {
		return
	}
	// An account whose data server is elsewhere is not one to sign in to
	// here (password_check_here).
	user, row, password := password_check_here(c, "bluesky", strings.TrimPrefix(body.Identifier, "@"), body.Password)
	if user == nil || row == nil || atproto_did(row) == "" {
		xrpc_fail(c, http.StatusUnauthorized, "AuthenticationRequired", "Invalid identifier or password")
		return
	}
	rate_limit_password_refund(rate_limit_client_ip(c), activitypub_host(c))
	if atproto_down(row) {
		xrpc_fail(c, http.StatusUnauthorized, "AccountTakedown", "The account has been taken down")
		return
	}
	access, refresh, err := xrpc_mint(user, row, password.Name, password.Hash)
	if err != nil {
		xrpc_fail(c, http.StatusUnauthorized, "AuthenticationRequired", "Invalid identifier or password")
		return
	}
	answer := xrpc_session_answer(c, user, row)
	answer["accessJwt"], answer["refreshJwt"] = access, refresh
	c.JSON(http.StatusOK, answer)
}

// xrpc_refreshing runs as a refresh of an old-style session is about to end
// the session it renews; tests overlap refreshes there.
var xrpc_refreshing = func() {}

// xrpc_refresh_session renews an old-style session by its refresh token:
// the old tokens end. An account taken down renews none, and its sessions
// wait for it to be restored; so do a quiet user's, closing, being restored
// or suspended, refused as one never given, until they are not quiet. The
// refresh token lasts so long unused (token_idle), the time a suspension
// holds it not counted (tokens_restart). Of two redeems of one refresh token
// at once, only the one that ended the old session mints (signin_spend). A
// read or an ending that fails in the database keeps the session and asks
// the app to come back (signin_busy), rather than telling it the session is
// gone.
func xrpc_refresh_session(c *gin.Context) {
	busy := func() {
		c.Header("Retry-After", strconv.Itoa(signin_busy))
		xrpc_fail(c, http.StatusServiceUnavailable, "NotEnoughResources", "The session could not be renewed now")
	}
	_, raw := xrpc_bearer(c)
	if raw == "" {
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	t, err := signin_token_find("select hash, user, name, account, created, password from tokens where refresh=? and kind=? and network='bluesky' and client=''", token_hash(raw), token_signin)
	if err != nil {
		busy()
		return
	}
	// A session of an account reached elsewhere is refused as one never
	// given, and not ended (signin_token_arrived).
	arrived := false
	if t != nil {
		if arrived, err = signin_token_arrived_read(c, t.User, t.Account); err != nil {
			busy()
			return
		}
	}
	if !arrived {
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	// A suspended user is kept as a user gone is not.
	user, err := signin_user(t.User)
	if err != nil {
		busy()
		return
	}
	if user_quiet(user) || user != nil && user.Suspended {
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	var row map[string]any
	if user != nil {
		if row, err = account_hosted_read(user, t.Account); err != nil {
			busy()
			return
		}
	}
	if row != nil && atproto_down(row) {
		xrpc_fail(c, http.StatusUnauthorized, "AccountTakedown", "The account has been taken down")
		return
	}
	idle, err := token_idle(t.Hash, t.Created)
	if err != nil {
		busy()
		return
	}
	if row == nil || idle > xrpc_refresh_lifetime {
		token_delete(t.Hash)
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	xrpc_refreshing()
	spent, err := signin_spend(t.Hash)
	if err != nil {
		busy()
		return
	}
	if !spent {
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	access, refresh, err := xrpc_mint(user, row, t.Name, t.Password)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "ExpiredToken", "Token has expired")
		return
	}
	answer := xrpc_session_answer(c, user, row)
	answer["accessJwt"], answer["refreshJwt"] = access, refresh
	c.JSON(http.StatusOK, answer)
}

// xrpc_service_level is the level a token for a method stands for: the
// account itself for making an account elsewhere or changing its identity,
// direct messages for the chat service's methods and for a token to the chat
// service, the account's data for the rest.
func xrpc_service_level(method string, service string) xrpc_level {
	switch {
	case method == "com.atproto.server.createAccount" || strings.HasPrefix(method, "com.atproto.identity."):
		return xrpc_level_account
	case strings.HasPrefix(method, "chat.bsky.") || xrpc_chat(service):
		return xrpc_level_chat
	}
	return xrpc_level_generic
}

// xrpc_chat says whether a service is a chat service: Bluesky's, by its
// identifier, or any by the name it is reached under.
func xrpc_chat(service string) bool {
	did, name, _ := strings.Cut(service, "#")
	chat, _, _ := strings.Cut(xrpc_services["chat.bsky."], "#")
	return did == chat || name == "bsky_chat"
}

// xrpc_rpc is the rpc: scope that names a method for a service.
func xrpc_rpc(method string, service string) string {
	return "rpc:" + method + "?aud=" + url.QueryEscape(service)
}

// xrpc_service_auth answers a token signed as the account for another
// service and one method: for a minute, or up to an hour where the app asks.
// The session must reach what the token would let its holder do as the
// account (xrpc_service_level).
func xrpc_service_auth(c *gin.Context) {
	audience, method := c.Query("aud"), c.Query("lxm")
	s := xrpc_authorize(c, xrpc_service_level(method, audience), xrpc_rpc(method, audience))
	if s == nil {
		return
	}
	if !strings.HasPrefix(audience, "did:") {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "aud must be a DID")
		return
	}
	if _, err := syntax.ParseNSID(method); err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "lxm must name a method")
		return
	}
	expires := now() + appview_token_lifetime
	if given := c.Query("exp"); given != "" {
		exp, err := strconv.ParseInt(given, 10, 64)
		switch {
		case err != nil:
			xrpc_fail(c, http.StatusBadRequest, "BadExpiration", "exp must be a time in seconds")
			return
		case exp <= now():
			xrpc_fail(c, http.StatusBadRequest, "BadExpiration", "The expiration is in the past")
			return
		case exp > now()+3600:
			xrpc_fail(c, http.StatusBadRequest, "BadExpiration", "The token may last an hour at most")
			return
		}
		expires = exp
	}
	token, err := atproto_token(s.user, s.row, audience, method, expires)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{"token": token})
}

// === Records ===

// xrpc_repository is the repository a request names, which must be the
// signed-in account's, and writes the refusal.
func xrpc_repository(c *gin.Context, s *xrpc_session, repo string) *repository {
	if repo != s.did && !strings.EqualFold(repo, row_string(s.row, "identifier")) {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The repository is not the account's")
		return nil
	}
	if atproto_down(s.row) {
		xrpc_fail(c, http.StatusBadRequest, "AccountTakedown", "The account is taken down")
		return nil
	}
	if atproto_deactivated(s.row) {
		xrpc_fail(c, http.StatusBadRequest, "AccountDeactivated", "The account is deactivated")
		return nil
	}
	r := repository_get(s.user, s.id)
	if r == nil {
		xrpc_fail(c, http.StatusBadRequest, "RepoNotFound", "The account has no repository")
		return nil
	}
	return r
}

// A xrpc_write is one write of a client's to a repository.
type xrpc_write struct {
	action     string
	collection string
	rkey       string
	record     map[string]any
}

// xrpc_check checks a write: its collection a valid name, its key a valid
// record key, its record of the collection's type.
func xrpc_check(w *xrpc_write) error {
	if _, err := syntax.ParseNSID(w.collection); err != nil {
		return fmt.Errorf("invalid collection %q", w.collection)
	}
	if w.action == "create" && w.rkey == "" {
		w.rkey = repository_clock.Next().String()
	}
	if _, err := syntax.ParseRecordKey(w.rkey); err != nil {
		return fmt.Errorf("invalid record key %q", w.rkey)
	}
	if w.action != "delete" {
		if w.record == nil {
			return fmt.Errorf("the record is missing")
		}
		kind, _ := w.record["$type"].(string)
		if kind == "" {
			w.record["$type"] = w.collection
		} else if kind != w.collection {
			return fmt.Errorf("the record's type %q is not its collection %q", kind, w.collection)
		}
	}
	return nil
}

// xrpc_apply makes writes as one change of the repository, all or nothing:
// every record is encoded before anything changes, then under the
// repository's writer check is asked - false for nothing to do - the account
// is held to its share of the relay's budget, and the change is made in one
// transaction with the operations waiting. Once the writer is let go each
// write is told to the apps that mirror records. Answers each result, or none
// when check found nothing to do.
func xrpc_apply(ctx context.Context, s *xrpc_session, writes []*xrpc_write, check func() (bool, error)) ([]map[string]any, error) {
	var ops []repository_operation
	var results []map[string]any
	for _, w := range writes {
		path := w.collection + "/" + w.rkey
		if w.action == "delete" {
			ops = append(ops, repository_operation{path: path})
			results = append(results, map[string]any{"$type": "com.atproto.repo.applyWrites#deleteResult"})
			continue
		}
		_, data, c, err := repository_encode(w.record)
		if err != nil {
			return nil, err
		}
		cc := c
		ops = append(ops, repository_operation{path: path, cid: &cc, data: data})
		kind := "createResult"
		if w.action == "update" {
			kind = "updateResult"
		}
		results = append(results, map[string]any{"$type": "com.atproto.repo.applyWrites#" + kind, "uri": "at://" + s.did + "/" + path, "cid": c.String(), "validationStatus": "unknown"})
	}
	proceed, deleted, event, err := func() (bool, []map[string]any, *repository_event, error) {
		release := repository_lock(s.user, s.id)
		defer release()
		r := repository_get(s.user, s.id)
		if r == nil {
			return false, nil, nil, &repository_refusal{http.StatusBadRequest, "RepoNotFound", "The account has no repository"}
		}
		if check != nil {
			if proceed, err := check(); err != nil || !proceed {
				return false, nil, nil, err
			}
		}
		var deleted []map[string]any
		for _, w := range writes {
			var record map[string]any
			if w.action == "delete" {
				_, held := repository_record(s.user, s.id, w.collection, w.rkey)
				record = xrpc_plain(held)
			}
			deleted = append(deleted, record)
		}
		all := append(repository_waiting(r), ops...)
		domain, _ := account_data(s.row)["domain"].(string)
		held, refused := atproto_budget_reserve(r.did, domain, repository_commits(len(all)), false, true)
		if refused != nil {
			return false, nil, nil, refused
		}
		defer held()
		event, err := repository_commit(ctx, r, all)
		return true, deleted, event, err
	}()
	if err != nil || !proceed {
		return nil, err
	}
	for i, w := range writes {
		record := w.record
		if w.action == "delete" {
			record = deleted[i]
		}
		uri := "at://" + s.did + "/" + w.collection + "/" + w.rkey
		if w.collection == "app.bsky.graph.follow" {
			xrpc_following(s, w.action, uri, record)
		}
		xrpc_mirror(s, w.action, w.collection, w.rkey, uri, record)
		if event != nil {
			results[i]["commit"] = map[string]any{"cid": event.head, "rev": event.rev}
		}
	}
	return results, nil
}

// xrpc_record answers one write: createRecord, putRecord or deleteRecord.
func xrpc_record(c *gin.Context, kind string) {
	s := xrpc_authorize(c, xrpc_level_generic, "repo:*")
	if s == nil {
		return
	}
	var body struct {
		Repo       string         `json:"repo"`
		Collection string         `json:"collection"`
		Rkey       string         `json:"rkey"`
		Record     map[string]any `json:"record"`
		SwapRecord *string        `json:"swapRecord"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	if xrpc_repository(c, s, body.Repo) == nil {
		return
	}
	w := &xrpc_write{collection: body.Collection, rkey: body.Rkey, record: body.Record}
	switch kind {
	case "createRecord":
		w.action = "create"
	case "putRecord":
		w.action = "update"
	case "deleteRecord":
		w.action = "delete"
		w.record = nil
	}
	if err := xrpc_check(w); err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	// Checked under the repository's writer, so nothing is written between
	// the check and the change.
	check := func() (bool, error) {
		held, _ := repository_record(s.user, s.id, w.collection, w.rkey)
		if body.SwapRecord != nil && *body.SwapRecord != held {
			return false, &repository_refusal{http.StatusBadRequest, "InvalidSwap", "The record has changed"}
		}
		if w.action == "create" && held != "" {
			return false, &repository_refusal{http.StatusBadRequest, "InvalidRequest", "The record exists"}
		}
		return w.action != "delete" || held != "", nil
	}
	results, err := xrpc_apply(c.Request.Context(), s, []*xrpc_write{w}, check)
	if xrpc_refused(c, err) {
		return
	}
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	if results == nil {
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	answer := results[0]
	delete(answer, "$type")
	c.JSON(http.StatusOK, answer)
}

// xrpc_apply_writes answers several writes in one commit.
func xrpc_apply_writes(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_generic, "repo:*")
	if s == nil {
		return
	}
	var body struct {
		Repo   string           `json:"repo"`
		Writes []map[string]any `json:"writes"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	if xrpc_repository(c, s, body.Repo) == nil {
		return
	}
	if len(body.Writes) == 0 || len(body.Writes) > xrpc_commit_maximum {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "Between 1 and 200 writes")
		return
	}
	var writes []*xrpc_write
	for _, raw := range body.Writes {
		kind, _ := raw["$type"].(string)
		w := &xrpc_write{action: strings.TrimPrefix(kind, "com.atproto.repo.applyWrites#")}
		w.collection, _ = raw["collection"].(string)
		w.rkey, _ = raw["rkey"].(string)
		w.record, _ = raw["value"].(map[string]any)
		if w.action != "create" && w.action != "update" && w.action != "delete" {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "Unknown write "+kind)
			return
		}
		if w.action == "delete" {
			w.record = nil
		}
		if err := xrpc_check(w); err != nil {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
			return
		}
		writes = append(writes, w)
	}
	results, err := xrpc_apply(c.Request.Context(), s, writes, nil)
	if xrpc_refused(c, err) {
		return
	}
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	answer := map[string]any{"results": results}
	if len(results) > 0 && results[0]["commit"] != nil {
		answer["commit"] = results[0]["commit"]
	}
	c.JSON(http.StatusOK, answer)
}

// xrpc_refused answers a change refused for what it is - over the relay's
// budget, with the rate-limit headers clients wait by; the account taken
// down; a refusal with its own name - and says whether it did.
func xrpc_refused(c *gin.Context, err error) bool {
	var budget *atproto_budget_refusal
	var refusal *repository_refusal
	switch {
	case errors.As(err, &budget):
		c.Header("RateLimit-Limit", strconv.FormatInt(budget.limit, 10))
		c.Header("RateLimit-Remaining", strconv.FormatInt(budget.remaining, 10))
		c.Header("RateLimit-Reset", strconv.FormatInt(budget.reset, 10))
		c.Header("RateLimit-Policy", fmt.Sprintf("%d;w=%d", budget.limit, budget.window))
		c.Header("Retry-After", strconv.FormatInt(max(budget.reset-now(), 1), 10))
		xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "The account has written as much as the network takes for now")
	case errors.Is(err, atproto_takendown):
		xrpc_fail(c, http.StatusBadRequest, "AccountTakedown", "The account is taken down")
	case errors.As(err, &refusal):
		xrpc_fail(c, refusal.status, refusal.name, refusal.message)
	default:
		return false
	}
	return true
}

// xrpc_upload_blob keeps a blob for the account.
func xrpc_upload_blob(c *gin.Context) {
	// A blob: scope for the type the upload declares, before any of it is
	// read; one that declares none needs a scope for every type.
	declared := c.ContentType()
	if declared == "" {
		declared = "*/*"
	}
	s := xrpc_authorize(c, xrpc_level_generic, "blob:"+declared)
	if s == nil {
		return
	}
	data, err := io.ReadAll(io.LimitReader(c.Request.Body, int64(repository_blob_maximum)+1))
	if err != nil || len(data) > repository_blob_maximum {
		xrpc_fail(c, http.StatusRequestEntityTooLarge, "BlobTooLarge", "The blob is too large")
		return
	}
	kind := c.ContentType()
	if kind == "" || kind == "*/*" {
		kind = http.DetectContentType(data)
	}
	uploaded, err := atproto_upload(s.user, s.row, data, kind)
	if errors.Is(err, storage_exceeded) {
		xrpc_fail(c, http.StatusRequestEntityTooLarge, "BlobTooLarge", "The blob does not fit the storage left to the account")
		return
	}
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{"blob": uploaded["data"]})
}

// === Mirroring into feeds ===

// xrpc_mirror tells the apps that mirror records what a client wrote: a
// post kept in the home feed, a like or repost of a post a feed holds its
// reaction or boost, a follow a source of the home feed (decision 42), the
// profile's pinned post the post's pin. A post's images go with their bytes.
func xrpc_mirror(s *xrpc_session, action string, collection string, rkey string, uri string, record map[string]any) {
	switch collection {
	case "app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.actor.profile":
	default:
		return
	}
	home, _ := account_data(s.row)["home"].(string)
	var media []any
	if collection == "app.bsky.feed.post" && action != "delete" {
		media = xrpc_record_media(s, record)
	}
	// One app keeps the posts, as for a Mastodon app: the feeds service's.
	a := app_for_function(s.user, "atproto/written")
	if a == nil {
		return
	}
	if _, err := xrpc_caller(s, a, "atproto/written", Map{"account": s.id, "home": home, "action": action, "collection": collection, "rkey": rkey, "uri": uri, "record": record, "media": media}); err != nil {
		debug("Bluesky account %s: %s of %s not mirrored by %s: %v", s.id, action, uri, a.id, err)
	}
}

// xrpc_following keeps the account's following rows, which the apps read, in
// step with the follow records an app writes.
func xrpc_following(s *xrpc_session, action string, uri string, record map[string]any) {
	did, _ := record["subject"].(string)
	if !strings.HasPrefix(did, "did:") {
		return
	}
	db := db_user(s.user, "user")
	defer db.close()
	defer follows_index(s.user, s.id, did)
	if action == "delete" {
		db.exec("delete from following where account=? and actor=? and activity=?", s.id, did, uri)
		return
	}
	db.exec("insert into following (account, actor, inbox, activity, accepted, created) values (?, ?, '', ?, ?, ?) on conflict(account, actor) do update set activity=excluded.activity, accepted=excluded.accepted", s.id, did, uri, now(), now())
}

// xrpc_caller runs an app's function as the user; a test stands its own in.
var xrpc_caller = func(s *xrpc_session, a *App, function string, args Map) (any, error) {
	return app_call_as_server(s.user, a, function, args)
}

// xrpc_record_media is a post record's images, each with its bytes from the
// account's blobs and its description.
func xrpc_record_media(s *xrpc_session, record map[string]any) []any {
	embed, _ := record["embed"].(map[string]any)
	if kind, _ := embed["$type"].(string); kind == "app.bsky.embed.recordWithMedia" {
		embed, _ = embed["media"].(map[string]any)
	}
	images, _ := embed["images"].([]any)
	var media []any
	for _, raw := range images {
		image, _ := raw.(map[string]any)
		blob, _ := image["image"].(map[string]any)
		id := bluesky_blob_cid(blob)
		if id == "" {
			continue
		}
		kind, data, ok := repository_blob(s.user, s.id, id)
		if !ok {
			continue
		}
		alt, _ := image["alt"].(string)
		media = append(media, map[string]any{"name": id + xrpc_extension(kind), "type": kind, "description": alt, "data": data})
	}
	return media
}

// xrpc_extension is a file name's ending for a media type.
func xrpc_extension(kind string) string {
	switch kind {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "video/mp4":
		return ".mp4"
	}
	return ""
}

// === Forwarding ===

// xrpc_services are the services a method goes to when the app names none.
var xrpc_services = map[string]string{
	"app.bsky.":                           "did:web:api.bsky.app#bsky_appview",
	"chat.bsky.":                          "did:web:api.bsky.chat#bsky_chat",
	"com.atproto.moderation.createReport": "did:plc:ar7c4by46qjdydhdevvrndac#atproto_labeler",
}

// xrpc_service_endpoint is where a service is reached: the index this
// server is set to for Bluesky's own, a did:web's host, or the endpoint a
// did:plc's document names for the service.
func xrpc_service_endpoint(ctx context.Context, did string, service string) (string, error) {
	if did == bluesky_appview_did {
		return strings.TrimSuffix(bluesky_appview, "/"), nil
	}
	if host, ok := strings.CutPrefix(did, "did:web:"); ok {
		if strings.ContainsAny(host, "/:%") {
			return "", fmt.Errorf("invalid service %s", did)
		}
		return "https://" + host, nil
	}
	if strings.HasPrefix(did, "did:plc:") {
		op, _, err := plc_last(ctx, did)
		if err != nil {
			return "", err
		}
		if services, ok := op["services"].(map[string]any); ok {
			if entry, ok := services[service].(map[string]any); ok {
				if endpoint, _ := entry["endpoint"].(string); strings.HasPrefix(endpoint, "https://") {
					return strings.TrimSuffix(endpoint, "/"), nil
				}
			}
		}
		return "", fmt.Errorf("%s names no %s", did, service)
	}
	return "", fmt.Errorf("unknown service %s", did)
}

// xrpc_proxy is the service a method goes to: the one the app names, else
// the method's own.
func xrpc_proxy(c *gin.Context, name string) string {
	if proxy := c.GetHeader("Atproto-Proxy"); proxy != "" {
		return proxy
	}
	for prefix, service := range xrpc_services {
		if strings.HasPrefix(name, prefix) {
			return service
		}
	}
	return ""
}

// xrpc_forward sends a method an app asks of the network to the service it
// names, or the method's own, with a token signed as the account, and
// answers what the service answers. Read or written, the session must reach
// what the method does as the account: the account's data, or direct
// messages for the chat service (xrpc_service_level).
func xrpc_forward(c *gin.Context, name string) {
	proxy := xrpc_proxy(c, name)
	s := xrpc_authorize(c, xrpc_service_level(name, proxy), xrpc_rpc(name, proxy))
	if s == nil {
		return
	}
	did, service, found := strings.Cut(proxy, "#")
	if !found || !strings.HasPrefix(did, "did:") || service == "" {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "No service to forward the method to")
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), network_timeout)
	defer cancel()
	endpoint, err := xrpc_service_endpoint(ctx, did, service)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	if host_allowed(s.user, "bluesky", identifier_host(endpoint)) != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The service is blocked")
		return
	}
	token, err := atproto_token(s.user, s.row, did, name, now()+appview_token_lifetime)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	address := endpoint + "/xrpc/" + url.PathEscape(name)
	if c.Request.URL.RawQuery != "" {
		address += "?" + c.Request.URL.RawQuery
	}
	var body io.Reader = http.NoBody
	if c.Request.Method == "POST" {
		data, err := io.ReadAll(io.LimitReader(c.Request.Body, int64(repository_blob_maximum)+1))
		if err != nil || len(data) > repository_blob_maximum {
			xrpc_fail(c, http.StatusRequestEntityTooLarge, "PayloadTooLarge", "The request is too large")
			return
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequestWithContext(ctx, c.Request.Method, address, body)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", "application/json")
	if accept := c.GetHeader("Accept"); accept != "" {
		request.Header.Set("Accept", accept)
	}
	for _, header := range []string{"Content-Type", "Accept-Language", "Atproto-Accept-Labelers"} {
		if value := c.GetHeader(header); value != "" {
			request.Header.Set(header, value)
		}
	}
	if request.Header.Get("Atproto-Accept-Labelers") == "" {
		request.Header.Set("Atproto-Accept-Labelers", appview_labelers(s.row))
	}
	response, err := network_send(ctx, s.user, "bluesky", strings.ToLower(request.URL.Hostname())+"|"+s.id, request, 3)
	if err != nil {
		xrpc_fail(c, http.StatusBadGateway, "UpstreamFailure", "The service could not be reached")
		return
	}
	defer response.Body.Close()
	data, err := read_limited(response.Body, linked_body_maximum)
	if err != nil {
		xrpc_fail(c, http.StatusBadGateway, "UpstreamFailure", "The service's answer could not be read")
		return
	}
	for _, header := range []string{"Atproto-Content-Labelers", "Content-Language"} {
		if value := response.Header.Get(header); value != "" {
			c.Header(header, value)
		}
	}
	kind := response.Header.Get("Content-Type")
	if kind == "" {
		kind = "application/json"
	}
	// The service's bytes are served from this server's origin: whatever
	// type it names, never as a document that runs here.
	content_headers(c, kind, "", nil)
	c.Data(response.StatusCode, kind, data)
}

// === Moving accounts ===

// xrpc_account_status answers how far an account's repository and blobs
// are, as a client moving it checks.
func xrpc_account_status(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_none, "")
	if s == nil {
		return
	}
	db := repository_database(s.user)
	defer db.close()
	// A count that cannot be read fails the answer, never reads as none.
	failed := db == nil
	count := func(sql string) int64 {
		if failed {
			return 0
		}
		row, err := db.row(sql, s.id)
		if err != nil {
			failed = true
		}
		return row_int(row, "n")
	}
	r := repository_get(s.user, s.id)
	head, rev := "", ""
	if r != nil {
		head, rev = r.head, r.rev
	}
	if err := repository_citations(s.user, s.id); err != nil {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be read")
		return
	}
	records := count("select count(*) as n from records where account=?")
	blobs := count("select count(*) as n from blobs where account=?")
	expected := count("select count(distinct blob) as n from citations where account=?")
	held := count("select count(*) as n from blocks where account=?")
	if failed {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be read")
		return
	}
	c.JSON(http.StatusOK, map[string]any{
		"activated":          !atproto_deactivated(s.row),
		"validDid":           strings.HasPrefix(s.did, "did:plc:"),
		"repoCommit":         head,
		"repoRev":            rev,
		"repoBlocks":         held,
		"indexedRecords":     records,
		"privateStateValues": 0,
		"expectedBlobs":      max(expected, blobs),
		"importedBlobs":      blobs,
	})
}

// xrpc_plain is a record read from the repository in the form a client
// writes it: blobs and links as their JSON objects.
func xrpc_plain(record map[string]any) map[string]any {
	if record == nil {
		return nil
	}
	data, err := json.Marshal(record)
	if err != nil {
		return nil
	}
	var plain map[string]any
	if json.Unmarshal(data, &plain) != nil {
		return nil
	}
	return plain
}

// xrpc_blobs_in calls found for each blob a record names, however deep.
func xrpc_blobs_in(v any, found func(string)) {
	switch item := v.(type) {
	case map[string]any:
		if item["$type"] == "blob" {
			if id := bluesky_blob_cid(item); id != "" {
				found(id)
			}
			return
		}
		for _, inner := range item {
			xrpc_blobs_in(inner, found)
		}
	case []any:
		for _, inner := range item {
			xrpc_blobs_in(inner, found)
		}
	}
}

// xrpc_missing_blobs answers the blobs the account's records name that it
// does not hold, as a client moving it uploads them, a page at a time in the
// order of their ids, each with a record naming it.
func xrpc_missing_blobs(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_none, "")
	if s == nil {
		return
	}
	if err := repository_citations(s.user, s.id); err != nil {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be read")
		return
	}
	db := repository_database(s.user)
	defer db.close()
	if db == nil {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be read")
		return
	}
	blobs := []any{}
	limit := atproto_limit(c, 500, 1000)
	rows, err := db.rows("select c.blob, min(c.path) as path from citations c where c.account=? and c.blob>? and not exists (select 1 from blobs b where b.account=c.account and b.cid=c.blob) group by c.blob order by c.blob limit ?", s.id, c.Query("cursor"), limit)
	if err != nil {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be read")
		return
	}
	last := ""
	for _, row := range rows {
		last = row_string(row, "blob")
		blobs = append(blobs, map[string]any{"cid": last, "recordUri": "at://" + s.did + "/" + row_string(row, "path")})
	}
	answer := map[string]any{"blobs": blobs}
	if len(blobs) == limit {
		answer["cursor"] = last
	}
	c.JSON(http.StatusOK, answer)
}

// xrpc_activation activates an account - one that has arrived, once its
// identity names this server - or deactivates one that is moving away. A
// taken-down account does neither: only the owner restores it. A request for
// the state the account is in already changes nothing and tells the relays
// nothing; the events of a change are held to the account's share of the
// relay's budget and to its host's, as a client's writes are, but for a
// deactivation and an arriving account's first activation, which pass the
// host's (atproto_budget_status). The change is made under the
// repository's writer, which a takedown takes too, from the account as it
// stands then: so no commit goes out between the account's status and the
// events that tell it, and a takedown made while the directory was read is
// neither undone nor followed by an event saying the account is active.
func xrpc_activation(c *gin.Context, active bool) {
	s := xrpc_authorize(c, xrpc_level_account, "")
	if s == nil {
		return
	}
	if atproto_down(s.row) {
		xrpc_fail(c, http.StatusBadRequest, "AccountTakedown", "The account is taken down")
		return
	}
	if atproto_deactivated(s.row) != active {
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	ctx := c.Request.Context()
	domain, _ := account_data(s.row)["domain"].(string)
	if active {
		op, _, err := plc_fresh(ctx, s.did)
		if err != nil {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
			return
		}
		if !xrpc_names_here(s, op, domain) {
			xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The identity does not name this server and the account's key yet")
			return
		}
	}
	release := repository_lock(s.user, s.id)
	defer release()
	row := account_hosted_get(s.user, s.id)
	if row == nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "No such account")
		return
	}
	if atproto_down(row) {
		xrpc_fail(c, http.StatusBadRequest, "AccountTakedown", "The account is taken down")
		return
	}
	if atproto_deactivated(row) != active {
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	events := int64(1)
	if active {
		events = 3
	}
	// A deactivation, one event, goes past the host's budget, held to the
	// account's share (atproto_budget_status), so an account can always
	// leave; so does an arriving account's first activation, dark until
	// then (atproto_budget_first). Every other activation is held to the
	// host's budget as well, so toggling an account cannot spend past it.
	var held func()
	var refused *atproto_budget_refusal
	if arriving, _ := account_data(row)["arriving"].(bool); !active || arriving && atproto_budget_first(s.did) {
		held, refused = atproto_budget_status(s.did, domain, events)
	} else {
		held, refused = atproto_budget_reserve(s.did, domain, events, false, true)
	}
	if refused != nil {
		xrpc_refused(c, refused)
		return
	}
	defer held()
	db := db_user(s.user, "user")
	defer db.close()
	if active {
		// A commit signed with this server's key, which the identity now
		// names, made while the account is still deactivated: the relays read
		// it from the #sync below, having heard nothing of what was imported.
		if r := repository_get(s.user, s.id); r != nil {
			if _, err := repository_commit(ctx, r, nil); err != nil {
				warn("Repository %s not signed on activation: %v", s.id, err)
				xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be signed")
				return
			}
		}
		if err := db.account_data_set(s.id, map[string]any{"deactivated": nil, "arriving": nil}); err != nil {
			warn("Bluesky account %s not activated: %v", s.id, err)
			xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The account could not be activated")
			return
		}
	} else {
		if err := db.account_data_set(s.id, map[string]any{"deactivated": true}); err != nil {
			warn("Bluesky account %s not deactivated: %v", s.id, err)
			xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The account could not be deactivated")
			return
		}
		// What waits for the budget is committed now, deactivated, so it
		// goes to no relay: the drain passes a deactivated account by, and
		// the repository it leaves behind holds every write.
		if err := atproto_waiting_commit(ctx, s.user, s.id); err != nil {
			warn("Repository %s: waiting writes not committed on deactivation: %v", s.id, err)
			db.account_data_set(s.id, map[string]any{"deactivated": nil})
			xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The account's waiting writes could not be committed")
			return
		}
	}
	if active {
		stream_append(s.did, domain, "#identity", map[string]any{"did": s.did, "handle": row_string(row, "identifier")})
		stream_append(s.did, domain, "#account", map[string]any{"did": s.did, "active": true})
		if blocks, rev, err := repository_head(ctx, s.user, s.id); err == nil {
			stream_append(s.did, domain, "#sync", map[string]any{"did": s.did, "blocks": atdata.Bytes(blocks), "rev": rev})
		} else if !errors.Is(err, repository_uncommitted) {
			warn("Repository %s not announced on activation: %v", s.id, err)
		}
		atproto_crawl_later(domain)
		// Its feed generator records naming the service at another of this
		// server's domains, as one imported may, are renamed now it is active
		// (atproto_generators_repair renamed those active then).
		if r := repository_get(s.user, s.id); r != nil {
			atproto_generators_renaming(ctx, r, atproto_generators_formers(), atproto_generator_did(domain))
		}
	} else {
		stream_append(s.did, domain, "#account", map[string]any{"did": s.did, "active": false, "status": "deactivated"})
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// xrpc_names_here says whether an identity operation names this server for
// the account: its data server here, and the account's signing key here.
func xrpc_names_here(s *xrpc_session, op map[string]any, domain string) bool {
	signing := keypair_get(s.user, s.id, key_signing)
	if signing == nil {
		return false
	}
	methods, _ := op["verificationMethods"].(map[string]any)
	services, _ := op["services"].(map[string]any)
	pds, _ := services["atproto_pds"].(map[string]any)
	endpoint, _ := pds["endpoint"].(string)
	return methods["atproto"] == signing.Public && strings.TrimSuffix(endpoint, "/") == atproto_endpoint(domain)
}

// xrpc_recommended answers the identity this server would have the account
// name: its rotation keys, its handle, its signing key and this server.
func xrpc_recommended(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_none, "")
	if s == nil {
		return
	}
	keys, _, err := plc_keys(s.user, s.id)
	signing := keypair_get(s.user, s.id, key_signing)
	if err != nil || signing == nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The account has no keys")
		return
	}
	domain, _ := account_data(s.row)["domain"].(string)
	c.JSON(http.StatusOK, map[string]any{
		"rotationKeys":        keys,
		"alsoKnownAs":         []string{"at://" + row_string(s.row, "identifier")},
		"verificationMethods": map[string]any{"atproto": signing.Public},
		"services":            map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint(domain)}},
	})
}

// xrpc_plc_request sends the account's user the code a change of identity
// needs, as their notification, since a moving account's identity is the
// user's to give away. One code is sent while it lasts: asking again answers
// as sent and sends nothing, so the user is not flooded and the code a move
// waits on stays the one they were given.
func xrpc_plc_request(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_account, "")
	if s == nil {
		return
	}
	if held := mastodon_snapshot_get(s.user, "plc", s.id); held != nil && mastodon_string(held, "code") != "" && mastodon_integer(held, "expires") > now() {
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	code := strings.ToUpper(random_alphanumeric(5)) + "-" + strings.ToUpper(random_alphanumeric(5))
	mastodon_snapshot(s.user, "plc", s.id, map[string]any{"code": code, "expires": now() + 3600})
	language := user_language(s.user)
	title := resolve_core_label(language, "bluesky.identity_code.title", nil)
	body := resolve_core_label(language, "bluesky.identity_code.body", map[string]any{"account": row_string(s.row, "identifier"), "code": code})
	topic := resolve_core_label(language, "bluesky.identity_code.topic", nil)
	if err := xrpc_notify(s.user, Map{"topic": "bluesky/identity", "object": s.id, "title": title, "body": body, "url": "/settings/user/networks", "label": topic, "event": "identity:" + code}); err != nil {
		// A code never sent is not kept, so asking again sends a new one.
		db_user_brief(s.user, "networks").exec("delete from snapshots where kind='plc' and key=?", s.id)
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The code could not be sent")
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// xrpc_notify sends the user a notification; a test stands its own in.
var xrpc_notify = func(user *User, args Map) error {
	return service_call_as_server(user.UID, "notifications", "send", args)
}

// xrpc_plc_sign signs a change of the account's identity with this server's
// rotation key: the keys, handle and server another server recommends, once
// the user gives the code sent them.
func xrpc_plc_sign(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_account, "")
	if s == nil {
		return
	}
	var body struct {
		Token               string         `json:"token"`
		RotationKeys        []string       `json:"rotationKeys"`
		AlsoKnownAs         []string       `json:"alsoKnownAs"`
		VerificationMethods map[string]any `json:"verificationMethods"`
		Services            map[string]any `json:"services"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	held := mastodon_snapshot_get(s.user, "plc", s.id)
	if held == nil || body.Token == "" || mastodon_string(held, "code") != body.Token || mastodon_integer(held, "expires") < now() {
		xrpc_fail(c, http.StatusBadRequest, "InvalidToken", "The code is wrong or has expired")
		return
	}
	ctx := c.Request.Context()
	last, previous, err := plc_fresh(ctx, s.did)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	_, private, err := plc_keys(s.user, s.id)
	if err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	op := map[string]any{"type": "plc_operation", "prev": previous, "rotationKeys": last["rotationKeys"], "verificationMethods": last["verificationMethods"], "alsoKnownAs": last["alsoKnownAs"], "services": last["services"]}
	if body.RotationKeys != nil {
		op["rotationKeys"] = body.RotationKeys
	}
	if body.AlsoKnownAs != nil {
		op["alsoKnownAs"] = body.AlsoKnownAs
	}
	if body.VerificationMethods != nil {
		op["verificationMethods"] = body.VerificationMethods
	}
	if body.Services != nil {
		op["services"] = body.Services
	}
	if err := plc_sign(op, private); err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	db_user_brief(s.user, "networks").exec("delete from snapshots where kind='plc' and key=?", s.id)
	c.JSON(http.StatusOK, map[string]any{"operation": op})
}

// xrpc_plc_submit sends a signed change of an arriving account's identity to
// the directory: one that names this server and the account's key here.
func xrpc_plc_submit(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_account, "")
	if s == nil {
		return
	}
	var body struct {
		Operation map[string]any `json:"operation"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	domain, _ := account_data(s.row)["domain"].(string)
	if !xrpc_names_here(s, body.Operation, domain) {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The operation does not name this server and the account's key")
		return
	}
	if err := plc_submit(c.Request.Context(), s.did, body.Operation); err != nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// xrpc_create_account takes an account arriving from another server: the
// Mochi user made it ready in Settings, minting the password the moving
// client gives here; the client proves the identity is the account's with a
// token its old server signed, and the account waits deactivated until its
// repository is here and its identity names this server.
func xrpc_create_account(c *gin.Context) {
	var body struct {
		Handle     string `json:"handle"`
		DID        string `json:"did"`
		Password   string `json:"password"`
		InviteCode string `json:"inviteCode"`
	}
	if !xrpc_body(c, &body) {
		return
	}
	if !strings.HasPrefix(body.DID, "did:plc:") {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "Accounts are made in Mochi; one moving here names its identity")
		return
	}
	password := body.Password
	if password == "" {
		password = body.InviteCode
	}
	if !xrpc_password_allowed(c) {
		return
	}
	// An account whose data server is elsewhere is not one to arrive at
	// here (password_check_here).
	user, row, minted := password_check_here(c, "bluesky", strings.ToLower(body.Handle), password)
	if user == nil || row == nil {
		xrpc_fail(c, http.StatusBadRequest, "InvalidInviteCode", "Make the account ready in Mochi first, and give the password it mints")
		return
	}
	rate_limit_password_refund(rate_limit_client_ip(c), activitypub_host(c))
	data := account_data(row)
	if arriving, _ := data["arriving"].(bool); !arriving || atproto_did(row) != "" {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "The account is not waiting for one to arrive")
		return
	}
	ctx := c.Request.Context()
	domain, _ := data["domain"].(string)
	if err := xrpc_service_verify(ctx, c, body.DID, "com.atproto.server.createAccount", xrpc_server_did(domain)); err != nil {
		xrpc_fail(c, http.StatusUnauthorized, "InvalidToken", err.Error())
		return
	}
	if existing, _ := networks_database().exists("select 1 from identities where did=?", body.DID); existing {
		xrpc_fail(c, http.StatusBadRequest, "AlreadyExists", "The identity is held here already")
		return
	}
	id, _ := row["id"].(string)
	if err := db_user_brief(user, "user").account_data_set(id, map[string]any{"did": body.DID, "deactivated": true}); err != nil {
		warn("Bluesky account %s did not take its identity: %v", id, err)
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The account could not take the identity")
		return
	}
	atproto_register(body.DID, id, user)
	repository_create(user, id, body.DID)
	row = account_hosted_get(user, id)
	access, refresh, err := xrpc_mint(user, row, minted.Name, minted.Hash)
	if err != nil {
		xrpc_fail(c, http.StatusUnauthorized, "AuthenticationRequired", "The password was revoked")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"accessJwt": access, "refreshJwt": refresh, "handle": row_string(row, "identifier"), "did": body.DID})
}

// xrpc_server_did is this server's identifier as the data server of the
// accounts on a domain: did:web on the host other services reach them at
// (atproto_endpoint), a port written as did:web writes one; empty for a
// domain with no such host.
func xrpc_server_did(domain string) string {
	endpoint, err := url.Parse(atproto_endpoint(domain))
	if err != nil || endpoint.Host == "" {
		return ""
	}
	return "did:web:" + strings.ReplaceAll(strings.ToLower(endpoint.Host), ":", "%3A")
}

// xrpc_service_verify checks a request carries a token signed by an
// identity's current key for audience, this server as the account's data
// server (xrpc_server_did), and naming the method.
func xrpc_service_verify(ctx context.Context, c *gin.Context, did string, method string, audience string) error {
	_, raw := xrpc_bearer(c)
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return fmt.Errorf("a token from the account's old server is required")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return fmt.Errorf("unreadable token")
	}
	var claims struct {
		Issuer   string `json:"iss"`
		Audience string `json:"aud"`
		Expires  int64  `json:"exp"`
		Method   string `json:"lxm"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Issuer != did || claims.Expires < now() {
		return fmt.Errorf("the token is not the identity's or has expired")
	}
	if audience == "" || claims.Audience != audience || claims.Method != method {
		return fmt.Errorf("the token is not for this server and the method")
	}
	op, _, err := plc_fresh(ctx, did)
	if err != nil {
		return err
	}
	methods, _ := op["verificationMethods"].(map[string]any)
	key, _ := methods["atproto"].(string)
	public, err := atcrypto.ParsePublicDIDKey(key)
	if err != nil {
		return fmt.Errorf("the identity's key is unreadable")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return fmt.Errorf("unreadable signature")
	}
	if err := public.HashAndVerifyLenient([]byte(parts[0]+"."+parts[1]), signature); err != nil {
		return fmt.Errorf("the token is not signed by the identity's key")
	}
	return nil
}

// xrpc_import_slots bounds the imports running on the server at once,
// xrpc_importing holds the accounts importing now: one import each at a time,
// and xrpc_importers the clients importing now, keyed as repository_transfers
// is: one of the slots each, so one client importing accounts it controls
// cannot take them all.
var xrpc_import_slots = make(chan struct{}, 2)
var xrpc_importing sync.Map
var xrpc_importers sync.Map

// xrpc_import_idle is how long an import's body may send nothing before the
// import is given up, giving back its place among the imports. The listener
// sets no ReadTimeout, which would cut a large archive short. A var so a test
// can shorten it.
var xrpc_import_idle = time.Minute

// An xrpc_paced_reader bounds each read of an import's body by
// xrpc_import_idle and by the pace an archive must keep (atproto_paced), so
// a client sending a few bytes at a time holds its place among the imports no
// longer than the archive's size allows. The deadline is lifted as each read
// returns.
type xrpc_paced_reader struct {
	reader     io.Reader
	controller *http.ResponseController
	started    time.Time
	read       int64
}

func (r *xrpc_paced_reader) Read(p []byte) (int, error) {
	_ = r.controller.SetReadDeadline(atproto_paced(r.started, r.read, 0, xrpc_import_idle))
	defer r.controller.SetReadDeadline(time.Time{})
	n, err := r.reader.Read(p)
	r.read += int64(n)
	return n, err
}

// xrpc_import takes an arriving account's repository as it is sent
// (repository_import): its records, written here in commits signed with this
// server's key, which go to no relay while the account is deactivated - the
// #sync on activation tells them.
func xrpc_import(c *gin.Context) {
	s := xrpc_authorize(c, xrpc_level_account, "")
	if s == nil {
		return
	}
	if atproto_down(s.row) {
		xrpc_fail(c, http.StatusBadRequest, "AccountTakedown", "The account is taken down")
		return
	}
	if !atproto_deactivated(s.row) {
		xrpc_fail(c, http.StatusBadRequest, "InvalidRequest", "A repository is imported only before the account is activated")
		return
	}
	key := s.user.UID + "/" + s.id
	if _, busy := xrpc_importing.LoadOrStore(key, true); busy {
		c.Header("Retry-After", "60")
		xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "The account's repository is being imported already")
		return
	}
	defer xrpc_importing.Delete(key)
	// The address takes its one transfer of the repository, which an
	// export of it takes too (repository_transfers).
	// Keyed as every per-address limiter is (rate_limit_client_key): an IPv6
	// client by its /64, from any address of which it can send.
	client := rate_limit_client_key(c)
	transferred, free := repository_transfer(s.user, s.id, client)
	if !free {
		c.Header("Retry-After", "60")
		xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "The repository is being moved from this address already")
		return
	}
	defer transferred()
	if _, busy := xrpc_importers.LoadOrStore(client, true); busy {
		c.Header("Retry-After", "60")
		xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "A repository is being imported from this address already")
		return
	}
	defer xrpc_importers.Delete(client)
	select {
	case xrpc_import_slots <- struct{}{}:
		defer func() { <-xrpc_import_slots }()
	default:
		c.Header("Retry-After", "60")
		xrpc_fail(c, http.StatusTooManyRequests, "RateLimitExceeded", "Too many repositories are being imported at once")
		return
	}
	room, err := storage_remaining(nil, s.user)
	if err != nil {
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The account's storage could not be measured")
		return
	}
	// The archive is staged as it comes, paced (xrpc_paced_reader), before
	// the repository's writer is taken; under it, which an activation and a
	// takedown take, the account is read again: one made while the archive
	// came stands.
	body := &xrpc_paced_reader{reader: c.Request.Body, controller: http.NewResponseController(c.Writer), started: time.Now()}
	err = repository_import(c.Request.Context(), s.user, s.id, body, xrpc_import_maximum, room, func() (*repository, error) {
		row := account_hosted_get(s.user, s.id)
		if atproto_down(row) {
			return nil, atproto_takendown
		}
		if row == nil || !atproto_deactivated(row) {
			return nil, &repository_refusal{http.StatusBadRequest, "InvalidRequest", "A repository is imported only before the account is activated"}
		}
		r := repository_get(s.user, s.id)
		if r == nil {
			return nil, &repository_refusal{http.StatusBadRequest, "RepoNotFound", "The account has no repository"}
		}
		return r, nil
	})
	if xrpc_refused(c, err) {
		return
	}
	if err != nil {
		warn("Repository %s not imported: %v", s.id, err)
		xrpc_fail(c, http.StatusInternalServerError, "InternalError", "The repository could not be imported")
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}
