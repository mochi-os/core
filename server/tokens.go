// Mochi server: API tokens
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Token represents an API token. An empty Action means the token is valid
// across the whole app; a bound token names one action pattern (":wiki/rss")
// and one entity, with an empty Entity for a class-level route.
type Token struct {
	Hash     string   `db:"hash"`
	User     string   `db:"user"`
	App      string   `db:"app"`
	Name     string   `db:"name"`
	Scopes   []string `db:"-"`
	ScopesDB string   `db:"scopes"`
	Action   string   `db:"action"`
	Entity   string   `db:"entity"`
	Created  int64    `db:"created"`
	Expires  int64    `db:"expires"`
	// A token of another kind (signin.go): a sign-in by another client,
	// bound to the client and the hosted account it signed in to, with a
	// refresh token's hash, the DPoP key it is bound to and the device it
	// is for; or a minted password for a hosted account, with its SCRAM
	// forms. An app's own token has an empty kind. A sign-in made with a
	// minted password names the password's hash, and ends with it.
	Kind     string `db:"kind"`
	Client   string `db:"client"`
	Account  string `db:"account"`
	Network  string `db:"network"`
	JKT      string `db:"jkt"`
	Refresh  string `db:"refresh"`
	Device   string `db:"device"`
	Scram    string `db:"scram"`
	Password string `db:"password"`
}

var api_token = sls.FromStringDict(sl.String("mochi.token"), sl.StringDict{
	"create":   sl.NewBuiltin("mochi.token.create", api_token_create),
	"delete":   sl.NewBuiltin("mochi.token.delete", api_token_delete),
	"list":     sl.NewBuiltin("mochi.token.list", api_token_list),
	"scope":    sl.NewBuiltin("mochi.token.scope", api_token_scope),
	"user":     sl.NewBuiltin("mochi.token.user", api_token_user),
	"validate": sl.NewBuiltin("mochi.token.validate", api_token_validate),
})

// Generate a new token with the format mochi-xxxxxxxxxxxxxxxxxxxx
func token_generate() string {
	bytes := make([]byte, 20)
	_, err := rand.Read(bytes)
	if err != nil {
		return ""
	}
	return "mochi-" + hex.EncodeToString(bytes)
}

// Return the SHA256 hash of a token for storage
func token_hash(token string) string {
	hash := sha256.Sum256([]byte(token))
	return hex.EncodeToString(hash[:])
}

// Create a new token for a user and return the plaintext token. An empty
// action leaves the token valid across the whole app; naming an action binds
// it to that route and entity alone.
func token_create(user string, app string, name string, scopes []string, expires int64, action string, entity string) string {
	token := token_generate()
	if token == "" {
		return ""
	}

	hash := token_hash(token)
	scopes_json, _ := json.Marshal(scopes)

	created := now()
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires) values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		hash, user, app, name, string(scopes_json), action, entity, created, expires)
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, 0)", hash, user)

	return token
}

// token_delete deletes a token by its hash. A minted password's sign-ins and
// XMPP streams end with it, and a Mastodon app's sign-in's streams and push
// subscription.
func token_delete(hash string) bool {
	if hash == "" {
		return false
	}
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	rows, _ := users.rows("select hash from tokens where password=?", hash)
	ended, _ := users.rows("select hash, user from tokens where (hash=? or password=?) and kind=? and network='fediverse'", hash, hash, token_signin)
	// A delete refused (a busy or full database) answers false, and ends
	// nothing the token still opens; it never panics, as the hourly sweep
	// (tokens_sweep) calls this on a goroutine of its own.
	if err := users.exec_e("delete from tokens where hash=? or password=?", hash, hash); err != nil {
		warn("Token %q could not be deleted: %v", hash, err)
		return false
	}
	for _, row := range rows {
		sessions.exec_bg("token delete", "delete from accesses where hash=?", row_string(row, "hash"))
	}
	sessions.exec_bg("token delete", "delete from accesses where hash=?", hash)
	xmpp_password_ended(hash)
	for _, row := range ended {
		mastodon_token_ended(row_string(row, "user"), row_string(row, "hash"))
	}
	return true
}

// tokens_manager sweeps ended sign-ins every hour, each pass under guard so a
// write that fails in what a deletion ends costs that pass, not the server.
func tokens_manager() {
	for range time.Tick(time.Hour) {
		guard("tokens sweep", nil, tokens_sweep)
	}
}

// tokens_sweep deletes the sign-ins other networks' clients have left to
// end, through token_delete so what each holds goes with it: one with a
// refresh token once that can renew it no more - its access token expired
// longer ago than any refresh token lasts unused, and it has rested that long
// (token_idle) - and one without once its token has expired. A sign-in that
// never expires is kept, and so is every sign-in of a suspended user, as the
// time suspended does not count toward a refresh token's life
// (tokens_restart), and one whose rest cannot be read now, for a later sweep.
func tokens_sweep() {
	refresh := max(signin_refresh_lifetime, int64(xrpc_refresh_lifetime))
	rows, _ := db_open("db/users.db").rows("select hash, created, refresh from tokens where kind=? and expires>0 and ((refresh!='' and expires<?) or (refresh='' and expires<?)) and user not in (select uid from users where suspended=1)", token_signin, now()-refresh, now())
	for _, row := range rows {
		if row_string(row, "refresh") != "" {
			if idle, err := token_idle(row_string(row, "hash"), row_int(row, "created")); err != nil || idle <= refresh {
				continue
			}
		}
		token_delete(row_string(row, "hash"))
	}
}

// token_idle is how long a sign-in has rested, which its refresh token lasts
// so long unused: since it was last used (accesses), else since it was made.
// A suspended user's rest is held as it was at the suspension (tokens_lapsed),
// kept negated in place of the time last used. The error is a read of when
// it was last used that failed, which tells nothing of its rest: what would
// end a sign-in for its rest keeps it then.
func token_idle(hash string, created int64) (int64, error) {
	row, err := db_open("db/sessions.db").row("select used from accesses where hash=?", hash)
	if err != nil {
		return 0, err
	}
	used := row_int(row, "used")
	if used < 0 {
		return -used, nil
	}
	if used == 0 {
		used = created
	}
	return now() - used, nil
}

// tokens_lapsed ends a user's sign-ins whose refresh tokens have rested past
// their life (token_idle), as the sweep would, as the user is suspended, and
// holds the rest of each other where it is (token_idle), for the suspension's
// lifting to go on with (tokens_restart): the time suspended does not count
// toward it. One held already stays as it is held, and one whose rest cannot
// be read is left as it is, to rest on as one no suspension held does.
func tokens_lapsed(uid string) {
	refresh := max(signin_refresh_lifetime, int64(xrpc_refresh_lifetime))
	rows, _ := db_open("db/users.db").rows("select hash, created from tokens where user=? and kind=? and refresh!=''", uid, token_signin)
	sessions := db_open("db/sessions.db")
	for _, row := range rows {
		hash := row_string(row, "hash")
		idle, err := token_idle(hash, row_int(row, "created"))
		if err != nil {
			continue
		}
		if idle > refresh {
			token_delete(hash)
			continue
		}
		sessions.exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used", hash, uid, -max(idle, 1))
	}
}

// tokens_restart goes on with the rest of each of a user's sign-ins that a
// refresh token renews where their suspension held it (tokens_lapsed), as the
// suspension is lifted: the time suspended does not count toward how long the
// refresh token lasts unused (token_idle), which every check of it reads
// (signin_token_refresh, clients_refresh, xrpc_refresh_session, tokens_sweep).
// One not held - its user suspended by a core that held none - rests as long
// as it has, and lapses as its life is past. It runs before the suspension is
// lifted, so a refresh as it is lifted finds the user suspended or the rest
// going on.
func tokens_restart(uid string) {
	rows, _ := db_open("db/users.db").rows("select hash from tokens where user=? and kind=? and refresh!=''", uid, token_signin)
	sessions := db_open("db/sessions.db")
	for _, row := range rows {
		sessions.exec("update accesses set used=?+used where hash=? and used<0", now(), row_string(row, "hash"))
	}
}

// token_delete_account deletes every token naming a user's account on another
// network: its minted passwords, with what each ends, and the sign-ins of the
// apps signed in to it.
func token_delete_account(user *User, account string) {
	rows, _ := db_open("db/users.db").rows("select hash from tokens where user=? and account=? and kind!=''", user.UID, account)
	for _, row := range rows {
		token_delete(row_string(row, "hash"))
	}
}

// Return all tokens for a user and app (without the actual token values). An
// empty app names every app, and a scope keeps only the tokens naming it. A
// token of another kind (signin.go) carries its kind, the client that signed
// in with it, the account it is for and the device.
func token_list(user string, app string, scope string) []map[string]any {
	db := db_open("db/users.db")
	var rows []map[string]any
	if app != "" {
		rows, _ = db.rows("select hash, name, scopes, action, entity, created, expires, kind, client, account, network, device from tokens where user = ? and app = ?", user, app)
	} else {
		rows, _ = db.rows("select hash, name, scopes, action, entity, created, expires, kind, client, account, network, device from tokens where user = ?", user)
	}

	useds := token_useds(user)

	var results []map[string]any
	for _, row := range rows {
		scopes_json := row["scopes"].(string)
		var scopes []string
		json.Unmarshal([]byte(scopes_json), &scopes)
		if scope != "" && !slices.Contains(scopes, scope) {
			continue
		}

		hash, _ := row["hash"].(string)
		results = append(results, map[string]any{
			"hash":    row["hash"],
			"name":    row["name"],
			"scopes":  scopes,
			"action":  row["action"],
			"entity":  row["entity"],
			"created": row["created"],
			"used":    useds[hash],
			"expires": row["expires"],
			"kind":    row["kind"],
			"client":  row["client"],
			"account": row["account"],
			"network": row["network"],
			"device":  row["device"],
		})
	}
	return results
}

// token_useds returns the last-used timestamp by hash for every token belonging
// to a user. Unknown hashes map to 0, as does a sign-in whose rest a
// suspension holds (tokens_lapsed), which keeps no time.
func token_useds(user string) map[string]int64 {
	out := map[string]int64{}
	rows, err := db_open("db/sessions.db").rows("select hash, used from accesses where user=?", user)
	if err != nil {
		return out
	}
	for _, r := range rows {
		hash, _ := r["hash"].(string)
		used, _ := r["used"].(int64)
		out[hash] = max(used, 0)
	}
	return out
}

// token_used returns when a token was last used, by its hash: kept in
// sessions.db's accesses, beside token_useds' answer for every token of a
// user. Zero for one never used.
func token_used(hash string) int64 {
	row, _ := db_open("db/sessions.db").row("select used from accesses where hash=?", hash)
	return row_int(row, "used")
}

// token_lookup returns a token's info, of any kind, or nil if invalid,
// WITHOUT recording use. The engines that accept a sign-in or a minted
// password read it with this; an app's reads go through token_inspect.
func token_lookup(token string) *Token {
	if token == "" || len(token) < 7 || token[:6] != "mochi-" {
		return nil
	}

	hash := token_hash(token)
	db := db_open("db/users.db")

	var t Token
	if !db.scan(&t, "select hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device, scram, password from tokens where hash = ?", hash) {
		return nil
	}

	// Check expiration (0 means no expiration)
	if t.Expires > 0 && now() > t.Expires {
		return nil
	}

	// Parse scopes
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)

	return &t
}

// token_inspect returns an app's own token's info, or nil, without recording
// use: token_lookup refusing a token of another kind (signin.go), a sign-in
// another network's client holds or a password minted for one. The engines
// that accept those read them with token_lookup; everything an app reaches,
// the request-auth paths and mochi.token.*, reads through this.
func token_inspect(token string) *Token {
	t := token_lookup(token)
	if t == nil || t.Kind != "" {
		return nil
	}
	return t
}

// token_validate validates a token and records its use (bumps the used
// timestamp). Used by the request-auth paths where the token is exercised:
// web actions, DAV, git and /_/identity, which an app's own token opens and a
// token of another kind opens none of (token_inspect).
func token_validate(token string) *Token {
	t := token_inspect(token)
	if t == nil {
		return nil
	}

	// Update used timestamp in sessions.db (cold reference store stays cold).
	// Self-healing: if the accesses row was lost (sessions.db wiped), upsert
	// recreates it so the token keeps tracking.
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used",
		t.Hash, t.User, now())

	return t
}

func token_allows(t *Token, action string, entity string, fingerprint string) bool {
	if t == nil {
		return false
	}
	if t.Action == "" {
		return true
	}
	if t.Action != action {
		return false
	}
	// An entity has two public identifiers and a URL may carry either, so a
	// token bound to one is bound to the entity, not to the spelling. The
	// binding is minted on the server that created the entity and used on
	// every server that subscribes to it, where the entity resolves to
	// nothing local and the caller passes the identifier from the URL - see
	// web_action. Without the fingerprint alternative a per-entity RSS token
	// authenticated only on its own server.
	if t.Entity == entity {
		return true
	}
	return fingerprint != "" && t.Entity == fingerprint
}

// token_maximum_lifetime caps an unbound token. Zero means "never expires",
// which is right for a bound token - an RSS feed URL lives in a reader for
// years - but an unbound token authenticates as the user across the whole app
// and survives logout, so it gets an outside limit.
const token_maximum_lifetime = 365 * 86400

// token_expiry_capped clamps an unbound token's expiry to token_maximum_lifetime.
// A bound token is confined to one action on one entity and is returned unchanged.
func token_expiry_capped(expires int64, action string) int64 {
	if action != "" {
		return expires
	}
	limit := now() + token_maximum_lifetime
	if expires <= 0 || expires > limit {
		return limit
	}
	return expires
}

// token_unbound reports whether a token may be used on a core route, which
// has no action pattern to compare a binding against. A bound token is minted
// to be handed out - an RSS feed URL, a git credential - so it must not also
// prove identity; nor may a token of another kind, which another network's
// client signed in with or types as a password.
func token_unbound(t *Token) bool {
	return t != nil && t.Action == "" && t.Kind == ""
}

// Check if a token has a specific scope
func token_has_scope(t *Token, scope string) bool {
	if t == nil {
		return false
	}
	// Empty scopes means all scopes allowed
	if len(t.Scopes) == 0 {
		return true
	}
	for _, s := range t.Scopes {
		if s == scope || s == "*" {
			return true
		}
	}
	return false
}

// mochi.token.create(name, scopes?, expires?, action?, entity?) -> string:
// Create a new token, returns plaintext token. Naming an action binds the token
// to that action and entity alone; omitting it leaves it valid across the app.
func api_token_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "tokens/create"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "not authenticated")
	}
	if token_carried(t) {
		return sl_error(fn, "a credential carried in a URL cannot create tokens")
	}

	current_app := principal_app(t)
	if current_app == nil {
		return sl_error(fn, "no app")
	}

	if len(args) < 1 {
		return sl_error(fn, "syntax: <name: string>, [scopes: list], [expires: int], [action: string], [entity: string]")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "name must be a string")
	}

	var scopes []string
	if len(args) > 1 && args[1] != sl.None {
		list, ok := args[1].(*sl.List)
		if !ok {
			return sl_error(fn, "scopes must be a list")
		}
		for i := 0; i < list.Len(); i++ {
			s, _ := sl.AsString(list.Index(i))
			scopes = append(scopes, s)
		}
	}

	var expires int64 = 0
	if len(args) > 2 && args[2] != sl.None {
		exp, ok := args[2].(sl.Int)
		if !ok {
			return sl_error(fn, "expires must be an integer")
		}
		expires, _ = exp.Int64()
	}

	var action string
	if len(args) > 3 && args[3] != sl.None {
		action, ok = sl.AsString(args[3])
		if !ok {
			return sl_error(fn, "action must be a string")
		}
	}

	var entity string
	if len(args) > 4 && args[4] != sl.None {
		entity, ok = sl.AsString(args[4])
		if !ok {
			return sl_error(fn, "entity must be a string")
		}
	}

	// An entity without an action would bind nothing: the action is what the
	// check keys on, so accepting this silently would produce an app-wide
	// token the caller believes is confined to one entity.
	if action == "" && entity != "" {
		return sl_error(fn, "entity requires an action")
	}

	expires = token_expiry_capped(expires, action)

	token := token_create(user.UID, current_app.id, name, scopes, expires, action, entity)
	if token == "" {
		return sl_error(fn, "failed to create token")
	}

	return sl.String(token), nil
}

// token_carried reports whether the request calling in authenticated with a
// credential that travelled in a URL or was minted for one: a query token, or
// an asset JWT. Such a credential is read-only and short-lived by design, and
// minting a permanent token from it would turn a copied image address into a
// lasting credential. Set by web_action.
func token_carried(t *sl.Thread) bool {
	carried, _ := t.Local("carried").(bool)
	return carried
}

// mochi.token.delete(token) -> bool: Delete a token by its hash or the token
// itself. An app that only kept the token string (not the hash) can still
// revoke it; a raw token carries the "mochi-" prefix, a hash never does.
func api_token_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "not authenticated")
	}
	if token_carried(t) {
		return sl_error(fn, "a credential carried in a URL cannot delete tokens")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <token or hash: string>")
	}

	hash, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "token must be a string")
	}
	// Accept the token itself, not just its hash.
	if len(hash) >= 6 && hash[:6] == "mochi-" {
		hash = token_hash(hash)
	}

	// Verify the token belongs to this user and app
	db := db_open("db/users.db")
	row, _ := db.row("select user, app, scopes, kind from tokens where hash = ?", hash)
	if row == nil {
		return sl.False, nil
	}
	if row["user"].(string) != user.UID {
		return sl_error(fn, "token does not belong to user")
	}
	if row["app"].(string) != app.id {
		if row_string(row, "kind") != "" {
			// A sign-in by another network's client or a minted password
			// (signin.go) belongs to no app of the user's: the Sessions page
			// revokes it under the permission that revokes sessions.
			if err := require_permission(t, fn, "user/sessions/write"); err != nil {
				return sl_error(fn, "%v", err)
			}
		} else {
			// A device credential (the dav scope) is shared by the apps that
			// serve DAV, so either may revoke it from its own list; reaching
			// beyond the app takes the permission minting takes. Any other
			// app's token the Sessions page revokes, as it lists it
			// (mochi.token.list(all=True)), under the permission that revokes
			// sessions.
			var scopes []string
			json.Unmarshal([]byte(row_string(row, "scopes")), &scopes)
			if slices.Contains(scopes, "dav") {
				if err := require_permission(t, fn, "tokens/create"); err != nil && require_permission(t, fn, "user/sessions/write") != nil {
					return sl_error(fn, "%v", err)
				}
			} else if require_permission(t, fn, "user/sessions/write") != nil {
				return sl_error(fn, "token does not belong to app")
			}
		}
	}

	token_delete(hash)
	return sl.True, nil
}

// token_list_kind lists a user's tokens of another kind (signin.go) from every
// app, for the Sessions page: a sign-in by another network's client, with the
// client described, or a minted password; each with its account's address.
func token_list_kind(user *User, kind string) []map[string]any {
	rows, _ := db_open("db/users.db").rows("select hash, name, created, expires, kind, client, account, network, device from tokens where user=? and kind=?", user.UID, kind)
	useds := token_useds(user.UID)
	accounts := db_user(user, "user")
	defer accounts.close()
	results := []map[string]any{}
	for _, row := range rows {
		hash := row_string(row, "hash")
		name, website := signin_client_describe(row_string(row, "client"))
		address := ""
		if account, _ := accounts.row("select type, identifier, data from accounts where id=?", row_string(row, "account")); account != nil {
			address = hosted_identifier(user, account)
		}
		results = append(results, map[string]any{
			"hash":    hash,
			"name":    row["name"],
			"created": row["created"],
			"used":    useds[hash],
			"expires": row["expires"],
			"kind":    row["kind"],
			"client":  map[string]any{"id": row["client"], "name": name, "website": website},
			"account": row["account"],
			"address": address,
			"network": row["network"],
			"device":  row["device"],
		})
	}
	return results
}

// token_list_apps lists the tokens apps minted for a user (mochi.token.create),
// from every app, for the Sessions page: each with the app that minted it and
// that app's name, and none of another kind, which token_list_kind lists.
func token_list_apps(user *User) []map[string]any {
	results := []map[string]any{}
	for _, row := range token_list(user.UID, "", "") {
		if row_string(row, "kind") != "" {
			continue
		}
		results = append(results, row)
	}
	rows, _ := db_open("db/users.db").rows("select hash, app from tokens where user=? and kind=''", user.UID)
	apps := map[string]string{}
	for _, row := range rows {
		apps[row_string(row, "hash")] = row_string(row, "app")
	}
	for _, row := range results {
		id := apps[row_string(row, "hash")]
		name := id
		if a := app_by_id(id); a != nil {
			if av := a.active(user); av != nil && av.Label != "" {
				name = a.label(user, av, av.Label)
			}
		}
		row["app"] = map[string]any{"id": id, "name": name}
		delete(row, "kind")
		delete(row, "client")
		delete(row, "account")
		delete(row, "network")
		delete(row, "device")
	}
	return results
}

// mochi.token.list(scope="", kind="", all=False) -> list: List all tokens for the current user and app; with a scope, the user's tokens naming that scope from every app, which takes the tokens/create permission; with a kind ("signin" or "password"), the user's tokens of that kind from every app, which takes user/sessions/read; with all=True, the tokens every app minted for the user, each with its app as a dict of id and name, which takes user/sessions/read and which mochi.token.delete revokes under user/sessions/write
func api_token_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "not authenticated")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	var scope, kind string
	every := false
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "scope?", &scope, "kind?", &kind, "all?", &every); err != nil {
		return sl_error(fn, "%v", err)
	}
	if every {
		if scope != "" || kind != "" {
			return sl_error(fn, "all takes no scope or kind")
		}
		// What can still act as the user, from every app, as the Sessions
		// page lists it beside the sessions, under the permission that lists
		// those.
		if err := require_permission(t, fn, "user/sessions/read"); err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(token_list_apps(user)), nil
	}
	if kind != "" {
		if kind != token_signin && kind != token_password {
			return sl_error(fn, "unknown token kind %q", kind)
		}
		// The sign-ins and passwords of every app, as the Sessions page lists
		// them beside the sessions, under the permission that lists those.
		if err := require_permission(t, fn, "user/sessions/read"); err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(token_list_kind(user, kind)), nil
	}
	if scope == "" {
		return sl_encode(token_list(user.UID, app.id, "")), nil
	}
	// Every app's tokens of the scope: the device credentials the apps that
	// serve DAV share, listed alike by each. Reaching beyond the app takes
	// the permission minting takes.
	if err := require_permission(t, fn, "tokens/create"); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(token_list(user.UID, "", scope)), nil
}

// mochi.token.scope(token, scope) -> bool: Check if a token has a specific scope
func api_token_scope(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <token: string>, <scope: string>")
	}

	token_str, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "token must be a string")
	}

	scope, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "scope must be a string")
	}

	// Scope to the calling app's own tokens: an app must not be able to
	// introspect tokens minted for a different app, nor a sign-in or a minted
	// password from its plaintext. token_inspect (not token_validate) so
	// inspecting a token does not bump its used timestamp.
	app := principal_app(t)
	token := token_inspect(token_str)
	if token == nil || app == nil || token.App != app.id {
		return sl.False, nil
	}

	if token_has_scope(token, scope) {
		return sl.True, nil
	}
	return sl.False, nil
}

// mochi.token.user(token) -> string | None: Get the user UID for a valid token
func api_token_user(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <token: string>")
	}

	token_str, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "token must be a string")
	}

	app := principal_app(t)
	token := token_inspect(token_str)
	if token == nil || app == nil || token.App != app.id {
		return sl.None, nil
	}

	return sl.String(token.User), nil
}

// mochi.token.validate(token) -> dict | None: Validate a token and return its info
func api_token_validate(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <token: string>")
	}

	token_str, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "token must be a string")
	}

	app := principal_app(t)
	token := token_inspect(token_str)
	if token == nil || app == nil || token.App != app.id {
		return sl.None, nil
	}

	return sl_encode(map[string]any{
		"user":    token.User,
		"app":     token.App,
		"name":    token.Name,
		"scopes":  token.Scopes,
		"action":  token.Action,
		"entity":  token.Entity,
		"created": token.Created,
		"used":    token_used(token.Hash),
		"expires": token.Expires,
	}), nil
}
