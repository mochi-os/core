// Mochi server: Entities
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

type Entity struct {
	ID          string `cbor:"id" json:"id"`
	Private     string `cbor:"-" json:"-"`
	Fingerprint string `cbor:"-" json:"fingerprint"`
	User        string `cbor:"-" json:"-"`
	Parent      string `cbor:"-" json:"-"`
	Class       string `cbor:"class,omitempty" json:"class"`
	Name        string `cbor:"name,omitempty" json:"name"`
	Privacy     string `cbor:"-" json:"privacy"`
	Data        string `cbor:"data,omitempty" json:"data"`
	Published   int64  `cbor:"-" json:"-"`
}

var api_entity = sls.FromStringDict(sl.String("mochi.entity"), sl.StringDict{
	"create":      sl.NewBuiltin("mochi.entity.create", api_entity_create),
	"delete":      sl.NewBuiltin("mochi.entity.delete", api_entity_delete),
	"fingerprint": sl.NewBuiltin("mochi.entity.fingerprint", api_entity_fingerprint),
	"get":         sl.NewBuiltin("mochi.entity.get", api_entity_get),
	"info":        sl.NewBuiltin("mochi.entity.info", api_entity_info),
	"name":        sl.NewBuiltin("mochi.entity.name", api_entity_name),
	"owned":       sl.NewBuiltin("mochi.entity.owned", api_entity_owned),
	"owns":        sl.NewBuiltin("mochi.entity.owns", api_entity_owns),
	"sign":        sl.NewBuiltin("mochi.entity.sign", api_entity_sign),
	"update":      sl.NewBuiltin("mochi.entity.update", api_entity_update),
	"verify":      sl.NewBuiltin("mochi.entity.verify", api_entity_verify),
})

// Get an entity by id or fingerprint
func entity_by_any(s string) *Entity {
	db := db_open("db/users.db")
	var e Entity
	if db.scan(&e, "select * from entities where id=?", s) {
		return &e
	}
	if db.scan(&e, "select * from entities where fingerprint=?", s) {
		return &e
	}
	return nil
}

// Create a new entity in the database
func entity_create(u *User, class string, name string, privacy string, data string) (*Entity, error) {
	db := db_open("db/users.db")
	if !valid(name, "display") {
		return nil, fmt.Errorf("Invalid name")
	}
	user_exists, _ := db.exists("select uid from users where uid=?", u.UID)
	if !user_exists {
		return nil, fmt.Errorf("User not found")
	}
	if !valid(class, "constant") {
		return nil, fmt.Errorf("Invalid class")
	}
	if !valid(privacy, "privacy") {
		return nil, fmt.Errorf("Invalid privacy")
	}

	parent := ""
	if u.Identity != nil {
		parent = u.Identity.ID
	}

	public, private, fingerprint := entity_id()
	if public == "" {
		return nil, fmt.Errorf("Unable to find spare entity ID or fingerprint")
	}

	db.exec("replace into entities ( id, private, fingerprint, user, parent, class, name, privacy, data, published ) values ( ?, ?, ?, ?, ?, ?, ?, ?, ?, 0 )", public, private, fingerprint, u.UID, parent, class, name, privacy, data)

	e := Entity{ID: public, Private: private, Fingerprint: fingerprint, User: u.UID, Parent: parent, Class: class, Name: name, Privacy: privacy, Data: data, Published: 0}

	// Audit log entity/identity creation
	audit_identity_created(u.Username, public, class)
	audit_key_generated(public, class)

	if privacy == "public" {
		directory_create(&e)
		directory_publish(&e, true)
	}

	return &e, nil
}

// Get a public/private key pair for a new entity
func entity_id() (string, string, string) {
	db := db_open("db/users.db")

	for j := 0; j < 10000; j++ {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		check(err)
		id := base58_encode(public)
		fingerprint := fingerprint(id)
		entity_exists, _ := db.exists("select id from entities where id=? or fingerprint=?", id, fingerprint)
		if !entity_exists {
			return id, base58_encode(private), fingerprint
		}
		debug("Identity %q, fingerprint %q already in use. Trying another...", id, fingerprint)
	}

	return "", "", ""
}

// Re-publish all our entities periodically so the network knows they're still active.
// Each pass runs under guard, so a fault in one costs that pass, not the process.
func entities_manager() {
	for range time.Tick(time.Hour) {
		guard("entities republish", nil, entities_republish)
	}
}

// entities_republish is one pass of entities_manager.
func entities_republish() {
	if !peers_sufficient() {
		return
	}
	db := db_open("db/users.db")
	// Hourly: the republish is what refreshes our directory rows'
	// attestation (seen), which peers' freshness tiering and the
	// dead-peer cleanup key on. directory_create keeps the content
	// signature when nothing changed, so this is cheap.
	var es []Entity
	err := db.scans(&es, "select * from entities where privacy='public' and published<?", now()-3600)
	if err != nil {
		warn("Database error loading entities for republish: %v", err)
		return
	}
	// Spread at directory_republish_rate: a tight burst overflows
	// gossipsub's per-peer outbound queue, and neighbours drop what
	// passes their meter.
	for _, e := range es {
		db.exec_bg("entities republish", "update entities set published=? where id=?", now(), e.ID)
		directory_republish(&e, false)
	}
}

// entity_privacy_set updates an entity's privacy and synchronises the
// directory: removing its row and recording its withdrawal when going to
// private (entry_delete_self), republishing when becoming public.
func entity_privacy_set(e *Entity, privacy string) error {
	// Checked here rather than only at the callers: mochi.user.settings takes
	// the "privacy" key straight from Starlark and does no check of its own
	// (users.go), so this is that path's only gate.
	if !valid(privacy, "privacy") {
		return fmt.Errorf("privacy must be 'public' or 'private'")
	}
	if privacy == e.Privacy {
		return nil
	}

	db_open("db/users.db").exec("update entities set privacy=? where id=?", privacy, e.ID)
	e.Privacy = privacy

	if privacy == "private" {
		entry_delete_self(e.ID)
	} else {
		directory_create(e)
		directory_publish(e, true)
	}
	return nil
}

// entity_name_set updates an entity's name and republishes the directory
// row when public. directory_create resets the row's created timestamp on
// rename to prevent impersonation: an attacker can't squat a name early and
// then later rename to it to appear first in search results.
func entity_name_set(e *Entity, name string) error {
	if !valid(name, "display") {
		return fmt.Errorf("invalid name")
	}
	if name == e.Name {
		return nil
	}

	db_open("db/users.db").exec("update entities set name=? where id=?", name, e.ID)
	e.Name = name

	if e.Privacy == "public" {
		directory_create(e)
		directory_publish(e, true)
	}
	return nil
}

// Delete an entity: remove the entity, then this host's directory row, whose
// withdrawal from the network goes out in the background (entry_delete_self).
// The withdrawal is host-key signed, so it needs none of the entity's keys.
// The entity goes first, so a republish under way for it, which reads it again
// before laying its row (directory_create), lays none after the withdrawal.
func (e *Entity) delete() {
	// Get user for audit logging
	db := db_open("db/users.db")
	row, _ := db.row("select u.username from users u, entities en where en.id=? and en.user=u.uid", e.ID)
	username := ""
	if row != nil {
		username = row["username"].(string)
	}

	// Remove queued messages from/to this entity
	queue := db_open("db/queue.db")
	queue.exec("delete from queue where from_entity=?", e.ID)
	queue.exec("delete from queue where to_entity=?", e.ID)

	// Remove from group memberships. The user's database may lack the table:
	// a restored account's user.db is the user's own upload, and the purge
	// that removes a failed restore must not stop on it.
	if e.User != "" {
		udb := db_open(fmt.Sprintf("users/%s/user.db", e.User))
		if err := udb.exec_e("delete from group_members where member=? and type='user'", e.ID); err != nil {
			warn("Entity %q group memberships not removed: %v", e.ID, err)
		}
		udb.close()
	}

	// Remove the entity row.
	db.exec("delete from entities where id=?", e.ID)

	entry_delete_self(e.ID)

	// Audit log entity deletion
	audit_identity_deleted(username, e.ID)
}

// entity_peer is the peer an entity is at, or "" when no directory row places
// it, in which case the network is asked where it is for caller, the key its
// request is charged to (entity_locate).
func entity_peer(id string, caller string) string {
	if peer := entity_placed(id); peer != "" {
		return peer
	}

	// Not found. Ask the network where it is and return failure.
	entity_locate(id, caller)
	return ""
}

// entity_placed is the peer an entity is at, or "" when no directory row
// places it: entity_peer without the ask.
func entity_placed(id string) string {
	// Check if local
	var e Entity
	if db_open("db/users.db").scan(&e, "select * from entities where id=?", id) {
		return net_id
	}

	// Check the directory for an active peer claim. `seen` ages out after
	// directory_retention (directory_manager's cleanup).
	row, _ := db_open("db/directory.db").row("select peer from entries where entity=? and peer!=? and seen > ? order by seen desc limit 1", id, net_id, now()-directory_retention)
	if row != nil {
		if peer, ok := row["peer"].(string); ok && peer != "" {
			return peer
		}
	}
	return ""
}

// entity_caller is the caller a directory request made for from, an entity of
// this server's, is charged to (entity_locate), or the sender a queue row from
// it is (entity_locate_queue): the user the entity is one of, "anonymous" for
// no entity at all, as for a visitor not signed in.
func entity_caller(from string) string {
	if from == "" {
		return "anonymous"
	}
	var e Entity
	if db_open("db/users.db").scan(&e, "select * from entities where id=?", from) && e.User != "" {
		return "user " + e.User
	}
	return "entity " + from
}

// entity_locate asks the network where an entity is held (entity_request) for
// caller - the key entity_caller gives, or "server" for the server's own
// lookups - whose answer someone waits on: at most once every five seconds an
// entity (rate_limit_entity_lookup), within the caller's share and every
// caller's together (rate_limit_directory_caller, rate_limit_directory_callers)
// and the whole server's (entity_locate_within).
func entity_locate(id string, caller string) {
	entity_locate_within(id, []rate_limit_charge{{rate_limit_entity_lookup, id}, {rate_limit_directory_caller, caller}, {rate_limit_directory_callers, "callers"}})
}

// entity_locate_queue asks the same for the queue's retries of a row sender
// sends - the key entity_caller gives the row's sending entity - to a
// recipient no directory row places: at most once a minute an entity
// (rate_limit_entity_request), within the sender's share and every sender's
// together (rate_limit_directory_sender, rate_limit_directory_queue), so one
// sender's fan-out to recipients nobody places leaves the others theirs, and
// the whole server's (entity_locate_within).
func entity_locate_queue(id string, sender string) {
	entity_locate_within(id, []rate_limit_charge{{rate_limit_entity_request, id}, {rate_limit_directory_sender, sender}, {rate_limit_directory_queue, "queue"}})
}

// entity_locate_within asks the network where an entity is held within
// charges, a source's budgets, and the whole server's, a minute's
// (rate_limit_directory_request) and a second's (rate_limit_directory_burst),
// so no one source spends another's and no pass of the queue floods. Refused
// by a budget, or with the request not gone out (too few peers to flood it
// to), every turn it took is given back, and the entity is asked about at its
// caller's next try - a queue row's next retry (queue_next_retry), an app's
// next call - rather than a window after it.
func entity_locate_within(id string, charges []rate_limit_charge) {
	charges = append(charges, rate_limit_charge{rate_limit_directory_request, "server"}, rate_limit_charge{rate_limit_directory_burst, "server"})
	if rate_limit_take(charges) && !entity_request(id) {
		rate_limit_refund(charges)
	}
}

// entity_request asks the network where an entity is held, and reports whether
// the request went out. The host holding it, if it is public, answers with its
// directory row (directory_request_event); entry_store takes the row and makes
// the rows queued for the entity due (queue_check_entity). Callers ask through
// entity_locate. A var so tests can see the request.
var entity_request = func(id string) bool {
	m := message("", "", "directory", "request")
	m.set("entity", id)
	return m.publish(false)
}

// entity_local reports whether `id` is owned by a user on this host, ok=false
// when the check itself failed. Callers MUST fail resolution on !ok - falling
// through sends a local entity's events to a stale peer and skips broadcast
// sequences.
func entity_local(id string) (local bool, ok bool) {
	exists, err := db_open("db/users.db").exists("select 1 from entities where id=?", id)
	if err != nil {
		info("Entity resolution: ownership check failed for %q: %v", id, err)
		return false, false
	}
	return exists, true
}

// entity_peers returns every active peer hosting `id`, ordered most-recent
// first. Empty for local entities or unknown ones (the caller should fall
// back to a broadcast directory request).
func entity_peers(id string) []string {
	local, ok := entity_local(id)
	if !ok {
		return nil
	}
	if local {
		return []string{net_id}
	}
	// At most entry_peers_maximum, the freshest: entry_store keeps no more for
	// an entity, and a directory.db filled before it did still fans out no
	// wider.
	rows, _ := db_open("db/directory.db").rows("select peer from entries where entity=? and peer!=? and seen > ? order by seen desc limit ?", id, net_id, now()-directory_retention, entry_peers_maximum)
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		if peer, ok := r["peer"].(string); ok && peer != "" {
			out = append(out, peer)
		}
	}
	return out
}

// entity_peers_for is entity_peers plus the sending user's learned directory,
// for delivery to private entities. Merged freshest-seen first, deduplicated
// per peer, no age filter on learned rows; no resolvable owner uses the public
// directory.
func entity_peers_for(from string, id string) []string {
	local, ok := entity_local(id)
	if !ok {
		return nil // check failed — never fall through to remote routes
	}
	if local {
		return []string{net_id}
	}
	type located struct {
		peer string
		seen int64
	}
	candidates := []located{}
	rows, _ := db_open("db/directory.db").rows("select peer, seen from entries where entity=? and peer!=? and seen > ? order by seen desc limit ?", id, net_id, now()-directory_retention, entry_peers_maximum)
	for _, r := range rows {
		if peer, ok := r["peer"].(string); ok && peer != "" {
			candidates = append(candidates, located{peer, row_int(r, "seen")})
		}
	}
	if from != "" {
		if user := user_owning_entity(from); user != nil {
			public := len(candidates)
			for _, r := range directory_user_peers(user, id) {
				if peer, ok := r["peer"].(string); ok && peer != "" {
					candidates = append(candidates, located{peer, row_int(r, "seen")})
				}
			}
			if public == 0 && len(candidates) > 0 {
				debug("Directory user rows resolved %q for %q (not publicly listed)", id, from)
			}
		}
	}
	out := make([]string, 0, len(candidates))
	seen_peer := map[string]bool{}
	for {
		best := -1
		for i, c := range candidates {
			if seen_peer[c.peer] {
				continue
			}
			if best < 0 || c.seen > candidates[best].seen {
				best = i
			}
		}
		if best < 0 {
			break
		}
		seen_peer[candidates[best].peer] = true
		out = append(out, candidates[best].peer)
	}
	return out
}

// entity_peers_failover orders peers hosting `id` for stream / RPC failover:
// those seen within 2x the republish interval first, most recent first, then
// the rest inside the 30-day retention. A local entity short-circuits to
// [self].
func entity_peers_failover(id string) []string {
	local, ok := entity_local(id)
	if !ok {
		return nil // check failed — never fall through to remote routes
	}
	if local {
		return []string{net_id}
	}
	db := db_open("db/directory.db")
	now_ts := now()
	active_cutoff := now_ts - directory_active_window
	stale_cutoff := now_ts - directory_retention

	// At most entry_peers_maximum together, as entity_peers.
	active, _ := db.rows("select peer from entries where entity=? and peer!=? and seen > ? order by seen desc limit ?", id, net_id, active_cutoff, entry_peers_maximum)
	stale, _ := db.rows("select peer from entries where entity=? and peer!=? and seen > ? and seen <= ? order by seen desc limit ?", id, net_id, stale_cutoff, active_cutoff, entry_peers_maximum)

	seen_peer := map[string]bool{}
	out := make([]string, 0, len(active)+len(stale))
	for _, r := range append(active, stale...) {
		if len(out) == entry_peers_maximum {
			break
		}
		if p, ok := r["peer"].(string); ok && p != "" && !seen_peer[p] {
			seen_peer[p] = true
			out = append(out, p)
		}
	}
	return out
}

// entity_private_local_foreign reports whether `id` is a PRIVATE local entity
// owned by a different user than `from`. Gates mochi.remote.ping alone - a
// probe would confirm the entity exists; request and stream run the app's own
// access control.
func entity_private_local_foreign(from string, id string) bool {
	ent := entity_by_any(id)
	if ent == nil || ent.Privacy != "private" {
		return false
	}
	if from == "" {
		return true
	}
	sender := entity_by_any(from)
	return sender == nil || sender.User != ent.User
}

// entity_peers_failover_for adds the sending user's learned directory as a
// final tier, for streams and RPC to private entities. Public tiers first -
// they carry live attestation; learned rows are tried regardless of age.
func entity_peers_failover_for(from string, id string) []string {
	// A locally-owned entity's only correct route is the self-loop: appending the
	// caller's learned rows offers ghost peers, and remote_reach can pick one when
	// the self-dial does not instantly win. Mirrors the entity_peers_for guard.
	if local, ok := entity_local(id); !ok || local {
		return entity_peers_failover(id)
	}
	out := entity_peers_failover(id)
	if from == "" {
		return out
	}
	user := user_owning_entity(from)
	if user == nil {
		return out
	}
	seen_peer := map[string]bool{}
	for _, p := range out {
		seen_peer[p] = true
	}
	for _, r := range directory_user_peers(user, id) {
		if peer, ok := r["peer"].(string); ok && peer != "" && !seen_peer[peer] {
			if len(out) == 0 {
				debug("Directory user rows resolved %q for %q (not publicly listed)", id, from)
			}
			out = append(out, peer)
			seen_peer[peer] = true
		}
	}
	return out
}

// directory_active_window is the freshness window used by the
// stream/RPC failover policy. Set to 2× the hourly attestation refresh
// (entities_manager) so a peer that missed one refresh tick still counts
// as active. Peers outside this window fall to the stale-fallback tier.
const directory_active_window = 2 * 60 * 60

// entity_domain_application prefixes what mochi.entity.sign produces, so an app
// signature never validates where core expects its own - core signs export
// manifests and pubsub frames with the same keys, untagged. App side only,
// since tagging core's signing would break the wire.
const entity_domain_application = "mochi/application/1\n"

// entity_present reports whether an entity row still exists on this host.
// Callers use it to keep a nil signature for a deleted entity at info; only an
// unusable key is a fault worth mailing the operator about.
func entity_present(id string) bool {
	if id == "" {
		return false
	}
	have, _ := db_open("db/users.db").exists("select 1 from entities where id=?", id)
	return have
}

func entity_sign(entity string, s string) string {
	if entity == "" {
		return ""
	}

	db := db_open("db/users.db")
	var e Entity
	if !db.scan(&e, "select private from entities where id=?", entity) {
		info("Signature entity %q not found", entity)
		return ""
	}

	private := base58_decode(e.Private, "")
	if string(private) == "" {
		warn("Signature entity %q empty private key", entity)
		return ""
	}

	return base58_encode(ed25519.Sign(private, []byte(s)))
}

// Verify a signature over a string against an entity's public key. An entity id
// IS its base58 ed25519 public key, so no lookup is needed and the entity does
// not have to exist on this host - which is what lets a receiving host check the
// authorship of a replicated object written by someone it has never met.
func entity_verify(entity string, s string, signature string) bool {
	if entity == "" || signature == "" {
		return false
	}

	public := base58_decode(entity, "")
	if len(public) != ed25519.PublicKeySize {
		return false
	}

	sig := base58_decode(signature, "")
	if len(sig) != ed25519.SignatureSize {
		return false
	}

	return ed25519.Verify(ed25519.PublicKey(public), []byte(s), sig)
}

// Starlark methods
func (e *Entity) AttrNames() []string {
	return []string{"id", "name", "privacy"}
}

func (e *Entity) Attr(name string) (sl.Value, error) {
	switch name {
	case "id":
		return sl.String(e.ID), nil
	case "name":
		return sl.String(e.Name), nil
	case "privacy":
		return sl.String(e.Privacy), nil
	default:
		return nil, nil
	}
}

func (e *Entity) Freeze() {}

func (e *Entity) Hash() (uint32, error) {
	return sl.String(e.ID).Hash()
}

func (e *Entity) String() string {
	return fmt.Sprintf("Entity %s", e.ID)
}

func (e *Entity) Truth() sl.Bool {
	return sl.True
}

func (e *Entity) Type() string {
	return "Entity"
}

// entity_class_identity is the class of the account's login identity.
const entity_class_identity = "person"

// entity_class_allowed reports whether the calling app may act on this class.
// app_declares_class reads the app's own manifest, so it is a self-assertion;
// the login identity additionally needs user/identity/write.
func entity_class_allowed(t *sl.Thread, fn *sl.Builtin, app *App, user *User, class string) error {
	if class == entity_class_identity {
		if err := require_permission(t, fn, "user/identity/write"); err != nil {
			return err
		}
	}
	if !app_declares_class(app, user, class) {
		return fmt.Errorf("app does not control class %q", class)
	}
	return nil
}

// entity_class_shared is the question for a NEW entity: may this app add to
// this class at all? A class opens to co-creation only when the app that
// HANDLES it declares it shared and the newcomer declares it shared too. Not
// the handler check update and delete use, because two apps legitimately create
// "app" entities.
func entity_class_shared(t *sl.Thread, fn *sl.Builtin, app *App, user *User, class string) error {
	if err := entity_class_allowed(t, fn, app, user, class); err != nil {
		return err
	}
	handler := class_app_for(user, class)
	if handler == nil || handler.id == app.id {
		return nil
	}
	if app_shares_class(app, user, class) && app_shares_class(handler, user, class) {
		return nil
	}
	return fmt.Errorf("app may not create in class %q for this user", class)
}

// entity_class_owned is the stricter question for an existing entity: is the
// calling app the one that HANDLES this class for this user? class_app_for
// answers from the user's binding, the system binding, then install order - not
// from the app itself. Change and destroy only; a class no app handles falls
// back to the manifest check.
func entity_class_owned(t *sl.Thread, fn *sl.Builtin, app *App, user *User, class string) error {
	if err := entity_class_allowed(t, fn, app, user, class); err != nil {
		return err
	}
	handler := class_app_for(user, class)
	if handler != nil && handler.id != app.id {
		return fmt.Errorf("app does not handle class %q for this user", class)
	}
	return nil
}

// mochi.entity.create(class, name, privacy, data?) -> string: Create a new entity, returns ID
func api_entity_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 3 || len(args) > 4 {
		return sl_error(fn, "syntax: <class: string>, <name: string>, <privacy: string>, [data: string]")
	}

	class, ok := sl.AsString(args[0])
	if !ok || !valid(class, "constant") {
		return sl_error(fn, "invalid class %q", class)
	}

	name, ok := sl.AsString(args[1])
	if !ok || !valid(name, "display") {
		return sl_error(fn, "invalid name %q", name)
	}

	privacy, ok := sl.AsString(args[2])
	if !ok || !valid(privacy, "privacy") {
		return sl_error(fn, "invalid privacy %q", privacy)
	}

	data := ""
	if len(args) > 3 {
		data, ok = sl.AsString(args[3])
		if !ok || !valid(data, "text") {
			return sl_error(fn, "invalid data %q", data)
		}
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	if err := entity_class_shared(t, fn, app, user, class); err != nil {
		return sl_error(fn, "%v", err)
	}

	// Charged here rather than in entity_create, so signup's own identity
	// creation (web.go) is not subject to an app's budget, and after the class
	// check, so a call that was going to be refused anyway costs nothing.
	if !rate_limit_entity_create.allow(user.UID) {
		return sl_error(fn, rate_limit_refuse(rate_limit_entity_create, user.UID, "entities created per minute"))
	}

	e, err := entity_create(user, class, name, privacy, data)
	if err != nil {
		return sl_error(fn, "unable to create entity: %v", err)
	}

	return sl_encode(e.ID), nil
}

// mochi.entity.delete(id) -> bool: Delete an entity owned by the current user.
// Accepts either an entity ID or a 9-character fingerprint.
func api_entity_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Verify entity exists and is owned by the current user. Accepts either
	// an entity ID or a 9-character fingerprint.
	db := db_open("db/users.db")
	var e Entity
	if !db.scan(&e, "select * from entities where id=? or fingerprint=?", id, id) {
		return sl_error(fn, "entity not found")
	}
	if e.User != user.UID {
		return sl_error(fn, "not allowed to delete this entity")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	if e.Class != "" {
		if err := entity_class_owned(t, fn, app, user, e.Class); err != nil {
			return sl_error(fn, "%v", err)
		}
	}

	// What the entity sent just before - an app's farewell to its subscribers
	// - is still on its way: let its fan-out reach its streams' lines, the
	// lines reach the queue and the queue send it, as deleting a user does,
	// since the delete takes the entity's queued messages and the key that
	// signs them.
	deadline := time.Now().Add(entity_farewell_wait)
	broadcast_fanouts_wait(e.ID, deadline)
	message_lines_wait(e.ID, deadline)
	queue_drain_entity(e.ID, time.Until(deadline))

	// Delete the entity
	e.delete()
	return sl.True, nil
}

// entity_farewell_wait is how long deleting an entity waits for what it sent
// just before to leave the queue; past it a recipient that cannot be reached
// misses the message. A variable so tests can shorten it.
var entity_farewell_wait = 2 * time.Second

// mochi.entity.fingerprint(id) -> string: Get the 9-character fingerprint of an
// entity. Returns the bare form. For display, slice and join with hyphens at the
// call site: fp[:3] + "-" + fp[3:6] + "-" + fp[6:].
func api_entity_fingerprint(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || !valid(id, "entity") {
		return sl_error(fn, "invalid id %q", id)
	}

	return sl_encode(fingerprint(id)), nil
}

// mochi.entity.sign(id, text) -> string: Sign text with an entity's private key,
// returning a base58 ed25519 signature ("" if the entity has no usable key).
//
// Only entities of the effective user can be signed with, and an anonymous
// request to a public action resolves to the owner - establish a real a.user
// first. Signatures verify against the entity id, which IS the base58 public
// key.
func api_entity_sign(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "entity/sign"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <id: string>, <text: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	text, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid text")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	var e Entity
	if !db.scan(&e, "select * from entities where id=? or fingerprint=?", id, id) {
		return sl_error(fn, "entity not found")
	}
	if e.User != user.UID {
		return sl_error(fn, "not allowed to sign as this entity")
	}

	return sl_encode(entity_sign(e.ID, entity_domain_application+text)), nil
}

// mochi.entity.verify(id, text, signature) -> bool: Check that signature is a
// valid signature over text by the entity id.
//
// Pure: an entity id is its base58 ed25519 public key, so this needs neither a
// local entity nor network access.
func api_entity_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <id: string>, <text: string>, <signature: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	text, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid text")
	}

	signature, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid signature")
	}

	// Both forms during the migration: signatures minted before the domain tag
	// existed are still stored in apps (wikis comments) and still arrive from
	// peers running older builds. Drop the untagged arm once those have aged
	// out - it is what lets a core-minted signature be presented here.
	if entity_verify(id, entity_domain_application+text, signature) {
		return sl.True, nil
	}
	return sl.Bool(entity_verify(id, text, signature)), nil
}

// mochi.entity.get(id) -> list: Get an entity owned by the AUTHENTICATED user,
// empty for an anonymous caller. Accepts either an entity ID or a fingerprint.
//
// Resolves the CALLER, never principal_storage, which answers a different
// question (which per-user database to open) and returns the owner for a site
// action on a domain route carrying a context.
func api_entity_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "entity/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	// No authenticated caller owns nothing, rather than owning the owner's
	// entities. This is also what makes the anonymous half of the same mistake
	// impossible rather than a convention apps have to remember.
	user := principal_caller(t)
	if user == nil {
		return sl_encode([]any{}), nil
	}

	db := db_open("db/users.db")
	e, err := db.rows("select id, fingerprint, parent, class, name, data, published from entities where (id=? or fingerprint=?) and user=?", id, id, user.UID)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	return sl_encode(e), nil
}

// mochi.entity.owns(id) -> bool: Whether the AUTHENTICATED caller owns the
// entity with that id or fingerprint; False for an anonymous caller. The
// unambiguous form of `if mochi.entity.get(id):`, which answers a list and is
// never None.
//
// Resolves the CALLER, as api_entity_get does, never principal_storage.
func api_entity_owns(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "entity/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	user := principal_caller(t)
	if user == nil {
		return sl.False, nil
	}

	db := db_open("db/users.db")
	owns, err := db.exists("select 1 from entities where (id=? or fingerprint=?) and user=?", id, id, user.UID)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl.Bool(owns), nil
}

// mochi.entity.name(id) -> string or None: Get the name of any entity (local or directory)
func api_entity_name(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Deliberately not behind entity/read: this resolves one display string for an
	// id the caller already holds, and an entity id is an unguessable public key -
	// the exemption mochi.group.get relies on. It is also reached from an inbound
	// P2P handler in a non-default app, where nothing can seed a grant.

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	// Check local entities first (by id or fingerprint)
	db := db_open("db/users.db")
	row, err := db.row("select name from entities where id=? or fingerprint=?", id, id)
	if err == nil && row != nil {
		if name, ok := row["name"].(string); ok {
			return sl.String(name), nil
		}
	}

	// Check directory (by id or fingerprint), newest content first
	db = db_open("db/directory.db")
	row, err = db.row("select name from entries where entity=? or fingerprint=? order by version desc, seen desc limit 1", id, id)
	if err == nil && row != nil {
		if name, ok := row["name"].(string); ok {
			return sl.String(name), nil
		}
	}

	return sl.None, nil
}

// mochi.entity.info(id) -> dict or None: Get info for any local entity (no user restriction)
// Accepts either an entity ID or a 9-character fingerprint.
// Returns: id, fingerprint, parent, class, name, privacy, creator (owner's identity ID)
func api_entity_info(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "entity/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	// A private local entity is not described to a caller belonging to another
	// user - the same rule mochi.remote.peer applies to a bare ping. Answering
	// here would defeat that guard by a different question: this row carries the
	// name, class, parent and the owner's own identity as creator. Absent and
	// refused are the same answer on purpose, so this stays no more of an
	// existence oracle than a missing id.
	caller := ""
	if user := principal_caller(t); user != nil && user.Identity != nil {
		caller = user.Identity.ID
	}
	if entity_private_local_foreign(caller, id) {
		return sl.None, nil
	}

	// Look up by ID or fingerprint
	e := entity_by_any(id)
	if e == nil {
		return sl.None, nil
	}

	row := map[string]any{
		"id":          e.ID,
		"fingerprint": e.Fingerprint,
		"parent":      e.Parent,
		"class":       e.Class,
		"name":        e.Name,
		"privacy":     e.Privacy,
	}

	// Resolve user UID to their identity (person entity)
	if e.User != "" {
		db := db_open("db/users.db")
		identity, err := db.row("select id from entities where user=? and class='person' limit 1", e.User)
		if err == nil && identity != nil {
			if identity_id, ok := identity["id"].(string); ok {
				row["creator"] = identity_id
			}
		}
	}

	return sl_encode(row), nil
}

// mochi.entity.owned() -> list: Get all entities owned by the current user
func api_entity_owned(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "entity/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	// order by id, not name: SQLite collates by byte, so accents and case come
	// out wrong and the ordering would change again under Postgres. Every
	// consumer either sorts for itself (apps/settings' route picker, with
	// naturalCompare) or builds a map keyed by id, where order means nothing.
	entities, err := db.rows("select id, fingerprint, class, name from entities where user=? order by id", user.UID)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	return sl_encode(entities), nil
}

// mochi.entity.update(id, name=..., data=..., privacy=...) -> bool: Update entity fields
func api_entity_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>, [name=string], [data=string], [privacy=string]")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (!valid(id, "entity") && !valid(id, "fingerprint")) {
		return sl_error(fn, "invalid id %q", id)
	}

	// Get user from context
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Verify entity exists and is owned by the current user. Accepts either an
	// entity ID or a 9-character fingerprint as input; normalise to the
	// canonical entity ID so subsequent SQL works against the right key.
	db := db_open("db/users.db")
	var e Entity
	if !db.scan(&e, "select * from entities where id=? or fingerprint=?", id, id) {
		return sl_error(fn, "entity not found")
	}
	id = e.ID
	if e.User != user.UID {
		return sl_error(fn, "not allowed to update this entity")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	if e.Class != "" {
		if err := entity_class_owned(t, fn, app, user, e.Class); err != nil {
			return sl_error(fn, "%v", err)
		}
	}

	old_privacy := e.Privacy
	changed_to_private := false

	// Validate every kwarg before writing any: a bad value after a good one
	// would otherwise leave the good one applied, skip the republish below, and
	// report that nothing changed.
	fields := map[string]string{}
	for _, kv := range kwargs {
		key := string(kv[0].(sl.String))
		value, ok := sl.AsString(kv[1])
		switch key {
		case "name":
			if !ok || !valid(value, "display") {
				return sl_error(fn, "invalid name %q", value)
			}
		case "data":
			if !ok || !valid(value, "text") {
				return sl_error(fn, "invalid data %q", value)
			}
		case "privacy":
			if !ok || !valid(value, "privacy") {
				return sl_error(fn, "privacy must be 'public' or 'private'")
			}
		default:
			return sl_error(fn, "unknown parameter %q", key)
		}
		fields[key] = value
	}

	if name, ok := fields["name"]; ok && name != e.Name {
		db.exec("update entities set name=? where id=?", name, id)
	}
	if data, ok := fields["data"]; ok {
		db.exec("update entities set data=? where id=?", data, id)
	}
	if privacy, ok := fields["privacy"]; ok && privacy != old_privacy {
		db.exec("update entities set privacy=? where id=?", privacy, id)
		if privacy == "private" {
			changed_to_private = true
		}
	}

	// Update directory after all changes are applied
	if changed_to_private {
		entry_delete_self(id)
	} else {
		// Reload entity to get all updated fields
		db.scan(&e, "select * from entities where id=?", id)
		if e.Privacy == "public" {
			// directory_create resets the row's created timestamp on rename
			// (anti-impersonation) and refreshes the attestation.
			directory_create(&e)
			directory_publish(&e, true)
		}
	}

	return sl.True, nil
}
