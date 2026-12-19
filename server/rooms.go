// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix rooms
//
// The rooms this server's hosted Matrix accounts are in, kept for all of them
// together in networks.db (the federation plan, phase 24). A room has its
// version and its current state; each of its events is kept with the state
// before it, a snapshot shared by every event between two state changes; and
// the events at its edge, its forward extremities, are what the next event
// follows. An event from another server is checked as the server-server
// specification says: its signatures and content hash, its auth events
// (fetched where missing), the state before it from its prev events (those
// missing fetched, or the state at them asked for), and then softly against
// the room's current state, so one the room has moved past is kept but
// neither shown nor built on. Where the state before an event comes from
// several branches, or the room's edge has several events, the state is
// resolved by the room version's algorithm.
//
// A hosted account's rooms reach chat as phase 23's conversation events, the
// same a linked Matrix account's sync brings (matrix.go), so chat's handling
// of linked rooms serves hosted ones. What the user does - joining, leaving,
// inviting, sending - is built here as the account, signed with its domain's
// key, and sent to every other server in the room through the queue
// (federation.go).

package main

import (
	"container/list"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// rooms_version_default is the version of the rooms this server makes. A
// variable so tests can make rooms of every version.
var rooms_version_default = gomatrixserverlib.RoomVersionV10

// rooms_supported are the room versions the engine implements, the only ones
// it offers clients and other servers and takes from them. The library's
// experimental versions are not among them: pseudo-identities (MSC4014) name
// senders by key, not user, and state DAGs (MSC4242) give events no auth
// events, and the engine reads both as every other version has them.
func rooms_supported() []gomatrixserverlib.RoomVersion {
	return []gomatrixserverlib.RoomVersion{
		gomatrixserverlib.RoomVersionV1, gomatrixserverlib.RoomVersionV2, gomatrixserverlib.RoomVersionV3, gomatrixserverlib.RoomVersionV4,
		gomatrixserverlib.RoomVersionV5, gomatrixserverlib.RoomVersionV6, gomatrixserverlib.RoomVersionV7, gomatrixserverlib.RoomVersionV8,
		gomatrixserverlib.RoomVersionV9, gomatrixserverlib.RoomVersionV10, gomatrixserverlib.RoomVersionV11, gomatrixserverlib.RoomVersionV12,
	}
}

// rooms_supports says whether the engine implements a room version.
func rooms_supports(version gomatrixserverlib.RoomVersion) bool {
	return slices.Contains(rooms_supported(), version)
}

// rooms_history is how many events of a room's past are fetched on joining it.
const rooms_history = 50

// rooms_tables makes the room store in networks.db.
func rooms_tables(db *DB) {
	db.exec("create table if not exists rooms (id text not null primary key, version text not null, state integer not null default 0, created integer not null)")
	// replaces is the state event a state event replaced, the one its key held
	// in the state before it: '' where none, null where not yet known. ts is
	// the event's origin_server_ts, which the event nearest a time is found by.
	// withheld marks a redaction the server would not apply (rooms_redact),
	// which no client is given.
	db.exec("create table if not exists events (id text not null primary key, room text not null, type text not null, key text, membership text not null default '', sender text not null, depth integer not null, body text not null, rejected integer not null default 0, outlier integer not null default 0, redacted integer not null default 0, before integer not null default 0, received integer not null, replaces text, ts integer not null default 0, withheld integer not null default 0)")
	db.exec("create index if not exists events_room on events(room, depth)")
	db.exec("create index if not exists events_time on events(room, ts)")
	// What an event relates to, by the event it names: the rel_type of its
	// m.relates_to (a reply in a thread, an edit, a reaction), or "" for the
	// event a redaction redacts. type is the relating event's.
	db.exec("create table if not exists relations (event text not null, room text not null, target text not null, relation text not null, type text not null, primary key (event, relation))")
	db.exec("create index if not exists relations_target on relations(target, relation, type)")
	db.exec("create index if not exists relations_room on relations(room, relation)")
	// A snapshot is a full state where base is 0, else the keys that changed
	// from its base, depth steps from a full one.
	db.exec("create table if not exists snapshots (id integer primary key autoincrement, room text not null, state text not null, base integer not null default 0, depth integer not null default 0)")
	db.exec("create table if not exists extremities (room text not null, event text not null, primary key (room, event))")
	// Each server's invitation to a room is kept, by its sender: none
	// displaces another (rooms_invite_received). By the user too, for the
	// bounds on a user's (rooms_invite_keep) and their syncs'.
	db.exec("create table if not exists invites (room text not null, user text not null, version text not null, sender text not null, body text not null, state text not null, created integer not null, primary key (room, user, sender))")
	db.exec("create index if not exists invites_user on invites(user)")
	db.exec("create table if not exists sent (account text not null, key text not null, event text not null, created integer not null, primary key (account, key))")
}

// === State ===

// A rooms_state is a room's state: each state event's id by its type and
// state key.
type rooms_state map[string]string

func rooms_key(kind string, key string) string {
	return kind + "\x00" + key
}

// rooms_locks are the rooms' locks, by room.
var rooms_locks sync.Map

// rooms_lock holds a room while an event is taken into it, so its edge and
// state move one event at a time.
func rooms_lock(room string) func() {
	value, _ := rooms_locks.LoadOrStore(room, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

// rooms_hold runs f with a room held, letting it go however f ends: a panic
// that left it held would stop every later event of the room for good.
func rooms_hold(room string, f func()) {
	defer rooms_lock(room)()
	f()
}

// rooms_version is a room's version as the store has it, or nil for a room
// this server is not in.
func rooms_version(room string) gomatrixserverlib.IRoomVersion {
	row, _ := networks_database().row("select version from rooms where id=?", room)
	if row == nil {
		return nil
	}
	version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(row_string(row, "version")))
	if err != nil {
		return nil
	}
	return version
}

// === Snapshots ===
//
// A snapshot is a room's state at one point. Most are stored as the keys that
// changed from an earlier snapshot of the same room, their base, with a full
// copy at least every rooms_snapshot_depth steps: a full copy per state change
// grew a large room's store by its whole state on every join. Snapshots are
// only ever added, and dropped with their room, so a decoded one is kept and
// reused: callers get a copy (rooms_snapshot) or, where they only read, the
// kept map itself (rooms_snapshot_view).

// rooms_snapshot_depth is the most steps a snapshot may be from a full copy.
const rooms_snapshot_depth = 100

// rooms_snapshot_memory bounds the decoded snapshots kept, in bytes of keys
// and ids.
var rooms_snapshot_memory = 64 << 20

// rooms_delta is a snapshot as changes from its base.
type rooms_delta struct {
	Set   map[string]string `json:"set,omitempty"`
	Unset []string          `json:"unset,omitempty"`
}

// rooms_kept is a decoded snapshot: its state, room and steps from a full
// copy. The state is shared and never modified.
type rooms_kept struct {
	key   rooms_kept_key
	state rooms_state
	room  string
	depth int64
	size  int
}

// rooms_kept_key names a snapshot by its database as well as its id: ids start
// again in every database, and tests open many.
type rooms_kept_key struct {
	path string
	id   int64
}

var (
	rooms_kept_entries = map[rooms_kept_key]*list.Element{}
	rooms_kept_order   = list.New()
	rooms_kept_size    int
	rooms_kept_lock    sync.Mutex
)

// rooms_kept_get is a kept snapshot, or nil, marked as just used.
func rooms_kept_get(key rooms_kept_key) *rooms_kept {
	rooms_kept_lock.Lock()
	defer rooms_kept_lock.Unlock()
	element := rooms_kept_entries[key]
	if element == nil {
		return nil
	}
	rooms_kept_order.MoveToFront(element)
	return element.Value.(*rooms_kept)
}

// rooms_kept_put keeps a decoded snapshot, dropping the least recently used
// past rooms_snapshot_memory.
func rooms_kept_put(kept *rooms_kept) {
	kept.size = 64
	for key, id := range kept.state {
		kept.size += len(key) + len(id) + 32
	}
	rooms_kept_lock.Lock()
	defer rooms_kept_lock.Unlock()
	if element := rooms_kept_entries[kept.key]; element != nil {
		rooms_kept_order.MoveToFront(element)
		return
	}
	rooms_kept_entries[kept.key] = rooms_kept_order.PushFront(kept)
	rooms_kept_size += kept.size
	for rooms_kept_size > rooms_snapshot_memory && rooms_kept_order.Len() > 1 {
		oldest := rooms_kept_order.Back()
		rooms_kept_order.Remove(oldest)
		dropped := oldest.Value.(*rooms_kept)
		delete(rooms_kept_entries, dropped.key)
		rooms_kept_size -= dropped.size
	}
}

// rooms_kept_forget drops the kept snapshots of a room whose snapshots are
// deleted, or of every room where room is "".
func rooms_kept_forget(room string) {
	rooms_kept_lock.Lock()
	defer rooms_kept_lock.Unlock()
	for element := rooms_kept_order.Front(); element != nil; {
		next := element.Next()
		if kept := element.Value.(*rooms_kept); room == "" || kept.room == room {
			rooms_kept_order.Remove(element)
			delete(rooms_kept_entries, kept.key)
			rooms_kept_size -= kept.size
		}
		element = next
	}
}

// rooms_snapshot_load is a stored snapshot decoded, its base chain followed to
// a full copy or a kept snapshot; nil where it is not stored or its chain is
// broken, which callers take as the empty state.
func rooms_snapshot_load(id int64) *rooms_kept {
	if id <= 0 {
		return nil
	}
	db := networks_database()
	type link struct {
		id    int64
		base  int64
		depth int64
		room  string
		state string
	}
	var chain []link
	var root *rooms_kept
	for next := id; ; {
		if len(chain) > rooms_snapshot_depth {
			warn("Matrix snapshot %d: its chain runs past %d steps", id, rooms_snapshot_depth)
			return nil
		}
		// The first pass asks for the snapshot itself, kept already when
		// another load put it there.
		if kept := rooms_kept_get(rooms_kept_key{db.path, next}); kept != nil {
			if len(chain) == 0 {
				return kept
			}
			root = kept
			break
		}
		row, _ := db.row("select room, base, depth, state from snapshots where id=?", next)
		if row == nil {
			if next != id {
				warn("Matrix snapshot %d: its base %d is not stored", id, next)
			}
			return nil
		}
		chain = append(chain, link{next, row_int(row, "base"), row_int(row, "depth"), row_string(row, "room"), row_string(row, "state")})
		if row_int(row, "base") <= 0 {
			break
		}
		next = row_int(row, "base")
	}

	state := rooms_state{}
	room := ""
	last := len(chain) - 1
	if root != nil {
		maps.Copy(state, root.state)
		room = root.room
	} else {
		if err := json.Unmarshal([]byte(chain[last].state), &state); err != nil {
			warn("Matrix snapshot %d: unreadable: %v", chain[last].id, err)
			return nil
		}
		room = chain[last].room
		last--
	}
	for i := last; i >= 0; i-- {
		// A base is always of the same room: a chain that leaves it was not
		// written here, and is not trusted.
		if chain[i].room != room {
			warn("Matrix snapshot %d: its chain crosses from room %s to %s", id, chain[i].room, room)
			return nil
		}
		var delta rooms_delta
		if err := json.Unmarshal([]byte(chain[i].state), &delta); err != nil {
			warn("Matrix snapshot %d: unreadable: %v", chain[i].id, err)
			return nil
		}
		maps.Copy(state, delta.Set)
		for _, key := range delta.Unset {
			delete(state, key)
		}
	}
	kept := &rooms_kept{key: rooms_kept_key{db.path, id}, state: state, room: room, depth: chain[0].depth}
	rooms_kept_put(kept)
	return kept
}

// rooms_snapshot loads a stored state, the caller's to change.
func rooms_snapshot(id int64) rooms_state {
	if kept := rooms_snapshot_load(id); kept != nil {
		return maps.Clone(kept.state)
	}
	return rooms_state{}
}

// rooms_snapshot_view is a stored state shared with every other reader: never
// to be changed.
func rooms_snapshot_view(id int64) rooms_state {
	if kept := rooms_snapshot_load(id); kept != nil {
		return kept.state
	}
	return rooms_state{}
}

// rooms_snapshot_of is a state's snapshot: one of those given where it is the
// same state, which it is for every event between two state changes, else a
// new one as changes from the nearest of them.
func rooms_snapshot_of(room string, state rooms_state, candidates ...int64) int64 {
	for _, id := range candidates {
		if id > 0 && maps.Equal(rooms_snapshot_view(id), state) {
			return id
		}
	}
	return rooms_snapshot_save(room, state, candidates...)
}

// rooms_snapshot_save stores a state and answers its id: as the changes from
// the nearest of the bases given, or from the room's current state where none
// is, when that is at most half the state and keeps the chain within
// rooms_snapshot_depth; else as a full copy.
func rooms_snapshot_save(room string, state rooms_state, bases ...int64) int64 {
	if len(bases) == 0 {
		bases = []int64{rooms_current_id(room)}
	}
	var delta *rooms_delta
	base, depth := int64(0), int64(0)
	for _, id := range bases {
		kept := rooms_snapshot_load(id)
		if kept == nil || kept.room != room || kept.depth >= rooms_snapshot_depth {
			continue
		}
		changes := rooms_diff(kept.state, state)
		if delta == nil || len(changes.Set)+len(changes.Unset) < len(delta.Set)+len(delta.Unset) {
			delta, base, depth = &changes, id, kept.depth+1
		}
	}
	body := ""
	if delta != nil && 2*(len(delta.Set)+len(delta.Unset)) <= len(state) {
		body = json_encode(delta)
	} else {
		base, depth = 0, 0
		body = json_encode(state)
	}
	db := networks_database()
	// A delta is kept only while its base is: a base the room's forgetting
	// deleted after it was read leaves the state kept whole instead.
	result, err := db.internal.Exec("insert into snapshots (room, state, base, depth) select ?, ?, ?, ? where ?=0 or exists (select 1 from snapshots where id=? and room=?)", room, body, base, depth, base, base, room)
	if err == nil && base != 0 {
		if inserted, _ := result.RowsAffected(); inserted == 0 {
			base, depth = 0, 0
			result, err = db.internal.Exec("insert into snapshots (room, state, base, depth) values (?, ?, 0, 0)", room, json_encode(state))
		}
	}
	if err != nil {
		warn("Matrix room %s: cannot keep a state: %v", room, err)
		return 0
	}
	id, _ := result.LastInsertId()
	rooms_kept_put(&rooms_kept{key: rooms_kept_key{db.path, id}, state: maps.Clone(state), room: room, depth: depth})
	return id
}

// rooms_diff is what changes a state from another.
func rooms_diff(from rooms_state, to rooms_state) rooms_delta {
	delta := rooms_delta{Set: map[string]string{}}
	for key, id := range to {
		if from[key] != id {
			delta.Set[key] = id
		}
	}
	for key := range from {
		if _, found := to[key]; !found {
			delta.Unset = append(delta.Unset, key)
		}
	}
	sort.Strings(delta.Unset)
	return delta
}

// rooms_current_id is the id of a room's current snapshot, 0 where none.
func rooms_current_id(room string) int64 {
	row, _ := networks_database().row("select state from rooms where id=?", room)
	return row_int(row, "state")
}

// rooms_current is a room's current state, the caller's to change, and its
// snapshot's id.
func rooms_current(room string) (rooms_state, int64) {
	id := rooms_current_id(room)
	return rooms_snapshot(id), id
}

// rooms_current_view is a room's current state shared with every other
// reader: never to be changed.
func rooms_current_view(room string) rooms_state {
	return rooms_snapshot_view(rooms_current_id(room))
}

// rooms_replaced is the id of the state event a stored state event replaced,
// "" where it replaced none or the state before it is not known: stored with
// the event, else read from the snapshot of the state before it.
func rooms_replaced(event gomatrixserverlib.PDU) string {
	if event.StateKey() == nil {
		return ""
	}
	row, _ := networks_database().row("select before, replaces from events where id=?", event.EventID())
	if row == nil || row_int(row, "before") <= 0 {
		return ""
	}
	if replaces, known := row["replaces"].(string); known {
		return replaces
	}
	return rooms_snapshot_view(row_int(row, "before"))[rooms_key(event.Type(), *event.StateKey())]
}

// rooms_replaces is the state event an event replaces in the state before it,
// a snapshot.
func rooms_replaces(event gomatrixserverlib.PDU, before int64) any {
	if event.StateKey() == nil || before <= 0 {
		return nil
	}
	return rooms_snapshot_view(before)[rooms_key(event.Type(), *event.StateKey())]
}

// rooms_name is the name a member goes by in a state, read from their member
// event alone.
func rooms_name(state rooms_state, user string) string {
	id := state[rooms_key(spec.MRoomMember, user)]
	if id == "" {
		return ""
	}
	event := rooms_event(id)
	if event == nil {
		return ""
	}
	var content struct {
		Name string `json:"displayname"`
	}
	json.Unmarshal(event.Content(), &content)
	return content.Name
}

// rooms_domains answers whether users are on one of this server's domains,
// asking once per domain: per-event loops asked once per member.
type rooms_domains map[spec.ServerName]bool

func (domains rooms_domains) local(member string) bool {
	user, err := spec.NewUserID(member, true)
	if err != nil {
		return false
	}
	domain := user.Domain()
	if found, asked := domains[domain]; asked {
		return found
	}
	found := federation_local(domain)
	domains[domain] = found
	return found
}

// rooms_events loads stored events by id, those not stored left out.
func rooms_events(ids []string) map[string]gomatrixserverlib.PDU {
	out := map[string]gomatrixserverlib.PDU{}
	db := networks_database()
	for start := 0; start < len(ids); start += 500 {
		batch := ids[start:min(start+500, len(ids))]
		values := make([]any, len(batch))
		for i, id := range batch {
			values[i] = id
		}
		rows, _ := db.rows("select e.id, e.body, e.redacted, r.version from events e join rooms r on r.id=e.room where e.id in ("+strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")+")", values...)
		for _, row := range rows {
			version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(row_string(row, "version")))
			if err != nil {
				continue
			}
			event, err := version.NewEventFromTrustedJSONWithEventID(row_string(row, "id"), []byte(row_string(row, "body")), row_int(row, "redacted") != 0)
			if err == nil {
				out[event.EventID()] = event
			}
		}
	}
	return out
}

// rooms_event loads one stored event, or nil.
func rooms_event(id string) gomatrixserverlib.PDU {
	return rooms_events([]string{id})[id]
}

// rooms_list is a state's events.
func rooms_list(state rooms_state) []gomatrixserverlib.PDU {
	ids := make([]string, 0, len(state))
	for _, id := range state {
		ids = append(ids, id)
	}
	loaded := rooms_events(ids)
	out := make([]gomatrixserverlib.PDU, 0, len(loaded))
	for _, id := range ids {
		if event := loaded[id]; event != nil {
			out = append(out, event)
		}
	}
	return out
}

// rooms_rejected says whether a stored event was rejected.
func rooms_rejected(id string) bool {
	found, _ := networks_database().exists("select 1 from events where id=? and rejected=1", id)
	return found
}

// rooms_after is the state after a stored event, or false where the state
// before it is not known.
func rooms_after(id string) (rooms_state, bool) {
	row, _ := networks_database().row("select type, key, rejected, before from events where id=?", id)
	if row == nil || row_int(row, "before") <= 0 {
		return nil, false
	}
	state := rooms_snapshot(row_int(row, "before"))
	if key, ok := row["key"].(string); ok && row_int(row, "rejected") == 0 {
		state[rooms_key(row_string(row, "type"), key)] = id
	}
	return state, true
}

// rooms_chain is the auth chain of events: their auth events and theirs in
// turn, as far as the store has them.
func rooms_chain(events []gomatrixserverlib.PDU) []gomatrixserverlib.PDU {
	seen := map[string]bool{}
	var queue []string
	for _, event := range events {
		queue = append(queue, event.AuthEventIDs()...)
	}
	var out []gomatrixserverlib.PDU
	for len(queue) > 0 {
		var next []string
		for _, id := range queue {
			if !seen[id] {
				seen[id] = true
				next = append(next, id)
			}
		}
		queue = nil
		loaded := rooms_events(next)
		for _, id := range next {
			if event := loaded[id]; event != nil {
				out = append(out, event)
				queue = append(queue, event.AuthEventIDs()...)
			}
		}
	}
	return out
}

// rooms_resolve is the state several branches of a room come to, by the
// room version's resolution algorithm.
func rooms_resolve(version gomatrixserverlib.IRoomVersion, sets []rooms_state) (rooms_state, error) {
	if len(sets) == 0 {
		return rooms_state{}, nil
	}
	same := true
	for _, set := range sets[1:] {
		if !maps.Equal(set, sets[0]) {
			same = false
			break
		}
	}
	if same {
		return maps.Clone(sets[0]), nil
	}
	var lists [][]gomatrixserverlib.PDU
	var all []gomatrixserverlib.PDU
	for _, set := range sets {
		list := rooms_list(set)
		lists = append(lists, list)
		all = append(all, list...)
	}
	// The events resolution reads by id are the states' auth chain and the
	// states' own events: from version 12 it walks the conflicted subgraph
	// from each conflicted event, which it looks up among them.
	known := rooms_chain(all)
	have := map[string]bool{}
	for _, event := range known {
		have[event.EventID()] = true
	}
	for _, event := range all {
		if !have[event.EventID()] {
			have[event.EventID()] = true
			known = append(known, event)
		}
	}
	resolved, err := gomatrixserverlib.ResolveConflictsNew(version.Version(), lists, known, federation_sender, rooms_rejected)
	if err != nil {
		return nil, err
	}
	out := rooms_state{}
	for _, event := range resolved {
		if event.StateKey() != nil {
			out[rooms_key(event.Type(), *event.StateKey())] = event.EventID()
		}
	}
	return out, nil
}

// rooms_provider is the part of a state an event's auth needs.
func rooms_provider(state rooms_state, tuples []gomatrixserverlib.StateKeyTuple) ([]gomatrixserverlib.PDU, *gomatrixserverlib.AuthEvents, error) {
	var ids []string
	for _, tuple := range tuples {
		if id := state[rooms_key(tuple.EventType, tuple.StateKey)]; id != "" {
			ids = append(ids, id)
		}
	}
	loaded := rooms_events(ids)
	events := make([]gomatrixserverlib.PDU, 0, len(loaded))
	for _, id := range ids {
		if event := loaded[id]; event != nil {
			events = append(events, event)
		}
	}
	provider, err := gomatrixserverlib.NewAuthEvents(events)
	return events, provider, err
}

// rooms_allowed checks an event against a state.
func rooms_allowed(event gomatrixserverlib.PDU, state rooms_state) error {
	_, provider, err := rooms_provider(state, gomatrixserverlib.StateNeededForAuth([]gomatrixserverlib.PDU{event}).Tuples())
	if err != nil {
		return err
	}
	return gomatrixserverlib.Allowed(event, provider, federation_sender)
}

// rooms_authorised checks an event against its own auth events, as the auth
// rules consider them: none naming a type and state key another does, none
// outside what the event's auth needs, none this server rejected, and the
// event allowed by them.
func rooms_authorised(event gomatrixserverlib.PDU, auth []gomatrixserverlib.PDU) error {
	needed := map[gomatrixserverlib.StateKeyTuple]bool{}
	for _, tuple := range gomatrixserverlib.StateNeededForAuth([]gomatrixserverlib.PDU{event}).Tuples() {
		needed[tuple] = true
	}
	seen := map[gomatrixserverlib.StateKeyTuple]bool{}
	for _, a := range auth {
		if a.StateKey() == nil {
			return fmt.Errorf("auth event %s is not a state event", a.EventID())
		}
		tuple := gomatrixserverlib.StateKeyTuple{EventType: a.Type(), StateKey: *a.StateKey()}
		if seen[tuple] {
			return fmt.Errorf("auth events name %s %q twice", a.Type(), *a.StateKey())
		}
		seen[tuple] = true
		if !needed[tuple] {
			return fmt.Errorf("auth event %s is not one its auth needs", a.EventID())
		}
		if rooms_rejected(a.EventID()) {
			return fmt.Errorf("auth event %s was rejected", a.EventID())
		}
	}
	provider, err := gomatrixserverlib.NewAuthEvents(auth)
	if err != nil {
		return err
	}
	return gomatrixserverlib.Allowed(event, provider, federation_sender)
}

// rooms_acl is a room's server access list, its patterns compiled.
type rooms_acl struct {
	allow    []*regexp.Regexp
	deny     []*regexp.Regexp
	literals bool
}

// rooms_acls is each access list read, by its event's id, which never
// changes.
var rooms_acls sync.Map

// rooms_acl_allows says whether a room's server access list lets a server
// take part; a room without a list lets every server.
func rooms_acl_allows(room string, server spec.ServerName) bool {
	current, _ := rooms_current(room)
	id := current[rooms_key("m.room.server_acl", "")]
	if id == "" {
		return true
	}
	acl, found := rooms_acls.Load(id)
	if !found {
		event := rooms_event(id)
		if event == nil {
			return true
		}
		var content map[string]any
		json.Unmarshal(event.Content(), &content)
		acl, _ = rooms_acls.LoadOrStore(id, rooms_acl_read(content))
	}
	return acl.(*rooms_acl).allows(server)
}

// rooms_acl_read is an access list from its event's content: IP addresses
// allowed unless allow_ip_literals is false.
func rooms_acl_read(content map[string]any) *rooms_acl {
	acl := &rooms_acl{allow: rooms_acl_patterns(content["allow"]), deny: rooms_acl_patterns(content["deny"]), literals: true}
	if literals, ok := content["allow_ip_literals"].(bool); ok {
		acl.literals = literals
	}
	return acl
}

// allows matches a server by its name without the port: an IP address is
// refused where the list does not allow them, then a name a denied pattern
// matches, and then one no allowed pattern matches, so a list without allow
// lets no one.
func (a *rooms_acl) allows(server spec.ServerName) bool {
	host, _, valid := spec.ParseAndValidateServerName(server)
	if !valid {
		return false
	}
	if !a.literals && (strings.HasPrefix(host, "[") || net.ParseIP(host) != nil) {
		return false
	}
	for _, pattern := range a.deny {
		if pattern.MatchString(host) {
			return false
		}
	}
	for _, pattern := range a.allow {
		if pattern.MatchString(host) {
			return true
		}
	}
	return false
}

// rooms_acl_patterns compiles an access list's patterns, in which * stands
// for any run of characters and ? for one, matched without regard to case; a
// value not a list holds none.
func rooms_acl_patterns(value any) []*regexp.Regexp {
	items, _ := value.([]any)
	var out []*regexp.Regexp
	for _, item := range items {
		if pattern, ok := item.(string); ok {
			expression := strings.ReplaceAll(strings.ReplaceAll(regexp.QuoteMeta(pattern), `\*`, ".*"), `\?`, ".")
			out = append(out, regexp.MustCompile("(?i)^"+expression+"$"))
		}
	}
	return out
}

// rooms_members is who a state names in a room and as what: join, invite,
// leave, ban or knock.
func rooms_members(state rooms_state) map[string]string {
	var ids []any
	for key, id := range state {
		if strings.HasPrefix(key, spec.MRoomMember+"\x00") {
			ids = append(ids, id)
		}
	}
	return rooms_memberships(ids)
}

// rooms_memberships are the memberships some member events give, by member.
func rooms_memberships(ids []any) map[string]string {
	out := map[string]string{}
	db := networks_database()
	for start := 0; start < len(ids); start += 500 {
		batch := ids[start:min(start+500, len(ids))]
		rows, _ := db.rows("select key, membership from events where id in ("+strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")+")", batch...)
		for _, row := range rows {
			out[row_string(row, "key")] = row_string(row, "membership")
		}
	}
	return out
}

// rooms_servers are the servers with someone joined in a state, other than
// this one's own domains.
func rooms_servers(states ...rooms_state) []string {
	seen := map[string]bool{}
	domains := rooms_domains{}
	var out []string
	for _, state := range states {
		for member, membership := range rooms_members(state) {
			if membership != spec.Join {
				continue
			}
			user, err := spec.NewUserID(member, true)
			if err != nil {
				continue
			}
			domain := string(user.Domain())
			if !seen[domain] && !domains.local(member) {
				seen[domain] = true
				out = append(out, domain)
			}
		}
	}
	sort.Strings(out)
	return out
}

// rooms_local is a domain of this server's with someone joined to a room:
// the server name it speaks for the room as, or "".
func rooms_local(room string) spec.ServerName {
	domains := rooms_domains{}
	var found []string
	for member, membership := range rooms_members(rooms_current_view(room)) {
		if membership != spec.Join {
			continue
		}
		if user, err := spec.NewUserID(member, true); err == nil && domains.local(member) {
			found = append(found, string(user.Domain()))
		}
	}
	if len(found) == 0 {
		return ""
	}
	sort.Strings(found)
	return spec.ServerName(found[0])
}

// rooms_edge is where a room's next event goes: the events it follows, and
// its depth.
func rooms_edge(version gomatrixserverlib.IRoomVersion, room string) ([]string, int64) {
	rows, _ := networks_database().rows("select x.event, e.depth from extremities x join events e on e.id=x.event where x.room=? order by e.depth desc limit 20", room)
	var prevs []string
	depth := int64(0)
	for _, row := range rows {
		prevs = append(prevs, row_string(row, "event"))
		depth = max(depth, row_int(row, "depth"))
	}
	sort.Strings(prevs)
	return prevs, rooms_deeper(version, depth)
}

// rooms_deeper is the depth of an event following one at a depth, held to
// what the room version's events can carry: an event naming the deepest a
// room's JSON allows would otherwise leave nothing able to follow it, and
// one naming the deepest integer would wrap round to negative. Depth is
// advisory, read by no auth rule, so a following event may share it.
func rooms_deeper(version gomatrixserverlib.IRoomVersion, depth int64) int64 {
	maximum := int64(math.MaxInt64)
	// From version 6 an event's JSON is canonical, its integers within
	// 2^53-1, which the version's own check says.
	if version.CheckCanonicalJSON([]byte(`{"depth":9007199254740992}`)) != nil {
		maximum = 1<<53 - 1
	}
	if depth >= maximum {
		return maximum
	}
	return depth + 1
}

// === Storing ===

// rooms_keep stores an event: an outlier, kept to check others by and
// outside the room's timeline, or one of the timeline with the state before
// it. An outlier taken into the timeline later is updated. It says whether
// the event is held redacted: a redaction the room took before applied as it
// is first kept, or one applied while it was an outlier, which is told then
// to the apps out collects for (rooms_redact_late). A redaction is kept
// withheld from clients until it is found one the server would apply
// (rooms_redact).
func rooms_keep(event gomatrixserverlib.PDU, before int64, rejected bool, outlier bool, out *rooms_outbox) bool {
	var key any
	membership := ""
	if event.StateKey() != nil {
		key = *event.StateKey()
		if event.Type() == spec.MRoomMember {
			membership, _ = event.Membership()
		}
	}
	db := networks_database()
	held, _ := db.row("select redacted, body from events where id=?", event.EventID())
	db.exec("insert into events (id, room, type, key, membership, sender, depth, body, rejected, outlier, redacted, before, received, replaces, ts, withheld) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) on conflict(id) do update set outlier=excluded.outlier, before=excluded.before, rejected=excluded.rejected, replaces=excluded.replaces where events.outlier=1 and excluded.outlier=0",
		event.EventID(), event.RoomID().String(), event.Type(), key, membership, string(event.SenderID()), event.Depth(), string(event.JSON()), rejected, outlier, event.Redacted(), before, now(), rooms_replaces(event, before), int64(event.OriginServerTS()), event.Type() == spec.MRoomRedaction && event.StateKey() == nil)
	redacted := row_int(held, "redacted") != 0
	// What it relates to is read from its body as held, which a redaction may
	// have stripped since it was first kept.
	body := event.JSON()
	if held != nil {
		body = []byte(row_string(held, "body"))
	}
	rooms_relate(db, event.EventID(), event.RoomID().String(), event.Type(), event.StateKey() != nil, body)
	if held == nil {
		redacted = rooms_redact_late(event, out)
	}
	// An event taken into the timeline takes its place in the order the
	// clients' syncs count in, once.
	if !outlier && !rejected {
		db.exec("insert or ignore into stream (room, event) values (?, ?)", event.RoomID().String(), event.EventID())
		// A member's membership the room's timeline holds is the room's to
		// say from then on: an invitation kept from before this server was
		// in the room no longer speaks for them.
		if membership != "" {
			db.exec("delete from invites where room=? and user=?", event.RoomID().String(), *event.StateKey())
		}
	}
	return redacted
}

// rooms_shelve keeps an event soft-failed: outside the timeline, neither
// built on nor shown, and a point to follow from with the state before it.
// One held already as an outlier keeps its verdict, and takes that state
// where it had none.
func rooms_shelve(event gomatrixserverlib.PDU, before int64, out *rooms_outbox) {
	rooms_keep(event, before, false, true, out)
	networks_database().exec("update events set before=?, replaces=? where id=? and before=0", before, rooms_replaces(event, before), event.EventID())
}

// rooms_wake wakes the syncs an event taken into the timeline concerns: the
// room's members, and its sender and the member it names before the state
// names them. It runs once the room's state, its members' device changes and
// their notifications have caught up with the event, since a sync woken
// before then builds an answer without them, and is not woken for them again.
func rooms_wake(event gomatrixserverlib.PDU) {
	concerned := []string{string(event.SenderID())}
	if key := event.StateKey(); key != nil {
		concerned = append(concerned, *key)
	}
	clients_wake_room(event.RoomID().String(), concerned...)
}

// rooms_known says whether an event is in a room's timeline, as against
// unknown or kept only as an outlier.
func rooms_known(id string) bool {
	found, _ := networks_database().exists("select 1 from events where id=? and outlier=0", id)
	return found
}

// rooms_standing is where an event stands in the store: whether the room took
// it into its timeline, as against unknown or kept only as an outlier, and
// whether it was rejected there.
func rooms_standing(id string) (bool, bool) {
	row, _ := networks_database().row("select rejected from events where id=? and outlier=0", id)
	return row != nil, row_int(row, "rejected") != 0
}

// rooms_outlier says whether an event is held as an outlier its auth events
// allow, outside the timeline.
func rooms_outlier(id string) bool {
	found, _ := networks_database().exists("select 1 from events where id=? and outlier=1 and rejected=0", id)
	return found
}

// rooms_current_member says whether an event is a user's membership in a
// room's current state: taken, and neither rejected nor moved past.
func rooms_current_member(room string, user string, id string) bool {
	return id != "" && rooms_current_view(room)[rooms_key(spec.MRoomMember, user)] == id
}

// rooms_point says whether the state after an event is known, so an event
// can follow from it.
func rooms_point(id string) bool {
	found, _ := networks_database().exists("select 1 from events where id=? and before>0", id)
	return found
}

// rooms_settle moves a room's current state to what its edge comes to.
func rooms_settle(version gomatrixserverlib.IRoomVersion, room string) error {
	rows, _ := networks_database().rows("select event from extremities where room=?", room)
	var sets []rooms_state
	for _, row := range rows {
		if after, ok := rooms_after(row_string(row, "event")); ok {
			sets = append(sets, after)
		}
	}
	state, err := rooms_resolve(version, sets)
	if err != nil {
		return err
	}
	current, id := rooms_current(room)
	if !maps.Equal(state, current) || id == 0 {
		id = rooms_snapshot_save(room, state)
	}
	networks_database().exec("update rooms set state=? where id=?", id, room)
	return nil
}

// rooms_advance makes an event the room's edge in place of those it follows.
func rooms_advance(event gomatrixserverlib.PDU) {
	db := networks_database()
	room := event.RoomID().String()
	for _, prev := range event.PrevEventIDs() {
		db.exec("delete from extremities where room=? and event=?", room, prev)
	}
	db.exec("insert or ignore into extremities (room, event) values (?, ?)", room, event.EventID())
}

// rooms_redact applies a redaction the room accepted to the event it names,
// where that event is in the same room and the redaction's sender may redact
// it in the state the redaction was authorised against: from version 3 the
// auth rules take every redaction into the room and leave each server to
// apply it only so, which the library does not.
// It says whether it applied it, and keeps the redaction withheld from
// clients unless the server would apply it, as the room versions from 3 have
// it: one naming an event not held waits for the event, and is applied once
// it comes (rooms_redact_late); one its sender may not make is never given.
// Apps are told of it only where it was applied, by the caller.
func rooms_redact(version gomatrixserverlib.IRoomVersion, redaction gomatrixserverlib.PDU, before rooms_state) bool {
	target := clients_redacts(redaction)
	event := rooms_event(target)
	withheld := event == nil || event.RoomID().String() != redaction.RoomID().String()
	if !withheld && !rooms_redactable(version, before, string(redaction.SenderID()), event, true) {
		debug("Matrix room %s: redaction %s of %s not applied: its sender may not redact it", event.RoomID().String(), redaction.EventID(), target)
		withheld = true
	}
	applied := false
	db := networks_database()
	if !withheld && !event.Redacted() {
		if redacted, err := version.RedactEventJSON(event.JSON()); err != nil {
			withheld = true
		} else {
			db.exec("update events set body=?, redacted=1 where id=?", string(redacted), target)
			// What it related to went with its content.
			rooms_relate(db, target, event.RoomID().String(), event.Type(), event.StateKey() != nil, redacted)
			applied = true
		}
	}
	db.exec("update events set withheld=? where id=? and key is null", withheld, redaction.EventID())
	return applied
}

// rooms_relate keeps what an event relates to, read from its JSON as stored,
// in place of what it was kept as relating to before: the event its content's
// m.relates_to names, under that relation's rel_type, and for a redaction the
// event it redacts, under "", named beside its content before room version 11
// and in it from then, as clients_redacts reads it.
func rooms_relate(db *DB, id string, room string, kind string, state bool, body []byte) {
	// Each field by its exact name, as the specification names it; one of
	// another type is none.
	field := func(raw json.RawMessage, name string) json.RawMessage {
		var object map[string]json.RawMessage
		json.Unmarshal(raw, &object)
		return object[name]
	}
	text := func(raw json.RawMessage) string {
		var value string
		json.Unmarshal(raw, &value)
		return value
	}
	content := field(body, "content")
	relates := field(content, "m.relates_to")
	db.exec("delete from relations where event=?", id)
	if relation, target := text(field(relates, "rel_type")), text(field(relates, "event_id")); relation != "" && target != "" {
		db.exec("insert or ignore into relations (event, room, target, relation, type) values (?, ?, ?, ?, ?)", id, room, target, relation, kind)
	}
	if kind == spec.MRoomRedaction && !state {
		target := text(field(body, "redacts"))
		if target == "" {
			target = text(field(content, "redacts"))
		}
		if target != "" {
			db.exec("insert or ignore into relations (event, room, target, relation, type) values (?, ?, ?, '', ?)", id, room, target, kind)
		}
	}
}

// rooms_redactions are the redactions a room holds that name an event, in the
// order they were taken: those of its timeline, and those of its history
// kept with the state they are judged by (rooms_older).
func rooms_redactions(room string, target string) []gomatrixserverlib.PDU {
	rows, _ := networks_database().rows("select r.event from relations r join events e on e.id=r.event where r.target=? and r.relation='' and r.type='m.room.redaction' and +r.room=? and (e.outlier=0 or e.before>0) and e.rejected=0 order by e.rowid", target, room)
	var ids []string
	for _, row := range rows {
		ids = append(ids, row_string(row, "event"))
	}
	loaded := rooms_events(ids)
	var out []gomatrixserverlib.PDU
	for _, id := range ids {
		if redaction := loaded[id]; redaction != nil {
			out = append(out, redaction)
		}
	}
	return out
}

// rooms_redact_late applies to an event just stored a redaction its room
// took before the event was held here - one sent first, the event coming
// later by backfill, by a gap filled or late in a transaction - which would
// otherwise never be applied: the first of those naming it whose sender may
// redact it, read against the state before the redaction as rooms_redact
// reads it when the event is held, which is told then to the apps out
// collects for. Each of them is judged, so a client is given those the
// server would apply and none other. It says whether one was applied.
func rooms_redact_late(event gomatrixserverlib.PDU, out *rooms_outbox) bool {
	room := event.RoomID().String()
	version := rooms_version(room)
	if version == nil {
		return false
	}
	applied := false
	for _, redaction := range rooms_redactions(room, event.EventID()) {
		row, _ := networks_database().row("select before from events where id=?", redaction.EventID())
		if rooms_redact(version, redaction, rooms_snapshot_view(row_int(row, "before"))) {
			applied = true
			rooms_tell(redaction, out)
		}
	}
	return applied
}

// rooms_redactable says whether a member may redact an event of a room, in a
// state of it: their own event, or any with the room's redact power, which
// from version 12 a creator holds whatever the levels say. Where kin is set,
// also an event of someone on the member's own server, which the
// specification lets a server's redaction be applied for, as it cannot tell
// its users apart; a member here is held to their own events.
func rooms_redactable(version gomatrixserverlib.IRoomVersion, state rooms_state, sender string, target gomatrixserverlib.PDU, kin bool) bool {
	if target != nil {
		if string(target.SenderID()) == sender {
			return true
		}
		if kin {
			mine, err := spec.NewUserID(sender, true)
			theirs, failure := spec.NewUserID(string(target.SenderID()), true)
			if err == nil && failure == nil && mine.Domain() == theirs.Domain() {
				return true
			}
		}
	}
	_, provider, err := rooms_provider(state, []gomatrixserverlib.StateKeyTuple{{EventType: spec.MRoomCreate, StateKey: ""}, {EventType: spec.MRoomPowerLevels, StateKey: ""}})
	if err != nil {
		return false
	}
	creator := ""
	if create, _ := provider.Create(); create != nil {
		if version.PrivilegedCreators() && slices.Contains(gomatrixserverlib.CreatorsFromCreateEvent(create), sender) {
			return true
		}
		creator = string(create.SenderID())
	}
	levels, err := gomatrixserverlib.NewPowerLevelContentFromAuthEvents(provider, creator)
	return err == nil && levels.UserLevel(spec.SenderID(sender)) >= levels.Redact
}

// === Receiving ===

// A rooms_outbox collects what the engine tells each account's apps, sent
// once the room is no longer held, since an app may answer by acting in the
// room. Apps are told before the function that acted returns: an app's
// action does not hold its database while it waits, and so a conversation a
// join makes is the app's before the join answers. The events taken are
// weighed against their members' push rules then too, which no one else in
// the room need wait for, and the syncs they concern woken after that.
type rooms_outbox struct {
	order   []string
	users   map[string]*User
	events  map[string][]map[string]any
	bridges []rooms_bridged
	weighed []rooms_weighing
	woken   []gomatrixserverlib.PDU
}

// A rooms_weighing is an event a room took, to be weighed for its members
// here (notifications_tell): the state after it, its members, and what is
// known of which domains are this server's.
type rooms_weighing struct {
	event   gomatrixserverlib.PDU
	state   rooms_state
	members map[string]string
	domains rooms_domains
}

// weigh queues an event to be weighed for its members here.
func (o *rooms_outbox) weigh(event gomatrixserverlib.PDU, state rooms_state, members map[string]string, domains rooms_domains) {
	o.weighed = append(o.weighed, rooms_weighing{event, state, members, domains})
}

// wake wakes the syncs an event taken into the timeline concerns once its
// notifications are kept, or at once where nothing is collected.
func (o *rooms_outbox) wake(event gomatrixserverlib.PDU) {
	if o == nil {
		rooms_wake(event)
		return
	}
	o.woken = append(o.woken, event)
}

// A rooms_bridged is what a bridged room's outside people did, for the user
// whose server relays it (bridge.go).
type rooms_bridged struct {
	user   *User
	room   string
	events []map[string]any
}

// bridge queues events of a bridged room for its relaying user.
func (o *rooms_outbox) bridge(user *User, room string, events ...map[string]any) {
	if len(events) == 0 {
		return
	}
	for i := range o.bridges {
		if o.bridges[i].room == room {
			o.bridges[i].events = append(o.bridges[i].events, events...)
			return
		}
	}
	o.bridges = append(o.bridges, rooms_bridged{user: user, room: room, events: events})
}

// rooms_inbound hands a hosted account's events to the chat service's app by
// linked/receive, an invitation from a friend's account here marked as one.
func rooms_inbound(user *User, account string, events []map[string]any) {
	invitations_mark(events, func() map[string]string { return friends_hosted(user, "matrix") })
	linked_inbound(user, account, "matrix", events)
}

func (o *rooms_outbox) add(user *User, account string, events ...map[string]any) {
	if len(events) == 0 {
		return
	}
	if o.users == nil {
		o.users = map[string]*User{}
		o.events = map[string][]map[string]any{}
	}
	if _, found := o.users[account]; !found {
		o.order = append(o.order, account)
		o.users[account] = user
	}
	o.events[account] = append(o.events[account], events...)
}

func (o *rooms_outbox) flush() {
	weighed, woken := o.weighed, o.woken
	o.weighed, o.woken = nil, nil
	for _, w := range weighed {
		notifications_tell(w.event, w.state, w.members, w.domains)
	}
	for _, event := range woken {
		rooms_wake(event)
	}
	for _, account := range o.order {
		rooms_inbound(o.users[account], account, o.events[account])
	}
	for _, b := range o.bridges {
		bridge_inbound(b.user, b.room, b.events)
	}
	o.order = nil
	o.users = nil
	o.events = nil
	o.bridges = nil
}

// rooms_identify is the id of an event another server sent, or empty where
// it cannot be read.
func rooms_identify(raw json.RawMessage) string {
	var head struct {
		Room string `json:"room_id"`
	}
	if json.Unmarshal(raw, &head) != nil {
		return ""
	}
	version := rooms_version(head.Room)
	if version == nil {
		return ""
	}
	event, err := version.NewEventFromUntrustedJSON(raw)
	if err != nil {
		return ""
	}
	return event.EventID()
}

// rooms_receive takes an event another server sent in a transaction, and
// answers its id and why it was refused. An event of a room this server is
// not in has no version to read it by, and is passed over.
func rooms_receive(ctx context.Context, origin spec.ServerName, raw json.RawMessage) (string, error) {
	var head struct {
		Room string `json:"room_id"`
	}
	if json.Unmarshal(raw, &head) != nil || head.Room == "" {
		return "", nil
	}
	if rooms_local(head.Room) == "" {
		if id, found, err := rooms_withdrawn(ctx, head.Room, raw); found {
			return id, err
		}
	}
	version := rooms_version(head.Room)
	if version == nil {
		return "", nil
	}
	event, err := version.NewEventFromUntrustedJSON(raw)
	if err != nil {
		return "", nil
	}
	if !rooms_acl_allows(head.Room, origin) {
		return event.EventID(), fmt.Errorf("the room's server access list denies %s", origin)
	}
	// One taken already is answered as it was taken: a rejected one is
	// rejected again, as rooms_accept answers it.
	if taken, rejected := rooms_standing(event.EventID()); taken {
		if rejected {
			return event.EventID(), rooms_rejection{fmt.Errorf("rejected when it was first sent")}
		}
		return event.EventID(), nil
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, federation_keyring(), federation_sender); err != nil {
		return event.EventID(), fmt.Errorf("signature: %w", err)
	}
	// A room no one here is joined to is held for an invitation of one of
	// this server's users still pending: their member event alone is taken,
	// so the invitation's withdrawal or a ban reaches them, and nothing more
	// of the room than that event needs.
	local, fill := rooms_local(head.Room), true
	if local == "" {
		if local = rooms_invited(head.Room, event); local == "" {
			return event.EventID(), fmt.Errorf("no one here is in the room")
		}
		fill = false
	}
	var out rooms_outbox
	err = rooms_take(ctx, local, origin, version, event, &out, fill, func(err error) error {
		// One of this server's accounts put out of the room may have been
		// its last here.
		if membership, _ := event.Membership(); err == nil && event.Type() == spec.MRoomMember && (membership == spec.Leave || membership == spec.Ban) && event.StateKey() != nil {
			if user, e := spec.NewUserID(*event.StateKey(), true); e == nil && federation_local(user.Domain()) {
				shown := clients_leaving(event, *event.StateKey())
				if rooms_forget(head.Room) {
					clients_pending(head.Room, *event.StateKey(), spec.Leave, "", shown)
				}
			}
		}
		return err
	})
	out.flush()
	return event.EventID(), err
}

// rooms_invited is the domain of a user of this server's that a member event
// of a room is for, where their invitation to the room is pending in its
// state here, else "".
func rooms_invited(room string, event gomatrixserverlib.PDU) spec.ServerName {
	if event.Type() != spec.MRoomMember || event.StateKey() == nil {
		return ""
	}
	user, err := spec.NewUserID(*event.StateKey(), true)
	if err != nil || !federation_local(user.Domain()) || rooms_membership(room, *event.StateKey()) != spec.Invite {
		return ""
	}
	return user.Domain()
}

// rooms_take takes an event another server sent into its room: what the room
// lacks to take it fetched from that server first, with the room not held,
// and then, with it held, the events fetched taken in order and the event
// after them, and then what the caller does with the outcome. A server
// answering slowly holds up only its own event, never the room's others.
//
// The events gathered after one fetched may rely on it, as an event they
// follow or one of their auth events, which nothing fetched for them where it
// was to be taken first. Where one fails to be taken, each after it that
// then lacks what it would have given is gathered for again on its own, with
// the room not held, and taken again.
func rooms_take(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU, out *rooms_outbox, fill bool, then func(error) error) error {
	earlier, err := rooms_gather(ctx, local, origin, version, event, fill)
	room := event.RoomID().String()
	failed := false
	again := map[string]bool{}
	lacks := func(e gomatrixserverlib.PDU, failure error) bool {
		lacking := rooms_lacking{}
		return failed && !again[e.EventID()] && errors.As(failure, &lacking)
	}
	for {
		var retry gomatrixserverlib.PDU
		var result error
		rooms_hold(room, func() {
			for len(earlier) > 0 {
				e := earlier[0]
				failure := rooms_accept(version, e, out)
				if lacks(e, failure) {
					retry = e
					return
				}
				earlier = earlier[1:]
				if failure != nil {
					debug("Matrix room %s: missing event %s: %v", room, e.EventID(), failure)
					rejection := rooms_rejection{}
					failed = failed || !errors.As(failure, &rejection)
				}
			}
			result = err
			if result == nil {
				result = rooms_accept(version, event, out)
				if lacks(event, result) {
					retry = event
					return
				}
			}
			if then != nil {
				result = then(result)
			}
		})
		if retry == nil {
			return result
		}
		again[retry.EventID()] = true
		// What the room has taken is told now, not after the fetches for
		// the event gathered for again.
		if out != nil {
			out.flush()
		}
		// An event sent, where it was gathered for, follows only from what
		// its server divulged (rooms_gather): its prev events are not filled
		// from state its server would choose, and only its auth chain is
		// asked for.
		var failure error
		if retry == event && fill {
			_, failure = rooms_auth(ctx, local, origin, version, event)
		} else {
			_, failure = rooms_gather(ctx, local, origin, version, retry, false)
		}
		if failure != nil {
			debug("Matrix room %s: missing event %s: %v", room, retry.EventID(), failure)
			if retry == event {
				err = failure
			}
		}
	}
}

// rooms_withdrawn takes a leave or ban another server sent for one of this
// server's users it invited to a room no one here is in: the invitation is
// withdrawn, and where no other sender's invitation to the room stands, the
// room left in the user's syncs. Only the user who invited them may withdraw
// an invitation, as nothing here can check the room's state. It answers the
// event's id, whether it was one, and why it was refused.
func rooms_withdrawn(ctx context.Context, room string, raw json.RawMessage) (string, bool, error) {
	var head struct {
		Type string  `json:"type"`
		Key  *string `json:"state_key"`
	}
	if json.Unmarshal(raw, &head) != nil || head.Type != spec.MRoomMember || head.Key == nil {
		return "", false, nil
	}
	user := *head.Key
	// Each invitation is read by its own version, and withdrawn by its own
	// sender alone; another sender's stands.
	rows, _ := networks_database().rows("select version, sender from invites where room=? and user=?", room, user)
	var event gomatrixserverlib.PDU
	var row map[string]any
	for _, invitation := range rows {
		version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(row_string(invitation, "version")))
		if err != nil {
			continue
		}
		read, err := version.NewEventFromUntrustedJSON(raw)
		if err != nil {
			continue
		}
		if membership, _ := read.Membership(); membership != spec.Leave && membership != spec.Ban {
			continue
		}
		if event == nil {
			event = read
		}
		if string(read.SenderID()) == row_string(invitation, "sender") {
			event, row = read, invitation
			break
		}
	}
	if event == nil {
		return "", false, nil
	}
	if row == nil {
		return event.EventID(), true, fmt.Errorf("only the user who invited them may withdraw an invitation")
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, federation_keyring(), federation_sender); err != nil {
		return event.EventID(), true, fmt.Errorf("signature: %w", err)
	}
	networks_database().exec("delete from invites where room=? and user=? and sender=?", room, user, row_string(row, "sender"))
	// The user is invited still by another's invitation, which stands.
	if others, _ := networks_database().exists("select 1 from invites where room=? and user=?", room, user); others {
		return event.EventID(), true, nil
	}
	rooms_invite_gone(room, user, string(event.SenderID()), clients_leaving(event, user))
	return event.EventID(), true, nil
}

// rooms_auth_ids are the events an event is authorised by: its auth events,
// and from version 12, where a room's id is its create event's, that event,
// which is no longer named among them.
func rooms_auth_ids(version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU) []string {
	ids := event.AuthEventIDs()
	if version.DomainlessRoomIDs() && !(event.Type() == spec.MRoomCreate && event.StateKeyEquals("")) {
		create := "$" + strings.TrimPrefix(event.RoomID().String(), "!")
		if !slices.Contains(ids, create) {
			ids = append(slices.Clone(ids), create)
		}
	}
	return ids
}

// rooms_auth makes sure an event's auth events are stored, fetching its auth
// chain from the server it came from where they are not, and answers them.
func rooms_auth(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU) ([]gomatrixserverlib.PDU, error) {
	if auth, err := rooms_auth_held(version, event); err == nil || origin == "" || federation_local(origin) {
		return auth, err
	}
	chain, err := federation_client().GetEventAuth(ctx, local, origin, version.Version(), event.RoomID().String(), event.EventID())
	if err != nil {
		return nil, fmt.Errorf("auth events: %w", err)
	}
	rooms_outliers(ctx, version, chain.AuthEvents.UntrustedEvents(version.Version()))
	return rooms_auth_held(version, event)
}

// rooms_auth_held is an event's auth events as the store has them, or why
// they cannot be had.
func rooms_auth_held(version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU) ([]gomatrixserverlib.PDU, error) {
	ids := rooms_auth_ids(version, event)
	have := rooms_events(ids)
	if len(have) < len(ids) {
		return nil, fmt.Errorf("auth events missing")
	}
	out := make([]gomatrixserverlib.PDU, 0, len(ids))
	for _, id := range ids {
		out = append(out, have[id])
	}
	return out, nil
}

// rooms_outliers stores events fetched to check others by: each with good
// signatures, in auth order, rejected where its own auth events do not allow
// it. One whose auth events are not all held, which the answering server
// chose to leave out, is not judged, and so not stored: rejecting it would
// let any server have a room's own state rejected with every event citing
// it. An outlier stored rejected is judged again as it comes, as one may
// have been rejected for want of an auth event before that was so.
func rooms_outliers(ctx context.Context, version gomatrixserverlib.IRoomVersion, events []gomatrixserverlib.PDU) map[string]bool {
	failures := gomatrixserverlib.VerifyAllEventSignatures(ctx, events, federation_keyring(), federation_sender)
	good := make([]gomatrixserverlib.PDU, 0, len(events))
	for i, event := range events {
		if failures[i] == nil && event.Version() == version.Version() {
			good = append(good, event)
		}
	}
	kept := map[string]bool{}
	// From version 12 the order ranks each sender by the room's create event,
	// which a chain may leave out, as no event's JSON names it: the one held
	// is added, and without one nothing could be checked.
	creation := func(event gomatrixserverlib.PDU) bool {
		return event.Type() == spec.MRoomCreate && event.StateKeyEquals("")
	}
	if len(good) > 0 && version.PrivilegedCreators() && !slices.ContainsFunc(good, creation) {
		state, _ := rooms_current(good[0].RoomID().String())
		create := rooms_event(state[rooms_key(spec.MRoomCreate, "")])
		if create == nil {
			return kept
		}
		good = append(good, create)
	}
	for _, event := range gomatrixserverlib.ReverseTopologicalOrdering(good, gomatrixserverlib.TopologicalOrderByAuthEvents) {
		held, _ := networks_database().row("select outlier, rejected from events where id=?", event.EventID())
		stored := held != nil
		if stored && (row_int(held, "outlier") == 0 || row_int(held, "rejected") == 0) {
			kept[event.EventID()] = row_int(held, "rejected") == 0
			continue
		}
		ids := rooms_auth_ids(version, event)
		auth := rooms_events(ids)
		if len(auth) < len(ids) {
			if stored {
				kept[event.EventID()] = false
			}
			continue
		}
		list := make([]gomatrixserverlib.PDU, 0, len(ids))
		for _, id := range ids {
			list = append(list, auth[id])
		}
		rejected := rooms_authorised(event, list) != nil
		if stored {
			if !rejected {
				networks_database().exec("update events set rejected=0 where id=? and outlier=1 and rejected=1", event.EventID())
			}
		} else {
			rooms_keep(event, 0, rejected, true, nil)
		}
		kept[event.EventID()] = !rejected
	}
	return kept
}

// A rooms_rejection is why an event was taken and kept as rejected, which
// the server that sent it is answered as handled, as Synapse answers it.
type rooms_rejection struct {
	error
}

// A rooms_lacking is why an event could not be taken from what the store
// holds: an event it follows, or one of its auth events, is not held.
type rooms_lacking struct {
	error
}

// rooms_gather fetches from the server an event came from what its room needs
// to take it, as Synapse takes one, with the room not held: the events it
// follows, those missing asked for where fill is set, and where they cannot
// all be had, the state at each one still missing, which brings in auth
// events it names that were not held; and its auth chain where its auth
// events are neither held nor gathered before it. Each event fetched to be
// taken before it is gathered for in turn. What is fetched is stored outside the timeline, which needs
// no hold. It answers the events to take before it, oldest first, and why it
// cannot be taken, where it cannot.
func rooms_gather(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU, fill bool) ([]gomatrixserverlib.PDU, error) {
	if taken, _ := rooms_standing(event.EventID()); taken {
		return nil, nil
	}
	room := event.RoomID().String()
	remote := origin != "" && !federation_local(origin)
	// The events fetched to be taken before it are points to follow from as
	// much as those the room holds.
	coming := map[string]bool{}
	missing := func(e gomatrixserverlib.PDU) []string {
		var list []string
		for _, prev := range e.PrevEventIDs() {
			if !coming[prev] && !rooms_point(prev) {
				list = append(list, prev)
			}
		}
		return list
	}
	// So are they an event's auth events: each is taken before the events
	// gathered after it, so a run of them each authorised by the one before
	// (a member renaming themselves) needs no auth chain asked for.
	authorised := func(e gomatrixserverlib.PDU) error {
		ids := rooms_auth_ids(version, e)
		held := rooms_events(ids)
		for _, id := range ids {
			if held[id] == nil && !coming[id] {
				_, err := rooms_auth(ctx, local, origin, version, e)
				return err
			}
		}
		return nil
	}
	var earlier []gomatrixserverlib.PDU
	if len(missing(event)) > 0 && fill && remote {
	fetched:
		for _, e := range rooms_fill(ctx, local, origin, version, event) {
			if taken, _ := rooms_standing(e.EventID()); taken {
				continue
			}
			for _, prev := range missing(e) {
				if err := rooms_gap(ctx, local, origin, version, room, prev); err != nil {
					debug("Matrix room %s: missing event %s: prev event %s: %v", room, e.EventID(), prev, err)
					continue fetched
				}
			}
			if err := authorised(e); err != nil {
				debug("Matrix room %s: missing event %s: %v", room, e.EventID(), err)
				continue
			}
			earlier = append(earlier, e)
			coming[e.EventID()] = true
		}
		// One sent whose prev events its server will not give is refused,
		// as Synapse refuses it: the state it would follow from would be
		// its sender's to choose, and it could become the room's edge.
		if len(missing(event)) > 0 {
			return earlier, fmt.Errorf("Your server isn't divulging details about prev_events referenced in this event")
		}
	}
	for _, prev := range missing(event) {
		if !remote {
			return earlier, fmt.Errorf("prev event %s missing", prev)
		}
		if err := rooms_gap(ctx, local, origin, version, room, prev); err != nil {
			return earlier, fmt.Errorf("prev event %s: %w", prev, err)
		}
	}
	if err := authorised(event); err != nil {
		return earlier, err
	}
	return earlier, nil
}

// rooms_accept takes a checked event into a room's timeline, from what the
// store holds (rooms_gather fetched what it lacked): the state before it
// from its prev events; its auth checked against that state, softly for one
// held already as an outlier; and then, softly, against the room's current
// state, so an event the room has moved past is kept but not built on or
// shown. One the room took is answered as it was taken, a rejected one
// rejected again: a server whose event was refused gains nothing by sending
// it again. The room is held by the caller.
func rooms_accept(version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU, out *rooms_outbox) error {
	room := event.RoomID().String()
	if taken, rejected := rooms_standing(event.EventID()); taken {
		if rejected {
			return rooms_rejection{fmt.Errorf("rejected when it was first sent")}
		}
		return nil
	}
	for _, prev := range event.PrevEventIDs() {
		if !rooms_point(prev) {
			return rooms_lacking{fmt.Errorf("prev event %s missing", prev)}
		}
	}
	auth, err := rooms_auth_held(version, event)
	if err != nil {
		return rooms_lacking{err}
	}
	if err := rooms_authorised(event, auth); err != nil {
		// Kept with the state before it where it follows events, which are
		// all held: a rejected event leaves the state as it found it, and
		// the events after it follow from it.
		snapshot := int64(0)
		if len(event.PrevEventIDs()) > 0 {
			if _, id, e := rooms_before(version, event); e == nil {
				snapshot = id
			}
		}
		rooms_keep(event, snapshot, true, false, out)
		return rooms_rejection{fmt.Errorf("not allowed by its auth events: %w", err)}
	}

	before, snapshot, err := rooms_before(version, event)
	if err != nil {
		return err
	}
	current, _ := rooms_current(room)
	if err := rooms_allowed(event, before); err != nil {
		// One held already as an outlier its auth events allow is
		// soft-failed, not rejected, as other servers keep one: the state
		// before it may be a gap's, the word alone of the server whose event
		// follows it, and a rejection drawn from it would let any server
		// reject the room's own state, held as outliers since the join, and
		// with it every event that cites it.
		if rooms_outlier(event.EventID()) {
			rooms_shelve(event, snapshot, out)
			debug("Matrix room %s: event %s soft-failed: not allowed by the state before it: %v", room, event.EventID(), err)
			return nil
		}
		rooms_keep(event, snapshot, true, false, out)
		return rooms_rejection{fmt.Errorf("not allowed by the state before it: %w", err)}
	}
	if err := rooms_allowed(event, current); err != nil {
		rooms_shelve(event, snapshot, out)
		debug("Matrix room %s: event %s soft-failed: %v", room, event.EventID(), err)
		return nil
	}
	// What a person the owner blocks says is kept as one the room has moved
	// past is: not built on, and shown to no one here. Their state events
	// are taken, since the room's state is every server's.
	if event.StateKey() == nil && server_blocked(string(event.SenderID())) {
		rooms_shelve(event, snapshot, out)
		debug("Matrix room %s: event %s soft-failed: %s is blocked on this server", room, event.EventID(), event.SenderID())
		return nil
	}
	// One held redacted, by a redaction the room took before it held the
	// event or applied while it was an outlier, is taken as redacted, and a
	// message so is told to no one.
	if rooms_keep(event, snapshot, false, false, out) {
		if stored := rooms_event(event.EventID()); stored != nil {
			event = stored
		}
	}
	defer out.wake(event)
	rooms_advance(event)
	if err := rooms_settle(version, room); err != nil {
		return err
	}
	keyring_membership(event)
	// A redaction is told only where it was applied: from version 3 the room
	// takes every one, and one naming an event not held, or whose sender may
	// not redact it, is no one's to act on (rooms_redact_late tells one
	// applied once its event comes).
	told := !event.Redacted() || event.StateKey() != nil
	if event.Type() == spec.MRoomRedaction {
		if applied := rooms_redact(version, event, before); event.StateKey() == nil {
			told = applied
		}
	}
	if told {
		rooms_tell(event, out)
	}
	return nil
}

// rooms_before is the state before an event, resolved from the states after
// the events it follows that are held, and the id of its snapshot: a prev
// event's or the room's where it is the same.
func rooms_before(version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU) (rooms_state, int64, error) {
	room := event.RoomID().String()
	var sets []rooms_state
	var candidates []int64
	for _, prev := range event.PrevEventIDs() {
		if after, ok := rooms_after(prev); ok {
			sets = append(sets, after)
		}
		if row, _ := networks_database().row("select before from events where id=?", prev); row != nil {
			candidates = append(candidates, row_int(row, "before"))
		}
	}
	before, err := rooms_resolve(version, sets)
	if err != nil {
		return nil, 0, err
	}
	return before, rooms_snapshot_of(room, before, append(candidates, rooms_current_id(room))...), nil
}

// rooms_fill_limit is the most events rooms_fill asks a server for, and
// takes from its answer.
const rooms_fill_limit = 20

// rooms_fill asks the server an event came from for the events between the
// room's edge and it, and answers those with good signatures, oldest first.
// An answer holding more than were asked for is read only for its last
// rooms_fill_limit, the nearest the event as a server keeping to the limit
// answers them, so that a server cannot have each of thousands checked and
// its gaps filled.
func rooms_fill(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU) []gomatrixserverlib.PDU {
	room := event.RoomID().String()
	edge, _ := rooms_edge(version, room)
	answer, err := federation_client().LookupMissingEvents(ctx, local, origin, room, fclient.MissingEvents{Limit: rooms_fill_limit, EarliestEvents: edge, LatestEvents: []string{event.EventID()}}, version.Version())
	if err != nil {
		debug("Matrix room %s: missing events from %s: %v", room, origin, err)
		return nil
	}
	if len(answer.Events) > rooms_fill_limit {
		answer.Events = answer.Events[len(answer.Events)-rooms_fill_limit:]
	}
	events := answer.Events.UntrustedEvents(version.Version())
	failures := gomatrixserverlib.VerifyAllEventSignatures(ctx, events, federation_keyring(), federation_sender)
	var good []gomatrixserverlib.PDU
	for i, e := range events {
		if failures[i] == nil && e.RoomID().String() == room && e.EventID() != event.EventID() {
			good = append(good, e)
		}
	}
	return gomatrixserverlib.ReverseTopologicalOrdering(good, gomatrixserverlib.TopologicalOrderByPrevEvents)
}

// rooms_state_at is the state before an event as another server has it, as
// Synapse asks for it: its events' ids, then those not held one by one, or
// the whole state where more than a tenth are missing. What is fetched is
// stored, each checked by its own auth events, and the state is made of
// those that pass, which must hold the room's create event.
func rooms_state_at(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, room string, id string) (rooms_state, error) {
	client := federation_client()
	ids, err := client.LookupStateIDs(ctx, local, origin, room, id)
	if err != nil {
		return nil, err
	}
	wanted := slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(ids.StateEventIDs), ids.AuthEventIDs...))))
	held := rooms_events(wanted)
	var missing []string
	for _, want := range wanted {
		if held[want] == nil {
			missing = append(missing, want)
		}
	}
	var events []gomatrixserverlib.PDU
	if len(missing)*10 >= len(wanted) {
		answer, err := client.LookupState(ctx, local, origin, room, id, version.Version())
		if err != nil {
			return nil, err
		}
		events = append(answer.AuthEvents.UntrustedEvents(version.Version()), answer.StateEvents.UntrustedEvents(version.Version())...)
	} else {
		for _, want := range missing {
			transaction, err := client.GetEvent(ctx, local, origin, want)
			if err != nil || len(transaction.PDUs) == 0 {
				continue
			}
			if e, err := version.NewEventFromUntrustedJSON(transaction.PDUs[0]); err == nil && e.EventID() == want {
				events = append(events, e)
			}
		}
	}
	rooms_outliers(ctx, version, events)
	state := rooms_state{}
	for _, e := range rooms_events(ids.StateEventIDs) {
		if !rooms_rejected(e.EventID()) && e.StateKey() != nil && e.RoomID().String() == room {
			state[rooms_key(e.Type(), *e.StateKey())] = e.EventID()
		}
	}
	if _, found := state[rooms_key(spec.MRoomCreate, "")]; !found {
		return nil, fmt.Errorf("the state has no create event")
	}
	return state, nil
}

// rooms_gap makes a prev event no one could send a point to follow from: the
// state at it asked for, and it stored outside the timeline with that state.
func rooms_gap(ctx context.Context, local spec.ServerName, origin spec.ServerName, version gomatrixserverlib.IRoomVersion, room string, previous string) error {
	state, err := rooms_state_at(ctx, local, origin, version, room, previous)
	if err != nil {
		return err
	}
	client := federation_client()
	transaction, err := client.GetEvent(ctx, local, origin, previous)
	if err != nil || len(transaction.PDUs) == 0 {
		return fmt.Errorf("cannot fetch it: %v", err)
	}
	event, err := version.NewEventFromUntrustedJSON(transaction.PDUs[0])
	if err != nil || event.EventID() != previous || event.RoomID().String() != room {
		return fmt.Errorf("not the event asked for")
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, federation_keyring(), federation_sender); err != nil {
		return err
	}
	auth, err := rooms_auth(ctx, local, origin, version, event)
	if err != nil {
		return err
	}
	// Judged by its auth events alone, as other servers judge a prev event
	// they fetch: the state at it is the origin's word alone, and a
	// rejection drawn from it would let any server reject an event of the
	// room's, and with it every event that cites it. Kept outside the
	// timeline, as a soft-failed event is, it is all a state not allowing it
	// could make of it.
	rejected := rooms_authorised(event, auth) != nil
	// Kept with the room held, as every event the room takes is, so that it
	// is not stored as a point while the room takes it into its timeline;
	// one the room made a point of while its state was asked for keeps the
	// state it has, and none is kept for nothing. One the room took with no
	// state, rejected for want of it, takes this state, as at any gap; so
	// does one held already as an outlier, which keeps the verdict it has,
	// the room's own state among them, held as outliers since the join.
	rooms_hold(room, func() {
		if rooms_point(previous) {
			return
		}
		snapshot := rooms_snapshot_save(room, state)
		rooms_keep(event, snapshot, rejected, true, nil)
		networks_database().exec("update events set before=?, replaces=? where id=? and before=0", snapshot, rooms_replaces(event, snapshot), previous)
	})
	return nil
}

// === Telling the apps ===

// rooms_direct says whether a room is a user's one-to-one conversation.
func rooms_direct(user string, room string) bool {
	db := clients_database(user)
	if db == nil {
		return false
	}
	defer db.close()
	found, _ := db.exists("select 1 from directs where user=? and room=?", user, room)
	return found
}

// rooms_direct_add marks a room as a user's one-to-one conversation with a
// person.
func rooms_direct_add(user string, room string, person string) {
	if db := clients_database(user); db != nil {
		db.exec("insert or ignore into directs (user, room, person) values (?, ?, ?)", user, room, person)
		db.close()
	}
}

// rooms_direct_remove takes away a room's mark as a user's one-to-one
// conversation.
func rooms_direct_remove(user string, room string) {
	if db := clients_database(user); db != nil {
		db.exec("delete from directs where user=? and room=?", user, room)
		db.close()
	}
}

// rooms_pending_forget forgets where a user stood with a room this server was
// not in, now it is: their invitation, knock or leave there.
func rooms_pending_forget(room string, user string) {
	if db := clients_database(user); db != nil {
		db.exec("delete from pending where room=? and user=?", room, user)
		db.close()
	}
}

// rooms_knock is a user's knock on a room this server is not in, through the
// server they knocked by, or nil.
func rooms_knock(room string, user string) map[string]any {
	db := clients_database(user)
	if db == nil {
		return nil
	}
	defer db.close()
	row, _ := db.row("select server from pending where room=? and user=? and kind='knock'", room, user)
	return row
}

// rooms_matrix_event is an event as the sync reader reads one.
func rooms_matrix_event(event gomatrixserverlib.PDU) matrix_event {
	var e matrix_event
	json.Unmarshal(event.JSON(), &e)
	e.ID = event.EventID()
	e.Redacts = event.Redacts()
	return e
}

// rooms_names is the name each member goes by in a state.
func rooms_names(room string, state rooms_state) map[string]string {
	names := map[string]string{}
	var ids []string
	for key, id := range state {
		if strings.HasPrefix(key, spec.MRoomMember+"\x00") {
			ids = append(ids, id)
		}
	}
	for _, event := range rooms_events(ids) {
		var content struct {
			Name string `json:"displayname"`
		}
		json.Unmarshal(event.Content(), &content)
		if content.Name != "" && event.StateKey() != nil {
			names[room+" "+*event.StateKey()] = content.Name
		}
	}
	return names
}

// rooms_summary is what chat is told of a room on joining it: its name, or
// the members an unnamed one is called after, how many are in it, and
// whether it is encrypted.
func rooms_summary(user string, room string, state rooms_state) map[string]any {
	direct := rooms_direct(user, room)
	information := map[string]any{"kind": "room", "conversation": room, "room": !direct, "direct": direct}
	if id := state[rooms_key("m.room.name", "")]; id != "" {
		if event := rooms_event(id); event != nil {
			var content struct {
				Name string `json:"name"`
			}
			json.Unmarshal(event.Content(), &content)
			if content.Name != "" {
				information["name"] = content.Name
			}
		}
	}
	if state[rooms_key("m.room.encryption", "")] != "" {
		information["encrypted"] = true
	}
	names := rooms_names(room, state)
	members := rooms_members(state)
	count := 0
	var heroes []string
	for member, membership := range members {
		if membership == spec.Join {
			count++
		}
		if member != user && (membership == spec.Join || membership == spec.Invite) {
			heroes = append(heroes, member)
		}
	}
	information["count"] = count
	sort.Strings(heroes)
	var list []any
	for _, hero := range heroes[:min(len(heroes), 5)] {
		list = append(list, map[string]any{"id": hero, "name": names[room+" "+hero]})
	}
	if len(list) > 0 {
		information["heroes"] = list
	}
	return information
}

// rooms_conversation is an event of a room as a user's conversation events.
func rooms_conversation(user string, event gomatrixserverlib.PDU, state rooms_state) []map[string]any {
	room := event.RoomID().String()
	e := rooms_matrix_event(event)
	if e.Key != nil {
		switch e.Type {
		case spec.MRoomMember:
			membership, _ := e.Content["membership"].(string)
			name, _ := e.Content["displayname"].(string)
			if *e.Key == user {
				switch membership {
				case spec.Join:
					return []map[string]any{rooms_summary(user, room, state)}
				case spec.Invite:
					direct, _ := e.Content["is_direct"].(bool)
					if direct {
						rooms_direct_add(user, room, e.Sender)
					}
					summary := rooms_summary(user, room, state)
					name, _ := summary["name"].(string)
					return []map[string]any{{"kind": "invite", "conversation": room, "from": e.Sender, "name": name, "direct": direct}}
				default:
					return []map[string]any{{"kind": "room", "conversation": room, "left": true}}
				}
			}
			return []map[string]any{{"kind": "member", "conversation": room, "id": *e.Key, "name": name, "left": membership != spec.Join && membership != spec.Invite}}
		case "m.room.name", "m.room.encryption":
			return []map[string]any{rooms_summary(user, room, state)}
		}
		return nil
	}
	// An event that is not state reads only its sender's name.
	names := map[string]string{}
	if name := rooms_name(state, e.Sender); name != "" {
		names[room+" "+e.Sender] = name
	}
	reader := &matrix_state{user: user, typing: map[string][]string{}, direct: map[string]bool{room: rooms_direct(user, room)}, names: names, download: content_address}
	if found, account := federation_user(user); found != nil {
		reader.decrypt = func(ctx context.Context, room string, e *matrix_event) *matrix_event {
			// An event that comes while the device cannot be opened waits
			// for it, read once it opens (encryption_closed).
			device, err := encryption_matrix_of(found, account)
			if err != nil {
				if device = encryption_closed(found, account, room, e); device == nil {
					return nil
				}
			}
			return device.decrypt(ctx, room, e)
		}
		reader.remember = func(event string, address string, file map[string]any) {
			if device, err := encryption_matrix_of(found, account); err == nil {
				device.remember(event, address, file)
			}
		}
		reader.verify = func(ctx context.Context, room string, e *matrix_event) {
			if device, err := encryption_matrix_of(found, account); err == nil {
				device.dispatch(ctx, room, e)
			}
		}
	}
	if message := reader.timeline(room, &e); message != nil {
		return []map[string]any{message}
	}
	return nil
}

// rooms_tell queues an event of a room for the apps of each account here in
// it, other than the one that sent it, and of an account it invites or
// removes.
func rooms_tell(event gomatrixserverlib.PDU, out *rooms_outbox) {
	after, ok := rooms_after(event.EventID())
	if !ok || out == nil {
		return
	}
	members := rooms_members(after)
	recipients := map[string]bool{}
	for member, membership := range members {
		if membership == spec.Join {
			recipients[member] = true
		}
	}
	if event.Type() == spec.MRoomMember && event.StateKey() != nil {
		recipients[*event.StateKey()] = true
	}
	sender := string(event.SenderID())
	domains := rooms_domains{}
	for member := range recipients {
		if member == sender || !domains.local(member) {
			continue
		}
		user, account := federation_user(member)
		if user == nil {
			continue
		}
		out.add(user, account, rooms_conversation(member, event, after)...)
	}
	out.weigh(event, after, members, domains)
	if b := bridge_of(event.RoomID().String()); b != nil {
		if user := user_by_uid(b.user); user != nil {
			out.bridge(user, b.room, bridge_events(b, event, after)...)
		}
	}
}

// === Building ===

// rooms_build makes an event of a room as one of this server's users, on the
// room's current state, and checks the state allows it.
func rooms_build(version gomatrixserverlib.IRoomVersion, room string, sender string, kind string, key *string, content any) (gomatrixserverlib.PDU, error) {
	user, err := spec.NewUserID(sender, true)
	if err != nil {
		return nil, err
	}
	id := federation_identity_of(user.Domain())
	if id == nil {
		return nil, fmt.Errorf("%s is not a Matrix domain here", user.Domain())
	}
	// A join of someone already joined names no one as letting them in, which
	// is for joining only: other servers drop a join naming a user whose
	// server did not sign it.
	if values, ok := content.(map[string]any); ok && kind == spec.MRoomMember && key != nil && values["membership"] == spec.Join && values["join_authorised_via_users_server"] != nil && rooms_membership(room, *key) == spec.Join {
		values = maps.Clone(values)
		delete(values, "join_authorised_via_users_server")
		content = values
	}
	proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: kind, StateKey: key}
	if err := proto.SetContent(content); err != nil {
		return nil, err
	}
	// A redaction names its event in its content from version 11, and beside
	// it before. One the room would not apply is refused here, so whoever
	// asked is told: a member here redacts their own events, or any with the
	// room's redact power.
	if kind == spec.MRoomRedaction {
		target, _ := content.(map[string]any)["redacts"].(string)
		event := rooms_event(target)
		if event != nil && event.RoomID().String() != room {
			event = nil
		}
		if !rooms_redactable(version, rooms_current_view(room), sender, event, false) {
			return nil, fmt.Errorf("You don't have permission to redact the event")
		}
		if slices.Contains([]gomatrixserverlib.RoomVersion{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"}, version.Version()) {
			proto.Redacts = target
			proto.SetContent(map[string]any{})
		}
	}
	if kind == spec.MRoomCreate && version.DomainlessRoomIDs() {
		proto.RoomID = ""
	}
	prevs, depth := rooms_edge(version, room)
	if prevs == nil {
		prevs = []string{}
	}
	proto.PrevEvents = prevs
	proto.Depth = depth
	return rooms_finish(version, room, &proto, id)
}

// rooms_finish gives an event its auth events from the room's current state,
// builds it signed as a domain, and checks the state allows it.
func rooms_finish(version gomatrixserverlib.IRoomVersion, room string, proto *gomatrixserverlib.ProtoEvent, id *federation_identity) (gomatrixserverlib.PDU, error) {
	needed, err := gomatrixserverlib.StateNeededForProtoEvent(proto)
	if err != nil {
		return nil, err
	}
	current, _ := rooms_current(room)
	_, provider, err := rooms_provider(current, needed.Tuples())
	if err != nil {
		return nil, err
	}
	builder := version.NewEventBuilderFromProtoEvent(proto)
	if err := builder.AddAuthEvents(provider); err != nil {
		return nil, err
	}
	proto.AuthEvents = builder.AuthEvents
	event, err := builder.Build(time.Now(), id.domain, id.key, id.private)
	if err != nil {
		return nil, err
	}
	if err := gomatrixserverlib.Allowed(event, provider, federation_sender); err != nil {
		return nil, err
	}
	return event, nil
}

// rooms_commit takes an event this server built into its room, tells the
// other accounts here, and sends it to every other server in the room before
// and after it. The room is held by the caller.
func rooms_commit(version gomatrixserverlib.IRoomVersion, event gomatrixserverlib.PDU, out *rooms_outbox) error {
	room := event.RoomID().String()
	before, snapshot := rooms_current(room)
	if snapshot == 0 {
		snapshot = rooms_snapshot_save(room, before)
	}
	rooms_keep(event, snapshot, false, false, out)
	defer out.wake(event)
	rooms_advance(event)
	if err := rooms_settle(version, room); err != nil {
		return err
	}
	keyring_membership(event)
	// A redaction is told only where it was applied, as rooms_accept tells
	// one: one naming an event not held is told once the event comes.
	told := true
	if event.Type() == spec.MRoomRedaction {
		if applied := rooms_redact(version, event, before); event.StateKey() == nil {
			told = applied
		}
	}
	after, _ := rooms_current(room)
	if told {
		rooms_tell(event, out)
	}
	servers := rooms_servers(before, after)
	// An invitation withdrawn or a knock refused goes to its user's server
	// too, which has no one joined to hear of it otherwise.
	if membership, _ := event.Membership(); event.Type() == spec.MRoomMember && (membership == spec.Leave || membership == spec.Ban) && event.StateKey() != nil {
		if previous := rooms_members(before)[*event.StateKey()]; previous == spec.Invite || previous == spec.Knock {
			if target, err := spec.NewUserID(*event.StateKey(), true); err == nil && !federation_local(target.Domain()) && !slices.Contains(servers, string(target.Domain())) {
				servers = append(servers, string(target.Domain()))
			}
		}
	}
	federation_send(servers, event)
	return nil
}

// rooms_send builds and commits an event as a user.
func rooms_send(ctx context.Context, room string, sender string, kind string, key *string, content any) (gomatrixserverlib.PDU, error) {
	version := rooms_version(room)
	if version == nil {
		return nil, fmt.Errorf("not in the room")
	}
	var out rooms_outbox
	var event gomatrixserverlib.PDU
	var err error
	rooms_hold(room, func() {
		event, err = rooms_build(version, room, sender, kind, key, content)
		if err == nil {
			err = rooms_commit(version, event, &out)
		}
	})
	out.flush()
	return event, err
}

// rooms_send_redaction redacts an event of a room as a user.
func rooms_send_redaction(ctx context.Context, room string, sender string, target string) (gomatrixserverlib.PDU, error) {
	return rooms_send(ctx, room, sender, spec.MRoomRedaction, nil, map[string]any{"redacts": target})
}

// rooms_membership is a user's membership of a room as its current state
// has it, or "".
func rooms_membership(room string, user string) string {
	id := rooms_current_view(room)[rooms_key(spec.MRoomMember, user)]
	if id == "" {
		return ""
	}
	row, _ := networks_database().row("select membership from events where id=?", id)
	return row_string(row, "membership")
}

// rooms_display is the name a hosted account goes by: its label, else its
// user's.
func rooms_display(user *User, account string) string {
	if row := account_hosted_get(user, account); row != nil {
		if label := row_string(row, "label"); label != "" {
			return label
		}
	}
	if identity := user.identity(); identity != nil {
		return identity.Name
	}
	return ""
}

// rooms_profile_local is the name and picture someone on this server goes
// by on Matrix, a hosted account or a member's stand-in, and whether anyone
// is at the address: one place for member events, the client interface's
// profile and other servers' profile queries, so they cannot differ.
func rooms_profile_local(address string) (string, string, bool) {
	if user, account := federation_user(address); user != nil {
		return rooms_display(user, account), clients_avatar(user, account), true
	}
	if standin := bridge_standin_of(address); standin != nil {
		return row_string(standin, "name"), row_string(standin, "avatar"), true
	}
	return "", "", false
}

// rooms_member_content is a user's member event content: the membership and
// the name they go by.
func rooms_member_content(address string, membership string) map[string]any {
	content := map[string]any{"membership": membership}
	name, avatar, _ := rooms_profile_local(address)
	if name != "" {
		content["displayname"] = name
	}
	if avatar != "" {
		content["avatar_url"] = avatar
	}
	return content
}

// rooms_shown is the part of a room's state an invitation or a knock carries,
// so the invited can tell what room it is.
func rooms_shown(room string, inviter string) []gomatrixserverlib.PDU {
	state, _ := rooms_current(room)
	var ids []string
	for _, key := range []string{rooms_key(spec.MRoomCreate, ""), rooms_key(spec.MRoomJoinRules, ""), rooms_key("m.room.name", ""), rooms_key("m.room.avatar", ""), rooms_key("m.room.canonical_alias", ""), rooms_key("m.room.encryption", ""), rooms_key(spec.MRoomMember, inviter)} {
		if id := state[key]; id != "" {
			ids = append(ids, id)
		}
	}
	loaded := rooms_events(ids)
	var out []gomatrixserverlib.PDU
	for _, id := range ids {
		if event := loaded[id]; event != nil {
			out = append(out, event)
		}
	}
	return out
}

// rooms_stripped is that state as clients are shown it.
func rooms_stripped(room string, inviter string) []gomatrixserverlib.InviteStrippedState {
	var out []gomatrixserverlib.InviteStrippedState
	for _, event := range rooms_shown(room, inviter) {
		out = append(out, gomatrixserverlib.NewInviteStrippedState(event))
	}
	return out
}

// rooms_pdus is that state as other servers are sent it: whole events, as
// the specification has it from v1.18 (MSC4311) and Synapse sends it.
func rooms_pdus(room string, inviter string) []json.RawMessage {
	return rooms_raw(rooms_shown(room, inviter))
}

// === What the user does ===

// rooms_create makes a room as a user with people invited: a one-to-one
// conversation, marked so, or a named group. Each person's server must know
// them.
func rooms_create(ctx context.Context, creator string, people []string, name string, direct bool) (string, error) {
	version, err := gomatrixserverlib.GetRoomVersion(rooms_version_default)
	if err != nil {
		return "", err
	}
	user, err := spec.NewUserID(creator, true)
	if err != nil {
		return "", err
	}
	room := ""
	if !version.DomainlessRoomIDs() {
		room = "!" + strings.ReplaceAll(uid(), "-", "") + ":" + string(user.Domain())
	}
	empty := ""
	create := map[string]any{"room_version": string(version.Version())}
	if version.CreatorInCreateEvent() {
		create["creator"] = creator
	}
	var out rooms_outbox
	defer out.flush()
	// The create event comes first: a room without domains takes its id from
	// it.
	if room != "" {
		networks_database().exec("insert into rooms (id, version, state, created) values (?, ?, 0, ?)", room, string(version.Version()), now())
	}
	event, err := rooms_build(version, room, creator, spec.MRoomCreate, &empty, create)
	if err != nil {
		return "", err
	}
	if room == "" {
		room = "!" + strings.TrimPrefix(event.EventID(), "$")
		networks_database().exec("insert into rooms (id, version, state, created) values (?, ?, 0, ?)", room, string(version.Version()), now())
	}
	// Held while it is made, and let go before anyone is invited: an
	// invitation holds the room only to build and take its event.
	unlock := sync.OnceFunc(rooms_lock(room))
	defer unlock()
	if err := rooms_commit(version, event, &out); err != nil {
		return "", err
	}
	// From version 12 the creator outranks everyone and is not listed.
	users := map[string]any{}
	if !version.PrivilegedCreators() {
		users[creator] = 100
	}
	if direct {
		users[people[0]] = 100
	}
	powers := map[string]any{
		"users": users, "users_default": 0, "events_default": 0, "state_default": 50,
		"ban": 50, "kick": 50, "redact": 50, "invite": 0,
		"events": map[string]any{"m.room.name": 50, "m.room.power_levels": 100, "m.room.history_visibility": 100, "m.room.encryption": 100, "m.room.tombstone": 100},
	}
	steps := []struct {
		kind    string
		key     string
		content any
	}{
		{spec.MRoomMember, creator, rooms_member_content(creator, spec.Join)},
		{spec.MRoomPowerLevels, "", powers},
		{spec.MRoomJoinRules, "", map[string]any{"join_rule": spec.Invite}},
		{spec.MRoomHistoryVisibility, "", map[string]any{"history_visibility": "shared"}},
		{"m.room.guest_access", "", map[string]any{"guest_access": "forbidden"}},
	}
	if !direct && name != "" {
		steps = append(steps, struct {
			kind    string
			key     string
			content any
		}{"m.room.name", "", map[string]any{"name": name}})
	}
	for _, step := range steps {
		key := step.key
		event, err := rooms_build(version, room, creator, step.kind, &key, step.content)
		if err != nil {
			return "", err
		}
		if err := rooms_commit(version, event, &out); err != nil {
			return "", err
		}
	}
	if direct {
		rooms_direct_add(creator, room, people[0])
	}
	unlock()
	for _, person := range people {
		if err := rooms_invite(ctx, version, room, creator, person, direct, &out); err != nil {
			return room, err
		}
	}
	return room, nil
}

// rooms_invite invites a person to a room, which the caller does not hold: a
// person here by the room's own event, one elsewhere through their server,
// which countersigns the invitation before the room takes it. The room is
// held to build the invitation and to take it, and not while the invitee's
// server is asked, which may be slow or never answer: the room takes the
// countersigned event as it takes one from another server, against the
// state before it, softly against the state it has come to since.
func rooms_invite(ctx context.Context, version gomatrixserverlib.IRoomVersion, room string, inviter string, person string, direct bool, out *rooms_outbox) error {
	invitee, err := spec.NewUserID(person, true)
	if err != nil {
		return fmt.Errorf("invalid address")
	}
	content := map[string]any{"membership": spec.Invite}
	if direct {
		content["is_direct"] = true
	}
	here := federation_local(invitee.Domain())
	var event gomatrixserverlib.PDU
	var shown []json.RawMessage
	rooms_hold(room, func() {
		if event, err = rooms_build(version, room, inviter, spec.MRoomMember, &person, content); err != nil {
			return
		}
		if here {
			err = rooms_commit(version, event, out)
			return
		}
		shown = rooms_pdus(room, inviter)
	})
	if err != nil || here {
		return err
	}
	var answer struct {
		Event json.RawMessage `json:"event"`
	}
	request := map[string]any{"event": json.RawMessage(event.JSON()), "room_version": string(version.Version()), "invite_room_state": shown}
	if err := federation_ask(ctx, inviter, "PUT", string(invitee.Domain()), "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(event.EventID()), request, &answer); err != nil {
		return fmt.Errorf("invitation refused: %w", err)
	}
	signed, err := version.NewEventFromUntrustedJSON(answer.Event)
	if err != nil || signed.EventID() != event.EventID() {
		return fmt.Errorf("the invitation came back changed")
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, signed, federation_keyring(), federation_sender); err != nil {
		return fmt.Errorf("the invitation came back unsigned: %w", err)
	}
	rooms_hold(room, func() {
		err = rooms_accept(version, signed, out)
		if err == nil && !rooms_current_member(room, person, signed.EventID()) {
			err = fmt.Errorf("the room has moved past the invitation")
		}
		if err == nil {
			federation_send(rooms_servers(rooms_current_view(room)), signed)
		}
	})
	return err
}

// rooms_joiner adapts the federation client to what the library's join asks
// of one.
type rooms_joiner struct {
	client fclient.FederationClient
}

// MakeJoin asks for a join's template offering the room versions the engine
// implements, not the library's every one, and refuses an answer in another:
// a room of the library's experimental versions would be joined as one it is
// not. A server naming none means version 1 or 2, as the library reads it.
// For a room held here, an answer in a version other than the one held is
// refused too, as a leave's and a knock's are (rooms_pin): every event the
// room holds is read by its version.
func (j rooms_joiner) MakeJoin(ctx context.Context, origin spec.ServerName, s spec.ServerName, room string, user string) (gomatrixserverlib.MakeJoinResponse, error) {
	var versions []string
	for _, version := range rooms_supported() {
		versions = append(versions, string(version))
	}
	var answer fclient.RespMakeJoin
	path := "/_matrix/federation/v1/make_join/" + url.PathEscape(room) + "/" + url.PathEscape(user) + "?" + url.Values{"ver": versions}.Encode()
	if err := federation_get(ctx, origin, string(s), path, &answer); err != nil {
		return nil, err
	}
	if answer.RoomVersion != "" && !rooms_supports(answer.RoomVersion) {
		return nil, spec.UnsupportedRoomVersion(fmt.Sprintf("Room version %q is not one this server implements", answer.RoomVersion))
	}
	if held := rooms_version(room); held != nil && held.Version() != rooms_answered(&answer) {
		return nil, spec.IncompatibleRoomVersion(string(held.Version()))
	}
	return &answer, nil
}

// rooms_answered is the version a join's template is of: the one it names,
// or where it names none, the one the library joins it as - version 1 for a
// template whose auth events are references, else version 4.
func rooms_answered(answer *fclient.RespMakeJoin) gomatrixserverlib.RoomVersion {
	if answer.RoomVersion != "" {
		return answer.RoomVersion
	}
	if events, ok := answer.JoinEvent.AuthEvents.([]any); ok && len(events) > 0 {
		if _, named := events[0].(string); named {
			return gomatrixserverlib.RoomVersionV4
		}
	}
	return gomatrixserverlib.RoomVersionV1
}

func (j rooms_joiner) SendJoin(ctx context.Context, origin spec.ServerName, s spec.ServerName, event gomatrixserverlib.PDU) (gomatrixserverlib.SendJoinResponse, error) {
	answer, err := j.client.SendJoin(ctx, origin, s, event)
	return &answer, err
}

// rooms_join joins a user to a room by its id or an alias, answering its id:
// by the room's own event where someone here is in it, else through a server
// in it - the alias's, those the client names, the room id's, those the
// invitations came from (rooms_through).
func rooms_join(ctx context.Context, user string, address string, via ...spec.ServerName) (string, error) {
	joining, err := spec.NewUserID(user, true)
	if err != nil {
		return "", err
	}
	local := joining.Domain()
	var servers []spec.ServerName
	room := address
	if strings.HasPrefix(address, "#") {
		_, domain, err := gomatrixserverlib.SplitID('#', address)
		if err != nil {
			return "", fmt.Errorf("not a room")
		}
		if federation_local(domain) {
			row, _ := networks_database().row("select room from aliases where alias=?", address)
			if row == nil {
				return "", fmt.Errorf("no such room")
			}
			room = row_string(row, "room")
		} else {
			directory, err := federation_client().LookupRoomAlias(ctx, local, domain, address)
			if err != nil || directory.RoomID == "" {
				return "", fmt.Errorf("no such room: %v", err)
			}
			room = directory.RoomID
			servers = append(servers, directory.Servers...)
			servers = append(servers, domain)
		}
	} else if !strings.HasPrefix(address, "!") {
		return "", fmt.Errorf("not a room")
	}
	servers = append(servers, via...)
	identifier, err := spec.NewRoomID(room)
	if err != nil {
		return "", fmt.Errorf("not a room")
	}
	switch rooms_membership(room, user) {
	case spec.Join:
		return room, nil
	case spec.Ban:
		return "", fmt.Errorf("banned from the room")
	}
	// An invitation the room's state here holds though no one here is still
	// joined, its inviter having left, is taken through a server still in
	// the room, whose state has gone on without this one; where none is, the
	// room is only here, and the join is its own event.
	alone := false
	if version := rooms_version(room); version != nil && rooms_local(room) == "" && rooms_membership(room, user) == spec.Invite {
		remaining := rooms_servers(rooms_current_view(room))
		var through []spec.ServerName
		for _, server := range remaining {
			through = append(through, spec.ServerName(server))
		}
		servers = append(through, servers...)
		alone = len(remaining) == 0
	}
	// Someone here is in the room: the join is the room's own event. Where
	// the room admits the members of others and no one here may invite, it
	// is made through the server of someone who may, as from outside.
	if version := rooms_version(room); version != nil && (alone || rooms_local(room) != "") {
		content := rooms_member_content(user, spec.Join)
		through, err := rooms_restricted(version, room, user, local, content)
		if err != nil {
			return "", err
		}
		if through == nil {
			event, err := rooms_send(ctx, room, user, spec.MRoomMember, &user, content)
			if err != nil {
				return "", err
			}
			networks_database().exec("delete from invites where room=? and user=?", room, user)
			rooms_pending_forget(room, user)
			rooms_welcome(user, room, rooms_recent(user, room, event))
			return room, nil
		}
		servers = through
	}
	servers = rooms_through(room, user, servers)
	id := federation_identity_of(local)
	if id == nil {
		return "", fmt.Errorf("%s is not a Matrix domain here", local)
	}
	var failure error = fmt.Errorf("no server to join through")
	tried := map[spec.ServerName]bool{}
	for _, server := range servers {
		if tried[server] || federation_local(server) {
			continue
		}
		tried[server] = true
		joined, ferr := gomatrixserverlib.PerformJoin(ctx, rooms_joiner{federation_client()}, gomatrixserverlib.PerformJoinInput{
			UserID:     joining,
			RoomID:     identifier,
			ServerName: server,
			Content:    rooms_member_content(user, spec.Join),
			PrivateKey: id.private,
			KeyID:      id.key,
			KeyRing:    federation_keyring(),
			EventProvider: func(version gomatrixserverlib.RoomVersion, ids []string) ([]gomatrixserverlib.PDU, error) {
				return rooms_fetch(ctx, local, server, version, ids)
			},
			UserIDQuerier: federation_sender,
			GetOrCreateSenderID: func(ctx context.Context, user spec.UserID, room spec.RoomID, version string) (spec.SenderID, ed25519.PrivateKey, error) {
				return spec.SenderIDFromUserID(user), nil, nil
			},
			StoreSenderIDFromPublicID: func(ctx context.Context, sender spec.SenderID, user string, room spec.RoomID) error { return nil },
		})
		if ferr != nil {
			failure = ferr.Err
			debug("Matrix join of %s through %s: %v", room, server, ferr.Err)
			continue
		}
		if err := rooms_joined(joined); err != nil {
			return "", err
		}
		networks_database().exec("delete from invites where room=? and user=?", room, user)
		rooms_pending_forget(room, user)
		rooms_welcome(user, room, rooms_backfill(ctx, local, server, room, user, joined.JoinEvent))
		return room, nil
	}
	return "", failure
}

// rooms_through is the order a join asks servers in: those it is given first
// (an alias's, the client's, the room's own state's, or those that may admit
// the user to a restricted room), then the room id's own server, which a room
// id of the versions before 12 names, and only then each invitation's server,
// in the order the invitations were first seen. The server that answers
// chooses the join's template and the state it is checked against, and a
// server that invites may not be in the room - nothing here says which
// sender is - so an invitation from anyone who knows the room's id, a later
// one above all, never puts its server ahead of those. A join no invitation
// drives asks the servers it was given alone, and the room id's server only
// where nothing else names one to ask.
func rooms_through(room string, user string, servers []spec.ServerName) []spec.ServerName {
	rows, _ := networks_database().rows("select sender from invites where room=? and user=? order by created, sender", room, user)
	var invited []spec.ServerName
	for _, row := range rows {
		if inviter, err := spec.NewUserID(row_string(row, "sender"), true); err == nil {
			invited = append(invited, inviter.Domain())
		}
	}
	named := slices.ContainsFunc(servers, func(server spec.ServerName) bool { return !federation_local(server) })
	out := slices.Clone(servers)
	if i := strings.IndexByte(room, ':'); i > 0 && (len(invited) > 0 || !named) {
		out = append(out, spec.ServerName(room[i+1:]))
	}
	return append(out, invited...)
}

// rooms_fetch fetches events by id from a server, for the library's join to
// check the state it was sent by.
func rooms_fetch(ctx context.Context, local spec.ServerName, server spec.ServerName, version gomatrixserverlib.RoomVersion, ids []string) ([]gomatrixserverlib.PDU, error) {
	implementation, err := gomatrixserverlib.GetRoomVersion(version)
	if err != nil {
		return nil, err
	}
	var out []gomatrixserverlib.PDU
	for _, id := range ids {
		if event := rooms_event(id); event != nil {
			out = append(out, event)
			continue
		}
		transaction, err := federation_client().GetEvent(ctx, local, server, id)
		if err != nil || len(transaction.PDUs) == 0 {
			return nil, fmt.Errorf("event %s: %v", id, err)
		}
		event, err := implementation.NewEventFromUntrustedJSON(transaction.PDUs[0])
		if err != nil || event.EventID() != id {
			return nil, fmt.Errorf("event %s: not the event asked for", id)
		}
		out = append(out, event)
	}
	return out, nil
}

// rooms_restricted readies a user's join of a room this server is in that
// admits the members of other rooms, as Synapse does: it names a member here
// who may invite as letting them in, where they are joined to a room it
// admits, or, where no one here may invite, answers the servers of those who
// may, to join through. A join of a room that admits anyone, or of someone
// invited or joined already, needs neither.
func rooms_restricted(version gomatrixserverlib.IRoomVersion, room string, user string, local spec.ServerName, content map[string]any) ([]spec.ServerName, error) {
	if version.CheckRestrictedJoinsAllowed() != nil {
		return nil, nil
	}
	state, _ := rooms_current(room)
	rules := rooms_event(state[rooms_key(spec.MRoomJoinRules, "")])
	var rule gomatrixserverlib.JoinRuleContent
	if rules == nil || json.Unmarshal(rules.Content(), &rule) != nil || (rule.JoinRule != spec.Restricted && rule.JoinRule != spec.KnockRestricted) {
		return nil, nil
	}
	members := rooms_members(state)
	if members[user] == spec.Join || members[user] == spec.Invite {
		return nil, nil
	}
	var creators []string
	if create := rooms_event(state[rooms_key(spec.MRoomCreate, "")]); create != nil && version.PrivilegedCreators() {
		creators = gomatrixserverlib.CreatorsFromCreateEvent(create)
	}
	var levels *gomatrixserverlib.PowerLevelContent
	if event := rooms_event(state[rooms_key(spec.MRoomPowerLevels, "")]); event != nil {
		levels, _ = event.PowerLevels()
	}
	var here []string
	elsewhere := map[spec.ServerName]bool{}
	for member, membership := range members {
		id, err := spec.NewUserID(member, true)
		if err != nil || membership != spec.Join || !(slices.Contains(creators, member) || levels == nil || levels.UserLevel(spec.SenderID(member)) >= levels.Invite) {
			continue
		}
		if id.Domain() == local {
			here = append(here, member)
		} else if !federation_local(id.Domain()) {
			elsewhere[id.Domain()] = true
		}
	}
	if len(here) == 0 {
		if len(elsewhere) == 0 {
			return nil, spec.UnableToAuthoriseJoin("No one in the room may let you in.")
		}
		return slices.Sorted(maps.Keys(elsewhere)), nil
	}
	for _, allow := range rule.Allow {
		if allow.Type == spec.MRoomMembership && rooms_membership(allow.RoomID, user) == spec.Join {
			sort.Strings(here)
			content["join_authorised_via_users_server"] = here[0]
			return nil, nil
		}
	}
	return nil, spec.Forbidden("You are not joined to any matching rooms.")
}

// rooms_joined takes in what a join through another server answered: the
// room's state and auth chain, checked by the library, and the join event
// following them.
func rooms_joined(joined *gomatrixserverlib.PerformJoinResponse) error {
	event := joined.JoinEvent
	room := event.RoomID().String()
	version, err := gomatrixserverlib.GetRoomVersion(event.Version())
	if err != nil {
		return err
	}
	// A room's version is never changed: every event it holds is read by it.
	networks_database().exec("insert into rooms (id, version, state, created) values (?, ?, 0, ?) on conflict(id) do nothing", room, string(version.Version()), now())
	unlock := rooms_lock(room)
	defer unlock()
	// A copy of the room kept here while no one here was joined, for an
	// invitation its state held, stopped where the last one left: the
	// room's edge is the join's, not that copy's.
	if rooms_local(room) == "" {
		networks_database().exec("delete from extremities where room=?", room)
	}
	snapshot := gomatrixserverlib.LineariseStateResponse(version.Version(), joined.StateSnapshot)
	state := rooms_state{}
	states := map[string]bool{}
	for _, e := range joined.StateSnapshot.GetStateEvents().TrustedEvents(version.Version(), false) {
		states[e.EventID()] = true
	}
	for _, e := range snapshot {
		if e.RoomID().String() != room {
			continue
		}
		rooms_keep(e, 0, false, true, nil)
		if states[e.EventID()] && e.StateKey() != nil {
			state[rooms_key(e.Type(), *e.StateKey())] = e.EventID()
		}
	}
	before := rooms_snapshot_save(room, state)
	rooms_keep(event, before, false, false, nil)
	defer rooms_wake(event)
	rooms_advance(event)
	if err := rooms_settle(version, room); err != nil {
		return err
	}
	keyring_membership(event)
	return nil
}

// rooms_welcome tells a user's apps of a room they joined, as one batch so
// it arrives in order: the room, who is in it, and its recent past.
func rooms_welcome(user string, room string, history []map[string]any) {
	found, account := federation_user(user)
	var bridged *bridge
	if found == nil {
		// A stand-in joining for a member: told to the user whose server
		// relays the room.
		if bridged = bridge_of(room); bridged == nil || bridged.standin != user {
			return
		}
		if found = user_by_uid(bridged.user); found == nil {
			return
		}
	}
	state, _ := rooms_current(room)
	events := []map[string]any{rooms_summary(user, room, state)}
	names := rooms_names(room, state)
	members := rooms_members(state)
	var people []string
	for member, membership := range members {
		if member != user && (membership == spec.Join || membership == spec.Invite) {
			people = append(people, member)
		}
	}
	sort.Strings(people)
	for _, member := range people {
		events = append(events, map[string]any{"kind": "member", "conversation": room, "id": member, "name": names[room+" "+member], "left": false})
	}
	if bridged != nil {
		bridge_inbound(found, room, append(events, history...))
		return
	}
	linked_inbound(found, account, "matrix", append(events, history...))
}

// rooms_recent is a room's recent messages before a user joined it, from
// what this server keeps, those the user may read of each as a client of
// theirs would, as the user's conversation events.
func rooms_recent(user string, room string, join gomatrixserverlib.PDU) []map[string]any {
	if join == nil {
		return nil
	}
	judge := clients_judging(room, user)
	rows, _ := networks_database().rows("select e.id, s.position from events e join stream s on s.event=e.id where e.room=? and e.outlier=0 and e.rejected=0 and e.key is null and e.depth<? order by e.depth desc, e.rowid desc limit ?", room, join.Depth(), rooms_history)
	var ids []string
	for _, row := range rows {
		if judge.allows(row_int(row, "position"), row_string(row, "id")) {
			ids = append(ids, row_string(row, "id"))
		}
	}
	slices.Reverse(ids)
	loaded := rooms_events(ids)
	var out []map[string]any
	for _, id := range ids {
		event := loaded[id]
		if event == nil || string(event.SenderID()) == user {
			continue
		}
		after, ok := rooms_after(id)
		if !ok {
			continue
		}
		out = append(out, rooms_conversation(user, event, after)...)
	}
	return out
}

// rooms_backfill fetches a room's recent past on joining it, and answers its
// messages as the joining user's conversation events (rooms_older).
func rooms_backfill(ctx context.Context, local spec.ServerName, server spec.ServerName, room string, user string, join gomatrixserverlib.PDU) []map[string]any {
	return rooms_older(ctx, local, server, room, user, join.PrevEventIDs())
}

// rooms_history_deadline bounds fetching a room's past from a server: the
// history and everything checking it fetches, together.
var rooms_history_deadline = 30 * time.Second

// rooms_older fetches a room's past before events from a server, and answers
// its messages as a user's conversation events, oldest first: each checked by
// its own auth events and by the state before it, as the timeline's are. The
// events are kept outside the timeline, the room's state being what it was,
// and go below it in the order clients page back through (rooms_below). What
// checking them fetches is fetched with the room not held, as rooms_gather
// fetches for an event sent, so a server answering slowly holds up only the
// history; the room is held only to put it below the timeline.
func rooms_older(ctx context.Context, local spec.ServerName, server spec.ServerName, room string, user string, from []string) []map[string]any {
	version := rooms_version(room)
	if version == nil || len(from) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, rooms_history_deadline)
	defer cancel()
	transaction, err := federation_client().Backfill(ctx, local, server, room, rooms_history, from)
	if err != nil {
		debug("Matrix room %s: history from %s: %v", room, server, err)
		return nil
	}
	var events []gomatrixserverlib.PDU
	for _, raw := range transaction.PDUs {
		if event, err := version.NewEventFromUntrustedJSON(raw); err == nil && event.RoomID().String() == room {
			events = append(events, event)
		}
	}
	failures := gomatrixserverlib.VerifyAllEventSignatures(ctx, events, federation_keyring(), federation_sender)
	var good []gomatrixserverlib.PDU
	for i, event := range events {
		if failures[i] == nil {
			good = append(good, event)
		}
	}
	// The state after each event, worked out oldest first: the history's
	// own events build it, and the server is asked only for the state
	// before an event that follows one from before the history. Each event
	// is kept as it is checked, outside the timeline, which needs no hold,
	// so those after it are checked by it.
	var shown, fresh []string
	var redactions []gomatrixserverlib.PDU
	after := map[string]rooms_state{}
	for _, event := range gomatrixserverlib.ReverseTopologicalOrdering(good, gomatrixserverlib.TopologicalOrderByPrevEvents) {
		before, err := rooms_history_before(ctx, local, server, version, room, event, after)
		if err != nil {
			debug("Matrix room %s: history event %s: %v", room, event.EventID(), err)
			continue
		}
		var rejected bool
		if rooms_event(event.EventID()) != nil {
			rejected = rooms_rejected(event.EventID())
		} else {
			auth, err := rooms_auth(ctx, local, server, version, event)
			if err != nil {
				continue
			}
			rejected = rooms_authorised(event, auth) != nil || rooms_allowed(event, before) != nil
			rooms_keep(event, 0, rejected, true, nil)
			if !rejected && event.StateKey() == nil && string(event.SenderID()) != user {
				fresh = append(fresh, event.EventID())
			}
			if !rejected && event.StateKey() == nil && event.Type() == spec.MRoomRedaction {
				redactions = append(redactions, event)
			}
		}
		if !rejected {
			shown = append(shown, event.EventID())
		}
		state := maps.Clone(before)
		if !rejected && event.StateKey() != nil {
			state[rooms_key(event.Type(), *event.StateKey())] = event.EventID()
		}
		after[event.EventID()] = state
	}
	// Held only to put the history below the timeline, so no event the room
	// takes meanwhile is put among it. Each redaction of the history is
	// applied where its sender may redact the event it names in the state
	// before it, as one of the timeline is (rooms_redact), and told only
	// then. A message a redaction held here redacted is not told, nor one the
	// user may not read by the state before it, as a client of theirs would
	// be shown it: the other server answered as for every member here, and
	// the user joins after it. A redaction naming an event not held yet keeps
	// the state it is judged by, first, so the event's arrival, by a later
	// page or a gap, applies it as it would have been here
	// (rooms_redact_late).
	var told []map[string]any
	rooms_hold(room, func() {
		applied := map[string]bool{}
		for _, redaction := range redactions {
			if rooms_event(clients_redacts(redaction)) == nil {
				networks_database().exec("update events set before=? where id=? and before=0", rooms_snapshot_save(room, after[redaction.EventID()]), redaction.EventID())
			}
			applied[redaction.EventID()] = rooms_redact(version, redaction, after[redaction.EventID()])
		}
		current, _ := rooms_current(room)
		stored := rooms_events(fresh)
		for _, id := range fresh {
			event := stored[id]
			if event == nil || event.Redacted() || (event.Type() == spec.MRoomRedaction && !applied[id]) {
				continue
			}
			if clients_standing_in(after[id], user).readable(true) {
				told = append(told, rooms_conversation(user, event, current)...)
			}
		}
		rooms_below(room, shown)
	})
	return told
}

// rooms_below_lock keeps two rooms' history from taking the same positions.
var rooms_below_lock sync.Mutex

// rooms_below puts a room's history, oldest first, below everything in the
// order clients' syncs count in: at positions under the lowest, so a client
// paging back comes to it and no sync counts it as new, and under 0, which
// stands for an event not in the timeline (clients_position).
func rooms_below(room string, events []string) {
	db := networks_database()
	var fresh []string
	for _, id := range events {
		if held, _ := db.exists("select 1 from stream where event=?", id); !held {
			fresh = append(fresh, id)
		}
	}
	if len(fresh) == 0 {
		return
	}
	rooms_below_lock.Lock()
	defer rooms_below_lock.Unlock()
	row, _ := db.row("select coalesce(min(position), 1) as lowest from stream")
	position := min(row_int(row, "lowest"), 0) - int64(len(fresh))
	for _, id := range fresh {
		db.exec("insert or ignore into stream (position, room, event) values (?, ?, ?)", position, room, id)
		position++
	}
}

// rooms_earlier fetches more of a room's past for a client paging back past
// all of it here, from the events the earliest here follows, through each
// server in the room until one gives some. It says whether any came.
func rooms_earlier(ctx context.Context, room string, user string) bool {
	db := networks_database()
	row, _ := db.row("select event from stream where room=? order by position limit 1", room)
	oldest := rooms_event(row_string(row, "event"))
	local := rooms_local(room)
	if oldest == nil || local == "" {
		return false
	}
	var from []string
	for _, prev := range oldest.PrevEventIDs() {
		if held, _ := db.exists("select 1 from stream where event=?", prev); !held {
			from = append(from, prev)
		}
	}
	if len(from) == 0 {
		return false
	}
	current, _ := rooms_current(room)
	before, _ := db.row("select min(position) as lowest from stream where room=?", room)
	for _, server := range rooms_servers(current) {
		rooms_older(ctx, local, spec.ServerName(server), room, user, from)
		if after, _ := db.row("select min(position) as lowest from stream where room=?", room); row_int(after, "lowest") < row_int(before, "lowest") {
			return true
		}
	}
	return false
}

// rooms_history_before is the state before an event of a room's history:
// resolved from the states after the events it follows, those of the history
// as worked out and those held here, or where one is neither, the state
// before it as the server it came from has it.
func rooms_history_before(ctx context.Context, local spec.ServerName, server spec.ServerName, version gomatrixserverlib.IRoomVersion, room string, event gomatrixserverlib.PDU, after map[string]rooms_state) (rooms_state, error) {
	var sets []rooms_state
	for _, prev := range event.PrevEventIDs() {
		if state, ok := after[prev]; ok {
			sets = append(sets, state)
		} else if state, ok := rooms_after(prev); ok {
			sets = append(sets, state)
		} else {
			return rooms_state_at(ctx, local, server, version, room, event.EventID())
		}
	}
	return rooms_resolve(version, sets)
}

// rooms_leave takes a user out of a room, or declines an invitation to one
// this server is not in through the server it came from. A membership the
// room's state here holds is left by the room's own event, whether or not
// anyone here is still joined: an invitation made here outlives its inviter
// leaving, and the leave goes to every server still in the room, or, where
// none is, nowhere, dropping the invitation here.
func rooms_leave(ctx context.Context, user string, room string) error {
	content := map[string]any{"membership": spec.Leave}
	membership := rooms_membership(room, user)
	if membership == spec.Join || membership == spec.Invite || membership == spec.Knock {
		event, err := rooms_send(ctx, room, user, spec.MRoomMember, &user, content)
		if err != nil {
			return err
		}
		// A room forgotten keeps none of its events, the user's leave with
		// them, so their syncs are given it as one never joined is.
		shown := clients_leaving(event, user)
		rooms_hold(room, func() {
			if rooms_forget(room) {
				clients_pending(room, user, spec.Leave, "", shown)
			}
		})
		return nil
	}
	// An invitation is declined through the server it came from, each
	// sender's through their own, first seen first as sync_invited and
	// rooms_outofband read them, a knock withdrawn through the server it went
	// through.
	var servers []spec.ServerName
	if rows, _ := networks_database().rows("select sender from invites where room=? and user=? order by created, sender", room, user); len(rows) > 0 {
		for _, row := range rows {
			if inviter, err := spec.NewUserID(row_string(row, "sender"), true); err == nil && !slices.Contains(servers, inviter.Domain()) {
				servers = append(servers, inviter.Domain())
			}
		}
	} else if row := rooms_knock(room, user); row != nil {
		servers = append(servers, spec.ServerName(row_string(row, "server")))
	} else {
		return nil
	}
	// One a server will not take, having left the room or gone, is declined
	// here alone: the user is not held to it.
	var event gomatrixserverlib.PDU
	for _, server := range servers {
		declined, err := rooms_decline(ctx, user, room, server, content)
		if err != nil {
			info("Matrix %s declining %s through %s: %v", user, room, server, err)
			continue
		}
		if event == nil {
			event = declined
		}
	}
	if event == nil {
		info("Matrix %s declining %s: declined here alone", user, room)
		event = rooms_outofband(user, room, content)
	}
	shown := ""
	if event != nil {
		shown = clients_leaving(event, user)
	}
	networks_database().exec("delete from invites where room=? and user=?", room, user)
	clients_pending(room, user, spec.Leave, "", shown)
	return nil
}

// rooms_decline sends a user's leave of a room this server is not in
// through a server that is, and answers it.
func rooms_decline(ctx context.Context, user string, room string, server spec.ServerName, content map[string]any) (gomatrixserverlib.PDU, error) {
	leaving, err := spec.NewUserID(user, true)
	if err != nil {
		return nil, err
	}
	id := federation_identity_of(leaving.Domain())
	if id == nil {
		return nil, fmt.Errorf("not a Matrix domain here")
	}
	client := federation_client()
	template, err := client.MakeLeave(ctx, leaving.Domain(), server, room, user)
	if err != nil {
		return nil, err
	}
	proto := template.LeaveEvent
	version, err := rooms_pin(template.RoomVersion, &proto, room, user, content)
	if err != nil {
		return nil, err
	}
	event, err := version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), id.domain, id.key, id.private)
	if err != nil {
		return nil, err
	}
	if err := client.SendLeave(ctx, leaving.Domain(), server, event); err != nil {
		return nil, err
	}
	return event, nil
}

// rooms_pin readies a membership template another server answered for one of
// this server's users, a leave or a knock, to be signed here, as the library's
// join readies its own: refused in a version the engine does not implement,
// in another version than the room's where the room is held here, or for
// another room than the one asked; and with what this server knows set over
// whatever the template says - the type, the room, the user as its sender and
// state key, no event redacted, and the content. The server asked chooses
// only where the event goes in the room.
func rooms_pin(answered gomatrixserverlib.RoomVersion, proto *gomatrixserverlib.ProtoEvent, room string, user string, content map[string]any) (gomatrixserverlib.IRoomVersion, error) {
	if !rooms_supports(answered) {
		return nil, spec.UnsupportedRoomVersion(fmt.Sprintf("Room version %q is not one this server implements", answered))
	}
	version, err := gomatrixserverlib.GetRoomVersion(answered)
	if err != nil {
		return nil, err
	}
	if held := rooms_version(room); held != nil && held.Version() != version.Version() {
		return nil, fmt.Errorf("the room is of version %s here, not %s", held.Version(), answered)
	}
	if proto.RoomID != room {
		return nil, fmt.Errorf("the template is for another room")
	}
	key := user
	proto.Type, proto.RoomID, proto.SenderID, proto.StateKey, proto.Redacts = spec.MRoomMember, room, user, &key, ""
	if err := proto.SetContent(content); err != nil {
		return nil, err
	}
	return version, nil
}

// rooms_outofband is a user's leave of a room this server is not in, built
// here alone for their syncs where no server in the room will take it: after
// their invitation and authorised as it was, as Synapse builds one, else
// after nothing. Of several servers' invitations it follows the one first
// seen, the one their syncs show (sync_invited). It goes nowhere.
func rooms_outofband(user string, room string, content map[string]any) gomatrixserverlib.PDU {
	leaving, err := spec.NewUserID(user, true)
	if err != nil {
		return nil
	}
	id := federation_identity_of(leaving.Domain())
	if id == nil {
		return nil
	}
	version := rooms_version(room)
	proto := gomatrixserverlib.ProtoEvent{SenderID: user, RoomID: room, Type: spec.MRoomMember, StateKey: &user, PrevEvents: []string{}, AuthEvents: []string{}, Depth: 1}
	if row, _ := networks_database().row("select version, body from invites where room=? and user=? order by created, sender limit 1", room, user); row != nil {
		if invited, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(row_string(row, "version"))); err == nil {
			version = invited
			// The first two versions name events by reference, which an
			// invitation alone does not give.
			if invite, err := invited.NewEventFromTrustedJSON([]byte(row_string(row, "body")), false); err == nil && invited.Version() != gomatrixserverlib.RoomVersionV1 && invited.Version() != gomatrixserverlib.RoomVersionV2 {
				create := "$" + strings.TrimPrefix(room, "!")
				auth := []string{}
				for _, prior := range invite.AuthEventIDs() {
					if !invited.DomainlessRoomIDs() || prior != create {
						auth = append(auth, prior)
					}
				}
				proto.PrevEvents, proto.AuthEvents, proto.Depth = []string{invite.EventID()}, append(auth, invite.EventID()), rooms_deeper(invited, invite.Depth())
			}
		}
	}
	if version == nil {
		if version, err = gomatrixserverlib.GetRoomVersion(rooms_version_default); err != nil {
			return nil
		}
	}
	if err := proto.SetContent(content); err != nil {
		return nil
	}
	event, err := version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), id.domain, id.key, id.private)
	if err != nil {
		return nil
	}
	return event
}

// rooms_directory is the people a hosted account knows of whose name or
// address holds a query: those in its rooms, and whoever an address names,
// at most twenty.
func rooms_directory(ctx context.Context, h *matrix_hosted, query string) []map[string]any {
	lower := strings.ToLower(query)
	seen := map[string]bool{h.address: true}
	people := []map[string]any{}
	for _, room := range signals_rooms(h.address) {
		state, _ := rooms_current(room)
		names := rooms_names(room, state)
		for member, membership := range rooms_members(state) {
			if seen[member] || (membership != spec.Join && membership != spec.Invite) {
				continue
			}
			name := names[room+" "+member]
			if strings.Contains(strings.ToLower(member), lower) || strings.Contains(strings.ToLower(name), lower) {
				seen[member] = true
				if name == "" {
					name = strings.TrimPrefix(strings.SplitN(member, ":", 2)[0], "@")
				}
				people = append(people, map[string]any{"id": member, "name": name})
			}
		}
	}
	if address := matrix_person(query); resolve_matrix_re.MatchString(address) && !seen[address] {
		mine, _ := spec.NewUserID(h.address, true)
		if name, err := rooms_profile(ctx, mine.Domain(), address); err == nil {
			people = append(people, map[string]any{"id": address, "name": name})
		}
	}
	return people[:min(len(people), 20)]
}

// rooms_forget drops what this server keeps of a room once no account here
// is in it or invited to it: its events, its states and its edge, but for the
// events still waiting to go to other servers. Its version is kept, so an
// invitation to it later is read as before. The room is held by the caller.
func rooms_forget(room string) bool {
	state, _ := rooms_current(room)
	// The accounts here that were in it, read before its events go.
	var local []string
	for member, membership := range rooms_members(state) {
		user, err := spec.NewUserID(member, true)
		if err != nil || !federation_local(user.Domain()) {
			continue
		}
		if membership == spec.Join || membership == spec.Invite {
			return false
		}
		local = append(local, member)
	}
	db := networks_database()
	// Marked forgotten until an account here is in it again, before its
	// events go: what is kept to be sent, the leave among it, is the
	// federation worker's to delete once sent (federation_forgotten), and a
	// send ending between the two would otherwise find the room not yet
	// forgotten and leave the event for good.
	db.exec("update rooms set state=-1 where id=?", room)
	// What its events relate to, the kept ones' too: nothing reads it of a
	// room forgotten, and an event kept again on rejoining relates afresh.
	db.exec("delete from relations where room=?", room)
	db.exec("delete from events where room=? and id not in (select body from outbox where kind='pdu')", room)
	db.exec("delete from snapshots where room=?", room)
	rooms_kept_forget(room)
	db.exec("delete from extremities where room=?", room)
	// Its place in the order syncs count in and its read receipts, which
	// nothing reads of a room forgotten: the leave reaches its user's syncs
	// as pending, and an event fetched again on rejoining takes the place
	// the new fetch gives it. And the names and the listing this server gave
	// it, which it no longer speaks for.
	db.exec("delete from stream where room=?", room)
	db.exec("delete from receipts where room=?", room)
	db.exec("delete from aliases where room=?", room)
	db.exec("delete from published where room=?", room)
	// Each of those accounts' mark of the room as a one-to-one conversation
	// and their notifications of it, which their owners' networks.db keep:
	// the events they name are gone.
	for _, member := range local {
		rooms_direct_remove(member, room)
		notifications_forget(member, room)
	}
	return true
}

// rooms_message sends a message event to a room as a user, once per key.
func rooms_message(ctx context.Context, account string, user string, room string, kind string, content map[string]any, key string) (string, error) {
	// What an account here sent is its owner's; the chat bridge's stand-ins
	// are no one's, and theirs is the server's.
	db := networks_database()
	if own := clients_database(user); own != nil {
		defer own.close()
		db = own
	}
	if key != "" {
		if row, _ := db.row("select event from sent where account=? and key=?", account, key); row != nil {
			return row_string(row, "event"), nil
		}
	}
	if rooms_membership(room, user) != spec.Join {
		return "", fmt.Errorf("not in the room")
	}
	// An encrypted room's events go encrypted by the account's device.
	var sent func(string)
	if found, _ := federation_user(user); found != nil && kind != "m.room.encrypted" {
		var err error
		if kind, content, sent, err = encryption_seal(ctx, found, account, room, kind, content); err != nil {
			return "", err
		}
	}
	event, err := rooms_send(ctx, room, user, kind, nil, content)
	if err != nil {
		return "", err
	}
	if sent != nil {
		sent(event.EventID())
	}
	if key != "" {
		db.exec("insert or ignore into sent (account, key, event, created) values (?, ?, ?, ?)", account, key, event.EventID(), now())
	}
	return event.EventID(), nil
}

// rooms_profile is the name a person goes by, which fails for an address
// their server knows no one at.
func rooms_profile(ctx context.Context, local spec.ServerName, person string) (string, error) {
	address, err := spec.NewUserID(person, true)
	if err != nil {
		return "", fmt.Errorf("invalid address")
	}
	if federation_local(address.Domain()) {
		name, _, found := rooms_profile_local(person)
		if !found {
			return "", fmt.Errorf("no one is at %s", person)
		}
		return name, nil
	}
	profile, err := federation_client().LookupProfile(ctx, local, address.Domain(), person, "")
	if err != nil {
		return "", fmt.Errorf("no one is at %s: %w", person, err)
	}
	if profile.DisplayName == "" {
		return address.Local(), nil
	}
	return profile.DisplayName, nil
}

// === Answering other servers ===

// rooms_refuse answers a request the library refused, with its own error
// where it gave one.
func rooms_refuse(c *gin.Context, err error) {
	var matrix spec.MatrixError
	if errors.As(err, &matrix) {
		status := http.StatusBadRequest
		switch matrix.ErrCode {
		case spec.ErrorForbidden:
			status = http.StatusForbidden
		case spec.ErrorNotFound:
			status = http.StatusNotFound
		}
		federation_error(c, status, string(matrix.ErrCode), matrix.Err)
		return
	}
	var internal spec.InternalServerError
	if errors.As(err, &internal) {
		federation_error(c, http.StatusInternalServerError, "M_UNKNOWN", "internal error")
		return
	}
	federation_error(c, http.StatusBadRequest, "M_UNKNOWN", err.Error())
}

// rooms_store answers the library's questions about a room from its current
// state.
type rooms_store struct{}

func (rooms_store) IsKnownRoom(ctx context.Context, room spec.RoomID) (bool, error) {
	return rooms_local(room.String()) != "", nil
}

func (rooms_store) CurrentMembership(ctx context.Context, room spec.RoomID, sender spec.SenderID) (string, error) {
	membership := rooms_membership(room.String(), string(sender))
	if membership == "" {
		membership = spec.Leave
	}
	return membership, nil
}

func (rooms_store) GetAuthEvents(ctx context.Context, event gomatrixserverlib.PDU) (gomatrixserverlib.AuthEventProvider, error) {
	state, _ := rooms_current(event.RoomID().String())
	_, provider, err := rooms_provider(state, gomatrixserverlib.StateNeededForAuth([]gomatrixserverlib.PDU{event}).Tuples())
	return provider, err
}

func (rooms_store) GetState(ctx context.Context, room spec.RoomID, wanted []gomatrixserverlib.StateKeyTuple) ([]gomatrixserverlib.PDU, error) {
	state, _ := rooms_current(room.String())
	events, _, err := rooms_provider(state, wanted)
	return events, err
}

func (rooms_store) CurrentStateEvent(ctx context.Context, room spec.RoomID, kind string, key string) (gomatrixserverlib.PDU, error) {
	state, _ := rooms_current(room.String())
	id := state[rooms_key(kind, key)]
	if id == "" {
		return nil, nil
	}
	return rooms_event(id), nil
}

func (rooms_store) InvitePending(ctx context.Context, room spec.RoomID, sender spec.SenderID) (bool, error) {
	return rooms_membership(room.String(), string(sender)) == spec.Invite, nil
}

func (rooms_store) RestrictedRoomJoinInfo(ctx context.Context, room spec.RoomID, sender spec.SenderID, local spec.ServerName) (*gomatrixserverlib.RestrictedRoomJoinInfo, error) {
	state, _ := rooms_current(room.String())
	members := rooms_members(state)
	information := &gomatrixserverlib.RestrictedRoomJoinInfo{LocalServerInRoom: rooms_local(room.String()) != "", UserJoinedToRoom: members[string(sender)] == spec.Join}
	var ids []string
	for member, membership := range members {
		if user, err := spec.NewUserID(member, true); err == nil && membership == spec.Join && user.Domain() == local {
			ids = append(ids, state[rooms_key(spec.MRoomMember, member)])
		}
	}
	for _, event := range rooms_events(ids) {
		information.JoinedUsers = append(information.JoinedUsers, event)
	}
	return information, nil
}

// rooms_template fills a join or leave event's template for another server
// on the room's current state, answering it built and the state that
// authorises it.
func rooms_template(version gomatrixserverlib.IRoomVersion, room string, local spec.ServerName, proto *gomatrixserverlib.ProtoEvent) (gomatrixserverlib.PDU, []gomatrixserverlib.PDU, error) {
	id := federation_identity_of(local)
	if id == nil {
		return nil, nil, spec.NotFound("no such server here")
	}
	prevs, depth := rooms_edge(version, room)
	proto.PrevEvents = prevs
	proto.Depth = depth
	needed, err := gomatrixserverlib.StateNeededForProtoEvent(proto)
	if err != nil {
		return nil, nil, err
	}
	current, _ := rooms_current(room)
	events, provider, err := rooms_provider(current, needed.Tuples())
	if err != nil {
		return nil, nil, err
	}
	builder := version.NewEventBuilderFromProtoEvent(proto)
	if err := builder.AddAuthEvents(provider); err != nil {
		return nil, nil, err
	}
	proto.AuthEvents = builder.AuthEvents
	event, err := builder.Build(time.Now(), id.domain, id.key, id.private)
	if err != nil {
		return nil, nil, err
	}
	return event, events, nil
}

// rooms_versions are the room versions a make_join names, version 1 alone
// where it names none.
func rooms_versions(names []string) []gomatrixserverlib.RoomVersion {
	if len(names) == 0 {
		return []gomatrixserverlib.RoomVersion{gomatrixserverlib.RoomVersionV1}
	}
	out := make([]gomatrixserverlib.RoomVersion, 0, len(names))
	for _, name := range names {
		out = append(out, gomatrixserverlib.RoomVersion(name))
	}
	return out
}

// rooms_make_join answers another server's request for a join event to fill
// for one of its users.
func rooms_make_join(c *gin.Context, r *fclient.FederationRequest, room string, user string) {
	joining, err := spec.NewUserID(user, true)
	identifier, rerr := spec.NewRoomID(room)
	if err != nil || rerr != nil {
		federation_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "invalid user or room")
		return
	}
	version := rooms_version(room)
	local := rooms_local(room)
	if version == nil || local == "" {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	answer, err := gomatrixserverlib.HandleMakeJoin(gomatrixserverlib.HandleMakeJoinInput{
		Context:           c.Request.Context(),
		UserID:            *joining,
		SenderID:          spec.SenderID(user),
		RoomID:            *identifier,
		RoomVersion:       version.Version(),
		RemoteVersions:    rooms_versions(c.QueryArray("ver")),
		RequestOrigin:     r.Origin(),
		LocalServerName:   local,
		LocalServerInRoom: true,
		RoomQuerier:       rooms_store{},
		UserIDQuerier:     federation_sender,
		BuildEventTemplate: func(proto *gomatrixserverlib.ProtoEvent) (gomatrixserverlib.PDU, []gomatrixserverlib.PDU, error) {
			return rooms_template(version, room, local, proto)
		},
	})
	if err != nil {
		rooms_refuse(c, err)
		return
	}
	c.JSON(http.StatusOK, map[string]any{"event": answer.JoinTemplateEvent, "room_version": answer.RoomVersion})
}

// rooms_send_join takes another server's join event into a room and answers
// the state the joining server needs.
func rooms_send_join(c *gin.Context, r *fclient.FederationRequest, room string, id string, v1 bool) {
	identifier, err := spec.NewRoomID(room)
	if err != nil {
		federation_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "invalid room")
		return
	}
	version := rooms_version(room)
	local := rooms_local(room)
	identity := federation_identity_of(local)
	if version == nil || local == "" || identity == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	ctx := c.Request.Context()
	answer, err := gomatrixserverlib.HandleSendJoin(gomatrixserverlib.HandleSendJoinInput{
		Context:                   ctx,
		RoomID:                    *identifier,
		EventID:                   id,
		JoinEvent:                 r.Content(),
		RoomVersion:               version.Version(),
		RequestOrigin:             r.Origin(),
		LocalServerName:           local,
		KeyID:                     identity.key,
		PrivateKey:                identity.private,
		Verifier:                  federation_keyring(),
		MembershipQuerier:         rooms_store{},
		UserIDQuerier:             federation_sender,
		StoreSenderIDFromPublicID: func(ctx context.Context, sender spec.SenderID, user string, room spec.RoomID) error { return nil },
	})
	if err != nil {
		rooms_refuse(c, err)
		return
	}
	event := answer.JoinEvent
	user := string(event.SenderID())
	if answer.AlreadyJoined {
		// Someone joined already is answered their join the room holds, and
		// the state before it, not the one sent, which the room never took.
		if event = rooms_event(rooms_current_view(room)[rooms_key(spec.MRoomMember, user)]); event == nil {
			federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the room has no join of the user")
			return
		}
	} else {
		var out rooms_outbox
		err = rooms_take(ctx, local, r.Origin(), version, event, &out, false, func(err error) error {
			// Answered and passed on only as the user's membership now: a
			// join rejected, or one the room has moved past, is neither.
			if err == nil && !rooms_current_member(room, user, event.EventID()) {
				err = fmt.Errorf("the room has moved past it")
			}
			if err == nil {
				federation_send(rooms_servers(rooms_current_view(room)), event)
			}
			return err
		})
		out.flush()
		if err != nil {
			federation_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
			return
		}
	}
	// The state before the join, where the join is of the room's timeline.
	// One held outside it - a join that came in the state this server joined
	// with, or a gap's - has no state kept before it: the room's state now,
	// the user's membership left out, is what the server asking needs.
	row, _ := networks_database().row("select before from events where id=?", event.EventID())
	before := rooms_snapshot(row_int(row, "before"))
	if row_int(row, "before") <= 0 {
		before, _ = rooms_current(room)
		delete(before, rooms_key(spec.MRoomMember, user))
	}
	state := rooms_list(before)
	chain := rooms_chain(append(slices.Clone(state), event))
	servers := append(rooms_servers(before), string(local))
	body := map[string]any{
		"origin":          string(local),
		"auth_chain":      rooms_raw(chain),
		"state":           rooms_raw(state),
		"event":           json.RawMessage(event.JSON()),
		"members_omitted": false,
		"servers_in_room": servers,
	}
	if v1 {
		c.JSON(http.StatusOK, []any{200, body})
		return
	}
	c.JSON(http.StatusOK, body)
}

// rooms_raw is events as their JSON.
func rooms_raw(events []gomatrixserverlib.PDU) []json.RawMessage {
	out := make([]json.RawMessage, 0, len(events))
	for _, event := range events {
		out = append(out, event.JSON())
	}
	return out
}

// rooms_make_leave answers another server's request for a leave event to
// fill for one of its users.
func rooms_make_leave(c *gin.Context, r *fclient.FederationRequest, room string, user string) {
	leaving, err := spec.NewUserID(user, true)
	identifier, rerr := spec.NewRoomID(room)
	if err != nil || rerr != nil {
		federation_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "invalid user or room")
		return
	}
	version := rooms_version(room)
	local := rooms_local(room)
	if version == nil || local == "" {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	answer, err := gomatrixserverlib.HandleMakeLeave(gomatrixserverlib.HandleMakeLeaveInput{
		UserID:            *leaving,
		SenderID:          spec.SenderID(user),
		RoomID:            *identifier,
		RoomVersion:       version.Version(),
		RequestOrigin:     r.Origin(),
		LocalServerName:   local,
		LocalServerInRoom: true,
		UserIDQuerier:     federation_sender,
		BuildEventTemplate: func(proto *gomatrixserverlib.ProtoEvent) (gomatrixserverlib.PDU, []gomatrixserverlib.PDU, error) {
			return rooms_template(version, room, local, proto)
		},
	})
	if err != nil {
		rooms_refuse(c, err)
		return
	}
	c.JSON(http.StatusOK, map[string]any{"event": answer.LeaveTemplateEvent, "room_version": answer.RoomVersion})
}

// rooms_send_leave takes another server's leave event, for one of its own
// users, into a room.
func rooms_send_leave(c *gin.Context, r *fclient.FederationRequest, room string, id string, v1 bool) {
	version := rooms_version(room)
	local := rooms_local(room)
	if version == nil || local == "" {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	ctx := c.Request.Context()
	event, err := version.NewEventFromUntrustedJSON(r.Content())
	if err != nil || event.EventID() != id || event.RoomID().String() != room {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not the leave event named")
		return
	}
	sender, err := spec.NewUserID(string(event.SenderID()), true)
	membership, _ := event.Membership()
	if err != nil || event.Type() != spec.MRoomMember || !event.StateKeyEquals(string(event.SenderID())) || sender.Domain() != r.Origin() || membership != spec.Leave {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not a leave of the server's own user")
		return
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, federation_keyring(), federation_sender); err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "bad signature")
		return
	}
	var out rooms_outbox
	err = rooms_take(ctx, local, r.Origin(), version, event, &out, false, func(err error) error {
		// Passed on only as the user's membership now.
		if err == nil && rooms_current_member(room, string(event.SenderID()), event.EventID()) {
			federation_send(rooms_servers(rooms_current_view(room)), event)
		}
		return err
	})
	out.flush()
	if err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	if v1 {
		c.JSON(http.StatusOK, []any{200, map[string]any{}})
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// rooms_make_knock answers another server's request for a knock event to
// fill for one of its users, which the room's rules allow only where they
// let people knock.
func rooms_make_knock(c *gin.Context, r *fclient.FederationRequest, room string, user string) {
	knocking, err := spec.NewUserID(user, true)
	if err != nil || knocking.Domain() != r.Origin() {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the knock must come from its user's server")
		return
	}
	version := rooms_version(room)
	local := rooms_local(room)
	if version == nil || local == "" {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	if !slices.Contains(c.QueryArray("ver"), string(version.Version())) {
		federation_error(c, http.StatusBadRequest, "M_INCOMPATIBLE_ROOM_VERSION", "the room's version is not one the server speaks")
		return
	}
	proto := gomatrixserverlib.ProtoEvent{SenderID: user, RoomID: room, Type: spec.MRoomMember, StateKey: &user}
	proto.SetContent(map[string]any{"membership": "knock"})
	event, state, err := rooms_template(version, room, local, &proto)
	if err != nil {
		rooms_refuse(c, err)
		return
	}
	provider, err := gomatrixserverlib.NewAuthEvents(state)
	if err == nil {
		err = gomatrixserverlib.Allowed(event, provider, federation_sender)
	}
	if err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{"event": proto, "room_version": version.Version()})
}

// rooms_send_knock takes another server's knock, for one of its own users,
// into a room, and answers the state that shows the room.
func rooms_send_knock(c *gin.Context, r *fclient.FederationRequest, room string, id string) {
	version := rooms_version(room)
	local := rooms_local(room)
	if version == nil || local == "" {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	ctx := c.Request.Context()
	event, err := version.NewEventFromUntrustedJSON(r.Content())
	if err != nil || event.EventID() != id || event.RoomID().String() != room {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not the knock named")
		return
	}
	sender, err := spec.NewUserID(string(event.SenderID()), true)
	membership, _ := event.Membership()
	if err != nil || event.Type() != spec.MRoomMember || !event.StateKeyEquals(string(event.SenderID())) || sender.Domain() != r.Origin() || membership != "knock" {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not a knock of the server's own user")
		return
	}
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, federation_keyring(), federation_sender); err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "bad signature")
		return
	}
	var out rooms_outbox
	err = rooms_take(ctx, local, r.Origin(), version, event, &out, false, func(err error) error {
		// Answered the room's state only as the user's membership now: a
		// knock rejected, or one the room has moved past, is neither.
		if err == nil && !rooms_current_member(room, string(event.SenderID()), event.EventID()) {
			err = fmt.Errorf("the room has moved past it")
		}
		if err == nil {
			federation_send(rooms_servers(rooms_current_view(room)), event)
		}
		return err
	})
	out.flush()
	if err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{"knock_room_state": rooms_pdus(room, "")})
}

// rooms_serve_alias answers another server what room one of this server's
// aliases names, and the servers in it.
func rooms_serve_alias(c *gin.Context, alias string) {
	row, _ := networks_database().row("select room from aliases where alias=?", alias)
	if row == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room alias here")
		return
	}
	room := row_string(row, "room")
	state, _ := rooms_current(room)
	servers := rooms_servers(state)
	if local := rooms_local(room); local != "" && !slices.Contains(servers, string(local)) {
		servers = append([]string{string(local)}, servers...)
	}
	c.JSON(http.StatusOK, map[string]any{"room_id": room, "servers": servers})
}

// rooms_serve_published answers another server this server's directory of
// rooms.
func rooms_serve_published(c *gin.Context, r *fclient.FederationRequest) {
	var body struct {
		Limit  int    `json:"limit"`
		Since  string `json:"since"`
		Filter struct {
			Term string `json:"generic_search_term"`
		} `json:"filter"`
	}
	if c.Request.Method == "POST" {
		json.Unmarshal(r.Content(), &body)
	} else {
		body.Limit, _ = strconv.Atoi(c.Query("limit"))
		body.Since = c.Query("since")
	}
	c.JSON(http.StatusOK, rooms_published(body.Filter.Term, body.Limit, body.Since))
}

// rooms_serve_hierarchy answers another server a space this server is in,
// as Synapse does: the room, with its children where it is a space, those
// here the server may see described, those here it may not named, for the
// asking server to filter by its own users' memberships.
func rooms_serve_hierarchy(c *gin.Context, r *fclient.FederationRequest, room string) {
	entry := rooms_entry(room)
	if entry == nil || rooms_local(room) == "" || !rooms_viewable(room, r.Origin()) {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such room here")
		return
	}
	children := []map[string]any{}
	if entry["room_type"] == "m.space" {
		children = rooms_children(room, c.Query("suggested_only") == "true")
	}
	rooms := []map[string]any{}
	inaccessible := []string{}
	for _, child := range children {
		key, _ := child["state_key"].(string)
		if rooms_local(key) == "" {
			continue
		}
		if inner := rooms_entry(key); inner != nil && rooms_viewable(key, r.Origin()) {
			inner["children_state"] = []any{}
			rooms = append(rooms, inner)
		} else {
			inaccessible = append(inaccessible, key)
		}
	}
	entry["children_state"] = children
	c.JSON(http.StatusOK, map[string]any{"room": entry, "children": rooms, "inaccessible_children": inaccessible})
}

// rooms_children are a space's m.space.child events naming servers to join
// through, as the stripped events a walk of it gives, in the space's order:
// by order key, then when they were sent, then by room. The suggested ones
// alone, where asked.
func rooms_children(room string, suggested bool) []map[string]any {
	type child struct {
		order   string
		ordered bool
		sent    int64
		event   map[string]any
	}
	state, _ := rooms_current(room)
	var list []child
	for key, id := range state {
		if !strings.HasPrefix(key, "m.space.child\x00") {
			continue
		}
		event := rooms_event(id)
		if event == nil || event.StateKey() == nil {
			continue
		}
		var content map[string]any
		json.Unmarshal(event.Content(), &content)
		if len(clients_strings(content["via"])) == 0 || (suggested && content["suggested"] != true) {
			continue
		}
		order, ordered := content["order"].(string)
		ordered = ordered && len(order) <= 50 && !strings.ContainsFunc(order, func(r rune) bool { return r < 0x20 || r > 0x7e })
		list = append(list, child{order, ordered, int64(event.OriginServerTS()), map[string]any{"type": event.Type(), "state_key": *event.StateKey(), "content": content, "sender": string(event.SenderID()), "origin_server_ts": int64(event.OriginServerTS())}})
	}
	sort.Slice(list, func(i int, j int) bool {
		a, b := list[i], list[j]
		switch {
		case a.ordered != b.ordered:
			return a.ordered
		case a.ordered && a.order != b.order:
			return a.order < b.order
		case a.sent != b.sent:
			return a.sent < b.sent
		}
		return a.event["state_key"].(string) < b.event["state_key"].(string)
	})
	out := make([]map[string]any, 0, len(list))
	for _, c := range list {
		out = append(out, c.event)
	}
	return out
}

// rooms_admitted are the rooms whose members a room admits, where its rule
// is to admit them, or nil.
func rooms_admitted(room string) []string {
	rules := clients_state_content(room, spec.MRoomJoinRules, "")
	if rules["join_rule"] != spec.Restricted && rules["join_rule"] != spec.KnockRestricted {
		return nil
	}
	encoded, _ := json.Marshal(rules)
	var rule gomatrixserverlib.JoinRuleContent
	json.Unmarshal(encoded, &rule)
	allowed := []string{}
	for _, allow := range rule.Allow {
		if allow.Type == spec.MRoomMembership && allow.RoomID != "" {
			allowed = append(allowed, allow.RoomID)
		}
	}
	return allowed
}

// rooms_viewable says whether a server may see a room in a walk of spaces,
// as Synapse has it: one anyone may join, knock on or read, one it has
// someone in or invited to, or one admitting the members of a room it has
// someone in.
func rooms_viewable(room string, server spec.ServerName) bool {
	rule, _ := clients_state_content(room, spec.MRoomJoinRules, "")["join_rule"].(string)
	visibility, _ := clients_state_content(room, spec.MRoomHistoryVisibility, "")["history_visibility"].(string)
	if rule == spec.Public || rule == spec.Knock || rule == spec.KnockRestricted || visibility == "world_readable" {
		return true
	}
	present := func(room string, memberships ...string) bool {
		state, _ := rooms_current(room)
		for member, membership := range rooms_members(state) {
			if user, err := spec.NewUserID(member, true); err == nil && user.Domain() == server && slices.Contains(memberships, membership) {
				return true
			}
		}
		return false
	}
	if present(room, spec.Join, spec.Invite) {
		return true
	}
	for _, other := range rooms_admitted(room) {
		if present(other, spec.Join) {
			return true
		}
	}
	return false
}

// rooms_invite_created answers the room's create event the state an
// invitation to a room of a version without domains shows, or nil where it
// shows none: the whole event, as other servers are sent it, whose id the
// room's id is made from (MSC4311). That id is a hash of the event, so it
// vouches for the event with no signature to check, and it is the one part of
// the state shown that the invited can check: one shown in part, or of
// another room, is refused, and so is an invitation showing it beside the
// room's own, or showing any create event twice, which is refused before the
// second is read, so that copies cannot each be paid for.
func rooms_invite_created(version gomatrixserverlib.IRoomVersion, room string, content []byte) gomatrixserverlib.PDU {
	var request struct {
		State []json.RawMessage `json:"invite_room_state"`
	}
	if json.Unmarshal(content, &request) != nil {
		return nil
	}
	var found gomatrixserverlib.PDU
	for _, raw := range request.State {
		var shown struct {
			Type string  `json:"type"`
			Key  *string `json:"state_key"`
		}
		if json.Unmarshal(raw, &shown) != nil || shown.Type != spec.MRoomCreate || shown.Key == nil || *shown.Key != "" {
			continue
		}
		if found != nil {
			return nil
		}
		// Unredacted, so the inviter added nothing the hash does not
		// cover: a key repeated in another case would be read one way by
		// the hash and another by what is shown.
		create, err := version.NewEventFromUntrustedJSON(raw)
		if err != nil || create.Redacted() || create.EventID() != "$"+strings.TrimPrefix(room, "!") {
			return nil
		}
		found = create
	}
	return found
}

// rooms_invite_shown is the state an invitation shows with its create
// entries replaced by the one checked (rooms_invite_created), so what is kept
// and shown of the create event is that event, never the request's own copy
// of it, which another reading may take otherwise.
func rooms_invite_shown(shown []gomatrixserverlib.InviteStrippedState, create gomatrixserverlib.PDU) []gomatrixserverlib.InviteStrippedState {
	kept := []gomatrixserverlib.InviteStrippedState{gomatrixserverlib.NewInviteStrippedState(create)}
	for _, s := range shown {
		if s.Type() != spec.MRoomCreate {
			kept = append(kept, s)
		}
	}
	return kept
}

// rooms_invite_received takes another server's invitation of one of this
// server's users: checked and countersigned, and the user's apps told. Where
// someone here is in the room, the room takes it as its own event, and its
// state holds it from then on as it holds any member's; where no one is, it
// is kept until the user accepts or declines it.
func rooms_invite_received(c *gin.Context, r *fclient.FederationRequest, room string, id string) {
	// A version the engine does not implement, or another than the room's
	// where the room is held here, is refused before the event is read by
	// it: an event of version 1 or 2 names its own id, so it could enter a
	// room of another version under an id no other server derives.
	var header struct {
		Version gomatrixserverlib.RoomVersion `json:"room_version"`
	}
	json.Unmarshal(r.Content(), &header)
	if !rooms_supports(header.Version) {
		federation_error(c, http.StatusBadRequest, "M_INCOMPATIBLE_ROOM_VERSION", "the room's version is not one this server implements")
		return
	}
	if held := rooms_version(room); held != nil && held.Version() != header.Version {
		federation_error(c, http.StatusBadRequest, "M_INCOMPATIBLE_ROOM_VERSION", "the room is of another version here")
		return
	}
	var request fclient.InviteV2Request
	if err := json.Unmarshal(r.Content(), &request); err != nil || request.Event() == nil {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not an invitation")
		return
	}
	event := request.Event()
	identifier, err := spec.NewRoomID(room)
	if err != nil || event.EventID() != id || event.Type() != spec.MRoomMember || event.StateKey() == nil {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not the invitation named")
		return
	}
	// From version 12, where a room's id is its create event's, the state an
	// invitation shows names its room by that event (MSC4311).
	stripped := request.InviteRoomState()
	if version, _ := gomatrixserverlib.GetRoomVersion(header.Version); version != nil && version.DomainlessRoomIDs() {
		create := rooms_invite_created(version, room, r.Content())
		if create == nil {
			federation_error(c, http.StatusBadRequest, "M_MISSING_PARAM", "the invitation shows no create event for its room")
			return
		}
		stripped = rooms_invite_shown(stripped, create)
	}
	membership, _ := event.Membership()
	invited := *event.StateKey()
	user, account := federation_user(invited)
	// A stand-in is invited for the member it stands for, through the user
	// whose server keeps it (bridge.go).
	standin := bridge_standin_of(invited)
	if user == nil && standin != nil {
		user = user_by_uid(row_string(standin, "user"))
	}
	invitee, uerr := spec.NewUserID(invited, true)
	if membership != spec.Invite || user == nil || uerr != nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such user here")
		return
	}
	// The library checks the invitation is signed by its sender's server;
	// the user's own blocks are checked here, the server's with the request.
	if err := host_allowed(user, "matrix", federation_host(r.Origin())); err != nil {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the server is blocked")
		return
	}
	if server_blocked(string(event.SenderID())) {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "the sender is blocked")
		return
	}
	identity := federation_identity_of(invitee.Domain())
	signed, err := gomatrixserverlib.HandleInvite(c.Request.Context(), gomatrixserverlib.HandleInviteInput{
		RoomID:            *identifier,
		RoomVersion:       request.RoomVersion(),
		InvitedUser:       *invitee,
		InvitedSenderID:   spec.SenderID(invited),
		InviteEvent:       event,
		StrippedState:     stripped,
		KeyID:             identity.key,
		PrivateKey:        identity.private,
		Verifier:          federation_keyring(),
		RoomQuerier:       rooms_store{},
		MembershipQuerier: rooms_store{},
		StateQuerier:      rooms_store{},
		UserIDQuerier:     federation_sender,
	})
	if err != nil {
		rooms_refuse(c, err)
		return
	}
	var content struct {
		Direct bool `json:"is_direct"`
	}
	json.Unmarshal(event.Content(), &content)
	// A room someone here is in takes the invitation as its own event now,
	// so the user may join before it comes again in its server's next
	// transaction, and tells the user's apps of it as of any member event.
	// One the room refuses is refused to the server that sent it, and leaves
	// nothing here: the room's state is the truth of who is invited to it.
	if local := rooms_local(room); local != "" {
		version := rooms_version(room)
		var out rooms_outbox
		err := rooms_take(c.Request.Context(), local, r.Origin(), version, signed, &out, true, func(err error) error {
			if err == nil && !rooms_current_member(room, invited, signed.EventID()) {
				err = fmt.Errorf("the room has moved past it")
			}
			return err
		})
		out.flush()
		if err != nil {
			info("Matrix invitation %s to %s not taken into the room: %v", id, room, err)
			federation_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
			return
		}
		if content.Direct {
			rooms_direct_add(invited, room, string(event.SenderID()))
		}
		c.JSON(http.StatusOK, map[string]any{"event": json.RawMessage(signed.JSON())})
		return
	}
	name := ""
	for i := range stripped {
		if stripped[i].Type() == "m.room.name" {
			var content struct {
				Name string `json:"name"`
			}
			json.Unmarshal(stripped[i].Content(), &content)
			name = content.Name
		}
	}
	// Each sender's invitation to a room is kept and told, beside any other
	// sender's: for a room this server is not in, nothing here says which
	// sender is in it, so none displaces another, the first no more than a
	// later one. Each sender alone may withdraw their own (rooms_withdrawn);
	// a join is tried through each's server after the room's own, and a
	// decline goes through each (rooms_through, rooms_leave). A new one is
	// never refused for the others held: past a bound, the oldest of the
	// server holding the most goes (rooms_invite_keep).
	if err := rooms_invite_keep(room, invited, string(request.RoomVersion()), string(event.SenderID()), string(signed.JSON()), json_encode(stripped)); err != nil {
		warn("Matrix invitation %s to %s not kept: %v", id, room, err)
		federation_error(c, http.StatusInternalServerError, "M_UNKNOWN", "internal error")
		return
	}
	clients_pending(room, invited, spec.Invite, string(r.Origin()), "")
	if content.Direct {
		rooms_direct_add(invited, room, string(event.SenderID()))
	}
	invite := map[string]any{"kind": "invite", "conversation": room, "from": string(event.SenderID()), "name": name, "direct": content.Direct}
	if standin != nil && account == "" {
		invite["to"] = row_string(standin, "entity")
		bridge_inbound(user, room, []map[string]any{invite})
	} else {
		rooms_inbound(user, account, []map[string]any{invite})
	}
	c.JSON(http.StatusOK, map[string]any{"event": json.RawMessage(signed.JSON())})
}

// rooms_invites_maximum bounds the invitations kept for one user to rooms no
// one here is in, across them all, and rooms_invites_server those of them
// from one server, the sender's, whose signature an invitation carries: a
// server may name any room and any sender of its own, and a sync lists every
// invitation held (clients_memberships).
const (
	rooms_invites_maximum = 128
	rooms_invites_server  = 32
)

// rooms_invitation is an invitation held, by its room and its sender.
type rooms_invitation struct {
	room   string
	sender string
}

// rooms_invite_keep keeps a sender's invitation of a user to a room no one
// here is in: in place of the sender's own earlier one to the room, which
// keeps when it was first seen (created), or beside the others. A new one is
// never refused for those held: room is made for it by putting out the
// oldest of its own server's where that server holds rooms_invites_server of
// the user's, else, where the user holds rooms_invites_maximum, the oldest of
// the server holding the most of them, of those holding as many the one
// first seen latest. So a server fills its own share and then displaces only
// its own, an invitation first seen, which a join asks before later ones
// (rooms_through), outlasts those that come after it from servers holding as
// many, and no server displaces another's while it holds fewer. A user left
// invited to a room no more by one put out is told (rooms_invite_gone).
func rooms_invite_keep(room string, user string, version string, sender string, body string, state string) error {
	out, err := rooms_invite_store(room, user, version, sender, body, state)
	for _, gone := range out {
		if others, failure := networks_database().exists("select 1 from invites where room=? and user=?", gone.room, user); failure == nil && !others {
			rooms_invite_gone(gone.room, user, gone.sender, "")
		}
	}
	return err
}

// rooms_invite_store is rooms_invite_keep's change to the invitations held,
// one invitation at a time, answering those it put out.
func rooms_invite_store(room string, user string, version string, sender string, body string, state string) ([]rooms_invitation, error) {
	held := lock("rooms invites")
	held.Lock()
	defer held.Unlock()
	db := networks_database()
	server := sender[strings.IndexByte(sender, ':')+1:]
	var out []rooms_invitation
	for {
		row, err := db.row("select count(*) as total, coalesce(sum(substr(sender, instr(sender, ':') + 1)=?), 0) as own, coalesce(sum(room=? and sender=?), 0) as kept from invites where user=?", server, room, sender, user)
		if err != nil {
			return out, err
		}
		displaced := ""
		switch {
		case row_int(row, "kept") > 0:
		case row_int(row, "own") >= rooms_invites_server:
			displaced = server
		case row_int(row, "total") >= rooms_invites_maximum:
			most, err := db.row("select substr(sender, instr(sender, ':') + 1) as server from invites where user=? group by server order by count(*) desc, min(created) desc, server limit 1", user)
			if err != nil {
				return out, err
			}
			displaced = row_string(most, "server")
		}
		if displaced == "" {
			break
		}
		gone, err := db.row("select room, sender from invites where user=? and substr(sender, instr(sender, ':') + 1)=? order by created, room, sender limit 1", user, displaced)
		if err != nil {
			return out, err
		}
		if gone == nil {
			break
		}
		if err := db.exec_e("delete from invites where room=? and user=? and sender=?", row_string(gone, "room"), user, row_string(gone, "sender")); err != nil {
			return out, err
		}
		out = append(out, rooms_invitation{room: row_string(gone, "room"), sender: row_string(gone, "sender")})
	}
	return out, db.exec_e("insert into invites (room, user, version, sender, body, state, created) values (?, ?, ?, ?, ?, ?, ?) on conflict(room, user, sender) do update set version=excluded.version, body=excluded.body, state=excluded.state",
		room, user, version, sender, body, state, now())
}

// rooms_invite_gone tells a user invited to a room no one here is in, by no
// invitation now held, that they are invited no more: their syncs leave the
// room, shown by a leave where there is one, and their apps are told they
// left it, or, for a stand-in, the member it stands for is told its
// invitation from the sender went.
func rooms_invite_gone(room string, user string, sender string, shown string) {
	clients_pending(room, user, spec.Leave, "", shown)
	if found, account := federation_user(user); found != nil {
		linked_inbound(found, account, "matrix", []map[string]any{{"kind": "room", "conversation": room, "left": true}})
	} else if standin := bridge_standin_of(user); standin != nil {
		// A stand-in's invitation was handed on for the member it stands
		// for, and so is its end.
		bridge_inbound(user_by_uid(row_string(standin, "user")), room, []map[string]any{{"kind": "invite", "conversation": room, "to": row_string(standin, "entity"), "from": sender, "left": true}})
	}
}

// A rooms_judge decides which events of a room a server may read, for one
// answer of many events (a page of backfill or get_missing_events). The
// answer depends only on the state an event is read against and the room's
// state now, and the events between two changes of a room's state are read
// against the same one, so each is decided once: the state now read once a
// room, and an event that changes no state answered as the others of its
// snapshot were. An accepted state event is read against the state it makes,
// which it alone has, so it is always decided afresh.
type rooms_judge struct {
	server spec.ServerName
	rooms  map[string]*rooms_judged
}

// rooms_judged is what a judge holds of one room: its state now, whether the
// server has someone joined in it (read when first needed), and the answers
// for events that change no state, by the snapshot they are read against (0
// for the state now, where none is kept).
type rooms_judged struct {
	current rooms_state
	joined  *bool
	answers map[int64]bool
}

func rooms_judging(server spec.ServerName) *rooms_judge {
	return &rooms_judge{server: server, rooms: map[string]*rooms_judged{}}
}

func (j *rooms_judge) visible(event gomatrixserverlib.PDU) bool {
	room := event.RoomID().String()
	r := j.rooms[room]
	if r == nil {
		r = &rooms_judged{current: rooms_current_view(room), answers: map[int64]bool{}}
		j.rooms[room] = r
	}
	row, _ := networks_database().row("select type, key, rejected, before from events where id=?", event.EventID())
	before := row_int(row, "before")
	if before < 0 {
		before = 0
	}
	key, keyed := row["key"].(string)
	changes := before > 0 && keyed && row_int(row, "rejected") == 0
	if !changes {
		if answer, ok := r.answers[before]; ok {
			return answer
		}
	}
	at := r.current
	if before > 0 {
		at = rooms_snapshot_view(before)
	}
	if changes {
		at = maps.Clone(at)
		at[rooms_key(row_string(row, "type"), key)] = event.EventID()
	}
	answer := j.decide(r, at)
	if !changes {
		r.answers[before] = answer
	}
	return answer
}

// decide is the rule: world-readable history to anyone; otherwise to a server
// with someone joined at the event, or invited where the history is shared
// with the invited, or, where it is shared, joined now.
func (j *rooms_judge) decide(r *rooms_judged, at rooms_state) bool {
	visibility := "shared"
	if id := at[rooms_key(spec.MRoomHistoryVisibility, "")]; id != "" {
		if e := rooms_event(id); e != nil {
			if value, err := e.HistoryVisibility(); err == nil {
				visibility = string(value)
			}
		}
	}
	if visibility == "world_readable" {
		return true
	}
	if rooms_present(at, j.server, spec.Join) || (visibility == "invited" && rooms_present(at, j.server, spec.Join, spec.Invite)) {
		return true
	}
	if visibility != "shared" {
		return false
	}
	if r.joined == nil {
		joined := rooms_present(r.current, j.server, spec.Join)
		r.joined = &joined
	}
	return *r.joined
}

// rooms_present says whether a server has a member in a state with one of
// some memberships, reading only its own members' memberships.
func rooms_present(state rooms_state, server spec.ServerName, memberships ...string) bool {
	var ids []any
	for key, id := range state {
		member, found := strings.CutPrefix(key, spec.MRoomMember+"\x00")
		if !found {
			continue
		}
		if user, err := spec.NewUserID(member, true); err == nil && user.Domain() == server {
			ids = append(ids, id)
		}
	}
	for _, membership := range rooms_memberships(ids) {
		if slices.Contains(memberships, membership) {
			return true
		}
	}
	return false
}

// rooms_hosting says whether a server has someone joined to a room now, which
// Synapse asks of a server before answering it for the room's events.
func rooms_hosting(c *gin.Context, room string, server spec.ServerName) bool {
	current, _ := rooms_current(room)
	if !slices.Contains(rooms_servers(current), string(server)) {
		federation_error(c, http.StatusForbidden, "M_FORBIDDEN", "Host not in room.")
		return false
	}
	return true
}

// rooms_seen is an event as a server is given it: whole where it may see it,
// redacted where it may not, as Synapse gives one, so the room's history
// still joins up.
func rooms_seen(judge *rooms_judge, event gomatrixserverlib.PDU) json.RawMessage {
	if judge.visible(event) {
		return event.JSON()
	}
	version, err := gomatrixserverlib.GetRoomVersion(event.Version())
	if err != nil {
		return nil
	}
	redacted, err := version.RedactEventJSON(event.JSON())
	if err != nil {
		return nil
	}
	return redacted
}

// rooms_serve_event answers one event of a room for a server in it.
func rooms_serve_event(c *gin.Context, r *fclient.FederationRequest, id string) {
	event := rooms_event(id)
	if event == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such event")
		return
	}
	if !rooms_hosting(c, event.RoomID().String(), r.Origin()) {
		return
	}
	c.JSON(http.StatusOK, map[string]any{"origin": string(r.Destination()), "origin_server_ts": int64(spec.AsTimestamp(time.Now())), "pdus": []json.RawMessage{rooms_seen(rooms_judging(r.Origin()), event)}})
}

// rooms_serve_state answers the state of a room before an event, as events or
// their ids, with its auth chain.
func rooms_serve_state(c *gin.Context, r *fclient.FederationRequest, room string, id string, ids bool) {
	if !rooms_hosting(c, room, r.Origin()) {
		return
	}
	event := rooms_event(id)
	row, _ := networks_database().row("select before from events where id=? and room=?", id, room)
	if event == nil || row == nil || row_int(row, "before") <= 0 {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such event")
		return
	}
	state := rooms_list(rooms_snapshot(row_int(row, "before")))
	chain := rooms_chain(state)
	if ids {
		c.JSON(http.StatusOK, map[string]any{"pdu_ids": rooms_ids(state), "auth_chain_ids": rooms_ids(chain)})
		return
	}
	c.JSON(http.StatusOK, map[string]any{"pdus": rooms_raw(state), "auth_chain": rooms_raw(chain)})
}

// rooms_ids is events' ids.
func rooms_ids(events []gomatrixserverlib.PDU) []string {
	out := make([]string, 0, len(events))
	for _, event := range events {
		out = append(out, event.EventID())
	}
	return out
}

// rooms_serve_auth answers an event's auth chain.
func rooms_serve_auth(c *gin.Context, r *fclient.FederationRequest, room string, id string) {
	if !rooms_hosting(c, room, r.Origin()) {
		return
	}
	event := rooms_event(id)
	if event == nil || event.RoomID().String() != room {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such event")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"auth_chain": rooms_raw(rooms_chain([]gomatrixserverlib.PDU{event}))})
}

// rooms_walk goes back through a room from events by their prev events,
// deepest first, to as many as asked for, stopping at those named. An event
// the asking server may not see is walked through, for it to be given
// redacted (rooms_seen).
func rooms_walk(room string, from []string, stop map[string]bool, limit int, depth int64, include bool) []gomatrixserverlib.PDU {
	seen := map[string]bool{}
	var out []gomatrixserverlib.PDU
	queue := slices.Clone(from)
	first := true
	for len(queue) > 0 && len(out) < limit {
		loaded := rooms_events(queue)
		var level []gomatrixserverlib.PDU
		for _, id := range queue {
			if seen[id] || stop[id] {
				continue
			}
			seen[id] = true
			if event := loaded[id]; event != nil && event.RoomID().String() == room && event.Depth() >= depth {
				level = append(level, event)
			}
		}
		sort.Slice(level, func(i int, j int) bool { return level[i].Depth() > level[j].Depth() })
		queue = nil
		for _, event := range level {
			if !first || include {
				if len(out) >= limit {
					break
				}
				out = append(out, event)
			}
			queue = append(queue, event.PrevEventIDs()...)
		}
		first = false
	}
	return out
}

// rooms_serve_missing answers the events between what a server has of a room
// and what it was sent.
func rooms_serve_missing(c *gin.Context, r *fclient.FederationRequest, room string) {
	var request fclient.MissingEvents
	if err := json.Unmarshal(r.Content(), &request); err != nil {
		federation_error(c, http.StatusBadRequest, "M_BAD_JSON", "not a request for missing events")
		return
	}
	if !rooms_hosting(c, room, r.Origin()) {
		return
	}
	limit := request.Limit
	if limit <= 0 {
		limit = 10
	}
	stop := map[string]bool{}
	for _, id := range request.EarliestEvents {
		stop[id] = true
	}
	events := rooms_walk(room, request.LatestEvents, stop, min(limit, 100), int64(request.MinDepth), false)
	slices.Reverse(events)
	c.JSON(http.StatusOK, map[string]any{"events": rooms_given(r.Origin(), events)})
}

// rooms_serve_backfill answers a room's past before the events named.
func rooms_serve_backfill(c *gin.Context, r *fclient.FederationRequest, room string, from []string, limit string) {
	if !rooms_hosting(c, room, r.Origin()) {
		return
	}
	count, _ := strconv.Atoi(limit)
	if count <= 0 {
		count = 10
	}
	events := rooms_walk(room, from, map[string]bool{}, min(count, 100), 0, true)
	c.JSON(http.StatusOK, map[string]any{"origin": string(r.Destination()), "origin_server_ts": int64(spec.AsTimestamp(time.Now())), "pdus": rooms_given(r.Origin(), events)})
}

// rooms_given is events as a server is given them (rooms_seen).
func rooms_given(server spec.ServerName, events []gomatrixserverlib.PDU) []json.RawMessage {
	judge := rooms_judging(server)
	out := make([]json.RawMessage, 0, len(events))
	for _, event := range events {
		if raw := rooms_seen(judge, event); raw != nil {
			out = append(out, raw)
		}
	}
	return out
}

// rooms_nearest is the event of a room held here nearest a time on one side
// of it, of those its timeline holds that a judge lets its user read, every
// one where there is no judge: the first at or after it, or the last at or
// before it, the earlier or later in the room's order where several share a
// time. The events are read by their time from the index on it, a page at a
// time, and for a user no more than clients_scan of them: past that, none is
// found here.
func rooms_nearest(room string, when int64, forward bool, judge *clients_judge) gomatrixserverlib.PDU {
	ceiling := int64(clients_unbounded)
	if judge != nil {
		ceiling = judge.ceiling
	}
	// From the time asked, on in the direction asked, each page going on from
	// the time and position the last ended at.
	compare, order := ">", "asc"
	if !forward {
		compare, order = "<", "desc"
	}
	db := networks_database()
	moment, position := when, int64(-clients_unbounded-1)
	if !forward {
		position = clients_unbounded + 1
	}
	for read := 0; read < clients_scan; {
		page := min(clients_scan-read, 100)
		rows, _ := db.rows("select s.position, e.id, e.ts, e.type, e.key, e.rejected, e.before, e.withheld from events e join stream s on s.event=e.id where e.room=? and e.ts"+compare+"=? and (e.ts"+compare+"? or s.position"+compare+"?) and s.position<=? order by e.ts "+order+", s.position "+order+" limit ?", room, moment, moment, position, ceiling, page)
		for _, row := range rows {
			read++
			moment, position = row_int(row, "ts"), row_int(row, "position")
			id := row_string(row, "id")
			if judge == nil || judge.decide(position, id, row_string(row, "type"), row["key"], row_int(row, "before"), row_int(row, "rejected") != 0, row_int(row, "withheld") != 0) {
				return rooms_event(id)
			}
		}
		if len(rows) < page {
			break
		}
	}
	return nil
}

// rooms_nearest_remote asks the servers in a room for its event nearest a
// time, each in turn until one answers, and takes in the history before it
// for paging from it, answering it where it is then held.
func rooms_nearest_remote(ctx context.Context, room string, when int64, forward bool) gomatrixserverlib.PDU {
	local := rooms_local(room)
	version := rooms_version(room)
	if local == "" || version == nil {
		return nil
	}
	direction := "b"
	if forward {
		direction = "f"
	}
	current, _ := rooms_current(room)
	for _, server := range rooms_servers(current) {
		var answer struct {
			Event string `json:"event_id"`
		}
		path := "/_matrix/federation/v1/timestamp_to_event/" + url.PathEscape(room) + "?ts=" + strconv.FormatInt(when, 10) + "&dir=" + direction
		if err := federation_get(ctx, local, server, path, &answer); err != nil || answer.Event == "" {
			continue
		}
		if rooms_event(answer.Event) == nil {
			rooms_older(ctx, local, spec.ServerName(server), room, "", []string{answer.Event})
		}
		if event := rooms_event(answer.Event); event != nil {
			return event
		}
	}
	return nil
}

// rooms_serve_nearest answers a server in a room with its event nearest a
// time, as held here.
func rooms_serve_nearest(c *gin.Context, r *fclient.FederationRequest, room string) {
	if !rooms_hosting(c, room, r.Origin()) {
		return
	}
	when, err := strconv.ParseInt(c.Query("ts"), 10, 64)
	if err != nil {
		federation_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "not a time")
		return
	}
	found := rooms_nearest(room, when, c.DefaultQuery("dir", "f") == "f", nil)
	if found == nil {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no event at that time")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"event_id": found.EventID(), "origin_server_ts": int64(found.OriginServerTS())})
}

// rooms_serve_profile answers the name and picture one of this server's users
// goes by.
func rooms_serve_profile(c *gin.Context, address string, field string) {
	// A user id naming no valid server is a bad request, as Synapse has it.
	if _, err := spec.NewUserID(address, true); err != nil {
		federation_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "not a user id")
		return
	}
	name, avatar, found := rooms_profile_local(address)
	if !found {
		federation_error(c, http.StatusNotFound, "M_NOT_FOUND", "no such user")
		return
	}
	profile := map[string]any{}
	if (field == "" || field == "displayname") && name != "" {
		profile["displayname"] = name
	}
	if (field == "" || field == "avatar_url") && avatar != "" {
		profile["avatar_url"] = avatar
	}
	c.JSON(http.StatusOK, profile)
}

// === Messages as objects ===

// rooms_object_create sends a message as a hosted account to the room the
// object names, once per key.
func rooms_object_create(ctx context.Context, h *matrix_hosted, object map[string]any, key string) (map[string]any, error) {
	room, _ := object["conversation"].(string)
	if !strings.HasPrefix(room, "!") {
		return nil, fmt.Errorf("a message needs the room it goes to")
	}
	content, err := matrix_content(object)
	if err != nil {
		return nil, err
	}
	id, err := rooms_message(ctx, h.id, h.address, room, matrix_type(object), content, key)
	if err != nil {
		return nil, err
	}
	signals_presence_told(h, signals_renewed)
	return map[string]any{"id": id, "url": "https://matrix.to/#/" + room + "/" + id, "data": content}, nil
}

// rooms_object_update sends a new version of a message the hosted account
// sent.
func rooms_object_update(ctx context.Context, h *matrix_hosted, id string, object map[string]any) (map[string]any, error) {
	room, _ := object["conversation"].(string)
	text, _ := object["content"].(string)
	if !strings.HasPrefix(room, "!") || text == "" {
		return nil, fmt.Errorf("an edit needs the room and the new text")
	}
	original := rooms_event(id)
	if original == nil || original.RoomID().String() != room || string(original.SenderID()) != h.address {
		return nil, fmt.Errorf("not a message the account sent there")
	}
	content := map[string]any{
		"msgtype":       "m.text",
		"body":          "* " + text,
		"m.new_content": map[string]any{"msgtype": "m.text", "body": text},
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": id},
	}
	edit, err := rooms_message(ctx, h.id, h.address, room, "m.room.message", content, "")
	if err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "url": "https://matrix.to/#/" + room + "/" + id, "data": map[string]any{"edit": edit}}, nil
}

// rooms_object_delete redacts a message of a room as the hosted account.
func rooms_object_delete(ctx context.Context, h *matrix_hosted, id string, room string) error {
	if !strings.HasPrefix(room, "!") {
		return fmt.Errorf("a redaction needs the room")
	}
	target := rooms_event(id)
	if target == nil || target.RoomID().String() != room {
		return nil
	}
	if target.Redacted() {
		return nil
	}
	if rooms_membership(room, h.address) != spec.Join {
		return fmt.Errorf("not in the room")
	}
	_, err := rooms_send_redaction(ctx, room, h.address, id)
	return err
}
