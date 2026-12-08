// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix signals
//
// The ephemeral events of the Matrix engine (the federation plan, phase 24):
// who is typing, how far someone has read, and presence. What another server
// sends of its own users reaches the apps of the accounts here that share a
// room with them, as the conversation events of phase 23; what a hosted
// account does goes to every other server in its rooms, unless the user's
// switches keep it back. Presence is told when the user's changes, and told
// again with the account's own traffic once twenty minutes have passed, since
// other servers forget a presence they have not heard of in half an hour;
// nothing is sent for an account that does nothing.

package main

import (
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// signals_typing_held is how long the engine shows the user typing without a
// fresh word from the app, before telling the room they stopped.
var signals_typing_held = 10 * time.Second

// signals_presence_renewed is how long a presence told stands before the
// account's own traffic tells it again.
const signals_presence_renewed = 20 * 60

// signals_pushes bounds the people one presence event from another server is
// read for.
const signals_pushes = 100

// signals_message_maximum bounds the status text kept of someone elsewhere,
// in bytes, as Mochi bounds its own users'.
const signals_message_maximum = 200

// signals_tables makes the engine's presence table: whether each hosted
// account shows the user's presence, what it last told, and when.
func signals_tables(db *DB) {
	db.exec("create table if not exists presence (account text not null primary key, hidden integer not null default 0, shown text not null default '', told integer not null default 0)")
}

// signals_receive takes an ephemeral event another server sent, about its own
// users only, and queues it for the accounts here it concerns.
func signals_receive(origin spec.ServerName, raw json.RawMessage, out *rooms_outbox) {
	var edu struct {
		Type    string          `json:"edu_type"`
		Content json.RawMessage `json:"content"`
	}
	if json.Unmarshal(raw, &edu) != nil {
		return
	}
	// Of the server's own users, and of none the owner blocks.
	theirs := func(user string) bool {
		id, err := spec.NewUserID(user, true)
		return err == nil && id.Domain() == origin && !server_blocked(user)
	}
	switch edu.Type {
	case "m.direct_to_device":
		var message struct {
			Sender string `json:"sender"`
		}
		if json.Unmarshal(edu.Content, &message) == nil && server_blocked(message.Sender) {
			return
		}
		keyring_receive(origin, edu.Type, edu.Content)
	case "m.device_list_update", "m.signing_key_update":
		keyring_receive(origin, edu.Type, edu.Content)
	case "m.typing":
		var typing struct {
			Room   string `json:"room_id"`
			User   string `json:"user_id"`
			Typing bool   `json:"typing"`
		}
		if json.Unmarshal(edu.Content, &typing) != nil || !theirs(typing.User) || rooms_membership(typing.Room, typing.User) != spec.Join || !rooms_acl_allows(typing.Room, origin) {
			return
		}
		typing_set(typing.Room, typing.User, typing.Typing, typing_remote)
		signals_tell(typing.Room, typing.User, out, map[string]any{"kind": "typing", "conversation": typing.Room, "from": typing.User, "typing": typing.Typing})
	case "m.receipt":
		var receipts map[string]map[string]map[string]struct {
			Events []string `json:"event_ids"`
			Data   struct {
				Time   int64  `json:"ts"`
				Thread string `json:"thread_id"`
			} `json:"data"`
		}
		if json.Unmarshal(edu.Content, &receipts) != nil {
			return
		}
		for room, kinds := range receipts {
			if !rooms_acl_allows(room, origin) {
				continue
			}
			for user, receipt := range kinds["m.read"] {
				if !theirs(user) || rooms_membership(room, user) != spec.Join || len(receipt.Events) == 0 {
					continue
				}
				if !receipts_set(room, user, "m.read", receipt.Data.Thread, receipt.Events[len(receipt.Events)-1], receipt.Data.Time) {
					continue
				}
				signals_tell(room, user, out, map[string]any{"kind": "receipt", "conversation": room, "from": user, "id": receipt.Events[len(receipt.Events)-1], "displayed": true})
			}
		}
	case "m.presence":
		var presence struct {
			Push []struct {
				User    string `json:"user_id"`
				State   string `json:"presence"`
				Message string `json:"status_msg"`
				Active  bool   `json:"currently_active"`
			} `json:"push"`
		}
		if json.Unmarshal(edu.Content, &presence) != nil {
			return
		}
		// Taken only of people sharing a joined room with an account here,
		// whom someone here is shown: a row kept for anyone a server names
		// would grow without end. What one event can make the server look
		// up, and the text kept, are bounded.
		hosted := map[string]bool{}
		for _, p := range presence.Push[:min(len(presence.Push), signals_pushes)] {
			if !theirs(p.User) || !signals_shared(p.User, hosted) {
				continue
			}
			p.Message = text_cut(p.Message, signals_message_maximum)
			status := "offline"
			switch p.State {
			case "online":
				status = "online"
			case "unavailable":
				status = "away"
			}
			state := p.State
			if state != "online" && state != "unavailable" {
				state = "offline"
			}
			clients_presence_record(p.User, state, p.Message, p.Active)
			event := map[string]any{"kind": "presence", "from": p.User, "status": status, "message": p.Message}
			for _, room := range signals_rooms(p.User) {
				signals_tell(room, p.User, out, event)
			}
		}
	}
}

// signals_rooms are the rooms someone is joined to that this server keeps:
// of those holding a membership event of theirs, the ones where the current
// state has them joined.
func signals_rooms(user string) []string {
	rows, _ := networks_database().rows("select distinct room as id from events where type='m.room.member' and key=?", user)
	var out []string
	for _, row := range rows {
		if room := row_string(row, "id"); rooms_membership(room, user) == spec.Join {
			out = append(out, room)
		}
	}
	return out
}

// signals_sharing is everyone who shares a joined room with someone, of the
// rooms this server keeps: whose presence they are shown, and who is shown
// theirs.
func signals_sharing(user string) map[string]bool {
	out := map[string]bool{}
	for _, room := range signals_rooms(user) {
		for member, membership := range rooms_members(rooms_current_view(room)) {
			if membership == spec.Join {
				out[member] = true
			}
		}
	}
	return out
}

// signals_shared says whether someone shares a joined room with an account
// here, hosted holding what is known of which rooms have one joined, for a
// caller asking of many people.
func signals_shared(user string, hosted map[string]bool) bool {
	for _, room := range signals_rooms(user) {
		here, asked := hosted[room]
		if !asked {
			here = rooms_local(room) != ""
			hosted[room] = here
		}
		if here {
			return true
		}
	}
	return false
}

// signals_departed forgets the presence of the people a membership the room
// took leaves sharing no joined room with an account here: the member, where
// they are another server's, or, where they were the last account here
// joined, the room's other members. Nothing here shows it any more, and
// rows kept for everyone once seen would only grow.
func signals_departed(event gomatrixserverlib.PDU) {
	if event.Type() != spec.MRoomMember || event.StateKey() == nil {
		return
	}
	if membership, _ := event.Membership(); membership == spec.Join {
		return
	}
	member := *event.StateKey()
	room := event.RoomID().String()
	domains := rooms_domains{}
	var people []string
	if !domains.local(member) {
		people = []string{member}
	} else if rooms_local(room) == "" {
		for other, membership := range rooms_members(rooms_current_view(room)) {
			if membership == spec.Join && !domains.local(other) {
				people = append(people, other)
			}
		}
	}
	hosted := map[string]bool{}
	db := networks_database()
	for _, person := range people {
		if !signals_shared(person, hosted) {
			db.exec("delete from presences where user=?", person)
		}
	}
}

// signals_tell queues an event for every account here joined to a room,
// other than the one it is about, each told once however many rooms they
// share.
func signals_tell(room string, about string, out *rooms_outbox, event map[string]any) {
	state, _ := rooms_current(room)
	members := rooms_members(state)
	var local []string
	for member, membership := range members {
		if membership == spec.Join && member != about {
			local = append(local, member)
		}
	}
	sort.Strings(local)
	domains := rooms_domains{}
	for _, member := range local {
		if !domains.local(member) {
			continue
		}
		user, account := federation_user(member)
		if user == nil {
			continue
		}
		if event["kind"] == "presence" && signals_queued(out.events[account], event) {
			continue
		}
		out.add(user, account, event)
	}
}

// signals_queued says whether the same presence is already queued.
func signals_queued(events []map[string]any, event map[string]any) bool {
	for _, e := range events {
		if e["kind"] == event["kind"] && e["from"] == event["from"] && e["status"] == event["status"] && e["message"] == event["message"] {
			return true
		}
	}
	return false
}

// === What the account does ===

var signals_timers = map[string]*time.Timer{}
var signals_timers_lock sync.Mutex

// signals_typing tells a room a hosted account is typing, or stopped: the
// other servers in it and the accounts here. Typing stands for a while
// without a fresh word, and then the room is told it stopped.
func signals_typing(h *matrix_hosted, room string, typing bool) {
	key := h.address + "\x00" + room
	signals_timers_lock.Lock()
	if timer := signals_timers[key]; timer != nil {
		timer.Stop()
		delete(signals_timers, key)
	}
	if typing {
		signals_timers[key] = time.AfterFunc(signals_typing_held, func() {
			signals_timers_lock.Lock()
			delete(signals_timers, key)
			signals_timers_lock.Unlock()
			signals_typing_send(h, room, false)
		})
	}
	signals_timers_lock.Unlock()
	signals_typing_send(h, room, typing)
}

func signals_typing_send(h *matrix_hosted, room string, typing bool) {
	if rooms_membership(room, h.address) != spec.Join {
		return
	}
	typing_set(room, h.address, typing, signals_typing_held)
	user, _ := spec.NewUserID(h.address, true)
	state, _ := rooms_current(room)
	federation_signal(rooms_servers(state), string(user.Domain()), "m.typing", map[string]any{"room_id": room, "user_id": h.address, "typing": typing})
	var out rooms_outbox
	signals_tell(room, h.address, &out, map[string]any{"kind": "typing", "conversation": room, "from": h.address, "typing": typing})
	out.flush()
}

// signals_read tells a room how far a hosted account has read it, where the
// user shares that: a read receipt for the event named, of the whole room
// where the thread is "", of its main timeline where it is "main", or of the
// thread whose root the thread names, which the specification holds apart.
func signals_read(h *matrix_hosted, room string, thread string, id string) {
	if rooms_membership(room, h.address) != spec.Join || rooms_event(id) == nil {
		return
	}
	receipts_set(room, h.address, "m.read", thread, id, time.Now().UnixMilli())
	user, _ := spec.NewUserID(h.address, true)
	state, _ := rooms_current(room)
	data := map[string]any{"ts": time.Now().UnixMilli()}
	if thread != "" {
		data["thread_id"] = thread
	}
	content := map[string]any{room: map[string]any{"m.read": map[string]any{h.address: map[string]any{"event_ids": []string{id}, "data": data}}}}
	federation_signal(rooms_servers(state), string(user.Domain()), "m.receipt", content)
	var out rooms_outbox
	signals_tell(room, h.address, &out, map[string]any{"kind": "receipt", "conversation": room, "from": h.address, "id": id, "displayed": true})
	out.flush()
}

// signals_share records whether a hosted account shows the user's presence,
// and tells its rooms what it now shows.
func signals_share(h *matrix_hosted, shared bool) {
	hidden := 0
	if !shared {
		hidden = 1
	}
	networks_database().exec("insert into presence (account, hidden) values (?, ?) on conflict(account) do update set hidden=excluded.hidden", h.id, hidden)
	signals_presence_told(h, signals_changed)
}

// signals_presence_told tells a hosted account's rooms its presence
// (signals_presence) in turn with the user's other tellings to Matrix
// (presence_tell).
func signals_presence_told(h *matrix_hosted, when int) {
	presence_tell(h.user.UID, "signals", func() {
		// The account as it stands when its turn comes: one removed
		// meanwhile is not told of, as its presence was forgotten with it
		// (clients_forget) for the next account at the address.
		if current := matrix_hosted_of(h.user, account_hosted_get(h.user, h.id)); current == nil || current.address != h.address {
			return
		}
		signals_presence(h, when)
	})
}

// When signals_presence tells: when what is shown changes, with the account's
// own traffic once what was told is twenty minutes old too, or always, on
// joining a room whose servers have not heard it.
const (
	signals_changed = iota
	signals_renewed
	signals_always
)

// signals_presence tells every server sharing a room with a hosted account
// the presence it shows: the user's status in Mochi and its text, or offline
// where they do not share it, or are closing their account, being restored or
// suspended, when nothing of them is published (user_quiet).
func signals_presence(h *matrix_hosted, when int) {
	db := networks_database()
	row, _ := db.row("select hidden, shown, told from presence where account=?", h.id)
	status, message := "offline", ""
	if row_int(row, "hidden") == 0 && !user_quiet_now(h.user.UID) {
		var connections []presence_connection
		status, _, connections = presence_user(h.user.UID)
		for _, c := range connections {
			if c.Status == status && c.Message != "" {
				message = c.Message
			}
		}
	}
	shown := matrix_presence(status) + "\n" + message
	stale := now()-row_int(row, "told") >= signals_presence_renewed
	if row != nil && row_string(row, "shown") == shown && (when == signals_changed || (when == signals_renewed && !stale)) {
		return
	}
	db.exec("insert into presence (account, shown, told) values (?, ?, ?) on conflict(account) do update set shown=excluded.shown, told=excluded.told", h.id, shown, now())
	presence := map[string]any{"user_id": h.address, "presence": matrix_presence(status), "currently_active": status == "online", "last_active_ago": 0}
	if message != "" && status != "offline" {
		presence["status_msg"] = message
	}
	clients_presence_record(h.address, matrix_presence(status), presence_message(message, status), status == "online")
	user, _ := spec.NewUserID(h.address, true)
	rooms := signals_rooms(h.address)
	var states []rooms_state
	for _, room := range rooms {
		state, _ := rooms_current(room)
		states = append(states, state)
	}
	federation_signal(rooms_servers(states...), string(user.Domain()), "m.presence", map[string]any{"push": []any{presence}})
	event := map[string]any{"kind": "presence", "from": h.address, "status": status, "message": message}
	var out rooms_outbox
	for _, room := range rooms {
		signals_tell(room, h.address, &out, event)
	}
	out.flush()
}

// presence_message is the status text shown with a presence: none offline.
func presence_message(message string, status string) string {
	if status == "offline" {
		return ""
	}
	return message
}

// signals_presence_notify tells the rooms of a user's hosted Matrix accounts
// that their presence may have changed: a suspended user's too, as offline,
// since what is told is done to their accounts, not by them (user_held).
func signals_presence_notify(uid string) {
	user := user_held(uid)
	if user == nil {
		return
	}
	rows, _ := networks_database().rows("select id from actors where user=? and network='matrix' and deleted=0", uid)
	for _, row := range rows {
		if h := matrix_hosted_of(user, account_hosted_get(user, row_string(row, "id"))); h != nil {
			signals_presence(h, signals_changed)
		}
	}
}

// === What clients are told ===
//
// Who is typing in each room is held in memory, each until a time; each
// change moves typing_count on, the position the clients' syncs count it in.
// Read receipts are kept, each at a new position as it moves.

// typing_remote is how long another server's word that someone types stands
// without a fresh one.
const typing_remote = 30 * time.Second

var typing_rooms = map[string]map[string]time.Time{}
var typing_count int64
var typing_lock sync.Mutex

// typing_changes is each room's typing's latest change, by position.
var typing_changes = map[string]int64{}

// typing_set records that someone types in a room, until a time, or stopped.
func typing_set(room string, user string, typing bool, held time.Duration) {
	typing_lock.Lock()
	people := typing_rooms[room]
	if people == nil {
		people = map[string]time.Time{}
		typing_rooms[room] = people
	}
	_, was := people[user]
	if typing {
		people[user] = time.Now().Add(held)
	} else {
		delete(people, user)
	}
	if typing != was {
		typing_count++
		typing_changes[room] = typing_count
		typing_woken[room] = typing_count
	}
	typing_lock.Unlock()
	// A renewal changes nothing a sync shows.
	if typing != was {
		clients_wake_room(room, user)
	}
	if typing {
		time.AfterFunc(held, func() { typing_expired(room) })
	}
}

// typing_woken is, by room, the typing position the room's syncs were last
// woken for.
var typing_woken = map[string]int64{}

// typing_expired ends the typing that has run out in a room and wakes the
// room's syncs to show it, which no one else would: also when a sync's own
// read of the room ended it first, which shows it to that sync alone.
func typing_expired(room string) {
	typing_users(room)
	typing_lock.Lock()
	changed := typing_changes[room] > typing_woken[room]
	if changed {
		typing_woken[room] = typing_changes[room]
	}
	typing_lock.Unlock()
	if changed {
		clients_wake_room(room)
	}
}

// typing_users is who types in a room now.
func typing_users(room string) []string {
	typing_lock.Lock()
	defer typing_lock.Unlock()
	users := []string{}
	for user, until := range typing_rooms[room] {
		if time.Now().Before(until) {
			users = append(users, user)
		} else {
			delete(typing_rooms[room], user)
			typing_count++
			typing_changes[room] = typing_count
		}
	}
	sort.Strings(users)
	return users
}

// typing_position is typing's position now.
func typing_position() int64 {
	typing_lock.Lock()
	defer typing_lock.Unlock()
	return typing_count
}

// receipts_set records how far someone has read a room, of a kind - m.read,
// or m.read.private, which only their own clients see - in a thread or the
// whole room, at a new position, and says whether it did. The event read and
// the thread, where one other than the main timeline is named, must be events
// of the room: each thread is a row every member is sent on each full sync,
// which a client or another server naming threads at will could add without
// end.
func receipts_set(room string, user string, kind string, thread string, event string, ts int64) bool {
	if !receipts_names(room, event) || !receipts_threaded(room, thread) {
		return false
	}
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	db := networks_database()
	db.exec("delete from receipts where room=? and user=? and type=? and thread=?", room, user, kind, thread)
	db.exec("insert into receipts (room, user, type, thread, event, ts) values (?, ?, ?, ?, ?, ?)", room, user, kind, thread, event, ts)
	clients_wake_room(room, user)
	return true
}

// receipts_threaded says whether a receipt may name a thread of a room: none,
// for the whole room, the main timeline ("main"), kept apart from it as the
// specification has them, or a thread's root, an event of the room.
func receipts_threaded(room string, thread string) bool {
	return thread == "" || thread == "main" || receipts_names(room, thread)
}

// receipts_names says whether an id names an event of a room held here: no
// longer than an identifier may be, as the specification bounds them.
func receipts_names(room string, id string) bool {
	if id == "" || len(id) > 255 {
		return false
	}
	found, _ := networks_database().exists("select 1 from events where id=? and room=?", id, room)
	return found
}
