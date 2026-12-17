// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix clients' rooms
//
// What a Matrix client does in rooms (the federation plan, phase 28): makes,
// joins, knocks on, leaves and upgrades them, changes their state, sends and
// redacts, reads their history, marks what it has read, names them in the
// directory and walks the spaces they make. Each act is the account's, built
// by the room engine (rooms.go) as chat's are, and what a client sends is
// told to the account's own chat as the account's message.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// clients_history_maximum bounds how many events one page of a room's
// history holds.
const clients_history_maximum = 100

// clients_unbounded is the ceiling of a window with no end, one short of the
// largest position so the position after it is one too.
const clients_unbounded = math.MaxInt64 - 1

// === Events as clients see them ===

// clients_event is an event as a client sees it: with its room where the
// answer is not already the room's, its age, the state it replaced, what
// redacted it, and the transaction that sent it where the device asking is
// the one that sent it.
func clients_event(event gomatrixserverlib.PDU, viewer string, device string, room bool) map[string]any {
	var content any
	json.Unmarshal(event.Content(), &content)
	if content == nil {
		content = map[string]any{}
	}
	sender := string(event.SenderID())
	out := map[string]any{
		"type":             event.Type(),
		"content":          content,
		"sender":           sender,
		"origin_server_ts": int64(event.OriginServerTS()),
		"event_id":         event.EventID(),
	}
	if room {
		out["room_id"] = event.RoomID().String()
	}
	unsigned := map[string]any{"age": max(int64(0), time.Now().UnixMilli()-int64(event.OriginServerTS()))}
	if key := event.StateKey(); key != nil {
		out["state_key"] = *key
		if previous := clients_previous(event); previous != nil {
			var before any
			json.Unmarshal(previous.Content(), &before)
			unsigned["prev_content"] = before
			unsigned["replaces_state"] = previous.EventID()
			unsigned["prev_sender"] = string(previous.SenderID())
		}
	}
	if redacts := event.Redacts(); redacts != "" {
		out["redacts"] = redacts
	}
	if event.Redacted() {
		if because := clients_redaction(event); because != nil {
			unsigned["redacted_because"] = clients_event(because, viewer, "", room)
		}
	}
	if sender == viewer && device != "" {
		if transaction := clients_transaction(viewer, event.EventID(), device); transaction != "" {
			unsigned["transaction_id"] = transaction
		}
	}
	out["unsigned"] = unsigned
	return out
}

// clients_events is a list of events as clients see them.
func clients_events(events []gomatrixserverlib.PDU, viewer string, device string, room bool) []map[string]any {
	out := make([]map[string]any, 0, len(events))
	for _, event := range events {
		out = append(out, clients_event(event, viewer, device, room))
	}
	return out
}

// clients_previous is the state event a state event replaced, or nil.
func clients_previous(event gomatrixserverlib.PDU) gomatrixserverlib.PDU {
	id := rooms_replaced(event)
	if id == "" || id == event.EventID() {
		return nil
	}
	return rooms_event(id)
}

// clients_redaction is the redaction applied to an event, or nil: the first
// of those naming it whose sender may redact it in the state before it, as
// rooms_redact and rooms_redact_late apply them.
func clients_redaction(event gomatrixserverlib.PDU) gomatrixserverlib.PDU {
	room := event.RoomID().String()
	version := rooms_version(room)
	if version == nil {
		return nil
	}
	for _, redaction := range rooms_redactions(room, event.EventID()) {
		row, _ := networks_database().row("select before from events where id=?", redaction.EventID())
		if rooms_redactable(version, rooms_snapshot_view(row_int(row, "before")), string(redaction.SenderID()), event, true) {
			return redaction
		}
	}
	return nil
}

// clients_redacts is the event a redaction names, in its content from room
// version 11 and beside it before.
func clients_redacts(redaction gomatrixserverlib.PDU) string {
	if target := redaction.Redacts(); target != "" {
		return target
	}
	var content struct {
		Redacts string `json:"redacts"`
	}
	json.Unmarshal(redaction.Content(), &content)
	return content.Redacts
}

// clients_transaction is the transaction an account's device sent an event
// by, or "".
func clients_transaction(account string, event string, device string) string {
	db := clients_database(account)
	if db == nil {
		return ""
	}
	defer db.close()
	row, _ := db.row("select key from sent where event=? and key like ?", event, "client|"+device+"|%")
	return strings.TrimPrefix(row_string(row, "key"), "client|"+device+"|")
}

// === Who sees what ===

// clients_memberships is every room a user has a membership in, as the room
// engine holds it, and the invitations other servers sent.
func clients_memberships(user string) map[string]string {
	out := map[string]string{}
	rows, _ := networks_database().rows("select distinct room from events where type='m.room.member' and key=? and outlier=0", user)
	for _, row := range rows {
		room := row_string(row, "room")
		if membership := rooms_membership(room, user); membership != "" {
			out[room] = membership
		}
	}
	invites, _ := networks_database().rows("select room from invites where user=?", user)
	for _, row := range invites {
		if room := row_string(row, "room"); out[room] == "" || out[room] == spec.Leave {
			out[room] = spec.Invite
		}
	}
	// A knock through another server waits there; an invitation declined
	// or a knock withdrawn there leaves the room left.
	var pending []map[string]any
	if db := clients_database(user); db != nil {
		pending, _ = db.rows("select room, kind from pending where user=? and kind in ('knock', 'leave')", user)
		db.close()
	}
	for _, row := range pending {
		room := row_string(row, "room")
		switch row_string(row, "kind") {
		case "knock":
			if out[room] == "" || out[room] == spec.Leave {
				out[room] = "knock"
			}
		case "leave":
			if out[room] == "" {
				out[room] = spec.Leave
			}
		}
	}
	return out
}

// clients_pending records where a user stands with a room this server is
// not in - invited to it, knocking on it, or having declined or withdrawn -
// at a new position, so their syncs are told.
func clients_pending(room string, user string, kind string, server string, state string) {
	db := clients_database(user)
	if db == nil {
		return
	}
	defer db.close()
	db.exec("insert or replace into pending (room, user, kind, server, state, created) values (?, ?, ?, ?, ?, ?)", room, user, kind, server, state, now())
	clients_wake(user)
}

// clients_leaving is a leave of a room as a user's syncs give it once this
// server keeps nothing of the room: the event, shown as at the leaving.
func clients_leaving(event gomatrixserverlib.PDU, user string) string {
	return json_encode([]any{clients_event(event, user, "", false)})
}

// clients_scan bounds how many events of a room's timeline one request reads
// looking for those its user may see: a page read short of it ends where the
// reading stopped, for the next page to go on from.
var clients_scan = 1000

// A clients_judge decides which events of a room one user may read, as the
// specification has it: what was world readable to anyone; otherwise an
// event at which they were joined, or invited where the room shared its
// history with the invited, or, where it shared it with members, one before a
// join of theirs; and their own membership events. One who left reads
// nothing past their leaving. The visibility and their membership are read
// from the state at each event, which the events between two changes of the
// room's state share, so each snapshot is read once; an accepted state event
// is read against the state it makes, as Synapse reads it. The past fetched
// from other servers, below the timeline, has no state kept, and is read
// against the room's visibility now as of someone who was not joined.
type clients_judge struct {
	room    string
	user    string
	join    int64
	joined  bool
	ceiling int64
	seen    map[int64]clients_standing
}

// A clients_standing is a room's history visibility at an event and the
// user's membership there.
type clients_standing struct {
	visibility string
	membership string
}

// clients_judging is a judge of a room's events for a user: their latest
// join, and their leaving where they left.
func clients_judging(room string, user string) *clients_judge {
	j := &clients_judge{room: room, user: user, ceiling: clients_unbounded, seen: map[int64]clients_standing{}}
	rows, _ := networks_database().rows("select s.position, e.membership from stream s join events e on e.id=s.event where s.room=? and e.type='m.room.member' and e.key=? order by s.position", room, user)
	for _, row := range rows {
		if row_string(row, "membership") == spec.Join {
			j.join, j.joined = row_int(row, "position"), true
		}
	}
	switch rooms_membership(room, user) {
	case spec.Leave, spec.Ban:
		if len(rows) > 0 {
			j.ceiling = row_int(rows[len(rows)-1], "position")
		}
	}
	return j
}

// clients_visibility is the history visibility a room's history visibility
// event sets, shared where there is none.
func clients_visibility(id string) string {
	if id == "" {
		return "shared"
	}
	if event := rooms_event(id); event != nil {
		if value, err := event.HistoryVisibility(); err == nil {
			return string(value)
		}
	}
	return "shared"
}

// clients_standing_in is the history visibility in a room's state and a
// user's membership there.
func clients_standing_in(state rooms_state, user string) clients_standing {
	out := clients_standing{visibility: clients_visibility(state[rooms_key(spec.MRoomHistoryVisibility, "")])}
	if id := state[rooms_key(spec.MRoomMember, user)]; id != "" {
		row, _ := networks_database().row("select membership from events where id=?", id)
		out.membership = row_string(row, "membership")
	}
	return out
}

// readable says whether an event at a standing may be read by its user;
// joining says whether a join of theirs follows the event.
func (s clients_standing) readable(joining bool) bool {
	switch {
	case s.visibility == "world_readable", s.membership == spec.Join:
		return true
	case s.visibility == "invited" && s.membership == spec.Invite:
		return true
	case s.visibility == "shared" && joining:
		return true
	}
	return false
}

// standing is the visibility and the user's membership in a snapshot; where
// none is kept, the room's visibility now and no membership.
func (j *clients_judge) standing(snapshot int64) clients_standing {
	if snapshot <= 0 {
		return clients_standing{visibility: clients_visibility(rooms_current_view(j.room)[rooms_key(spec.MRoomHistoryVisibility, "")])}
	}
	return clients_standing_in(rooms_snapshot_view(snapshot), j.user)
}

// decide is the rule for an event at a position, kept with the state before
// it (0 where none is) and changing the state where it is an accepted state
// event. The state such an event makes differs, for the rule, from the state
// before it only where the event sets the visibility: one setting the user's
// own membership is theirs to read whatever it is. A redaction the server
// would not apply, marked withheld, is no one's to read (rooms_redact): a
// client applies every one it is given. The mark is read with the rest of
// the event's row, by the caller, so it is never read apart and lost to a
// read that failed.
func (j *clients_judge) decide(position int64, id string, kind string, key any, before int64, rejected bool, withheld bool) bool {
	if position > j.ceiling {
		return false
	}
	state, keyed := key.(string)
	if kind == spec.MRoomRedaction && !keyed && withheld {
		return false
	}
	if kind == spec.MRoomMember && keyed && state == j.user {
		return true
	}
	if before < 0 {
		before = 0
	}
	standing, found := j.seen[before]
	if !found {
		standing = j.standing(before)
		j.seen[before] = standing
	}
	if before > 0 && keyed && !rejected && kind == spec.MRoomHistoryVisibility && state == "" {
		standing.visibility = clients_visibility(id)
	}
	return standing.readable(j.joined && j.join > position)
}

// allows says whether the user may read a stored event at a position.
func (j *clients_judge) allows(position int64, id string) bool {
	row, _ := networks_database().row("select type, key, rejected, before, withheld from events where id=?", id)
	if row == nil {
		return false
	}
	return j.decide(position, id, row_string(row, "type"), row["key"], row_int(row, "before"), row_int(row, "rejected") != 0, row_int(row, "withheld") != 0)
}

// earlier says whether the user may read the room's past fetched from other
// servers, below all of its timeline here.
func (j *clients_judge) earlier() bool {
	return j.decide(-clients_unbounded, "", "", nil, 0, false, false)
}

// clients_readable is a page of a room's timeline between two positions, both
// excluded, newest first when backwards: up to a limit of the events a judge
// lets its user read, reading no more than clients_scan events. It answers
// them, the position read to - the bound it started from where it read
// nothing - and whether the timeline may go on past it, the reading having
// stopped at the limit or the scan's end before the timeline's.
func clients_readable(judge *clients_judge, after int64, before int64, limit int, backwards bool) ([]clients_entry, int64, bool) {
	return clients_readable_narrowed(judge, nil, after, before, limit, backwards)
}

// A clients_narrowing narrows what clients_readable_narrowed reads of a
// room's timeline to the events relating to others: conditions on r, their
// rows of relations, and the values the conditions take.
type clients_narrowing struct {
	where string
	args  []any
}

// clients_readable_narrowed is clients_readable of the events a narrowing
// lets through, read through their relations rather than the whole timeline.
func clients_readable_narrowed(judge *clients_judge, narrowing *clients_narrowing, after int64, before int64, limit int, backwards bool) ([]clients_entry, int64, bool) {
	order := "asc"
	reached := after
	if backwards {
		order = "desc"
		reached = before
	}
	// The relations are walked first, and only the events they lead to read
	// of the room's timeline.
	from, where, args := "stream s join events e on e.id=s.event", "s.room=?", []any{judge.room}
	if narrowing != nil {
		from = "relations r cross join stream s on s.event=r.event cross join events e on e.id=s.event"
		where = narrowing.where + " and s.room=?"
		args = append(slices.Clone(narrowing.args), judge.room)
	}
	db := networks_database()
	var out []clients_entry
	for read := 0; len(out) < limit; {
		if read >= clients_scan {
			return out, reached, true
		}
		page := min(clients_scan-read, limit-len(out)+clients_history_maximum)
		rows, _ := db.rows("select s.position, s.event, e.type, e.key, e.rejected, e.before, e.withheld from "+from+" where "+where+" and s.position>? and s.position<? order by s.position "+order+" limit ?", append(slices.Clone(args), after, before, page)...)
		var ids []string
		for _, row := range rows {
			if judge.decide(row_int(row, "position"), row_string(row, "event"), row_string(row, "type"), row["key"], row_int(row, "before"), row_int(row, "rejected") != 0, row_int(row, "withheld") != 0) {
				ids = append(ids, row_string(row, "event"))
			}
		}
		loaded := rooms_events(ids)
		for _, row := range rows {
			read++
			reached = row_int(row, "position")
			if backwards {
				before = reached
			} else {
				after = reached
			}
			if event := loaded[row_string(row, "event")]; event != nil {
				out = append(out, clients_entry{reached, event})
				if len(out) == limit {
					return out, reached, true
				}
			}
		}
		if len(rows) < page {
			return out, reached, false
		}
	}
	return out, reached, false
}

// clients_recent is the latest of a room's timeline between two positions
// that a judge lets its user read, oldest first and up to a limit, whether
// more of it came before, and the position paging back from it goes on from:
// the earliest given, or where the reading stopped short of one more. For a
// limit of 0 the one event read is given up, and paging back starts where
// the reading did, so it gives that event first.
func clients_recent(judge *clients_judge, after int64, before int64, limit int) ([]clients_entry, bool, int64) {
	timeline, reached, more := clients_readable(judge, after, before, limit+1, true)
	cut := len(timeline) > limit
	if cut {
		timeline = timeline[:limit]
	}
	slices.Reverse(timeline)
	back := reached
	switch {
	case cut && len(timeline) == 0:
		back = before
	case (cut || !more) && len(timeline) > 0:
		back = timeline[0].position
	}
	return timeline, more, back
}

// clients_state_content is a state event's content in a room's current
// state, or an empty map.
func clients_state_content(room string, kind string, key string) map[string]any {
	state, _ := rooms_current(room)
	content := map[string]any{}
	if id := state[rooms_key(kind, key)]; id != "" {
		if event := rooms_event(id); event != nil {
			json.Unmarshal(event.Content(), &content)
		}
	}
	return content
}

// A clients_entry is one event of a room's timeline at its position.
type clients_entry struct {
	position int64
	event    gomatrixserverlib.PDU
}

// clients_timeline is a room's timeline between two positions, both
// excluded, newest first when backwards, up to a limit.
func clients_timeline(room string, after int64, before int64, limit int, backwards bool) []clients_entry {
	order := "asc"
	if backwards {
		order = "desc"
	}
	rows, _ := networks_database().rows("select position, event from stream where room=? and position>? and position<? order by position "+order+" limit ?", room, after, before, limit)
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row_string(row, "event"))
	}
	loaded := rooms_events(ids)
	out := make([]clients_entry, 0, len(rows))
	for _, row := range rows {
		if event := loaded[row_string(row, "event")]; event != nil {
			out = append(out, clients_entry{row_int(row, "position"), event})
		}
	}
	return out
}

// clients_position is an event's position in the timeline, or 0.
func clients_position(event string) int64 {
	row, _ := networks_database().row("select position from stream where event=?", event)
	return row_int(row, "position")
}

// clients_visible is an event of a room the user may see, by its id, or nil.
func clients_visible(room string, user string, id string) gomatrixserverlib.PDU {
	return clients_judging(room, user).visible(id)
}

// visible is an event of the judge's room its user may read, by its id, or
// nil.
func (j *clients_judge) visible(id string) gomatrixserverlib.PDU {
	row, _ := networks_database().row("select position from stream where event=? and room=?", id, j.room)
	if row == nil || !j.allows(row_int(row, "position"), id) {
		return nil
	}
	return rooms_event(id)
}

// clients_state_seen is a room's state as a user may read it: as it is now
// for one in the room, and as it was at their leaving for one who left or
// was put out, as the specification gives a departed user, never the room's
// later state.
func clients_state_seen(room string, user string) rooms_state {
	current, _ := rooms_current(room)
	switch rooms_membership(room, user) {
	case spec.Leave, spec.Ban:
		if state, ok := rooms_after(current[rooms_key(spec.MRoomMember, user)]); ok {
			return state
		}
		return rooms_state{}
	}
	return current
}

// clients_member checks a user is in a room, or was and may still read its
// past, and writes the refusal.
func clients_member(c *gin.Context, s *clients_session, room string) bool {
	switch rooms_membership(room, s.h.address) {
	case spec.Join, spec.Leave, spec.Ban:
		return true
	}
	clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
	return false
}

// === Routing ===

// clients_rooms_dispatch answers a client's room requests, reporting whether
// the request was one.
func clients_rooms_dispatch(c *gin.Context, s *clients_session, parts []string) bool {
	method := c.Request.Method
	route := method + " " + strings.Join(parts, "/")
	switch route {
	case "POST createRoom":
		clients_create(c, s)
		return true
	case "GET joined_rooms":
		joined := []string{}
		for room, membership := range clients_memberships(s.h.address) {
			if membership == spec.Join {
				joined = append(joined, room)
			}
		}
		sort.Strings(joined)
		c.JSON(http.StatusOK, map[string]any{"joined_rooms": joined})
		return true
	case "GET publicRooms", "POST publicRooms":
		clients_public(c, s)
		return true
	case "POST search":
		clients_search(c, s)
		return true
	}
	if taken, ok := clients_match(parts, "join", "*"); ok && method == "POST" {
		clients_join(c, s, taken[0])
		return true
	}
	if taken, ok := clients_match(parts, "room_summary", "*"); ok && method == "GET" {
		clients_summary(c, s, taken[0])
		return true
	}
	if taken, ok := clients_match(parts, "knock", "*"); ok && method == "POST" {
		clients_knock(c, s, taken[0])
		return true
	}
	if taken, ok := clients_match(parts, "directory", "room", "*"); ok {
		clients_alias(c, s, taken[0])
		return true
	}
	if taken, ok := clients_match(parts, "directory", "list", "room", "*"); ok {
		clients_listing(c, s, taken[0])
		return true
	}
	if len(parts) < 3 || parts[0] != "rooms" {
		return false
	}
	room := parts[1]
	rest := parts[2:]
	switch {
	case method == "POST" && len(rest) == 1 && rest[0] == "join":
		clients_join(c, s, room)
	case method == "POST" && len(rest) == 1 && (rest[0] == "invite" || rest[0] == "kick" || rest[0] == "ban" || rest[0] == "unban"):
		clients_membership(c, s, room, rest[0])
	case method == "POST" && len(rest) == 1 && rest[0] == "leave":
		if err := rooms_leave(c.Request.Context(), s.h.address, room); err != nil {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
			return true
		}
		c.JSON(http.StatusOK, map[string]any{})
	case method == "POST" && len(rest) == 1 && rest[0] == "forget":
		switch rooms_membership(room, s.h.address) {
		case spec.Join, spec.Invite:
			clients_error(c, http.StatusBadRequest, "M_UNKNOWN", "Leave the room first")
			return true
		}
		// The mark names the leave forgotten: a later one is not.
		clients_setting_set(s.h.address, room, "org.mochi.forgotten", json.RawMessage(json_encode(map[string]any{"forgotten": true, "event": clients_member_event(room, s.h.address)})))
		c.JSON(http.StatusOK, map[string]any{})
	case method == "GET" && len(rest) == 1 && (rest[0] == "members" || rest[0] == "joined_members"):
		clients_members(c, s, room, rest[0] == "joined_members")
	case method == "GET" && len(rest) == 1 && rest[0] == "state":
		if !clients_member(c, s, room) {
			return true
		}
		c.JSON(http.StatusOK, clients_events(rooms_list(clients_state_seen(room, s.h.address)), s.h.address, s.device, true))
	case len(rest) >= 2 && rest[0] == "state":
		key := ""
		if len(rest) >= 3 {
			key = strings.Join(rest[2:], "/")
		}
		clients_state(c, s, room, rest[1], key)
	case method == "PUT" && len(rest) == 3 && rest[0] == "send":
		clients_send(c, s, room, rest[1], rest[2])
	case method == "PUT" && len(rest) == 3 && rest[0] == "redact":
		clients_redact(c, s, room, rest[1], rest[2])
	case method == "GET" && len(rest) == 2 && rest[0] == "event":
		if !clients_member(c, s, room) {
			return true
		}
		event := clients_visible(room, s.h.address, rest[1])
		if event == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such event")
			return true
		}
		c.JSON(http.StatusOK, clients_event(event, s.h.address, s.device, true))
	case method == "GET" && len(rest) == 2 && rest[0] == "context":
		clients_context(c, s, room, rest[1])
	case method == "GET" && len(rest) == 1 && rest[0] == "messages":
		clients_messages(c, s, room)
	case method == "GET" && len(rest) >= 2 && rest[0] == "relations":
		clients_relations(c, s, room, rest[1:])
	case method == "GET" && len(rest) == 1 && rest[0] == "threads":
		clients_threads(c, s, room)
	case method == "GET" && len(rest) == 1 && rest[0] == "timestamp_to_event":
		clients_timestamp(c, s, room)
	case method == "PUT" && len(rest) == 2 && rest[0] == "typing":
		clients_typing(c, s, room, rest[1])
	case method == "POST" && len(rest) == 3 && rest[0] == "receipt":
		clients_receipt(c, s, room, rest[1], rest[2])
	case method == "POST" && len(rest) == 1 && rest[0] == "read_markers":
		clients_markers(c, s, room)
	case method == "GET" && len(rest) == 1 && rest[0] == "aliases":
		if !clients_member(c, s, room) {
			return true
		}
		rows, _ := networks_database().rows("select alias from aliases where room=? order by alias", room)
		aliases := []string{}
		for _, row := range rows {
			aliases = append(aliases, row_string(row, "alias"))
		}
		c.JSON(http.StatusOK, map[string]any{"aliases": aliases})
	case method == "POST" && len(rest) == 1 && rest[0] == "upgrade":
		clients_upgrade(c, s, room)
	case method == "GET" && len(rest) == 1 && rest[0] == "hierarchy":
		clients_hierarchy(c, s, room)
	case method == "POST" && len(rest) == 2 && rest[0] == "report":
		clients_report(c, s, room, rest[1])
	case method == "POST" && len(rest) == 1 && rest[0] == "report":
		clients_report(c, s, room, "")
	default:
		clients_error(c, http.StatusNotFound, "M_UNRECOGNIZED", "Unrecognised request")
	}
	return true
}

// === Reports ===

// clients_report keeps a user's report of an event in a room, or of the room,
// for the server's administrators, as Synapse does: an event the user cannot
// see, or a room that is not here, is answered as not found.
func clients_report(c *gin.Context, s *clients_session, room string, id string) {
	var body struct {
		Reason string `json:"reason"`
	}
	if !clients_body(c, &body) {
		return
	}
	r := report{Network: "matrix", Reporter: s.h.address, Room: room, Comment: body.Reason}
	if id != "" {
		event := clients_visible(room, s.h.address, id)
		if event == nil || rooms_membership(room, s.h.address) == "" {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "Unable to report event: it does not exist or you aren't able to see it.")
			return
		}
		var content struct {
			Body string `json:"body"`
		}
		json.Unmarshal(event.Content(), &content)
		r.Person = string(event.SenderID())
		r.Objects = []string{id}
		r.Content = content.Body
	} else if rooms_version(room) == nil {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "Room does not exist")
		return
	}
	clients_report_keep(c, r)
}

// clients_report_user keeps a user's report of a person (MSC4260). Whether
// the person exists is not told.
func clients_report_user(c *gin.Context, s *clients_session, person string) {
	var body struct {
		Reason string `json:"reason"`
	}
	if !clients_body(c, &body) {
		return
	}
	if _, err := spec.NewUserID(person, true); err != nil {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid user id")
		return
	}
	clients_report_keep(c, report{Network: "matrix", Reporter: s.h.address, Person: person, Comment: body.Reason})
}

// clients_report_keep keeps a report, with the local user its person is, and
// answers the client.
func clients_report_keep(c *gin.Context, r report) {
	if user := person_local(r.Person); r.Person != "" && user != nil {
		r.User = user.UID
	}
	if report_add(r) == "" {
		clients_error(c, http.StatusTooManyRequests, "M_LIMIT_EXCEEDED", "Too many reports are waiting")
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// === Making rooms ===

// A clients_creation is what a client asks of a new room.
type clients_creation struct {
	Visibility string         `json:"visibility"`
	Alias      string         `json:"room_alias_name"`
	Name       string         `json:"name"`
	Topic      string         `json:"topic"`
	Invite     []string       `json:"invite"`
	Version    string         `json:"room_version"`
	Creation   map[string]any `json:"creation_content"`
	Initial    []struct {
		Type    string         `json:"type"`
		Key     string         `json:"state_key"`
		Content map[string]any `json:"content"`
	} `json:"initial_state"`
	Preset   string         `json:"preset"`
	Direct   bool           `json:"is_direct"`
	Override map[string]any `json:"power_level_content_override"`
}

// clients_create makes a room as a client asks: its version, its kind (a
// space, say), its preset's rules, an alias, its state, a name, a topic and
// the people invited to it.
func clients_create(c *gin.Context, s *clients_session) {
	var body clients_creation
	if !clients_body(c, &body) {
		return
	}
	room, err := clients_make(c.Request.Context(), s.h.address, body, "")
	if err != nil {
		if refusal, ok := err.(*clients_refusal); ok {
			clients_error(c, refusal.status, refusal.code, refusal.message)
			return
		}
		clients_error(c, http.StatusBadRequest, "M_UNKNOWN", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{"room_id": room})
}

// A clients_refusal is a refusal of what a client asked, with its status and
// Matrix error code.
type clients_refusal struct {
	status  int
	code    string
	message string
}

func (r *clients_refusal) Error() string { return r.message }

// clients_make makes a room: the create event, the creator joining, the
// power levels, the alias, the preset's rules, the state asked, the name and
// topic, and the invitations. A replaced room names its predecessor.
func clients_make(ctx context.Context, creator string, body clients_creation, predecessor string) (string, error) {
	name := body.Version
	if name == "" {
		name = string(rooms_version_default)
	}
	version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(name))
	if err != nil || !rooms_supports(version.Version()) {
		return "", &clients_refusal{http.StatusBadRequest, "M_UNSUPPORTED_ROOM_VERSION", "That room version is not supported"}
	}
	user, err := spec.NewUserID(creator, true)
	if err != nil {
		return "", err
	}
	if len(body.Name) > 255 || len(body.Topic) > 4096 || len(body.Invite) > 100 || len(body.Initial) > 50 {
		return "", &clients_refusal{http.StatusBadRequest, "M_INVALID_PARAM", "The room asked for is too large"}
	}
	alias := ""
	if body.Alias != "" {
		alias = "#" + body.Alias + ":" + string(user.Domain())
		if strings.ContainsAny(body.Alias, ":# ") || len(alias) > 255 {
			return "", &clients_refusal{http.StatusBadRequest, "M_INVALID_PARAM", "Invalid alias"}
		}
		if taken, _ := networks_database().exists("select 1 from aliases where alias=?", alias); taken {
			return "", &clients_refusal{http.StatusBadRequest, "M_ROOM_IN_USE", "That alias is taken"}
		}
	}
	for _, person := range body.Invite {
		if _, err := spec.NewUserID(person, true); err != nil {
			return "", &clients_refusal{http.StatusBadRequest, "M_INVALID_PARAM", "Invalid user id " + person}
		}
	}
	preset := body.Preset
	if preset == "" {
		preset = "private_chat"
		if body.Visibility == "public" {
			preset = "public_chat"
		}
	}
	room := ""
	if !version.DomainlessRoomIDs() {
		room = "!" + strings.ReplaceAll(uid(), "-", "") + ":" + string(user.Domain())
	}
	create := map[string]any{}
	for key, value := range body.Creation {
		create[key] = value
	}
	create["room_version"] = string(version.Version())
	if version.CreatorInCreateEvent() {
		create["creator"] = creator
	}
	// From version 12 the people a trusted private room is made with are its
	// creators too, as Synapse makes them, with whoever else is asked for.
	if version.PrivilegedCreators() && preset == "trusted_private_chat" && len(body.Invite) > 0 {
		creators := []string{}
		if listed, ok := create["additional_creators"].([]any); ok {
			for _, item := range listed {
				if person, ok := item.(string); ok && !slices.Contains(creators, person) {
					creators = append(creators, person)
				}
			}
		}
		for _, person := range body.Invite {
			if !slices.Contains(creators, person) {
				creators = append(creators, person)
			}
		}
		create["additional_creators"] = creators
	}
	if predecessor != "" {
		create["predecessor"] = map[string]any{"room_id": predecessor}
	}
	var out rooms_outbox
	defer out.flush()
	if room != "" {
		networks_database().exec("insert into rooms (id, version, state, created) values (?, ?, 0, ?)", room, string(version.Version()), now())
	}
	empty := ""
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
	type step struct {
		kind    string
		key     string
		content any
	}
	users := map[string]any{}
	if !version.PrivilegedCreators() {
		users[creator] = 100
	}
	if preset == "trusted_private_chat" && !version.PrivilegedCreators() {
		for _, person := range body.Invite {
			users[person] = 100
		}
	}
	// From version 12 only a creator may replace the room, as Synapse has it.
	tombstone := 100
	if version.PrivilegedCreators() {
		tombstone = 150
	}
	powers := map[string]any{
		"users": users, "users_default": 0, "events_default": 0, "state_default": 50,
		"ban": 50, "kick": 50, "redact": 50, "invite": 50,
		"events":        map[string]any{"m.room.name": 50, "m.room.power_levels": 100, "m.room.history_visibility": 100, "m.room.canonical_alias": 50, "m.room.avatar": 50, "m.room.encryption": 100, "m.room.tombstone": tombstone, "m.room.server_acl": 100},
		"notifications": map[string]any{"room": 50},
	}
	// Anyone in a private room may invite, as Synapse's presets have it; in
	// a public one, those with power only.
	if preset == "private_chat" || preset == "trusted_private_chat" {
		powers["invite"] = 0
	}
	for key, value := range body.Override {
		powers[key] = value
	}
	steps := []step{
		{spec.MRoomMember, creator, rooms_member_content(creator, spec.Join)},
		{spec.MRoomPowerLevels, "", powers},
	}
	// The preset's rules where the state asked does not set them, as Synapse
	// sends them: a public room has no guest access to forbid, its absence
	// forbidding it.
	given := map[string]bool{}
	for _, initial := range body.Initial {
		given[rooms_key(initial.Type, initial.Key)] = true
	}
	if alias != "" && !given[rooms_key("m.room.canonical_alias", "")] {
		steps = append(steps, step{"m.room.canonical_alias", "", map[string]any{"alias": alias}})
	}
	join, guest := spec.Invite, "can_join"
	if preset == "public_chat" {
		join, guest = spec.Public, ""
	}
	if !given[rooms_key(spec.MRoomJoinRules, "")] {
		steps = append(steps, step{spec.MRoomJoinRules, "", map[string]any{"join_rule": join}})
	}
	if !given[rooms_key(spec.MRoomHistoryVisibility, "")] {
		steps = append(steps, step{spec.MRoomHistoryVisibility, "", map[string]any{"history_visibility": "shared"}})
	}
	if guest != "" && !given[rooms_key("m.room.guest_access", "")] {
		steps = append(steps, step{"m.room.guest_access", "", map[string]any{"guest_access": guest}})
	}
	for _, initial := range body.Initial {
		if initial.Type == spec.MRoomCreate || initial.Type == spec.MRoomMember || initial.Type == spec.MRoomPowerLevels {
			continue
		}
		content := initial.Content
		if content == nil {
			content = map[string]any{}
		}
		steps = append(steps, step{initial.Type, initial.Key, content})
	}
	if body.Name != "" {
		steps = append(steps, step{"m.room.name", "", map[string]any{"name": body.Name}})
	}
	if body.Topic != "" {
		steps = append(steps, step{"m.room.topic", "", map[string]any{"topic": body.Topic}})
	}
	for _, st := range steps {
		key := st.key
		event, err := rooms_build(version, room, creator, st.kind, &key, st.content)
		if err != nil {
			return room, err
		}
		if err := rooms_commit(version, event, &out); err != nil {
			return room, err
		}
	}
	if alias != "" {
		networks_database().exec("insert or ignore into aliases (alias, room, creator, created) values (?, ?, ?, ?)", alias, room, creator, now())
	}
	if body.Visibility == "public" {
		networks_database().exec("insert or ignore into published (room, created) values (?, ?)", room, now())
	}
	if body.Direct && len(body.Invite) > 0 {
		rooms_direct_add(creator, room, body.Invite[0])
		clients_direct_add(creator, body.Invite[0], room)
	}
	unlock()
	for _, person := range body.Invite {
		if err := rooms_invite(ctx, version, room, creator, person, body.Direct, &out); err != nil {
			return room, &clients_refusal{http.StatusForbidden, "M_FORBIDDEN", err.Error()}
		}
	}
	return room, nil
}

// clients_direct_add records a one-to-one room in the account's m.direct
// data, as clients keep it, unless it is there.
func clients_direct_add(user string, person string, room string) {
	direct := map[string][]string{}
	if content := clients_setting(user, "", "m.direct"); content != nil {
		json.Unmarshal(content, &direct)
	}
	if slices.Contains(direct[person], room) {
		return
	}
	direct[person] = append(direct[person], room)
	clients_setting_set(user, "", "m.direct", json.RawMessage(json_encode(direct)))
}

// === Joining, knocking and membership ===

// clients_join joins a room by its id or an alias, through the servers the
// client names where the room is elsewhere.
func clients_join(c *gin.Context, s *clients_session, address string) {
	var via []spec.ServerName
	for _, server := range append(c.QueryArray("server_name"), c.QueryArray("via")...) {
		via = append(via, spec.ServerName(server))
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()
	room, err := rooms_join(ctx, s.h.address, address, via...)
	if err != nil {
		clients_refuse(c, err)
		return
	}
	c.JSON(http.StatusOK, map[string]any{"room_id": room})
}

// clients_knock asks to join a room whose rule is to knock: by the room's own
// event where someone here is in it, else through a server in it.
func clients_knock(c *gin.Context, s *clients_session, address string) {
	var body struct {
		Reason string `json:"reason"`
	}
	if !clients_body(c, &body) {
		return
	}
	room := address
	var servers []spec.ServerName
	for _, server := range append(c.QueryArray("server_name"), c.QueryArray("via")...) {
		servers = append(servers, spec.ServerName(server))
	}
	if strings.HasPrefix(address, "#") {
		row, _ := networks_database().row("select room from aliases where alias=?", address)
		if row == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such room")
			return
		}
		room = row_string(row, "room")
	}
	if i := strings.IndexByte(room, ':'); i > 0 {
		servers = append(servers, spec.ServerName(room[i+1:]))
	}
	content := rooms_member_content(s.h.address, "knock")
	if body.Reason != "" {
		content["reason"] = body.Reason
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()
	if rooms_version(room) != nil && rooms_local(room) != "" {
		key := s.h.address
		if _, err := rooms_send(ctx, room, s.h.address, spec.MRoomMember, &key, content); err != nil {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
			return
		}
		c.JSON(http.StatusOK, map[string]any{"room_id": room})
		return
	}
	if err := clients_knock_remote(ctx, s, room, servers, content); err != nil {
		clients_refuse(c, err)
		return
	}
	c.JSON(http.StatusOK, map[string]any{"room_id": room})
}

// clients_knock_remote knocks on a room elsewhere: the knock is made by a
// server in it, signed here and sent back, and the room's stripped state
// kept as the account's invitations are, until someone lets it in.
func clients_knock_remote(ctx context.Context, s *clients_session, room string, servers []spec.ServerName, content map[string]any) error {
	knocking, err := spec.NewUserID(s.h.address, true)
	if err != nil {
		return err
	}
	id := federation_identity_of(knocking.Domain())
	if id == nil {
		return fmt.Errorf("not a Matrix domain here")
	}
	var failure error = fmt.Errorf("no server to knock through")
	for _, server := range servers {
		if federation_local(server) {
			continue
		}
		// Every version this server speaks, as a join asks: the room's
		// server refuses a knock from a server that does not speak its own.
		made, err := federation_client().MakeKnock(ctx, knocking.Domain(), server, room, s.h.address, rooms_supported())
		if err != nil {
			failure = err
			continue
		}
		proto := made.KnockEvent
		version, err := rooms_pin(made.RoomVersion, &proto, room, s.h.address, content)
		if err != nil {
			failure = err
			continue
		}
		builder := version.NewEventBuilderFromProtoEvent(&proto)
		event, err := builder.Build(time.Now(), id.domain, id.key, id.private)
		if err != nil {
			failure = err
			continue
		}
		answer, err := federation_client().SendKnock(ctx, knocking.Domain(), server, event)
		if err != nil {
			failure = err
			continue
		}
		stripped := answer.KnockRoomState
		stripped = append(stripped, gomatrixserverlib.NewInviteStrippedState(event))
		clients_pending(room, s.h.address, "knock", string(server), json_encode(stripped))
		return nil
	}
	return failure
}

// clients_membership invites, removes, bans or lets back in someone, as the
// account.
func clients_membership(c *gin.Context, s *clients_session, room string, action string) {
	var body struct {
		User   string `json:"user_id"`
		Reason string `json:"reason"`
	}
	if !clients_body(c, &body) {
		return
	}
	if _, err := spec.NewUserID(body.User, true); err != nil {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid user id")
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()
	if action == "invite" {
		version := rooms_version(room)
		if version == nil {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
			return
		}
		var out rooms_outbox
		var err error
		err = rooms_invite(ctx, version, room, s.h.address, body.User, false, &out)
		out.flush()
		if err != nil {
			clients_refuse(c, err)
			return
		}
		c.JSON(http.StatusOK, map[string]any{})
		return
	}
	membership := map[string]string{"kick": spec.Leave, "ban": spec.Ban, "unban": spec.Leave}[action]
	if action == "unban" && rooms_membership(room, body.User) != spec.Ban {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "They are not banned")
		return
	}
	content := map[string]any{"membership": membership}
	if body.Reason != "" {
		content["reason"] = body.Reason
	}
	key := body.User
	if _, err := rooms_send(ctx, room, s.h.address, spec.MRoomMember, &key, content); err != nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// clients_members answers a room's members: their membership events, or
// those joined with their names and pictures, which only a member joined now
// is given.
func clients_members(c *gin.Context, s *clients_session, room string, joined bool) {
	if !clients_member(c, s, room) {
		return
	}
	if joined && rooms_membership(room, s.h.address) != spec.Join {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
		return
	}
	state := clients_state_seen(room, s.h.address)
	var ids []string
	for key, id := range state {
		if strings.HasPrefix(key, spec.MRoomMember+"\x00") {
			ids = append(ids, id)
		}
	}
	loaded := rooms_events(ids)
	if joined {
		out := map[string]any{}
		for _, event := range loaded {
			var content struct {
				Membership string `json:"membership"`
				Name       string `json:"displayname"`
				Avatar     string `json:"avatar_url"`
			}
			json.Unmarshal(event.Content(), &content)
			if content.Membership == spec.Join && event.StateKey() != nil {
				member := map[string]any{}
				if content.Name != "" {
					member["display_name"] = content.Name
				}
				if content.Avatar != "" {
					member["avatar_url"] = content.Avatar
				}
				out[*event.StateKey()] = member
			}
		}
		c.JSON(http.StatusOK, map[string]any{"joined": out})
		return
	}
	only, not := c.Query("membership"), c.Query("not_membership")
	chunk := []map[string]any{}
	for _, id := range ids {
		event := loaded[id]
		if event == nil {
			continue
		}
		membership, _ := event.Membership()
		if (only != "" && membership != only) || (not != "" && membership == not) {
			continue
		}
		chunk = append(chunk, clients_event(event, s.h.address, s.device, true))
	}
	c.JSON(http.StatusOK, map[string]any{"chunk": chunk})
}

// === State ===

// clients_state answers a state event's content, or sets it.
func clients_state(c *gin.Context, s *clients_session, room string, kind string, key string) {
	switch c.Request.Method {
	case "GET":
		if !clients_member(c, s, room) {
			return
		}
		id := clients_state_seen(room, s.h.address)[rooms_key(kind, key)]
		event := rooms_event(id)
		if id == "" || event == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such state")
			return
		}
		// The whole event where asked (spec v1.16), the content otherwise.
		if c.Query("format") == "event" {
			c.JSON(http.StatusOK, clients_event(event, s.h.address, s.device, true))
			return
		}
		c.Data(http.StatusOK, "application/json", event.Content())
	case "PUT":
		var content map[string]any
		if !clients_body(c, &content) {
			return
		}
		if kind == spec.MRoomCreate {
			clients_error(c, http.StatusBadRequest, "M_BAD_JSON", "A room's creation cannot be changed")
			return
		}
		if kind == "m.room.canonical_alias" && !clients_aliases_held(room, content) {
			clients_error(c, http.StatusBadRequest, "M_BAD_ALIAS", "The alias does not name the room")
			return
		}
		// The same state again from the same sender is the event already
		// there, sent no second time, as Synapse has it.
		if kind != spec.MRoomMember {
			state, _ := rooms_current(room)
			if held := rooms_event(state[rooms_key(kind, key)]); held != nil && string(held.SenderID()) == s.h.address {
				asked, _ := json.Marshal(content)
				if same, err := gomatrixserverlib.CanonicalJSON(asked); err == nil {
					if was, err := gomatrixserverlib.CanonicalJSON(held.Content()); err == nil && string(same) == string(was) {
						c.JSON(http.StatusOK, map[string]any{"event_id": held.EventID()})
						return
					}
				}
			}
		}
		event, err := rooms_send(c.Request.Context(), room, s.h.address, kind, &key, content)
		if err != nil {
			clients_unsent(c, err)
			return
		}
		clients_told(s, event)
		c.JSON(http.StatusOK, map[string]any{"event_id": event.EventID()})
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
	}
}

// clients_unsent answers why an event was not sent: one malformed in itself,
// such as power levels past what canonical JSON holds or naming a version 12
// room's creator, is a bad request, as Synapse answers it; any other is
// refused.
func clients_unsent(c *gin.Context, err error) {
	var invalid gomatrixserverlib.EventValidationError
	var pointed *gomatrixserverlib.EventValidationError
	var malformed gomatrixserverlib.BadJSONError
	if errors.As(err, &invalid) || errors.As(err, &pointed) || errors.As(err, &malformed) {
		clients_error(c, http.StatusBadRequest, "M_BAD_JSON", err.Error())
		return
	}
	clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
}

// clients_aliases_held checks a canonical alias names the room: each alias
// on this server's domains must be one of the room's.
func clients_aliases_held(room string, content map[string]any) bool {
	var aliases []string
	if alias, _ := content["alias"].(string); alias != "" {
		aliases = append(aliases, alias)
	}
	if others, ok := content["alt_aliases"].([]any); ok {
		for _, other := range others {
			if alias, _ := other.(string); alias != "" {
				aliases = append(aliases, alias)
			}
		}
	}
	for _, alias := range aliases {
		_, domain, err := gomatrixserverlib.SplitID('#', alias)
		if err != nil {
			return false
		}
		if federation_local(domain) {
			row, _ := networks_database().row("select room from aliases where alias=?", alias)
			if row_string(row, "room") != room {
				return false
			}
		}
	}
	return true
}

// === Sending ===

// clients_send sends an event to a room as the account, once for each of
// the device's transactions.
func clients_send(c *gin.Context, s *clients_session, room string, kind string, transaction string) {
	var content map[string]any
	if !clients_body(c, &content) {
		return
	}
	key := "client|" + s.device + "|" + transaction
	if row, _ := s.database().row("select event from sent where account=? and key=?", s.h.id, key); row != nil {
		c.JSON(http.StatusOK, map[string]any{"event_id": row_string(row, "event")})
		return
	}
	if rooms_membership(room, s.h.address) != spec.Join {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
		return
	}
	event, err := rooms_send(c.Request.Context(), room, s.h.address, kind, nil, content)
	if err != nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	s.database().exec("insert or ignore into sent (account, key, event, created) values (?, ?, ?, ?)", s.h.id, key, event.EventID(), now())
	clients_told(s, event)
	c.JSON(http.StatusOK, map[string]any{"event_id": event.EventID()})
}

// clients_redact redacts an event of a room as the account, once for each of
// the device's transactions.
func clients_redact(c *gin.Context, s *clients_session, room string, target string, transaction string) {
	var body struct {
		Reason string `json:"reason"`
	}
	if !clients_body(c, &body) {
		return
	}
	key := "client|" + s.device + "|" + transaction
	if row, _ := s.database().row("select event from sent where account=? and key=?", s.h.id, key); row != nil {
		c.JSON(http.StatusOK, map[string]any{"event_id": row_string(row, "event")})
		return
	}
	content := map[string]any{"redacts": target}
	if body.Reason != "" {
		content["reason"] = body.Reason
	}
	event, err := rooms_send(c.Request.Context(), room, s.h.address, spec.MRoomRedaction, nil, content)
	if err != nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	s.database().exec("insert or ignore into sent (account, key, event, created) values (?, ?, ?, ?)", s.h.id, key, event.EventID(), now())
	clients_told(s, event)
	c.JSON(http.StatusOK, map[string]any{"event_id": event.EventID()})
}

// clients_told tells the account's own chat what one of its clients did in
// a room, as the account's: the room engine tells every account in a room
// but the one that sent.
func clients_told(s *clients_session, event gomatrixserverlib.PDU) {
	after, ok := rooms_after(event.EventID())
	if !ok {
		return
	}
	var out rooms_outbox
	out.add(s.user, s.h.id, rooms_conversation(s.h.address, event, after)...)
	out.flush()
}

// === History ===

// clients_token reads a position a client gives back: one of /messages'
// own, "p" and the position, or a sync position. Paging from it in either
// direction leaves out the event at it.
func clients_token(token string) int64 {
	position, _ := clients_gap(token)
	return position
}

// clients_gap reads a position a client gives back, and whether it is the
// gap just after the event at it, "q" and the position, as /context answers
// its ends, Synapse's tokens being between events: paging back from it
// takes that event in, paging forward does not.
func clients_gap(token string) (int64, bool) {
	if position, ok := strings.CutPrefix(token, "q"); ok {
		n, _ := strconv.ParseInt(position, 10, 64)
		return n, true
	}
	if position, ok := strings.CutPrefix(token, "p"); ok {
		n, _ := strconv.ParseInt(position, 10, 64)
		return n, false
	}
	return sync_parse(token).stream, false
}

// clients_messages answers a page of a room's history from a position, back
// or forward, within what the user may see, with the state the page's
// senders need.
func clients_messages(c *gin.Context, s *clients_session, room string) {
	if !clients_member(c, s, room) {
		return
	}
	judge := clients_judging(room, s.h.address)
	limit, _ := strconv.Atoi(c.Query("limit"))
	if limit <= 0 {
		limit = 10
	}
	limit = min(limit, clients_history_maximum)
	backwards := c.DefaultQuery("dir", "b") == "b"
	from := c.Query("from")
	var position int64
	gap := false
	switch {
	case from != "":
		position, gap = clients_gap(from)
	case backwards:
		position = clients_unbounded + 1
	default:
		position = -clients_unbounded
	}
	// A position may be below 0, where history fetched from other servers
	// is (rooms_below).
	stop, bounded := int64(0), false
	if to := c.Query("to"); to != "" {
		stop, bounded = clients_token(to), true
	}
	// Each page ends where its reading stopped, whether or not the events
	// read there were the user's to see, so the next goes on past them.
	var entries []clients_entry
	var reached int64
	var more bool
	if backwards {
		after := int64(-clients_unbounded - 1)
		if bounded {
			after = stop - 1
		}
		upper := position
		if gap {
			upper = position + 1
		}
		upper = min(upper, judge.ceiling+1)
		entries, reached, more = clients_readable(judge, after, upper, limit, true)
		// Paged back past all the room's past held here, where the user may
		// see what came before, more is fetched from the servers in it, as
		// Synapse fetches it.
		if !more && !bounded && judge.earlier() {
			ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
			if rooms_earlier(ctx, room, s.h.address) {
				entries, reached, more = clients_readable(judge, after, upper, limit, true)
			}
			cancel()
		}
	} else {
		before := judge.ceiling + 1
		if bounded {
			before = min(before, stop+1)
		}
		entries, reached, more = clients_readable(judge, position, before, limit, false)
	}
	// The filter is a room event filter, as the specification has it here,
	// not a sync's.
	var filter sync_events
	json.Unmarshal([]byte(c.Query("filter")), &filter)
	chunk := []map[string]any{}
	var events []gomatrixserverlib.PDU
	for _, entry := range entries {
		if filter.allows(entry.event) {
			events = append(events, entry.event)
			chunk = append(chunk, clients_event(entry.event, s.h.address, s.device, true))
		}
	}
	answer := map[string]any{"chunk": chunk, "start": "p" + strconv.FormatInt(position, 10)}
	if from == "" && backwards {
		answer["start"] = "p" + strconv.FormatInt(sync_maximum(), 10)
	}
	if more {
		answer["end"] = "p" + strconv.FormatInt(reached, 10)
	}
	// As at their leaving, for one who left.
	if filter.Lazy {
		answer["state"] = clients_events(sync_lazy(clients_state_seen(room, s.h.address), events, s.h.address), s.h.address, s.device, true)
	}
	c.JSON(http.StatusOK, answer)
}

// clients_context answers an event with those around it and the state at it.
func clients_context(c *gin.Context, s *clients_session, room string, id string) {
	if !clients_member(c, s, room) {
		return
	}
	judge := clients_judging(room, s.h.address)
	event := judge.visible(id)
	if event == nil {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such event")
		return
	}
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "10"))
	limit = min(max(limit, 0), clients_history_maximum)
	position := clients_position(id)
	before, first, _ := clients_readable(judge, -clients_unbounded-1, position, limit/2+limit%2, true)
	after, last, _ := clients_readable(judge, position, judge.ceiling+1, limit/2, false)
	answer := map[string]any{"event": clients_event(event, s.h.address, s.device, true)}
	var around []gomatrixserverlib.PDU
	ahead := []map[string]any{}
	for _, entry := range before {
		ahead = append(ahead, clients_event(entry.event, s.h.address, s.device, true))
		around = append(around, entry.event)
	}
	behind := []map[string]any{}
	for _, entry := range after {
		behind = append(behind, clients_event(entry.event, s.h.address, s.device, true))
		around = append(around, entry.event)
	}
	answer["events_before"], answer["events_after"] = ahead, behind
	// The gaps just before the first event read and just after the last, as
	// Synapse's tokens are, so paging either way from either end goes on from
	// there, past what was read and is not the user's to see.
	answer["start"] = "q" + strconv.FormatInt(first-1, 10)
	answer["end"] = "q" + strconv.FormatInt(last, 10)
	if state, ok := rooms_after(id); ok {
		answer["state"] = clients_events(rooms_list(state), s.h.address, s.device, true)
	}
	c.JSON(http.StatusOK, answer)
}

// clients_relations answers the events that relate to one - replies in a
// thread, edits, reactions - of a relation and type where named, newest
// first.
func clients_relations(c *gin.Context, s *clients_session, room string, rest []string) {
	if !clients_member(c, s, room) {
		return
	}
	target := rest[0]
	relation, kind := "", ""
	if len(rest) > 1 {
		relation = rest[1]
	}
	if len(rest) > 2 {
		kind = rest[2]
	}
	judge := clients_judging(room, s.h.address)
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
	limit = min(max(limit, 1), clients_history_maximum)
	position := int64(clients_unbounded + 1)
	if from := c.Query("from"); from != "" {
		position = clients_token(from)
	}
	// Read by the relation and type asked from what relates to the event, so
	// the page is the newest of those, however many others relate to it.
	narrowing := &clients_narrowing{where: "r.target=? and r.relation!=''", args: []any{target}}
	if relation != "" {
		narrowing.where += " and r.relation=?"
		narrowing.args = append(narrowing.args, relation)
	}
	if kind != "" {
		narrowing.where += " and r.type=?"
		narrowing.args = append(narrowing.args, kind)
	}
	related, reached, more := clients_readable_narrowed(judge, narrowing, -clients_unbounded-1, min(position, judge.ceiling+1), limit, true)
	chunk := []map[string]any{}
	for _, entry := range related {
		chunk = append(chunk, clients_event(entry.event, s.h.address, s.device, true))
	}
	// A page ends where its reading stopped, past events read that are not
	// the user's to see.
	answer := map[string]any{"chunk": chunk}
	if more {
		answer["next_batch"] = "p" + strconv.FormatInt(reached, 10)
	}
	c.JSON(http.StatusOK, answer)
}

// clients_threads answers a room's threads, a page at a time: the events
// replies were made in a thread to, the one with the latest reply the user
// may read first. A page reads the replies back from where the last ended,
// no more than clients_scan of them, and lists a thread at the first it
// comes to; one with a reply above where the page began was listed before.
func clients_threads(c *gin.Context, s *clients_session, room string) {
	if !clients_member(c, s, room) {
		return
	}
	judge := clients_judging(room, s.h.address)
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
	limit = min(max(limit, 1), clients_history_maximum)
	start := judge.ceiling + 1
	if from := c.Query("from"); from != "" {
		start = min(clients_token(from), start)
	}
	// The replies in threads, walked through their relations: the room's by
	// the room, a thread's by its root.
	replies := "select s.position, s.event, r.target, e.type, e.key, e.rejected, e.before, e.withheld from relations r cross join stream s on s.event=r.event cross join events e on e.id=s.event where r.relation='m.thread' and s.room=?"
	readable := func(row map[string]any) bool {
		return judge.decide(row_int(row, "position"), row_string(row, "event"), row_string(row, "type"), row["key"], row_int(row, "before"), row_int(row, "rejected") != 0, row_int(row, "withheld") != 0)
	}
	// Whether a thread has a reply the user may read from where the page
	// began on, by which an earlier page listed it.
	listed := func(root string) bool {
		if start > judge.ceiling {
			return false
		}
		rows, _ := networks_database().rows(replies+" and r.target=? and s.position>=? and s.position<=? order by s.position limit ?", room, root, start, judge.ceiling, clients_scan)
		return slices.ContainsFunc(rows, readable)
	}
	db := networks_database()
	seen := map[string]bool{}
	chunk := []map[string]any{}
	before, more := start, false
	for read := 0; len(chunk) < limit && !more; {
		if read >= clients_scan {
			more = true
			break
		}
		page := min(clients_scan-read, 100)
		rows, _ := db.rows(replies+" and r.room=? and s.position<? order by s.position desc limit ?", room, room, before, page)
		for _, row := range rows {
			read++
			before = row_int(row, "position")
			root := row_string(row, "target")
			if seen[root] || !readable(row) {
				continue
			}
			seen[root] = true
			if listed(root) {
				continue
			}
			if event := judge.visible(root); event != nil {
				chunk = append(chunk, clients_event(event, s.h.address, s.device, true))
				if len(chunk) == limit {
					more = true
					break
				}
			}
		}
		if len(rows) < page {
			break
		}
	}
	answer := map[string]any{"chunk": chunk}
	if more {
		answer["next_batch"] = "p" + strconv.FormatInt(before, 10)
	}
	c.JSON(http.StatusOK, answer)
}

// clients_timestamp answers the event of a room nearest a time, in a
// direction.
func clients_timestamp(c *gin.Context, s *clients_session, room string) {
	if !clients_member(c, s, room) {
		return
	}
	when, err := strconv.ParseInt(c.Query("ts"), 10, 64)
	if err != nil {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid time")
		return
	}
	forward := c.DefaultQuery("dir", "f") == "f"
	judge := clients_judging(room, s.h.address)
	found := rooms_nearest(room, when, forward, judge)
	// Where nothing here is near, or what is borders history not held, the
	// servers in the room are asked for one in it now, as Synapse asks them,
	// and their answer taken where it is nearer and, once held, the user's to
	// see, its history fetched for paging from it.
	if rooms_membership(room, s.h.address) == spec.Join && (found == nil || slices.ContainsFunc(found.PrevEventIDs(), func(previous string) bool { return rooms_event(previous) == nil })) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
		defer cancel()
		if remote := rooms_nearest_remote(ctx, room, when, forward); remote != nil && judge.visible(remote.EventID()) != nil && (found == nil || abs64(int64(remote.OriginServerTS())-when) < abs64(int64(found.OriginServerTS())-when)) {
			found = remote
		}
	}
	if found == nil {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No event at that time")
		return
	}
	c.JSON(http.StatusOK, map[string]any{"event_id": found.EventID(), "origin_server_ts": int64(found.OriginServerTS())})
}

// abs64 is a number's distance from 0.
func abs64(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}

// === Reading ===

// clients_typing tells a room the account is typing, or stopped.
func clients_typing(c *gin.Context, s *clients_session, room string, person string) {
	var body struct {
		Typing bool `json:"typing"`
	}
	if !clients_body(c, &body) {
		return
	}
	if person != s.h.address {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Cannot type as another user")
		return
	}
	if rooms_membership(room, s.h.address) != spec.Join {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
		return
	}
	signals_typing(s.h, room, body.Typing)
	c.JSON(http.StatusOK, map[string]any{})
}

// clients_receipt records how far the account has read a room: a public
// receipt the room is told of, or a private one only the account's clients
// see, in the whole room or a thread of it. The notifications up to the event
// are read.
func clients_receipt(c *gin.Context, s *clients_session, room string, kind string, id string) {
	var body struct {
		Thread string `json:"thread_id"`
	}
	if !clients_body(c, &body) {
		return
	}
	if kind != "m.read" && kind != "m.read.private" && kind != "m.fully_read" {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Unknown receipt type")
		return
	}
	if !clients_reading(c, s, room, kind, id) {
		return
	}
	if !receipts_threaded(room, body.Thread) {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Unknown thread")
		return
	}
	clients_read(s, room, kind, body.Thread, id)
	c.JSON(http.StatusOK, map[string]any{})
}

// clients_reading checks the account may mark an event of a room read, and
// writes the refusal: one it may see, and for the room's members to be told
// of, one it is joined to; its own markers and private receipts it keeps
// wherever it may read.
func clients_reading(c *gin.Context, s *clients_session, room string, kind string, id string) bool {
	if kind == "m.read" && rooms_membership(room, s.h.address) != spec.Join {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
		return false
	}
	if clients_visible(room, s.h.address, id) == nil {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such event")
		return false
	}
	return true
}

// clients_read records one receipt or marker of the account's in a room.
func clients_read(s *clients_session, room string, kind string, thread string, id string) {
	switch kind {
	case "m.fully_read":
		clients_setting_set(s.h.address, room, "m.fully_read", json.RawMessage(json_encode(map[string]any{"event_id": id})))
		return
	case "m.read":
		// Every public receipt - of the whole room, its main timeline or a
		// thread - is told to the room's servers, with its thread, and the
		// apps.
		signals_read(s.h, room, thread, id)
	default:
		receipts_set(room, s.h.address, kind, thread, id, time.Now().UnixMilli())
	}
	notifications_read(s.h.address, room, clients_position(id))
}

// clients_markers records the account's read markers and receipts at once.
func clients_markers(c *gin.Context, s *clients_session, room string) {
	var body map[string]string
	if !clients_body(c, &body) {
		return
	}
	// Each is checked before any is kept, so one refused keeps none.
	kinds := []string{"m.fully_read", "m.read", "m.read.private"}
	for _, kind := range kinds {
		if id := body[kind]; id != "" && !clients_reading(c, s, room, kind, id) {
			return
		}
	}
	for _, kind := range kinds {
		if id := body[kind]; id != "" {
			clients_read(s, room, kind, "", id)
		}
	}
	c.JSON(http.StatusOK, map[string]any{})
}

// === Aliases and the directory ===

// clients_alias answers what room an alias names - one of this server's, or
// one elsewhere asked of its server - or makes or removes one of this
// server's.
func clients_alias(c *gin.Context, s *clients_session, alias string) {
	_, domain, err := gomatrixserverlib.SplitID('#', alias)
	if err != nil {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid alias")
		return
	}
	db := networks_database()
	switch c.Request.Method {
	case "GET":
		if federation_local(domain) {
			row, _ := db.row("select room from aliases where alias=?", alias)
			if row == nil {
				clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such alias")
				return
			}
			state, _ := rooms_current(row_string(row, "room"))
			c.JSON(http.StatusOK, map[string]any{"room_id": row_string(row, "room"), "servers": rooms_servers(state)})
			return
		}
		mine, _ := spec.NewUserID(s.h.address, true)
		found, err := federation_client().LookupRoomAlias(c.Request.Context(), mine.Domain(), domain, alias)
		if err != nil || found.RoomID == "" {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such alias")
			return
		}
		c.JSON(http.StatusOK, map[string]any{"room_id": found.RoomID, "servers": found.Servers})
	case "PUT":
		var body struct {
			Room string `json:"room_id"`
		}
		if !clients_body(c, &body) {
			return
		}
		mine, _ := spec.NewUserID(s.h.address, true)
		if domain != mine.Domain() {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "An alias here is on the account's own domain")
			return
		}
		if rooms_membership(body.Room, s.h.address) != spec.Join {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You are not in the room")
			return
		}
		if taken, _ := db.exists("select 1 from aliases where alias=?", alias); taken {
			clients_error(c, http.StatusConflict, "M_UNKNOWN", "That alias is taken")
			return
		}
		db.exec("insert into aliases (alias, room, creator, created) values (?, ?, ?, ?)", alias, body.Room, s.h.address, now())
		c.JSON(http.StatusOK, map[string]any{})
	case "DELETE":
		row, _ := db.row("select room, creator from aliases where alias=?", alias)
		if row == nil {
			clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "No such alias")
			return
		}
		if row_string(row, "creator") != s.h.address && !clients_powerful(row_string(row, "room"), s.h.address, "m.room.canonical_alias") {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Only its maker or the room's moderators may remove it")
			return
		}
		db.exec("delete from aliases where alias=?", alias)
		c.JSON(http.StatusOK, map[string]any{})
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
	}
}

// clients_powerful says whether a user may send a state event of a kind in a
// room by its power levels.
func clients_powerful(room string, user string, kind string) bool {
	// From version 12 a room's creators are above any power.
	state, _ := rooms_current(room)
	if create := rooms_event(state[rooms_key(spec.MRoomCreate, "")]); create != nil {
		if version, err := gomatrixserverlib.GetRoomVersion(create.Version()); err == nil && version.PrivilegedCreators() && slices.Contains(gomatrixserverlib.CreatorsFromCreateEvent(create), user) {
			return true
		}
	}
	levels := clients_state_content(room, spec.MRoomPowerLevels, "")
	need := 50.0
	if level, ok := levels["state_default"].(float64); ok {
		need = level
	}
	if events, ok := levels["events"].(map[string]any); ok {
		if level, ok := events[kind].(float64); ok {
			need = level
		}
	}
	have := 0.0
	if level, ok := levels["users_default"].(float64); ok {
		have = level
	}
	if users, ok := levels["users"].(map[string]any); ok {
		if level, ok := users[user].(float64); ok {
			have = level
		}
	}
	return have >= need
}

// clients_listing answers whether a room is in this server's directory, or
// lists or unlists it, by its moderators.
func clients_listing(c *gin.Context, s *clients_session, room string) {
	db := networks_database()
	switch c.Request.Method {
	case "GET":
		visibility := "private"
		if listed, _ := db.exists("select 1 from published where room=?", room); listed {
			visibility = "public"
		}
		c.JSON(http.StatusOK, map[string]any{"visibility": visibility})
	case "PUT":
		var body struct {
			Visibility string `json:"visibility"`
		}
		if !clients_body(c, &body) {
			return
		}
		if rooms_membership(room, s.h.address) != spec.Join || !clients_powerful(room, s.h.address, "m.room.canonical_alias") {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Only the room's moderators may list it")
			return
		}
		if body.Visibility == "public" {
			db.exec("insert or ignore into published (room, created) values (?, ?)", room, now())
		} else {
			db.exec("delete from published where room=?", room)
		}
		c.JSON(http.StatusOK, map[string]any{})
	default:
		clients_error(c, http.StatusMethodNotAllowed, "M_UNRECOGNIZED", "Unrecognised request")
	}
}

// clients_public answers a server's directory of rooms: this server's own,
// filtered by a term, or another server's asked of it.
func clients_public(c *gin.Context, s *clients_session) {
	var body struct {
		Limit  int    `json:"limit"`
		Since  string `json:"since"`
		Server string `json:"server"`
		Filter struct {
			Term string `json:"generic_search_term"`
		} `json:"filter"`
	}
	if c.Request.Method == "POST" {
		if !clients_body(c, &body) {
			return
		}
	} else {
		body.Limit, _ = strconv.Atoi(c.Query("limit"))
		body.Since = c.Query("since")
	}
	server := c.Query("server")
	if server == "" {
		server = body.Server
	}
	if server != "" && !federation_local(spec.ServerName(server)) {
		mine, _ := spec.NewUserID(s.h.address, true)
		limit := body.Limit
		if limit <= 0 {
			limit = 30
		}
		found, err := federation_client().GetPublicRoomsFiltered(c.Request.Context(), mine.Domain(), spec.ServerName(server), min(limit, 100), body.Since, body.Filter.Term, false, "")
		if err != nil {
			clients_error(c, http.StatusBadGateway, "M_UNKNOWN", "The server's directory could not be read")
			return
		}
		c.JSON(http.StatusOK, found)
		return
	}
	c.JSON(http.StatusOK, rooms_published(body.Filter.Term, body.Limit, body.Since))
}

// rooms_published is this server's directory of rooms, those whose name,
// topic or alias hold a term, a page from a position.
func rooms_published(term string, limit int, since string) map[string]any {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	offset, _ := strconv.Atoi(since)
	rows, _ := networks_database().rows("select room from published order by created")
	var chunk []map[string]any
	for _, row := range rows {
		room := row_string(row, "room")
		entry := rooms_entry(room)
		if entry == nil {
			continue
		}
		delete(entry, "allowed_room_ids")
		text := strings.ToLower(fmt.Sprint(entry["name"], " ", entry["topic"], " ", entry["canonical_alias"]))
		if term != "" && !strings.Contains(text, strings.ToLower(term)) {
			continue
		}
		chunk = append(chunk, entry)
	}
	total := len(chunk)
	page := []map[string]any{}
	if offset < len(chunk) {
		page = chunk[offset:min(offset+limit, len(chunk))]
	}
	answer := map[string]any{"chunk": page, "total_room_count_estimate": total}
	if offset+limit < len(chunk) {
		answer["next_batch"] = strconv.Itoa(offset + limit)
	}
	if offset > 0 {
		answer["prev_batch"] = strconv.Itoa(max(0, offset-limit))
	}
	return answer
}

// rooms_entry is a room as a directory lists it, or nil for one the server
// is no longer in.
func rooms_entry(room string) map[string]any {
	if rooms_version(room) == nil {
		return nil
	}
	state, _ := rooms_current(room)
	joined := 0
	for _, membership := range rooms_members(state) {
		if membership == spec.Join {
			joined++
		}
	}
	entry := map[string]any{"room_id": room, "num_joined_members": joined, "guest_can_join": false, "world_readable": false}
	if name, _ := clients_state_content(room, "m.room.name", "")["name"].(string); name != "" {
		entry["name"] = name
	}
	if topic, _ := clients_state_content(room, "m.room.topic", "")["topic"].(string); topic != "" {
		entry["topic"] = topic
	}
	if alias, _ := clients_state_content(room, "m.room.canonical_alias", "")["alias"].(string); alias != "" {
		entry["canonical_alias"] = alias
	}
	if avatar, _ := clients_state_content(room, "m.room.avatar", "")["url"].(string); avatar != "" {
		entry["avatar_url"] = avatar
	}
	if rule, _ := clients_state_content(room, spec.MRoomJoinRules, "")["join_rule"].(string); rule != "" {
		entry["join_rule"] = rule
	}
	if visibility, _ := clients_state_content(room, spec.MRoomHistoryVisibility, "")["history_visibility"].(string); visibility == "world_readable" {
		entry["world_readable"] = true
	}
	if guest, _ := clients_state_content(room, "m.room.guest_access", "")["guest_access"].(string); guest == "can_join" {
		entry["guest_can_join"] = true
	}
	if kind, _ := clients_state_content(room, spec.MRoomCreate, "")["type"].(string); kind != "" {
		entry["room_type"] = kind
	}
	if allowed := rooms_admitted(room); allowed != nil {
		entry["allowed_room_ids"] = allowed
	}
	return entry
}

// === Upgrades ===

// clients_upgrade replaces a room with one of a newer version: the new room
// takes the old one's state that carries over, the old one is closed with a
// tombstone naming it, and its aliases move.
func clients_upgrade(c *gin.Context, s *clients_session, room string) {
	var body struct {
		Version  string   `json:"new_version"`
		Creators []string `json:"additional_creators"`
	}
	if !clients_body(c, &body) {
		return
	}
	if rooms_membership(room, s.h.address) != spec.Join || !clients_powerful(room, s.h.address, "m.room.tombstone") {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "Only the room's administrators may upgrade it")
		return
	}
	version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(body.Version))
	if err != nil || !rooms_supports(version.Version()) {
		clients_error(c, http.StatusBadRequest, "M_UNSUPPORTED_ROOM_VERSION", "That room version is not supported")
		return
	}
	creation := clients_creation{Version: body.Version, Preset: "private_chat"}
	creation.Creation = map[string]any{}
	if kind, ok := clients_state_content(room, spec.MRoomCreate, "")["type"]; ok {
		creation.Creation["type"] = kind
	}
	creators := []string{s.h.address}
	if version.PrivilegedCreators() && len(body.Creators) > 0 {
		for _, person := range body.Creators {
			if _, err := spec.NewUserID(person, true); err != nil {
				clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid user id "+person)
				return
			}
		}
		creation.Creation["additional_creators"] = body.Creators
		creators = append(creators, body.Creators...)
	}
	for _, kind := range []string{spec.MRoomJoinRules, spec.MRoomHistoryVisibility, "m.room.guest_access", "m.room.name", "m.room.topic", "m.room.avatar", "m.room.encryption", "m.room.server_acl", "m.room.canonical_alias"} {
		content := clients_state_content(room, kind, "")
		if len(content) == 0 {
			continue
		}
		creation.Initial = append(creation.Initial, struct {
			Type    string         `json:"type"`
			Key     string         `json:"state_key"`
			Content map[string]any `json:"content"`
		}{kind, "", content})
	}
	powers := clients_state_content(room, spec.MRoomPowerLevels, "")
	// From version 12 creators are above power and may not be listed with it.
	if users, ok := powers["users"].(map[string]any); ok && version.PrivilegedCreators() {
		kept := map[string]any{}
		for person, level := range users {
			if !slices.Contains(creators, person) {
				kept[person] = level
			}
		}
		powers["users"] = kept
	}
	if len(powers) > 0 {
		creation.Override = powers
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()
	replacement, err := clients_make(ctx, s.h.address, creation, room)
	if err != nil {
		clients_error(c, http.StatusBadRequest, "M_UNKNOWN", err.Error())
		return
	}
	empty := ""
	if _, err := rooms_send(ctx, room, s.h.address, "m.room.tombstone", &empty, map[string]any{"body": "This room has been replaced", "replacement_room": replacement}); err != nil {
		clients_error(c, http.StatusForbidden, "M_FORBIDDEN", err.Error())
		return
	}
	db := networks_database()
	db.exec("update aliases set room=? where room=?", replacement, room)
	if listed, _ := db.exists("select 1 from published where room=?", room); listed {
		db.exec("delete from published where room=?", room)
		db.exec("insert or ignore into published (room, created) values (?, ?)", replacement, now())
	}
	c.JSON(http.StatusOK, map[string]any{"replacement_room": replacement})
}

// === Search ===

// clients_search answers the events of the account's rooms whose text holds
// every word of a term - a message's body, a room's name or topic, as the
// keys ask - newest first, a page at a time, each with those around it where
// asked. What is encrypted is the clients' to search.
func clients_search(c *gin.Context, s *clients_session) {
	var body struct {
		Categories struct {
			Events *struct {
				Term    string      `json:"search_term"`
				Keys    []string    `json:"keys"`
				Filter  sync_events `json:"filter"`
				Context *struct {
					Before int `json:"before_limit"`
					After  int `json:"after_limit"`
				} `json:"event_context"`
				State bool `json:"include_state"`
			} `json:"room_events"`
		} `json:"search_categories"`
	}
	if !clients_body(c, &body) {
		return
	}
	asked := body.Categories.Events
	if asked == nil {
		c.JSON(http.StatusOK, map[string]any{"search_categories": map[string]any{}})
		return
	}
	words := strings.Fields(strings.ToLower(asked.Term))
	if len(words) == 0 {
		clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Search for something")
		return
	}
	keys := asked.Keys
	if len(keys) == 0 {
		keys = []string{"content.body", "content.name", "content.topic"}
	}
	limit := asked.Filter.Limit
	if limit <= 0 {
		limit = 10
	}
	limit = min(limit, 50)
	before := int64(clients_unbounded + 1)
	if batch := c.Query("next_batch"); batch != "" {
		before = clients_token(batch)
	}
	type found struct {
		position int64
		room     string
		event    gomatrixserverlib.PDU
	}
	var results []found
	rooms := []string{}
	judges := map[string]*clients_judge{}
	// Each room is read back until it has given one more match than a page
	// holds, below which none of its own or any other room's can be on the
	// page, or to its scan's end, below which it is not known what it holds:
	// nothing under where that one stopped is given, and the next page goes
	// on from there.
	cutoff, cut := int64(-clients_unbounded-1), false
	for room, membership := range clients_memberships(s.h.address) {
		if membership != spec.Join && membership != spec.Leave && membership != spec.Ban {
			continue
		}
		if asked.Filter.Rooms != nil && !slices.Contains(asked.Filter.Rooms, room) || slices.Contains(asked.Filter.NotRooms, room) {
			continue
		}
		rooms = append(rooms, room)
		judge := clients_judging(room, s.h.address)
		judges[room] = judge
		upper := min(before, judge.ceiling+1)
		matched := 0
		for read := 0; matched <= limit; {
			if read >= clients_scan {
				cutoff, cut = max(cutoff, upper), true
				break
			}
			page := min(200, clients_scan-read)
			rows, _ := networks_database().rows("select s.position, s.event from stream s join events e on e.id=s.event where s.room=? and s.position<? and e.redacted=0 and e.type in ('m.room.message', 'm.room.name', 'm.room.topic') and lower(e.body) like ? order by s.position desc limit ?", room, upper, "%"+words[0]+"%", page)
			for _, row := range rows {
				read++
				upper = row_int(row, "position")
				if !judge.allows(upper, row_string(row, "event")) {
					continue
				}
				event := rooms_event(row_string(row, "event"))
				if event == nil || !asked.Filter.allows(event) {
					continue
				}
				var content map[string]any
				json.Unmarshal(event.Content(), &content)
				text := ""
				for _, key := range keys {
					if value, ok := content[strings.TrimPrefix(key, "content.")].(string); ok {
						text += " " + strings.ToLower(value)
					}
				}
				every := true
				for _, word := range words {
					every = every && strings.Contains(text, word)
				}
				if every {
					results = append(results, found{upper, room, event})
					matched++
				}
			}
			if len(rows) < page {
				break
			}
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].position > results[j].position })
	if cut {
		results = slices.DeleteFunc(results, func(f found) bool { return f.position < cutoff })
	}
	total := len(results)
	next := ""
	if len(results) > limit {
		results = results[:limit]
		next = "p" + strconv.FormatInt(results[limit-1].position, 10)
	} else if cut {
		next = "p" + strconv.FormatInt(cutoff, 10)
	}
	out := []map[string]any{}
	for _, result := range results {
		entry := map[string]any{"rank": 1, "result": clients_event(result.event, s.h.address, s.device, true)}
		if asked.Context != nil {
			judge := judges[result.room]
			ahead, _, _ := clients_readable(judge, -clients_unbounded-1, result.position, min(max(asked.Context.Before, 0), 20), true)
			behind, _, _ := clients_readable(judge, result.position, judge.ceiling+1, min(max(asked.Context.After, 0), 20), false)
			var before, after []gomatrixserverlib.PDU
			for _, e := range ahead {
				before = append(before, e.event)
			}
			for _, e := range behind {
				after = append(after, e.event)
			}
			entry["context"] = map[string]any{"events_before": clients_events(before, s.h.address, s.device, true), "events_after": clients_events(after, s.h.address, s.device, true)}
		}
		out = append(out, entry)
	}
	answer := map[string]any{"count": total, "results": out, "highlights": words}
	if next != "" {
		answer["next_batch"] = next
	}
	if asked.State {
		state := map[string]any{}
		for _, room := range rooms {
			state[room] = clients_events(rooms_list(clients_state_seen(room, s.h.address)), s.h.address, s.device, true)
		}
		answer["state"] = state
	}
	c.JSON(http.StatusOK, map[string]any{"search_categories": map[string]any{"room_events": answer}})
}

// === Spaces ===

// clients_walks are the walks of spaces clients are paging through, by user
// and each user's by the next_batch token each page answered: each kept five
// minutes, those past it let go as others are kept, and a user's least
// recently used let go past clients_walks_maximum, as a client asking a page
// at a time of a space again and again would otherwise keep one for each.
var clients_walks = bounded_create[string, *bounded[string, *clients_walk]](clients_walkers_maximum, clients_walk_kept, nil)
var clients_walks_lock sync.Mutex

const (
	clients_walk_kept       = 5 * time.Minute
	clients_walks_maximum   = 16
	clients_walkers_maximum = 4096
)

// A clients_walk is a walk of a space part done: what it was asked, which a
// page of it must ask again, the rooms still to visit and those visited.
type clients_walk struct {
	user      string
	room      string
	depth     int
	suggested bool
	queue     []clients_visit
	seen      map[string]bool
}

// clients_walks_of is a user's walks, made where made is set and they have
// none.
func clients_walks_of(user string, made bool) *bounded[string, *clients_walk] {
	clients_walks_lock.Lock()
	defer clients_walks_lock.Unlock()
	held, found := clients_walks.get(user)
	if !found && made {
		held = bounded_create[string, *clients_walk](clients_walks_maximum, 0, nil)
		clients_walks.put(user, held, clients_walk_kept)
	}
	return held
}

// A clients_visit is a room still to visit in a walk: how deep it is, the
// servers its link names, and what its parent's server said of it.
type clients_visit struct {
	room   string
	depth  int
	via    []string
	answer map[string]any
}

// clients_hierarchy walks a space depth first, as Synapse does: the rooms the
// user may see, each with its children where it is a space, the children in
// the space's order, as deep as asked and a page at a time. Those this server
// is in are described from their state, the others asked of their servers.
func clients_hierarchy(c *gin.Context, s *clients_session, room string) {
	depth, limit := 3, 50
	for name, value := range map[string]*int{"max_depth": &depth, "limit": &limit} {
		if given := c.Query(name); given != "" {
			number, err := strconv.Atoi(given)
			if err != nil || number < 0 || (name == "limit" && number < 1) {
				clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid "+name)
				return
			}
			*value = number
		}
	}
	limit = min(limit, 100)
	suggested := c.Query("suggested_only") == "true"
	walk := &clients_walk{user: s.h.address, room: room, depth: depth, suggested: suggested, seen: map[string]bool{}}
	if from := c.Query("from"); from != "" {
		var kept *clients_walk
		if held := clients_walks_of(walk.user, false); held != nil {
			kept, _ = held.get(from)
		}
		if kept == nil || kept.user != walk.user || kept.room != room || kept.depth != depth || kept.suggested != suggested {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Unknown pagination token")
			return
		}
		walk.queue = slices.Clone(kept.queue)
		walk.seen = maps.Clone(kept.seen)
	} else {
		entry := rooms_entry(room)
		if rooms_local(room) == "" || entry == nil || !clients_accessible(room, s.h.address, entry) {
			clients_error(c, http.StatusForbidden, "M_FORBIDDEN", "You may not see this room")
			return
		}
		walk.queue = []clients_visit{{room: room}}
	}
	mine, _ := spec.NewUserID(s.h.address, true)
	rooms := []map[string]any{}
	for len(walk.queue) > 0 && len(rooms) < limit {
		v := walk.queue[0]
		walk.queue = walk.queue[1:]
		if walk.seen[v.room] {
			continue
		}
		walk.seen[v.room] = true
		var entry map[string]any
		children := []map[string]any{}
		answers := map[string]map[string]any{}
		inaccessible := map[string]bool{}
		if rooms_local(v.room) != "" {
			if entry = rooms_entry(v.room); entry != nil && entry["room_type"] == "m.space" {
				children = rooms_children(v.room, suggested)
			}
		} else if v.answer != nil && (v.answer["room_type"] != "m.space" || v.depth >= depth) {
			// What the parent's server said is all a room that is not a space,
			// or one the walk goes no deeper than, needs.
			entry = maps.Clone(v.answer)
		} else {
			entry, children, answers, inaccessible = clients_remote(c.Request.Context(), mine.Domain(), v, suggested)
		}
		if entry == nil || !clients_accessible(v.room, s.h.address, entry) {
			continue
		}
		delete(entry, "allowed_room_ids")
		entry["children_state"] = children
		rooms = append(rooms, entry)
		if v.depth >= depth {
			continue
		}
		var next []clients_visit
		for _, child := range children {
			key, _ := child["state_key"].(string)
			if inaccessible[key] {
				continue
			}
			content, _ := child["content"].(map[string]any)
			next = append(next, clients_visit{room: key, depth: v.depth + 1, via: clients_strings(content["via"]), answer: answers[key]})
		}
		walk.queue = append(next, walk.queue...)
	}
	answer := map[string]any{"rooms": rooms}
	if len(walk.queue) > 0 {
		token := uid()
		clients_walks_of(walk.user, true).put(token, walk, clients_walk_kept)
		answer["next_batch"] = token
	}
	c.JSON(http.StatusOK, answer)
}

// clients_remote asks the servers a link names what a room this server is
// not in is, as a walk of a space does: the room, its children, what the
// server said of each, and those it said this server may not see.
func clients_remote(ctx context.Context, origin spec.ServerName, v clients_visit, suggested bool) (map[string]any, []map[string]any, map[string]map[string]any, map[string]bool) {
	for _, server := range v.via {
		found, err := federation_client().RoomHierarchy(ctx, origin, spec.ServerName(server), v.room, suggested)
		if err != nil || found.Room.RoomID != v.room {
			continue
		}
		var entry map[string]any
		encoded, _ := json.Marshal(found.Room)
		json.Unmarshal(encoded, &entry)
		children := []map[string]any{}
		for _, child := range found.Room.ChildrenState {
			var event map[string]any
			encoded, _ := json.Marshal(child)
			json.Unmarshal(encoded, &event)
			children = append(children, event)
		}
		answers := map[string]map[string]any{}
		for _, child := range found.Children {
			var described map[string]any
			encoded, _ := json.Marshal(child)
			json.Unmarshal(encoded, &described)
			answers[child.RoomID] = described
		}
		inaccessible := map[string]bool{}
		for _, child := range found.InaccessibleChildren {
			inaccessible[child] = true
		}
		return entry, children, answers, inaccessible
	}
	return nil, nil, nil, nil
}

// clients_accessible says whether a user may see a room in a walk of spaces
// or its summary, as Synapse has it: one anyone may join, knock on or read, one
// they are in or invited to, or one admitting the members of a room they are
// joined to. The entry is the room as described here or by its server.
func clients_accessible(room string, user string, entry map[string]any) bool {
	rule, _ := entry["join_rule"].(string)
	if rule == spec.Public || rule == spec.Knock || rule == spec.KnockRestricted || entry["world_readable"] == true {
		return true
	}
	if membership := rooms_membership(room, user); membership == spec.Join || membership == spec.Invite {
		return true
	}
	if invited, _ := networks_database().exists("select 1 from invites where room=? and user=?", room, user); invited {
		return true
	}
	for _, other := range clients_strings(entry["allowed_room_ids"]) {
		if rooms_membership(other, user) == spec.Join {
			return true
		}
	}
	return false
}

// clients_strings are the strings of a list, as decoded JSON or as built.
func clients_strings(value any) []string {
	switch list := value.(type) {
	case []string:
		return list
	case []any:
		var out []string
		for _, item := range list {
			if text, ok := item.(string); ok {
				out = append(out, text)
			}
		}
		return out
	}
	return nil
}

// clients_summary describes a room to someone who may see it, as a walk of
// spaces does, with its version, its encryption and their membership (spec
// v1.15, MSC3266). A room this server is not in is asked of the servers the
// request names, or that its alias's server answers.
func clients_summary(c *gin.Context, s *clients_session, address string) {
	room := address
	servers := append(c.QueryArray("via"), c.QueryArray("server_name")...)
	mine, _ := spec.NewUserID(s.h.address, true)
	if strings.HasPrefix(address, "#") {
		_, domain, err := gomatrixserverlib.SplitID('#', address)
		if err != nil {
			clients_error(c, http.StatusBadRequest, "M_INVALID_PARAM", "Invalid alias")
			return
		}
		if federation_local(domain) {
			row, _ := networks_database().row("select room from aliases where alias=?", address)
			room = row_string(row, "room")
		} else if found, err := federation_client().LookupRoomAlias(c.Request.Context(), mine.Domain(), domain, address); err == nil {
			room = found.RoomID
			for _, server := range found.Servers {
				servers = append(servers, string(server))
			}
		}
	}
	var entry map[string]any
	if room != "" && rooms_local(room) != "" {
		if entry = rooms_entry(room); entry != nil {
			if version := rooms_version(room); version != nil {
				entry["room_version"] = string(version.Version())
			}
			if algorithm, _ := clients_state_content(room, "m.room.encryption", "")["algorithm"].(string); algorithm != "" {
				entry["encryption"] = algorithm
			}
		}
	} else if room != "" {
		entry, _, _, _ = clients_remote(c.Request.Context(), mine.Domain(), clients_visit{room: room, via: servers}, true)
		delete(entry, "children_state")
	}
	if entry == nil || !clients_accessible(room, s.h.address, entry) {
		clients_error(c, http.StatusNotFound, "M_NOT_FOUND", "Room not found or is not accessible")
		return
	}
	membership := rooms_membership(room, s.h.address)
	if invited, _ := networks_database().exists("select 1 from invites where room=? and user=?", room, s.h.address); membership == "" && invited {
		membership = spec.Invite
	}
	if membership == "" {
		membership = spec.Leave
	}
	entry["membership"] = membership
	c.JSON(http.StatusOK, entry)
}
