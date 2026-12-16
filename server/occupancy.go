// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Mochi's own sessions in XMPP rooms
//
// A hosted XMPP account's rooms, as chat holds them (the federation plan,
// phase 26): Mochi's own sessions join a room as the account's resource
// "mochi", under the account's name, and hand chat what the room says as the
// conversation events a linked account's session does - its messages, who is
// in it and in what role, and the account's own messages coming back with the
// id the room gave them. A room is joined from chat by its address, wherever
// it is hosted, or made on this server's room service for several people; it
// is kept in the account's bookmarks (XEP-0402), so the account's XMPP clients
// join it too, and a room an XMPP client bookmarks to join is joined here as
// well. The rooms are joined again when the server starts, asking for what
// came since, and each is asked every quarter of an hour whether the account
// is still in it (XEP-0410), and joined again where it is not.

package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"mellium.im/xmpp/jid"
)

// How long a room has to send the end of its history after confirming a
// join, and how often a room is asked whether the account is still in it.
var (
	xmpp_history_wait  = 3 * time.Second
	xmpp_presence_ping = 15 * time.Minute
)

// An xmpp_joined is a room Mochi's own sessions on an account are in: the
// nick they go by there, its name, and when its latest message came.
type xmpp_joined struct {
	room string
	nick string
	name string
	seen int64
}

// xmpp_joined_of is a room Mochi's own sessions on an account are in, or nil.
func xmpp_joined_of(a *xmpp_account, room string) *xmpp_joined {
	row, _ := db_user_brief(a.user, "networks").row("select room, nick, name, seen from joined where account=? and room=?", a.id, strings.ToLower(room))
	if row == nil {
		return nil
	}
	return &xmpp_joined{room: row_string(row, "room"), nick: row_string(row, "nick"), name: row_string(row, "name"), seen: row_int(row, "seen")}
}

// === Asking ===

// The server's own requests waiting for their answers, by id.
var (
	xmpp_asks      = map[string]chan *xmpp_stanza{}
	xmpp_asks_lock sync.Mutex
)

// xmpp_ask sends a request from Mochi's own sessions on an account and waits
// for its answer, failing on an error answer, on xmpp_query_timeout, or
// once its caller no longer wants the answer.
func xmpp_ask(ctx context.Context, a *xmpp_account, to jid.JID, kind string, inner string) (*xmpp_stanza, error) {
	id := "ask-" + uid()
	answer := make(chan *xmpp_stanza, 1)
	xmpp_asks_lock.Lock()
	xmpp_asks[id] = answer
	xmpp_asks_lock.Unlock()
	defer func() {
		xmpp_asks_lock.Lock()
		delete(xmpp_asks, id)
		xmpp_asks_lock.Unlock()
	}()
	xmpp_route(xmpp_make("iq", inner, "type", kind, "id", id), a.mochi(), to)
	select {
	case s := <-answer:
		if s.get("type") == "error" {
			return s, fmt.Errorf("%s answered %s", to, xmpp_refusal(xmpp_named(s)))
		}
		return s, nil
	case <-time.After(xmpp_query_timeout):
		return nil, fmt.Errorf("%s did not answer", to)
	case <-ctx.Done():
		return nil, fmt.Errorf("%s was not waited for: %w", to, ctx.Err())
	}
}

// xmpp_answered hands an answer to the request of the server's waiting for it.
func xmpp_answered(s *xmpp_stanza) {
	xmpp_asks_lock.Lock()
	answer := xmpp_asks[s.get("id")]
	xmpp_asks_lock.Unlock()
	if answer != nil {
		select {
		case answer <- s:
		default:
		}
	}
}

// xmpp_condition is the condition an error stanza names, or "error".
func xmpp_condition(s *xmpp_stanza) string {
	defined, _ := xmpp_conditions(xmpp_named(s))
	return defined
}

// xmpp_named is the names of the elements an error stanza's error holds.
func xmpp_named(s *xmpp_stanza) []xml.Name {
	var e struct {
		Error *struct {
			Names []xml.Name `xml:",any"`
		} `xml:"error"`
	}
	if s.decode(&e) != nil || e.Error == nil {
		return nil
	}
	return e.Error.Names
}

// xmpp_conditions reads an error's elements: its defined condition, the
// first in the stanzas' namespace but the text that may stand before it, or
// "error"; and the condition of the protocol's own after it, such as
// pubsub's precondition-not-met, or "".
func xmpp_conditions(names []xml.Name) (string, string) {
	defined, specific := "", ""
	for _, name := range names {
		if name.Space == xmpp_ns_stanzas {
			if defined == "" && name.Local != "text" {
				defined = name.Local
			}
		} else if specific == "" {
			specific = name.Local
		}
	}
	if defined == "" {
		defined = "error"
	}
	return defined, specific
}

// xmpp_refusal is an error's conditions as an error says them: the
// defined one, and the protocol's own beside it.
func xmpp_refusal(names []xml.Name) string {
	defined, specific := xmpp_conditions(names)
	if specific != "" {
		return defined + " (" + specific + ")"
	}
	return defined
}

// An xmpp_denial is a room's refusal of a join, by the error's defined
// condition: conflict where someone there already goes by the nickname asked
// for.
type xmpp_denial struct{ condition string }

func (r xmpp_denial) Error() string {
	return "the room refused the join: " + r.condition
}

// An xmpp_unknown is a join's failure on an address not known to be a room:
// perhaps a person's, which chat asks next, where a room that will not have
// the account is said to have refused it (mochi.account.room.join).
type xmpp_unknown struct{ reason string }

func (u xmpp_unknown) Error() string { return u.reason }

// xmpp_quieted is a join's outcome where the user is quiet (user_quiet): the
// room is kept, Mochi's own sessions out of it, to be joined once they are
// not (xmpp_rooms_return). Nothing of the room failed, so it passes
// (xmpp_passing); a caller goes no further, as nothing of the user goes out.
var xmpp_quieted = errors.New("the account's user is quiet")

// xmpp_nicks are the nicknames an account asks a room for, in turn, each
// once: the one it last went by there, where it went by one; then a name,
// then the name with a number after it, since a room refuses one that
// someone there already goes by and the joiner chooses another (XEP-0045
// 7.2.9). The name is the one the last nick was taken from: the account's
// own, else the one its bookmark of the room asks for, where the nick is
// that name or that name with a number after it; else the nick itself. So a
// room joined again where its nick was taken meanwhile goes back to the
// name rather than putting a number after the number. With no last nick,
// the name is the bookmark's, else the account's own.
func xmpp_nicks(last string, own string, bookmark string) []string {
	numbered := func(name string) []string {
		nicks := []string{name}
		for n := 2; n <= 9; n++ {
			nicks = append(nicks, fmt.Sprintf("%s%d", name, n))
		}
		return nicks
	}
	name := own
	switch {
	case last == "":
		if bookmark != "" {
			name = bookmark
		}
	case slices.Contains(numbered(own), last):
	case bookmark != "" && slices.Contains(numbered(bookmark), last):
		name = bookmark
	default:
		name = last
	}
	var nicks []string
	if last != "" {
		nicks = append(nicks, last)
	}
	for _, nick := range numbered(name) {
		if nick != last {
			nicks = append(nicks, nick)
		}
	}
	return nicks
}

// xmpp_passing says whether a join failed for a reason that passes, so it is
// tried again: no answer, the way to the room failing, as it does for a room
// on a server that has just started, or the user being quiet (xmpp_quieted),
// rather than the room refusing.
func xmpp_passing(err error) bool {
	var refused xmpp_denial
	if !errors.As(err, &refused) {
		return true
	}
	switch refused.condition {
	case "remote-server-timeout", "remote-server-not-found", "service-unavailable", "internal-server-error", "resource-constraint", "recipient-unavailable":
		return true
	}
	return false
}

// xmpp_retries are the waits before a room not joined for a passing reason
// is tried again: soon at first, then less often, the last repeated.
var xmpp_retries = []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute}

// xmpp_retry is the wait before the try after the nth.
func xmpp_retry(n int) time.Duration {
	return xmpp_retries[min(n, len(xmpp_retries)-1)]
}

// xmpp_taken says whether a join was refused for its nickname alone.
func xmpp_taken(err error) bool {
	var refused xmpp_denial
	return errors.As(err, &refused) && refused.condition == "conflict"
}

// === What Mochi sent ===

// The ids Mochi's own sessions sent to rooms, for ten minutes, by which a
// room's echo of a message is told from the account's other clients'.
var (
	xmpp_echoes      = map[string]time.Time{}
	xmpp_echoes_lock sync.Mutex
)

// xmpp_room_sent keeps an id sent to a room.
func xmpp_room_sent(a *xmpp_account, id string) {
	xmpp_echoes_lock.Lock()
	defer xmpp_echoes_lock.Unlock()
	xmpp_echoes[a.id+" "+id] = time.Now()
	for key, at := range xmpp_echoes {
		if time.Since(at) > 10*time.Minute {
			delete(xmpp_echoes, key)
		}
	}
}

// xmpp_room_echo reports whether an id is one Mochi's own sessions sent.
func xmpp_room_echo(a *xmpp_account, id string) bool {
	xmpp_echoes_lock.Lock()
	defer xmpp_echoes_lock.Unlock()
	_, found := xmpp_echoes[a.id+" "+id]
	return found
}

// === Joining ===

// An xmpp_joining is a join waiting for the room: the nick asked for, and
// what the room says until its history ends, kept to be told in one batch;
// once the batch is queued, what the room says goes to the apps after it.
// Once the join is settled, over is closed and outcome holds how it went,
// for any other join of the room that waited for it.
type xmpp_joining struct {
	room    string
	nick    string
	done    chan error
	once    sync.Once
	lock    sync.Mutex
	events  []map[string]any
	entered bool
	closed  bool
	over    chan struct{}
	outcome error
}

// The joins waiting, by account and room, one at a time for each; the rooms
// being joined again after an error, which another error does not start
// again; and the rooms Mochi's own sessions said they were leaving, for ten
// minutes, by which the room's echo is told from the room putting the
// account out.
var (
	xmpp_joinings      = map[string]*xmpp_joining{}
	xmpp_rejoining     = map[string]bool{}
	xmpp_leavings      = map[string]time.Time{}
	xmpp_joinings_lock sync.Mutex
)

// xmpp_room_withdraw has Mochi's own sessions on an account leave a room
// under a nick, kept as said so the room's echo is not taken for the account
// being put out.
func xmpp_room_withdraw(a *xmpp_account, room jid.JID, nick string) {
	full, err := room.Bare().WithResource(nick)
	if err != nil {
		return
	}
	xmpp_joinings_lock.Lock()
	for key, at := range xmpp_leavings {
		if time.Since(at) > 10*time.Minute {
			delete(xmpp_leavings, key)
		}
	}
	xmpp_leavings[a.id+" "+strings.ToLower(room.Bare().String())] = time.Now()
	xmpp_joinings_lock.Unlock()
	xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.mochi(), full)
}

// xmpp_room_left reports whether Mochi's own sessions said they were leaving
// a room, and forgets it: the room's echo comes once.
func xmpp_room_left(a *xmpp_account, room string) bool {
	key := a.id + " " + strings.ToLower(room)
	xmpp_joinings_lock.Lock()
	defer xmpp_joinings_lock.Unlock()
	at, found := xmpp_leavings[key]
	delete(xmpp_leavings, key)
	return found && time.Since(at) <= 10*time.Minute
}

// xmpp_joining_of is the join waiting for a room, or nil.
func xmpp_joining_of(a *xmpp_account, room string) *xmpp_joining {
	xmpp_joinings_lock.Lock()
	defer xmpp_joinings_lock.Unlock()
	return xmpp_joinings[a.id+" "+strings.ToLower(room)]
}

// finish settles a join, once.
func (j *xmpp_joining) finish(err error) {
	j.once.Do(func() { j.done <- err })
}

// add keeps events for the join's batch, or reports the batch gone.
func (j *xmpp_joining) add(events ...map[string]any) bool {
	j.lock.Lock()
	defer j.lock.Unlock()
	if j.closed {
		return false
	}
	j.events = append(j.events, events...)
	return true
}

// xmpp_room_presence is what Mochi's own sessions show a room: the user's
// presence where they share it, else extended away, since an occupant that
// said it was unavailable would have left.
func xmpp_room_presence(a *xmpp_account) string {
	if inner, shown := xmpp_mochi_presence(a); shown {
		return inner
	}
	return `<show>xa</show>`
}

// xmpp_room_enter joins a room under a nick and waits for the room to confirm
// it and send its history - what came since a moment, or its latest messages
// the first time. Once it has, the room is kept, and the apps are told of it,
// of who is in it and of what it sent, in one batch ahead of anything the
// room says after; with wait, the join returns once they have been told. It
// answers the nick the account went in under: a join of the room already
// under way for the account is waited for and its outcome answered, since
// the room's answer settles one join alone.
func xmpp_room_enter(a *xmpp_account, room jid.JID, nick string, name string, since int64, wait bool) (string, error) {
	full, err := room.WithResource(nick)
	if err != nil {
		return "", fmt.Errorf("invalid nick")
	}
	key := a.id + " " + strings.ToLower(room.String())
	j := &xmpp_joining{room: room.String(), nick: nick, done: make(chan error, 1), over: make(chan struct{})}
	xmpp_joinings_lock.Lock()
	if under := xmpp_joinings[key]; under != nil {
		xmpp_joinings_lock.Unlock()
		<-under.over
		return under.nick, under.outcome
	}
	xmpp_joinings[key] = j
	xmpp_joinings_lock.Unlock()
	defer func() {
		xmpp_joinings_lock.Lock()
		if xmpp_joinings[key] == j {
			delete(xmpp_joinings, key)
		}
		xmpp_joinings_lock.Unlock()
	}()
	// A join that panics has failed, for a passing reason, and the join
	// waiting on it is let go.
	j.outcome = fmt.Errorf("the join failed")
	defer close(j.over)
	err = xmpp_room_await(a, j, room, full, name, since, wait)
	j.outcome = err
	return nick, err
}

// locked runs f under the join's lock, released however f ends.
func (j *xmpp_joining) locked(f func()) {
	j.lock.Lock()
	defer j.lock.Unlock()
	f()
}

// xmpp_room_await sends a join and waits for the room, as xmpp_room_enter
// describes; a join the room does not answer is withdrawn. A user quiet
// (user_quiet) sends no join, and one gone quiet before the room answered is
// withdrawn too: each room is kept, as of the moment asked for, and answers
// xmpp_quieted.
func xmpp_room_await(a *xmpp_account, j *xmpp_joining, room jid.JID, full jid.JID, name string, since int64, wait bool) error {
	if user_quiet_now(a.user.UID) {
		xmpp_room_keep(a, room, j.nick, name, since)
		return xmpp_quieted
	}
	var err error
	history := `<history maxstanzas="20"/>`
	if since > 0 {
		history = `<history since="` + time.Unix(min(since, now()), 0).UTC().Format(time.RFC3339) + `"/>`
	}
	xmpp_route(xmpp_make("presence", `<x xmlns="`+xmpp_ns_muc+`">`+history+`</x>`+xmpp_room_presence(a)), a.mochi(), full)
	unanswered := false
	select {
	case err = <-j.done:
	case <-time.After(xmpp_query_timeout):
		err, unanswered = fmt.Errorf("the room did not answer"), true
	}
	if err != nil {
		j.locked(func() { j.closed = true })
		var refused xmpp_denial
		if !errors.As(err, &refused) {
			xmpp_room_withdraw(a, room, j.nick)
		}
		// Nothing reaches a quiet user's account (xmpp_account_of), the
		// room's answer to the join among it: a join unanswered once they
		// are quiet is kept, as one answered as they went quiet is.
		if unanswered && user_quiet_now(a.user.UID) {
			xmpp_room_keep(a, room, j.nick, name, since)
			return xmpp_quieted
		}
		return err
	}
	// The room is kept and its batch queued under the join's lock, so what
	// the room says meanwhile (add) is told after the batch.
	quiet := false
	told := make(chan struct{})
	j.locked(func() {
		j.closed = true
		events := j.events
		xmpp_room_keep(a, room, j.nick, name, since)
		// A user gone quiet (user_quiet) as the room answered is told
		// nothing of it, and their sessions leave it again, as going quiet
		// had them leave the rooms kept before it (xmpp_rooms_withdraw); it
		// stays kept, to be joined again once they are not
		// (xmpp_rooms_return). Read once the room is kept, so a quiet begun
		// since finds it there.
		if user_quiet_now(a.user.UID) {
			quiet = true
			return
		}
		// The room's latest message is as late as the history it replays
		// says, but never later than now, kept once the apps have taken it
		// (xmpp_room_taken): what a quiet user's apps are not told is asked
		// for again when the room is joined again.
		seen := since
		for _, event := range events {
			if event["kind"] == "message" {
				seen = max(seen, min(as_int64(event["created"]), now()))
			}
		}
		batch := append([]map[string]any{{"kind": "room", "conversation": "xmpp:" + room.String(), "room": true, "name": name}}, events...)
		user, account, address := a.user, a.id, room.String()
		xmpp_queue(user, func() {
			if xmpp_room_taken(user, func() { linked_inbound(user, account, "xmpp", batch) }) && seen > since {
				db_user_brief(user, "networks").exec("update joined set seen=min(max(seen, ?), ?) where account=? and room=?", seen, now(), account, address)
			}
			close(told)
		})
	})
	if quiet {
		xmpp_room_withdraw(a, room, j.nick)
		return xmpp_quieted
	}
	if wait {
		select {
		case <-told:
		case <-time.After(xmpp_query_timeout):
		}
	}
	return nil
}

// xmpp_room_keep keeps a room Mochi's own sessions joined, or are to join,
// under a nick, its latest message no later than since. One kept since before
// the room of this server's now at the address was made is kept as joined
// now, so its end counts the account among those of it (conference_end).
func xmpp_room_keep(a *xmpp_account, room jid.JID, nick string, name string, since int64) {
	db_user_brief(a.user, "networks").exec("insert into joined (account, address, room, nick, name, seen, created) values (?, ?, ?, ?, ?, ?, ?) on conflict(account, room) do update set nick=excluded.nick, name=excluded.name, seen=min(max(seen, excluded.seen), excluded.created), created=case when created<? then excluded.created else created end", a.id, a.address.String(), room.String(), nick, name, since, now(), conference_made(room.String()))
}

// xmpp_room_taken runs a telling of what a room said, on the user's queue,
// and reports whether the apps took it: not where the user was quiet, whose
// apps are told nothing (linked_inbound), read on either side of the telling
// that reads it in between. A room's latest message is moved on only where
// they took it, so what they were not told is asked for again when the room
// is joined again.
func xmpp_room_taken(user *User, tell func()) bool {
	fresh := !user_quiet_status(user.UID)
	tell()
	return fresh && !user_quiet_status(user.UID)
}

// xmpp_room_name is a room's name as discovery gives it, else its local
// part, and whether the address is a room at all.
func xmpp_room_name(ctx context.Context, a *xmpp_account, room jid.JID) (string, bool, error) {
	answer, err := xmpp_ask(ctx, a, room, "get", `<query xmlns="`+xmpp_ns_info+`"/>`)
	if err != nil {
		return "", false, err
	}
	var information struct {
		Identities []struct {
			Category string `xml:"category,attr"`
			Name     string `xml:"name,attr"`
		} `xml:"http://jabber.org/protocol/disco#info query>identity"`
	}
	answer.decode(&information)
	for _, i := range information.Identities {
		if i.Category == "conference" {
			name := strings.TrimSpace(i.Name)
			if name == "" {
				name = room.Localpart()
			}
			return name, true, nil
		}
	}
	return "", false, nil
}

// xmpp_room_join joins a room by its address and keeps it, in the account's
// bookmarks too, answering its conversation and name. The apps hear of the
// room, who is in it and its recent past before the join returns. An address
// that is not a room is refused. A room joined as the user goes quiet
// (xmpp_quieted) is kept and not bookmarked.
func xmpp_room_join(ctx context.Context, a *xmpp_account, address string) (string, string, error) {
	room, err := xmpp_address(address)
	if err != nil || room.Localpart() == "" {
		return "", "", xmpp_unknown{"invalid address"}
	}
	room = room.Bare()
	if j := xmpp_joined_of(a, room.String()); j != nil {
		return "xmpp:" + j.room, j.name, nil
	}
	name, conference, err := xmpp_room_name(ctx, a, room)
	if err != nil {
		return "", "", xmpp_unknown{"the room could not be reached: " + err.Error()}
	}
	if !conference {
		return "", "", xmpp_unknown{"not a room"}
	}
	nick, err := xmpp_room_seat(a, room, xmpp_nicks("", a.address.Localpart(), ""), name, 0, true)
	if err != nil {
		return "", "", err
	}
	xmpp_bookmark_keep(a, room.String(), name, nick)
	return "xmpp:" + room.String(), name, nil
}

// xmpp_room_seat enters a room under the first of the nicknames given that no
// one there already goes by (xmpp_nicks), and answers the one it took.
func xmpp_room_seat(a *xmpp_account, room jid.JID, nicks []string, name string, since int64, wait bool) (string, error) {
	var err error
	for _, candidate := range nicks {
		var taken string
		if taken, err = xmpp_room_enter(a, room, candidate, name, since, wait); !xmpp_taken(err) {
			return taken, err
		}
	}
	return "", err
}

// xmpp_room_leave leaves a room and stops keeping it, in the bookmarks too.
// The room is no longer kept before it is told, so its answer is not taken
// for the account being put out.
func xmpp_room_leave(a *xmpp_account, room string) {
	j := xmpp_joined_of(a, room)
	if j == nil {
		return
	}
	db_user_brief(a.user, "networks").exec("delete from joined where account=? and room=?", a.id, j.room)
	xmpp_bookmark_drop(a, j.room)
	if full, err := jid.Parse(j.room + "/" + j.nick); err == nil {
		xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.mochi(), full)
	}
}

// xmpp_rooms_gone has Mochi's own sessions on an account that is going leave
// every room they are in, each kept no longer before it is told, so its
// answer is not taken for the account being put out.
func xmpp_rooms_gone(a *xmpp_account) {
	db := db_user(a.user, "networks")
	defer db.close()
	rows, _ := db.rows("select room, nick from joined where account=?", a.id)
	db.exec("delete from joined where account=?", a.id)
	for _, row := range rows {
		if full, err := jid.Parse(row_string(row, "room") + "/" + row_string(row, "nick")); err == nil {
			xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.mochi(), full)
		}
	}
}

// xmpp_rooms_elsewhere are the rooms on other servers an account is known
// to be in: those Mochi's own sessions are in, and those in its bookmarks,
// which its clients join. A room it is of but was never known to be in is
// not among them.
func xmpp_rooms_elsewhere(a *xmpp_account) []jid.JID {
	db := db_user(a.user, "networks")
	defer db.close()
	joined, _ := db.rows("select room from joined where account=?", a.id)
	bookmarked, _ := db.rows("select item as room from items where account=? and node=?", a.id, xmpp_ns_bookmarks)
	seen := map[string]bool{}
	var out []jid.JID
	for _, row := range append(joined, bookmarked...) {
		room, err := jid.Parse(row_string(row, "room"))
		if err != nil || room.Localpart() == "" {
			continue
		}
		room = room.Bare()
		key := strings.ToLower(room.String())
		if seen[key] || xmpp_local(room.Domainpart()) {
			continue
		}
		seen[key] = true
		out = append(out, room)
	}
	return out
}

// xmpp_room_unregister asks a room on another server to drop the account's
// affiliation with it (XEP-0045 7.10), since a room keeps its members by
// address and the address may be someone else's next. It goes through the
// delivery queue, as a change to a subscription does
// (xmpp_subscription_send), which keeps it until the room's server has
// answered the ping that follows it.
func xmpp_room_unregister(a *xmpp_account, room jid.JID) {
	address := strings.ToLower(room.Bare().String())
	inbox := "xmpp:" + address + "#register"
	host := "xmpp:" + strings.ToLower(room.Domainpart())
	body := xmpp_make("iq", `<query xmlns="jabber:iq:register"><remove/></query>`, "type", "set", "id", "unregister-"+uid(), "from", a.mochi().String(), "to", address).text(xmpp_ns_server)
	db := networks_database()
	db.exec("delete from deliveries where network='xmpp' and account=? and inbox=?", a.id, inbox)
	db.exec("insert into deliveries (id, user, account, network, inbox, host, body, next, created, address) values (?, ?, ?, 'xmpp', ?, ?, ?, ?, ?, ?)", uid(), a.user.UID, a.id, inbox, host, body, delivery_held(db, host), now(), address)
	delivery_wake()
}

// xmpp_room_create makes a room on the account's domain's room service for
// people: persistent, members only, each person's address shown to the
// others, the account its owner and each person a member, invited by the
// room. Mochi's own sessions join it, and it is bookmarked. Nothing more is
// done once the user is quiet (user_quiet), read before each invitation, as
// nothing of them goes out: the room is kept, to be joined once they are not.
func xmpp_room_create(a *xmpp_account, people []jid.JID, name string) (string, error) {
	service := "rooms." + a.address.Domainpart()
	if xmpp_room_base(service) == "" {
		return "", fmt.Errorf("this server has no room service for %s", a.address.Domainpart())
	}
	room, err := jid.Parse(strings.ToLower(uid()) + "@" + service)
	if err != nil {
		return "", err
	}
	conference_make(room.String(), name, a.address)
	nick, err := xmpp_room_enter(a, room, a.address.Localpart(), name, 0, false)
	if err != nil {
		return "", err
	}
	xmpp_bookmark_keep(a, room.String(), name, nick)
	for _, person := range people {
		if user_quiet_now(a.user.UID) {
			return "", xmpp_quieted
		}
		conference_invite(room.String(), a.address, person, "")
	}
	return room.String(), nil
}

// === What rooms say ===

// xmpp_room_in takes what a room sends Mochi's own sessions: a message of the
// room, the subject that ends a join's history, a private message from
// someone in it, or an error, which where the room no longer has the account
// in it has it join again.
func xmpp_room_in(a *xmpp_account, s *xmpp_stanza, from jid.JID) {
	room := from.Bare().String()
	joining := xmpp_joining_of(a, room)
	joined := xmpp_joined_of(a, room)
	var m xmpp_message
	if s.decode(&m) != nil {
		return
	}
	kind := s.get("type")
	switch {
	case kind == "error":
		if joined != nil && from.Resourcepart() == "" && xmpp_condition(s) == "not-acceptable" {
			xmpp_room_recover(a, joined)
		}
		return
	case kind != "groupchat":
		if from.Resourcepart() == "" || (joined == nil && joining == nil) {
			return
		}
		// Privately, from someone in the room, as they are known there.
		conversation := "xmpp:" + from.String()
		if sender, known := omemo_sender(a.id, room, from.Resourcepart()); known {
			omemo_read(a.user, a.id, &m, sender, "", "")
		}
		// Taken now by the account's own server, which stamped nothing: a
		// time it carries is its sender's word.
		events := xmpp_events(&m, nil, from, conversation, conversation, from.Resourcepart(), "", false)
		xmpp_payload_add(events, s)
		xmpp_tell(a, events)
		return
	}
	if m.Subject != nil && strings.TrimSpace(m.Body) == "" {
		if joining != nil {
			joining.finish(nil)
		}
		return
	}
	nick := ""
	switch {
	case joining != nil:
		nick = joining.nick
	case joined != nil:
		nick = joined.nick
	default:
		return
	}
	conversation := "xmpp:" + room
	archive := m.archived(room)
	own := from.Resourcepart() == nick
	id := m.ID
	if m.Origin != nil && m.Origin.ID != "" {
		id = m.Origin.ID
	}
	var events []map[string]any
	if own && xmpp_room_echo(a, id) {
		// The room's copy of what Mochi sent: only the id it gave is news.
		if archive == "" {
			return
		}
		events = []map[string]any{{"kind": "sent", "conversation": conversation, "id": id, "archive": archive}}
	} else {
		// A room's encrypted message is read from the person the room shows
		// its sender to be.
		if sender, known := omemo_sender(a.id, room, from.Resourcepart()); known {
			omemo_read(a.user, a.id, &m, sender, room, archive)
		} else if own {
			omemo_read(a.user, a.id, &m, a.address, room, archive)
		}
		events = xmpp_events(&m, m.Delay, from, conversation, "xmpp:"+from.String(), from.Resourcepart(), archive, own)
		xmpp_payload_add(events, s)
	}
	if joining != nil && joining.add(events...) {
		return
	}
	// The room's latest message, a live one, came now, whatever time it
	// claims, kept once the apps have taken it (xmpp_room_taken).
	for _, event := range events {
		if event["kind"] == "message" {
			at, user, account := now(), a.user, a.id
			xmpp_queue(user, func() {
				if xmpp_room_taken(user, func() { xmpp_inform(a, events) }) {
					db_user_brief(user, "networks").exec("update joined set seen=? where account=? and room=?", at, account, room)
				}
			})
			return
		}
	}
	xmpp_tell(a, events)
}

// xmpp_room_heard takes a room's presence for Mochi's own sessions: whether a
// join worked, who is in the room and in what role, and the account being
// put out of it, which the apps hear as the room left. The account is put out
// only where the room says so: put out (307), banned (301), no longer a
// member (321), the room become for members (322), or the room ended. Its
// echo of Mochi's own sessions leaving, a nick changed (303), the service
// going down (332) or no reason given leave the room kept, and the next check
// joins it again. It reports whether the presence was a room's.
func xmpp_room_heard(a *xmpp_account, s *xmpp_stanza, from jid.JID) bool {
	room := from.Bare().String()
	joining := xmpp_joining_of(a, room)
	joined := xmpp_joined_of(a, room)
	if joining == nil && joined == nil {
		return false
	}
	var p xmpp_presence
	if s.decode(&p) != nil {
		return true
	}
	nick := ""
	if joining != nil {
		nick = joining.nick
	} else {
		nick = joined.nick
	}
	codes := p.codes()
	self := codes["110"] || from.Resourcepart() == nick
	conversation := "xmpp:" + room
	switch {
	case p.Type == "error":
		if joining != nil {
			joining.finish(xmpp_denial{xmpp_condition(s)})
		}
	case self && p.Type == "unavailable":
		var ended struct {
			User *struct {
				Destroy *struct{} `xml:"destroy"`
			} `xml:"http://jabber.org/protocol/muc#user x"`
		}
		s.decode(&ended)
		removed := codes["307"] || codes["301"] || codes["321"] || codes["322"] || (ended.User != nil && ended.User.Destroy != nil)
		if !removed && xmpp_room_left(a, room) {
			return true
		}
		if joining != nil {
			joining.finish(fmt.Errorf("the room put the account out"))
			return true
		}
		if !removed {
			return true
		}
		kept := xmpp_room_drop(a, room)
		xmpp_bookmark_drop(a, room)
		if kept {
			xmpp_tell(a, []map[string]any{{"kind": "room", "conversation": conversation, "left": true}})
		}
	case self:
		if joining != nil {
			joining.lock.Lock()
			first := !joining.entered
			joining.entered = true
			joining.lock.Unlock()
			// The subject ends the history; a room that sends none is taken
			// to have sent it all a moment after confirming the join.
			if first {
				time.AfterFunc(xmpp_history_wait, func() { joining.finish(nil) })
			}
		}
	case from.Resourcepart() != "":
		event := map[string]any{"kind": "member", "conversation": conversation, "id": "xmpp:" + from.String(), "name": from.Resourcepart(), "left": p.Type == "unavailable"}
		if item := p.item(); item != nil {
			event["role"], event["affiliation"] = item.Role, item.Affiliation
			// A room that shows who its people are gives each one's own
			// address, which their devices are encrypted to (phase 27).
			if address, err := jid.Parse(item.JID); err == nil && item.JID != "" {
				event["address"] = address.Bare().String()
			}
			omemo_occupant(a.id, room, from.Resourcepart(), item.JID, p.Type == "unavailable")
		} else {
			omemo_occupant(a.id, room, from.Resourcepart(), "", p.Type == "unavailable")
		}
		if joining != nil && joining.add(event) {
			return true
		}
		xmpp_tell(a, []map[string]any{event})
	}
	return true
}

// === Keeping the rooms ===

// xmpp_room_rejoin joins a room again, under the nick it went by there or
// else the name that nick was taken from (xmpp_nicks), asking for what came
// since its latest message, and tells the apps what it said meanwhile; a
// room that will not have the account is left. Nothing is joined for a user
// gone quiet (user_quiet), read afresh, whose sessions left their rooms
// (xmpp_rooms_withdraw). A room of this server's made since the account kept
// the address is not the room it kept: that one ended with no end that
// reached the account - one not persisting gone once empty, or one gone while
// the server was down - and the one there now is someone else's, unless the
// account belongs to it (conference_belongs), as to one its own client made
// again: that one is kept as joined now, as a join of it keeps it
// (xmpp_room_keep), and joined again. From someone else's the account is let
// go as the room's end lets it go (xmpp_room_over), joining nothing, its
// bookmarks of the room made before the room there now going: one made since
// is of that room, as a client that joined it bookmarks it, and stays. One
// kept since the room there now was made is joined again; a room on another
// server has no making here.
func xmpp_room_rejoin(a *xmpp_account, j *xmpp_joined) error {
	room, err := jid.Parse(j.room)
	if err != nil || user_quiet_now(a.user.UID) {
		return nil
	}
	row, _ := db_user_brief(a.user, "networks").row("select created from joined where account=? and room=?", a.id, strings.ToLower(j.room))
	if made := conference_made(j.room); row != nil && made > row_int(row, "created") {
		if !conference_belongs(j.room, a.address.String()) {
			var bookmarks []xmpp_published
			for _, b := range xmpp_bookmarks(a, j.room) {
				if b.updated < made {
					bookmarks = append(bookmarks, b)
				}
			}
			xmpp_room_over(a, j.room, user_quiet_now(a.user.UID), xmpp_room_unkeep(a, j.room, row_int(row, "created")), bookmarks)
			return nil
		}
		db_user_brief(a.user, "networks").exec("update joined set created=? where account=? and room=?", now(), a.id, strings.ToLower(j.room))
	}
	if _, err := xmpp_room_seat(a, room, xmpp_nicks(j.nick, a.address.Localpart(), xmpp_bookmark_nick(a, j.room)), j.name, j.seen, false); err != nil {
		debug("XMPP account %s: room %s not joined again: %v", a.address, j.room, err)
		// Only a room's refusal puts the account out of it, as the room
		// putting it out does (xmpp_room_heard): it goes from the bookmarks
		// too, so the account's clients do not join again a room chat no
		// longer shows. A passing failure leaves it to be tried again. A room
		// not found ended while Mochi's own sessions were not in it to hear it
		// end - the user quiet, the room having forgotten them, or the server
		// down - and one of this server's is not made anew by their joining it
		// (conference_open), where a client joining its bookmark would. A room
		// where others go by every nick the account asks for has refused the
		// nicks alone, and is tried again as a passing failure is.
		if !xmpp_passing(err) && !xmpp_taken(err) {
			kept := xmpp_room_drop(a, j.room)
			xmpp_bookmark_drop(a, j.room)
			if kept {
				xmpp_tell(a, []map[string]any{{"kind": "room", "conversation": "xmpp:" + j.room, "left": true}})
			}
		}
		return err
	}
	return nil
}

// xmpp_room_drop stops keeping a room for an account, and reports whether it
// was kept. A room goes in more than one way at once - the room putting the
// account out (xmpp_room_heard), its end here (xmpp_room_unkeep), a refusal
// (xmpp_room_rejoin), a client's bookmark withdrawn (xmpp_bookmark_withdrawn)
// - and the one that took it tells the apps the room was left, once.
func xmpp_room_drop(a *xmpp_account, room string) bool {
	result, err := db_user_brief(a.user, "networks").internal.Exec("delete from joined where account=? and room=?", a.id, strings.ToLower(room))
	if err != nil {
		return false
	}
	taken, _ := result.RowsAffected()
	return taken > 0
}

// xmpp_room_unkeep stops keeping a room for an account as its end here goes
// (xmpp_rooms_ended, xmpp_room_rejoin), only as Mochi's own sessions kept it
// when it was judged to go: since the moment then read. One a join has kept
// anew since (xmpp_room_keep) is of a room made at the address after, and
// stays, as does one kept from the second a room there now was made on,
// which the end takes for that room's (conference_end.later). It reports
// whether it was kept so, as xmpp_room_drop does.
func xmpp_room_unkeep(a *xmpp_account, room string, created int64) bool {
	query := "delete from joined where account=? and room=? and created=?"
	args := []any{a.id, strings.ToLower(room), created}
	if made := conference_made(room); made > 0 {
		query += " and created<?"
		args = append(args, made)
	}
	result, err := db_user_brief(a.user, "networks").internal.Exec(query, args...)
	if err != nil {
		return false
	}
	taken, _ := result.RowsAffected()
	return taken > 0
}

// xmpp_room_judged runs as a room's end has judged what of an account goes
// with it, before it goes (xmpp_rooms_ended); tests change what is kept
// there.
var xmpp_room_judged = func(a *xmpp_account, room string) {}

// xmpp_rooms_ended lets rooms of this server's that have ended, by address,
// go from each hosted XMPP account here that was of them (conference_end),
// in one pass over the users, as the room putting an account out does
// (xmpp_room_heard): its bookmarks go, and its keeping, the apps told it was
// left where it was kept. An account that was not of it keeps what it kept of
// the address, and one that was keeps a bookmark made since a room was made
// there after it ended (conference_end.bookmarks). What goes goes as it was
// when judged: a keeping a join renewed, or a bookmark a client published
// again, since it was read stays (xmpp_room_unkeep, xmpp_room_over). A user
// whose letting go panics, as a failed database's must() does, is passed
// over, the others let go still. Mochi's own sessions hear the end only
// where they are in the room; where they were not - their user quiet, the
// room having forgotten them - and for an account whose clients alone
// bookmarked it, the room would be joined again, and made anew. A
// bookmark withdrawn is told only to clients available (xmpp_pep_notify),
// which a quiet user (user_quiet, or suspended) has none of. A quiet user's
// room goes too, so that a room someone makes at the address meanwhile is
// not joined as they return as the one that ended; nothing of it would reach
// their apps meanwhile (linked_inbound), so the apps are told it was left as
// they return (xmpp_room_owe). A user being restored is passed over, their
// databases being swapped (user_pending). A quiet user's bookmark goes
// untold, as their address answers as no one's meanwhile. A client of a quiet
// user kept to be put back in the room was let go of it as the room ended
// (xmpp_unkept).
func xmpp_rooms_ended(ended map[string]*conference_end) {
	rows, _ := networks_database().rows("select distinct user from actors where network='xmpp' and deleted=0")
	for _, row := range rows {
		user := user_held(row_string(row, "user"))
		if user == nil || user_pending(user) {
			continue
		}
		guard("rooms ended", nil, func() {
			quiet := user_quiet_now(user.UID)
			for _, account := range accounts_hosted(user, "xmpp") {
				a := xmpp_hosted_of(user, account)
				if a == nil {
					continue
				}
				kept := xmpp_kept_since(a)
				for address, ending := range ended {
					room := strings.ToLower(address)
					if !ending.includes(a, room, kept) {
						continue
					}
					bookmarks := ending.bookmarks(a, room)
					xmpp_room_judged(a, room)
					created, keeps := kept[room]
					xmpp_room_over(a, room, quiet, keeps && xmpp_room_unkeep(a, room, created), bookmarks)
				}
			}
		})
	}
}

// xmpp_kept_since is the rooms Mochi's own sessions on an account keep, each
// with when they began keeping it (xmpp_room_keep).
func xmpp_kept_since(a *xmpp_account) map[string]int64 {
	rows, _ := db_user_brief(a.user, "networks").rows("select room, created from joined where account=?", a.id)
	kept := make(map[string]int64, len(rows))
	for _, row := range rows {
		kept[row_string(row, "room")] = row_int(row, "created")
	}
	return kept
}

// xmpp_room_over lets an account go of a room of this server's that ended
// (xmpp_rooms_ended, xmpp_room_rejoin), its keeping taken by the caller
// (xmpp_room_unkeep) where kept: the bookmarks of it given go, each only as
// it was read (xmpp_published), one a client published again since staying,
// as does one published from the second a room there now was made on
// (conference_end.later), and the apps are told it was left where it was
// kept, or, for a user quiet (user_quiet) as read by the caller, once they
// return (xmpp_room_owe), their bookmark going untold.
func xmpp_room_over(a *xmpp_account, room string, quiet bool, kept bool, bookmarks []xmpp_published) {
	made := conference_made(room)
	for _, b := range bookmarks {
		query := "delete from items where account=? and node=? and item=? and updated<=?"
		args := []any{a.id, xmpp_ns_bookmarks, b.item, b.updated}
		if made > 0 {
			query += " and updated<?"
			args = append(args, made)
		}
		result, err := db_user_brief(a.user, "networks").internal.Exec(query, args...)
		if err != nil {
			continue
		}
		if taken, _ := result.RowsAffected(); taken > 0 && !quiet {
			xmpp_pep_removed(a, xmpp_ns_bookmarks, b.item)
		}
	}
	switch {
	case kept && quiet:
		xmpp_room_owe(a, room)
	case kept:
		xmpp_tell(a, []map[string]any{{"kind": "room", "conversation": "xmpp:" + room, "left": true}})
	}
}

// xmpp_room_owe keeps for a quiet user that a room they kept ended, the
// apps to be told it was left once they are not (xmpp_rooms_owed): what is
// told meanwhile does not reach them (linked_inbound). It is kept among the
// internal settings of the user's own database, so it goes with them, and
// goes with the account (xmpp_account_gone). A user no longer quiet as it is
// kept, whose return may have passed it by, is told at once.
func xmpp_room_owe(a *xmpp_account, room string) {
	db := db_user(a.user, "user")
	if db == nil {
		return
	}
	db.exec("replace into settings (key, text, number) values (?, ?, ?)", xmpp_owed_prefix(a)+room, room, now())
	db.close()
	if !user_quiet_now(a.user.UID) {
		xmpp_rooms_owed(a)
	}
}

// xmpp_owed_prefix begins the key of each room an account is owed the end
// of (xmpp_room_owe).
func xmpp_owed_prefix(a *xmpp_account) string {
	return "xmpp/ended/" + a.id + "/"
}

// xmpp_rooms_owed tells the apps that each room that ended while the
// account's user was quiet (xmpp_room_owe) was left, as the end tells them of
// an active user's (xmpp_rooms_ended), once the user is not quiet. Each is
// taken from what is kept before it is told, so of two at once one tells.
func xmpp_rooms_owed(a *xmpp_account) {
	if user_quiet_now(a.user.UID) {
		return
	}
	db := db_user(a.user, "user")
	defer db.close()
	if db == nil {
		return
	}
	prefix := xmpp_owed_prefix(a)
	rows, _ := db.rows("select key, text from settings where substr(key, 1, length(?))=?", prefix, prefix)
	for _, row := range rows {
		result, err := db.internal.Exec("delete from settings where key=?", row_string(row, "key"))
		if err != nil {
			continue
		}
		if taken, _ := result.RowsAffected(); taken > 0 {
			xmpp_tell(a, []map[string]any{{"kind": "room", "conversation": "xmpp:" + row_string(row, "text"), "left": true}})
		}
	}
}

// xmpp_room_recover joins a room again that has said it no longer has the
// account in it, unless a join or another such rejoin of it is under way:
// one error after another starts one rejoin.
func xmpp_room_recover(a *xmpp_account, j *xmpp_joined) {
	key := a.id + " " + strings.ToLower(j.room)
	xmpp_joinings_lock.Lock()
	if xmpp_joinings[key] != nil || xmpp_rejoining[key] {
		xmpp_joinings_lock.Unlock()
		return
	}
	xmpp_rejoining[key] = true
	xmpp_joinings_lock.Unlock()
	go func() {
		defer func() {
			xmpp_joinings_lock.Lock()
			delete(xmpp_rejoining, key)
			xmpp_joinings_lock.Unlock()
		}()
		guard("room rejoin", nil, func() { xmpp_room_rejoin(a, j) })
	}()
}

// xmpp_rooms_retry tries again the rooms not joined at start for a passing
// reason, each still kept, until joined or refused, or until the quarter-hourly
// check that follows takes them over. Each is read again as its turn comes,
// as xmpp_rooms_enter reads them: one joined meanwhile asks for what came
// since it was, under the nick it went by.
func xmpp_rooms_retry(pending []*xmpp_joined, accounts []*xmpp_account) {
	for n := 0; len(pending) > 0 && n < len(xmpp_retries) && xmpp_retries[n] < xmpp_presence_ping; n++ {
		time.Sleep(xmpp_retry(n))
		if !network_enabled("xmpp") {
			return
		}
		var still []*xmpp_joined
		var waiting []*xmpp_account
		for i, kept := range pending {
			a := xmpp_account_of(accounts[i].address)
			if a == nil {
				continue
			}
			j := xmpp_joined_of(a, kept.room)
			if j == nil {
				continue
			}
			if err := xmpp_room_rejoin(a, j); err != nil && (xmpp_passing(err) || xmpp_taken(err)) {
				still = append(still, j)
				waiting = append(waiting, a)
			}
		}
		pending, accounts = still, waiting
	}
}

// xmpp_rooms_manager joins each account's rooms again once the server has
// started, and asks each room every quarter of an hour whether the account is
// still in it, joining it again where it is not. Each pass is guarded: one
// that panics is logged, and the next runs as ever.
func xmpp_rooms_manager() {
	time.Sleep(10 * time.Second)
	guard("XMPP rooms", nil, func() { xmpp_rooms_check(true) })
	for range time.Tick(xmpp_presence_ping) {
		if network_enabled("xmpp") {
			guard("XMPP rooms", nil, func() { xmpp_rooms_check(false) })
		}
	}
}

// xmpp_rooms_check joins every room kept, or on a later pass asks each room
// whether the account is in it.
func xmpp_rooms_check(start bool) {
	if !network_enabled("xmpp") {
		return
	}
	var pending []*xmpp_joined
	var accounts []*xmpp_account
	for _, a := range xmpp_hosted() {
		if start {
			for _, j := range xmpp_rooms_enter(a) {
				pending = append(pending, j)
				accounts = append(accounts, a)
			}
			continue
		}
		for _, j := range xmpp_rooms_kept(a) {
			full, err := jid.Parse(j.room + "/" + j.nick)
			if err != nil {
				continue
			}
			if _, err := xmpp_ask(context.Background(), a, full, "get", `<ping xmlns="`+xmpp_ns_ping+`"/>`); err != nil {
				xmpp_room_rejoin(a, j)
			}
		}
	}
	if len(pending) > 0 {
		go guard("rooms retry", nil, func() { xmpp_rooms_retry(pending, accounts) })
	}
}

// xmpp_rooms_kept is the rooms kept for an account, in the order joined.
func xmpp_rooms_kept(a *xmpp_account) []*xmpp_joined {
	rows, _ := db_user_brief(a.user, "networks").rows("select room, nick, name, seen from joined where account=? order by created", a.id)
	var out []*xmpp_joined
	for _, row := range rows {
		out = append(out, &xmpp_joined{room: row_string(row, "room"), nick: row_string(row, "nick"), name: row_string(row, "name"), seen: row_int(row, "seen")})
	}
	return out
}

// xmpp_rooms_enter joins again each room kept for an account (xmpp_room_rejoin)
// and answers those not joined for a passing reason, to be tried again. Each
// is read again as its turn comes, the rooms before it having taken as long
// as they took to answer: one left meanwhile is not joined, and one joined
// meanwhile asks for what came since it was. The rooms that ended while its
// user was quiet are told to the apps as left first (xmpp_rooms_owed).
func xmpp_rooms_enter(a *xmpp_account) []*xmpp_joined {
	xmpp_rooms_owed(a)
	var pending []*xmpp_joined
	for _, kept := range xmpp_rooms_kept(a) {
		j := xmpp_joined_of(a, kept.room)
		if j == nil {
			continue
		}
		if err := xmpp_room_rejoin(a, j); err != nil && (xmpp_passing(err) || xmpp_taken(err)) {
			pending = append(pending, j)
		}
	}
	return pending
}

// xmpp_rooms_announce shows each room Mochi's own sessions on an account are
// in the presence they now have.
func xmpp_rooms_announce(a *xmpp_account) {
	rows, _ := db_user_brief(a.user, "networks").rows("select room, nick from joined where account=?", a.id)
	inner := xmpp_room_presence(a)
	for _, row := range rows {
		if full, err := jid.Parse(row_string(row, "room") + "/" + row_string(row, "nick")); err == nil {
			xmpp_route(xmpp_make("presence", inner), a.mochi(), full)
		}
	}
}

// xmpp_rooms_withdraw has Mochi's own sessions on an account leave each room
// they are in as its user goes quiet (user_quiet), of whom nothing is
// published, so none lists them among its occupants meanwhile; each stays
// kept, to be joined again once the user is not (xmpp_rooms_return). Each
// leaving is kept as said (xmpp_room_withdraw), so a room's late echo is not
// taken for the account being put out.
func xmpp_rooms_withdraw(a *xmpp_account) {
	for _, j := range xmpp_rooms_kept(a) {
		if room, err := jid.Parse(j.room); err == nil {
			xmpp_room_withdraw(a, room, j.nick)
		}
	}
}

// xmpp_rooms_return has Mochi's own sessions on an account join again each
// room kept, as they do when the server starts (xmpp_rooms_enter), once its
// user is no longer quiet. It runs apart from the telling that asked for it,
// which it would hold up for as long as the rooms take to answer; a room not
// joined for a passing reason is tried again (xmpp_rooms_retry).
func xmpp_rooms_return(a *xmpp_account) {
	xmpp_running.Add(1)
	go func() {
		defer xmpp_running.Done()
		guard("rooms return", nil, func() {
			pending := xmpp_rooms_enter(a)
			if len(pending) > 0 {
				accounts := make([]*xmpp_account, len(pending))
				for i := range accounts {
					accounts[i] = a
				}
				go guard("rooms retry", nil, func() { xmpp_rooms_retry(pending, accounts) })
			}
		})
	}()
}
