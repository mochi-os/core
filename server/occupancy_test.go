// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"mellium.im/xmpp/jid"
)

// TestXMPPHostedRooms: chat joins a room by its address through a hosted
// account, as Mochi's own sessions under the account's name, and is told of
// the room, who is in it in what role at what address and its recent past,
// in that order, before the join returns; what the room says comes to chat,
// and what chat sends comes back with the room's id only; the room is kept
// in the account's bookmarks, which its clients are told of; leaving it
// withdraws the bookmark. A room a client bookmarks to be joined is joined,
// and left once the bookmark goes. Put out of a room, chat hears it left. A
// room whose service no longer has the account in it is joined again.
func TestXMPPHostedRooms(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	client := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	room := "club@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_whois", "anyone")
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g0"><body>Earlier</body></message>`)
	alice.expect(t, "the echo", "Earlier")

	joined := sl_decode(xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})).(map[string]any)
	if joined["conversation"] != "xmpp:"+room || joined["name"] != "Club" {
		t.Fatalf("THE POINT: the join: %v", joined)
	}
	env.log.lock.Lock()
	var kinds []string
	for _, e := range env.log.events {
		if e["account"] == "x2" && e["conversation"] == "xmpp:"+room {
			kinds = append(kinds, e["kind"].(string))
		}
	}
	env.log.lock.Unlock()
	if strings.Join(kinds, " ") != "room member message" {
		t.Errorf("THE POINT: what chat was told before the join returned, in order: %v", kinds)
	}
	member := env.log.find(t, "member", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "xmpp:"+room+"/Alice" })
	if member["role"] != "moderator" || member["affiliation"] != "owner" {
		t.Errorf("THE POINT: the room's roles: %v", member)
	}
	if member["address"] != "alice@example.com" {
		t.Errorf("THE POINT: the address a room that shows it gives, bare, for encrypting to: %v", member)
	}
	alice.expect(t, "the room told of Mochi's own sessions", `from="`+room+`/bob"`, `jid="bob@example.com/mochi"`)
	client.expect(t, "THE POINT: the account's clients told of the bookmark", "urn:xmpp:bookmarks:1", `id="`+room+`"`, `autojoin="true"`)

	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>Hi Mochi</body></message>`)
	said := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["body"] == "Hi Mochi" })
	if said["from"] != "xmpp:"+room+"/Alice" || said["room"] != true || said["archive"] == "" || said["own"] != false {
		t.Errorf("THE POINT: the room's message to chat: %v", said)
	}
	sent := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), xmpp_object("conversation", "xmpp:"+room, "content", "From Mochi")}, sl.Tuple{sl.String("key"), sl.String("chat|k1")})).(map[string]any)
	if sent["id"] != "chat|k1" {
		t.Errorf("the message's id: %v", sent)
	}
	alice.expect(t, "THE POINT: chat's message in the room", `from="`+room+`/bob"`, "From Mochi")
	echo := env.log.find(t, "sent", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|k1" })
	if echo["archive"] == "" {
		t.Errorf("THE POINT: the room's id for chat's message: %v", echo)
	}
	env.log.lock.Lock()
	for _, e := range env.log.events {
		if e["kind"] == "message" && e["body"] == "From Mochi" {
			t.Errorf("chat was told its own message as new: %v", e)
		}
	}
	env.log.lock.Unlock()

	xmpp_call(t, env.bob, api_account_room_leave, sl.Tuple{sl.String("x2"), sl.String("xmpp:" + room)})
	alice.expect(t, "THE POINT: Mochi's own sessions left the room", `from="`+room+`/bob"`, `type="unavailable"`)
	client.expect(t, "the bookmark withdrawn", "urn:xmpp:bookmarks:1", `<retract id="`+room+`"`)
	if xmpp_joined_of(xmpp_account_of(mustjid("bob@example.com")), room) != nil {
		t.Error("the room is still kept")
	}
	time.Sleep(200 * time.Millisecond)
	env.log.lock.Lock()
	for _, e := range env.log.events {
		if e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
			t.Errorf("chat told of a leave it asked for as if the account were put out: %v", e)
		}
	}
	env.log.lock.Unlock()

	// A client's bookmark is joined, and left once withdrawn.
	den := "den@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + den + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "a second room", `from="`+den+`/Alice"`, `code="201"`)
	xmpp_configure(t, alice, den, "c2", "muc#roomconfig_roomname", "Den", "muc#roomconfig_persistentroom", "1")
	client.send(`<iq xmlns="jabber:client" type="set" id="b1"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="` + den + `"><conference xmlns="urn:xmpp:bookmarks:1" name="Den" autojoin="true"><nick>bobby</nick></conference></item></publish></pubsub></iq>`)
	client.expect(t, "the bookmark kept", `id="b1"`, `type="result"`)
	alice.expect(t, "THE POINT: a client's bookmark joined", `from="`+den+`/bobby"`)
	env.log.find(t, "room", func(e map[string]any) bool {
		return e["account"] == "x2" && e["conversation"] == "xmpp:"+den && e["name"] == "Den"
	})
	client.send(`<iq xmlns="jabber:client" type="get" id="b2"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"/></pubsub></iq>`)
	client.expect(t, "the bookmarks read", `id="b2"`, `id="`+den+`"`)
	client.send(`<iq xmlns="jabber:client" type="set" id="b3"><pubsub xmlns="http://jabber.org/protocol/pubsub"><retract node="urn:xmpp:bookmarks:1" notify="true"><item id="` + den + `"/></retract></pubsub></iq>`)
	alice.expect(t, "THE POINT: a withdrawn bookmark left", `from="`+den+`/bobby"`, `type="unavailable"`)
	env.log.find(t, "room", func(e map[string]any) bool {
		return e["account"] == "x2" && e["conversation"] == "xmpp:"+den && e["left"] == true
	})

	// Put out of a room, chat hears it left; a room that forgot the account
	// is joined again.
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	xmpp_affiliate(t, alice, room, "k1", `<item nick="bob" role="none"/>`)
	env.log.find(t, "room", func(e map[string]any) bool {
		return e["account"] == "x2" && e["conversation"] == "xmpp:"+room && e["left"] == true
	})
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	c := conference_of(room)
	c.lock.Lock()
	delete(c.occupants, "bob")
	c.lock.Unlock()
	alice.forget()
	xmpp_rooms_check(false)
	alice.expect(t, "THE POINT: a room that forgot the account joined again", `from="`+room+`/bob"`)
}

// TestXMPPHostedRoomsLeftWhileQuiet: Mochi's own sessions leave the rooms
// they are in as their user closes their account, or is suspended, so no
// room lists them meanwhile; each room stays kept, and is joined again, as a
// join does, once the closing is cancelled or the suspension lifted, also
// where nothing remembers their leaving, as when the server started while
// the user was closing.
func TestXMPPHostedRoomsLeftWhileQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	room := "club@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	in := func() bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	// Each join tells chat of the room.
	joins := func() int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] != true {
				n++
			}
		}
		return n
	}
	cancel := func() {
		if code := closure_cancelled(env.alice.UID); code != 200 {
			t.Fatalf("cancel = %d", code)
		}
	}
	if !in() || joins() != 1 {
		t.Fatalf("CONTROL: alice's own sessions in the room %v, chat told of it %d times", in(), joins())
	}

	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "THE POINT: closing takes Mochi's own sessions out of the room", func() bool { return !in() })
	j := xmpp_joined_of(a, room)
	if j == nil {
		t.Fatal("THE POINT: the room is no longer kept while closing")
	}
	// A rejoin that set out as the user closed, as the quarter-hourly check
	// does finding the room not answering, joins nothing.
	shown := func() int { return len(owner.heard("<presence", `from="`+room+`/alice"`)) }
	wait(t, "CONTROL: bob told Mochi's own sessions left the room", func() bool {
		return len(owner.heard("<presence", `from="`+room+`/alice"`, `type="unavailable"`)) == 1
	})
	before := shown()
	go xmpp_room_rejoin(a, j)
	time.Sleep(300 * time.Millisecond)
	if shown() != before {
		t.Error("THE POINT: a rejoin while the user is closing joined Mochi's own sessions to the room")
	}
	cancel()
	wait(t, "THE POINT: cancelling joins the room again, as a join does", func() bool { return in() && joins() == 2 })

	user_suspend(env.alice.UID)
	wait(t, "THE POINT: suspending takes Mochi's own sessions out of the room", func() bool { return !in() })
	user_activate(env.alice.UID)
	wait(t, "THE POINT: lifting the suspension joins the room again, as a join does", func() bool { return in() && joins() == 3 })

	// A server started while the user was closing, or suspended, knows
	// nothing of the rooms left: the cancel, or the activation, joins them
	// all the same.
	forgotten := func() {
		presence_settle()
		xmpp_shown_lock.Lock()
		delete(xmpp_shown, a.id)
		xmpp_shown_lock.Unlock()
	}
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing again takes Mochi's own sessions out of the room", func() bool { return !in() })
	forgotten()
	cancel()
	wait(t, "THE POINT: the cancel joins the room again where nothing remembers leaving it", func() bool { return in() && joins() == 4 })
	user_suspend(env.alice.UID)
	wait(t, "CONTROL: suspending again takes Mochi's own sessions out of the room", func() bool { return !in() })
	forgotten()
	user_activate(env.alice.UID)
	wait(t, "THE POINT: the activation joins the room again where nothing remembers leaving it", func() bool { return in() && joins() == 5 })

	// Quiet while being restored, they are joined again by the first telling
	// once the restore has made the account active, which lifts nothing.
	users := db_open("db/users.db")
	users.exec("update users set status='pending-restore' where uid=?", env.alice.UID)
	presence_notify(env.alice.UID)
	wait(t, "CONTROL: a restoring user's own sessions out of the room", func() bool { return !in() })
	users.exec("update users set status='active' where uid=?", env.alice.UID)
	presence_notify(env.alice.UID)
	wait(t, "THE POINT: a telling once the restore is done joins the room again, as a join does", func() bool { return in() && joins() == 6 })
}

// TestXMPPHostedRoomGoneWhileAway: a room of this server's that went with no
// end the accounts here were told of (TestXMPPHostedRoomEnded has those) -
// one not persisting, once empty, or one gone while the server was down -
// while Mochi's own sessions on an account were not in it - the user
// suspended, the room having forgotten them, or the server down - is not
// made anew by their joining it again, as the suspension is lifted, the
// quarter-hourly check finds it not answering, or the server starts: it is
// let go, from the bookmarks too, which the account's clients would make it
// anew by joining, and chat is told it was left. Nor does showing it their
// presence make it anew. Someone's client makes a room by joining it as ever.
func TestXMPPHostedRoomGoneWhileAway(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	bookmarked := func(room string) bool {
		found, _ := db_user_brief(env.alice, "networks").exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}
	left := func(room string) bool {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				return true
			}
		}
		return false
	}
	in := func(room string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	create := func(room string) {
		t.Helper()
		owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "CONTROL: someone's client makes a room by joining it", `from="`+room+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, room, "c-"+room, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
		xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
		if !in(room) || !bookmarked(room) || xmpp_joined_of(a, room) == nil {
			t.Fatalf("CONTROL: %s joined %v, bookmarked %v, kept %v", room, in(room), bookmarked(room), xmpp_joined_of(a, room) != nil)
		}
	}
	// The room goes with no end anyone is told of.
	end := func(room string) {
		t.Helper()
		conference_of(room).forget()
		if conference_of(room) != nil || xmpp_joined_of(a, room) == nil {
			t.Fatalf("CONTROL: %s still there, or no longer kept for the account, which did not hear it go", room)
		}
	}
	gone := func(what string, room string) {
		t.Helper()
		wait(t, "THE POINT: "+what+": the room that ended let go and chat told", func() bool { return xmpp_joined_of(a, room) == nil && left(room) })
		if bookmarked(room) {
			t.Errorf("THE POINT: %s: the bookmark of the room that ended kept", what)
		}
		time.Sleep(300 * time.Millisecond)
		if conference_of(room) != nil {
			t.Errorf("THE POINT: %s: the room that ended made anew", what)
		}
	}

	// Ended once the room had forgotten Mochi's sessions: their presence
	// shown to it, and the quarter-hourly check that finds it not answering.
	den := "den@rooms.example.com"
	create(den)
	c := conference_of(den)
	c.lock.Lock()
	delete(c.occupants, "alice")
	c.lock.Unlock()
	end(den)
	xmpp_rooms_announce(a)
	time.Sleep(300 * time.Millisecond)
	if conference_of(den) != nil {
		t.Error("THE POINT: Mochi's own sessions' presence made anew a room that ended")
	}
	xmpp_rooms_check(false)
	gone("the quarter-hourly check", den)

	// Ended while the user was suspended: lifting the suspension joins their
	// rooms again.
	club := "club@rooms.example.com"
	create(club)
	user_suspend(env.alice.UID)
	wait(t, "CONTROL: suspending takes Mochi's own sessions out of the room", func() bool { return !in(club) })
	end(club)
	user_activate(env.alice.UID)
	gone("the suspension lifted", club)

	// Gone while the server was down: the server starting joins every room
	// kept.
	hall := "hall@rooms.example.com"
	create(hall)
	end(hall)
	xmpp_rooms_check(true)
	gone("the server started", hall)
}

// TestXMPPHostedRoomRemade: a room of this server's that went with no end the
// account was told of, where someone else has made a room since, is not
// joined again as the one Mochi's own sessions kept, as the server starts or
// the user returns: they are let go of it, from the bookmarks too, chat told
// it was left, once, and the room there now goes on without them. A room
// joined since it was made, which forgot them, is joined again, as is one
// kept from before it was made that a join of it kept anew (xmpp_room_keep).
func TestXMPPHostedRoomRemade(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	bookmarked := func(room string) bool {
		found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}
	lefts := func(room string) int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				n++
			}
		}
		return n
	}
	in := func(room string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	create := func(room string, id string) {
		t.Helper()
		owner.forget()
		owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, room, id, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	}
	join := func(room string) {
		t.Helper()
		xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
		if !in(room) || !bookmarked(room) || xmpp_joined_of(a, room) == nil {
			t.Fatalf("CONTROL: %s joined %v, bookmarked %v, kept %v", room, in(room), bookmarked(room), xmpp_joined_of(a, room) != nil)
		}
	}

	// The club goes while the server is down, a minute after alice's account
	// joined and bookmarked it, and bob makes a room at its address again.
	club := "club@rooms.example.com"
	create(club, "c1")
	join(club)
	conference_of(club).forget()
	alice.exec("update joined set created=created-60 where account='x1' and room=?", club)
	alice.exec("update items set updated=updated-60 where account='x1' and node=? and item=?", xmpp_ns_bookmarks, club)
	create(club, "c2")
	if made, row := conference_made(club), xmpp_joined_of(a, club); made == 0 || row == nil {
		t.Fatalf("CONTROL: the room made again at %d, the one that went still kept %v", made, row != nil)
	}

	// A room joined since it was made, that forgot Mochi's own sessions.
	den := "den@rooms.example.com"
	create(den, "c3")
	join(den)
	c := conference_of(den)
	c.lock.Lock()
	delete(c.occupants, "alice")
	c.lock.Unlock()

	// A room kept from before it was made, kept anew by a join of it.
	hall := "hall@rooms.example.com"
	create(hall, "c4")
	alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', 'Hall', 0, 1)", hall)
	xmpp_room_keep(a, mustjid(hall), "alice", "Hall", 0)
	if in(den) || in(hall) {
		t.Fatalf("CONTROL: alice's own sessions in the den %v, the hall %v, before they join again", in(den), in(hall))
	}

	xmpp_rooms_enter(a)
	if in(club) || len(owner.heard("<presence", `from="`+club+`/alice"`)) > 0 {
		t.Error("THE POINT: the room someone made where the one that went was joined as that one")
	}
	wait(t, "THE POINT: chat told the room that went was left", func() bool { return lefts(club) > 0 })
	time.Sleep(300 * time.Millisecond)
	if n := lefts(club); n != 1 {
		t.Errorf("THE POINT: chat told the room that went was left %d times, want once", n)
	}
	if xmpp_joined_of(a, club) != nil || bookmarked(club) {
		t.Errorf("THE POINT: the room that went still kept %v, or bookmarked %v", xmpp_joined_of(a, club) != nil, bookmarked(club))
	}
	if conference_of(club) == nil {
		t.Error("THE POINT: the room someone made where the one that went was ended")
	}
	if !in(den) || xmpp_joined_of(a, den) == nil || !bookmarked(den) || lefts(den) != 0 {
		t.Errorf("THE POINT: a room joined since it was made: joined again %v, kept %v, bookmarked %v, chat told it was left %d times", in(den), xmpp_joined_of(a, den) != nil, bookmarked(den), lefts(den))
	}
	if !in(hall) || xmpp_joined_of(a, hall) == nil || lefts(hall) != 0 {
		t.Errorf("THE POINT: a room kept anew by a join of it: joined again %v, kept %v, chat told it was left %d times", in(hall), xmpp_joined_of(a, hall) != nil, lefts(hall))
	}
}

// TestXMPPHostedRoomRemadeOwn: a room of this server's made since the account
// kept the address, which the account belongs to - one its own client made
// again, the account its owner, or one its client is in - is kept as joined
// now and joined again as the server starts, from the bookmarks too, chat
// told nothing. One someone else made there, which the account does not
// belong to, is let go of, chat told it was left once.
func TestXMPPHostedRoomRemadeOwn(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	phone := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	bookmarked := func(room string) bool {
		found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}
	lefts := func(room string) int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				n++
			}
		}
		return n
	}
	in := func(room string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	create := func(client *xmpp_raw_client, room string, nick string, id string) {
		t.Helper()
		client.forget()
		client.send(`<presence xmlns="jabber:client" to="` + room + `/` + nick + `"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		client.expect(t, "the room made", `from="`+room+`/`+nick+`"`, `code="201"`)
		xmpp_configure(t, client, room, id, "muc#roomconfig_persistentroom", "1")
	}
	// Mochi's own sessions join the room, kept and bookmarked as from before
	// it was made, and, as after a restart, are not among its occupants.
	stale := func(room string) {
		t.Helper()
		xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
		if !in(room) || !bookmarked(room) || xmpp_joined_of(a, room) == nil {
			t.Fatalf("CONTROL: %s joined %v, bookmarked %v, kept %v", room, in(room), bookmarked(room), xmpp_joined_of(a, room) != nil)
		}
		alice.exec("update joined set created=? where account='x1' and room=?", conference_made(room)-60, room)
		alice.exec("update items set updated=? where account='x1' and node=? and item=?", conference_made(room)-60, xmpp_ns_bookmarks, room)
		c := conference_of(room)
		c.lock.Lock()
		delete(c.occupants, "alice")
		c.lock.Unlock()
	}

	// A room alice's own client made again, and has left.
	own := "own@rooms.example.com"
	create(phone, own, "Phone", "c1")
	phone.send(`<presence xmlns="jabber:client" type="unavailable" to="` + own + `/Phone"/>`)
	phone.expect(t, "the room left", `from="`+own+`/Phone"`, `type="unavailable"`)
	stale(own)

	// A room bob made that alice's own client is in.
	seat := "seat@rooms.example.com"
	create(owner, seat, "Bob", "c2")
	phone.send(`<presence xmlns="jabber:client" to="` + seat + `/Phone"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	phone.expect(t, "the room joined", `from="`+seat+`/Phone"`, `code="110"`)
	stale(seat)

	// A room bob made that alice does not belong to.
	club := "club@rooms.example.com"
	create(owner, club, "Bob", "c3")
	stale(club)

	xmpp_rooms_enter(a)
	for _, room := range []string{own, seat} {
		if !in(room) || xmpp_joined_of(a, room) == nil || !bookmarked(room) || lefts(room) != 0 {
			t.Errorf("THE POINT: %s, which alice belongs to: joined again %v, kept %v, bookmarked %v, chat told it was left %d times", room, in(room), xmpp_joined_of(a, room) != nil, bookmarked(room), lefts(room))
		}
		if row, _ := alice.row("select created from joined where account='x1' and room=?", room); row != nil && row_int(row, "created") < conference_made(room) {
			t.Errorf("THE POINT: %s kept as joined before it was made", room)
		}
	}
	wait(t, "THE POINT: chat told the room someone else made was left", func() bool { return lefts(club) > 0 })
	time.Sleep(300 * time.Millisecond)
	if in(club) || xmpp_joined_of(a, club) != nil || bookmarked(club) || lefts(club) != 1 {
		t.Errorf("THE POINT: the room someone else made: joined %v, kept %v, bookmarked %v, chat told it was left %d times, want once", in(club), xmpp_joined_of(a, club) != nil, bookmarked(club), lefts(club))
	}
	if conference_of(club) == nil {
		t.Error("THE POINT: the room someone else made was ended")
	}
}

// TestXMPPHostedRoomRemadeGrantedOwner: a room someone else made at the
// address of a room alice's own sessions kept, its owner giving alice its
// ownership unasked, is not hers: joining her rooms again lets her go of the
// address rather than take that room for the one she kept.
func TestXMPPHostedRoomRemadeGrantedOwner(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	club := "club@rooms.example.com"
	lefts := func() int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+club && e["left"] == true {
				n++
			}
		}
		return n
	}
	owner.send(`<presence xmlns="jabber:client" to="` + club + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `from="`+club+`/Bob"`, `code="201"`)
	xmpp_configure(t, owner, club, "c1", "muc#roomconfig_persistentroom", "1")
	xmpp_affiliate(t, owner, club, "a1", `<item affiliation="owner" jid="alice@example.com"/>`)
	// Alice's own sessions kept the address from before the room was made.
	alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', '', 0, ?)", club, conference_made(club)-60)
	granted := ""
	room := conference_of(club)
	room.locked(func() { granted = room.affiliation("alice@example.com") })
	if granted != "owner" {
		t.Fatalf("CONTROL: alice made the room's %s, want owner", granted)
	}

	xmpp_rooms_enter(a)
	wait(t, "THE POINT: chat told the room alice was given was left", func() bool { return lefts() > 0 })
	c := conference_of(club)
	c.lock.Lock()
	_, in := c.occupants["alice"]
	c.lock.Unlock()
	if in || xmpp_joined_of(a, club) != nil || lefts() != 1 {
		t.Errorf("THE POINT: the room someone else made and gave alice: joined %v, kept %v, chat told it was left %d times, want once", in, xmpp_joined_of(a, club) != nil, lefts())
	}
}

// TestXMPPHostedRoomRemadeBookmarked: a room Mochi's own sessions kept from
// before the room of this server's now at its address was made, which the
// account does not belong to, is let go of as it is joined again, with its
// bookmark made before that room was made; one a client made since is of the
// room there now, as the room's end has it (conference_end.bookmarks), and
// stays.
func TestXMPPHostedRoomRemadeBookmarked(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	club, den := "club@rooms.example.com", "den@rooms.example.com"
	bookmarked := func(room string) bool {
		found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}

	// Bob made both rooms since alice's own sessions kept their addresses;
	// her client bookmarked the club since, and the den before.
	alice.exec("insert into nodes (account, node, access, maximum, created) values ('x1', ?, 'whitelist', 1000, 1)", xmpp_ns_bookmarks)
	for _, room := range []string{club, den} {
		conference_make(room, "Club", mustjid("bob@example.com"))
		made := conference_made(room)
		if made == 0 {
			t.Fatalf("CONTROL: %s not made", room)
		}
		updated := made - 5
		if room == club {
			updated = made + 5
		}
		alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', 'Club', 0, 1)", room)
		alice.exec("insert into items (account, node, item, payload, updated) values ('x1', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" name=\"Club\" autojoin=\"false\"/>', ?)", xmpp_ns_bookmarks, room, updated)
	}

	for _, room := range []string{club, den} {
		j := xmpp_joined_of(a, room)
		if j == nil {
			t.Fatalf("CONTROL: %s not kept", room)
		}
		if err := xmpp_room_rejoin(a, j); err != nil {
			t.Fatalf("CONTROL: %s joined again: %v", room, err)
		}
		if xmpp_joined_of(a, room) != nil {
			t.Errorf("CONTROL: %s, which someone else made since it was kept, still kept", room)
		}
	}
	if !bookmarked(club) {
		t.Error("THE POINT: a bookmark made since the room there now was made let go of")
	}
	if bookmarked(den) {
		t.Error("CONTROL: a bookmark made before the room there now was made kept")
	}
}

// TestXMPPHostedRoomEnded: a room of this server's that its owner ends goes
// at once from the bookmarks of every account here, and from what the
// account keeps, whether or not Mochi's own sessions were in it to hear the
// end - the room having forgotten them - chat told it was left, once, also
// where they were in it and heard the end too. A quiet user's - closing their
// account, or suspended - goes too, their client sent nothing and chat told
// nothing meanwhile, the end kept for them; chat is told as they return,
// once, the room not made anew, and the end kept no longer. An available
// client is told of the bookmark withdrawn. Another account keeps what it
// keeps of other rooms, and is told nothing.
func TestXMPPHostedRoomEnded(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	phone := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	phone.send(`<presence xmlns="jabber:client"/>`)
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	other := "other@remote.test"
	bob := db_user_brief(env.bob, "networks")
	bob.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, 1)", other)
	bob.exec("insert into items (account, node, item, payload, updated) values ('x2', 'urn:xmpp:bookmarks:1', ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", other)
	bookmarked := func(user *User, account string, room string) bool {
		found, _ := db_user_brief(user, "networks").exists("select 1 from items where account=? and node=? and item=?", account, xmpp_ns_bookmarks, room)
		return found
	}
	lefts := func(account string, room string) int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == account && e["kind"] == "room" && (room == "" || e["conversation"] == "xmpp:"+room) && e["left"] == true {
				n++
			}
		}
		return n
	}
	in := func(room string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	create := func(room string) {
		t.Helper()
		owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, room, "c-"+room, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
		xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
		if !in(room) || !bookmarked(env.alice, "x1", room) || xmpp_joined_of(a, room) == nil {
			t.Fatalf("CONTROL: %s joined %v, bookmarked %v, kept %v", room, in(room), bookmarked(env.alice, "x1", room), xmpp_joined_of(a, room) != nil)
		}
	}
	// The owner ends the room; the accounts here are let go of it at once.
	end := func(room string) {
		t.Helper()
		owner.send(`<iq xmlns="jabber:client" type="set" id="d-` + room + `" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
		owner.expect(t, "the room ended", `id="d-`+room+`"`, `type="result"`)
		conference_endings.Wait()
	}
	ended := func(what string, room string) {
		t.Helper()
		if xmpp_joined_of(a, room) != nil || bookmarked(env.alice, "x1", room) {
			t.Errorf("THE POINT: %s: the room that ended still kept %v, or bookmarked %v", what, xmpp_joined_of(a, room) != nil, bookmarked(env.alice, "x1", room))
		}
		wait(t, "THE POINT: "+what+": chat told the room was left", func() bool { return lefts("x1", room) > 0 })
		time.Sleep(300 * time.Millisecond)
		if n := lefts("x1", room); n != 1 {
			t.Errorf("THE POINT: %s: chat told the room was left %d times, want once", what, n)
		}
	}

	// The end of a room kept for a quiet user, to tell chat as they return.
	owed := func(room string) bool {
		found, _ := db_user_brief(env.alice, "user").exists("select 1 from settings where key=?", "xmpp/ended/x1/"+room)
		return found
	}
	// A quiet user's room loses its bookmark and its keeping at once, chat
	// told nothing until they return.
	kept := func(what string, room string) {
		t.Helper()
		if xmpp_joined_of(a, room) != nil || bookmarked(env.alice, "x1", room) {
			t.Errorf("THE POINT: %s: the room that ended kept %v, or bookmarked %v", what, xmpp_joined_of(a, room) != nil, bookmarked(env.alice, "x1", room))
		}
		if !owed(room) {
			t.Errorf("THE POINT: %s: the room's end not kept to tell chat as the user returns", what)
		}
		time.Sleep(300 * time.Millisecond)
		if n := lefts("x1", room); n != 0 {
			t.Errorf("THE POINT: %s: chat told %d times while the user is quiet that the room was left", what, n)
		}
	}
	returned := func(what string, room string) {
		t.Helper()
		wait(t, "THE POINT: "+what+": chat told the room was left", func() bool { return lefts("x1", room) > 0 })
		time.Sleep(300 * time.Millisecond)
		if n := lefts("x1", room); n != 1 {
			t.Errorf("THE POINT: %s: chat told the room was left %d times, want once", what, n)
		}
		if owed(room) {
			t.Errorf("THE POINT: %s: the room's end still kept once told", what)
		}
		if conference_of(room) != nil {
			t.Errorf("THE POINT: %s: the room that ended made anew", what)
		}
	}

	// Their user closing their account, Mochi's own sessions were not in the
	// room; their client is sent nothing. Cancelling lets the room go.
	club := "club@rooms.example.com"
	create(club)
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing takes Mochi's own sessions out of the room", func() bool { return !in(club) })
	phone.forget()
	end(club)
	kept("closing", club)
	phone.silent(t, "THE POINT: a closing user's client told of the bookmark withdrawn", "<retract")
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	returned("the closing cancelled", club)

	// Suspended, the same; lifting the suspension lets the room go.
	lounge := "lounge@rooms.example.com"
	create(lounge)
	user_suspend(env.alice.UID)
	wait(t, "CONTROL: suspending takes Mochi's own sessions out of the room", func() bool { return !in(lounge) })
	end(lounge)
	kept("suspended", lounge)
	user_activate(env.alice.UID)
	returned("the suspension lifted", lounge)
	phone = env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Tablet"), "tablet")
	phone.send(`<presence xmlns="jabber:client"/>`)

	// The room had forgotten Mochi's own sessions; the client, available
	// again, is told of the bookmark withdrawn.
	den := "den@rooms.example.com"
	create(den)
	c := conference_of(den)
	c.lock.Lock()
	delete(c.occupants, "alice")
	c.lock.Unlock()
	end(den)
	ended("the room had forgotten them", den)
	phone.expect(t, "CONTROL: an available client told of the bookmark withdrawn", "<retract", den)

	// Mochi's own sessions were in the room, and hear the end too.
	hall := "hall@rooms.example.com"
	create(hall)
	end(hall)
	ended("in the room", hall)

	if xmpp_joined_of(&xmpp_account{user: env.bob, id: "x2", address: mustjid("bob@example.com")}, other) == nil || !bookmarked(env.bob, "x2", other) {
		t.Error("THE POINT: another account's room was let go")
	}
	if n := lefts("x2", ""); n != 0 {
		t.Errorf("THE POINT: another account told of %d rooms left", n)
	}
	for _, room := range []string{club, lounge, den, hall} {
		if conference_of(room) != nil {
			t.Errorf("%s made anew", room)
		}
	}
}

// TestXMPPHostedRoomEndedClientKept: a room of this server's ended while a
// closing user's client was in it - taken out of it as they went quiet, and
// kept to be put back - is not put back as the closing is cancelled, so it is
// not made anew; nor is the client pulled into a room made at the address
// since by someone else. A room that did not end is put back as ever. Neither
// the quiet user's bookmark of the room nor an active user's goes to their
// contacts as it is withdrawn, though their bookmarks were made before such
// nodes were private by default, said to be read by them.
func TestXMPPHostedRoomEndedClientKept(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	remote := env.remote(t, "remote.test")
	if _, valid := remote.link(t, false); valid != "valid" {
		t.Fatalf("the remote's link: %s", valid)
	}
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	occupant := func(room string, nick string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants[nick]
		return in
	}
	// A room made again at an address answers as it did the first time.
	create := func(room string) {
		t.Helper()
		owner.forget()
		owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, room, "c-"+room, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	}
	end := func(room string) {
		t.Helper()
		owner.send(`<iq xmlns="jabber:client" type="set" id="d-` + room + `" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
		owner.expect(t, "the room ended", `id="d-`+room+`"`, `type="result"`)
		conference_endings.Wait()
	}
	// Alice's bookmarks were made to be read by her contacts, carol among
	// them.
	alice := db_user_brief(env.alice, "networks")
	alice.exec("insert into roster (account, address, subscription, listed, created, updated) values ('x1', 'carol@remote.test', 'both', 1, 1, 1)")
	alice.exec("insert into nodes (account, node, access, maximum, created) values ('x1', ?, 'presence', 1000, 1)", xmpp_ns_bookmarks)
	retracted := func(room string) int {
		return len(remote.heard(`to="carol@remote.test"`, `<retract id="`+room+`"`))
	}
	club, den, hall := "club@rooms.example.com", "den@rooms.example.com", "hall@rooms.example.com"
	for _, room := range []string{club, den, hall} {
		create(room)
		client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		wait(t, "CONTROL: alice's client in "+room, func() bool { return occupant(room, "Alice") })
		alice.exec("insert into items (account, node, item, payload, updated) values ('x1', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", xmpp_ns_bookmarks, room)
	}

	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing takes alice's client out of the rooms", func() bool {
		return !occupant(club, "Alice") && !occupant(den, "Alice") && !occupant(hall, "Alice")
	})
	end(club)
	end(den)
	create(den)
	if found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, club); found {
		t.Error("CONTROL: the closing user's bookmark of the room that ended kept")
	}
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "CONTROL: cancelling puts alice's client back in the room that did not end", func() bool { return occupant(hall, "Alice") })
	time.Sleep(300 * time.Millisecond)
	if conference_of(club) != nil {
		t.Error("THE POINT: putting alice's client back made anew the room that ended while she was closing")
	}
	if occupant(den, "Alice") {
		t.Error("THE POINT: putting alice's client back pulled it into a room someone else made where the one that ended was")
	}

	// Active again, her bookmark of a room that ends goes untold to carol
	// too, who is told of a node she may read after it.
	end(hall)
	if found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, hall); found {
		t.Error("CONTROL: the active user's bookmark of the room that ended kept")
	}
	xmpp_pep_publish(xmpp_account_of(mustjid("alice@example.com")), "urn:xmpp:avatar:metadata", "v1", `<metadata xmlns="urn:xmpp:avatar:metadata"/>`, nil)
	wait(t, "CONTROL: carol told of a node she may read", func() bool {
		return len(remote.heard(`to="carol@remote.test"`, "urn:xmpp:avatar:metadata")) > 0
	})
	if n := retracted(hall); n != 0 {
		t.Errorf("THE POINT: an active user's bookmark withdrawn was told to her contacts %d times", n)
	}
	if n := retracted(club); n != 0 {
		t.Errorf("THE POINT: a closing user's bookmark withdrawn was told to her contacts %d times", n)
	}
}

// TestXMPPHostedRoomEndedBeforeItsPass: a closing user's client, kept to be
// put back in a room of this server's, is let go of it as the room ends, not
// once the accounts here are let go of it in turn: a cancel landing while
// that waits behind other rooms ended puts it back in no room made anew.
func TestXMPPHostedRoomEndedBeforeItsPass(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	room := "club@rooms.example.com"
	in := func() bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["Alice"]
		return in
	}
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "CONTROL: alice's client in the room", in)
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing takes alice's client out of the room", func() bool { return !in() })

	// The rooms ended before it are still being let go of.
	released := false
	release := func() {
		released = true
		conference_ended_lock.Lock()
		conference_ending = false
		conference_ended_lock.Unlock()
		conference_release("other@rooms.example.com", &conference_end{addresses: map[string]bool{}})
		conference_endings.Wait()
	}
	t.Cleanup(func() {
		if !released {
			release()
		}
	})
	conference_ended_lock.Lock()
	conference_ending = true
	conference_ended_lock.Unlock()
	owner.send(`<iq xmlns="jabber:client" type="set" id="d1" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
	owner.expect(t, "the room ended", `id="d1"`, `type="result"`)
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	time.Sleep(300 * time.Millisecond)
	conference_ended_lock.Lock()
	waiting := conference_ended[room] != nil
	conference_ended_lock.Unlock()
	if !waiting {
		t.Error("CONTROL: the room's accounts were let go of before the cancel")
	}
	if conference_of(room) != nil {
		t.Error("THE POINT: a cancel landing before the room's accounts were let go of put alice's client back in it, made anew")
	}
	release()
}

// TestXMPPHostedRoomEndedUnconfigured: a room anyone here makes by joining it,
// ended before it is configured - its making cancelled or the room destroyed -
// leaves every other account's joins and bookmarks of the address as they
// were, as none but its owner can have joined it. One ended once configured
// lets go of it only the accounts that were of it: one that kept and
// bookmarked the address before it was made, never in it, keeps both, as
// does one its owner made a member of it, which needs no word from them; one
// made its owner while it was locked whose own sessions then joined it lets
// them go, the room having forgotten them, a bookmark spelt in capitals
// beyond ASCII among them. The
// rooms ended are let go of in turn by one goroutine: a room ended while it
// is at work waits for it, starting none of its own.
func TestXMPPHostedRoomEndedUnconfigured(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	ghost, spectre, haunt, spirit, phantom, wraith := "ghost@rooms.example.com", "spectre@rooms.example.com", "équipe@rooms.example.com", "spirit@rooms.example.com", "fantôme@rooms.example.com", "wraith@rooms.example.com"
	bob := db_user_brief(env.bob, "networks")
	b := &xmpp_account{user: env.bob, id: "x2", address: mustjid("bob@example.com")}
	// Bob's client bookmarked two rooms with their letters in capitals,
	// beyond ASCII too.
	spelt := map[string]string{ghost: ghost, spectre: spectre, haunt: "ÉQUIPE@Rooms.example.com", spirit: spirit, phantom: "FANTÔME@Rooms.example.com", wraith: wraith}
	for _, room := range []string{ghost, spectre, haunt, spirit, phantom, wraith} {
		bob.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, 1)", room)
		bob.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", xmpp_ns_bookmarks, spelt[room])
	}
	kept := func(room string) bool {
		bookmarked, _ := bob.exists("select 1 from items where account='x2' and node=? and item=?", xmpp_ns_bookmarks, spelt[room])
		return bookmarked && xmpp_joined_of(b, room) != nil
	}
	gone := func(room string) bool {
		bookmarked, _ := bob.exists("select 1 from items where account='x2' and node=? and item=?", xmpp_ns_bookmarks, spelt[room])
		return !bookmarked && xmpp_joined_of(b, room) == nil
	}
	open := func(room string) {
		t.Helper()
		client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		client.expect(t, "the room made", `from="`+room+`/Alice"`, `code="201"`)
	}
	owned := func(room string, id string, inner string) {
		t.Helper()
		client.send(`<iq xmlns="jabber:client" type="set" id="` + id + `" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner">` + inner + `</query></iq>`)
		client.expect(t, "the owner's request answered", `id="`+id+`"`, `type="result"`)
	}

	open(ghost)
	owned(ghost, "o1", `<x xmlns="jabber:x:data" type="cancel"/>`)
	open(spectre)
	owned(spectre, "o2", `<destroy/>`)
	conference_endings.Wait()
	time.Sleep(300 * time.Millisecond)
	for _, room := range []string{ghost, spectre} {
		if conference_of(room) != nil {
			t.Fatalf("CONTROL: %s not ended", room)
		}
		if !kept(room) {
			t.Errorf("THE POINT: a room ended before it was configured let another account go of %s", room)
		}
	}
	if occupancy_test_left(env, ghost) || occupancy_test_left(env, spectre) {
		t.Error("THE POINT: chat told rooms ended before they were configured were left")
	}

	// Someone else made a room at an address bob kept and bookmarked, and
	// ended it once configured: bob was never of it, and keeps both.
	open(haunt)
	xmpp_configure(t, client, haunt, "c1", "muc#roomconfig_persistentroom", "1")
	owned(haunt, "o3", `<destroy/>`)
	conference_endings.Wait()
	if conference_of(haunt) != nil {
		t.Fatalf("CONTROL: %s not ended", haunt)
	}
	if !kept(haunt) {
		t.Error("THE POINT: a room someone else made at an address bob kept, and ended, let bob go of it, though he was never of it")
	}
	if occupancy_test_left(env, haunt) {
		t.Error("THE POINT: chat told a room bob was never of was left")
	}

	// Its owner made bob a member while it was locked, and ended it once
	// configured: bob never joined it, and keeps both.
	open(spirit)
	xmpp_affiliate(t, client, spirit, "a0", `<item affiliation="member" jid="bob@example.com"/>`)
	xmpp_configure(t, client, spirit, "c0", "muc#roomconfig_persistentroom", "1")
	owned(spirit, "o0", `<destroy/>`)
	conference_endings.Wait()
	if conference_of(spirit) != nil {
		t.Fatalf("CONTROL: %s not ended", spirit)
	}
	if !kept(spirit) {
		t.Error("THE POINT: a room whose owner made bob a member, and ended, let bob go of it, though he never joined it")
	}

	// A room ended once configured, while the rooms ended before it are being
	// let go of, waits its turn; bob, made its owner while it was locked, who
	// then joined it, was of it, and is let go of it then, though the room
	// forgot him.
	ending := func() *conference_end { return &conference_end{addresses: map[string]bool{"bob@example.com": true}} }
	released := false
	t.Cleanup(func() {
		if !released {
			conference_ended_lock.Lock()
			conference_ending = false
			conference_ended_lock.Unlock()
			conference_release(wraith, ending())
			conference_endings.Wait()
		}
	})
	conference_ended_lock.Lock()
	conference_ending = true
	conference_ended_lock.Unlock()
	open(phantom)
	xmpp_affiliate(t, client, phantom, "a1", `<item affiliation="owner" jid="bob@example.com"/>`)
	xmpp_configure(t, client, phantom, "c2", "muc#roomconfig_persistentroom", "1")
	// Bob's own sessions join it since it was made: kept from before, they
	// would join nothing (TestXMPPHostedRoomRemade).
	bob.exec("update joined set created=? where account='x2' and room=?", conference_made(phantom), phantom)
	if err := xmpp_room_rejoin(b, xmpp_joined_of(b, phantom)); err != nil {
		t.Fatalf("CONTROL: bob's own sessions joining %s: %v", phantom, err)
	}
	c := conference_of(phantom)
	c.lock.Lock()
	_, joined := c.occupants["bob"]
	delete(c.occupants, "bob")
	c.lock.Unlock()
	if !joined {
		t.Fatalf("CONTROL: bob's own sessions not in %s", phantom)
	}
	owned(phantom, "o4", `<destroy/>`)
	time.Sleep(300 * time.Millisecond)
	if !kept(phantom) {
		t.Error("THE POINT: a room ended while others were being let go of was let go of beside them")
	}
	conference_ended_lock.Lock()
	waiting := len(conference_ended)
	conference_ending = false
	conference_ended_lock.Unlock()
	if waiting != 1 {
		t.Errorf("THE POINT: %d rooms wait their turn, want the one ended", waiting)
	}
	conference_release(wraith, ending())
	released = true
	conference_endings.Wait()
	if !gone(phantom) || !gone(wraith) {
		t.Errorf("THE POINT: the rooms ended once configured, bob of them, were not let go of in turn: %v %v", gone(phantom), gone(wraith))
	}
	if !kept(haunt) {
		t.Error("THE POINT: the room bob was never of let go of later")
	}
}

// TestXMPPHostedRoomEndedJoinedAnew: an account whose own sessions were in a
// room of this server's as it ended, and joined a room made at the address
// since, before the accounts here are let go of the one that ended, keeps the
// room it joined and its bookmark, chat told once that the room that ended
// was left - though the ending's second is the second it joined, as the time
// is kept in seconds. One kept since after the room ended, with no room at
// the address now, keeps it too. An account whose client was in a room as it
// ended, and bookmarked it again, not to be joined, once a room was made at
// the address, keeps that bookmark; one bookmarked while the room that ended
// was there goes. The rooms ended meanwhile are let go of together, an
// account kept in one since its making let go of it.
func TestXMPPHostedRoomEndedJoinedAnew(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	phone := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	phone.send(`<presence xmlns="jabber:client"/>`)
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	b := &xmpp_account{user: env.bob, id: "x2", address: mustjid("bob@example.com")}
	club, lounge, den := "club@rooms.example.com", "lounge@rooms.example.com", "den@rooms.example.com"
	bookmarked := func(user *User, account string, room string) bool {
		found, _ := db_user_brief(user, "networks").exists("select 1 from items where account=? and node=? and item=?", account, xmpp_ns_bookmarks, room)
		return found
	}
	lefts := func() int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+club && e["left"] == true {
				n++
			}
		}
		return n
	}
	in := func() bool {
		c := conference_of(club)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	// The owner makes the room, and alice's own sessions join it.
	create := func(id string) {
		t.Helper()
		owner.forget()
		owner.send(`<presence xmlns="jabber:client" to="` + club + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+club+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, club, id, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
		xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(club)})
		if !in() || !bookmarked(env.alice, "x1", club) || xmpp_joined_of(a, club) == nil {
			t.Fatalf("CONTROL: joined %v, bookmarked %v, kept %v", in(), bookmarked(env.alice, "x1", club), xmpp_joined_of(a, club) != nil)
		}
	}

	// The rooms ended before them are still being let go of.
	released := false
	release := func() {
		released = true
		conference_ended_lock.Lock()
		conference_ending = false
		conference_ended_lock.Unlock()
		conference_release(den, &conference_end{addresses: map[string]bool{}, periods: []conference_period{{start: 1, end: 999}}})
		conference_endings.Wait()
	}
	t.Cleanup(func() {
		if !released {
			release()
		}
	})
	conference_ended_lock.Lock()
	conference_ending = true
	conference_ended_lock.Unlock()

	create("c1")
	owner.send(`<iq xmlns="jabber:client" type="set" id="d1" to="` + club + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
	owner.expect(t, "the room ended", `id="d1"`, `type="result"`)
	wait(t, "CONTROL: alice's own sessions hear the end", func() bool { return lefts() == 1 && xmpp_joined_of(a, club) == nil })
	create("c2")
	row, _ := db_user_brief(env.alice, "networks").row("select created from joined where account='x1' and room=?", club)
	created := row_int(row, "created")
	if made := conference_made(club); made == 0 || created < made {
		t.Fatalf("CONTROL: the room made again at %d, joined at %d", made, created)
	}
	// The room ended in the second alice joined the one made again.
	conference_ended_lock.Lock()
	ending := conference_ended[club]
	if ending != nil {
		ending.periods[len(ending.periods)-1].end = created
	}
	conference_ended_lock.Unlock()
	if ending == nil {
		t.Fatal("CONTROL: the room's accounts let go of before the release")
	}

	// Alice's client is in another room, made a while ago, which bob
	// bookmarked meanwhile; it ends, someone makes a room at its address, and
	// her client bookmarks it again, not to be joined.
	alice, bob := db_user_brief(env.alice, "networks"), db_user_brief(env.bob, "networks")
	hall := "hall@rooms.example.com"
	open := func(id string) {
		t.Helper()
		owner.forget()
		owner.send(`<presence xmlns="jabber:client" to="` + hall + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+hall+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, hall, id, "muc#roomconfig_roomname", "Hall", "muc#roomconfig_persistentroom", "1")
	}
	bookmark := func(id string) {
		t.Helper()
		phone.send(`<iq xmlns="jabber:client" type="set" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="` + hall + `"><conference xmlns="urn:xmpp:bookmarks:1" name="Hall" autojoin="false"/></item></publish></pubsub></iq>`)
		phone.expect(t, "the bookmark kept", `id="`+id+`"`, `type="result"`)
	}
	open("h1")
	networks_database().exec("update conferences set created=created-100 where address=?", hall)
	phone.send(`<presence xmlns="jabber:client" to="` + hall + `/Phone"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "CONTROL: alice's client in the room", func() bool {
		c := conference_of(hall)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["Phone"]
		return in
	})
	bookmark("b1")
	bob.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"false\"/>', ?)", xmpp_ns_bookmarks, hall, conference_made(hall)+50)
	owner.send(`<iq xmlns="jabber:client" type="set" id="d2" to="` + hall + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
	owner.expect(t, "the room ended", `id="d2"`, `type="result"`)
	open("h2")
	bookmark("b2")
	if xmpp_joined_of(a, hall) != nil {
		t.Fatal("CONTROL: alice's own sessions joined the room bookmarked not to be joined")
	}

	// Alice's own sessions kept a room at an address since after the room
	// there ended, none there now, and bob one since a room's making.
	alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', '', 0, 1000)", lounge)
	alice.exec("insert into items (account, node, item, payload, updated) values ('x1', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", xmpp_ns_bookmarks, lounge)
	conference_release(lounge, &conference_end{addresses: map[string]bool{"alice@example.com": true}, periods: []conference_period{{start: 1, end: 999}}})
	bob.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, 500)", den)
	bob.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", xmpp_ns_bookmarks, den)

	release()
	if xmpp_joined_of(a, club) == nil || !bookmarked(env.alice, "x1", club) {
		t.Errorf("THE POINT: the room alice joined where the one that ended was let go of: kept %v, bookmarked %v", xmpp_joined_of(a, club) != nil, bookmarked(env.alice, "x1", club))
	}
	time.Sleep(300 * time.Millisecond)
	if n := lefts(); n != 1 {
		t.Errorf("THE POINT: chat told the room was left %d times, want once", n)
	}
	if xmpp_joined_of(a, lounge) == nil || !bookmarked(env.alice, "x1", lounge) {
		t.Errorf("THE POINT: a room kept since after the room there ended let go of: kept %v, bookmarked %v", xmpp_joined_of(a, lounge) != nil, bookmarked(env.alice, "x1", lounge))
	}
	if xmpp_joined_of(b, den) != nil || bookmarked(env.bob, "x2", den) {
		t.Errorf("CONTROL: a room kept since its making not let go of as it ended: kept %v, bookmarked %v", xmpp_joined_of(b, den) != nil, bookmarked(env.bob, "x2", den))
	}
	if !bookmarked(env.alice, "x1", hall) {
		t.Error("THE POINT: alice's bookmark of the room made where the one that ended was let go of")
	}
	if bookmarked(env.bob, "x2", hall) {
		t.Error("CONTROL: bob's bookmark made while the room that ended was there not let go of")
	}
}

// TestXMPPHostedRoomEndedKeptMeanwhile: an account of a room of this server's
// that ended is let go of it only as it was when judged to be of it. Where,
// between that judgement and its letting go, someone makes a room at the
// address, Mochi's own sessions join it, keeping the room anew
// (xmpp_room_keep), and a client bookmarks it again, the room stays kept and
// its bookmark stays, chat told nothing. A room ended in the same pass and
// left as it was is let go of, from the bookmarks too, chat told once.
func TestXMPPHostedRoomEndedKeptMeanwhile(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	club, den := "club@rooms.example.com", "den@rooms.example.com"
	bookmarked := func(room string) int64 {
		row, _ := alice.row("select updated from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return row_int(row, "updated")
	}
	created := func(room string) int64 {
		row, _ := alice.row("select created from joined where account='x1' and room=?", room)
		return row_int(row, "created")
	}
	lefts := func(room string) int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				n++
			}
		}
		return n
	}

	// Alice's own sessions kept both rooms, and her client bookmarked them,
	// while the rooms that ended were there.
	alice.exec("insert into nodes (account, node, access, maximum, created) values ('x1', ?, 'whitelist', 1000, 1)", xmpp_ns_bookmarks)
	for _, room := range []string{club, den} {
		alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', '', 0, 1)", room)
		alice.exec("insert into items (account, node, item, payload, updated) values ('x1', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"false\"/>', 1)", xmpp_ns_bookmarks, room)
	}

	// Once the club is judged, bob makes a room at its address, alice's own
	// sessions join it and her client bookmarks it again.
	judged := map[string]bool{}
	var renewed, republished int64
	saved := xmpp_room_judged
	t.Cleanup(func() { xmpp_room_judged = saved })
	xmpp_room_judged = func(account *xmpp_account, room string) {
		judged[account.id+" "+room] = true
		if account.id != "x1" || room != club {
			return
		}
		conference_make(club, "Club", mustjid("bob@example.com"))
		xmpp_room_keep(a, mustjid(club), "alice", "Club", 0)
		xmpp_pep_publish(a, xmpp_ns_bookmarks, club, `<conference xmlns="urn:xmpp:bookmarks:1" name="Club" autojoin="false"/>`, nil)
		renewed, republished = created(club), bookmarked(club)
	}
	ending := func() *conference_end {
		return &conference_end{addresses: map[string]bool{"alice@example.com": true}, periods: []conference_period{{start: 1, end: 999}}}
	}
	xmpp_rooms_ended(map[string]*conference_end{club: ending(), den: ending()})
	told := make(chan struct{})
	xmpp_queue(env.alice, func() { close(told) })
	select {
	case <-told:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the tellings queued as the rooms ended not done")
	}

	if !judged["x1 "+club] || !judged["x1 "+den] {
		t.Fatalf("CONTROL: alice's account not judged of the club %v, the den %v", judged["x1 "+club], judged["x1 "+den])
	}
	made := conference_made(club)
	if made == 0 {
		t.Fatal("CONTROL: no room made at the club's address")
	}
	if renewed < made || republished <= 1 {
		t.Fatalf("CONTROL: the club kept anew at %d, the room there now made at %d, bookmarked again at %d", renewed, made, republished)
	}
	if xmpp_joined_of(a, club) == nil {
		t.Error("THE POINT: the room alice's own sessions joined since the one that ended was judged let go of")
	}
	if n := bookmarked(club); n <= 1 {
		t.Errorf("THE POINT: alice's bookmark made since the room that ended was judged let go of (updated %d)", n)
	}
	if n := lefts(club); n != 0 {
		t.Errorf("THE POINT: chat told %d times that the room alice's own sessions joined was left", n)
	}
	if xmpp_joined_of(a, den) != nil || bookmarked(den) != 0 || lefts(den) != 1 {
		t.Errorf("CONTROL: the den left as it was: kept %v, bookmarked %v, chat told it was left %d times, want once", xmpp_joined_of(a, den) != nil, bookmarked(den) != 0, lefts(den))
	}
}

// TestXMPPHostedRoomEndedRemadeThatSecond: a room is made at an ended
// room's address, after the end judged what of an account goes, in the same
// second the account's own sessions kept the address and its client
// bookmarked it. The end takes what was kept or bookmarked from the second a
// room there now was made on for that room's (conference_end.later), so
// neither goes, and chat is told nothing; another room that ended, with none
// made at its address, goes as before.
func TestXMPPHostedRoomEndedRemadeThatSecond(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	club, den := "club@rooms.example.com", "den@rooms.example.com"
	bookmarked := func(room string) bool {
		found, _ := alice.exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}
	lefts := func(room string) int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				n++
			}
		}
		return n
	}

	// Alice's own sessions kept both addresses, and her client bookmarked
	// them, in the second 500.
	const second = 500
	alice.exec("insert into nodes (account, node, access, maximum, created) values ('x1', ?, 'whitelist', 1000, 1)", xmpp_ns_bookmarks)
	for _, room := range []string{club, den} {
		alice.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x1', 'alice@example.com', ?, 'alice', '', 0, ?)", room, second)
		alice.exec("insert into items (account, node, item, payload, updated) values ('x1', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"false\"/>', ?)", xmpp_ns_bookmarks, room, second)
	}

	// Once the club is judged, bob makes a room at its address, in that same
	// second.
	judged := false
	saved := xmpp_room_judged
	t.Cleanup(func() { xmpp_room_judged = saved })
	xmpp_room_judged = func(account *xmpp_account, room string) {
		if account.id != "x1" || room != club {
			return
		}
		judged = true
		conference_make(club, "Club", mustjid("bob@example.com"))
		networks_database().exec("update conferences set created=? where address=?", second, club)
	}
	ending := func() *conference_end {
		return &conference_end{addresses: map[string]bool{"alice@example.com": true}, periods: []conference_period{{start: 1, end: 999}}}
	}
	xmpp_rooms_ended(map[string]*conference_end{club: ending(), den: ending()})
	told := make(chan struct{})
	xmpp_queue(env.alice, func() { close(told) })
	select {
	case <-told:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the tellings queued as the rooms ended not done")
	}

	if !judged || conference_made(club) != second {
		t.Fatalf("CONTROL: the club judged %v, the room there now made at %d, want %d", judged, conference_made(club), second)
	}
	if xmpp_joined_of(a, club) == nil {
		t.Error("THE POINT: the address alice's own sessions kept from the second the room there now was made on was let go of")
	}
	if !bookmarked(club) {
		t.Error("THE POINT: alice's bookmark from the second the room there now was made on was let go of")
	}
	if n := lefts(club); n != 0 {
		t.Errorf("THE POINT: chat told %d times that the club was left", n)
	}
	if xmpp_joined_of(a, den) != nil || bookmarked(den) || lefts(den) != 1 {
		t.Errorf("CONTROL: the den left as it was: kept %v, bookmarked %v, chat told it was left %d times, want once", xmpp_joined_of(a, den) != nil, bookmarked(den), lefts(den))
	}
}

// TestXMPPHostedRoomKeptAnew: a room Mochi's own sessions kept since before
// the room of this server's now at its address was made is kept as joined
// when they join it again, so its end counts them among those of it; one
// joined since that room was made, and one on another server, keep when they
// were joined, the order they are joined again in at start.
func TestXMPPHostedRoomKeptAnew(t *testing.T) {
	env := create_xmpp_server_env(t)
	b := &xmpp_account{user: env.bob, id: "x2", address: mustjid("bob@example.com")}
	db := db_user_brief(env.bob, "networks")
	club, den, other := "club@rooms.example.com", "den@rooms.example.com", "other@remote.test"
	conference_make(club, "Club", mustjid("alice@example.com"))
	conference_make(den, "Den", mustjid("alice@example.com"))
	made := conference_made(club)
	if made == 0 {
		t.Fatal("CONTROL: the room made has no time it was made")
	}
	joined := map[string]int64{club: 1, den: made + 1000, other: 1}
	for room, created := range joined {
		db.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, ?)", room, created)
	}
	created := func(room string) int64 {
		row, _ := db.row("select created from joined where account='x2' and room=?", room)
		return row_int(row, "created")
	}
	for room := range joined {
		xmpp_room_keep(b, mustjid(room), "bob", "", 0)
	}
	if n := created(club); n < made {
		t.Errorf("THE POINT: a room kept from before the room now at its address was made still kept as joined at %d, before it was made at %d", n, made)
	}
	if n := created(den); n != made+1000 {
		t.Errorf("THE POINT: a room joined since it was made kept as joined at %d, want %d", n, made+1000)
	}
	if n := created(other); n != 1 {
		t.Errorf("THE POINT: another server's room kept as joined at %d, want 1", n)
	}
}

// TestXMPPHostedRoomEndedRemadeWhileQuiet: a room of this server's that ends
// while its user is suspended goes at once from what Mochi's own sessions
// keep, chat told nothing meanwhile; a room someone makes at the address
// before the suspension is lifted is not joined as the user returns, as if it
// were the one that ended; chat is told the room was left as they do, once,
// and the end kept for them goes. An end kept for an account that goes goes
// with it.
func TestXMPPHostedRoomEndedRemadeWhileQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	room := "club@rooms.example.com"
	owed := func(room string) bool {
		found, _ := db_user_brief(env.alice, "user").exists("select 1 from settings where key=?", "xmpp/ended/x1/"+room)
		return found
	}
	lefts := func() int {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		n := 0
		for _, e := range env.log.events {
			if e["account"] == "x1" && e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				n++
			}
		}
		return n
	}
	in := func() bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	create := func(id string) {
		t.Helper()
		owner.forget()
		owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
		xmpp_configure(t, owner, room, id, "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	}
	create("c1")
	xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
	if !in() || xmpp_joined_of(a, room) == nil {
		t.Fatalf("CONTROL: alice's own sessions in the room %v, kept %v", in(), xmpp_joined_of(a, room) != nil)
	}
	user_suspend(env.alice.UID)
	wait(t, "CONTROL: suspending takes Mochi's own sessions out of the room", func() bool { return !in() })
	owner.send(`<iq xmlns="jabber:client" type="set" id="d1" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy/></query></iq>`)
	owner.expect(t, "the room ended", `id="d1"`, `type="result"`)
	conference_endings.Wait()
	if xmpp_joined_of(a, room) != nil {
		t.Error("THE POINT: a suspended user's room that ended still kept, to be joined as they return")
	}
	if !owed(room) {
		t.Error("THE POINT: the room's end not kept to tell chat as the user returns")
	}
	create("c2")
	time.Sleep(300 * time.Millisecond)
	if n := lefts(); n != 0 {
		t.Errorf("THE POINT: chat told %d times while the user is suspended that the room was left", n)
	}
	user_activate(env.alice.UID)
	wait(t, "THE POINT: chat told the room was left as the user returns", func() bool { return lefts() > 0 })
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: the user's return joined the room someone made where the one that ended was")
	}
	if n := lefts(); n != 1 {
		t.Errorf("THE POINT: chat told the room was left %d times, want once", n)
	}
	if owed(room) {
		t.Error("THE POINT: the room's end still kept once told")
	}

	// An end kept for an account goes with it.
	den := "den@rooms.example.com"
	user_suspend(env.alice.UID)
	xmpp_room_owe(a, den)
	if !owed(den) {
		t.Fatal("CONTROL: the end kept while the user is suspended")
	}
	xmpp_account_gone(env.alice, account_hosted_get(env.alice, "x1"))
	if owed(den) {
		t.Error("THE POINT: the end kept for an account that went stayed")
	}
}

// TestXMPPBackgroundContainsAPanic: what the hosted accounts' work runs on
// goroutines of its own - a room joined again (xmpp_room_recover), the rooms
// returned to (xmpp_rooms_return), a client given what it should know as it
// comes online (xmpp_arrived) - is guarded: a panic in it, as a failed
// database's must() raises, ends that work and not the server, and what
// waits on it is let go. An account with no user panics at its first read.
func TestXMPPBackgroundContainsAPanic(t *testing.T) {
	create_xmpp_server_env(t)
	broken := &xmpp_account{id: "x-broken", address: mustjid("broken@example.com")}
	room := "club@rooms.example.com"
	xmpp_room_recover(broken, &xmpp_joined{room: room, nick: "broken"})
	wait(t, "THE POINT: a rejoin that panicked let go of its hold", func() bool {
		xmpp_joinings_lock.Lock()
		defer xmpp_joinings_lock.Unlock()
		return !xmpp_rejoining["x-broken "+room]
	})
	xmpp_rooms_return(broken)
	xmpp_arrived(broken, xmpp_resource_new(nil, broken.id, broken.address, mustjid("broken@example.com/phone")))
	done := make(chan struct{})
	go func() {
		xmpp_running.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: work that panicked was not let go of")
	}
}

// TestXMPPWorkContainsAPanic: the rest of what the XMPP engine runs on
// goroutines and timers of its own is guarded too, a panic ending that work
// and not the server, and what depends on it let go: a device's telling the
// apps, a client's ending (still told it is over), a room's naming (asked
// again later), a user's queue (the next piece still done), an archive query
// (answered that the server failed) and a link to another server (failed,
// what waited on it answered as for a server not found).
func TestXMPPWorkContainsAPanic(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	settled := func(what string, group *sync.WaitGroup) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			group.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("THE POINT: %s that panicked was not let go of", what)
		}
	}

	saved_inbound := linked_inbound
	linked_inbound = func(*User, string, string, []map[string]any) bool { panic("told") }
	(&omemo_device{user: env.alice, account: "x1"}).tell([]map[string]any{{"kind": "session"}})
	settled("a device's telling", &encryption_running)
	linked_inbound = saved_inbound

	r := xmpp_resource_new(nil, "x-broken", mustjid("broken@example.com"), mustjid("broken@example.com/phone"))
	r.end("")
	select {
	case <-r.done:
	default:
		t.Error("THE POINT: a client whose ending panicked not told it is over")
	}

	key := "x-broken|club@rooms.example.com"
	xmpp_names_lock.Lock()
	xmpp_names[key] = xmpp_asked{}
	xmpp_names_lock.Unlock()
	invitations_rename("x-broken", []jid.JID{mustjid("club@rooms.example.com")}, func(context.Context, jid.JID) string { panic("named") }, func([]map[string]any) {})
	wait(t, "THE POINT: a room whose naming panicked forgotten, to be asked again", func() bool {
		xmpp_names_lock.Lock()
		defer xmpp_names_lock.Unlock()
		_, found := xmpp_names[key]
		return !found
	})

	ran := make(chan struct{})
	xmpp_queue(env.alice, func() { panic("queued") })
	xmpp_queue(env.alice, func() { close(ran) })
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: a user's queue stopped at a piece that panicked")
	}

	saved_ask := xmpp_archive_ask
	xmpp_archive_ask = func(*xmpp_account, Map) map[string]any { panic("archive") }
	t.Cleanup(func() { xmpp_archive_ask = saved_ask })
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	client.send(`<iq xmlns="jabber:client" type="set" id="q1"><query xmlns="urn:xmpp:mam:2" queryid="Q1"><set xmlns="http://jabber.org/protocol/rsm"><max>10</max></set></query></iq>`)
	client.expect(t, "THE POINT: an archive query whose answering panicked answered that the server failed", `id="q1"`, `type="error"`, "internal-server-error")

	saved_dial := xmpp_server_dial
	xmpp_server_dial = func(context.Context, string) (net.Conn, error) { panic("dial") }
	t.Cleanup(func() { xmpp_server_dial = saved_dial })
	client.send(`<message xmlns="jabber:client" to="carol@broken.test" type="chat" id="m1"><body>Hello</body></message>`)
	client.expect(t, "THE POINT: a message on a link whose serving panicked answered as for a server not found", `id="m1"`, `type="error"`, "remote-server-not-found")
}

// TestXMPPHostedJoinAnsweredWhileQuiet: a join the room took in as the user
// closed their account, ending only once their sessions have left the rooms
// they were in - the history waited for, which nothing of the room's reaches
// a quiet user's account - leaves the room again and answers that the user
// is quiet, as does a join of the room that waited for it, so neither caller
// goes on as if joined; it stays kept, and is joined again once the closing
// is cancelled, asking for the history the apps were not told.
func TestXMPPHostedJoinAnsweredWhileQuiet(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 30 * time.Second
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	room := "late@remote.test"
	remote, link, a := occupancy_test_remote(t, env)
	asked := func() []string {
		return remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)
	}
	left := func() int { return len(remote.heard(`to="`+room+`/bob"`, `type="unavailable"`)) }
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	entered := `<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`
	subject := `<message xmlns="jabber:server" from="` + room + `" ` + to + ` type="groupchat" id="s1"><subject/></message>`
	done := make(chan error, 1)
	go func() {
		_, err := xmpp_room_enter(a, mustjid(room), "bob", "Late", 0, false)
		done <- err
	}()
	wait(t, "the join sent", func() bool { return len(asked()) == 1 })
	// A second join of the room waits for the first, as a client's bookmark
	// joined as chat joins the room does.
	waited := make(chan error, 1)
	go func() {
		_, err := xmpp_room_enter(a, mustjid(room), "bob", "Late", 0, false)
		waited <- err
	}()
	link.write(entered)
	link.write(`<message xmlns="jabber:server" from="` + room + `/carol" ` + to + ` type="groupchat" id="h1"><body>Earlier</body><delay xmlns="urn:xmpp:delay" stamp="2026-01-01T00:00:00Z"/></message>`)
	j := xmpp_joining_of(a, room)
	wait(t, "CONTROL: the room took the join in and replayed its history", func() bool {
		j.lock.Lock()
		defer j.lock.Unlock()
		return j.entered && len(j.events) == 1
	})
	if _, err := user_close(env.bob, ""); err != nil {
		t.Fatal(err)
	}
	presence_settle()
	if n := left(); n != 0 {
		t.Fatalf("CONTROL: closing left a room not yet joined %d times", n)
	}

	// The history ends, as the room's subject or the wait for it would end it.
	j.finish(nil)
	if err := <-done; !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the join ended once bob is closing answered %v, not that he is quiet", err)
	}
	if err := <-waited; !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the join that waited for it answered %v, not that bob is quiet", err)
	}
	if n := len(asked()); n != 1 {
		t.Errorf("CONTROL: the room was asked %d times, the second join not waiting for the first", n)
	}
	wait(t, "THE POINT: the join ended once bob is closing leaves the room again", func() bool { return left() == 1 })
	if xmpp_joined_of(a, room) == nil {
		t.Fatal("THE POINT: the room left as bob closes is no longer kept")
	}

	if code := closure_cancelled(env.bob.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "THE POINT: cancelling joins the room again", func() bool { return len(asked()) == 2 })
	if again := asked()[1]; !strings.Contains(again, `<history maxstanzas="20"/>`) {
		t.Errorf("THE POINT: the room joined again asks for history after what the apps were not told: %s", again)
	}
	link.write(entered)
	link.write(subject)
	wait(t, "the room joined again", func() bool { return xmpp_joining_of(a, room) == nil })
}

// TestXMPPHostedJoinUnansweredWhileQuiet: a join whose room answers once the
// user is closing their account, which nothing reaches (xmpp_account_of), is
// withdrawn unanswered and kept, answering that the user is quiet; one asked
// for while they are closing is not sent at all, and kept the same. Each is
// joined once the closing is cancelled.
func TestXMPPHostedJoinUnansweredWhileQuiet(t *testing.T) {
	saved_timeout, saved_history := xmpp_query_timeout, xmpp_history_wait
	xmpp_query_timeout, xmpp_history_wait = 500*time.Millisecond, 5*time.Second
	t.Cleanup(func() { xmpp_query_timeout, xmpp_history_wait = saved_timeout, saved_history })
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	late, early := "late@remote.test", "early@remote.test"
	remote, link, a := occupancy_test_remote(t, env)
	asked := func(room string) []string {
		return remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	entered := func(room string) {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
		link.write(`<message xmlns="jabber:server" from="` + room + `" ` + to + ` type="groupchat" id="s-` + room + `"><subject/></message>`)
	}
	done := make(chan error, 1)
	go func() {
		_, err := xmpp_room_enter(a, mustjid(late), "bob", "Late", 0, false)
		done <- err
	}()
	wait(t, "the join sent", func() bool { return len(asked(late)) == 1 })
	if _, err := user_close(env.bob, ""); err != nil {
		t.Fatal(err)
	}
	presence_settle()
	// The room's answer finds bob closing, and reaches no one.
	entered(late)
	if err := <-done; !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the join unanswered once bob is closing answered %v, not that he is quiet", err)
	}
	wait(t, "CONTROL: the unanswered join withdrawn", func() bool {
		return len(remote.heard(`to="`+late+`/bob"`, `type="unavailable"`)) == 1
	})
	if xmpp_joined_of(a, late) == nil {
		t.Error("THE POINT: the join unanswered once bob is closing is not kept")
	}

	if _, err := xmpp_room_enter(a, mustjid(early), "bob", "Early", 0, false); !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the join asked for while bob is closing answered %v, not that he is quiet", err)
	}
	if n := len(asked(early)); n != 0 {
		t.Errorf("THE POINT: the room was asked to take bob in %d times while he is closing", n)
	}
	if xmpp_joined_of(a, early) == nil {
		t.Error("THE POINT: the join asked for while bob is closing is not kept")
	}

	if code := closure_cancelled(env.bob.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	// The rooms are joined one after the other, each once the one before it
	// has answered.
	want := map[string]int{late: 2, early: 1}
	for len(want) > 0 {
		wait(t, "THE POINT: cancelling joins each room kept while bob was closing", func() bool {
			for room, n := range want {
				if len(asked(room)) == n {
					return true
				}
			}
			return false
		})
		for room, n := range want {
			if len(asked(room)) == n {
				entered(room)
				delete(want, room)
			}
		}
	}
	wait(t, "the rooms joined again", func() bool { return xmpp_joining_of(a, late) == nil && xmpp_joining_of(a, early) == nil })
}

// TestXMPPHostedRoomsEnteredAfresh: the rooms kept for an account, joined
// again, are each read as its turn comes, the rooms before it having taken
// their time to answer: one left meanwhile is not joined again, and one whose
// latest message has moved on asks for what came since then.
func TestXMPPHostedRoomsEnteredAfresh(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	first, gone, moved := "first@remote.test", "gone@remote.test", "moved@remote.test"
	remote, link, a := occupancy_test_remote(t, env, first, gone, moved)
	asked := func(room string) []string {
		return remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)
	}
	refuse := func(room string) {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `" type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	}
	done := make(chan []*xmpp_joined, 1)
	go func() { done <- xmpp_rooms_enter(a) }()
	wait(t, "the first room asked", func() bool { return len(asked(first)) == 1 })
	xmpp_room_leave(a, gone)
	since := now() - 3600
	db_user_brief(env.bob, "networks").exec("update joined set seen=? where account='x2' and room=?", since, moved)
	refuse(first)
	wait(t, "the next room asked", func() bool { return len(asked(gone))+len(asked(moved)) > 0 })
	if len(asked(gone)) > 0 {
		t.Error("THE POINT: a room left while the rooms before it were answering was joined again")
		refuse(gone)
	}
	wait(t, "the last room asked", func() bool { return len(asked(moved)) == 1 })
	history := `<history since="` + time.Unix(since, 0).UTC().Format(time.RFC3339) + `"/>`
	if again := asked(moved)[0]; !strings.Contains(again, history) {
		t.Errorf("THE POINT: a room whose latest message moved on meanwhile asked for history from before it: %s", again)
	}
	refuse(moved)
	<-done
}

// TestXMPPHostedRoomNickTaken: a room where someone already goes by the
// account's name lets it in under its name with a number after it; a room
// that will not have the account answers chat {refused}; and an address
// that is no room answers nothing, for chat to ask as a person's.
func TestXMPPHostedRoomNickTaken(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "club@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made, alice going by bob", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")

	joined, _ := sl_decode(xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})).(map[string]any)
	if joined["conversation"] != "xmpp:"+room || joined["name"] != "Club" {
		t.Fatalf("THE POINT: the join where the account's name is someone's there: %v", joined)
	}
	alice.expect(t, "THE POINT: in under its name with a number after it", `from="`+room+`/bob2"`)
	if j := xmpp_joined_of(xmpp_account_of(mustjid("bob@example.com")), room); j == nil || j.nick != "bob2" {
		t.Errorf("the room kept with the name it took: %+v", j)
	}

	den := "den@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + den + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "a room for members", `from="`+den+`/Alice"`, `code="201"`)
	xmpp_configure(t, alice, den, "c2", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_membersonly", "1")
	refused, _ := sl_decode(xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(den)})).(map[string]any)
	if refused["refused"] == nil || refused["conversation"] != nil {
		t.Errorf("THE POINT: a room that will not have the account: %v", refused)
	}
	if person := xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String("alice@example.com")}); person != sl.None {
		t.Errorf("THE POINT: a person's address taken for a room: %v", person)
	}
}

// TestXMPPHostedRejoinNickTaken: a room the account is joined to again, or
// joins from a client's bookmark, where someone has meanwhile taken its
// nickname, is entered under the nickname with a number after it, and not
// left. Joined again where that one has been taken in turn, it goes back to
// the name the nick was taken from - the account's own for a room chat
// joined, the bookmark's for one a client's bookmark joined - rather than
// putting a number after the number.
func TestXMPPHostedRejoinNickTaken(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	tablet := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Tablet"), "tablet")
	client := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	room := "club@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	alice.expect(t, "bob in the room", `from="`+room+`/bob"`)

	// The room forgets Mochi's sessions, and someone takes the name meanwhile.
	c := conference_of(room)
	c.lock.Lock()
	delete(c.occupants, "bob")
	c.lock.Unlock()
	tablet.send(`<presence xmlns="jabber:client" to="` + room + `/bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	tablet.expect(t, "the name taken", `from="`+room+`/bob"`, `code="110"`)
	alice.forget()
	xmpp_rooms_check(false)
	alice.expect(t, "THE POINT: joined again under the name with a number after it", `from="`+room+`/bob2"`)
	if j := xmpp_joined_of(xmpp_account_of(mustjid("bob@example.com")), room); j == nil || j.nick != "bob2" {
		t.Errorf("THE POINT: the room kept, under the name it took: %+v", j)
	}

	// A client's bookmark of a room where its nickname is taken.
	den := "den@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + den + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "a second room", `from="`+den+`/Alice"`, `code="201"`)
	xmpp_configure(t, alice, den, "c2", "muc#roomconfig_roomname", "Den", "muc#roomconfig_persistentroom", "1")
	tablet.send(`<presence xmlns="jabber:client" to="` + den + `/bobby"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	tablet.expect(t, "the bookmark's name taken", `from="`+den+`/bobby"`, `code="110"`)
	client.send(`<iq xmlns="jabber:client" type="set" id="b1"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="` + den + `"><conference xmlns="urn:xmpp:bookmarks:1" name="Den" autojoin="true"><nick>bobby</nick></conference></item></publish></pubsub></iq>`)
	alice.expect(t, "THE POINT: a bookmark joined under its name with a number after it", `from="`+den+`/bobby2"`)

	// Each room forgets Mochi's sessions again; someone takes the nick they
	// went by, and the name it was taken from is let go.
	a := xmpp_account_of(mustjid("bob@example.com"))
	wait(t, "the bookmark's room kept", func() bool { j := xmpp_joined_of(a, den); return j != nil && j.nick == "bobby2" })
	for _, held := range []struct{ room, name, nick string }{{room, "bob", "bob2"}, {den, "bobby", "bobby2"}} {
		c := conference_of(held.room)
		c.lock.Lock()
		delete(c.occupants, held.nick)
		c.lock.Unlock()
		tablet.forget()
		tablet.send(`<presence xmlns="jabber:client" to="` + held.room + `/` + held.name + `" type="unavailable"/>`)
		tablet.expect(t, "the name let go", `from="`+held.room+`/`+held.name+`"`, `type="unavailable"`)
		tablet.send(`<presence xmlns="jabber:client" to="` + held.room + `/` + held.nick + `"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		tablet.expect(t, "the nick taken", `from="`+held.room+`/`+held.nick+`"`, `code="110"`)
	}
	alice.forget()
	xmpp_rooms_check(false)
	alice.expect(t, "THE POINT: joined again under the account's name, the nick it went by taken", `from="`+room+`/bob"`)
	alice.expect(t, "THE POINT: joined again under the bookmark's name, the nick it went by taken", `from="`+den+`/bobby"`)
	for _, held := range []struct{ room, name string }{{room, "bob"}, {den, "bobby"}} {
		if j := xmpp_joined_of(a, held.room); j == nil || j.nick != held.name {
			t.Errorf("THE POINT: %s kept under %+v, want %s", held.room, j, held.name)
		}
	}
}

// TestXMPPHostedRejoinPassing: a hosted account's room not joined at start
// for a reason that passes - the way to the room failing, as it does for a
// room on a server that has just started - is kept and tried again until it
// is joined, and the apps are not told it was left, unless it is let go
// meanwhile; one whose room refuses the account is let go, from the
// bookmarks too, so the account's clients do not join it again, and not
// tried again.
func TestXMPPHostedRejoinPassing(t *testing.T) {
	saved, history := xmpp_retries, xmpp_history_wait
	xmpp_retries = []time.Duration{50 * time.Millisecond, 50 * time.Millisecond, 50 * time.Millisecond, 50 * time.Millisecond}
	xmpp_history_wait = 100 * time.Millisecond
	t.Cleanup(func() { xmpp_retries, xmpp_history_wait = saved, history })
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	link, valid := remote.link(t, false)
	if valid != "valid" {
		t.Fatalf("the remote's link: %s", valid)
	}
	club, later, closed := "club@remote.test", "later@remote.test", "closed@remote.test"
	db := db_user_brief(env.bob, "networks")
	for i, room := range []string{club, later, closed} {
		db.exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, ?)", room, now()+int64(i))
		db.exec("insert into items (account, node, item, payload, updated) values ('x2', 'urn:xmpp:bookmarks:1', ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"><nick>bob</nick></conference>', 1)", room)
	}
	bookmarked := func(room string) bool {
		found, _ := db.exists("select 1 from items where account='x2' and node='urn:xmpp:bookmarks:1' and item=?", room)
		return found
	}
	asked := func(room string) int {
		return len(remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`))
	}
	refuse := func(room string, condition string) {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `" type="error"><error type="wait"><` + condition + ` xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	}
	left := func(room string) bool {
		env.log.lock.Lock()
		defer env.log.lock.Unlock()
		for _, e := range env.log.events {
			if e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
				return true
			}
		}
		return false
	}

	go xmpp_rooms_check(true)
	wait(t, "the room asked at start", func() bool { return asked(club) == 1 })
	refuse(club, "remote-server-timeout")
	wait(t, "the second room asked at start", func() bool { return asked(later) == 1 })
	refuse(later, "remote-server-timeout")
	wait(t, "the third room asked at start", func() bool { return asked(closed) == 1 })
	// The second is let go before it is tried again.
	db.exec("delete from joined where account='x2' and room=?", later)
	refuse(closed, "forbidden")
	wait(t, "THE POINT: the room the way to which failed tried again", func() bool { return asked(club) == 2 })
	link.write(`<presence xmlns="jabber:server" from="` + club + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	wait(t, "the room left alone once joined", func() bool { return xmpp_joining_of(xmpp_account_of(mustjid("bob@example.com")), club) == nil })
	time.Sleep(300 * time.Millisecond)
	if n := asked(club); n != 2 {
		t.Errorf("THE POINT: the room, joined, was asked %d times, want 2", n)
	}
	if xmpp_joined_of(xmpp_account_of(mustjid("bob@example.com")), club) == nil || left(club) {
		t.Error("THE POINT: the room the way to which failed was let go")
	}
	if xmpp_joined_of(xmpp_account_of(mustjid("bob@example.com")), closed) != nil || !left(closed) {
		t.Error("THE POINT: the room that refused the account is still kept, or the apps were not told")
	}
	if bookmarked(closed) {
		t.Error("THE POINT: the room that refused the account is still bookmarked, for its clients to join")
	}
	if !bookmarked(club) {
		t.Error("THE POINT: the room the way to which failed lost its bookmark")
	}
	if n := asked(closed); n != 1 {
		t.Errorf("THE POINT: the room that refused the account was asked %d times, want once", n)
	}
	if n := asked(later); n != 1 {
		t.Errorf("THE POINT: the room let go while it waited was asked %d times, want once", n)
	}
}

// TestXMPPHostedRejoinRetriedAfresh: a room not joined at start for a reason
// that passes is read again when it is tried again: one joined meanwhile, by
// another nick and with a later latest message, is asked for what came since
// then, under that nick.
func TestXMPPHostedRejoinRetriedAfresh(t *testing.T) {
	saved, history := xmpp_retries, xmpp_history_wait
	xmpp_retries = []time.Duration{300 * time.Millisecond, 300 * time.Millisecond}
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_retries, xmpp_history_wait = saved, history })
	env := create_xmpp_server_env(t)
	env.apps(t)
	room := "club@remote.test"
	remote, link, a := occupancy_test_remote(t, env, room)
	asked := func(nick string) []string {
		return remote.heard(`to="`+room+`/`+nick+`"`, `xmlns="http://jabber.org/protocol/muc"`)
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	go xmpp_rooms_check(true)
	wait(t, "the room asked at start", func() bool { return len(asked("bob")) == 1 })
	since := now() - 3600
	db_user_brief(env.bob, "networks").exec("update joined set nick='bobby', seen=? where account='x2' and room=?", since, room)
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + ` type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	wait(t, "THE POINT: the room tried again under the nick it is now kept under", func() bool { return len(asked("bobby")) == 1 })
	if again := asked("bobby")[0]; !strings.Contains(again, `<history since="`+time.Unix(since, 0).UTC().Format(time.RFC3339)+`"/>`) {
		t.Errorf("THE POINT: the room tried again asked for history from before its latest message: %s", again)
	}
	if n := len(asked("bob")); n != 1 {
		t.Errorf("THE POINT: the room was tried again %d times under the nick it was kept under at start", n-1)
	}
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bobby" ` + to + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	link.write(`<message xmlns="jabber:server" from="` + room + `" ` + to + ` type="groupchat" id="s1"><subject/></message>`)
	wait(t, "the room joined", func() bool { return xmpp_joining_of(a, room) == nil })
}

// TestXMPPHostedRejoinNicksTaken: a room joined again where others go by
// every nick the account asks for has refused the nicks alone: it stays kept
// and bookmarked, chat is not told it was left, and it is tried again, after
// a retry refused so too.
func TestXMPPHostedRejoinNicksTaken(t *testing.T) {
	saved, history := xmpp_retries, xmpp_history_wait
	xmpp_retries = []time.Duration{100 * time.Millisecond, 100 * time.Millisecond}
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_retries, xmpp_history_wait = saved, history })
	env := create_xmpp_server_env(t)
	env.apps(t)
	room := "crowded@remote.test"
	remote, link, a := occupancy_test_remote(t, env, room)
	db := db_user_brief(env.bob, "networks")
	db.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"><nick>bob</nick></conference>', 1)", xmpp_ns_bookmarks, room)
	asked := func(nick string) int {
		return len(remote.heard(`to="`+room+`/`+nick+`"`, `xmlns="http://jabber.org/protocol/muc"`))
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	nicks := xmpp_nicks("bob", "bob", "bob")
	// The room refuses each nick it is asked under, the nth time it is asked.
	refuse := func(n int) {
		t.Helper()
		for _, nick := range nicks {
			wait(t, "the room asked under "+nick, func() bool { return asked(nick) == n })
			link.write(`<presence xmlns="jabber:server" from="` + room + `/` + nick + `" ` + to + ` type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
		}
	}
	go xmpp_rooms_check(true)
	refuse(1)
	wait(t, "THE POINT: the room where every nick is taken tried again", func() bool { return asked(nicks[0]) == 2 })
	bookmarked, _ := db.exists("select 1 from items where account='x2' and node=? and item=?", xmpp_ns_bookmarks, room)
	if xmpp_joined_of(a, room) == nil || !bookmarked || occupancy_test_left(env, room) {
		t.Errorf("THE POINT: the room where every nick is taken kept %v, bookmarked %v, chat told it was left %v", xmpp_joined_of(a, room) != nil, bookmarked, occupancy_test_left(env, room))
	}
	refuse(2)
	wait(t, "THE POINT: the room where every nick is taken on a retry tried again", func() bool { return asked(nicks[0]) == 3 })
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	link.write(`<message xmlns="jabber:server" from="` + room + `" ` + to + ` type="groupchat" id="s1"><subject/></message>`)
	wait(t, "the room joined", func() bool { return xmpp_joining_of(a, room) == nil })
}

// TestXMPPRoomBookmarkDroppedAsSpelt: a room the account is put out of, or
// whose rejoin it refuses, goes from the bookmarks as the client that
// bookmarked it spelt its address, in whatever case, beyond ASCII too.
func TestXMPPRoomBookmarkDroppedAsSpelt(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	kicked, banned, closed := "kicked@remote.test", "équipe@remote.test", "closed@remote.test"
	remote, link, a := occupancy_test_remote(t, env, kicked, banned, closed)
	db := db_user_brief(env.bob, "networks")
	spelt := map[string]string{kicked: "Kicked@Remote.test", banned: "ÉQUIPE@remote.test", closed: "CLOSED@remote.test"}
	for _, item := range spelt {
		db.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", xmpp_ns_bookmarks, item)
	}
	bookmarked := func(room string) bool {
		found, _ := db.exists("select 1 from items where account='x2' and node=? and item=?", xmpp_ns_bookmarks, spelt[room])
		return found
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`

	for room, code := range map[string]string{kicked: "307", banned: "301"} {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + ` type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="none"/><status code="` + code + `"/><status code="110"/></x></presence>`)
		wait(t, "CONTROL: the account put out of "+room, func() bool { return xmpp_joined_of(a, room) == nil && occupancy_test_left(env, room) })
		if bookmarked(room) {
			t.Errorf("THE POINT: the room the account was put out of kept its bookmark spelt %s", spelt[room])
		}
	}

	done := make(chan error, 1)
	go func() { done <- xmpp_room_rejoin(a, xmpp_joined_of(a, closed)) }()
	wait(t, "the room asked", func() bool {
		return len(remote.heard(`to="`+closed+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)) == 1
	})
	link.write(`<presence xmlns="jabber:server" from="` + closed + `/bob" ` + to + ` type="error"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	if err := <-done; err == nil {
		t.Fatal("CONTROL: the room's refusal joined it")
	}
	if xmpp_joined_of(a, closed) != nil {
		t.Error("CONTROL: the room that refused the account still kept")
	}
	if bookmarked(closed) {
		t.Errorf("THE POINT: the room that refused the account kept its bookmark spelt %s", spelt[closed])
	}
}

// TestXMPPRejoinBookmarkNickAsSpelt: a room joined again under a nick taken
// from its bookmark's name, the nick taken meanwhile, goes back to the
// bookmark's name, however the client spelt the room it bookmarked, in
// capitals beyond ASCII too.
func TestXMPPRejoinBookmarkNickAsSpelt(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	room, spelt := "équipe@remote.test", "ÉQUIPE@Remote.test"
	remote, link, a := occupancy_test_remote(t, env, room)
	db := db_user_brief(env.bob, "networks")
	db.exec("update joined set nick='bobby2' where account='x2' and room=?", room)
	db.exec("insert into items (account, node, item, payload, updated) values ('x2', ?, ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"><nick>bobby</nick></conference>', 1)", xmpp_ns_bookmarks, spelt)
	asked := func(nick string) int {
		return len(remote.heard(`to="`+room+`/`+nick+`"`, `xmlns="http://jabber.org/protocol/muc"`))
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	done := make(chan error, 1)
	go func() { done <- xmpp_room_rejoin(a, xmpp_joined_of(a, room)) }()
	wait(t, "the room asked under the nick it went by", func() bool { return asked("bobby2") == 1 })
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bobby2" ` + to + ` type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	wait(t, "THE POINT: the room asked under the bookmark's name, the nick it went by taken", func() bool { return asked("bobby") == 1 || asked("bobby22") == 1 })
	if asked("bobby") != 1 {
		t.Errorf("THE POINT: the room was asked under bobby22, not the name the bookmark spelt %s gives", spelt)
	}
	// The room ends the join, under whichever nick it was asked.
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bobby" ` + to + ` type="error"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	<-done
}

// TestXMPPBookmarksPrivate: bookmarks a client publishes with no options
// (XEP-0402) make a node the account alone reads, which keeps each of them:
// a contact who sees its presence is neither told of them nor given them on
// asking. A node no specification keeps private is told to them as ever, and
// an access a publish asks for is kept; a node kept private is read by the
// account alone all the same, as is one of bookmarks made before such nodes
// were private by default, which said its contacts read it, its configuration
// answered as read by the account alone.
func TestXMPPBookmarksPrivate(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	env.both()
	a, b := env.pair(t)
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	room := "club@rooms.example.com"
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p1"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="`+room+`"><conference xmlns="urn:xmpp:bookmarks:1" name="Club" autojoin="false"/></item></publish></pubsub></iq>`)
	a.expect(t, "the bookmark kept", `id="p1"`, `type="result"`)
	if config := xmpp_node_of(alice, xmpp_ns_bookmarks); config == nil || config.access != "whitelist" {
		t.Errorf("THE POINT: the bookmarks published with no options are read as %+v, want by the account alone", config)
	}
	den := "den@rooms.example.com"
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p5"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="`+den+`"><conference xmlns="urn:xmpp:bookmarks:1" name="Den" autojoin="false"/></item></publish></pubsub></iq>`)
	a.expect(t, "the second bookmark kept", `id="p5"`, `type="result"`)
	if n := len(xmpp_bookmarked(alice, room)) + len(xmpp_bookmarked(alice, den)); n != 2 {
		t.Errorf("THE POINT: of two bookmarks published with no options, %d kept", n)
	}
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p2"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:avatar:metadata"><item id="v1"><metadata xmlns="urn:xmpp:avatar:metadata"/></item></publish></pubsub></iq>`)
	b.expect(t, "CONTROL: a contact told of a node it may read, published after the bookmark", "urn:xmpp:avatar:metadata")
	b.silent(t, "THE POINT: a contact told of the account's bookmark", room)
	b.send(t, `<iq xmlns="jabber:client" type="get" id="p3" to="alice@example.com"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"/></pubsub></iq>`)
	if got := b.expect(t, "the bookmarks asked for answered", `id="p3"`); !strings.Contains(got, `type="error"`) || strings.Contains(got, room) {
		t.Errorf("THE POINT: a contact given the account's bookmarks: %s", got)
	}

	// An access the publish asks for is kept, for a node kept private too,
	// which its contacts read no more for it.
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p4"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="storage:bookmarks"><item id="current"><storage xmlns="storage:bookmarks"/></item></publish><publish-options><x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var="pubsub#access_model"><value>presence</value></field></x></publish-options></pubsub></iq>`)
	a.expect(t, "the storage kept", `id="p4"`, `type="result"`)
	if config := xmpp_node_of(alice, "storage:bookmarks"); config == nil || config.access != "presence" {
		t.Errorf("THE POINT: an access a publish asked for not kept: %+v", config)
	}
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p6"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:avatar:metadata"><item id="v2"><metadata xmlns="urn:xmpp:avatar:metadata"/></item></publish></pubsub></iq>`)
	b.expect(t, "CONTROL: a contact told of a node it may read, published after the storage", "urn:xmpp:avatar:metadata", `id="v2"`)
	b.silent(t, "THE POINT: a contact told of storage kept private, published for contacts to read", `node="storage:bookmarks"`)
	b.send(t, `<iq xmlns="jabber:client" type="get" id="p7" to="alice@example.com"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="storage:bookmarks"/></pubsub></iq>`)
	if got := b.expect(t, "the storage asked for answered", `id="p7"`); !strings.Contains(got, `type="error"`) || strings.Contains(got, "<storage") {
		t.Errorf("THE POINT: a contact given storage kept private, published for contacts to read: %s", got)
	}

	// Bookmarks made before such nodes were private by default, said to be
	// read by the account's contacts.
	db_user_brief(env.alice, "networks").exec("update nodes set access='presence' where account='x1' and node=?", xmpp_ns_bookmarks)
	hall := "hall@rooms.example.com"
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p8"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1"><item id="`+hall+`"><conference xmlns="urn:xmpp:bookmarks:1" name="Hall" autojoin="false"><password>secret</password></conference></item></publish></pubsub></iq>`)
	a.expect(t, "the bookmark kept", `id="p8"`, `type="result"`)
	a.send(t, `<iq xmlns="jabber:client" type="set" id="p9"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:avatar:metadata"><item id="v3"><metadata xmlns="urn:xmpp:avatar:metadata"/></item></publish></pubsub></iq>`)
	b.expect(t, "CONTROL: a contact told of a node it may read, published after the old bookmarks", "urn:xmpp:avatar:metadata", `id="v3"`)
	b.silent(t, "THE POINT: a contact told of a bookmark, its room's password among it, of bookmarks made to be read by contacts", hall)
	b.send(t, `<iq xmlns="jabber:client" type="get" id="p10" to="alice@example.com"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"/></pubsub></iq>`)
	if got := b.expect(t, "the old bookmarks asked for answered", `id="p10"`); !strings.Contains(got, `type="error"`) || strings.Contains(got, hall) {
		t.Errorf("THE POINT: a contact given bookmarks made to be read by contacts: %s", got)
	}
	a.send(t, `<iq xmlns="jabber:client" type="get" id="p11"><pubsub xmlns="http://jabber.org/protocol/pubsub#owner"><configure node="urn:xmpp:bookmarks:1"/></pubsub></iq>`)
	if got := a.expect(t, "the old bookmarks' configuration answered", `id="p11"`); !strings.Contains(got, `>whitelist</value>`) {
		t.Errorf("THE POINT: bookmarks made to be read by contacts answered as configured for them: %s", got)
	}
}

// TestXMPPBookmarksKeptOld: bookmarks made before such nodes kept as many
// items as any node may by default, which keep one, keep each of those a
// client publishes with no options, and their configuration answers as
// many; a node no specification keeps private keeps the one it was made
// with.
func TestXMPPBookmarksKeptOld(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	a := xmpp_account_of(mustjid("alice@example.com"))
	alice := db_user_brief(env.alice, "networks")
	alice.exec("insert into nodes (account, node, access, maximum, created) values ('x1', ?, 'presence', 1, 1)", xmpp_ns_bookmarks)
	club, den := "club@rooms.example.com", "den@rooms.example.com"
	for _, room := range []string{club, den} {
		xmpp_pep_publish(a, xmpp_ns_bookmarks, room, `<conference xmlns="urn:xmpp:bookmarks:1" name="Room" autojoin="false"/>`, nil)
	}
	if n := len(xmpp_bookmarked(a, club)) + len(xmpp_bookmarked(a, den)); n != 2 {
		t.Errorf("THE POINT: of two bookmarks published with no options to bookmarks made to keep one, %d kept", n)
	}
	asked, err := xmpp_parse(`<iq xmlns="jabber:client" type="get" id="c1"><pubsub xmlns="` + xmpp_ns_pubsub_owner + `"><configure node="` + xmpp_ns_bookmarks + `"/></pubsub></iq>`)
	if err != nil {
		t.Fatal(err)
	}
	reply := xmpp_pep_iq(a, asked)
	if reply == nil {
		t.Fatal("CONTROL: the configuration asked for not answered")
	}
	if text := reply.text(xmpp_ns_client); !strings.Contains(text, `<value>`+strconv.Itoa(xmpp_pep_items)+`</value>`) {
		t.Errorf("THE POINT: bookmarks made to keep one answered as configured: %s", text)
	}
	for _, item := range []string{"v1", "v2"} {
		xmpp_pep_publish(a, "urn:xmpp:avatar:metadata", item, `<metadata xmlns="urn:xmpp:avatar:metadata"/>`, nil)
	}
	if n := alice.integer("select count(*) from items where account='x1' and node='urn:xmpp:avatar:metadata'"); n != 1 {
		t.Errorf("CONTROL: a node made with no options keeps %d items, want one", n)
	}
}

// TestXMPPHostedRoomsEndedInOnePass: rooms ended while the accounts here are
// being let go of others are let go of together, in one pass over the
// accounts: each account is judged of every one of them before the next is,
// rather than every account gone over once for each room.
func TestXMPPHostedRoomsEndedInOnePass(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	rooms := []string{"club@rooms.example.com", "den@rooms.example.com", "hall@rooms.example.com"}
	for _, who := range []struct {
		user    *User
		account string
		address string
	}{{env.alice, "x1", "alice@example.com"}, {env.bob, "x2", "bob@example.com"}} {
		for _, room := range rooms {
			db_user_brief(who.user, "networks").exec("insert into joined (account, address, room, nick, name, seen, created) values (?, ?, ?, 'nick', '', 0, 1)", who.account, who.address, room)
		}
	}
	var lock sync.Mutex
	var judged []string
	saved := xmpp_room_judged
	t.Cleanup(func() { xmpp_room_judged = saved })
	xmpp_room_judged = func(a *xmpp_account, room string) {
		lock.Lock()
		defer lock.Unlock()
		judged = append(judged, a.id)
	}
	ending := func() *conference_end {
		return &conference_end{addresses: map[string]bool{"alice@example.com": true, "bob@example.com": true}, periods: []conference_period{{start: 1, end: 999}}}
	}

	// The rooms end while others are being let go of, and wait their turn.
	conference_ended_lock.Lock()
	conference_ending = true
	conference_ended_lock.Unlock()
	released := false
	t.Cleanup(func() {
		if !released {
			conference_ended_lock.Lock()
			conference_ending = false
			conference_ended_lock.Unlock()
			conference_release(rooms[len(rooms)-1], ending())
			conference_endings.Wait()
		}
	})
	for _, room := range rooms[:len(rooms)-1] {
		conference_release(room, ending())
	}
	conference_ended_lock.Lock()
	conference_ending = false
	conference_ended_lock.Unlock()
	conference_release(rooms[len(rooms)-1], ending())
	released = true
	conference_endings.Wait()
	for _, user := range []*User{env.alice, env.bob} {
		told := make(chan struct{})
		xmpp_queue(user, func() { close(told) })
		select {
		case <-told:
		case <-time.After(5 * time.Second):
			t.Fatal("CONTROL: the tellings queued as the rooms ended not done")
		}
	}

	lock.Lock()
	defer lock.Unlock()
	if len(judged) != 2*len(rooms) {
		t.Fatalf("CONTROL: %d judgements of the accounts, want each of the two of each of the %d rooms: %v", len(judged), len(rooms), judged)
	}
	// Each account's judgements one run: an account judged, then another,
	// then the first again, was gone over more than once.
	runs := 1
	for i := 1; i < len(judged); i++ {
		if judged[i] != judged[i-1] {
			runs++
		}
	}
	if runs != 2 {
		t.Errorf("THE POINT: the rooms ended together let go of with the accounts judged in %d runs, want one an account: %v", runs, judged)
	}
}

// occupancy_test_remote is the remote server remote.test with a link of its
// own to this one, and bob's hosted account with each room given kept as
// one Mochi's own sessions are in under the nick bob.
func occupancy_test_remote(t *testing.T, env *xmpp_env, rooms ...string) (*xmpp_remote, *xmpp_conn, *xmpp_account) {
	t.Helper()
	remote := env.remote(t, "remote.test")
	link, valid := remote.link(t, false)
	if valid != "valid" {
		t.Fatalf("the remote's link: %s", valid)
	}
	for i, room := range rooms {
		db_user_brief(env.bob, "networks").exec("insert into joined (account, address, room, nick, name, seen, created) values ('x2', 'bob@example.com', ?, 'bob', '', 0, ?)", room, now()+int64(i))
	}
	return remote, link, xmpp_account_of(mustjid("bob@example.com"))
}

// occupancy_test_left reports whether chat was told a room was left.
func occupancy_test_left(env *xmpp_env, room string) bool {
	env.log.lock.Lock()
	defer env.log.lock.Unlock()
	for _, e := range env.log.events {
		if e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true {
			return true
		}
	}
	return false
}

// TestXMPPRoomPutOutOnlyWhenSaid: a room's unavailable for Mochi's own
// sessions puts the account out of it only where the room says so - put
// out, banned, no longer a member, the room become for members, or ended;
// an echo, a nick changed, the service going down or no reason given leave
// it kept, for the next check to join again. The room's echo of a join it
// did not answer in time being withdrawn does not settle the next join.
func TestXMPPRoomPutOutOnlyWhenSaid(t *testing.T) {
	saved_timeout, saved_history := xmpp_query_timeout, xmpp_history_wait
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_query_timeout, xmpp_history_wait = saved_timeout, saved_history })
	env := create_xmpp_server_env(t)
	env.apps(t)
	kept := []string{"echo@remote.test", "service@remote.test", "renamed@remote.test", "silent@remote.test"}
	removed := []string{"kicked@remote.test", "banned@remote.test", "unlisted@remote.test", "closed@remote.test", "ended@remote.test"}
	remote, link, a := occupancy_test_remote(t, env, append(append([]string{"slow@remote.test"}, kept...), removed...)...)
	out := func(room string, inner string) {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `" type="unavailable">` + inner + `</presence>`)
	}
	user := func(inner string) string {
		return `<x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="none"/>` + inner + `<status code="110"/></x>`
	}
	out("echo@remote.test", user(""))
	out("service@remote.test", user(`<status code="332"/>`))
	out("renamed@remote.test", `<x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="none" nick="bobby"/><status code="303"/><status code="110"/></x>`)
	out("silent@remote.test", "")
	out("kicked@remote.test", user(`<status code="307"/>`))
	out("banned@remote.test", user(`<status code="301"/>`))
	out("unlisted@remote.test", user(`<status code="321"/>`))
	out("closed@remote.test", user(`<status code="322"/>`))
	out("ended@remote.test", `<x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="none"/><destroy/><status code="110"/></x>`)
	for _, room := range removed {
		wait(t, "THE POINT: the account put out of "+room+", as the room says", func() bool {
			return xmpp_joined_of(a, room) == nil && occupancy_test_left(env, room)
		})
	}
	for _, room := range kept {
		if xmpp_joined_of(a, room) == nil || occupancy_test_left(env, room) {
			t.Errorf("THE POINT: %s, which put no one out, is no longer kept or chat was told it was left", room)
		}
	}

	// A join the room does not answer in time is withdrawn; the room, slow,
	// then answers that join, its withdrawal and the next join in turn.
	room := "slow@remote.test"
	asked := func() int {
		return len(remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`))
	}
	xmpp_query_timeout = 300 * time.Millisecond
	if _, err := xmpp_room_enter(a, mustjid(room), "bob", "", 0, false); err == nil {
		t.Fatal("a join the room did not answer worked")
	}
	wait(t, "the unanswered join withdrawn", func() bool {
		return len(remote.heard(`to="`+room+`/bob"`, `type="unavailable"`)) == 1
	})
	xmpp_query_timeout = 5 * time.Second
	next := make(chan error, 1)
	go func() {
		_, err := xmpp_room_enter(a, mustjid(room), "bob", "", 0, false)
		next <- err
	}()
	wait(t, "the next join sent", func() bool { return asked() == 2 })
	in := `<presence xmlns="jabber:server" from="` + room + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`
	link.write(in)
	out(room, user(""))
	link.write(in)
	link.write(`<message xmlns="jabber:server" from="` + room + `" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="s1"><subject/></message>`)
	if err := <-next; err != nil {
		t.Errorf("THE POINT: the room's echo of the withdrawn join settled the next one: %v", err)
	}
}

// TestXMPPRoomRejoinOnce: errors one after another saying the account is no
// longer in a room start one rejoin, and the check finding the room not
// answering meanwhile waits for it rather than sending another join.
func TestXMPPRoomRejoinOnce(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	room := "busy@remote.test"
	remote, link, a := occupancy_test_remote(t, env, room)
	asked := func() int {
		return len(remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`))
	}
	before := runtime.NumGoroutine()
	for i := range 50 {
		link.write(`<message xmlns="jabber:server" from="` + room + `" to="bob@example.com/` + xmpp_mochi_resource + `" type="error" id="e` + strconv.Itoa(i) + `"><error type="modify"><not-acceptable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></message>`)
	}
	wait(t, "the room joined again", func() bool { return asked() == 1 })
	checked := make(chan error, 1)
	go func() { checked <- xmpp_room_rejoin(a, xmpp_joined_of(a, room)) }()
	time.Sleep(300 * time.Millisecond)
	if n := runtime.NumGoroutine() - before; n > 25 {
		t.Errorf("THE POINT: fifty errors left %d more goroutines, a rejoin waiting for each", n)
	}
	if n := asked(); n != 1 {
		t.Errorf("THE POINT: the room was asked to take the account %d times at once, want once", n)
	}
	link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	link.write(`<message xmlns="jabber:server" from="` + room + `" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="s1"><subject/></message>`)
	if err := <-checked; err != nil {
		t.Errorf("THE POINT: the check waiting for the join under way: %v", err)
	}
	if n := asked(); n != 1 {
		t.Errorf("the room was asked %d times in all, want once", n)
	}
}

// TestXMPPRoomSeenAsReceived: the latest message of a room the account is in
// is as late as a live message came, whatever time it claims, and as late as
// the history a join replays says but never later than now; a latest time
// later than now is asked for as now.
func TestXMPPRoomSeenAsReceived(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	live, replayed := "live@remote.test", "replayed@remote.test"
	remote, link, a := occupancy_test_remote(t, env, live, replayed)
	start := now()
	link.write(`<message xmlns="jabber:server" from="` + live + `/carol" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="m1"><body>From the future</body><delay xmlns="urn:xmpp:delay" from="` + live + `" stamp="2099-01-01T00:00:00Z"/></message>`)
	env.log.find(t, "message", func(e map[string]any) bool { return e["body"] == "From the future" })
	occupancy_test_told(t, env.bob)
	if seen := xmpp_joined_of(a, live).seen; seen < start || seen > now() {
		t.Errorf("THE POINT: a live message claiming 2099 left the room's latest at %d, want the moment it came", seen)
	}

	future := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	db_user_brief(env.bob, "networks").exec("update joined set seen=? where account='x2' and room=?", future, replayed)
	joined := make(chan error, 1)
	go func() { joined <- xmpp_room_rejoin(a, xmpp_joined_of(a, replayed)) }()
	wait(t, "the join sent", func() bool {
		return len(remote.heard(`to="`+replayed+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)) == 1
	})
	if asked := remote.heard(`to="`+replayed+`/bob"`, `<history since="2099`); len(asked) != 0 {
		t.Errorf("THE POINT: the room asked for its history since a time later than now: %s", asked[0])
	}
	link.write(`<presence xmlns="jabber:server" from="` + replayed + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	link.write(`<message xmlns="jabber:server" from="` + replayed + `/carol" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="h1"><body>Kept</body><delay xmlns="urn:xmpp:delay" from="` + replayed + `" stamp="2099-01-01T00:00:00Z"/></message>`)
	link.write(`<message xmlns="jabber:server" from="` + replayed + `" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="s1"><subject/></message>`)
	if err := <-joined; err != nil {
		t.Fatal(err)
	}
	occupancy_test_told(t, env.bob)
	if seen := xmpp_joined_of(a, replayed).seen; seen > now() {
		t.Errorf("THE POINT: the history a join replayed left the room's latest at %d, later than now", seen)
	}

	// A room joined for the first time.
	fresh := "fresh@remote.test"
	entered := make(chan error, 1)
	go func() {
		_, err := xmpp_room_enter(a, mustjid(fresh), "bob", "", 0, false)
		entered <- err
	}()
	wait(t, "the first join sent", func() bool {
		return len(remote.heard(`to="`+fresh+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)) == 1
	})
	link.write(`<presence xmlns="jabber:server" from="` + fresh + `/bob" to="bob@example.com/` + xmpp_mochi_resource + `"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	link.write(`<message xmlns="jabber:server" from="` + fresh + `/carol" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="h2"><body>First</body><delay xmlns="urn:xmpp:delay" from="` + fresh + `" stamp="2099-01-01T00:00:00Z"/></message>`)
	link.write(`<message xmlns="jabber:server" from="` + fresh + `" to="bob@example.com/` + xmpp_mochi_resource + `" type="groupchat" id="s2"><subject/></message>`)
	if err := <-entered; err != nil {
		t.Fatal(err)
	}
	occupancy_test_told(t, env.bob)
	if j := xmpp_joined_of(a, fresh); j == nil || j.seen > now() {
		t.Errorf("THE POINT: the history the first join replayed left the room's latest later than now: %+v", j)
	}
}

// occupancy_test_told waits for what was queued for a user's apps before it
// to be told (xmpp_queue).
func occupancy_test_told(t *testing.T, user *User) {
	t.Helper()
	told := make(chan struct{})
	xmpp_queue(user, func() { close(told) })
	select {
	case <-told:
	case <-time.After(5 * time.Second):
		t.Fatal("what was queued for the apps was not told")
	}
}

// TestXMPPRoomTaken: what a room said is taken by the apps only where its
// user is not quiet on either side of the telling, which reads it in between
// (linked_inbound): a quiet begun as it is told, or lifted as it is told,
// may have left the apps told nothing.
func TestXMPPRoomTaken(t *testing.T) {
	env := create_xmpp_server_env(t)
	users := db_open("db/users.db")
	status := func(s string) {
		users.exec("update users set status=? where uid=?", s, env.bob.UID)
	}
	if !xmpp_room_taken(env.bob, func() {}) {
		t.Error("CONTROL: what was told an active user's apps was not taken")
	}
	if xmpp_room_taken(env.bob, func() { status("closing") }) {
		t.Error("THE POINT: what was told as the user went quiet was taken")
	}
	if xmpp_room_taken(env.bob, func() { status("active") }) {
		t.Error("THE POINT: what was told as the user's quiet was lifted was taken")
	}
}

// TestXMPPRoomSeenOnceTaken: a room's latest message moves on only once the
// apps have taken what the room said: a live message, or the history a join
// replays, told once the user is closing their account, which the apps are
// not told, leaves it where it was, and the room joined again once the
// closing is cancelled asks for what came since then.
func TestXMPPRoomSeenOnceTaken(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 5 * time.Second
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	live, replayed := "live@remote.test", "replayed@remote.test"
	remote, link, a := occupancy_test_remote(t, env, live, replayed)
	before := now() - 7200
	db_user_brief(env.bob, "networks").exec("update joined set seen=? where account='x2'", before)
	asked := func(room string) []string {
		return remote.heard(`to="`+room+`/bob"`, `xmlns="http://jabber.org/protocol/muc"`)
	}
	to := `to="bob@example.com/` + xmpp_mochi_resource + `"`
	entered := func(room string) {
		link.write(`<presence xmlns="jabber:server" from="` + room + `/bob" ` + to + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	}
	subject := func(room string) {
		link.write(`<message xmlns="jabber:server" from="` + room + `" ` + to + ` type="groupchat" id="s-` + room + `"><subject/></message>`)
	}

	// Bob's queue to the apps is held, so what the rooms say waits on it
	// until he is closing.
	release := make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	t.Cleanup(free)
	xmpp_queue(env.bob, func() { <-release })
	link.write(`<message xmlns="jabber:server" from="` + live + `/carol" ` + to + ` type="groupchat" id="m1"><body>Live</body></message>`)
	joined := make(chan error, 1)
	go func() { joined <- xmpp_room_rejoin(a, xmpp_joined_of(a, replayed)) }()
	wait(t, "the join sent", func() bool { return len(asked(replayed)) == 1 })
	entered(replayed)
	link.write(`<message xmlns="jabber:server" from="` + replayed + `/carol" ` + to + ` type="groupchat" id="h1"><body>Replayed</body><delay xmlns="urn:xmpp:delay" from="` + replayed + `" stamp="` + time.Unix(now()-3600, 0).UTC().Format(time.RFC3339) + `"/></message>`)
	subject(replayed)
	// The live message came over the link before the join's answer.
	if err := <-joined; err != nil {
		t.Fatalf("CONTROL: the join: %v", err)
	}
	if _, err := user_close(env.bob, ""); err != nil {
		t.Fatal(err)
	}
	// The apps take nothing of a closing user (linked_inbound); the test's
	// stand-in for them records all it is given.
	if !user_quiet_status(env.bob.UID) {
		t.Fatal("CONTROL: bob is not closing as what the rooms said is told")
	}
	free()
	occupancy_test_told(t, env.bob)
	if seen := xmpp_joined_of(a, live).seen; seen != before {
		t.Errorf("THE POINT: a live message the apps were not told moved the room's latest to %d, from %d", seen, before)
	}
	if seen := xmpp_joined_of(a, replayed).seen; seen != before {
		t.Errorf("THE POINT: history the apps were not told moved the room's latest to %d, from %d", seen, before)
	}

	presence_settle()
	if code := closure_cancelled(env.bob.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	history := `<history since="` + time.Unix(before, 0).UTC().Format(time.RFC3339) + `"/>`
	wait(t, "the room with the live message joined again", func() bool { return len(asked(live)) == 1 })
	if again := asked(live)[0]; !strings.Contains(again, history) {
		t.Errorf("THE POINT: the room joined again asks for history after what the apps were not told: %s", again)
	}
	entered(live)
	subject(live)
	wait(t, "the room with the replayed history joined again", func() bool { return len(asked(replayed)) == 2 })
	if again := asked(replayed)[1]; !strings.Contains(again, history) {
		t.Errorf("THE POINT: the room joined again asks for history after what the apps were not told: %s", again)
	}
	entered(replayed)
	subject(replayed)
	wait(t, "the rooms joined again", func() bool { return xmpp_joining_of(a, live) == nil && xmpp_joining_of(a, replayed) == nil })
}

// TestXMPPHostedRoomCreate: chat starting a conversation with several
// people through a hosted account makes a room for members on the account's
// domain's room service, the account its owner and each person a member
// invited by the room, Mochi's own sessions in it.
func TestXMPPHostedRoomCreate(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.bob, "alice@example.com")
	client := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	xmpp_online(t, "bob@example.com", "phone")
	made := sl_decode(xmpp_call(t, env.alice, api_account_room_create, sl.Tuple{sl.String("x1"), sl.NewList([]sl.Value{sl.String("bob@example.com"), sl.String("carol@remote.test")})}, sl.Tuple{sl.String("name"), sl.String("Planning")})).(map[string]any)
	conversation, _ := made["conversation"].(string)
	room := strings.TrimPrefix(conversation, "xmpp:")
	if made["room"] != true || !strings.HasSuffix(room, "@rooms.example.com") {
		t.Fatalf("THE POINT: the room made: %v", made)
	}
	client.expect(t, "THE POINT: the invitation", `from="`+room+`"`, `<invite from="alice@example.com"`)
	c := conference_of(room)
	c.lock.Lock()
	members, owner, name := c.affiliation("bob@example.com") == "member" && c.affiliation("carol@remote.test") == "member", c.affiliation("alice@example.com"), c.config.name
	in := c.occupants["alice"] != nil
	c.lock.Unlock()
	if !members || owner != "owner" || name != "Planning" || !in {
		t.Errorf("the room: members %v, owner %s, name %s, Mochi in it %v", members, owner, name, in)
	}
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	client.expect(t, "a member joins", `from="`+room+`/Bob"`, `code="110"`)
}

// TestXMPPHostedRoomCreateQuiet: a room made for several people as its
// user goes quiet - as the room takes Mochi's own sessions in, or as the
// first of them is invited - is kept, and goes no further: it is not
// bookmarked once its join finds the user quiet, and no one is invited
// once they are.
func TestXMPPHostedRoomCreateQuiet(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 100 * time.Millisecond
	t.Cleanup(func() { xmpp_history_wait = saved })
	// Alice goes quiet as the account at an address is looked up for a
	// delivery: hers while a join of hers is under way, or bob's. The lookup
	// is replaced before the server runs and put back once it has stopped,
	// as the engine's work reads it until then.
	var env *xmpp_env
	joining := func() bool {
		xmpp_joinings_lock.Lock()
		defer xmpp_joinings_lock.Unlock()
		for key := range xmpp_joinings {
			if strings.HasPrefix(key, "x1 ") {
				return true
			}
		}
		return false
	}
	var lock sync.Mutex
	at := ""
	arm := func(address string) {
		lock.Lock()
		at = address
		lock.Unlock()
	}
	saved_find := xmpp_account_find
	t.Cleanup(func() { xmpp_account_find = saved_find })
	xmpp_account_find = func(address jid.JID) *xmpp_account {
		found := saved_find(address)
		lock.Lock()
		hit := at != "" && address.Bare().String() == at && (at != "alice@example.com" || joining())
		if hit {
			at = ""
		}
		lock.Unlock()
		if hit {
			db_open("db/users.db").exec("update users set status='closing' where uid=?", env.alice.UID)
		}
		return found
	}
	env = create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.bob, "alice@example.com")
	client := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	xmpp_online(t, "bob@example.com", "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	users := db_open("db/users.db")
	people := []jid.JID{mustjid("bob@example.com"), mustjid("carol@remote.test")}
	kept := func() string {
		rows, _ := db_user_brief(env.alice, "networks").rows("select room from joined where account='x1' order by created desc, rowid desc limit 1")
		if len(rows) == 0 {
			return ""
		}
		return row_string(rows[0], "room")
	}
	bookmarked := func(room string) bool {
		found, _ := db_user_brief(env.alice, "networks").exists("select 1 from items where account='x1' and node=? and item=?", xmpp_ns_bookmarks, room)
		return found
	}
	member := func(room string, address string) bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.affiliation(address) == "member"
	}

	// Quiet as the room takes Mochi's own sessions in.
	arm("alice@example.com")
	if made, err := xmpp_room_create(a, people, "Planning"); !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the room made as alice went quiet answered %q, %v, not that she is quiet", made, err)
	}
	if !user_quiet_now(env.alice.UID) {
		t.Fatal("CONTROL: alice did not go quiet as the room took her in")
	}
	room := kept()
	if room == "" {
		t.Fatal("THE POINT: the room made as alice went quiet is not kept")
	}
	if bookmarked(room) {
		t.Error("THE POINT: the room made as alice went quiet was bookmarked")
	}
	if member(room, "bob@example.com") || member(room, "carol@remote.test") {
		t.Error("THE POINT: someone was invited to the room made as alice went quiet")
	}

	// Quiet as the first person is invited: no one after them is.
	users.exec("update users set status='active' where uid=?", env.alice.UID)
	arm("bob@example.com")
	if made, err := xmpp_room_create(a, people, "Later"); !errors.Is(err, xmpp_quieted) {
		t.Errorf("THE POINT: the room made as alice went quiet inviting bob answered %q, %v, not that she is quiet", made, err)
	}
	room = kept()
	client.expect(t, "CONTROL: bob invited before alice went quiet", `from="`+room+`"`, `<invite from="alice@example.com"`)
	if !bookmarked(room) || !member(room, "bob@example.com") {
		t.Error("CONTROL: the room made before alice went quiet is not bookmarked, or bob not invited")
	}
	if member(room, "carol@remote.test") {
		t.Error("THE POINT: carol was invited once alice went quiet")
	}
}

// TestXMPPInvitationKept: an invitation to a room finding none of the
// account's clients online, the room's own or a direct one, is kept for the
// next client to come online, though neither carries a body.
func TestXMPPInvitationKept(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.bob, "alice@example.com")
	made := sl_decode(xmpp_call(t, env.alice, api_account_room_create, sl.Tuple{sl.String("x1"), sl.NewList([]sl.Value{sl.String("bob@example.com"), sl.String("carol@remote.test")})}, sl.Tuple{sl.String("name"), sl.String("Planning")})).(map[string]any)
	conversation, _ := made["conversation"].(string)
	room := strings.TrimPrefix(conversation, "xmpp:")
	if made["room"] != true {
		t.Fatalf("the room made: %v", made)
	}
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Laptop"), "laptop")
	alice.send(`<presence xmlns="jabber:client"/>`)
	xmpp_online(t, "alice@example.com", "laptop")
	alice.send(`<message xmlns="jabber:client" to="bob@example.com" id="d1"><x xmlns="jabber:x:conference" jid="` + room + `"/></message>`)
	// A room elsewhere may send its invitation without the direct form
	// Mochi's rooms add to theirs.
	alice.send(`<message xmlns="jabber:client" to="bob@example.com" id="m1"><x xmlns="http://jabber.org/protocol/muc#user"><invite from="alice@example.com"/></x></message>`)
	wait(t, "the invitations kept", func() bool {
		rows, _ := db_user_brief(env.bob, "networks").rows("select id from offline where account=?", "x2")
		return len(rows) == 3
	})
	client := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	client.expect(t, "THE POINT: the room's invitation, kept for the client", `from="`+room+`"`, `<invite from="alice@example.com"`)
	client.expect(t, "THE POINT: a direct one", `id="d1"`, `jabber:x:conference`, `jid="`+room+`"`)
	client.expect(t, "THE POINT: and one in the room's form alone", `id="m1"`, `<invite from="alice@example.com"`)
}

// TestXMPPFriendInvitation: a room's invitation from a friend's account on
// this server reaches chat marked as a friend's, which chat takes whatever
// the user's policy; one from someone else does not. Each comes at once,
// named by its room's local part, and its room's own name follows.
func TestXMPPFriendInvitation(t *testing.T) {
	env := create_xmpp_server_env(t)
	xmpp_names_reset(t)
	fake := env.apps(t)
	fake.friends["u-bob"] = []any{map[string]any{"person": "e-alice", "name": "Alice", "addresses": []any{}}}
	invite := func(name string) map[string]any {
		made := sl_decode(xmpp_call(t, env.alice, api_account_room_create, sl.Tuple{sl.String("x1"), sl.NewList([]sl.Value{sl.String("bob@example.com"), sl.String("carol@remote.test")})}, sl.Tuple{sl.String("name"), sl.String(name)})).(map[string]any)
		conversation, _ := made["conversation"].(string)
		return env.log.find(t, "invite", func(e map[string]any) bool { return e["account"] == "x2" && e["conversation"] == conversation })
	}
	got := invite("Planning")
	if got["friend"] != true || got["from"] != "xmpp:alice@example.com" {
		t.Errorf("THE POINT: a friend's invitation not marked as one: %v", got)
	}
	named := env.log.find(t, "named", func(e map[string]any) bool { return e["account"] == "x2" && e["conversation"] == got["conversation"] })
	if named["name"] != "Planning" {
		t.Errorf("THE POINT: the invitation's room named as it names itself: %v", named["name"])
	}

	fake.lock.Lock()
	fake.friends["u-bob"] = nil
	fake.lock.Unlock()
	xmpp_friends_changed(env.bob)
	fake.allow(env.bob, "alice@example.com")
	if got := invite("Later"); got["friend"] != nil {
		t.Errorf("THE POINT: someone else's invitation marked as a friend's: %v", got)
	}
}

// TestRoomsFriendInvitation: a hosted Matrix account's invitation from a
// friend's Matrix account on this server reaches chat marked as a friend's;
// one from anyone else, and the room's other events, do not.
func TestRoomsFriendInvitation(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.friends["u-bob"] = []any{map[string]any{"person": "e-alice", "name": "Alice", "addresses": []any{}}}
	var out rooms_outbox
	out.add(env.bob, "m2",
		map[string]any{"kind": "invite", "conversation": "!a:example.com", "from": "@alice:example.com"},
		map[string]any{"kind": "invite", "conversation": "!b:example.com", "from": "@mallory:example.com"},
		map[string]any{"kind": "member", "conversation": "!a:example.com", "id": "@alice:example.com", "from": "@alice:example.com"})
	out.flush()
	friend := env.log.find(t, "invite", func(e map[string]any) bool { return e["conversation"] == "!a:example.com" })
	if friend["friend"] != true {
		t.Errorf("THE POINT: a friend's invitation not marked as one: %v", friend)
	}
	stranger := env.log.find(t, "invite", func(e map[string]any) bool { return e["conversation"] == "!b:example.com" })
	if stranger["friend"] != nil {
		t.Errorf("THE POINT: a stranger's invitation marked as a friend's: %v", stranger)
	}
	if member := env.log.find(t, "member", nil); member["friend"] != nil {
		t.Errorf("an event other than an invitation marked: %v", member)
	}
}

// TestXMPPCondition: an error's condition is the one it names in the
// stanzas' namespace.
func TestXMPPCondition(t *testing.T) {
	s, _ := xmpp_parse(`<iq xmlns="jabber:client" id="x" type="error"><error type="cancel"><other xmlns="urn:example"/><item-not-found xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`)
	if condition := xmpp_condition(s); condition != "item-not-found" {
		t.Errorf("THE POINT: the condition read: %q", condition)
	}
	s, _ = xmpp_parse(`<iq xmlns="jabber:client" id="x" type="error"><error type="cancel"/></iq>`)
	if condition := xmpp_condition(s); condition != "error" {
		t.Errorf("an error naming none: %q", condition)
	}
	// ejabberd puts the text first.
	s, _ = xmpp_parse(`<iq xmlns="jabber:client" id="x" type="error"><error type="cancel"><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">Node not found</text><item-not-found xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`)
	if condition := xmpp_condition(s); condition != "item-not-found" {
		t.Errorf("THE POINT: the condition read past the text before it: %q", condition)
	}
	// An error says the protocol's own condition beside the defined one.
	s, _ = xmpp_parse(`<iq xmlns="jabber:client" id="x" type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/><precondition-not-met xmlns="http://jabber.org/protocol/pubsub#errors"/></error></iq>`)
	if said := xmpp_refusal(xmpp_named(s)); said != "conflict (precondition-not-met)" {
		t.Errorf("THE POINT: both conditions said: %q", said)
	}
}

// TestXMPPRoomErrorRejoin: a room's error saying the account is not in it
// has Mochi's own sessions join it again; another error does not.
func TestXMPPRoomErrorRejoin(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 100 * time.Millisecond
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "club@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	alice.expect(t, "bob joined", `from="`+room+`/bob"`)
	a := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
	refused := func(condition string) *xmpp_stanza {
		s, _ := xmpp_parse(`<message xmlns="jabber:client" from="` + room + `" to="bob@example.com/mochi" type="error" id="e1"><error type="modify"><` + condition + ` xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></message>`)
		return s
	}
	alice.forget()
	xmpp_room_in(a, refused("item-not-found"), jid.MustParse(room))
	alice.silent(t, "THE POINT: joined again on another error", `from="`+room+`/bob"`)
	xmpp_room_in(a, refused("not-acceptable"), jid.MustParse(room))
	alice.expect(t, "THE POINT: joined again where the room no longer has the account", `from="`+room+`/bob"`)
	// The join settles before the test's databases go.
	wait(t, "the join settled", func() bool { return xmpp_joining_of(a, room) == nil })
}

// TestXMPPRejoinInvitedToAStrangersRoom: alice's Mochi sessions kept a room
// that went once empty while they were not in it; bob makes a room anew at
// the address, members only, and invites alice, which makes her a member
// unasked. The rejoin lets the kept room go, as it would with no invitation,
// rather than joining her sessions to bob's room.
func TestXMPPRejoinInvitedToAStrangersRoom(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	alice := db_user_brief(env.alice, "networks")
	in := func(room string) bool {
		c := conference_of(room)
		if c == nil {
			return false
		}
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["alice"]
		return in
	}
	room := "old@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `from="`+room+`/Bob"`, `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_publicroom", "1")
	xmpp_call(t, env.alice, api_account_room_join, sl.Tuple{sl.String("x1"), sl.String(room)})
	if !in(room) || xmpp_joined_of(a, room) == nil {
		t.Fatalf("CONTROL: alice joined %v kept %v", in(room), xmpp_joined_of(a, room) != nil)
	}
	// Alice's sessions leave it, as her going quiet has them do, and it
	// stays kept; bob leaves, and the room goes.
	xmpp_rooms_withdraw(a)
	wait(t, "CONTROL: alice's sessions left", func() bool { return !in(room) })
	owner.send(`<presence xmlns="jabber:client" type="unavailable" to="` + room + `/Bob"/>`)
	wait(t, "CONTROL: the room gone", func() bool { return conference_of(room) == nil })
	if xmpp_joined_of(a, room) == nil {
		t.Fatal("CONTROL: the room no longer kept for alice")
	}
	// Bob makes it anew, members only, and invites alice; time passes
	// between the two makings.
	owner.forget()
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made anew", `from="`+room+`/Bob"`, `code="201"`)
	xmpp_configure(t, owner, room, "c2", "muc#roomconfig_membersonly", "1", "muc#roomconfig_persistentroom", "1")
	conference_invite(room, mustjid("bob@example.com"), mustjid("alice@example.com"), "")
	if conference_of(room) == nil || conference_of(room).affiliation("alice@example.com") != "member" {
		t.Fatal("CONTROL: bob's invitation did not make alice a member of his room")
	}
	alice.exec("update joined set created=? where account='x1' and room=?", conference_made(room)-60, room)

	xmpp_rooms_enter(a)
	if in(room) || xmpp_joined_of(a, room) != nil {
		t.Errorf("THE POINT: alice's Mochi sessions joined the room bob made anew at a kept address by inviting her: joined %v, kept %v", in(room), xmpp_joined_of(a, room) != nil)
	}
}
