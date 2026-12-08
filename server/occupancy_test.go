// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"runtime"
	"strconv"
	"strings"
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

// TestXMPPHostedJoinAnsweredWhileQuiet: a join the room took in as the user
// closed their account, ending only once their sessions have left the rooms
// they were in - the history waited for, which nothing of the room's reaches
// a quiet user's account - leaves the room again; it stays kept, and is
// joined again once the closing is cancelled, asking for the history the apps
// were not told.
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
	if err := <-done; err != nil {
		t.Fatalf("CONTROL: the join ended: %v", err)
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
// left.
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
}

// TestXMPPHostedRejoinPassing: a hosted account's room not joined at start
// for a reason that passes - the way to the room failing, as it does for a
// room on a server that has just started - is kept and tried again until it
// is joined, and the apps are not told it was left, unless it is let go
// meanwhile; one whose room refuses the account is let go, and not tried
// again.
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
	if n := asked(closed); n != 1 {
		t.Errorf("THE POINT: the room that refused the account was asked %d times, want once", n)
	}
	if n := asked(later); n != 1 {
		t.Errorf("THE POINT: the room let go while it waited was asked %d times, want once", n)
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
	if j := xmpp_joined_of(a, fresh); j == nil || j.seen > now() {
		t.Errorf("THE POINT: the history the first join replayed left the room's latest later than now: %+v", j)
	}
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
