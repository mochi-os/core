// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	sl "go.starlark.net/starlark"
	"mellium.im/xmpp/jid"
)

// xmpp_configure submits a room's configuration as its owner, the fields
// given as name and value.
func xmpp_configure(t *testing.T, c *xmpp_raw_client, room string, id string, fields ...string) {
	t.Helper()
	form := ""
	for i := 0; i+1 < len(fields); i += 2 {
		form += `<field var="` + fields[i] + `"><value>` + fields[i+1] + `</value></field>`
	}
	c.send(`<iq xmlns="jabber:client" type="set" id="` + id + `" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE"><value>http://jabber.org/protocol/muc#roomconfig</value></field>` + form + `</x></query></iq>`)
	c.expect(t, "the configuration taken", `id="`+id+`"`, `type="result"`)
}

// xmpp_affiliate sets someone's affiliation with a room, or a nick's role.
func xmpp_affiliate(t *testing.T, c *xmpp_raw_client, room string, id string, item string) {
	t.Helper()
	c.send(`<iq xmlns="jabber:client" type="set" id="` + id + `" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#admin">` + item + `</query></iq>`)
	c.expect(t, "the change taken", `id="`+id+`"`, `type="result"`)
}

// TestXMPPRooms: an account here joining a room that is not makes it, its
// owner, locked to anyone else until taken as it is; someone joining is told
// who is in it, given its history and subject, and the room told of them; a
// message to the room goes to everyone in it with the room's id; a private
// message goes to one occupant as from the sender's nick; a nick someone else
// holds is refused; an occupant asking whether they are in the room is
// answered; the room's archive gives its messages; and discovery tells what
// the room is.
func TestXMPPRooms(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	bob := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	room := "lounge@rooms.example.com"

	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	made := alice.expect(t, "the room made", `from="`+room+`/Alice"`, `code="110"`)
	if !strings.Contains(made, `code="201"`) || !strings.Contains(made, `affiliation="owner"`) || !strings.Contains(made, `role="moderator"`) {
		t.Errorf("THE POINT: a room made by joining it: %s", made)
	}
	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	bob.expect(t, "THE POINT: a locked room refused", `from="`+room+`/Bob"`, `type="error"`, "item-not-found")
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", "Lounge", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_publicroom", "1", "muc#roomconfig_whois", "anyone")
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g0"><body>Before bob</body></message>`)
	alice.expect(t, "the room's echo", `from="`+room+`/Alice"`, "Before bob")

	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	bob.expect(t, "THE POINT: who is in the room", `from="`+room+`/Alice"`, `affiliation="owner"`, `jid="alice@example.com/phone"`)
	bob.expect(t, "joined", `from="`+room+`/Bob"`, `code="110"`, `code="100"`)
	history := bob.expect(t, "THE POINT: the room's history", "Before bob", "urn:xmpp:delay")
	if !strings.Contains(history, `from="`+room+`/Alice"`) {
		t.Errorf("the history's sender: %s", history)
	}
	bob.expect(t, "the subject", "<subject")
	alice.expect(t, "THE POINT: the room told of bob", `from="`+room+`/Bob"`, `role="participant"`)

	bob.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>Hello room</body></message>`)
	said := alice.expect(t, "THE POINT: a message to everyone", `from="`+room+`/Bob"`, "Hello room")
	if !strings.Contains(said, `<stanza-id xmlns="urn:xmpp:sid:0"`) || !strings.Contains(said, `by="`+room+`"`) {
		t.Errorf("the room's id: %s", said)
	}
	bob.expect(t, "the sender's own copy", `from="`+room+`/Bob"`, "Hello room")
	archive := regexp.MustCompile(`stanza-id[^>]*id="([^"]+)"`).FindStringSubmatch(said)[1]

	alice.send(`<message xmlns="jabber:client" to="` + room + `/Bob" type="chat" id="p1"><body>Just you</body></message>`)
	private := bob.expect(t, "THE POINT: a private message", "Just you")
	if !strings.Contains(private, `from="`+room+`/Alice"`) || !strings.Contains(private, "muc#user") {
		t.Errorf("the private message: %s", private)
	}

	other := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Tablet"), "tablet")
	other.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	other.expect(t, "THE POINT: another's nick refused", `type="error"`, "conflict")
	time.Sleep(100 * time.Millisecond)
	if r := xmpp_resource_get("alice@example.com", "tablet"); r == nil || r.joined(mustjid(room)) {
		t.Error("THE POINT: a client refused a room counted as in it")
	}

	bob.send(`<iq xmlns="jabber:client" type="get" id="s1" to="` + room + `/Bob"><ping xmlns="urn:xmpp:ping"/></iq>`)
	bob.expect(t, "THE POINT: in the room, as asked", `id="s1"`, `type="result"`)
	other.send(`<iq xmlns="jabber:client" type="get" id="s2" to="` + room + `/Bob"><ping xmlns="urn:xmpp:ping"/></iq>`)
	other.expect(t, "someone not in the room asking", `id="s2"`, "not-acceptable")

	bob.send(`<iq xmlns="jabber:client" type="set" id="a1" to="` + room + `"><query xmlns="urn:xmpp:mam:2" queryid="R1"><set xmlns="http://jabber.org/protocol/rsm"><max>10</max></set></query></iq>`)
	bob.expect(t, "THE POINT: the room's archive", `queryid="R1"`, `id="`+archive+`"`, "Hello room")
	bob.expect(t, "the archive's end", `id="a1"`, `complete="true"`)

	bob.send(`<iq xmlns="jabber:client" type="get" id="d1" to="` + room + `"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	information := bob.expect(t, "the room's discovery", `id="d1"`, `category="conference"`)
	for _, feature := range []string{`name="Lounge"`, "muc_persistent", "muc_open", "muc_nonanonymous", "muc_public", "urn:xmpp:mam:2"} {
		if !strings.Contains(information, feature) {
			t.Errorf("the room's discovery lacks %s: %s", feature, information)
		}
	}
	bob.send(`<iq xmlns="jabber:client" type="get" id="d2" to="rooms.example.com"><query xmlns="http://jabber.org/protocol/disco#items"/></iq>`)
	bob.expect(t, "THE POINT: the room listed by its service", `id="d2"`, `jid="`+room+`"`, `name="Lounge"`)
	bob.send(`<iq xmlns="jabber:client" type="get" id="d3" to="example.com"><query xmlns="http://jabber.org/protocol/disco#items"/></iq>`)
	bob.expect(t, "the service listed by the server", `id="d3"`, `jid="rooms.example.com"`)

	bob.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="t1"><subject>Bob's topic</subject></message>`)
	bob.expect(t, "a participant's subject refused", `id="t1"`, "forbidden")
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="t2"><subject>Our topic</subject></message>`)
	bob.expect(t, "the owner's subject", "Our topic</subject>")

	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob" type="unavailable"/>`)
	bob.expect(t, "bob out", `type="unavailable"`, `code="110"`)
	bob.send(`<iq xmlns="jabber:client" type="set" id="a2" to="` + room + `"><query xmlns="urn:xmpp:mam:2"/></iq>`)
	bob.expect(t, "THE POINT: the archive asked by someone neither in the room nor a member", `id="a2"`, "forbidden")
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice" type="unavailable"/>`)
	alice.expect(t, "alice out", `type="unavailable"`, `code="110"`)
	other.send(`<iq xmlns="jabber:client" type="set" id="a3" to="` + room + `"><query xmlns="urn:xmpp:mam:2" queryid="R3"/></iq>`)
	other.expect(t, "THE POINT: the archive answers its owner, with no client in the room", `queryid="R3"`, "Hello room")
}

// TestXMPPRoomKept: a room that persists is kept, and one no longer held in
// memory - as after a restart - is read back as it was: its name, that it is
// for members, and who its members are.
func TestXMPPRoomKept(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "kept@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", "Kept", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_membersonly", "1")
	xmpp_affiliate(t, alice, room, "m1", `<item affiliation="member" jid="bob@example.com"/>`)

	conferences_lock.Lock()
	delete(conferences, room)
	conferences_lock.Unlock()
	c := conference_of(room)
	if c == nil {
		t.Fatal("THE POINT: a room that persists was not read back")
	}
	c.lock.Lock()
	name, members, member := c.config.name, c.config.members, c.affiliation("bob@example.com")
	c.lock.Unlock()
	if name != "Kept" || !members || member != "member" {
		t.Errorf("THE POINT: the room read back as name %q, members only %v, bob %q", name, members, member)
	}
}

// TestXMPPRoomBelongsToItsMaker: a room of this server's belongs to the
// account that made it, by a join or made for it as its owner, while it owns
// it, though it is not in the room; never to one given its ownership by
// another, unasked; and a room made before its maker was kept belongs by
// ownership to no one, only to who is in it. The maker is kept with the
// room, whatever a later save of it holds, and read back with it.
func TestXMPPRoomBelongsToItsMaker(t *testing.T) {
	create_xmpp_server_env(t)
	made := "made@rooms.example.com"
	c := conference_open(made, mustjid("alice@example.com/phone"))
	if c == nil {
		t.Fatal("CONTROL: alice's join made no room")
	}
	if !conference_belongs(made, "alice@example.com") {
		t.Error("THE POINT: the room alice's join made is not hers")
	}
	c.locked(func() { c.affiliate("bob@example.com", "owner", "") })
	if conference_belongs(made, "bob@example.com") {
		t.Error("THE POINT: the room alice made is bob's, given its ownership")
	}
	c.locked(func() { c.affiliate("alice@example.com", "admin", "") })
	if conference_belongs(made, "alice@example.com") {
		t.Error("THE POINT: the room alice made and no longer owns is hers")
	}
	hall := "hall@rooms.example.com"
	conference_make(hall, "Hall", mustjid("bob@example.com"))
	if !conference_belongs(hall, "bob@example.com") {
		t.Error("THE POINT: the room made for bob as its owner is not his")
	}

	// One made before its maker was kept, alice its owner.
	old := "old@rooms.example.com"
	networks_database().exec("insert into conferences (address, name, persistent, created, updated) values (?, 'Old', 1, 1, 1)", old)
	networks_database().exec("insert into affiliations (room, address, affiliation) values (?, 'alice@example.com', 'owner')", old)
	if conference_belongs(old, "alice@example.com") {
		t.Error("THE POINT: a room made before its maker was kept belongs to its owner")
	}
	o := conference_of(old)
	o.locked(func() {
		o.occupants["Alice"] = &conference_occupant{nick: "Alice", bare: "alice@example.com", sessions: map[string]string{"alice@example.com/phone": ""}, role: "moderator"}
	})
	if !conference_belongs(old, "alice@example.com") {
		t.Error("CONTROL: a room made before its maker was kept is not its occupant's")
	}

	// Saved again as held otherwise, and read back.
	c.locked(func() {
		c.config.name = "Renamed"
		c.maker = ""
		c.save()
	})
	conferences_lock.Lock()
	delete(conferences, made)
	conferences_lock.Unlock()
	read := conference_of(made)
	if read == nil {
		t.Fatal("CONTROL: the room was not read back")
	}
	read.lock.Lock()
	name, maker := read.config.name, read.maker
	read.lock.Unlock()
	if name != "Renamed" {
		t.Errorf("CONTROL: the room read back as %q, want its last save", name)
	}
	if maker != "alice@example.com" {
		t.Errorf("THE POINT: the room's maker read back as %q, want alice@example.com", maker)
	}
}

// TestXMPPRoomFanoutFindsEachAccountOnce: what a room sends at once finds
// each recipient's account once, not once a copy - a message to an account in
// the room from five sessions, and a joiner told of everyone already in it -
// and a recipient's block still keeps the room's copies from that recipient
// alone.
func TestXMPPRoomFanoutFindsEachAccountOnce(t *testing.T) {
	// The lookup is counted from before the server starts until after it
	// stops, so no delivery reads it while it is being swapped.
	var lock sync.Mutex
	looked := map[string]int{}
	saved := xmpp_account_find
	t.Cleanup(func() { xmpp_account_find = saved })
	xmpp_account_find = func(to jid.JID) *xmpp_account {
		lock.Lock()
		looked[strings.ToLower(to.Bare().String())]++
		lock.Unlock()
		return xmpp_account_of(to)
	}
	lookups := func(address string) int {
		lock.Lock()
		defer lock.Unlock()
		n := looked[address]
		delete(looked, address)
		return n
	}
	env := create_xmpp_server_env(t)
	env.apps(t)
	room := "busy@rooms.example.com"
	var sessions []*xmpp_raw_client
	for i := range 5 {
		c := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "D"+strconv.Itoa(i)), "d"+strconv.Itoa(i))
		c.send(`<presence xmlns="jabber:client" to="` + room + `/A` + strconv.Itoa(i) + `"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		c.expect(t, "joined", `from="`+room+`/A`+strconv.Itoa(i)+`"`, `code="110"`)
		if i == 0 {
			xmpp_configure(t, c, room, "c1", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_publicroom", "1", "muc#roomconfig_whois", "anyone")
		}
		sessions = append(sessions, c)
	}
	time.Sleep(200 * time.Millisecond)
	lookups("alice@example.com")
	lookups("bob@example.com")

	sessions[1].send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="m1"><body>To all five</body></message>`)
	for _, c := range sessions {
		c.expect(t, "the message", `from="`+room+`/A1"`, "To all five")
	}
	if n := lookups("alice@example.com"); n != 1 {
		t.Errorf("THE POINT: a message to five sessions of one account found the account %d times, want once", n)
	}

	bob := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	for i := range 5 {
		bob.expect(t, "told who is in the room", `from="`+room+`/A`+strconv.Itoa(i)+`"`)
	}
	bob.expect(t, "joined", `from="`+room+`/Bob"`, `code="110"`)
	if n := lookups("bob@example.com"); n != 1 {
		t.Errorf("THE POINT: a joiner told of five occupants and of themselves had their account found %d times, want once", n)
	}

	// Bob blocks the room: its copies stop reaching him, and only him.
	bob.send(`<iq xmlns="jabber:client" type="set" id="k1"><block xmlns="urn:xmpp:blocking"><item jid="` + room + `"/></block></iq>`)
	bob.expect(t, "the block made", `id="k1"`, `type="result"`)
	sessions[2].send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="m2"><body>Not for bob</body></message>`)
	for _, c := range sessions {
		c.expect(t, "THE POINT: the message reaches the account not blocking the room", `from="`+room+`/A2"`, "Not for bob")
	}
	time.Sleep(200 * time.Millisecond)
	if len(bob.heard("Not for bob")) > 0 {
		t.Error("THE POINT: a copy reached someone blocking the room")
	}
}

// TestXMPPRoomPeople: a room for members only puts out those who are not,
// and refuses them until made members; a moderator puts someone out, who may
// come back, and an owner bans them, who may not; members of a room for
// members see who its members are where the room shows addresses to all, and
// not where it shows them to moderators alone; an invitation through the
// room makes the invited a member; an owner ends the room, everyone in it
// told; a room that does not persist goes once empty.
func TestXMPPRoomPeople(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	bob := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	room := "team@rooms.example.com"
	join := func(c *xmpp_raw_client, nick string) {
		c.send(`<presence xmlns="jabber:client" to="` + room + `/` + nick + `"><x xmlns="http://jabber.org/protocol/muc"><history maxstanzas="0"/></x></presence>`)
	}
	join(alice, "Alice")
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")
	join(bob, "Bob")
	bob.expect(t, "bob in", `from="`+room+`/Bob"`, `code="110"`)

	xmpp_configure(t, alice, room, "c2", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_membersonly", "1")
	bob.expect(t, "THE POINT: someone not a member put out", `type="unavailable"`, `code="322"`)
	bob.forget()
	join(bob, "Bob")
	bob.expect(t, "THE POINT: someone not a member refused", `type="error"`, "registration-required")
	xmpp_affiliate(t, alice, room, "m1", `<item affiliation="member" jid="bob@example.com"/>`)
	join(bob, "Bob")
	bob.expect(t, "a member in", `from="`+room+`/Bob"`, `code="110"`, `affiliation="member"`)
	bob.send(`<iq xmlns="jabber:client" type="get" id="l0" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#admin"><item affiliation="member"/></query></iq>`)
	bob.expect(t, "THE POINT: a member of a room that shows addresses to moderators alone does not see the members", `id="l0"`, "forbidden")
	xmpp_configure(t, alice, room, "c3", "muc#roomconfig_whois", "anyone")
	bob.send(`<iq xmlns="jabber:client" type="get" id="l1" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#admin"><item affiliation="member"/></query></iq>`)
	bob.expect(t, "THE POINT: a member sees the members", `id="l1"`, `jid="bob@example.com"`)
	bob.send(`<iq xmlns="jabber:client" type="get" id="l2" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#admin"><item affiliation="outcast"/></query></iq>`)
	bob.expect(t, "a member asking for the outcasts", `id="l2"`, "forbidden")

	bob.forget()
	xmpp_affiliate(t, alice, room, "k1", `<item nick="Bob" role="none"/>`)
	bob.expect(t, "THE POINT: put out", `type="unavailable"`, `code="307"`)
	join(bob, "Bob")
	bob.expect(t, "back after being put out", `from="`+room+`/Bob"`, `code="110"`, `role="participant"`)
	bob.forget()
	xmpp_affiliate(t, alice, room, "b1", `<item affiliation="outcast" jid="bob@example.com"/>`)
	bob.expect(t, "THE POINT: banned", `type="unavailable"`, `code="301"`)
	join(bob, "Bob")
	bob.expect(t, "THE POINT: an outcast refused", `type="error"`, "forbidden")

	alice.send(`<message xmlns="jabber:client" to="` + room + `"><x xmlns="http://jabber.org/protocol/muc#user"><invite to="carol@remote.test"><reason>Join us</reason></invite></x></message>`)
	wait(t, "THE POINT: the invited made a member", func() bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.affiliation("carol@remote.test") == "member"
	})

	alice.send(`<iq xmlns="jabber:client" type="set" id="e1" to="` + room + `"><query xmlns="http://jabber.org/protocol/muc#owner"><destroy><reason>Done</reason></destroy></query></iq>`)
	alice.expect(t, "THE POINT: the room's end told", `type="unavailable"`, "<destroy", "Done</reason>")
	if conference_of(room) != nil {
		t.Error("the room is still there")
	}

	brief := "brief@rooms.example.com"
	bob.send(`<presence xmlns="jabber:client" to="` + brief + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	bob.expect(t, "a room made", `from="`+brief+`/Bob"`, `code="201"`)
	bob.send(`<iq xmlns="jabber:client" type="set" id="c3" to="` + brief + `"><query xmlns="http://jabber.org/protocol/muc#owner"><x xmlns="jabber:x:data" type="submit"/></query></iq>`)
	bob.expect(t, "taken as it is", `id="c3"`, `type="result"`)
	bob.send(`<presence xmlns="jabber:client" to="` + brief + `/Bob" type="unavailable"/>`)
	wait(t, "THE POINT: a room that does not persist gone once empty", func() bool { return conference_of(brief) == nil })
}

// TestXMPPRoomsFederated: someone on another server joins a room here over
// their server's link to the room service, which answers them over its own
// link, authenticated as the room service's domain; their messages reach
// those here, and those here reach them. A room is made only by an account
// of this server's.
func TestXMPPRoomsFederated(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "open@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")

	link, valid := remote.link_to(t, "rooms.example.com", false)
	if valid != "valid" {
		t.Fatalf("THE POINT: the link to the room service: %s", valid)
	}
	link.write(`<presence xmlns="jabber:server" from="carol@remote.test/laptop" to="` + room + `/Carol"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "THE POINT: the room's answer over its own link", func() bool {
		return len(remote.heard(`from="`+room+`/Carol"`, `to="carol@remote.test/laptop"`, `code="110"`)) > 0
	})
	alice.expect(t, "carol told to alice", `from="`+room+`/Carol"`)
	link.write(`<message xmlns="jabber:server" from="carol@remote.test/laptop" to="` + room + `" type="groupchat" id="r1"><body>From afar</body></message>`)
	alice.expect(t, "THE POINT: a message from another server's person", `from="`+room+`/Carol"`, "From afar")
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="r2"><body>From here</body></message>`)
	wait(t, "THE POINT: a message to another server's person", func() bool {
		return len(remote.heard(`from="`+room+`/Alice"`, "From here")) > 0
	})

	link.write(`<presence xmlns="jabber:server" from="carol@remote.test/laptop" to="made@rooms.example.com/Carol"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "THE POINT: a room made from another server refused", func() bool {
		return len(remote.heard(`from="made@rooms.example.com/Carol"`, `type="error"`)) > 0
	})
	time.Sleep(50 * time.Millisecond)
	if conference_of("made@rooms.example.com") != nil {
		t.Error("another server's person made a room")
	}
}

// TestXMPPRoomSeatsKept: someone from another server stays in a room across a
// restart, which their server never hears of, so its messages still reach
// them; this server's own sessions are not kept, since they join again; one
// who left is not brought back; a session the room holds joining again is
// given the room afresh; one whose server answers with an error leaves, and
// is not brought back either; and a room that goes takes its seats with it.
func TestXMPPRoomSeatsKept(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "kept@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")
	link, valid := remote.link_to(t, "rooms.example.com", false)
	if valid != "valid" {
		t.Fatalf("the link to the room service: %s", valid)
	}
	join := func(session string, nick string) {
		link.write(`<presence xmlns="jabber:server" from="` + session + `" to="` + room + `/` + nick + `"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	}
	joined := func(session string) int {
		return len(remote.heard(`to="`+session+`"`, `code="110"`, `<presence`))
	}
	join("carol@remote.test/laptop", "Carol")
	wait(t, "carol in the room", func() bool { return joined("carol@remote.test/laptop") > 0 })
	join("dave@remote.test/desk", "Dave")
	wait(t, "dave in the room", func() bool { return joined("dave@remote.test/desk") > 0 })
	link.write(`<presence xmlns="jabber:server" from="dave@remote.test/desk" to="` + room + `/Dave" type="unavailable"/>`)
	in := func(nick string) bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.occupants[nick] != nil
	}
	wait(t, "dave gone", func() bool { return !in("Dave") })
	if n := networks_database().integer("select count(*) from occupants where room=? and bare='alice@example.com'", room); n != 0 {
		t.Errorf("THE POINT: %d seats kept for alice, whose session is this server's and joins again itself", n)
	}
	// A seat kept for a session of this server's, as though its domain
	// were another's when it was kept.
	networks_database().exec("insert into occupants (room, address, nick, bare, role, presence) values (?, 'eve@example.com/tablet', 'Eve', 'eve@example.com', 'participant', '')", room)
	restart := func() {
		conferences_lock.Lock()
		delete(conferences, room)
		conferences_lock.Unlock()
	}

	restart()
	c := conference_of(room)
	c.lock.Lock()
	var nicks []string
	for nick := range c.occupants {
		nicks = append(nicks, nick)
	}
	c.lock.Unlock()
	if len(nicks) != 1 || nicks[0] != "Carol" {
		t.Errorf("THE POINT: after a restart the room holds %v, want carol alone: alice and eve are this server's, who join again themselves, and dave had left", nicks)
	}
	alice.forget()
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "alice back in the room", `code="110"`)
	if n := networks_database().integer("select count(*) from occupants where room=? and nick='Eve'", room); n != 0 {
		t.Error("THE POINT: eve's seat, not brought back, is still kept after the room next changed")
	}
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="k1"><body>After the restart</body></message>`)
	wait(t, "THE POINT: a message after the restart reaches carol, never told she was out", func() bool {
		return len(remote.heard(`to="carol@remote.test/laptop"`, "After the restart")) > 0
	})
	link.write(`<presence xmlns="jabber:server" from="carol@remote.test/laptop" to="` + room + `/Carol"><show>away</show></presence>`)
	wait(t, "THE POINT: carol's presence changing is kept, to show her as she was after a restart", func() bool {
		row, _ := networks_database().row("select presence from occupants where room=? and nick='Carol'", room)
		return strings.Contains(row_string(row, "presence"), "away")
	})

	// The subject ends a join (XEP-0045): a session joining again that is
	// only shown its own presence waits for the rest in vain.
	subjects := func() int {
		return len(remote.heard(`to="carol@remote.test/laptop"`, `<subject`))
	}
	before := subjects()
	join("carol@remote.test/laptop", "Carol")
	wait(t, "THE POINT: carol's session joining again is given the room afresh, to its subject", func() bool {
		return subjects() > before
	})

	link.write(`<message xmlns="jabber:server" from="carol@remote.test/laptop" to="` + room + `" type="error" id="k1"><error type="cancel"><service-unavailable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></message>`)
	wait(t, "carol gone once her server answers with an error", func() bool { return !in("Carol") })
	restart()
	if in("Carol") {
		t.Error("THE POINT: carol, gone, was brought back by a restart")
	}

	networks_database().exec("insert into occupants (room, address, nick, bare, role, presence) values (?, 'carol@remote.test/laptop', 'Carol', 'carol@remote.test', 'participant', '')", room)
	conference_of(room).forget()
	if n := networks_database().integer("select count(*) from occupants where room=?", room); n != 0 {
		t.Errorf("THE POINT: a room gone keeps %d seats, which a room made again at its address would bring back", n)
	}
}

// TestXMPPRoomsReached: the Status page shows each XMPP domain's room service
// working where its host leads where the domain does - by its own address or
// its server's SRV record - and unavailable where it does not.
func TestXMPPRoomsReached(t *testing.T) {
	create_xmpp_server_env(t)
	actor_register(user_by_uid("u-bob"), "x3", "xmpp", "other.test", "bob")
	actor_register(user_by_uid("u-bob"), "x4", "xmpp", "third.test", "bob")
	actor_register(user_by_uid("u-bob"), "x5", "xmpp", "fourth.test", "bob")
	saved_host, saved_srv, saved_interfaces := xmpp_lookup_host, xmpp_lookup_srv, domain_interfaces
	xmpp_lookup_host = func(ctx context.Context, host string) ([]string, error) {
		switch host {
		case "example.com", "rooms.example.com", "server.third.test":
			return []string{"192.0.2.1"}, nil
		case "other.test", "third.test":
			return []string{"192.0.2.1"}, nil
		case "rooms.other.test":
			return []string{"198.51.100.7"}, nil
		case "fourth.test":
			// The hosts file names the machine itself, as Debian and Ubuntu
			// write it.
			return []string{"127.0.1.1"}, nil
		case "rooms.fourth.test":
			return []string{"192.0.2.9"}, nil
		}
		return nil, fmt.Errorf("no such host")
	}
	domain_interfaces = func() []string { return []string{"192.0.2.9"} }
	xmpp_lookup_srv = func(ctx context.Context, service string, proto string, name string) (string, []*net.SRV, error) {
		if name == "rooms.third.test" {
			return "", []*net.SRV{{Target: "server.third.test.", Port: 5269}}, nil
		}
		return "", nil, fmt.Errorf("no records")
	}
	t.Cleanup(func() {
		xmpp_lookup_host, xmpp_lookup_srv, domain_interfaces = saved_host, saved_srv, saved_interfaces
		xmpp_reached = map[string]xmpp_reach{}
	})
	states := map[string]string{}
	for _, entry := range xmpp_rooms_state(context.Background()) {
		e := entry.(map[string]any)
		states[e["host"].(string)] = e["state"].(string) + " " + e["reason"].(string)
	}
	if states["rooms.example.com"] != "working " || states["rooms.third.test"] != "working " {
		t.Errorf("THE POINT: room services that lead here: %v", states)
	}
	if states["rooms.fourth.test"] != "working " {
		t.Errorf("THE POINT: a room service leading to this machine, whose hosts file names its domain: %v", states)
	}
	if states["rooms.other.test"] != "unavailable dns" {
		t.Errorf("THE POINT: a room service that leads elsewhere: %v", states)
	}

	db_open("db/users.db").exec("update users set role='administrator' where uid='u-bob'")
	app := create_external_app("status")
	permission_grant(user_by_uid("u-bob"), app.id, "server/read")
	rooms, _ := networks_states(t, create_test_thread(user_by_uid("u-bob"), app))["xmpp"]["rooms"].([]any)
	if len(rooms) != 4 {
		t.Errorf("THE POINT: the Status page's room services: %v", rooms)
	}
}

// TestXMPPRoomsCertified: a certificate for a domain's room service is asked
// for under the domain, whose row decides it, and for no other name under it.
func TestXMPPRoomsCertified(t *testing.T) {
	create_xmpp_server_env(t)
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("insert or replace into domains (domain, verified, tls, created, updated) values ('example.com', 1, 1, 1, 1)")
	if d := domain_certified("rooms.example.com"); d == nil || d.Domain != "example.com" {
		t.Errorf("THE POINT: the room service certified under its domain: %v", d)
	}
	if err := domains_host_policy(context.Background(), "rooms.example.com"); err != nil {
		t.Errorf("THE POINT: the room service's certificate refused: %v", err)
	}
	for _, host := range []string{"lobby.example.com", "rooms.elsewhere.test"} {
		if d := domain_certified(host); d != nil {
			t.Errorf("%s certified under %s", host, d.Domain)
		}
	}
}

// conference_test_room is a room held in memory alone, for its methods to be
// called directly: its people by nick, each with their address, affiliation,
// role and sessions.
func conference_test_room(people ...[]string) *conference {
	c := &conference{address: "test@rooms.example.com", affiliations: map[string]string{}, nicks: map[string]string{}, occupants: map[string]*conference_occupant{}, kept: map[string]conference_seat{}}
	c.config = conference_config{whois: "anyone", history: conference_history}
	for _, p := range people {
		nick, bare, affiliation, role := p[0], p[1], p[2], p[3]
		if affiliation != "none" {
			c.affiliations[bare] = affiliation
		}
		o := &conference_occupant{nick: nick, bare: bare, sessions: map[string]string{}, role: role}
		for _, session := range p[4:] {
			o.sessions[session] = ""
			o.latest = session
		}
		c.occupants[nick] = o
	}
	return c
}

// conference_test_stanza parses a stanza a test writes.
func conference_test_stanza(t *testing.T, text string) *xmpp_stanza {
	t.Helper()
	s, err := xmpp_parse(text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return s
}

// TestXMPPRoomAnswerToAsker: a request from one occupant to another goes to
// the other under an id of the room's, and the answer comes back to the
// session that asked, under the id it asked with, however many sessions the
// asker has in the room; an answer to nothing the room passed on, or from a
// session other than the one asked, goes nowhere.
func TestXMPPRoomAnswerToAsker(t *testing.T) {
	c := conference_test_room(
		[]string{"Alice", "alice@example.com", "owner", "moderator", "alice@example.com/phone", "alice@example.com/tablet"},
		[]string{"Bob", "bob@example.com", "none", "participant", "bob@example.com/desk"},
	)
	room := c.address
	var out conference_outbox
	unasked := conference_test_stanza(t, `<iq xmlns="jabber:client" type="result" id="made-up" from="bob@example.com/desk" to="`+room+`/Alice"/>`)
	c.iq_in(unasked, mustjid("bob@example.com/desk"), mustjid(room+"/Alice"), &out)
	if len(out.stanzas) != 0 {
		t.Errorf("THE POINT: an answer to nothing the room passed on went %+v", out.stanzas)
	}
	out = conference_outbox{}
	ping := conference_test_stanza(t, `<iq xmlns="jabber:client" type="get" id="p1" from="bob@example.com/desk" to="`+room+`/Alice"><ping xmlns="urn:xmpp:ping"/></iq>`)
	c.iq_in(ping, mustjid("bob@example.com/desk"), mustjid(room+"/Alice"), &out)
	pinged, asked := out.stanzas[0].s.get("id"), out.stanzas[0].to.String()
	other := "alice@example.com/phone"
	if asked == other {
		other = "alice@example.com/tablet"
	}
	out = conference_outbox{}
	forged := conference_test_stanza(t, `<iq xmlns="jabber:client" type="result" id="`+pinged+`" from="`+other+`" to="`+room+`/Bob"/>`)
	c.iq_in(forged, mustjid(other), mustjid(room+"/Bob"), &out)
	if len(out.stanzas) != 0 {
		t.Errorf("THE POINT: an answer from a session not asked went %+v", out.stanzas)
	}

	for range 20 {
		for _, asker := range []string{"alice@example.com/phone", "alice@example.com/tablet"} {
			out = conference_outbox{}
			request := conference_test_stanza(t, `<iq xmlns="jabber:client" type="get" id="v-`+asker+`" from="`+asker+`" to="`+room+`/Bob"><query xmlns="jabber:iq:version"/></iq>`)
			c.iq_in(request, mustjid(asker), mustjid(room+"/Bob"), &out)
			if len(out.stanzas) != 1 || out.stanzas[0].to.String() != "bob@example.com/desk" || out.stanzas[0].from.String() != room+"/Alice" {
				t.Fatalf("the request passed on: %+v", out.stanzas)
			}
			passed := out.stanzas[0].s.get("id")
			out = conference_outbox{}
			answer := conference_test_stanza(t, `<iq xmlns="jabber:client" type="result" id="`+passed+`" from="bob@example.com/desk" to="`+room+`/Alice"><query xmlns="jabber:iq:version"><name>Client</name></query></iq>`)
			c.iq_in(answer, mustjid("bob@example.com/desk"), mustjid(room+"/Alice"), &out)
			if len(out.stanzas) != 1 || out.stanzas[0].to.String() != asker || out.stanzas[0].s.get("id") != "v-"+asker || out.stanzas[0].from.String() != room+"/Bob" {
				t.Fatalf("THE POINT: the answer to %s went %+v", asker, out.stanzas)
			}
		}
	}
}

// TestXMPPRoomAsksBounded: the requests the room passes on and keeps waiting
// for answers are bounded, for each session that asked and in all; one past
// either is refused for now, an answer gives its place back, and one waited
// on too long goes, oldest first.
func TestXMPPRoomAsksBounded(t *testing.T) {
	sessions := []string{"Carol", "carol@example.com", "none", "participant"}
	for i := range conference_waiting/conference_asking + 1 {
		sessions = append(sessions, "carol@example.com/"+itoa(i))
	}
	c := conference_test_room(
		[]string{"Alice", "alice@example.com", "owner", "moderator", "alice@example.com/phone", "alice@example.com/tablet"},
		[]string{"Bob", "bob@example.com", "none", "participant", "bob@example.com/desk"},
		sessions,
	)
	room := c.address
	ask := func(asker string, id string) *xmpp_stanza {
		t.Helper()
		var out conference_outbox
		request := conference_test_stanza(t, `<iq xmlns="jabber:client" type="get" id="`+id+`" from="`+asker+`" to="`+room+`/Bob"><query xmlns="jabber:iq:version"/></iq>`)
		c.iq_in(request, mustjid(asker), mustjid(room+"/Bob"), &out)
		if len(out.stanzas) != 1 {
			t.Fatalf("the request answered %+v", out.stanzas)
		}
		return out.stanzas[0].s
	}
	passed := func(s *xmpp_stanza) bool { return s.get("type") == "get" }

	first := ""
	for i := range conference_asking {
		s := ask("alice@example.com/phone", "a"+itoa(i))
		if !passed(s) {
			t.Fatalf("CONTROL: request %d passed on: %s", i, s.text(xmpp_ns_client))
		}
		if i == 0 {
			first = s.get("id")
		}
	}
	refused := ask("alice@example.com/phone", "over")
	if passed(refused) || !strings.Contains(refused.text(xmpp_ns_client), "resource-constraint") {
		t.Errorf("THE POINT: a session's request past those it may keep waiting: %s", refused.text(xmpp_ns_client))
	}
	if !passed(ask("alice@example.com/tablet", "t1")) {
		t.Error("another session refused for the first's requests")
	}

	var out conference_outbox
	answer := conference_test_stanza(t, `<iq xmlns="jabber:client" type="result" id="`+first+`" from="bob@example.com/desk" to="`+room+`/Alice"/>`)
	c.iq_in(answer, mustjid("bob@example.com/desk"), mustjid(room+"/Alice"), &out)
	if len(out.stanzas) != 1 {
		t.Fatalf("CONTROL: the answer went %+v", out.stanzas)
	}
	if !passed(ask("alice@example.com/phone", "again")) {
		t.Error("THE POINT: an answer did not give its request's place back")
	}

	// The room in all.
	for i := range conference_waiting/conference_asking - 1 {
		for j := range conference_asking {
			ask("carol@example.com/"+itoa(i), "c"+itoa(j))
		}
	}
	if s := ask("carol@example.com/"+itoa(conference_waiting/conference_asking), "last"); passed(s) {
		t.Errorf("THE POINT: a request past those the room may keep waiting passed on, with %d waiting", len(c.asked))
	}

	// The oldest, waited on too long, go.
	c.waiting.Front().Value.(*conference_ask).at = time.Now().Add(-2 * conference_answer)
	if s := ask("carol@example.com/"+itoa(conference_waiting/conference_asking), "late"); !passed(s) {
		t.Errorf("THE POINT: a request waited on too long kept its place: %s", s.text(xmpp_ns_client))
	}
	if len(c.asked) != c.waiting.Len() {
		t.Errorf("the room keeps %d requests and %d in order", len(c.asked), c.waiting.Len())
	}
}

// TestXMPPRoomDeclines: a decline is passed on to the one who invited the
// decliner through the room, its reason cut short; and, in a room for
// members, from a member to someone in the room or of it. From anyone else,
// or to anyone else, it goes nowhere.
func TestXMPPRoomDeclines(t *testing.T) {
	c := conference_test_room([]string{"Alice", "alice@example.com", "owner", "moderator", "alice@example.com/phone"})
	room := mustjid(c.address)
	decline := func(from string, to string, reason string) []conference_send {
		var out conference_outbox
		s := conference_test_stanza(t, `<message xmlns="jabber:client" from="`+from+`" to="`+c.address+`"><x xmlns="http://jabber.org/protocol/muc#user"><decline to="`+to+`"><reason>`+reason+`</reason></decline></x></message>`)
		c.message_in(s, mustjid(from), room, &out)
		return out.stanzas
	}
	if sent := decline("mallory@remote.test/x", "victim@elsewhere.test", "Spam"); len(sent) != 0 {
		t.Errorf("THE POINT: a decline from no one the room invited, to a stranger, went %+v", sent)
	}
	if sent := decline("mallory@remote.test/x", "alice@example.com", "Spam"); len(sent) != 0 {
		t.Errorf("THE POINT: a decline from no one the room invited went %+v", sent)
	}
	var out conference_outbox
	c.invite_send("alice@example.com", mustjid("carol@remote.test"), "", &out)
	long := strings.Repeat("a", conference_reason-1) + "写"
	sent := decline("carol@remote.test/laptop", "alice@example.com", long)
	if len(sent) != 1 || sent[0].to.String() != "alice@example.com" || !strings.Contains(sent[0].s.inner, `<decline from="carol@remote.test">`) {
		t.Fatalf("THE POINT: the decline of an invitation the room sent: %+v", sent)
	}
	if reason := regexp.MustCompile(`<reason>([^<]*)</reason>`).FindStringSubmatch(sent[0].s.inner)[1]; reason != strings.Repeat("a", conference_reason-1) {
		t.Errorf("THE POINT: the reason passed on is %d bytes, want it cut to %d on a character", len(reason), conference_reason-1)
	}
	if sent := decline("carol@remote.test/laptop", "victim@elsewhere.test", "Spam"); len(sent) != 0 {
		t.Errorf("THE POINT: the invited declining to someone other than their inviter went %+v", sent)
	}

	c.config.members = true
	c.affiliations["dave@remote.test"] = "member"
	if sent := decline("dave@remote.test/x", "alice@example.com", "No"); len(sent) != 1 {
		t.Errorf("THE POINT: a member's decline to someone in the room went %+v", sent)
	}
	if sent := decline("dave@remote.test/x", "victim@elsewhere.test", "No"); len(sent) != 0 {
		t.Errorf("THE POINT: a member's decline to a stranger went %+v", sent)
	}
	if sent := decline("mallory@remote.test/x", "alice@example.com", "No"); len(sent) != 0 {
		t.Errorf("THE POINT: a decline from someone not a member of a room for members went %+v", sent)
	}
}

// TestXMPPRoomRoles: a moderator puts out someone of no higher affiliation
// than theirs and takes voice from someone of lower; only an admin or owner
// makes or unmakes a moderator, or acts on someone of higher affiliation; no
// one acts on an admin or owner.
func TestXMPPRoomRoles(t *testing.T) {
	c := conference_test_room(
		[]string{"Owner", "owner@example.com", "owner", "moderator", "owner@example.com/a"},
		[]string{"Admin", "admin@example.com", "admin", "moderator", "admin@example.com/a"},
		[]string{"Plain", "plain@example.com", "none", "moderator", "plain@example.com/a"},
		[]string{"Member", "member@example.com", "member", "moderator", "member@example.com/a"},
		[]string{"Peer", "peer@example.com", "member", "moderator", "peer@example.com/a"},
		[]string{"Fellow", "fellow@example.com", "member", "participant", "fellow@example.com/a"},
		[]string{"Guest", "guest@example.com", "none", "participant", "guest@example.com/a"},
	)
	for _, test := range []struct {
		actor   string
		target  string
		role    string
		allowed bool
	}{
		{"Plain", "Fellow", "none", false},
		{"Plain", "Fellow", "visitor", false},
		{"Plain", "Member", "none", false},
		{"Plain", "Guest", "none", true},
		{"Plain", "Guest", "visitor", false},
		{"Member", "Guest", "visitor", true},
		{"Member", "Peer", "none", true},
		{"Member", "Peer", "participant", false},
		{"Member", "Fellow", "moderator", false},
		{"Admin", "Member", "none", true},
		{"Admin", "Member", "participant", true},
		{"Admin", "Fellow", "moderator", true},
		{"Admin", "Owner", "none", false},
		{"Owner", "Admin", "visitor", false},
	} {
		actor, target := c.occupants[test.actor], c.occupants[test.target]
		saved := target.role
		var out conference_outbox
		s := conference_test_stanza(t, `<iq xmlns="jabber:client" type="set" id="r1"><query xmlns="http://jabber.org/protocol/muc#admin"><item nick="`+test.target+`" role="`+test.role+`"/></query></iq>`)
		from := mustjid(actor.latest)
		reply := c.admin_iq(s, from, actor, "set", &out)
		if allowed := reply.get("type") == "result"; allowed != test.allowed {
			t.Errorf("THE POINT: %s (%s) giving %s (%s) the role %s: allowed %v, want %v", test.actor, c.affiliation(actor.bare), test.target, c.affiliation(target.bare), test.role, allowed, test.allowed)
		}
		target.role = saved
		c.occupants[test.target] = target
	}
}

// TestXMPPRoomLogPruned: a relayed room's Mochi members' messages are kept
// to the most the room keeps, as its XMPP people's are.
func TestXMPPRoomLogPruned(t *testing.T) {
	env := create_xmpp_server_env(t)
	saved := conference_kept
	conference_kept = 3
	t.Cleanup(func() { conference_kept = saved })
	made, err := relay_create(env.alice, "chat-1", "Friends", []string{"bob@example.com"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	room := strings.TrimPrefix(made["room"].(string), "xmpp:")
	for i := range 5 {
		if _, err := relay_send(env.alice, made["room"].(string), env.alice.Identity.ID, map[string]any{"content": "Message " + strconv.Itoa(i)}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if n := networks_database().integer("select count(*) from chatlog where room=?", room); n != 3 {
		t.Errorf("THE POINT: the room keeps %d of its Mochi members' messages, want the 3 it keeps", n)
	}
}

// TestXMPPRoomPanicLeavesRoomFree: a stanza whose handling panics under a
// room's lock, as a failed database's must() raises on a client's guarded
// stream, leaves the room free: another occupant's ping to it is answered,
// and their stream goes on. A relayed room's send that panics, as an app's
// call recovers it, leaves its room free too.
func TestXMPPRoomPanicLeavesRoomFree(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	bob := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	room := "lounge@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `from="`+room+`/Alice"`, `code="110"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1", "muc#roomconfig_publicroom", "1")
	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	bob.expect(t, "bob joined", `from="`+room+`/Bob"`, `code="110"`)
	made, err := relay_create(env.alice, "chat-1", "Friends", []string{"bob@example.com"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	relayed := conference_of(strings.TrimPrefix(made["room"].(string), "xmpp:"))

	// A room left held is let go as the test ends, so the teardown, which
	// leaves the rooms, is not held behind it.
	var wedged []*conference
	t.Cleanup(func() {
		for _, c := range wedged {
			c.lock.Unlock()
		}
	})
	free := func(what string, c *conference) bool {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if c.lock.TryLock() {
				c.lock.Unlock()
				return true
			}
		}
		wedged = append(wedged, c)
		t.Errorf("THE POINT: %s held after a panic under its lock", what)
		return false
	}
	lounge := conference_of(room)
	if !free("CONTROL: the room", lounge) || !free("CONTROL: the relayed room", relayed) {
		t.FailNow()
	}

	// A write that fails under the room's lock, as on a full disk: must()
	// panics. The table is laid again as the test ends.
	networks_database().exec("drop table chatlog")
	t.Cleanup(func() { xmpp_tables(networks_database()) })
	clients := xmpp_resources_of("alice@example.com")
	if len(clients) != 1 {
		t.Fatalf("CONTROL: alice has %d clients, want 1", len(clients))
	}
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>Hello</body></message>`)
	select {
	case <-clients[0].done:
	case <-time.After(3 * time.Second):
		t.Fatal("CONTROL: alice's client not ended by the panic")
	}
	if free("the room", lounge) {
		bob.send(`<iq xmlns="jabber:client" type="get" id="s1" to="` + room + `/Bob"><ping xmlns="urn:xmpp:ping"/></iq>`)
		bob.expect(t, "THE POINT: bob's ping to the room answered", `id="s1"`, `type="result"`)
		bob.send(`<iq xmlns="jabber:client" type="get" id="s2" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
		bob.expect(t, "THE POINT: bob's ping to the server answered", `id="s2"`, `type="result"`)
	}

	panicked := false
	guard("relay send", func() { panicked = true }, func() {
		relay_send(env.alice, made["room"].(string), env.alice.Identity.ID, map[string]any{"content": "Hello"}, "")
	})
	if !panicked {
		t.Error("CONTROL: the relayed room's send did not panic")
	}
	free("the relayed room", relayed)
}

// TestXMPPRoomOpenedWhole: a room an account here makes by joining it, or
// one made for a conversation, is held from before it is among the rooms
// anyone finds until it is kept with its owner; one found meanwhile is
// waited for, and found with its owner.
func TestXMPPRoomOpenedWhole(t *testing.T) {
	create_xmpp_server_env(t)
	saved := conference_entered
	t.Cleanup(func() { conference_entered = saved })
	held := map[string]bool{}
	conference_entered = func(c *conference) {
		if c.lock.TryLock() {
			c.lock.Unlock()
			return
		}
		held[c.address] = true
	}
	by := mustjid("alice@example.com/phone")
	conference_open("joined@rooms.example.com", by)
	conference_make("made@rooms.example.com", "Made", by)
	for _, address := range []string{"joined@rooms.example.com", "made@rooms.example.com"} {
		if !held[address] {
			t.Errorf("THE POINT: %s was among the rooms before it was set up, with nothing holding it", address)
		}
	}

	conference_entered = saved
	for i := range 20 {
		address := "found" + strconv.Itoa(i) + "@rooms.example.com"
		seen := make(chan string, 1)
		go func() {
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
				if c := conference_of(address); c != nil {
					c.lock.Lock()
					seen <- c.affiliation("alice@example.com")
					c.lock.Unlock()
					return
				}
			}
			seen <- "never found"
		}()
		if conference_open(address, by) == nil {
			t.Fatal("the room was not made")
		}
		if affiliation := <-seen; affiliation != "owner" {
			t.Fatalf("THE POINT: the room was found with its maker's affiliation %q, before it was set up", affiliation)
		}
	}
}

// TestXMPPRoomDelayStripped: a time an occupant claims for their message is
// taken out, from what the room sends and what it keeps; the room's history
// carries its own.
func TestXMPPRoomDelayStripped(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	bob := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	room := "stamped@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>From the future</body><delay xmlns="urn:xmpp:delay" stamp="2099-01-01T00:00:00Z"/><x xmlns="jabber:x:delay" stamp="20990101T00:00:00"/></message>`)
	echo := alice.expect(t, "the room's copy", "From the future")
	if strings.Contains(echo, `stamp="2099`) {
		t.Errorf("THE POINT: the room passed on the time the sender claimed: %s", echo)
	}
	row, _ := networks_database().row("select stanza from chatlog where room=?", room)
	if strings.Contains(row_string(row, "stanza"), `stamp="2099`) {
		t.Errorf("THE POINT: the room kept the time the sender claimed: %s", row_string(row, "stanza"))
	}
	bob.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	history := bob.expect(t, "the history", "From the future", "urn:xmpp:delay")
	if strings.Contains(history, `stamp="2099`) || !strings.Contains(history, `from="`+room+`"`) {
		t.Errorf("THE POINT: the history carries a time other than the room's: %s", history)
	}
}

// TestXMPPRoomTextCutWhole: a room's subject, name and description, a
// relayed room's name, and a contact's name are cut to their bounds on a
// character, never through one.
func TestXMPPRoomTextCutWhole(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	whole := func(what string, text string, maximum int) {
		t.Helper()
		if len(text) > maximum || !utf8.ValidString(text) || strings.ContainsRune(text, utf8.RuneError) {
			t.Errorf("THE POINT: %s cut to %d bytes, through a character: %q", what, len(text), text[max(len(text)-6, 0):])
		}
	}
	over := func(maximum int) string { return strings.Repeat("a", maximum-2) + "写" }
	room := "cut@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_roomname", over(200), "muc#roomconfig_roomdesc", over(1000))
	alice.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="s1"><subject>` + over(1000) + `</subject></message>`)
	alice.expect(t, "the subject", "<subject>aaa")
	c := conference_of(room)
	c.lock.Lock()
	name, description, subject := c.config.name, c.config.description, c.config.subject
	c.lock.Unlock()
	whole("the room's name", name, 200)
	whole("the room's description", description, 1000)
	whole("the room's subject", subject, 1000)

	made, err := relay_create(env.alice, "chat-1", "Friends", []string{"bob@example.com"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := relay_rename(env.alice, made["room"].(string), over(200)); err != nil {
		t.Fatal(err)
	}
	relayed := conference_of(strings.TrimPrefix(made["room"].(string), "xmpp:"))
	relayed.lock.Lock()
	whole("the relayed room's name", relayed.config.name, 200)
	relayed.lock.Unlock()

	a := xmpp_account_of(mustjid("alice@example.com"))
	alice.send(`<iq xmlns="jabber:client" type="set" id="r1"><query xmlns="jabber:iq:roster"><item jid="carol@remote.test" name="` + over(200) + `"/></query></iq>`)
	alice.expect(t, "the contact kept", `id="r1"`, `type="result"`)
	whole("a contact's name from a client", xmpp_rows(a)["carol@remote.test"].name, 200)
	app := create_external_app("people1")
	permission_grant(env.alice, app.id, "roster/write")
	if _, err := api_account_roster_add(create_test_thread(env.alice, app), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("x1"), sl.String("xmpp:dave@remote.test"), sl.String(over(200))}, nil); err != nil {
		t.Fatal(err)
	}
	whole("a contact's name from people", xmpp_rows(a)["dave@remote.test"].name, 200)
}

// TestXMPPRoomOwnershipPanicLeavesNoRow: a room whose save succeeded and
// whose ownership then panicked leaves neither its place among the rooms
// nor its row, so the next join to the address makes it afresh rather than
// meeting a locked room with no owner.
func TestXMPPRoomOwnershipPanicLeavesNoRow(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	room := "lounge@rooms.example.com"
	networks_database().exec("drop table affiliations")
	t.Cleanup(func() { xmpp_tables(networks_database()) })
	panicked := false
	guard("open", func() { panicked = true }, func() { conference_open(room, mustjid("alice@example.com/phone")) })
	if !panicked {
		t.Fatal("CONTROL: making the room did not panic")
	}
	xmpp_tables(networks_database())
	if made := conference_made(room); made != 0 {
		t.Errorf("THE POINT: the room whose ownership failed left its row, made %d", made)
	}
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	reply := alice.expect(t, "an answer to the join", `from="`+room+`/Alice"`)
	if strings.Contains(reply, `type="error"`) {
		t.Errorf("THE POINT: the join after the ownership panic is refused: %s", reply)
	}
}
