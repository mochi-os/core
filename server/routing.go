// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP routing
//
// What a hosted account's clients send goes to its address, here or over a
// server link, and what comes for the account goes to its clients and to the
// app of the user's chat service, by linked/receive, as the conversation events
// a linked account's session hands it (conversations.go): one conversation with a person shows
// the same in an XMPP client and in Mochi's own. A message that finds no
// client available waits for the next to come online.
//
// Chat's acceptance rule applies to whoever writes to the account: someone
// not on its roster is asked of the chat service's app by linked/accept, and a
// message the rule does not take is passed over unseen. The user's block list
// is the account's (XEP-0191), people by their address and domains; what a
// blocked sender sends is refused, and nothing goes to them.
//
// The account's presence is each client's as it says, and, while the user is
// in Mochi and shares their presence, that of Mochi's own sessions under the
// resource "mochi". Contacts' presence goes to the clients and to the apps.
// The server answers for the account its vCard - the user's name and avatar -
// service discovery and pings.

package main

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mellium.im/xmpp/jid"
)

// xmpp_mochi_resource is the resource Mochi's own sessions show the
// account's presence under.
const xmpp_mochi_resource = "mochi"

// xmpp_notices_name is the name the server's notices come from on each of its
// XMPP domains (notices.go). No account can take it.
const xmpp_notices_name = "notices"

// The most messages kept for an account's clients while none is online.
const xmpp_offline_maximum = 500

// What the server offers, as service discovery tells.
var xmpp_server_features = []string{
	"http://jabber.org/protocol/disco#info",
	"http://jabber.org/protocol/disco#items",
	"msgoffline",
	"urn:xmpp:blocking",
	"urn:xmpp:reporting:1",
	"urn:xmpp:carbons:2",
	"urn:xmpp:http:upload:0",
	"urn:xmpp:ping",
	"vcard-temp",
}

const (
	xmpp_ns_roster   = "jabber:iq:roster"
	xmpp_ns_blocking = "urn:xmpp:blocking"
	xmpp_ns_vcard    = "vcard-temp"
	xmpp_ns_info     = "http://jabber.org/protocol/disco#info"
	xmpp_ns_items    = "http://jabber.org/protocol/disco#items"
	xmpp_ns_ping     = "urn:xmpp:ping"
)

// An xmpp_account is a hosted XMPP account: its user, its id and its address.
type xmpp_account struct {
	user    *User
	id      string
	address jid.JID
}

// xmpp_account_of is the hosted account at an address, or nil.
func xmpp_account_of(address jid.JID) *xmpp_account {
	if address.Localpart() == "" {
		return nil
	}
	user, row := account_by_address("xmpp", address.Bare().String())
	if user == nil || user_quiet(user) {
		return nil
	}
	return &xmpp_account{user: user, id: row_string(row, "id"), address: address.Bare()}
}

// xmpp_hosted_of is an account row's hosted XMPP account at the address its
// handle makes (hosted_address), or nil, as for one on no handle its user
// holds.
func xmpp_hosted_of(user *User, row map[string]any) *xmpp_account {
	if row == nil || !account_hosted_flag(row) || row["type"] != "xmpp" {
		return nil
	}
	address, err := jid.Parse(hosted_address(user, row))
	if err != nil || address.Localpart() == "" {
		return nil
	}
	return &xmpp_account{user: user, id: row_string(row, "id"), address: address.Bare()}
}

// mochi is the address of Mochi's own sessions on the account.
func (a *xmpp_account) mochi() jid.JID {
	full, _ := a.address.WithResource(xmpp_mochi_resource)
	return full
}

// === Routing ===

// xmpp_route sends a stanza from an address to another: to an account here,
// or over the link to the other server.
func xmpp_route(s *xmpp_stanza, from jid.JID, to jid.JID) {
	(*xmpp_fanout)(nil).route(s, from, to)
}

// xmpp_account_find is how a delivery finds the account an address names; a
// variable so tests can count the lookups.
var xmpp_account_find = xmpp_account_of

// An xmpp_fanout is stanzas sent together - what a room sends for one message
// or one join, a copy for each occupant's session - delivered with each
// recipient's account found once and each block decided once per recipient
// and sender: a joiner is sent every occupant's presence, and an account in
// a room with several sessions a copy for each. It holds nothing past its
// fan-out, so an account removed or a block added is seen by the next. A nil
// fan-out looks everything up for each stanza.
type xmpp_fanout struct {
	accounts map[string]*xmpp_account
	blocks   map[string]bool
}

func xmpp_fanout_open() *xmpp_fanout {
	return &xmpp_fanout{accounts: map[string]*xmpp_account{}, blocks: map[string]bool{}}
}

// route is xmpp_route within the fan-out.
func (b *xmpp_fanout) route(s *xmpp_stanza, from jid.JID, to jid.JID) {
	s.set("from", from.String())
	s.set("to", to.String())
	if xmpp_local(to.Domainpart()) {
		b.deliver(s, from, to)
		return
	}
	xmpp_send_remote(s, from, to)
}

// account is the account an address here names, or nil.
func (b *xmpp_fanout) account(to jid.JID) *xmpp_account {
	if b == nil {
		return xmpp_account_find(to)
	}
	key := strings.ToLower(to.Bare().String())
	if a, found := b.accounts[key]; found {
		return a
	}
	a := xmpp_account_find(to)
	b.accounts[key] = a
	return a
}

// blocked is xmpp_blocked, which turns on the sender's bare address alone.
func (b *xmpp_fanout) blocked(a *xmpp_account, from jid.JID) bool {
	if b == nil {
		return xmpp_blocked(a.user, from)
	}
	key := strings.ToLower(a.address.String()) + "\x00" + strings.ToLower(from.Bare().String())
	if blocked, found := b.blocks[key]; found {
		return blocked
	}
	blocked := xmpp_blocked(a.user, from)
	b.blocks[key] = blocked
	return blocked
}

// xmpp_answer routes the answer to a stanza back to where it came from.
func xmpp_answer(s *xmpp_stanza, reply *xmpp_stanza) {
	if reply == nil {
		return
	}
	from, err := jid.Parse(s.get("to"))
	to, err2 := jid.Parse(s.get("from"))
	if err != nil || err2 != nil {
		return
	}
	xmpp_route(reply, from, to)
}

// xmpp_result is an IQ's answer carrying content.
func xmpp_result(s *xmpp_stanza, inner string) *xmpp_stanza {
	return xmpp_make("iq", inner, "id", s.get("id"), "type", "result")
}

// xmpp_from_server takes a stanza another server sent over a link, from and
// to the addresses the link was checked for, written once and in normal form.
// One larger than a client may send is not taken for anyone here. A domain
// this server still sends from takes the answers to what it sent.
func xmpp_from_server(s *xmpp_stanza, from jid.JID, to jid.JID) {
	s.space = xmpp_ns_client
	if !xmpp_sending(to.Domainpart()) {
		return
	}
	s.set("from", from.String())
	s.set("to", to.String())
	if to.Localpart() != "" && len(s.text(xmpp_ns_client)) > xmpp_stanza_client {
		xmpp_answer(s, xmpp_failure(s, "policy-violation", "modify", ""))
		return
	}
	xmpp_delay_strip(s, to)
	xmpp_deliver(s, from, to)
}

// xmpp_delay_strip takes out of a message the times it claims its recipient,
// or a domain of this server's, stamped it with (XEP-0203, and XEP-0091
// before it): the sender wrote them, and the time is otherwise taken as
// theirs to give, placing the message at any time past they choose. Only the
// recipient's server stamps a message for them, and this one does so itself.
func xmpp_delay_strip(s *xmpp_stanza, to jid.JID) {
	if s.name != "message" {
		return
	}
	s.strip(func(c *xmpp_child) bool {
		if !(c.space == xmpp_ns_delay && c.name == "delay") && !(c.space == "jabber:x:delay" && c.name == "x") {
			return false
		}
		by, err := jid.Parse(c.attribute("from"))
		if err != nil {
			return false
		}
		return by.Bare().Equal(to.Bare()) || (by.Localpart() == "" && by.Resourcepart() == "" && xmpp_local(by.Domainpart()))
	})
}

// xmpp_deliver takes a stanza for an address here: the room service's, the
// server's, the notices address, or an account's, which its user's block list
// guards.
func xmpp_deliver(s *xmpp_stanza, from jid.JID, to jid.JID) {
	(*xmpp_fanout)(nil).deliver(s, from, to)
}

// deliver is xmpp_deliver within the fan-out.
func (b *xmpp_fanout) deliver(s *xmpp_stanza, from jid.JID, to jid.JID) {
	if xmpp_room_base(to.Domainpart()) != "" {
		xmpp_conference_deliver(s, from, to)
		return
	}
	if to.Localpart() == "" {
		if s.name == "iq" {
			if kind := s.get("type"); kind == "result" || kind == "error" {
				// An answer to the server's own request, such as the ping that
				// confirms a change to a subscription (xmpp_confirmed).
				xmpp_answered(s)
				return
			}
			xmpp_answer(s, xmpp_iq_server(s))
		}
		return
	}
	if strings.EqualFold(to.Localpart(), xmpp_notices_name) {
		if s.name == "iq" {
			xmpp_answer(s, xmpp_iq_notices(s))
		} else if s.name == "message" {
			xmpp_answer(s, xmpp_failure(s, "service-unavailable", "cancel", ""))
		}
		return
	}
	a := b.account(to)
	if a == nil {
		if s.name != "presence" {
			xmpp_answer(s, xmpp_failure(s, "service-unavailable", "cancel", ""))
		}
		return
	}
	own := from.Bare().Equal(a.address)
	if !own && b.blocked(a, from) {
		if s.name != "presence" {
			xmpp_answer(s, xmpp_failure(s, "service-unavailable", "cancel", ""))
		}
		return
	}
	switch s.name {
	case "message":
		xmpp_message_in(a, s, from, to, own)
	case "presence":
		xmpp_presence_in(a, s, from, to, own)
	case "iq":
		xmpp_iq_in(a, s, from, to)
	}
}

// xmpp_from_client routes what a client sends, from its own address: its
// presence, its messages, and its requests, answered by the server where
// they are the account's own.
func xmpp_from_client(r *xmpp_resource, s *xmpp_stanza) {
	// Each stanza is taken under the resource's hold, so that a user's
	// closing tells the contacts the client is gone after any presence it
	// sent before (xmpp_quiet).
	r.taking.Lock()
	defer r.taking.Unlock()
	s = s.copy()
	s.set("from", r.full.String())
	a := &xmpp_account{user: r.user, id: r.account, address: r.address}
	to := r.address
	given := s.get("to") != ""
	if given {
		parsed, err := jid.Parse(s.get("to"))
		if err != nil {
			if reply := xmpp_failure(s, "jid-malformed", "modify", ""); reply != nil {
				reply.set("to", r.full.String())
				r.send(reply.text(xmpp_ns_client))
			}
			return
		}
		to = parsed
	}
	// A user closing their account or being restored, of whom nothing is
	// published (user_quiet), keeps what their clients read and sends no one
	// anything, as with their Matrix clients (clients_closing_allowed); a
	// suspended user's clients are ended (user_suspend). The user is read
	// afresh for each stanza: the stream's copy is as it was when the client
	// bound.
	if user_quiet_now(r.user.UID) {
		xmpp_client_quiet(a, r, s, to, given)
		return
	}
	switch s.name {
	case "message":
		xmpp_delay_strip(s, to)
		xmpp_client_message(a, r, s, to)
	case "presence":
		xmpp_client_presence(a, r, s, to, given)
	case "iq":
		xmpp_client_iq(a, r, s, to)
	}
}

// xmpp_client_quiet takes what the client of a quiet user sends. A request of
// its own account that reads, or changes only what the account keeps for
// itself (xmpp_quiet_own), is answered, as is one to the server: answered
// here, as an answer routed to a quiet user's account finds no one
// (xmpp_account_of), which also refuses them an upload slot. Its presence
// goes to no one, unremarked, as presence is never answered, its own kept
// for the quiet's lifting to show (xmpp_withhold); and so do its answers to
// anyone but the server. A message, and any other request, is refused.
func xmpp_client_quiet(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza, to jid.JID, given bool) {
	if s.name == "presence" {
		xmpp_withhold(r, s, to, given)
		return
	}
	if s.name == "iq" {
		kind := s.get("type")
		own := to.Bare().Equal(a.address) && to.Resourcepart() == ""
		server := to.Localpart() == "" && xmpp_served(to.Domainpart())
		switch {
		case kind != "get" && kind != "set":
			if own || server {
				xmpp_client_iq(a, r, s, to)
			}
			return
		case own && xmpp_quiet_own(s):
			xmpp_client_iq(a, r, s, to)
			return
		case server:
			if reply := xmpp_iq_server(s); reply != nil {
				reply.set("from", to.String())
				reply.set("to", r.full.String())
				r.send(reply.text(xmpp_ns_client))
			}
			return
		}
	}
	s.set("to", to.String())
	if reply := xmpp_failure(s, "forbidden", "auth", ""); reply != nil {
		r.send(reply.text(xmpp_ns_client))
	}
}

// xmpp_quiet_own reports whether a quiet user's client may make a request of
// its own account: any that reads; and of those that change something, a
// session's start, copies of its messages, a query of its archive, push,
// its block list and its contacts' names, which stay with the account.
// Publishing (PEP) tells the contacts, and bookmarks join and leave rooms
// by it; and removing a contact tells them the subscriptions have ended.
func xmpp_quiet_own(s *xmpp_stanza) bool {
	if s.get("type") != "set" {
		return true
	}
	space, name := s.child()
	switch space {
	case xmpp_ns_session, xmpp_ns_carbons, xmpp_ns_archive, xmpp_ns_push, xmpp_ns_blocking:
		return true
	case xmpp_ns_roster:
		var request struct {
			Items []struct {
				Subscription string `xml:"subscription,attr"`
			} `xml:"query>item"`
		}
		if name != "query" || s.decode(&request) != nil {
			return false
		}
		for _, item := range request.Items {
			if item.Subscription == "remove" {
				return false
			}
		}
		return true
	}
	return false
}

// === Messages ===

// xmpp_client_message sends a client's message, copies it to the account's
// other clients that take copies, and hands a message of a conversation to
// the apps as the account's own, with the id the account's archive gives it.
// What a client says in a room it is in, or privately to someone there, is
// the client's: Mochi's own sessions hear the room for themselves.
func xmpp_client_message(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza, to jid.JID) {
	self := to.Bare().Equal(a.address)
	if !self && xmpp_blocked(a.user, to) {
		s.set("to", to.String())
		if reply := xmpp_failure(s, "not-acceptable", "cancel", `<blocked xmlns="urn:xmpp:blocking:errors"/>`); reply != nil {
			reply.set("from", to.String())
			r.send(reply.text(xmpp_ns_client))
		}
		return
	}
	kind := s.get("type")
	var m xmpp_message
	decoded := s.decode(&m) == nil
	room := kind == "groupchat" || r.joined(to.Bare())
	archive := ""
	if decoded && !self && !room && to.Localpart() != "" && xmpp_archivable(kind, &m) {
		archive = uid()
	}
	if !self {
		xmpp_wrote(a, to)
	}
	xmpp_route(s, r.full, to)
	if !self && xmpp_carbon_eligible(s) {
		sent := s.copy()
		if archive != "" {
			xmpp_stanza_id(sent, a.address.String(), archive)
		}
		xmpp_carbons(a, sent, "sent", r)
	}
	if self || room || to.Localpart() == "" || !decoded || (kind != "" && kind != "chat" && kind != "normal") {
		return
	}
	xmpp_accepted_forget(a, to.Bare())
	conversation := "xmpp:" + to.Bare().String()
	// What one of the account's clients encrypted is encrypted to its
	// device here too.
	omemo_read(a.user, a.id, &m, a.address, "", archive)
	events := xmpp_events(&m, nil, r.full, conversation, "xmpp:"+a.address.String(), "", archive, true)
	xmpp_payload_add(events, s)
	xmpp_tell(a, events)
}

// xmpp_in_room reports whether one of the account's clients is in a room.
func xmpp_in_room(a *xmpp_account, room jid.JID) bool {
	for _, r := range xmpp_resources_of(a.address.String()) {
		if r.joined(room) {
			return true
		}
	}
	return false
}

// joined reports whether the client is in a room: it asked to join it, and
// the room took it in.
func (r *xmpp_resource) joined(room jid.JID) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	_, in := r.rooms[room.Bare().String()]
	return in
}

// entering reports whether the client has asked to join a room and waits for
// the room's word on it.
func (r *xmpp_resource) entering(room jid.JID) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	_, joining := r.joining[room.Bare().String()]
	return joining
}

// xmpp_room_codes are the status codes a room's presence carries (XEP-0045):
// 110 for the occupant it is sent to, 303 for a nick that changes.
func xmpp_room_codes(s *xmpp_stanza) map[string]bool {
	var p struct {
		X *struct {
			Status []struct {
				Code string `xml:"code,attr"`
			} `xml:"status"`
		} `xml:"http://jabber.org/protocol/muc#user x"`
	}
	codes := map[string]bool{}
	if s.decode(&p) == nil && p.X != nil {
		for _, status := range p.X.Status {
			codes[status.Code] = true
		}
	}
	return codes
}

// rooms_heard keeps what a room the client asked to join says of it: the
// client is in the room once the room tells it its own presence, under the
// nick that presence is from, and out of it once the room tells it it is gone
// - but for a change of nick - or refuses it before it was in.
func (r *xmpp_resource) rooms_heard(s *xmpp_stanza, from jid.JID) {
	room := from.Bare().String()
	kind := s.get("type")
	r.lock.Lock()
	_, joining := r.joining[room]
	_, in := r.rooms[room]
	r.lock.Unlock()
	if !joining && !in {
		return
	}
	codes := xmpp_room_codes(s)
	r.lock.Lock()
	defer r.lock.Unlock()
	switch {
	case kind == "error":
		delete(r.joining, room)
	case kind == "" && codes["110"]:
		seat, joining := r.joining[room]
		delete(r.joining, room)
		_, in := r.rooms[room]
		if !joining {
			seat = r.rooms[room]
		}
		seat.nick = from.Resourcepart()
		if in || len(r.rooms) < xmpp_directed_maximum {
			r.rooms[room] = seat
		}
	case kind == "unavailable" && codes["110"] && !codes["303"]:
		delete(r.joining, room)
		delete(r.rooms, room)
	}
}

// xmpp_payload_add gives a message event the encrypted content its stanza
// carries, which chat keeps for the archive.
func xmpp_payload_add(events []map[string]any, s *xmpp_stanza) {
	if len(events) == 0 || events[len(events)-1]["kind"] != "message" || events[len(events)-1]["encrypted"] != true {
		return
	}
	if payload := xmpp_payload(s); payload != "" {
		events[len(events)-1]["payload"] = payload
	}
}

// xmpp_message_in takes a message for an account: to the client a full
// address names, else to every client available, copied to those that take
// copies, and to the apps, unless the acceptance rule passes it over. A
// message of a conversation is given its id in the account's archive; one
// no client takes waits for the next, and where no client has a connection
// their push services are told. What a room sends is for the client in it,
// or for Mochi's own sessions. An id the message claims the account's archive
// gave it, which only the archive may, is taken out of every message.
func xmpp_message_in(a *xmpp_account, s *xmpp_stanza, from jid.JID, to jid.JID, own bool) {
	kind := s.get("type")
	s = s.copy()
	xmpp_stanza_id_strip(s, a.address.String())
	if to.Resourcepart() == xmpp_mochi_resource && (xmpp_joining_of(a, from.Bare().String()) != nil || xmpp_joined_of(a, from.Bare().String()) != nil) {
		xmpp_room_in(a, s, from)
		return
	}
	if kind == "groupchat" {
		// A room's message is for a client in the room, or joining it: a
		// room sends what it decides on each stanza once it has decided, so
		// a message it decided after taking the client in can come before
		// its word on the join, which puts the client in the room. One for
		// a client not online is dropped (RFC 6121).
		if r := xmpp_resource_get(a.address.String(), to.Resourcepart()); r != nil && to.Resourcepart() != "" && (r.joined(from.Bare()) || r.entering(from.Bare())) {
			r.send(s.text(xmpp_ns_client))
		}
		return
	}
	// What a room one of the account's clients is in sends that client - a
	// private message from someone there, the room's archive - is the
	// client's, as is the answer of an archive the client is querying.
	if to.Resourcepart() != "" && (xmpp_in_room(a, from.Bare()) || xmpp_archive_answer_for(a, s, from, to)) {
		xmpp_message_deliver(a, to, s, true)
		return
	}
	var m xmpp_message
	decoded := s.decode(&m) == nil
	// Someone's OMEMO device list as their server tells of it changing, an
	// account's own or one it reads.
	if decoded && m.Event != nil && len(m.Event.Items.Item) > 0 {
		if d, err := omemo_device_of(a.user, a.id); err == nil {
			d.heard(context.Background(), from, m.Event.Items.Node, m.Event.Items.Item[0].Inner)
		}
	}
	// A room's invitation is the inviter's, whom the acceptance rule asks of,
	// where the room is on the inviter's domain or one under it, whose server
	// speaks for the inviter. One through a room elsewhere is the room's own.
	sender := from.Bare()
	mediated := decoded && m.Invitation != nil && m.Invitation.Invite != nil
	confirmed := false
	if mediated {
		if inviter, err := jid.Parse(m.Invitation.Invite.From); err == nil && xmpp_domain_under(from.Domainpart(), inviter.Domainpart()) {
			sender, confirmed = inviter.Bare(), true
		}
	}
	// An error is taken from an address the account wrote to; any other
	// message, and an error from anyone else, as the rule takes its sender.
	if !own && (kind != "error" || !xmpp_answering(a, from)) && !xmpp_accepted(a, sender) {
		debug("XMPP message from %s to %s passed over: the acceptance rule does not take it", sender, a.address)
		return
	}
	archive := ""
	if decoded && !own && xmpp_archivable(kind, &m) {
		archive = uid()
		s = s.copy()
		xmpp_stanza_id(s, a.address.String(), archive)
	}
	delivered := xmpp_message_deliver(a, to, s, kind == "error" || kind == "headline")
	if own || kind == "error" || kind == "headline" || !decoded {
		return
	}
	if !delivered && (strings.TrimSpace(m.Body) != "" || m.encrypted() || m.invitation()) {
		xmpp_offline_keep(a, s)
	}
	if archive != "" && !xmpp_live(a) {
		xmpp_push_wake(a)
	}
	conversation := "xmpp:" + from.Bare().String()
	name := from.Localpart()
	if nick := strings.TrimSpace(m.Nick); nick != "" && len(nick) <= 200 {
		name = nick
	}
	omemo_read(a.user, a.id, &m, from.Bare(), "", archive)
	// This server is the account's, and stamped nothing on a message it
	// takes now: a time the message carries is its sender's word.
	events := xmpp_events(&m, nil, from, conversation, conversation, name, archive, false)
	// An invitation through a room elsewhere is from the room, which is all
	// that can be told of who sent it.
	if mediated && !confirmed {
		for _, event := range events {
			if event["kind"] == "invite" {
				event["from"] = "xmpp:" + from.Bare().String()
			}
		}
	}
	if len(events) > 0 && events[len(events)-1]["kind"] == "message" && m.Markable != nil {
		xmpp_markable_set(a, conversation, events[len(events)-1]["id"].(string))
	}
	xmpp_payload_add(events, s)
	xmpp_tell(a, events)
}

// xmpp_message_deliver hands a message to an account's clients: the one a
// full address names where it is bound, else each available with a priority
// not below zero, and a copy to each other client that takes copies where it
// is one of a conversation. A message only for the resource named goes
// nowhere where it is not bound. It answers whether any client took it.
func xmpp_message_deliver(a *xmpp_account, to jid.JID, s *xmpp_stanza, only bool) bool {
	text := s.text(xmpp_ns_client)
	var took []*xmpp_resource
	if resource := to.Resourcepart(); resource != "" {
		if r := xmpp_resource_get(a.address.String(), resource); r != nil {
			r.send(text)
			took = append(took, r)
		} else if only {
			return false
		}
	}
	if len(took) == 0 {
		for _, r := range xmpp_resources_of(a.address.String()) {
			r.lock.Lock()
			ok := r.available && r.priority >= 0
			r.lock.Unlock()
			if ok {
				r.send(text)
				took = append(took, r)
			}
		}
	}
	if xmpp_carbon_eligible(s) {
		xmpp_carbons(a, s, "received", took...)
	}
	return len(took) > 0
}

// xmpp_resources_deliver hands a stanza to an account's clients: the one a
// full address names where it is bound, else each available with a priority
// not below zero. A stanza only for the resource named goes nowhere where it
// is not bound. It answers whether any client took it.
func xmpp_resources_deliver(a *xmpp_account, to jid.JID, text string, only bool) bool {
	if resource := to.Resourcepart(); resource != "" {
		if r := xmpp_resource_get(a.address.String(), resource); r != nil {
			r.send(text)
			return true
		}
		if only {
			return false
		}
	}
	delivered := false
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		ok := r.available && r.priority >= 0
		r.lock.Unlock()
		if ok {
			r.send(text)
			delivered = true
		}
	}
	return delivered
}

// === Carbons ===

const xmpp_ns_carbons = "urn:xmpp:carbons:2"

// xmpp_carbon_eligible reports whether a message is copied to the account's
// other clients (XEP-0280): a chat message, or a normal one with a body, that
// is not marked private, a copy already, or a room's to one of its occupants.
func xmpp_carbon_eligible(s *xmpp_stanza) bool {
	kind := s.get("type")
	body := false
	for _, c := range s.children() {
		switch {
		case c.space == xmpp_ns_carbons:
			return false
		case c.space == "urn:xmpp:hints" && c.name == "no-copy":
			return false
		case c.space == "http://jabber.org/protocol/muc#user":
			return false
		case c.space == xmpp_ns_client && c.name == "body":
			body = true
		}
	}
	return kind == "chat" || ((kind == "" || kind == "normal") && body)
}

// xmpp_carbons copies a message to the account's clients that take copies,
// but for those given: as received where it came to the account, as sent
// where it went from it.
func xmpp_carbons(a *xmpp_account, s *xmpp_stanza, direction string, except ...*xmpp_resource) {
	text := s.text(xmpp_ns_client)
	for _, r := range xmpp_resources_of(a.address.String()) {
		if slices.Contains(except, r) {
			continue
		}
		r.lock.Lock()
		ok := r.carbons && r.available
		r.lock.Unlock()
		if ok {
			r.send(xmpp_make("message", `<`+direction+` xmlns="`+xmpp_ns_carbons+`"><forwarded xmlns="`+xmpp_ns_forward+`">`+text+`</forwarded></`+direction+`>`, "from", a.address.String(), "to", r.full.String(), "type", s.get("type")).text(xmpp_ns_client))
		}
	}
}

// xmpp_carbons_iq answers a client enabling or disabling copies.
func xmpp_carbons_iq(r *xmpp_resource, s *xmpp_stanza, name string) *xmpp_stanza {
	if s.get("type") != "set" || (name != "enable" && name != "disable") {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	r.lock.Lock()
	r.carbons = name == "enable"
	r.lock.Unlock()
	return xmpp_result(s, "")
}

// xmpp_offline_keep keeps a message for the account's next client, stamped
// with when it came; the oldest go past the limit.
func xmpp_offline_keep(a *xmpp_account, s *xmpp_stanza) {
	kept := s.copy()
	kept.inner += `<delay xmlns="urn:xmpp:delay" from="` + xmpp_escape(a.address.Domainpart()) + `" stamp="` + time.Now().UTC().Format(time.RFC3339) + `"/>`
	db := db_user(a.user, "networks")
	defer db.close()
	db.exec("insert into offline (account, stanza, created) values (?, ?, ?)", a.id, kept.text(xmpp_ns_client), now())
	db.exec("delete from offline where account=? and id not in (select id from offline where account=? order by id desc limit ?)", a.id, a.id, xmpp_offline_maximum)
}

// xmpp_offline_send gives a client that has come online the messages kept
// for the account, no faster than it takes them; each stays kept until the
// client has it, and is not given meanwhile to another client coming online.
func xmpp_offline_send(a *xmpp_account, r *xmpp_resource) {
	last := int64(0)
	for {
		rows, _ := db_user_brief(a.user, "networks").rows("select id, stanza from offline where account=? and id>? order by id limit ?", a.id, last, xmpp_backlog_maximum)
		if len(rows) == 0 {
			return
		}
		for _, row := range rows {
			last = row_int(row, "id")
			if !r.room() {
				return
			}
			if xmpp_offline_take(r, last) && !r.enqueue(xmpp_queued{text: row_string(row, "stanza"), stanza: true, offline: last}) {
				return
			}
		}
	}
}

// The messages kept for each account, by user and account, that a client is
// being given, by row, with the client.
var (
	xmpp_offline_taken      = map[string]map[int64]*xmpp_resource{}
	xmpp_offline_taken_lock sync.Mutex
)

// xmpp_offline_take marks a kept message as being given to a client, and
// reports false where another is being given it or the client has ended.
func xmpp_offline_take(r *xmpp_resource, id int64) bool {
	key := r.user.UID + " " + r.account
	xmpp_offline_taken_lock.Lock()
	defer xmpp_offline_taken_lock.Unlock()
	r.lock.Lock()
	ended := r.ended
	r.lock.Unlock()
	if ended || xmpp_offline_taken[key][id] != nil {
		return false
	}
	if xmpp_offline_taken[key] == nil {
		xmpp_offline_taken[key] = map[int64]*xmpp_resource{}
	}
	xmpp_offline_taken[key][id] = r
	return true
}

// xmpp_offline_delivered drops from the store the kept messages a client has
// had.
func xmpp_offline_delivered(r *xmpp_resource, ids []int64) {
	if len(ids) == 0 {
		return
	}
	key := r.user.UID + " " + r.account
	xmpp_offline_taken_lock.Lock()
	for _, id := range ids {
		delete(xmpp_offline_taken[key], id)
	}
	if len(xmpp_offline_taken[key]) == 0 {
		delete(xmpp_offline_taken, key)
	}
	xmpp_offline_taken_lock.Unlock()
	values := []any{r.account}
	marks := make([]string, 0, len(ids))
	for _, id := range ids {
		values = append(values, id)
		marks = append(marks, "?")
	}
	db_user_brief(r.user, "networks").exec("delete from offline where account=? and id in ("+strings.Join(marks, ",")+")", values...)
}

// xmpp_offline_release gives up the kept messages a client that has ended was
// being given, which stay kept for the next.
func xmpp_offline_release(a *xmpp_account, r *xmpp_resource) {
	key := a.user.UID + " " + a.id
	xmpp_offline_taken_lock.Lock()
	defer xmpp_offline_taken_lock.Unlock()
	for id, holder := range xmpp_offline_taken[key] {
		if holder == r {
			delete(xmpp_offline_taken[key], id)
		}
	}
	if len(xmpp_offline_taken[key]) == 0 {
		delete(xmpp_offline_taken, key)
	}
}

// === Telling the apps ===

// An xmpp_batch is work for a user's queue: what an account heard, for the
// apps, or a change to its roster, for people.
type xmpp_batch struct {
	work func()
}

// Each user's queue to the apps, which keeps what they are told in order and
// keeps the streams from waiting on them.
var (
	xmpp_queues      = map[string]chan xmpp_batch{}
	xmpp_queues_lock sync.Mutex
)

// xmpp_tell hands events of an account to the chat service's app by
// linked/receive, in order: an invitation named as its room last named
// itself, and one from a friend marked as one. The rooms not yet asked their
// names are asked once the events are delivered, off the queue, and the app
// told of a name when it comes (invitations_rename).
func xmpp_tell(a *xmpp_account, events []map[string]any) {
	if len(events) == 0 {
		return
	}
	xmpp_queue(a.user, func() { xmpp_inform(a, events) })
}

// xmpp_inform is xmpp_tell's telling, run on the user's queue.
func xmpp_inform(a *xmpp_account, events []map[string]any) {
	user, account := a.user, a.id
	rooms := invitations_name(account, events)
	invitations_mark(events, func() map[string]string { return xmpp_friends(a) })
	omemo_withdrawals(user, account, events)
	linked_inbound(user, account, "xmpp", events)
	// The hosted question gives up with the lookup's context, freeing its
	// place among the few asked at once.
	invitations_rename(account, rooms, func(ctx context.Context, room jid.JID) string {
		if name, found, err := xmpp_room_name(ctx, a, room); err == nil && found {
			return name
		}
		return ""
	}, func(named []map[string]any) { xmpp_tell(a, named) })
}

// How long a user's queue may be empty before its teller ends; a variable so
// tests can end it sooner, read under xmpp_queues_lock as a teller starts.
var xmpp_teller_idle = time.Minute

// xmpp_teller does the work on a user's queue, ending once it has been empty
// for idle. Each piece is guarded: one that panics is logged and dropped, and
// the queue goes on.
func xmpp_teller(uid string, queue chan xmpp_batch, idle time.Duration) {
	for {
		select {
		case b := <-queue:
			guard("XMPP telling", nil, b.work)
			xmpp_running.Done()
		case <-time.After(idle):
			xmpp_queues_lock.Lock()
			if len(queue) == 0 {
				delete(xmpp_queues, uid)
				xmpp_queues_lock.Unlock()
				return
			}
			xmpp_queues_lock.Unlock()
		}
	}
}

// === The acceptance rule ===

type xmpp_acceptance struct {
	accepted bool
	until    time.Time
}

// The apps' answers for a minute, so a burst of typing asks once.
var (
	xmpp_acceptances      = map[string]xmpp_acceptance{}
	xmpp_acceptances_lock sync.Mutex
)

// xmpp_accepted reports whether someone may write to an account: someone on
// its roster, or whom the chat service's app takes through linked/accept -
// under chat's rule, someone the user knows, or anyone where their policy is
// anyone.
func xmpp_accepted(a *xmpp_account, sender jid.JID) bool {
	sender = sender.Bare()
	if item := xmpp_roster_item(a, sender.String()); item != nil && (item.subscription != "none" || item.ask) {
		return true
	}
	key := a.id + " " + sender.String()
	xmpp_acceptances_lock.Lock()
	cached, found := xmpp_acceptances[key]
	xmpp_acceptances_lock.Unlock()
	if found && time.Now().Before(cached.until) {
		return cached.accepted
	}
	accepted := false
	if app := app_for_function(a.user, "linked/accept"); app != nil {
		result, err := activitypub_call(a.user, app, "linked/accept", Map{"account": a.id, "network": "xmpp", "person": "xmpp:" + sender.String()})
		if err != nil {
			info("Linked accept from %s: %v", app.id, err)
		} else {
			accepted, _ = result.(bool)
		}
	}
	xmpp_acceptances_lock.Lock()
	xmpp_acceptances[key] = xmpp_acceptance{accepted: accepted, until: time.Now().Add(time.Minute)}
	xmpp_acceptances_lock.Unlock()
	return accepted
}

// xmpp_accepted_forget drops the answer kept for someone, whom the user has
// just written to.
func xmpp_accepted_forget(a *xmpp_account, other jid.JID) {
	xmpp_acceptances_lock.Lock()
	delete(xmpp_acceptances, a.id+" "+other.Bare().String())
	xmpp_acceptances_lock.Unlock()
}

// xmpp_accepted_prune drops the answers past their minute.
func xmpp_accepted_prune() {
	xmpp_acceptances_lock.Lock()
	defer xmpp_acceptances_lock.Unlock()
	for key, entry := range xmpp_acceptances {
		if time.Now().After(entry.until) {
			delete(xmpp_acceptances, key)
		}
	}
}

// xmpp_domain_under reports whether a domain is another or one under it.
func xmpp_domain_under(domain string, base string) bool {
	domain, base = strings.ToLower(domain), strings.ToLower(base)
	return base != "" && (domain == base || strings.HasSuffix(domain, "."+base))
}

// How long an address an account wrote to may answer it with an error.
var xmpp_written_age = time.Hour

// When each account's clients and Mochi's own sessions last wrote to each
// address and each domain, by account and address.
var (
	xmpp_written      = map[string]time.Time{}
	xmpp_written_lock sync.Mutex
)

// xmpp_wrote keeps that an account wrote to an address, and so to its
// domain, whose errors it takes for a while.
func xmpp_wrote(a *xmpp_account, to jid.JID) {
	xmpp_written_lock.Lock()
	defer xmpp_written_lock.Unlock()
	xmpp_written[a.id+" "+to.Bare().String()] = time.Now()
	xmpp_written[a.id+" "+to.Domainpart()] = time.Now()
}

// xmpp_answering reports whether an address may answer the account with an
// error: one it wrote to lately, or the domain of one.
func xmpp_answering(a *xmpp_account, from jid.JID) bool {
	xmpp_written_lock.Lock()
	defer xmpp_written_lock.Unlock()
	at, found := xmpp_written[a.id+" "+from.Bare().String()]
	return found && time.Since(at) < xmpp_written_age
}

// xmpp_written_prune forgets the addresses written to too long ago.
func xmpp_written_prune() {
	xmpp_written_lock.Lock()
	defer xmpp_written_lock.Unlock()
	for key, at := range xmpp_written {
		if time.Since(at) >= xmpp_written_age {
			delete(xmpp_written, key)
		}
	}
}

// === Blocking ===

// xmpp_blocked reports whether the user blocks an address, or the owner its
// person: its person, or a domain it is on or under.
func xmpp_blocked(user *User, other jid.JID) bool {
	if other.Localpart() != "" {
		person := "xmpp:" + strings.ToLower(other.Bare().String())
		if actor_blocked(user, person) || server_blocked(person) {
			return true
		}
	}
	return blocked_by(db_user_brief(user, "user"), strings.ToLower(other.Domainpart()))
}

// xmpp_blocklist lists what the user blocks, as XMPP addresses: people on
// XMPP, and domains.
func xmpp_blocklist(user *User) []string {
	db := db_user(user, "user")
	defer db.close()
	var out []string
	rows, _ := db.rows("select actor from blocked where actor like 'xmpp:%' order by created")
	for _, row := range rows {
		out = append(out, strings.TrimPrefix(row_string(row, "actor"), "xmpp:"))
	}
	domains, _ := db.rows("select domain from blocks order by created")
	for _, row := range domains {
		out = append(out, row_string(row, "domain"))
	}
	return out
}

// xmpp_blocking_iq answers a client's blocking command (XEP-0191): the list,
// or addresses blocked or unblocked, which every client of the account is
// told of. Blocking someone takes the account's presence from them. A block
// may carry a report of spam or abuse (XEP-0377), kept for the
// administrators.
func xmpp_blocking_iq(a *xmpp_account, s *xmpp_stanza, name string) *xmpp_stanza {
	kind := s.get("type")
	if name == "blocklist" && kind == "get" {
		var items strings.Builder
		for _, address := range xmpp_blocklist(a.user) {
			items.WriteString(`<item jid="` + xmpp_escape(address) + `"/>`)
		}
		return xmpp_result(s, `<blocklist xmlns="`+xmpp_ns_blocking+`">`+items.String()+`</blocklist>`)
	}
	if kind != "set" || (name != "block" && name != "unblock") {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	var request struct {
		Block []struct {
			JID    string       `xml:"jid,attr"`
			Report *xmpp_report `xml:"urn:xmpp:reporting:1 report"`
		} `xml:"block>item"`
		Unblock []struct {
			JID string `xml:"jid,attr"`
		} `xml:"unblock>item"`
	}
	s.decode(&request)
	var addresses []jid.JID
	reports := map[string]*xmpp_report{}
	if name == "unblock" {
		for _, item := range request.Unblock {
			address, err := jid.Parse(item.JID)
			if err != nil {
				return xmpp_failure(s, "jid-malformed", "modify", "")
			}
			addresses = append(addresses, address.Bare())
		}
	} else {
		for _, item := range request.Block {
			address, err := jid.Parse(item.JID)
			if err != nil {
				return xmpp_failure(s, "jid-malformed", "modify", "")
			}
			addresses = append(addresses, address.Bare())
			if item.Report != nil {
				reports[address.Bare().String()] = item.Report
			}
		}
	}
	if name == "block" && len(addresses) == 0 {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	db := db_user(a.user, "user")
	defer db.close()
	if name == "unblock" && len(addresses) == 0 {
		for _, address := range xmpp_blocklist(a.user) {
			if parsed, err := jid.Parse(address); err == nil {
				addresses = append(addresses, parsed)
			}
		}
	}
	var items strings.Builder
	for _, address := range addresses {
		items.WriteString(`<item jid="` + xmpp_escape(address.String()) + `"/>`)
		switch {
		case name == "block" && address.Localpart() == "":
			block_add(db, address.Domainpart())
		case name == "block":
			blocked_add(a.user, "xmpp:"+strings.ToLower(address.String()))
			if r := reports[address.String()]; r != nil {
				xmpp_report_add(a, address, r)
			}
			for _, r := range xmpp_resources_of(a.address.String()) {
				r.lock.Lock()
				available := r.available
				r.lock.Unlock()
				if available {
					xmpp_route(xmpp_make("presence", "", "type", "unavailable"), r.full, address)
				}
			}
		case address.Localpart() == "":
			block_remove(db, address.Domainpart())
		default:
			blocked_remove(a.user, "xmpp:"+strings.ToLower(address.String()))
		}
	}
	push := `<` + name + ` xmlns="` + xmpp_ns_blocking + `">` + items.String() + `</` + name + `>`
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.send(xmpp_make("iq", push, "type", "set", "id", "push-"+uid(), "to", r.full.String()).text(xmpp_ns_client))
	}
	return xmpp_result(s, "")
}

// An xmpp_report is a report on a blocking command (XEP-0377): its reason,
// the messages it names by their archive ids, and the reporter's words.
type xmpp_report struct {
	Reason  string `xml:"reason,attr"`
	Stanzas []struct {
		By string `xml:"by,attr"`
		ID string `xml:"id,attr"`
	} `xml:"urn:xmpp:sid:0 stanza-id"`
	Text []string `xml:"text"`
}

// xmpp_report_add keeps a client's report of someone it blocked, for the
// administrators.
func xmpp_report_add(a *xmpp_account, address jid.JID, r *xmpp_report) {
	category := "other"
	switch r.Reason {
	case "urn:xmpp:reporting:spam":
		category = "spam"
	case "urn:xmpp:reporting:abuse":
		category = "abuse"
	}
	var objects []string
	for _, stanza := range r.Stanzas {
		if stanza.ID != "" {
			objects = append(objects, stanza.ID)
		}
	}
	person := "xmpp:" + strings.ToLower(address.String())
	local := ""
	if user := person_local(person); user != nil {
		local = user.UID
	}
	report_add(report{
		Network:  "xmpp",
		Reporter: "xmpp:" + strings.ToLower(a.address.Bare().String()),
		Person:   person,
		User:     local,
		Objects:  objects,
		Category: category,
		Comment:  strings.Join(r.Text, "\n"),
	})
}

// === Presence ===

// xmpp_status is the Mochi status an XMPP show is.
func xmpp_status(show string) string {
	switch show {
	case "away", "xa":
		return "away"
	case "dnd":
		return "busy"
	}
	return "online"
}

// xmpp_client_presence takes a client's presence: broadcast to the account's
// contacts and its other clients, the first time with the contacts' asked
// for and what waited for it handed over; or a subscription request or
// answer; or presence sent to one address.
func xmpp_client_presence(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza, to jid.JID, given bool) {
	kind := s.get("type")
	if given {
		switch kind {
		case "subscribe", "subscribed", "unsubscribe", "unsubscribed":
			xmpp_subscription_out(a, kind, to.Bare())
		case "", "unavailable":
			if !xmpp_blocked(a.user, to) {
				// Where the client sent presence of its own is told it is gone
				// when it goes: a room it joined, above all. A room it asks to
				// join is one once the room takes it in; one it leaves is not.
				joining := kind == "" && to.Resourcepart() != "" && conference_joining(s)
				var seat xmpp_seat
				if joining {
					seat = xmpp_seat_of(s, to)
				}
				// Where a quiet lifted before this was sent is yet to reach
				// the client (xmpp_reappear), a room it leaves is not put
				// back, and a room it joins, or an address it sends
				// presence, is where it now is: what was kept there is not
				// sent over it.
				r.lock.Lock()
				if kind == "" && len(r.directed) < xmpp_directed_maximum {
					r.directed[to.String()] = true
				} else if kind == "unavailable" {
					xmpp_directed_drop(r.directed, to)
					delete(r.joining, to.Bare().String())
					delete(r.rooms, to.Bare().String())
				}
				switch {
				case kind == "unavailable" || joining:
					r.unkeep(to)
				case r.kept != nil:
					delete(r.kept.directed, to.String())
				}
				if _, in := r.rooms[to.Bare().String()]; joining && !in && len(r.joining) < xmpp_directed_maximum {
					r.joining[to.Bare().String()] = seat
				}
				r.lock.Unlock()
				xmpp_route(s, r.full, to)
			}
		}
		return
	}
	switch kind {
	case "":
		xmpp_available(a, r, s)
	case "unavailable":
		// Gone, it has nothing a quiet lifted as it went would show again
		// (xmpp_reappear).
		r.lock.Lock()
		r.withheld, r.kept = false, nil
		r.lock.Unlock()
		r.unavailable(s.inner)
	}
}

// xmpp_available makes a client available with the presence it sent:
// broadcast to the account's contacts and its other clients, the first time
// with the contacts' asked for and what waited for it handed over
// (xmpp_arrived).
func xmpp_available(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza) {
	var p struct {
		Priority string `xml:"priority"`
		Show     string `xml:"show"`
		Status   string `xml:"status"`
	}
	s.decode(&p)
	r.lock.Lock()
	if r.ended {
		r.lock.Unlock()
		return
	}
	first := !r.available
	r.available = true
	r.withheld = false
	r.priority = xmpp_priority(p.Priority)
	r.presence = s.inner
	r.lock.Unlock()
	xmpp_clients_send(a, r.full, s.inner, "")
	r.tell()
	if first {
		presence_connect(a.user.UID, r.connection, "", "xmpp", "")
		xmpp_arrived(a, r)
	}
	presence_set(a.user.UID, "", r.connection, xmpp_status(p.Show), strings.TrimSpace(p.Status))
	// A client that ended meanwhile was told gone before it was told here,
	// which would leave it shown with nothing to take it away: it is told
	// gone again after.
	r.lock.Lock()
	ended := r.ended
	if ended {
		r.available, r.parting = false, ""
	}
	r.lock.Unlock()
	if ended {
		xmpp_clients_send(a, r.full, "", "unavailable")
		r.tell()
		presence_disconnect(a.user.UID, r.connection)
	}
}

// xmpp_withhold keeps the presence a client of a quiet user sends for its
// own, unshown, for the quiet's lifting to show (xmpp_reappear); one saying
// it is unavailable leaves it nothing to show, nor anywhere to go back to.
// Presence to one address - joining a room, above all - is kept to be sent
// then (hold), and one saying it is unavailable there - leaving a room - is
// not put back there (rejoin).
func xmpp_withhold(r *xmpp_resource, s *xmpp_stanza, to jid.JID, given bool) {
	if given {
		switch s.get("type") {
		case "":
			joining := to.Resourcepart() != "" && conference_joining(s)
			var seat xmpp_seat
			if joining {
				seat = xmpp_seat_of(s, to)
			}
			r.lock.Lock()
			r.hold(to, joining, seat)
			r.lock.Unlock()
		case "unavailable":
			r.lock.Lock()
			r.unkeep(to)
			r.lock.Unlock()
		}
		return
	}
	switch s.get("type") {
	case "":
		var p struct {
			Priority string `xml:"priority"`
		}
		s.decode(&p)
		r.lock.Lock()
		r.withheld, r.priority, r.presence = true, xmpp_priority(p.Priority), s.inner
		r.lock.Unlock()
	case "unavailable":
		r.lock.Lock()
		r.withheld, r.kept = false, nil
		r.lock.Unlock()
		// Gone, as the closing would tell: taken before the closing's quieting
		// reached the client, it leaves it unavailable, so that is not then
		// withheld to be shown again.
		r.unavailable("")
	}
}

// xmpp_seat_of is the seat a client's join of a room asks for: the nick its
// address names, and the password it gives.
func xmpp_seat_of(s *xmpp_stanza, to jid.JID) xmpp_seat {
	var request struct {
		Password string `xml:"http://jabber.org/protocol/muc x>password"`
	}
	s.decode(&request)
	return xmpp_seat{nick: to.Resourcepart(), password: request.Password}
}

// The most addresses one client's presence of its own is kept for.
const xmpp_directed_maximum = 1000

// unavailable takes a client's presence away, as it goes offline, its stream
// ends, or its user goes quiet (xmpp_quiet): the account's contacts and its
// other clients are told it is unavailable, where it was available, and so
// is wherever it sent presence of its own, which it is no longer in; and
// Mochi no longer counts it online. Each is told once, however often asked.
func (r *xmpp_resource) unavailable(inner string) {
	a := &xmpp_account{user: r.user, id: r.account, address: r.address}
	r.lock.Lock()
	available := r.available
	r.available = false
	if available {
		r.parting = inner
	}
	directed := make([]string, 0, len(r.directed))
	for address := range r.directed {
		directed = append(directed, address)
	}
	r.directed, r.joining, r.rooms = map[string]bool{}, map[string]xmpp_seat{}, map[string]xmpp_seat{}
	r.lock.Unlock()
	if available {
		xmpp_clients_send(a, r.full, inner, "unavailable")
		r.tell()
		presence_disconnect(a.user.UID, r.connection)
	}
	for _, address := range directed {
		if target, err := jid.Parse(address); err == nil {
			xmpp_route(xmpp_make("presence", "", "type", "unavailable"), r.full, target)
		}
	}
}

// The least time between two presences of one client that its account's
// contacts are sent, and between two askings of the contacts' presence for
// it: a client changing its presence oftener has its contacts told of its
// last, and one coming online again soon after keeps what it was told.
var (
	xmpp_presence_interval = 5 * time.Second
	xmpp_probe_interval    = time.Minute
)

// tell has the account's contacts sent the client's presence as it stands:
// at once where they were last sent it xmpp_presence_interval ago or longer,
// else once that has passed, with the presence it has then. A client changing
// its presence often so has them sent it no oftener, and always its last.
func (r *xmpp_resource) tell() {
	r.lock.Lock()
	if r.telling != nil {
		r.lock.Unlock()
		return
	}
	if wait := xmpp_presence_interval - time.Since(r.told); wait > 0 {
		r.telling = time.AfterFunc(wait, func() {
			guard("XMPP presence", nil, func() {
				r.lock.Lock()
				r.telling = nil
				r.lock.Unlock()
				r.tell()
			})
		})
		r.lock.Unlock()
		return
	}
	r.told = time.Now()
	inner, kind := r.presence, ""
	if !r.available {
		inner, kind = r.parting, "unavailable"
	}
	r.lock.Unlock()
	xmpp_contacts_send(&xmpp_account{user: r.user, id: r.account, address: r.address}, r.full, inner, kind)
}

// xmpp_probed is when the contacts' presence was last asked for each client,
// by its user, account and full address: kept apart from the connection, so a
// client signing in afresh asks no oftener than one coming online again on the
// same connection. An entry xmpp_probe_interval old goes at the next asking.
var (
	xmpp_probed      = map[string]time.Time{}
	xmpp_probed_lock sync.Mutex
)

// probe says whether the contacts' presence is asked for a client coming
// online: not where it was asked for the same client, on this connection or
// an earlier one, less than xmpp_probe_interval ago.
func (r *xmpp_resource) probe() bool {
	key := r.user.UID + " " + r.account + " " + r.full.String()
	xmpp_probed_lock.Lock()
	defer xmpp_probed_lock.Unlock()
	for client, asked := range xmpp_probed {
		if time.Since(asked) >= xmpp_probe_interval {
			delete(xmpp_probed, client)
		}
	}
	if _, asked := xmpp_probed[key]; asked {
		return false
	}
	xmpp_probed[key] = time.Now()
	return true
}

// xmpp_broadcast sends presence from one of an account's resources to each
// contact allowed to see it and to the account's other clients.
func xmpp_broadcast(a *xmpp_account, from jid.JID, inner string, kind string) {
	xmpp_contacts_send(a, from, inner, kind)
	xmpp_clients_send(a, from, inner, kind)
}

// xmpp_contacts_send sends presence from one of an account's resources to
// each contact allowed to see it.
func xmpp_contacts_send(a *xmpp_account, from jid.JID, inner string, kind string) {
	for _, item := range xmpp_roster(a) {
		if item.subscription != "from" && item.subscription != "both" {
			continue
		}
		to, err := jid.Parse(item.address)
		if err != nil || xmpp_blocked(a.user, to) {
			continue
		}
		xmpp_route(xmpp_make("presence", inner, "type", kind), from, to)
	}
}

// xmpp_clients_send sends presence from one of an account's resources to the
// account's other clients.
func xmpp_clients_send(a *xmpp_account, from jid.JID, inner string, kind string) {
	text := xmpp_make("presence", inner, "type", kind, "from", from.String(), "to", a.address.String()).text(xmpp_ns_client)
	for _, r := range xmpp_resources_of(a.address.String()) {
		if r.full.Equal(from) {
			continue
		}
		r.lock.Lock()
		available := r.available
		r.lock.Unlock()
		if available {
			r.send(text)
		}
	}
}

// xmpp_arrived gives a client that has just come online what it should know:
// the presence of its contacts, asked for where it was not asked for the
// client within xmpp_probe_interval (probe); that of the account's other
// clients and Mochi's own; the subscription requests waiting; and the
// messages kept for it. It is given them off its stream's goroutine, which
// reads its acknowledgements meanwhile, and no faster than it takes them;
// one giving at a time, which a client coming online again meanwhile has go
// round once more as it ends, while the client is still online, so what was
// kept meanwhile is given too.
func xmpp_arrived(a *xmpp_account, r *xmpp_resource) {
	r.lock.Lock()
	if r.arriving {
		r.again = true
		r.lock.Unlock()
		return
	}
	r.arriving = true
	r.lock.Unlock()
	xmpp_running.Add(1)
	go func() {
		defer xmpp_running.Done()
		guard("client arrived", nil, func() {
			if r.probe() && !xmpp_probes(a, r) {
				return
			}
			for _, other := range xmpp_resources_of(a.address.String()) {
				if other == r {
					continue
				}
				other.lock.Lock()
				available, inner := other.available, other.presence
				other.lock.Unlock()
				if available {
					if !r.room() {
						return
					}
					r.send(xmpp_make("presence", inner, "from", other.full.String(), "to", r.full.String()).text(xmpp_ns_client))
				}
			}
			if inner, shown := xmpp_mochi_presence(a); shown {
				r.send(xmpp_make("presence", inner, "from", a.mochi().String(), "to", r.full.String()).text(xmpp_ns_client))
			}
			last := int64(0)
			for {
				rows, _ := db_user_brief(a.user, "networks").rows("select rowid, address from roster where account=? and pending=1 and rowid>? order by rowid limit ?", a.id, last, xmpp_backlog_maximum)
				if len(rows) == 0 {
					break
				}
				for _, row := range rows {
					last = row_int(row, "rowid")
					if !r.room() {
						return
					}
					r.send(xmpp_make("presence", "", "type", "subscribe", "from", row_string(row, "address"), "to", a.address.String()).text(xmpp_ns_client))
				}
			}
			xmpp_offline_send(a, r)
		})
		r.lock.Lock()
		again := r.again && r.available && !r.ended
		r.arriving, r.again = false, false
		r.lock.Unlock()
		if again {
			xmpp_arrived(a, r)
		}
	}()
}

// xmpp_probes asks the account's contacts whose presence it may see for it,
// where a client has come online no faster than it takes their answers, and
// reports false where the client ends meanwhile. A user gone quiet
// meanwhile (user_quiet), read afresh for each, asks no one more, as
// nothing of them is published: the presence that set them asking was taken
// before the closing.
func xmpp_probes(a *xmpp_account, r *xmpp_resource) bool {
	for _, item := range xmpp_roster(a) {
		if item.subscription != "to" && item.subscription != "both" {
			continue
		}
		if to, err := jid.Parse(item.address); err == nil && !xmpp_blocked(a.user, to) {
			if r != nil && !r.room() {
				return false
			}
			if user_quiet_now(a.user.UID) {
				return true
			}
			xmpp_route(xmpp_make("presence", "", "type", "probe"), a.address, to)
		}
	}
	return true
}

// xmpp_presence_in takes presence for an account: a contact's, which its
// clients and the apps are told where the account may see it; a probe; a
// subscription request or answer; or presence sent to one of its clients.
func xmpp_presence_in(a *xmpp_account, s *xmpp_stanza, from jid.JID, to jid.JID, own bool) {
	kind := s.get("type")
	if to.Resourcepart() == xmpp_mochi_resource && xmpp_room_heard(a, s, from) {
		return
	}
	switch kind {
	case "", "unavailable":
		if to.Resourcepart() != "" {
			if r := xmpp_resource_get(a.address.String(), to.Resourcepart()); r != nil {
				xmpp_presence_reaching(r, s, from)
				r.rooms_heard(s, from)
				r.send(s.text(xmpp_ns_client))
			}
			return
		}
		if own {
			return
		}
		item := xmpp_roster_item(a, from.Bare().String())
		if item == nil || (item.subscription != "to" && item.subscription != "both") {
			return
		}
		xmpp_resources_deliver(a, to, s.text(xmpp_ns_client), false)
		var p struct {
			Show   string `xml:"show"`
			Status string `xml:"status"`
		}
		s.decode(&p)
		xmpp_contact_presence(a, from, kind == "unavailable", p.Show, p.Status)
	case "probe":
		if !own {
			xmpp_probe_answer(a, from.Bare())
		}
	case "subscribe", "subscribed", "unsubscribe", "unsubscribed":
		if !own {
			xmpp_subscription_in(a, kind, from.Bare(), s)
		}
	case "error":
		// An address that refused a client's presence, a room refusing a
		// join above all, did not take it; the client is told. One for the
		// account's address answers what the server sent from it - its probes
		// and its requests, to its contacts - and is taken only from one.
		if to.Resourcepart() != "" {
			if r := xmpp_resource_get(a.address.String(), to.Resourcepart()); r != nil {
				r.lock.Lock()
				delete(r.directed, from.String())
				r.lock.Unlock()
				r.rooms_heard(s, from)
				r.send(s.text(xmpp_ns_client))
			}
			return
		}
		if item := xmpp_roster_item(a, from.Bare().String()); own || (item != nil && (item.subscription != "none" || item.ask)) {
			xmpp_resources_deliver(a, to, s.text(xmpp_ns_client), true)
		}
	}
}

// xmpp_presence_reaching runs as presence for one of an account's clients
// is about to reach it; tests hold one there.
var xmpp_presence_reaching = func(r *xmpp_resource, s *xmpp_stanza, from jid.JID) {}

// xmpp_probe_answer answers a contact asking for the account's presence:
// each client's and Mochi's, or unavailable where none is online, or, to
// someone not allowed to see it, that they are not subscribed.
func xmpp_probe_answer(a *xmpp_account, prober jid.JID) {
	item := xmpp_roster_item(a, prober.String())
	if item == nil || (item.subscription != "from" && item.subscription != "both") {
		xmpp_route(xmpp_make("presence", "", "type", "unsubscribed"), a.address, prober)
		return
	}
	sent := false
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		available, inner := r.available, r.presence
		r.lock.Unlock()
		if available {
			xmpp_route(xmpp_make("presence", inner), r.full, prober)
			sent = true
		}
	}
	if inner, shown := xmpp_mochi_presence(a); shown {
		xmpp_route(xmpp_make("presence", inner), a.mochi(), prober)
		sent = true
	}
	if !sent {
		xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.address, prober)
	}
}

// What each account has heard of its contacts' presence, by contact and
// resource, and what the apps were last told of each contact.
var (
	xmpp_heard      = map[string]map[string]map[string][2]string{}
	xmpp_told       = map[string]string{}
	xmpp_heard_lock sync.Mutex
)

// xmpp_presence_forget drops what was kept of a hosted account's presence as
// it goes: what Mochi's own sessions last showed on it, what it heard of its
// contacts and what the apps were told of each.
func xmpp_presence_forget(account string) {
	xmpp_shown_lock.Lock()
	delete(xmpp_shown, account)
	xmpp_shown_lock.Unlock()
	xmpp_heard_lock.Lock()
	delete(xmpp_heard, account)
	for key := range xmpp_told {
		if strings.HasPrefix(key, account+" ") {
			delete(xmpp_told, key)
		}
	}
	xmpp_heard_lock.Unlock()
}

// xmpp_contact_presence keeps a contact's presence on one resource and tells
// the apps the contact's presence over all of them where it changed: the
// most present, online over busy over away.
func xmpp_contact_presence(a *xmpp_account, from jid.JID, gone bool, show string, status string) {
	bare := from.Bare().String()
	xmpp_heard_lock.Lock()
	if xmpp_heard[a.id] == nil {
		xmpp_heard[a.id] = map[string]map[string][2]string{}
	}
	resources := xmpp_heard[a.id][bare]
	if resources == nil {
		resources = map[string][2]string{}
		xmpp_heard[a.id][bare] = resources
	}
	if gone {
		delete(resources, from.Resourcepart())
	} else {
		resources[from.Resourcepart()] = [2]string{xmpp_status(show), strings.TrimSpace(status)}
	}
	best, message := "offline", ""
	rank := map[string]int{"offline": 0, "away": 1, "busy": 2, "online": 3}
	for _, heard := range resources {
		if rank[heard[0]] > rank[best] {
			best, message = heard[0], heard[1]
		}
	}
	key := a.id + " " + bare
	changed := xmpp_told[key] != best+"\n"+message
	xmpp_told[key] = best + "\n" + message
	xmpp_heard_lock.Unlock()
	if changed {
		xmpp_tell(a, []map[string]any{{"kind": "presence", "from": "xmpp:" + bare, "status": best, "message": message}})
	}
}

// === Mochi's own presence ===

// What each account last showed of Mochi's own sessions, "quiet" while its
// user is (user_quiet); and the users whose quiet is being lifted, whose
// accounts' rooms Mochi's own sessions join again once they are not quiet
// (xmpp_mochi_return).
var (
	xmpp_shown      = map[string]string{}
	xmpp_returning  = map[string]bool{}
	xmpp_shown_lock sync.Mutex
)

// xmpp_mochi_presence is the presence Mochi's own sessions show on an
// account, and whether they show any: the user's status in Mochi over their
// sessions other than XMPP clients, while they are in Mochi and share it.
func xmpp_mochi_presence(a *xmpp_account) (string, bool) {
	status, message, shown := xmpp_mochi_shown(a)
	if !shown {
		return "", false
	}
	inner := ""
	switch status {
	case "away":
		inner += `<show>away</show>`
	case "busy":
		inner += `<show>dnd</show>`
	}
	if message != "" {
		inner += `<status>` + xmpp_escape(message) + `</status>`
	}
	inner += `<c xmlns="http://jabber.org/protocol/caps" hash="sha-1" node="` + xmpp_node + `" ver="` + xmpp_caps() + `"/>`
	if _, photo := xmpp_vcard(a); photo != "" {
		inner += `<x xmlns="vcard-temp:x:update"><photo>` + photo + `</photo></x>`
	}
	return inner, true
}

// xmpp_mochi_shown is the status Mochi's own sessions show on an account and
// its text, and whether they show one at all: not while the account is
// hidden, the user is offline in Mochi, or they are closing their account,
// being restored or suspended, when nothing of them is published
// (user_quiet). An account that shows none sends no presence, so it
// advertises no notifications and other servers tell it of no change to what
// their people publish.
func xmpp_mochi_shown(a *xmpp_account) (string, string, bool) {
	hidden := false
	if row := account_hosted_get(a.user, a.id); row != nil {
		data, _ := row["data"].(map[string]any)
		hidden, _ = data["hidden"].(bool)
	}
	status, message := presence_without(a.user.UID, "xmpp")
	if hidden || status == "offline" || user_quiet_now(a.user.UID) {
		return "", "", false
	}
	return status, message, true
}

// xmpp_mochi_update shows each of a user's hosted XMPP accounts' contacts the
// presence of Mochi's own sessions where it changed, and on first showing it
// asks for theirs, so the apps hear of them; and shows the rooms Mochi's own
// sessions are in. A suspended user is told of too, as offline: what is done
// is to their accounts, not by them (user_held). As the user goes quiet
// (user_quiet), Mochi's own sessions leave their rooms, which stay kept; and
// once they are not, they join them again (xmpp_rooms_return), where the
// quiet's lifting asked for it (xmpp_mochi_return) or a telling saw them
// leave.
func xmpp_mochi_update(uid string) {
	if !network_enabled("xmpp") {
		return
	}
	user := user_held(uid)
	if user == nil {
		return
	}
	quiet := user_quiet_now(uid)
	xmpp_shown_lock.Lock()
	returning := xmpp_returning[uid] && !quiet
	if returning {
		delete(xmpp_returning, uid)
	}
	xmpp_shown_lock.Unlock()
	for _, row := range accounts_hosted(user, "xmpp") {
		a := xmpp_hosted_of(user, row)
		if a == nil {
			continue
		}
		inner, shown := xmpp_mochi_presence(a)
		state := ""
		switch {
		case quiet:
			inner, shown, state = "", false, "quiet"
		case shown:
			state = "shown\n" + inner
		}
		xmpp_shown_lock.Lock()
		last, known := xmpp_shown[a.id]
		changed := !known || last != state
		xmpp_shown[a.id] = state
		xmpp_shown_lock.Unlock()
		switch {
		case !changed:
		case shown:
			xmpp_broadcast(a, a.mochi(), inner, "")
			if !strings.HasPrefix(last, "shown") {
				xmpp_probes(a, nil)
			}
		case strings.HasPrefix(last, "shown"):
			xmpp_broadcast(a, a.mochi(), "", "unavailable")
		}
		switch {
		case quiet:
			if changed {
				xmpp_rooms_withdraw(a)
			}
		case returning || last == "quiet":
			xmpp_rooms_return(a)
		case changed:
			xmpp_rooms_announce(a)
		}
	}
}

// xmpp_mochi_return has Mochi's own sessions on each of a user's hosted XMPP
// accounts join their rooms again at the next telling of the user's presence
// that finds them not quiet (xmpp_mochi_update), as the user's quiet is being
// lifted: the rooms were left by a telling as the user went quiet, or never
// joined, where the server started while they were (xmpp_hosted), which
// nothing remembers. Marked with the user's closure held (closure_holding),
// before what kept them quiet is lifted.
func xmpp_mochi_return(uid string) {
	xmpp_shown_lock.Lock()
	xmpp_returning[uid] = true
	xmpp_shown_lock.Unlock()
}

// === Requests ===

// xmpp_client_iq takes a client's request: the account's own and the
// server's answered here, any other sent on.
func xmpp_client_iq(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza, to jid.JID) {
	kind := s.get("type")
	own := to.Bare().Equal(a.address) && to.Resourcepart() == ""
	if !own && kind == "set" {
		if space, name := s.child(); space == xmpp_ns_archive && name == "query" {
			r.lookup(s.get("id"), to)
		}
	}
	switch {
	case own:
		if kind == "result" || kind == "error" {
			return
		}
		reply := xmpp_iq_own(a, r, s)
		if reply != nil {
			reply.set("to", r.full.String())
			r.send(reply.text(xmpp_ns_client))
		}
	case to.Localpart() == "" && xmpp_local(to.Domainpart()):
		xmpp_route(s, r.full, to)
	default:
		if xmpp_blocked(a.user, to) {
			s.set("to", to.String())
			if reply := xmpp_failure(s, "not-acceptable", "cancel", `<blocked xmlns="urn:xmpp:blocking:errors"/>`); reply != nil {
				reply.set("from", to.String())
				r.send(reply.text(xmpp_ns_client))
			}
			return
		}
		xmpp_route(s, r.full, to)
	}
}

// xmpp_iq_own answers a client's request about its own account: the roster,
// the block list, its vCard, a session, copies of its messages, its archive,
// push, what it publishes (PEP), discovery and pings.
func xmpp_iq_own(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza) *xmpp_stanza {
	space, name := s.child()
	kind := s.get("type")
	switch {
	case space == xmpp_ns_roster && name == "query":
		return xmpp_roster_iq(a, r, s)
	case space == xmpp_ns_blocking:
		return xmpp_blocking_iq(a, s, name)
	case space == xmpp_ns_vcard && name == "vCard":
		if kind == "get" {
			card, _ := xmpp_vcard(a)
			return xmpp_result(s, card)
		}
		return xmpp_failure(s, "not-allowed", "cancel", "")
	case space == xmpp_ns_session && name == "session":
		return xmpp_result(s, "")
	case space == xmpp_ns_carbons:
		return xmpp_carbons_iq(r, s, name)
	case space == xmpp_ns_archive && name == "query":
		return xmpp_archive_iq(a, r, s)
	case space == xmpp_ns_push:
		return xmpp_push_iq(a, s, name)
	case (space == xmpp_ns_pubsub || space == xmpp_ns_pubsub_owner) && name == "pubsub":
		return xmpp_pep_iq(a, s)
	case space == xmpp_ns_info && name == "query" && kind == "get":
		return xmpp_account_info(s, true)
	}
	return xmpp_iq_account(s, space, name)
}

// xmpp_iq_in takes a request for an account: one for a client goes to it,
// one for the account is answered for it.
func xmpp_iq_in(a *xmpp_account, s *xmpp_stanza, from jid.JID, to jid.JID) {
	kind := s.get("type")
	if resource := to.Resourcepart(); resource != "" {
		if r := xmpp_resource_get(a.address.String(), resource); r != nil {
			if kind == "result" || kind == "error" {
				r.answered(s.get("id"), from)
			}
			r.send(s.text(xmpp_ns_client))
			return
		}
		if kind != "get" && kind != "set" {
			if resource == xmpp_mochi_resource {
				xmpp_answered(s)
			}
			return
		}
		if resource == xmpp_mochi_resource {
			xmpp_answer(s, xmpp_iq_mochi(s))
			return
		}
		xmpp_answer(s, xmpp_failure(s, "service-unavailable", "cancel", ""))
		return
	}
	if kind != "get" && kind != "set" {
		if !xmpp_push_answered(a, s) {
			xmpp_answered(s)
		}
		return
	}
	space, name := s.child()
	switch {
	case space == xmpp_ns_vcard && name == "vCard" && kind == "get":
		card, _ := xmpp_vcard(a)
		xmpp_answer(s, xmpp_result(s, card))
		return
	case space == xmpp_ns_pubsub && name == "pubsub":
		xmpp_answer(s, xmpp_pep_iq_from(a, s, from))
		return
	case space == xmpp_ns_info && name == "query" && kind == "get":
		xmpp_answer(s, xmpp_account_info(s, false))
		return
	}
	xmpp_answer(s, xmpp_iq_account(s, space, name))
}

// xmpp_account_info is what discovery shows of an account: that it is one,
// that it publishes (PEP), and to its own clients what it offers them.
func xmpp_account_info(s *xmpp_stanza, own bool) *xmpp_stanza {
	features := []string{xmpp_ns_info}
	if own {
		features = append(features, xmpp_ns_archive, xmpp_ns_push, "http://jabber.org/protocol/pubsub#publish", "http://jabber.org/protocol/pubsub#publish-options", "http://jabber.org/protocol/pubsub#config-node-max", "http://jabber.org/protocol/pubsub#retract-items", "http://jabber.org/protocol/pubsub#delete-nodes", "urn:xmpp:bookmarks:1#compat")
	}
	var text strings.Builder
	text.WriteString(`<query xmlns="` + xmpp_ns_info + `"><identity category="account" type="registered"/><identity category="pubsub" type="pep"/>`)
	for _, feature := range features {
		text.WriteString(`<feature var="` + feature + `"/>`)
	}
	text.WriteString(`</query>`)
	return xmpp_result(s, text.String())
}

// xmpp_iq_account answers what the server answers for any account:
// discovery, which shows an account, and pings.
func xmpp_iq_account(s *xmpp_stanza, space string, name string) *xmpp_stanza {
	kind := s.get("type")
	switch {
	case space == xmpp_ns_info && name == "query" && kind == "get":
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_info+`"><identity category="account" type="registered"/><feature var="`+xmpp_ns_info+`"/></query>`)
	case space == xmpp_ns_items && name == "query" && kind == "get":
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_items+`"/>`)
	case space == xmpp_ns_ping && name == "ping" && kind == "get":
		return xmpp_result(s, "")
	}
	return xmpp_failure(s, "service-unavailable", "cancel", "")
}

// xmpp_iq_server answers a request to the server: discovery, pings and the
// upload service's slots.
func xmpp_iq_server(s *xmpp_stanza) *xmpp_stanza {
	kind := s.get("type")
	if kind != "get" && kind != "set" {
		return nil
	}
	space, name := s.child()
	switch {
	case space == xmpp_ns_info && name == "query" && kind == "get":
		var features strings.Builder
		for _, feature := range xmpp_server_features {
			features.WriteString(`<feature var="` + feature + `"/>`)
		}
		upload := `<x xmlns="` + xmpp_ns_forms + `" type="result"><field var="FORM_TYPE" type="hidden"><value>` + xmpp_ns_upload + `</value></field><field var="max-file-size"><value>` + strconv.Itoa(media_maximum) + `</value></field></x>`
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_info+`"><identity category="server" type="im" name="Mochi"/><identity category="store" type="file" name="Files"/>`+features.String()+upload+`</query>`)
	case space == xmpp_ns_items && name == "query" && kind == "get":
		// The room service under the domain.
		service := "rooms." + strings.ToLower(s.get("to"))
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_items+`"><item jid="`+xmpp_escape(service)+`" name="Rooms"/></query>`)
	case space == xmpp_ns_ping && name == "ping" && kind == "get":
		return xmpp_result(s, "")
	case space == xmpp_ns_upload && name == "request" && kind == "get":
		return xmpp_upload_request(s)
	}
	return xmpp_failure(s, "service-unavailable", "cancel", "")
}

// xmpp_iq_mochi answers for Mochi's own sessions as a client: what they
// support, as their capabilities name, and pings.
func xmpp_iq_mochi(s *xmpp_stanza) *xmpp_stanza {
	space, name := s.child()
	switch {
	case space == xmpp_ns_info && name == "query" && s.get("type") == "get":
		var features strings.Builder
		for _, feature := range xmpp_features {
			features.WriteString(`<feature var="` + feature + `"/>`)
		}
		var request struct {
			Node string `xml:"query>node,attr"`
		}
		s.decode(&request)
		node := ""
		if request.Node != "" {
			node = ` node="` + xmpp_escape(request.Node) + `"`
		}
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_info+`"`+node+`><identity category="client" type="pc" name="Mochi"/>`+features.String()+`</query>`)
	case space == xmpp_ns_ping && name == "ping":
		return xmpp_result(s, "")
	}
	return xmpp_failure(s, "service-unavailable", "cancel", "")
}

// xmpp_iq_notices answers for the notices address: its name, and that it is
// the server's.
func xmpp_iq_notices(s *xmpp_stanza) *xmpp_stanza {
	space, name := s.child()
	if space == xmpp_ns_vcard && name == "vCard" && s.get("type") == "get" {
		return xmpp_result(s, `<vCard xmlns="vcard-temp"><FN>`+notices_name+`</FN></vCard>`)
	}
	return xmpp_iq_account(s, space, name)
}

// === vCards ===

type xmpp_card struct {
	text  string
	photo string
	until time.Time
}

// Each account's vCard for ten minutes, so presence carries its photo's hash
// without asking for the avatar each time.
var (
	xmpp_cards      = map[string]xmpp_card{}
	xmpp_cards_lock sync.Mutex
)

// xmpp_vcard is an account's vCard (XEP-0054) - the name it goes by and the
// user's avatar - and the avatar's hash, as presence names it (XEP-0153).
func xmpp_vcard(a *xmpp_account) (string, string) {
	xmpp_cards_lock.Lock()
	cached, found := xmpp_cards[a.id]
	xmpp_cards_lock.Unlock()
	if found && time.Now().Before(cached.until) {
		return cached.text, cached.photo
	}
	name := rooms_display(a.user, a.id)
	text := `<vCard xmlns="vcard-temp"><FN>` + xmpp_escape(name) + `</FN><NICKNAME>` + xmpp_escape(name) + `</NICKNAME>`
	photo := ""
	if avatar, _ := atproto_profile_media(a.user)["avatar"].(map[string]any); avatar != nil {
		data := repository_bytes(avatar["data"])
		kind, _ := avatar["type"].(string)
		if len(data) > 0 && strings.HasPrefix(kind, "image/") {
			text += `<PHOTO><TYPE>` + xmpp_escape(kind) + `</TYPE><BINVAL>` + base64.StdEncoding.EncodeToString(data) + `</BINVAL></PHOTO>`
			sum := sha1.Sum(data)
			photo = hex.EncodeToString(sum[:])
		}
	}
	text += `</vCard>`
	xmpp_cards_lock.Lock()
	xmpp_cards[a.id] = xmpp_card{text: text, photo: photo, until: time.Now().Add(10 * time.Minute)}
	xmpp_cards_lock.Unlock()
	return text, photo
}

// === What the apps send ===

// Messages each account's conversations last asked a read marker for, and
// the pauses due after the user stopped typing.
var (
	xmpp_markable      = map[string]string{}
	xmpp_pauses        = map[string]*time.Timer{}
	xmpp_markable_lock sync.Mutex
)

// xmpp_markable_set keeps the latest message of a conversation that asked to
// be marked as read.
func xmpp_markable_set(a *xmpp_account, conversation string, id string) {
	xmpp_markable_lock.Lock()
	xmpp_markable[a.id+" "+conversation] = id
	xmpp_markable_lock.Unlock()
}

// An xmpp_destination is where a conversation of a hosted account goes: the
// person, or a room Mochi's own sessions are in.
type xmpp_destination struct {
	to   jid.JID
	room bool
}

// xmpp_hosted_target is where a conversation of a hosted account goes,
// refusing a person the user blocks.
func xmpp_hosted_target(a *xmpp_account, conversation string) (*xmpp_destination, error) {
	to, err := xmpp_target(conversation)
	if err != nil || to.Localpart() == "" {
		return nil, fmt.Errorf("invalid conversation")
	}
	if xmpp_joined_of(a, to.Bare().String()) != nil && to.Resourcepart() == "" {
		return &xmpp_destination{to: to.Bare(), room: true}, nil
	}
	if to.Resourcepart() == "" || xmpp_joined_of(a, to.Bare().String()) == nil {
		to = to.Bare()
	}
	if xmpp_blocked(a.user, to) {
		return nil, fmt.Errorf("the person is blocked")
	}
	return &xmpp_destination{to: to}, nil
}

// kind is the type a conversation's messages go as.
func (t *xmpp_destination) kind() string {
	if t.room {
		return "groupchat"
	}
	return "chat"
}

// xmpp_hosted_route sends a message from Mochi's own sessions on an account:
// to a room, kept to know its echo by, or to a person, copied to the
// account's clients that take copies with the id the account's archive gives
// it, where it is one the archive keeps.
func xmpp_hosted_route(a *xmpp_account, t *xmpp_destination, s *xmpp_stanza) string {
	xmpp_wrote(a, t.to)
	if t.room {
		xmpp_room_sent(a, s.get("id"))
		xmpp_route(s, a.mochi(), t.to)
		return ""
	}
	archive := ""
	var m xmpp_message
	if s.decode(&m) == nil && xmpp_archivable(s.get("type"), &m) {
		archive = uid()
	}
	xmpp_route(s, a.mochi(), t.to)
	if xmpp_carbon_eligible(s) {
		sent := s.copy()
		if archive != "" {
			xmpp_stanza_id(sent, a.address.String(), archive)
		}
		xmpp_carbons(a, sent, "sent")
	}
	return archive
}

// xmpp_hosted_send sends a message from Mochi's own sessions on an account:
// its text or a file by its address, a reply to another, or a correction of
// an earlier one, in the clear where the conversation was encrypted and can
// no longer be only where the user chose so. It answers the id the
// account's archive gave it, and the encrypted elements it went with where
// it was encrypted, which the archive gives the account's clients.
func xmpp_hosted_send(a *xmpp_account, conversation string, id string, o omemo_outgoing) (string, string, error) {
	t, err := xmpp_hosted_target(a, conversation)
	if err != nil {
		return "", "", err
	}
	// A conversation whose people have OMEMO devices is encrypted.
	sealed, err := omemo_seal_outgoing(context.Background(), a.user, a.id, t.to, t.room, o)
	if err != nil {
		return "", "", err
	}
	s, err := xmpp_parse(xmpp_message_text(t.to.String(), t.kind(), id, o.body, o.file, o.reply, o.correct, sealed))
	if err != nil {
		return "", "", err
	}
	xmpp_markable_lock.Lock()
	key := a.id + " " + conversation
	if timer := xmpp_pauses[key]; timer != nil {
		timer.Stop()
		delete(xmpp_pauses, key)
	}
	xmpp_markable_lock.Unlock()
	if !t.room {
		xmpp_accepted_forget(a, t.to)
	}
	return xmpp_hosted_route(a, t, s), sealed, nil
}

// xmpp_object_create sends a message of a conversation from Mochi's own
// sessions: its text, perhaps a reply; a file by the address its upload
// answered; or a reaction to a message. The app's key is its id, so the same
// message is known again; the answer carries the id the account's archive
// gave it.
func xmpp_object_create(a *xmpp_account, object map[string]any, key string) (map[string]any, error) {
	conversation, _ := object["conversation"].(string)
	text, _ := object["content"].(string)
	reply, _ := object["reply"].(string)
	if emoji, found := object["reaction"].(string); found {
		message, _ := object["message"].(string)
		if message == "" {
			return nil, fmt.Errorf("a reaction needs its message")
		}
		if err := xmpp_hosted_react(a, conversation, message, emoji); err != nil {
			return nil, err
		}
		return map[string]any{"id": xmpp_reaction_prefix + message, "url": "", "data": map[string]any{}}, nil
	}
	file := ""
	if f, _ := object["file"].(map[string]any); f != nil {
		file, _ = f["url"].(string)
	}
	if text == "" && file == "" {
		return nil, fmt.Errorf("a message needs content or a file")
	}
	id := key
	if id == "" {
		id = uid()
	}
	clear, _ := object["unencrypted"].(bool)
	archive, sealed, err := xmpp_hosted_send(a, conversation, id, omemo_outgoing{body: text, file: file, reply: reply, clear: clear})
	if err != nil {
		return nil, err
	}
	answer := map[string]any{"id": id, "archive": archive, "url": "", "data": map[string]any{}}
	if sealed != "" {
		answer["encrypted"], answer["payload"] = true, sealed
	}
	return answer, nil
}

// xmpp_reaction_prefix begins the id a reaction is known by: the message it
// is to, since a person's reactions to a message are replaced as a whole.
const xmpp_reaction_prefix = "reaction|"

// xmpp_reactions is a message reacting to another (XEP-0444): the emoji the
// user reacts with, none withdrawing their reaction.
func xmpp_reactions(message string, emoji string) string {
	inner := `<reactions xmlns="urn:xmpp:reactions:0" id="` + xmpp_escape(message) + `">`
	if emoji != "" {
		inner += `<reaction>` + xmpp_escape(emoji) + `</reaction>`
	}
	return inner + `</reactions><store xmlns="urn:xmpp:hints"/>`
}

// xmpp_hosted_react sends the user's reaction to a message, replacing the one
// before; an empty one withdraws it. In a room the message is named by the
// id the room gave it.
func xmpp_hosted_react(a *xmpp_account, conversation string, message string, emoji string) error {
	t, err := xmpp_hosted_target(a, conversation)
	if err != nil {
		return err
	}
	xmpp_hosted_route(a, t, xmpp_make("message", xmpp_reactions(message, emoji), "type", t.kind(), "id", uid()))
	return nil
}

// xmpp_hosted_retract withdraws a message the account sent, or its reaction
// to one.
func xmpp_hosted_retract(a *xmpp_account, conversation string, id string) error {
	if message, found := strings.CutPrefix(id, xmpp_reaction_prefix); found {
		return xmpp_hosted_react(a, conversation, message, "")
	}
	t, err := xmpp_hosted_target(a, conversation)
	if err != nil {
		return err
	}
	xmpp_hosted_route(a, t, xmpp_make("message", xmpp_retraction(id), "type", t.kind(), "id", uid()))
	return nil
}

// xmpp_hosted_typing tells a conversation the user is typing, or stopped,
// and that they stopped once xmpp_pause passes with no more.
func xmpp_hosted_typing(a *xmpp_account, conversation string, typing bool) error {
	t, err := xmpp_hosted_target(a, conversation)
	if err != nil {
		return err
	}
	state := "paused"
	if typing {
		state = "composing"
	}
	key := a.id + " " + conversation
	xmpp_markable_lock.Lock()
	if timer := xmpp_pauses[key]; timer != nil {
		timer.Stop()
		delete(xmpp_pauses, key)
	}
	if typing {
		xmpp_pauses[key] = time.AfterFunc(xmpp_pause, func() {
			xmpp_markable_lock.Lock()
			delete(xmpp_pauses, key)
			xmpp_markable_lock.Unlock()
			guard("XMPP typing paused", nil, func() {
				xmpp_hosted_route(a, t, xmpp_make("message", `<paused xmlns="http://jabber.org/protocol/chatstates"/><no-store xmlns="urn:xmpp:hints"/>`, "type", t.kind(), "id", uid()))
			})
		})
	}
	xmpp_markable_lock.Unlock()
	xmpp_hosted_route(a, t, xmpp_make("message", `<`+state+` xmlns="http://jabber.org/protocol/chatstates"/><no-store xmlns="urn:xmpp:hints"/>`, "type", t.kind(), "id", uid()))
	return nil
}

// xmpp_hosted_read tells a person the user has read their messages up to
// one, where it is the one they asked to be told of. The account's other
// clients are told by their copy.
func xmpp_hosted_read(a *xmpp_account, conversation string, id string) error {
	t, err := xmpp_hosted_target(a, conversation)
	if err != nil {
		return err
	}
	if t.room {
		return nil
	}
	xmpp_markable_lock.Lock()
	marked := xmpp_markable[a.id+" "+conversation]
	xmpp_markable_lock.Unlock()
	if marked == "" || marked != id {
		return nil
	}
	xmpp_hosted_route(a, t, xmpp_make("message", `<displayed xmlns="urn:xmpp:chat-markers:0" id="`+xmpp_escape(id)+`"/><store xmlns="urn:xmpp:hints"/>`, "type", "chat", "id", uid()))
	return nil
}

// xmpp_hosted_share keeps whether the account shows the user's presence, and
// shows its contacts what that now makes it, in turn with the user's other
// tellings to XMPP (presence_tell).
func xmpp_hosted_share(a *xmpp_account, shared bool) {
	db := db_user(a.user, "user")
	defer db.close()
	if row := account_hosted_get(a.user, a.id); row != nil {
		var hidden any
		if !shared {
			hidden = true
		}
		if err := db.account_data_set(a.id, map[string]any{"hidden": hidden}); err != nil {
			warn("XMPP account %s: presence sharing not kept: %v", a.id, err)
		}
	}
	uid := a.user.UID
	presence_tell(uid, "chat", func() { xmpp_mochi_update(uid) })
}

// xmpp_priority reads a presence's priority.
func xmpp_priority(text string) int {
	value, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil {
		return 0
	}
	return max(-128, min(127, value))
}
