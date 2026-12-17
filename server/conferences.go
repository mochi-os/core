// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: the XMPP room service
//
// Rooms (XEP-0045) at rooms.<domain> for each domain this server answers for
// on XMPP (the federation plan, phase 26): a fixed name with no setting, its
// certificate asked for as the domain's own (domains.go). A room is made by an
// account of this server's joining it - locked until its owner configures it
// or takes it as it is - or by chat, for a conversation of a hosted account
// with several people and for a group with people from XMPP (relays.go). Its
// owners, admins, members and outcasts, its configuration and its history are
// kept in networks.db; who is in it is kept in memory, each occupant by their
// nick with their sessions and their role, and those on other servers in
// networks.db too, so a restart leaves them in it.
//
// A room is persistent or goes once empty, open or members only, moderated or
// not, shows its occupants' addresses to everyone or to moderators alone, and
// is listed or hidden. Its messages are given the room's own ids (XEP-0359)
// and kept, a new occupant given the latest of them, and its archive is
// answered to its occupants and members (XEP-0313). An occupant asking whether
// they are still in it is answered (XEP-0410). A Mochi member of a relayed
// group is an occupant with no address, present for as long as the room is
// relayed.

package main

import (
	"container/list"
	"context"
	"database/sql"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"mellium.im/xmpp/jid"
)

const (
	xmpp_ns_muc        = "http://jabber.org/protocol/muc"
	xmpp_ns_muc_user   = "http://jabber.org/protocol/muc#user"
	xmpp_ns_muc_owner  = "http://jabber.org/protocol/muc#owner"
	xmpp_ns_muc_admin  = "http://jabber.org/protocol/muc#admin"
	xmpp_ns_muc_unique = "http://jabber.org/protocol/muc#unique"
)

// The most messages a room keeps, a variable so tests can lower it, and the
// most a new occupant is given.
var conference_kept = 5000

const conference_history = 20

// xmpp_room_base is the domain a room service's host serves, or "" for a host
// that is not one: rooms.<domain>, for a domain this server answers for on
// XMPP, where the host is not itself a domain with accounts.
func xmpp_room_base(host string) string {
	host = strings.ToLower(host)
	base, found := strings.CutPrefix(host, "rooms.")
	if !found || base == "" || !network_enabled("xmpp") {
		return ""
	}
	if !xmpp_served(base) || xmpp_served(host) {
		return ""
	}
	return base
}

// === Reaching the service ===

// How a room service's host is looked up: its addresses, and its server's
// SRV records. Variables so tests can answer for names of their own.
var (
	xmpp_lookup_host = net.DefaultResolver.LookupHost
	xmpp_lookup_srv  = net.DefaultResolver.LookupSRV
)

// The room services' states, for five minutes.
var (
	xmpp_reached      = map[string]xmpp_reach{}
	xmpp_reached_lock sync.Mutex
)

type xmpp_reach struct {
	reason string
	until  time.Time
}

// xmpp_rooms_state is each XMPP domain's room service as the Status page
// shows it: working where its host leads to this server, else unavailable
// with the reason.
func xmpp_rooms_state(ctx context.Context) []any {
	domains := map[string]bool{}
	rows, _ := networks_database().rows("select distinct domain from actors where network='xmpp' and deleted=0")
	for _, row := range rows {
		domains[strings.ToLower(row_string(row, "domain"))] = true
	}
	names := make([]string, 0, len(domains))
	for domain := range domains {
		names = append(names, domain)
	}
	sort.Strings(names)
	out := []any{}
	for _, domain := range names {
		reason := xmpp_room_reach(ctx, domain)
		state := "working"
		if reason != "" {
			state = "unavailable"
		}
		out = append(out, map[string]any{"host": "rooms." + domain, "state": state, "reason": reason})
	}
	return out
}

// xmpp_room_reach says why a domain's room service cannot be reached, or ""
// where it can: its host, found as other servers find it - by its SRV
// records, else by its name - must lead to an address the domain itself is
// reached at, the domain's being known to reach this server.
func xmpp_room_reach(ctx context.Context, domain string) string {
	xmpp_reached_lock.Lock()
	cached, found := xmpp_reached[domain]
	xmpp_reached_lock.Unlock()
	if found && time.Now().Before(cached.until) {
		return cached.reason
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	addresses := func(name string) map[string]bool {
		out := map[string]bool{}
		hosts := []string{name}
		if _, records, err := xmpp_lookup_srv(ctx, "xmpp-server", "tcp", name); err == nil && len(records) > 0 {
			hosts = nil
			for _, r := range records {
				hosts = append(hosts, strings.TrimSuffix(r.Target, "."))
			}
		}
		for _, host := range hosts {
			found, _ := xmpp_lookup_host(ctx, host)
			for _, address := range found {
				out[address] = true
			}
		}
		return out
	}
	var resolved []string
	for address := range addresses(domain) {
		resolved = append(resolved, address)
	}
	ours := map[string]bool{}
	for _, address := range domain_addresses(resolved) {
		ours[address] = true
	}
	reason := "dns"
	for address := range addresses("rooms." + domain) {
		if ours[address] {
			reason = ""
		}
	}
	xmpp_reached_lock.Lock()
	xmpp_reached[domain] = xmpp_reach{reason: reason, until: time.Now().Add(5 * time.Minute)}
	xmpp_reached_lock.Unlock()
	return reason
}

// === Rooms ===

// A conference_config is how a room is set up.
type conference_config struct {
	name        string
	description string
	subject     string
	subjector   string
	persistent  bool
	members     bool
	public      bool
	moderated   bool
	open        bool
	invite      bool
	whois       string
	history     int
	locked      bool
}

// A conference is a room: its address and configuration, the affiliations
// and nicks its people have, who is in it, and the user whose server relays
// it for a group, if any.
type conference struct {
	address      string
	lock         sync.Mutex
	config       conference_config
	affiliations map[string]string
	nicks        map[string]string
	occupants    map[string]*conference_occupant
	relay        string
	// maker is the address that made the room, folded (xmpp_folded): the
	// account whose join made it (conference_open), or the owner it was
	// made for (conference_make); "" for one of a relayed group, and for
	// every room made before the room's maker was kept.
	maker   string
	created bool
	// kept is the seats saved, by session, so a stanza writes only the
	// seats it changes.
	kept map[string]conference_seat
	// asked is the requests passed on from one occupant to another waiting
	// for their answers, by the session asked and the id the room gave it;
	// waiting holds them oldest first, and asking how many each session
	// that asked waits on.
	asked   map[string]*conference_ask
	waiting *list.List
	asking  map[string]int
	// invited is who the room has invited lately and on whose behalf, by
	// the bare address of the invited.
	invited map[string]conference_invitation
}

// A conference_ask is a request the room passed on to an occupant: the
// session that asked, the id it asked under, and when; and where the room
// keeps it.
type conference_ask struct {
	session string
	id      string
	at      time.Time
	key     string
	element *list.Element
}

// The most requests passed on that the room keeps waiting for answers: for
// one session that asked, and in all.
const (
	conference_asking  = 16
	conference_waiting = 512
)

// A conference_invitation is an invitation the room sent: who it was on
// behalf of, and when.
type conference_invitation struct {
	inviter string
	at      time.Time
}

// How long the room waits for an occupant's answer to another's request; how
// long it knows of an invitation it sent, and of how many at most; and the
// most bytes of the reason a decline gives that it passes on.
const (
	conference_answer      = 2 * time.Minute
	conference_invitations = 1000
	conference_remembered  = 7 * 24 * time.Hour
	conference_reason      = 500
)

// A conference_occupant is someone in a room: their nick, their address
// (empty for a Mochi member of a relayed group, whom the member names), each
// of their sessions with the presence it shows, and their role.
type conference_occupant struct {
	nick     string
	bare     string
	member   string
	sessions map[string]string
	latest   string
	role     string
}

var (
	conferences      = map[string]*conference{}
	conferences_lock sync.Mutex
)

// conference_of is a room by its address, loaded on first use, or nil.
func conference_of(address string) *conference {
	address = strings.ToLower(address)
	conferences_lock.Lock()
	defer conferences_lock.Unlock()
	if c := conferences[address]; c != nil {
		return c
	}
	db := networks_database()
	row, _ := db.row("select * from conferences where address=?", address)
	if row == nil {
		return nil
	}
	c := &conference{address: address, affiliations: map[string]string{}, nicks: map[string]string{}, occupants: map[string]*conference_occupant{}, maker: row_string(row, "maker")}
	c.config = conference_config{
		name:        row_string(row, "name"),
		description: row_string(row, "description"),
		subject:     row_string(row, "subject"),
		subjector:   row_string(row, "subjector"),
		persistent:  row_int(row, "persistent") == 1,
		members:     row_int(row, "members") == 1,
		public:      row_int(row, "public") == 1,
		moderated:   row_int(row, "moderated") == 1,
		open:        row_int(row, "open") == 1,
		invite:      row_int(row, "invite") == 1,
		whois:       row_string(row, "whois"),
		history:     int(row_int(row, "history")),
		locked:      row_int(row, "locked") == 1,
	}
	rows, _ := db.rows("select address, affiliation, nick from affiliations where room=?", address)
	for _, r := range rows {
		who := row_string(r, "address")
		c.affiliations[who] = row_string(r, "affiliation")
		if nick := row_string(r, "nick"); nick != "" {
			c.nicks[who] = nick
		}
		// A Mochi member of a relayed group is in the room for as long as it
		// is relayed.
		if member, found := strings.CutPrefix(who, "mochi:"); found {
			c.occupants[row_string(r, "nick")] = &conference_occupant{nick: row_string(r, "nick"), member: member, sessions: map[string]string{}, role: "participant"}
		}
	}
	// Those from other servers are in the room as they were before a
	// restart, which their servers never hear of; a session gone meanwhile
	// leaves when its server answers the room's first stanza with an error.
	// What is saved is what the next change is made against, so a seat not
	// restored goes from the table then.
	c.kept = map[string]conference_seat{}
	seated, _ := db.rows("select address, nick, bare, role, presence from occupants where room=?", address)
	for _, r := range seated {
		session, nick, bare := row_string(r, "address"), row_string(r, "nick"), row_string(r, "bare")
		c.kept[session] = conference_seat{address: session, nick: nick, bare: bare, role: row_string(r, "role"), presence: row_string(r, "presence")}
		if from, err := jid.Parse(session); err != nil || xmpp_local(from.Domainpart()) {
			continue
		}
		o := c.occupants[nick]
		if o == nil {
			o = &conference_occupant{nick: nick, bare: bare, sessions: map[string]string{}, role: row_string(r, "role")}
			c.occupants[nick] = o
		} else if o.bare != bare {
			continue
		}
		o.sessions[session] = row_string(r, "presence")
		o.latest = session
	}
	if b := bridge_of("xmpp:" + address); b != nil {
		c.relay = b.user
	}
	conferences[address] = c
	return c
}

// save keeps the room's configuration, and its maker as it was made: a
// room's maker never changes once kept.
func (c *conference) save() {
	flag := func(value bool) int {
		if value {
			return 1
		}
		return 0
	}
	g := c.config
	networks_database().exec("insert into conferences (address, name, description, subject, subjector, persistent, members, public, moderated, open, invite, whois, history, locked, maker, created, updated) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) on conflict(address) do update set name=excluded.name, description=excluded.description, subject=excluded.subject, subjector=excluded.subjector, persistent=excluded.persistent, members=excluded.members, public=excluded.public, moderated=excluded.moderated, open=excluded.open, invite=excluded.invite, whois=excluded.whois, history=excluded.history, locked=excluded.locked, updated=excluded.updated", c.address, g.name, g.description, g.subject, g.subjector, flag(g.persistent), flag(g.members), flag(g.public), flag(g.moderated), flag(g.open), flag(g.invite), g.whois, g.history, flag(g.locked), c.maker, now(), now())
}

// affiliate gives someone an affiliation with the room, or "none" to take it
// away, keeping the nick they reserve.
func (c *conference) affiliate(who string, affiliation string, nick string) {
	db := networks_database()
	if affiliation == "none" || affiliation == "" {
		delete(c.affiliations, who)
		delete(c.nicks, who)
		db.exec("delete from affiliations where room=? and address=?", c.address, who)
		return
	}
	c.affiliations[who] = affiliation
	if nick != "" {
		c.nicks[who] = nick
	}
	db.exec("insert into affiliations (room, address, affiliation, nick) values (?, ?, ?, ?) on conflict(room, address) do update set affiliation=excluded.affiliation, nick=case when excluded.nick='' then nick else excluded.nick end", c.address, who, affiliation, nick)
}

// affiliation is someone's affiliation with the room.
func (c *conference) affiliation(bare string) string {
	if a := c.affiliations[strings.ToLower(bare)]; a != "" {
		return a
	}
	return "none"
}

// conference_rank orders affiliations, outcasts lowest; 0 is none of them.
func conference_rank(affiliation string) int {
	switch affiliation {
	case "owner":
		return 5
	case "admin":
		return 4
	case "member":
		return 3
	case "none":
		return 2
	case "outcast":
		return 1
	}
	return 0
}

// conference_roles are the roles an occupant may be given; none puts them out.
var conference_roles = []string{"moderator", "participant", "visitor", "none"}

// role is the role an affiliation brings on joining.
func (c *conference) role(affiliation string) string {
	switch {
	case affiliation == "owner" || affiliation == "admin":
		return "moderator"
	case c.config.moderated && affiliation == "none":
		return "visitor"
	}
	return "participant"
}

// conference_open makes a room an account of this server's joins where none
// is: locked until its owner configures it, the account its owner. The room
// is found by others only once it is kept and has its owner: its lock is
// held from before it is entered among the rooms until then. Mochi's own
// sessions make none: they join a room once it is there (xmpp_room_join,
// xmpp_room_create), and a room they keep that is not there ended while they
// were not in it to hear it end (xmpp_room_heard), which joining it again,
// or showing it their presence, would make anew.
func conference_open(address string, by jid.JID) *conference {
	if by.Resourcepart() == xmpp_mochi_resource || xmpp_account_of(by.Bare()) == nil {
		return nil
	}
	room, err := jid.Parse(address)
	if err != nil || room.Localpart() == "" || room.Resourcepart() != "" {
		return nil
	}
	c := &conference{address: strings.ToLower(address), affiliations: map[string]string{}, nicks: map[string]string{}, occupants: map[string]*conference_occupant{}, maker: xmpp_folded(by.Bare().String()), created: true}
	c.config = conference_config{name: room.Localpart(), public: true, whois: "moderators", history: conference_history, locked: true}
	c.lock.Lock()
	defer c.lock.Unlock()
	conferences_lock.Lock()
	if existing := conferences[c.address]; existing != nil {
		conferences_lock.Unlock()
		return existing
	}
	conferences[c.address] = c
	conference_entered(c)
	conferences_lock.Unlock()
	made := false
	defer conference_unmade(c, &made)
	c.save()
	c.affiliate(by.Bare().String(), "owner", "")
	made = true
	return c
}

// conference_unmade takes a room out of the rooms again where making it ended
// before it was kept and owned: a panic in its save or in giving it its
// owner, which the goroutine's guard recovers. Left in, or its saved row left
// to be read back, it would stand ownerless, refusing every join to its
// address until the server restarts. The room was made only where none was
// at the address, so the rows forget drops are its own.
func conference_unmade(c *conference, made *bool) {
	if *made {
		return
	}
	conferences_lock.Lock()
	if conferences[c.address] == c {
		delete(conferences, c.address)
	}
	conferences_lock.Unlock()
	c.forget()
}

// conference_entered is told of each room made here as it is entered among
// the rooms; a variable so tests can look at the room then.
var conference_entered = func(c *conference) {}

// conference_make makes a room for a conversation of a hosted account or a
// relayed group: named, persistent, members only, each address shown to all,
// the account its owner where there is one. Its people are made members by
// their invitations. Its lock is held from before it is entered among the
// rooms until it is kept and has its owner.
func conference_make(address string, name string, owner jid.JID) *conference {
	c := &conference{address: strings.ToLower(address), affiliations: map[string]string{}, nicks: map[string]string{}, occupants: map[string]*conference_occupant{}}
	if owner.Localpart() != "" {
		c.maker = xmpp_folded(owner.Bare().String())
	}
	c.config = conference_config{name: name, persistent: true, members: true, whois: "anyone", history: conference_history}
	c.lock.Lock()
	defer c.lock.Unlock()
	conferences_lock.Lock()
	conferences[c.address] = c
	conference_entered(c)
	conferences_lock.Unlock()
	made := false
	defer conference_unmade(c, &made)
	c.save()
	if owner.Localpart() != "" {
		c.affiliate(owner.Bare().String(), "owner", "")
	}
	made = true
	return c
}

// conference_invite has a room invite someone on another's behalf, making
// them a member of a room only members may join.
func conference_invite(address string, inviter jid.JID, person jid.JID, reason string) {
	c := conference_of(address)
	if c == nil {
		return
	}
	var out conference_outbox
	c.locked(func() { c.invite_send(inviter.Bare().String(), person, reason, &out) })
	out.flush()
}

// locked runs f under the room's lock, released however f ends: a panic
// under guard, as a failed database's must() raises, leaves no room held.
func (c *conference) locked(f func()) {
	c.lock.Lock()
	defer c.lock.Unlock()
	f()
}

// conferences_gone takes an address that is no one's any more, a hosted
// account's that is going, out of every room here: out of each it is in, of
// none, and its kept seats dropped. A room it was the last owner of is given
// to its first admin, or with none ended where it is not relayed. Whoever
// takes the address next comes to these rooms as anyone else does.
func conferences_gone(address string) {
	address = strings.ToLower(address)
	rooms := map[string]bool{}
	rows, _ := networks_database().rows("select room from affiliations where address=? union select room from occupants where bare=?", address, address)
	for _, row := range rows {
		rooms[row_string(row, "room")] = true
	}
	// This server's own sessions are in memory alone.
	conferences_lock.Lock()
	held := make([]*conference, 0, len(conferences))
	for _, c := range conferences {
		held = append(held, c)
	}
	conferences_lock.Unlock()
	for _, c := range held {
		c.locked(func() {
			for _, o := range c.occupants {
				if o.bare == address {
					rooms[c.address] = true
				}
			}
		})
	}
	for room := range rooms {
		c := conference_of(room)
		if c == nil {
			continue
		}
		out := &conference_outbox{relay: c.relay, room: "xmpp:" + c.address}
		gone := false
		c.locked(func() {
			for _, o := range c.sorted() {
				if o.bare == address {
					c.remove(o, out, "321")
				}
			}
			delete(c.invited, address)
			owner := c.affiliation(address) == "owner"
			c.affiliate(address, "none", "")
			ended := false
			if owner && c.owners() == 0 {
				var admins []string
				for who, affiliation := range c.affiliations {
					if affiliation == "admin" && !strings.HasPrefix(who, "mochi:") {
						admins = append(admins, who)
					}
				}
				sort.Strings(admins)
				switch {
				case len(admins) > 0:
					c.affiliate(admins[0], "owner", "")
					c.affiliated(admins[0], "owner", out)
				case c.relay == "":
					c.destroy("", out)
					ended = true
				}
			}
			if !ended {
				c.keep()
			}
			gone = !ended && !c.config.persistent && len(c.occupants) == 0 && !c.created
		})
		if gone {
			c.forget()
		}
		out.flush()
	}
	networks_database().exec("delete from occupants where bare=?", address)
}

// forget drops a room that has gone: its configuration, affiliations and
// history.
func (c *conference) forget() {
	db := networks_database()
	db.exec("delete from conferences where address=?", c.address)
	db.exec("delete from affiliations where room=?", c.address)
	db.exec("delete from chatlog where room=?", c.address)
	db.exec("delete from occupants where room=?", c.address)
	conferences_lock.Lock()
	if conferences[c.address] == c {
		delete(conferences, c.address)
	}
	conferences_lock.Unlock()
}

// A conference_seat is a session from another server in a room, as kept.
type conference_seat struct {
	address  string
	nick     string
	bare     string
	role     string
	presence string
}

// seats are the room's sessions from other servers, by session. This
// server's own are not among them: they join again at start.
func (c *conference) seats() map[string]conference_seat {
	seats := map[string]conference_seat{}
	local := map[string]bool{}
	for _, o := range c.occupants {
		if o.bare == "" {
			continue
		}
		for session, presence := range o.sessions {
			from, err := jid.Parse(session)
			if err != nil {
				continue
			}
			domain := from.Domainpart()
			mine, found := local[domain]
			if !found {
				mine = xmpp_local(domain)
				local[domain] = mine
			}
			if !mine {
				seats[session] = conference_seat{address: session, nick: o.nick, bare: o.bare, role: o.role, presence: presence}
			}
		}
	}
	return seats
}

// keep saves the seats from other servers that have changed since they were
// last saved, together, so a restart cannot put anyone out unseen: their
// servers are never told, so their clients would think themselves still in
// the room and hear nothing more until they joined again.
func (c *conference) keep() {
	seats := c.seats()
	var gone []string
	var changed []conference_seat
	for session := range c.kept {
		if _, found := seats[session]; !found {
			gone = append(gone, session)
		}
	}
	for session, seat := range seats {
		if c.kept[session] != seat {
			changed = append(changed, seat)
		}
	}
	if len(gone) == 0 && len(changed) == 0 {
		return
	}
	failed := func(tx *sql.Tx, err error) {
		if tx != nil {
			tx.Rollback()
		}
		debug("XMPP room %s: occupants not kept: %v", c.address, err)
	}
	tx, err := networks_database().internal.Begin()
	if err != nil {
		failed(nil, err)
		return
	}
	for _, session := range gone {
		if _, err := tx.Exec("delete from occupants where room=? and address=?", c.address, session); err != nil {
			failed(tx, err)
			return
		}
	}
	for _, s := range changed {
		if _, err := tx.Exec("insert or replace into occupants (room, address, nick, bare, role, presence) values (?, ?, ?, ?, ?, ?)", c.address, s.address, s.nick, s.bare, s.role, s.presence); err != nil {
			failed(tx, err)
			return
		}
	}
	if err := tx.Commit(); err != nil {
		failed(nil, err)
		return
	}
	c.kept = seats
}

// === What a room sends ===

// A conference_outbox is what a room sends, routed once the room's lock is
// let go, and what the apps relaying it are told.
type conference_outbox struct {
	stanzas []conference_send
	relay   string
	room    string
	events  []map[string]any
}

type conference_send struct {
	s    *xmpp_stanza
	from jid.JID
	to   jid.JID
}

// add queues a stanza from an address to another.
func (o *conference_outbox) add(s *xmpp_stanza, from string, to string) {
	f, err := jid.Parse(from)
	t, err2 := jid.Parse(to)
	if err == nil && err2 == nil {
		o.stanzas = append(o.stanzas, conference_send{s: s, from: f, to: t})
	}
}

// flush routes what was queued and tells the apps relaying the room.
func (o *conference_outbox) flush() {
	fanout := xmpp_fanout_open()
	for _, send := range o.stanzas {
		fanout.route(send.s, send.from, send.to)
	}
	if o.relay != "" && len(o.events) > 0 {
		if user := user_by_uid(o.relay); user != nil {
			room, events := o.room, o.events
			xmpp_queue(user, func() { bridge_inbound(user, room, events) })
		}
	}
}

// occupant_address is an occupant's address in the room.
func (c *conference) occupant_address(nick string) string {
	return c.address + "/" + nick
}

// session_of is the occupant one of whose sessions an address is.
func (c *conference) session_of(from jid.JID) *conference_occupant {
	for _, o := range c.occupants {
		if _, found := o.sessions[from.String()]; found {
			return o
		}
	}
	return nil
}

// moderator reports whether an occupant is a moderator.
func (o *conference_occupant) moderator() bool {
	return o != nil && o.role == "moderator"
}

// item is the muc#user item describing an occupant to someone: their
// affiliation and role, and their address where the room shows it to them.
func (c *conference) item(o *conference_occupant, to *conference_occupant, role string) string {
	affiliation := "member"
	if o.bare != "" {
		affiliation = c.affiliation(o.bare)
	}
	text := `<item affiliation="` + affiliation + `" role="` + role + `"`
	if o.latest != "" && (c.config.whois == "anyone" || to.moderator() || to == o) {
		text += ` jid="` + xmpp_escape(o.latest) + `"`
	}
	return text + `/>`
}

// presence is an occupant's presence as one occupant is shown it, with the
// status codes given.
func (c *conference) presence(o *conference_occupant, to *conference_occupant, kind string, codes ...string) *xmpp_stanza {
	inner := ""
	if kind == "" {
		inner = o.sessions[o.latest]
	}
	role := o.role
	if kind == "unavailable" {
		role = "none"
	}
	x := `<x xmlns="` + xmpp_ns_muc_user + `">` + c.item(o, to, role)
	for _, code := range codes {
		x += `<status code="` + code + `"/>`
	}
	return xmpp_make("presence", inner+x+`</x>`, "type", kind)
}

// broadcast sends an occupant's presence to everyone in the room, with the
// codes given, the occupant themselves told too with 110.
func (c *conference) broadcast(o *conference_occupant, kind string, out *conference_outbox, codes ...string) {
	for _, other := range c.occupants {
		for session := range other.sessions {
			these := codes
			if other == o {
				these = append(slices.Clone(codes), "110")
			}
			out.add(c.presence(o, other, kind, these...), c.occupant_address(o.nick), session)
		}
	}
}

// statuses are the codes saying what the room is to someone joining it.
func (c *conference) statuses() []string {
	codes := []string{"170"}
	if c.config.whois == "anyone" {
		codes = append(codes, "100")
	}
	return codes
}

// === Presence ===

// xmpp_conference_deliver takes a stanza for the room service: the service's
// own, or a room's, made where an account here joins a room that is not.
func xmpp_conference_deliver(s *xmpp_stanza, from jid.JID, to jid.JID) {
	s.space = xmpp_ns_client
	if to.Localpart() == "" {
		if s.name == "iq" {
			xmpp_answer(s, conference_service_iq(s, to))
		}
		return
	}
	c := conference_of(to.Bare().String())
	if c == nil && s.name == "presence" && to.Resourcepart() != "" && s.get("type") == "" {
		c = conference_open(to.Bare().String(), from)
	}
	if c == nil {
		if s.name != "presence" || s.get("type") == "" {
			xmpp_answer(s, xmpp_failure(s, "item-not-found", "cancel", ""))
		}
		return
	}
	out := &conference_outbox{relay: c.relay, room: "xmpp:" + c.address}
	gone := false
	c.locked(func() {
		switch s.name {
		case "presence":
			c.presence_in(s, from, to, out)
		case "message":
			c.message_in(s, from, to, out)
		case "iq":
			c.iq_in(s, from, to, out)
		}
		c.keep()
		// A room that does not persist goes once the last has left.
		gone = !c.config.persistent && len(c.occupants) == 0 && !c.created
		c.created = false
	})
	if gone {
		c.forget()
	}
	out.flush()
}

// refuse answers a stanza with an error, from the address it went to.
func (c *conference) refuse(s *xmpp_stanza, from jid.JID, to jid.JID, condition string, kind string, out *conference_outbox) {
	if reply := xmpp_failure(s, condition, kind, ""); reply != nil {
		out.add(reply, to.String(), from.String())
	}
}

// presence_in takes presence for the room: joining, changing one's presence
// or nick, leaving, or an error saying a session is gone.
func (c *conference) presence_in(s *xmpp_stanza, from jid.JID, to jid.JID, out *conference_outbox) {
	o := c.session_of(from)
	nick := to.Resourcepart()
	switch s.get("type") {
	case "":
		switch {
		case nick == "":
			c.refuse(s, from, to, "jid-malformed", "modify", out)
		case o == nil:
			c.join(s, from, nick, out)
		case o.nick != nick:
			c.rename(o, from, nick, out)
		case conference_joining(s):
			// A session the room holds joining again, as a client does
			// after its connection drops, or one kept across a restart:
			// it is given the room afresh, or it waits for it in vain.
			c.join(s, from, nick, out)
		default:
			o.sessions[from.String()] = conference_shown(s)
			o.latest = from.String()
			c.broadcast(o, "", out)
		}
	case "unavailable":
		if o != nil {
			c.depart(o, from.String(), out)
		}
	case "error":
		if o != nil {
			c.depart(o, from.String(), out)
		}
	}
}

// conference_joining reports whether a presence asks to join the room.
func conference_joining(s *xmpp_stanza) bool {
	var request struct {
		Join *struct{} `xml:"http://jabber.org/protocol/muc x"`
	}
	s.decode(&request)
	return request.Join != nil
}

// conference_shown is what a presence shows, without what it says to the
// room.
func conference_shown(s *xmpp_stanza) string {
	shown := s.copy()
	shown.strip(func(child *xmpp_child) bool {
		return child.space == xmpp_ns_muc || child.space == xmpp_ns_muc_user
	})
	return shown.inner
}

// join takes someone joining the room under a nick: refused where the room
// is locked to them, they are outcast, it is for members and they are not
// one, or the nick is someone else's. They are told who is in the room, the
// room is told of them, and they are given its history and subject.
func (c *conference) join(s *xmpp_stanza, from jid.JID, nick string, out *conference_outbox) {
	bare := from.Bare().String()
	affiliation := c.affiliation(bare)
	to, _ := jid.Parse(c.occupant_address(nick))
	switch {
	case c.config.locked && affiliation != "owner":
		c.refuse(s, from, to, "item-not-found", "cancel", out)
		return
	case affiliation == "outcast":
		c.refuse(s, from, to, "forbidden", "auth", out)
		return
	case c.config.members && conference_rank(affiliation) < conference_rank("member"):
		c.refuse(s, from, to, "registration-required", "auth", out)
		return
	case len(nick) > 200:
		c.refuse(s, from, to, "jid-malformed", "modify", out)
		return
	}
	existing := c.occupants[nick]
	if existing != nil && existing.bare != bare {
		c.refuse(s, from, to, "conflict", "cancel", out)
		return
	}
	for who, reserved := range c.nicks {
		if reserved == nick && who != bare {
			c.refuse(s, from, to, "conflict", "cancel", out)
			return
		}
	}
	o := existing
	if o == nil {
		o = &conference_occupant{nick: nick, bare: bare, sessions: map[string]string{}, role: c.role(affiliation)}
	}
	o.sessions[from.String()] = conference_shown(s)
	o.latest = from.String()
	viewer := o
	for _, other := range c.occupants {
		if other != o {
			out.add(c.presence(other, viewer, ""), c.occupant_address(other.nick), from.String())
		}
	}
	codes := c.statuses()
	if c.config.locked {
		codes = append(codes, "201")
	}
	// Everyone else sees them as this session shows them, whether they are
	// new to the room or a session of theirs joins again.
	if existing == nil {
		c.occupants[nick] = o
	}
	for _, other := range c.occupants {
		if other == o {
			continue
		}
		for session := range other.sessions {
			out.add(c.presence(o, other, ""), c.occupant_address(nick), session)
		}
	}
	out.add(c.presence(o, o, "", append(codes, "110")...), c.occupant_address(nick), from.String())
	c.history_send(s, from.String(), out)
	subject := xmpp_make("message", `<subject>`+xmpp_escape(c.config.subject)+`</subject>`, "type", "groupchat", "id", uid())
	sender := c.address
	if c.config.subjector != "" {
		sender = c.occupant_address(c.config.subjector)
	}
	out.add(subject, sender, from.String())
}

// history_send gives someone joining the room's latest messages, as many as
// they asked for, or since a moment.
func (c *conference) history_send(s *xmpp_stanza, to string, out *conference_outbox) {
	var request struct {
		History *struct {
			Stanzas *int    `xml:"maxstanzas,attr"`
			Seconds *int    `xml:"seconds,attr"`
			Since   *string `xml:"since,attr"`
			Chars   *int    `xml:"maxchars,attr"`
		} `xml:"http://jabber.org/protocol/muc x>history"`
	}
	s.decode(&request)
	limit := c.config.history
	since := int64(0)
	if h := request.History; h != nil {
		if h.Stanzas != nil {
			limit = min(limit, max(*h.Stanzas, 0))
		}
		if h.Chars != nil && *h.Chars == 0 {
			limit = 0
		}
		if h.Seconds != nil {
			since = now() - int64(max(*h.Seconds, 0))
		}
		if h.Since != nil {
			if stamp, err := time.Parse(time.RFC3339, *h.Since); err == nil {
				since = max(since, stamp.Unix())
			}
		}
	}
	if limit <= 0 {
		return
	}
	rows, _ := networks_database().rows("select nick, stanza, created from chatlog where room=? and created>=? order by id desc limit ?", c.address, since, limit)
	for i := len(rows) - 1; i >= 0; i-- {
		message, err := xmpp_parse(row_string(rows[i], "stanza"))
		if err != nil {
			continue
		}
		message.inner += `<delay xmlns="` + xmpp_ns_delay + `" from="` + xmpp_escape(c.address) + `" stamp="` + time.Unix(row_int(rows[i], "created"), 0).UTC().Format(time.RFC3339) + `"/>`
		out.add(message, c.occupant_address(row_string(rows[i], "nick")), to)
	}
}

// rename takes an occupant changing their nick: refused where it is someone
// else's, or where they are in the room in more than one session.
func (c *conference) rename(o *conference_occupant, from jid.JID, nick string, out *conference_outbox) {
	to, _ := jid.Parse(c.occupant_address(nick))
	s := xmpp_make("presence", "", "from", from.String(), "to", to.String())
	taken := c.occupants[nick] != nil
	for who, reserved := range c.nicks {
		taken = taken || (reserved == nick && who != o.bare)
	}
	if taken || len(o.sessions) > 1 || len(nick) > 200 {
		c.refuse(s, from, to, "conflict", "cancel", out)
		return
	}
	for _, other := range c.occupants {
		for session := range other.sessions {
			p := c.presence(o, other, "unavailable", "303")
			p.inner = strings.Replace(p.inner, `<item `, `<item nick="`+xmpp_escape(nick)+`" `, 1)
			if other == o {
				p.inner = strings.Replace(p.inner, `</x>`, `<status code="110"/></x>`, 1)
			}
			out.add(p, c.occupant_address(o.nick), session)
		}
	}
	delete(c.occupants, o.nick)
	o.nick = nick
	c.occupants[nick] = o
	c.broadcast(o, "", out)
}

// depart takes a session leaving the room; the occupant leaves with their
// last.
func (c *conference) depart(o *conference_occupant, session string, out *conference_outbox, codes ...string) {
	if len(o.sessions) > 1 {
		delete(o.sessions, session)
		out.add(c.presence(o, o, "unavailable", append(codes, "110")...), c.occupant_address(o.nick), session)
		if o.latest == session {
			for other := range o.sessions {
				o.latest = other
			}
		}
		return
	}
	c.broadcast(o, "unavailable", out, codes...)
	delete(c.occupants, o.nick)
}

// remove puts an occupant out of the room for a reason the codes give: put
// out (307), banned (301), no longer a member (321), the room for members
// only (322), or its end (332).
func (c *conference) remove(o *conference_occupant, out *conference_outbox, codes ...string) {
	c.broadcast(o, "unavailable", out, codes...)
	delete(c.occupants, o.nick)
}

// === Messages ===

// message_in takes a message for the room: one to everyone, the subject, an
// invitation, a private message to one occupant, or an error saying a
// session is gone.
func (c *conference) message_in(s *xmpp_stanza, from jid.JID, to jid.JID, out *conference_outbox) {
	o := c.session_of(from)
	kind := s.get("type")
	if kind == "error" {
		if o != nil {
			c.depart(o, from.String(), out)
		}
		return
	}
	if nick := to.Resourcepart(); nick != "" {
		target := c.occupants[nick]
		switch {
		case o == nil:
			c.refuse(s, from, to, "not-acceptable", "modify", out)
		case kind == "groupchat":
			c.refuse(s, from, to, "bad-request", "modify", out)
		case target == nil:
			c.refuse(s, from, to, "item-not-found", "cancel", out)
		case target.bare == "":
			c.refuse(s, from, to, "service-unavailable", "cancel", out)
		default:
			private := s.copy()
			private.inner += `<x xmlns="` + xmpp_ns_muc_user + `"/>`
			for session := range target.sessions {
				out.add(private.copy(), c.occupant_address(o.nick), session)
			}
		}
		return
	}
	if kind != "groupchat" {
		c.invitation_in(s, from, to, out)
		return
	}
	switch {
	case o == nil:
		c.refuse(s, from, to, "not-acceptable", "modify", out)
		return
	case o.role == "visitor":
		c.refuse(s, from, to, "forbidden", "auth", out)
		return
	}
	var m xmpp_message
	if s.decode(&m) != nil {
		return
	}
	if m.Subject != nil && strings.TrimSpace(m.Body) == "" {
		if !o.moderator() && !c.config.open {
			c.refuse(s, from, to, "forbidden", "auth", out)
			return
		}
		c.config.subject = text_cut(strings.TrimSpace(*m.Subject), 1000)
		c.config.subjector = o.nick
		c.save()
		for _, other := range c.occupants {
			for session := range other.sessions {
				out.add(xmpp_make("message", `<subject>`+xmpp_escape(c.config.subject)+`</subject>`, "type", "groupchat", "id", uid()), c.occupant_address(o.nick), session)
			}
		}
		return
	}
	c.say(o, s, &m, out)
}

// say sends an occupant's message to everyone in the room, themselves too,
// with the id the room gives it, keeping it where it is one the archive
// keeps; a relayed room's apps are told what someone from XMPP said. A time
// the sender claims for it is taken out: a message to the room is sent now,
// and only the room stamps its history.
func (c *conference) say(o *conference_occupant, s *xmpp_stanza, m *xmpp_message, out *conference_outbox) string {
	archive := uid()
	message := s.copy()
	message.set("from", "")
	message.set("to", "")
	message.strip(func(child *xmpp_child) bool {
		return (child.space == xmpp_ns_delay && child.name == "delay") || (child.space == "jabber:x:delay" && child.name == "x")
	})
	xmpp_stanza_id(message, c.address, archive)
	if conference_keeps(m) {
		c.log(archive, o.nick, o.bare, message)
	}
	for _, other := range c.occupants {
		for session := range other.sessions {
			out.add(message.copy(), c.occupant_address(o.nick), session)
		}
	}
	if c.relay != "" && o.bare != "" {
		sender, _ := jid.Parse(c.occupant_address(o.nick))
		for _, event := range xmpp_events(m, nil, sender, "xmpp:"+c.address, "xmpp:"+o.bare, o.nick, archive, false) {
			event["from"] = "xmpp:" + o.bare
			out.events = append(out.events, event)
		}
	}
	return archive
}

// log keeps a message in the room's history under the id the room gave it,
// and lets go of those past the most it keeps.
func (c *conference) log(archive string, nick string, sender string, message *xmpp_stanza) {
	db := networks_database()
	db.exec("insert into chatlog (room, archive, nick, sender, stanza, created) values (?, ?, ?, ?, ?, ?)", c.address, archive, nick, sender, message.text(xmpp_ns_client), now())
	db.exec("delete from chatlog where room=? and id<=(select id from chatlog where room=? order by id desc limit 1 offset ?)", c.address, c.address, conference_kept)
}

// conference_keeps reports whether the room keeps a message: one with
// content, or one changing another - a correction, a withdrawal, a reaction.
func conference_keeps(m *xmpp_message) bool {
	return strings.TrimSpace(m.Body) != "" || m.encrypted() || len(m.Links) > 0 || m.Replace != nil || m.Retract != nil || m.Fasten != nil || m.Reactions != nil
}

// invitation_in takes a message to the room itself: an invitation an
// occupant sends through it, made a member where the room is for members, or
// someone declining one, passed to who invited them where the room invited
// them on that one's behalf, or where they are a member of a room for
// members and the one they decline to is in the room or of it.
func (c *conference) invitation_in(s *xmpp_stanza, from jid.JID, to jid.JID, out *conference_outbox) {
	var request struct {
		User *struct {
			Invites []struct {
				To     string `xml:"to,attr"`
				Reason string `xml:"reason"`
			} `xml:"invite"`
			Decline *struct {
				To     string `xml:"to,attr"`
				Reason string `xml:"reason"`
			} `xml:"decline"`
		} `xml:"http://jabber.org/protocol/muc#user x"`
	}
	if s.decode(&request) != nil || request.User == nil {
		return
	}
	if d := request.User.Decline; d != nil {
		inviter, err := jid.Parse(d.To)
		if err != nil || !c.declinable(from, inviter) {
			return
		}
		out.add(xmpp_make("message", `<x xmlns="`+xmpp_ns_muc_user+`"><decline from="`+xmpp_escape(from.Bare().String())+`"><reason>`+xmpp_escape(text_cut(d.Reason, conference_reason))+`</reason></decline></x>`, "id", uid()), c.address, inviter.String())
		return
	}
	o := c.session_of(from)
	if o == nil {
		c.refuse(s, from, to, "not-acceptable", "modify", out)
		return
	}
	affiliation := c.affiliation(o.bare)
	if c.config.members && conference_rank(affiliation) < conference_rank("admin") && !c.config.invite {
		c.refuse(s, from, to, "forbidden", "auth", out)
		return
	}
	for _, invite := range request.User.Invites {
		person, err := jid.Parse(invite.To)
		if err != nil {
			continue
		}
		c.invite_send(o.bare, person, invite.Reason, out)
	}
}

// invitation keeps that the room invited someone on another's behalf, for
// as long as the room remembers its invitations, the oldest let go past the
// most it keeps.
func (c *conference) invitation(invited string, inviter string) {
	if c.invited == nil {
		c.invited = map[string]conference_invitation{}
	}
	oldest := ""
	for who, i := range c.invited {
		if time.Since(i.at) >= conference_remembered {
			delete(c.invited, who)
		} else if oldest == "" || i.at.Before(c.invited[oldest].at) {
			oldest = who
		}
	}
	if _, found := c.invited[invited]; !found && len(c.invited) >= conference_invitations && oldest != "" {
		delete(c.invited, oldest)
	}
	c.invited[invited] = conference_invitation{inviter: inviter, at: time.Now()}
}

// declinable reports whether someone may decline through the room an
// invitation from another: the room invited them on that one's behalf, or
// the room is for members, they are one, and the other is in the room or of
// it.
func (c *conference) declinable(from jid.JID, inviter jid.JID) bool {
	target := strings.ToLower(inviter.Bare().String())
	if target == c.address {
		return false
	}
	invitation, found := c.invited[strings.ToLower(from.Bare().String())]
	if found && invitation.inviter == target && time.Since(invitation.at) < conference_remembered {
		return true
	}
	if !c.config.members || conference_rank(c.affiliation(from.Bare().String())) < conference_rank("member") {
		return false
	}
	if conference_rank(c.affiliation(target)) >= conference_rank("member") {
		return true
	}
	for _, o := range c.occupants {
		if o.bare == target {
			return true
		}
	}
	return false
}

// invite_send invites someone to the room on another's behalf, making them a
// member where it is for members.
func (c *conference) invite_send(inviter string, person jid.JID, reason string, out *conference_outbox) {
	bare := person.Bare().String()
	if c.config.members && conference_rank(c.affiliation(bare)) < conference_rank("member") {
		c.affiliate(bare, "member", "")
	}
	c.invitation(strings.ToLower(bare), strings.ToLower(inviter))
	inner := `<x xmlns="` + xmpp_ns_muc_user + `"><invite from="` + xmpp_escape(inviter) + `">`
	if reason != "" {
		inner += `<reason>` + xmpp_escape(reason) + `</reason>`
	}
	inner += `</invite></x><x xmlns="jabber:x:conference" jid="` + xmpp_escape(c.address) + `"/>`
	out.add(xmpp_make("message", inner, "id", uid()), c.address, bare)
}

// === Requests ===

// iq_in takes a request for the room, or for one of its occupants, which
// goes to them as from the asker's nick: but an occupant asking after
// themselves is answered (XEP-0410), and a Mochi member's card is the room's
// to give.
func (c *conference) iq_in(s *xmpp_stanza, from jid.JID, to jid.JID, out *conference_outbox) {
	kind := s.get("type")
	o := c.session_of(from)
	space, name := s.child()
	if nick := to.Resourcepart(); nick != "" {
		target := c.occupants[nick]
		if kind == "result" || kind == "error" {
			// An occupant's answer to another's request goes to the session
			// that asked, under the id it asked with; an answer to nothing
			// the room passed on goes nowhere.
			asked, found := c.asked[from.String()+" "+s.get("id")]
			if found {
				c.settle(asked)
			}
			if o != nil && found && c.holds(asked.session) {
				answer := s.copy()
				answer.set("id", asked.id)
				out.add(answer, c.occupant_address(o.nick), asked.session)
			}
			return
		}
		switch {
		case o == nil:
			c.refuse(s, from, to, "not-acceptable", "cancel", out)
		case target == nil:
			c.refuse(s, from, to, "item-not-found", "cancel", out)
		case target == o && space == xmpp_ns_ping:
			out.add(xmpp_result(s, ""), to.String(), from.String())
		case target.bare == "" && space == xmpp_ns_vcard && kind == "get":
			out.add(xmpp_result(s, `<vCard xmlns="vcard-temp"><FN>`+xmpp_escape(target.nick)+`</FN><NICKNAME>`+xmpp_escape(target.nick)+`</NICKNAME></vCard>`), to.String(), from.String())
		case target.bare == "":
			c.refuse(s, from, to, "service-unavailable", "cancel", out)
		default:
			c.ask(s, from, to, o, target, out)
		}
		return
	}
	if kind != "get" && kind != "set" {
		return
	}
	var reply *xmpp_stanza
	switch {
	case space == xmpp_ns_info && name == "query" && kind == "get":
		reply = c.information(s)
	case space == xmpp_ns_items && name == "query" && kind == "get":
		var items strings.Builder
		if c.config.public || o != nil {
			for _, other := range c.sorted() {
				items.WriteString(`<item jid="` + xmpp_escape(c.occupant_address(other.nick)) + `" name="` + xmpp_escape(other.nick) + `"/>`)
			}
		}
		reply = xmpp_result(s, `<query xmlns="`+xmpp_ns_items+`">`+items.String()+`</query>`)
	case space == xmpp_ns_muc_owner && name == "query":
		reply = c.owner_iq(s, from, kind, out)
	case space == xmpp_ns_muc_admin && name == "query":
		reply = c.admin_iq(s, from, o, kind, out)
	case space == xmpp_ns_archive && name == "query":
		reply = c.archive_iq(s, from, o, kind, out)
	case space == xmpp_ns_ping && name == "ping":
		reply = xmpp_result(s, "")
	case space == xmpp_ns_vcard && name == "vCard" && kind == "get":
		reply = xmpp_result(s, `<vCard xmlns="vcard-temp"/>`)
	default:
		reply = xmpp_failure(s, "service-unavailable", "cancel", "")
	}
	if reply != nil {
		out.add(reply, c.address, from.String())
	}
}

// ask passes an occupant's request on to another, as from the asker's nick:
// to the session the target last showed itself from, under an id of the
// room's, by which its answer is taken back to the session that asked. One
// past the most the room keeps waiting, for the asking session or in all, is
// refused for now.
func (c *conference) ask(s *xmpp_stanza, from jid.JID, to jid.JID, o *conference_occupant, target *conference_occupant, out *conference_outbox) {
	session := target.latest
	if _, found := target.sessions[session]; !found {
		session = ""
		for other := range target.sessions {
			session = other
			break
		}
	}
	if session == "" {
		return
	}
	if c.asked == nil {
		c.asked, c.waiting, c.asking = map[string]*conference_ask{}, list.New(), map[string]int{}
	}
	for front := c.waiting.Front(); front != nil && time.Since(front.Value.(*conference_ask).at) > conference_answer; front = c.waiting.Front() {
		c.settle(front.Value.(*conference_ask))
	}
	if c.asking[from.String()] >= conference_asking || len(c.asked) >= conference_waiting {
		c.refuse(s, from, to, "resource-constraint", "wait", out)
		return
	}
	id := uid()
	a := &conference_ask{session: from.String(), id: s.get("id"), at: time.Now(), key: session + " " + id}
	a.element = c.waiting.PushBack(a)
	c.asked[a.key] = a
	c.asking[a.session]++
	request := s.copy()
	request.set("id", id)
	out.add(request, c.occupant_address(o.nick), session)
}

// settle lets go a request passed on, answered or waited for too long.
func (c *conference) settle(a *conference_ask) {
	delete(c.asked, a.key)
	c.waiting.Remove(a.element)
	c.asking[a.session]--
	if c.asking[a.session] <= 0 {
		delete(c.asking, a.session)
	}
}

// holds reports whether a session is in the room.
func (c *conference) holds(session string) bool {
	for _, o := range c.occupants {
		if _, found := o.sessions[session]; found {
			return true
		}
	}
	return false
}

// sorted lists the occupants by nick.
func (c *conference) sorted() []*conference_occupant {
	list := make([]*conference_occupant, 0, len(c.occupants))
	for _, o := range c.occupants {
		list = append(list, o)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].nick < list[j].nick })
	return list
}

// information is what discovery shows of the room: its name and the
// features its configuration makes it, with its description, subject and how
// many are in it.
func (c *conference) information(s *xmpp_stanza) *xmpp_stanza {
	g := c.config
	pick := func(yes bool, a string, b string) string {
		if yes {
			return a
		}
		return b
	}
	features := []string{xmpp_ns_info, xmpp_ns_muc, xmpp_ns_archive, xmpp_ns_sid, "http://jabber.org/protocol/muc#stable_id", "http://jabber.org/protocol/muc#self-ping-optimization", "muc_unsecured",
		pick(g.persistent, "muc_persistent", "muc_temporary"), pick(g.members, "muc_membersonly", "muc_open"), pick(g.moderated, "muc_moderated", "muc_unmoderated"),
		pick(g.whois == "anyone", "muc_nonanonymous", "muc_semianonymous"), pick(g.public, "muc_public", "muc_hidden")}
	var text strings.Builder
	text.WriteString(`<query xmlns="` + xmpp_ns_info + `"><identity category="conference" type="text" name="` + xmpp_escape(g.name) + `"/>`)
	for _, feature := range features {
		text.WriteString(`<feature var="` + feature + `"/>`)
	}
	text.WriteString(`<x xmlns="` + xmpp_ns_forms + `" type="result"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/muc#roominfo</value></field>`)
	text.WriteString(`<field var="muc#roomconfig_roomname"><value>` + xmpp_escape(g.name) + `</value></field>`)
	text.WriteString(`<field var="muc#roominfo_description"><value>` + xmpp_escape(g.description) + `</value></field>`)
	text.WriteString(`<field var="muc#roominfo_subject"><value>` + xmpp_escape(g.subject) + `</value></field>`)
	text.WriteString(`<field var="muc#roominfo_occupants"><value>` + strconv.Itoa(len(c.occupants)) + `</value></field>`)
	text.WriteString(`</x></query>`)
	return xmpp_result(s, text.String())
}

// conference_service_iq answers a request to the room service itself:
// discovery, which lists the rooms it lists publicly, a name for a new room
// (muc#unique), and pings.
func conference_service_iq(s *xmpp_stanza, to jid.JID) *xmpp_stanza {
	kind := s.get("type")
	if kind != "get" && kind != "set" {
		return nil
	}
	space, name := s.child()
	service := strings.ToLower(to.Domainpart())
	switch {
	case space == xmpp_ns_info && name == "query" && kind == "get":
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_info+`"><identity category="conference" type="text" name="Rooms"/><feature var="`+xmpp_ns_info+`"/><feature var="`+xmpp_ns_items+`"/><feature var="`+xmpp_ns_muc+`"/><feature var="`+xmpp_ns_muc_unique+`"/></query>`)
	case space == xmpp_ns_items && name == "query" && kind == "get":
		rows, _ := networks_database().rows("select address, name from conferences where public=1 and persistent=1 and locked=0 and address like ? order by created", "%@"+service)
		var items strings.Builder
		for _, row := range rows {
			items.WriteString(`<item jid="` + xmpp_escape(row_string(row, "address")) + `" name="` + xmpp_escape(row_string(row, "name")) + `"/>`)
		}
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_items+`">`+items.String()+`</query>`)
	case space == xmpp_ns_muc_unique && name == "unique" && kind == "get":
		return xmpp_result(s, `<unique xmlns="`+xmpp_ns_muc_unique+`">`+strings.ToLower(uid())+"@"+xmpp_escape(service)+`</unique>`)
	case space == xmpp_ns_ping && name == "ping":
		return xmpp_result(s, "")
	}
	return xmpp_failure(s, "service-unavailable", "cancel", "")
}

// === Configuration ===

// owner_iq answers an owner configuring the room or ending it: the form, its
// answer - which a locked room is taken as it is by, or ended by cancelling -
// or the room's end.
func (c *conference) owner_iq(s *xmpp_stanza, from jid.JID, kind string, out *conference_outbox) *xmpp_stanza {
	if c.affiliation(from.Bare().String()) != "owner" {
		return xmpp_failure(s, "forbidden", "auth", "")
	}
	if kind == "get" {
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_muc_owner+`">`+c.form()+`</query>`)
	}
	var request struct {
		Query struct {
			Form *struct {
				Type   string `xml:"type,attr"`
				Fields []struct {
					Var    string   `xml:"var,attr"`
					Values []string `xml:"value"`
				} `xml:"field"`
			} `xml:"jabber:x:data x"`
			Destroy *struct {
				Reason string `xml:"reason"`
			} `xml:"destroy"`
		} `xml:"http://jabber.org/protocol/muc#owner query"`
	}
	if s.decode(&request) != nil {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	if d := request.Query.Destroy; d != nil {
		c.destroy(d.Reason, out)
		return xmpp_result(s, "")
	}
	form := request.Query.Form
	if form == nil {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	if form.Type == "cancel" {
		if c.config.locked {
			c.destroy("", out)
		}
		return xmpp_result(s, "")
	}
	if form.Type != "submit" {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	before := c.config
	for _, f := range form.Fields {
		value := ""
		if len(f.Values) > 0 {
			value = strings.TrimSpace(f.Values[0])
		}
		yes := value == "1" || value == "true"
		switch f.Var {
		case "muc#roomconfig_roomname":
			c.config.name = text_cut(value, 200)
		case "muc#roomconfig_roomdesc":
			c.config.description = text_cut(value, 1000)
		case "muc#roomconfig_persistentroom":
			c.config.persistent = yes
		case "muc#roomconfig_membersonly":
			c.config.members = yes
		case "muc#roomconfig_publicroom":
			c.config.public = yes
		case "muc#roomconfig_moderatedroom":
			c.config.moderated = yes
		case "muc#roomconfig_changesubject":
			c.config.open = yes
		case "muc#roomconfig_allowinvites":
			c.config.invite = yes
		case "muc#roomconfig_whois":
			if value == "anyone" || value == "moderators" {
				c.config.whois = value
			}
		case "muc#maxhistoryfetch", "muc#roomconfig_historylength":
			if n, err := strconv.Atoi(value); err == nil && n >= 0 {
				c.config.history = min(n, 200)
			}
		}
	}
	c.config.locked = false
	c.save()
	// A room become for members puts out those who are not.
	if c.config.members && !before.members {
		for _, o := range c.sorted() {
			if o.bare != "" && conference_rank(c.affiliation(o.bare)) < conference_rank("member") {
				c.remove(o, out, "322")
			}
		}
	}
	codes := `<status code="104"/>`
	if before.whois != c.config.whois {
		if c.config.whois == "anyone" {
			codes += `<status code="172"/>`
		} else {
			codes += `<status code="173"/>`
		}
	}
	for _, o := range c.occupants {
		for session := range o.sessions {
			out.add(xmpp_make("message", `<x xmlns="`+xmpp_ns_muc_user+`">`+codes+`</x>`, "type", "groupchat", "id", uid()), c.address, session)
		}
	}
	return xmpp_result(s, "")
}

// form is the room's configuration as a form to fill.
func (c *conference) form() string {
	g := c.config
	flag := func(name string, label string, value bool) string {
		v := "0"
		if value {
			v = "1"
		}
		return `<field var="` + name + `" type="boolean" label="` + label + `"><value>` + v + `</value></field>`
	}
	text := `<x xmlns="` + xmpp_ns_forms + `" type="form"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/muc#roomconfig</value></field>`
	text += `<field var="muc#roomconfig_roomname" type="text-single" label="Name"><value>` + xmpp_escape(g.name) + `</value></field>`
	text += `<field var="muc#roomconfig_roomdesc" type="text-single" label="Description"><value>` + xmpp_escape(g.description) + `</value></field>`
	text += flag("muc#roomconfig_persistentroom", "Persistent", g.persistent)
	text += flag("muc#roomconfig_publicroom", "Listed", g.public)
	text += flag("muc#roomconfig_membersonly", "Members only", g.members)
	text += flag("muc#roomconfig_moderatedroom", "Moderated", g.moderated)
	text += flag("muc#roomconfig_changesubject", "Anyone may change the subject", g.open)
	text += flag("muc#roomconfig_allowinvites", "Members may invite", g.invite)
	text += `<field var="muc#roomconfig_whois" type="list-single" label="Addresses shown to"><value>` + g.whois + `</value><option label="Moderators"><value>moderators</value></option><option label="Anyone"><value>anyone</value></option></field>`
	text += `<field var="muc#maxhistoryfetch" type="text-single" label="Messages given on joining"><value>` + strconv.Itoa(g.history) + `</value></field>`
	return text + `</x>`
}

// conference_endings are the rooms ended whose accounts here are being let go
// of them (xmpp_rooms_ended), for a test to wait on.
var conference_endings sync.WaitGroup

// A conference_end is who a room that ended was of, the accounts here let go
// of it (xmpp_rooms_ended) being those alone: anyone may make a room at an
// address no room is at and end it, and the accounts that kept or bookmarked
// the address for a room that was there before are not its. They are those
// in it as it ended and those whose clients were kept to be put back in it
// (xmpp_unkept), by address, and those Mochi's own sessions joined it for
// between its making and its end - the periods, as a room made and ended
// again at the address before its turn adds its own. An affiliation alone
// makes no one of it, as its owner gives one to whom they like. Nor is an
// account whose own sessions joined a room made at the address since it
// ended (later), whoever it was: that room is not the one that ended.
type conference_end struct {
	addresses map[string]bool
	periods   []conference_period
}

// A conference_period is from when a room was made to when it ended.
type conference_period struct {
	start int64
	end   int64
}

// includes reports whether an account here was of the room that ended, given
// the rooms Mochi's own sessions on it keep, each with when they began
// keeping it (xmpp_kept_since): its address among those, or its own sessions
// keeping the room since a join made while it was there; never its own
// sessions keeping a room made at the address since (later).
func (e *conference_end) includes(a *xmpp_account, room string, kept map[string]int64) bool {
	created, keeps := kept[room]
	if keeps && e.later(room, created) {
		return false
	}
	if e.addresses[xmpp_folded(a.address.String())] {
		return true
	}
	if !keeps {
		return false
	}
	for _, p := range e.periods {
		if created >= p.start && created <= p.end {
			return true
		}
	}
	return false
}

// bookmarks are an account's bookmarks of the room that ended
// (xmpp_bookmarks), to go with it, each as it was read: not one made since a
// room was made at the address after it ended (later), which is of that
// room, as a client that joined it bookmarks it, whatever Mochi's own
// sessions keep.
func (e *conference_end) bookmarks(a *xmpp_account, room string) []xmpp_published {
	var bookmarks []xmpp_published
	for _, b := range xmpp_bookmarks(a, room) {
		if !e.later(room, b.updated) {
			bookmarks = append(bookmarks, b)
		}
	}
	return bookmarks
}

// later reports whether a keeping of a room's address since a moment - Mochi's
// own sessions keeping it, or a bookmark of it made - is of a room made there
// after those that ended: since the making of the room there now, which a
// join of it keeps it from (xmpp_room_keep), or since after each ended. A
// room ended is forgotten before its accounts are let go of it, so a room
// there now was made since. A moment within an ending's second is taken for
// the room there now where there is one, as the time is kept in seconds.
func (e *conference_end) later(room string, created int64) bool {
	if made := conference_made(room); made > 0 && created >= made {
		return true
	}
	if len(e.periods) == 0 {
		return false
	}
	for _, p := range e.periods {
		if created <= p.end {
			return false
		}
	}
	return true
}

// conference_ended are the rooms ended whose accounts here are still to be
// let go of them (xmpp_rooms_ended), each once however often it ended
// meanwhile, and conference_ending whether a goroutine is letting them go
// (conferences_release). One does, every room ended since its last pass in
// one pass over the accounts, so rooms made and ended over and over, or many
// ended at once, neither start a goroutine each nor go over every account
// for each.
var (
	conference_ended      = map[string]*conference_end{}
	conference_ended_lock sync.Mutex
	conference_ending     bool
)

// conference_release has the accounts here that were of a room ended let go
// of it, in turn (conference_ended), starting the goroutine that lets them go
// where none is. A room ended again before its turn adds who it was of.
func conference_release(address string, ending *conference_end) {
	conference_ended_lock.Lock()
	if held := conference_ended[address]; held != nil {
		for who := range ending.addresses {
			held.addresses[who] = true
		}
		held.periods = append(held.periods, ending.periods...)
	} else {
		conference_ended[address] = ending
		conference_endings.Add(1)
	}
	start := !conference_ending
	conference_ending = true
	conference_ended_lock.Unlock()
	if start {
		xmpp_running.Add(1)
		go conferences_release()
	}
}

// conferences_release lets the accounts here go of each room ended
// (conference_release), those ended since its last pass in one pass, until
// none is left.
func conferences_release() {
	defer xmpp_running.Done()
	for {
		conference_ended_lock.Lock()
		ended := conference_ended
		if len(ended) == 0 {
			conference_ending = false
			conference_ended_lock.Unlock()
			return
		}
		conference_ended = map[string]*conference_end{}
		conference_ended_lock.Unlock()
		func() {
			defer conference_endings.Add(-len(ended))
			guard("rooms ended", nil, func() { xmpp_rooms_ended(ended) })
		}()
	}
}

// ending is who the room is of as it ends (conference_end): those in it, and
// the period from its making until now.
func (c *conference) ending() *conference_end {
	e := &conference_end{addresses: map[string]bool{}}
	for _, o := range c.occupants {
		if o.bare != "" {
			e.addresses[xmpp_folded(o.bare)] = true
		}
	}
	end := now()
	start := conference_made(c.address)
	if start == 0 {
		start = end
	}
	e.periods = []conference_period{{start: start, end: end}}
	return e
}

// conference_made is when the room at an address was made here, or 0 where
// none is.
func conference_made(address string) int64 {
	row, _ := networks_database().row("select created from conferences where address=?", strings.ToLower(address))
	if row == nil {
		return 0
	}
	return row_int(row, "created")
}

// conference_belongs reports whether an address belongs to a room of this
// server's by an act of its own: it made the room and owns it still, or is
// in it. An affiliation given counts for nothing, an owner's no more than an
// admin's or member's, as anyone who runs a room can give any of them to an
// address unasked. A room made before its maker was kept (maker "") is
// no one's by its ownership.
func conference_belongs(room string, address string) bool {
	c := conference_of(room)
	if c == nil {
		return false
	}
	folded := xmpp_folded(address)
	belongs := false
	c.locked(func() {
		belongs = c.maker != "" && c.maker == folded && c.affiliation(folded) == "owner"
		for _, o := range c.occupants {
			belongs = belongs || (o.bare != "" && xmpp_folded(o.bare) == folded)
		}
	})
	return belongs
}

// destroy ends the room: everyone in it is told, and it goes, from each
// account here that was of it (conference_end) and kept or bookmarked it
// too (xmpp_rooms_ended), apart from the caller's hold of the room, as that
// goes over every account; another account's bookmark of the address stays,
// as it was not of the room. A client kept to be put back in it as its user's
// quiet is lifted is let go of it here, before the room goes (xmpp_unkept),
// so a quiet lifted meanwhile puts it back in no room made anew. A room that
// does not persist and goes once empty (forget) has not ended so: a client
// that bookmarked it makes it again by joining, as it is meant to. Nor, for
// the accounts' bookmarks and joins, has one never configured
// (conference_open), which none but its owners can join, each told here.
func (c *conference) destroy(reason string, out *conference_outbox) {
	ending := c.ending()
	for _, o := range c.sorted() {
		for session := range o.sessions {
			x := `<x xmlns="` + xmpp_ns_muc_user + `"><item affiliation="none" role="none"/><destroy>`
			if reason != "" {
				x += `<reason>` + xmpp_escape(reason) + `</reason>`
			}
			x += `</destroy><status code="110"/></x>`
			out.add(xmpp_make("presence", x, "type", "unavailable"), c.occupant_address(o.nick), session)
		}
	}
	c.occupants = map[string]*conference_occupant{}
	c.config.persistent = false
	for _, address := range xmpp_unkept(c.address) {
		ending.addresses[address] = true
	}
	c.forget()
	if !c.config.locked {
		conference_release(c.address, ending)
	}
}

// === Affiliations and roles ===

// admin_iq answers lists of the room's people by affiliation or role, and
// changes to them: an affiliation to who may make it - owners any, admins
// those below them - and a role to moderators, as conference_role_allowed
// orders them. Members of a room for members that shows its occupants'
// addresses to all see its members, so they can write to all of them.
func (c *conference) admin_iq(s *xmpp_stanza, from jid.JID, o *conference_occupant, kind string, out *conference_outbox) *xmpp_stanza {
	var request struct {
		Items []struct {
			Affiliation string `xml:"affiliation,attr"`
			Role        string `xml:"role,attr"`
			JID         string `xml:"jid,attr"`
			Nick        string `xml:"nick,attr"`
			Reason      string `xml:"reason"`
		} `xml:"http://jabber.org/protocol/muc#admin query>item"`
	}
	if s.decode(&request) != nil || len(request.Items) == 0 {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	mine := c.affiliation(from.Bare().String())
	if kind == "get" {
		item := request.Items[0]
		var text strings.Builder
		switch {
		case item.Affiliation != "":
			allowed := conference_rank(mine) >= conference_rank("admin") || (c.config.members && c.config.whois == "anyone" && conference_rank(mine) >= conference_rank("member") && item.Affiliation != "outcast")
			if !allowed {
				return xmpp_failure(s, "forbidden", "auth", "")
			}
			var who []string
			for address, affiliation := range c.affiliations {
				if affiliation == item.Affiliation && !strings.HasPrefix(address, "mochi:") {
					who = append(who, address)
				}
			}
			sort.Strings(who)
			for _, address := range who {
				text.WriteString(`<item affiliation="` + item.Affiliation + `" jid="` + xmpp_escape(address) + `"`)
				if nick := c.nicks[address]; nick != "" {
					text.WriteString(` nick="` + xmpp_escape(nick) + `"`)
				}
				text.WriteString(`/>`)
			}
		case item.Role != "":
			if !o.moderator() {
				return xmpp_failure(s, "forbidden", "auth", "")
			}
			for _, other := range c.sorted() {
				if other.role == item.Role {
					text.WriteString(c.item(other, o, other.role))
				}
			}
		default:
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_muc_admin+`">`+text.String()+`</query>`)
	}
	for _, item := range request.Items {
		switch {
		case item.Affiliation != "":
			target, err := jid.Parse(item.JID)
			if err != nil && item.Nick != "" {
				if found := c.occupants[item.Nick]; found != nil && found.bare != "" {
					target, err = jid.Parse(found.bare)
				}
			}
			if err != nil || conference_rank(item.Affiliation) == 0 {
				return xmpp_failure(s, "bad-request", "modify", "")
			}
			bare := target.Bare().String()
			theirs := c.affiliation(bare)
			allowed := mine == "owner" || (mine == "admin" && conference_rank(theirs) < conference_rank("admin") && conference_rank(item.Affiliation) < conference_rank("admin"))
			if !allowed {
				return xmpp_failure(s, "not-allowed", "cancel", "")
			}
			if theirs == "owner" && item.Affiliation != "owner" && c.owners() == 1 {
				return xmpp_failure(s, "conflict", "cancel", "")
			}
			c.affiliate(bare, item.Affiliation, "")
			c.affiliated(bare, item.Affiliation, out)
		case item.Role != "":
			target := c.occupants[item.Nick]
			if target == nil {
				return xmpp_failure(s, "item-not-found", "cancel", "")
			}
			theirs := "member"
			if target.bare != "" {
				theirs = c.affiliation(target.bare)
			}
			if !o.moderator() || !conference_role_allowed(mine, theirs, target, item.Role) {
				return xmpp_failure(s, "not-allowed", "cancel", "")
			}
			if item.Role == "none" {
				c.remove(target, out, "307")
				continue
			}
			target.role = item.Role
			c.broadcast(target, "", out)
		default:
			return xmpp_failure(s, "bad-request", "modify", "")
		}
	}
	return xmpp_result(s, "")
}

// conference_role_allowed reports whether a moderator of one affiliation may
// give an occupant of another a role (XEP-0045 8 and 9): never one who is an
// admin or owner; making a moderator, or a moderator anything but put out, an
// admin's to do; putting out one of no higher affiliation than theirs; taking
// voice from one of lower; giving voice, any moderator's.
func conference_role_allowed(mine string, theirs string, target *conference_occupant, role string) bool {
	admin := conference_rank(mine) >= conference_rank("admin")
	switch {
	case !slices.Contains(conference_roles, role) || conference_rank(theirs) >= conference_rank("admin"):
		return false
	case role == "none":
		return admin || conference_rank(theirs) <= conference_rank(mine)
	case role == "moderator" || target.moderator():
		return admin
	case role == "visitor":
		return admin || conference_rank(theirs) < conference_rank(mine)
	}
	return true
}

// owners counts the room's owners.
func (c *conference) owners() int {
	count := 0
	for _, affiliation := range c.affiliations {
		if affiliation == "owner" {
			count++
		}
	}
	return count
}

// affiliated carries a change of someone's affiliation to who is in the
// room: an outcast is put out, as is someone no longer a member of a room
// for members; anyone else in it is shown with their new affiliation and
// the role it brings.
func (c *conference) affiliated(bare string, affiliation string, out *conference_outbox) {
	for _, o := range c.sorted() {
		if o.bare != bare {
			continue
		}
		switch {
		case affiliation == "outcast":
			c.remove(o, out, "301")
		case c.config.members && conference_rank(affiliation) < conference_rank("member"):
			c.remove(o, out, "321")
		default:
			o.role = c.role(affiliation)
			c.broadcast(o, "", out)
		}
	}
}

// === The archive ===

// archive_iq answers a query of the room's archive, from someone in it or a
// member: each message sent to them, then the answer saying whether the page
// is the last.
func (c *conference) archive_iq(s *xmpp_stanza, from jid.JID, o *conference_occupant, kind string, out *conference_outbox) *xmpp_stanza {
	if kind == "get" {
		return xmpp_archive_form(s)
	}
	if o == nil && conference_rank(c.affiliation(from.Bare().String())) < conference_rank("member") {
		return xmpp_failure(s, "forbidden", "auth", "")
	}
	q, ok := xmpp_archive_query(s)
	if !ok {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	db := networks_database()
	where := "room=?"
	args := []any{c.address}
	if q.start > 0 {
		where += " and created>=?"
		args = append(args, q.start)
	}
	if q.end > 0 {
		where += " and created<=?"
		args = append(args, q.end)
	}
	for _, anchor := range []struct {
		id string
		op string
	}{{q.after, ">"}, {q.before, "<"}} {
		if anchor.id == "" {
			continue
		}
		row, _ := db.row("select id from chatlog where room=? and archive=?", c.address, anchor.id)
		if row == nil {
			return xmpp_failure(s, "item-not-found", "cancel", "")
		}
		where += " and id" + anchor.op + "?"
		args = append(args, row_int(row, "id"))
	}
	order := "asc"
	if q.before != "" || q.last {
		order = "desc"
	}
	rows, _ := db.rows("select archive, nick, stanza, created from chatlog where "+where+" order by id "+order+" limit ?", append(args, q.maximum+1)...)
	complete := len(rows) <= q.maximum
	if !complete {
		rows = rows[:q.maximum]
	}
	if order == "desc" {
		slices.Reverse(rows)
	}
	var items []xmpp_entry
	for _, row := range rows {
		message, err := xmpp_parse(row_string(row, "stanza"))
		if err != nil {
			continue
		}
		message.set("from", c.occupant_address(row_string(row, "nick")))
		items = append(items, xmpp_entry{archive: row_string(row, "archive"), created: row_int(row, "created"), text: message.text(xmpp_ns_client)})
	}
	for _, item := range items {
		out.add(xmpp_make("message", `<result xmlns="`+xmpp_ns_archive+`" queryid="`+xmpp_escape(q.id)+`" id="`+xmpp_escape(item.archive)+`"><forwarded xmlns="`+xmpp_ns_forward+`"><delay xmlns="`+xmpp_ns_delay+`" stamp="`+time.Unix(item.created, 0).UTC().Format(time.RFC3339)+`"/>`+item.text+`</forwarded></result>`), c.address, from.String())
	}
	return xmpp_result(s, xmpp_archive_fin(items, complete))
}

// === Mochi members of a relayed group ===

// seat puts a Mochi member in the room under a nick of their name, the same
// as before where they have one, and answers it; the room is told of them.
func (c *conference) seat(member string, name string, out *conference_outbox) string {
	key := "mochi:" + member
	if nick := c.nicks[key]; nick != "" && c.occupants[nick] != nil {
		return nick
	}
	nick := strings.TrimSpace(name)
	if nick == "" || len(nick) > 200 {
		nick = fingerprint(member)
	}
	if other := c.occupants[nick]; other != nil && other.member != member {
		nick = nick + " (" + fingerprint(member)[:4] + ")"
	}
	c.affiliate(key, "member", nick)
	o := &conference_occupant{nick: nick, member: member, sessions: map[string]string{}, role: "participant"}
	c.occupants[nick] = o
	for _, other := range c.occupants {
		for session := range other.sessions {
			out.add(c.presence(o, other, ""), c.occupant_address(nick), session)
		}
	}
	return nick
}

// seated is a Mochi member's occupant, or nil.
func (c *conference) seated(member string) *conference_occupant {
	if nick := c.nicks["mochi:"+member]; nick != "" {
		if o := c.occupants[nick]; o != nil && o.member == member {
			return o
		}
	}
	return nil
}

// unseat takes a Mochi member out of the room.
func (c *conference) unseat(member string, out *conference_outbox) {
	if o := c.seated(member); o != nil {
		c.broadcast(o, "unavailable", out)
		delete(c.occupants, o.nick)
	}
	c.affiliate("mochi:"+member, "none", "")
}

// speak sends a Mochi member's message to the room, as they are known in it:
// to everyone there from XMPP, with the id the room gives it, which is the
// message's own id too.
func (c *conference) speak(member string, inner string, out *conference_outbox) (string, error) {
	o := c.seated(member)
	if o == nil {
		return "", fmt.Errorf("the member is not in the room")
	}
	s := xmpp_make("message", inner, "type", "groupchat")
	var m xmpp_message
	if s.decode(&m) != nil {
		return "", fmt.Errorf("invalid message")
	}
	archive := uid()
	s.set("id", archive)
	message := s.copy()
	xmpp_stanza_id(message, c.address, archive)
	if conference_keeps(&m) {
		c.log(archive, o.nick, "", message)
	}
	for _, other := range c.occupants {
		for session := range other.sessions {
			out.add(message.copy(), c.occupant_address(o.nick), session)
		}
	}
	return archive, nil
}
