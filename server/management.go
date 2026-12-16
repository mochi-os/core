// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP sessions across connections
//
// What keeps a client's session whole when its connection is not (the
// federation plan, phase 26). A client bound to a resource is written to by a
// goroutine of its own, so no one waits on a slow client. A client that
// manages its stream (XEP-0198) acknowledges what it has handled, and what it
// has not is kept; where it asked to resume, a connection that breaks leaves
// the resource waiting five minutes for the client to take it up on a new
// stream, with what it missed written again. Its presence stands meanwhile,
// and what comes for it waits. A resource that ends with messages unwritten
// keeps them for the account's next client where no other is online.
//
// A client that says it is inactive (XEP-0352) is spared presence and typing
// until it is active again, and given then the latest presence of each
// contact. A client that registers with a push service (XEP-0357) has its app
// woken, with no content, when a message comes and none of the account's
// clients has a connection to take it.

package main

import (
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"mellium.im/xmpp/jid"
)

const (
	xmpp_ns_management = "urn:xmpp:sm:3"
	xmpp_ns_state      = "urn:xmpp:csi:0"
	xmpp_ns_push       = "urn:xmpp:push:0"
)

// How long a broken connection's resource waits to be resumed.
var xmpp_resume_timeout = 5 * time.Minute

// The most stanzas waiting for a client, written or not, before it is taken
// to have fallen behind, and the most bytes of them and of the presence it is
// spared; how many unacknowledged stanzas prompt the server to ask for an
// acknowledgement; the most presence an inactive client is spared before the
// oldest goes; and the most stanzas of what waited for a client while it was
// away that wait for it at once, leaving the rest of the queue to what comes
// as it happens.
const (
	xmpp_queue_maximum   = 1000
	xmpp_queue_size      = 4 << 20
	xmpp_ask_after       = 5
	xmpp_held_maximum    = 500
	xmpp_backlog_maximum = xmpp_queue_maximum / 4
)

// An xmpp_resource is a client signed in to an account and bound to a
// resource: what it last said of its presence, to whom it sent presence of
// its own, the rooms it joined and is joining, and the archives it is
// querying; what waits to be written to it, and its size with what it is
// spared; whether it takes copies of the account's other messages (carbons);
// and, where it manages its stream, the counts both ways, what it has not
// acknowledged and the token it resumes with; and the hash of the minted
// password its stream signed in with, which ends it when revoked. Its stream
// is nil while it waits to be resumed. Each stanza the client sends is taken
// under its hold (taking), apart from its lock.
type xmpp_resource struct {
	user       *User
	account    string
	password   string
	condition  string
	address    jid.JID
	full       jid.JID
	lock       sync.Mutex
	taking     sync.Mutex
	stream     xmpp_stream
	queue      []xmpp_queued
	writing    int
	size       int
	wake       chan struct{}
	drained    chan struct{}
	done       chan struct{}
	ended      bool
	once       sync.Once
	available  bool
	priority   int
	presence   string
	withheld   bool
	kept       *xmpp_kept
	connection string
	directed   map[string]bool
	rooms      map[string]xmpp_seat
	joining    map[string]xmpp_seat
	lookups    map[string]xmpp_lookup
	carbons    bool
	counting   bool
	managed    bool
	resumable  bool
	token      string
	handled    uint32
	sent       uint32
	acked      uint32
	unacked    []xmpp_queued
	asked      bool
	expiry     *time.Timer
	inactive   bool
	held       []xmpp_held
	// arriving records that what a client coming online should know is being
	// given it (xmpp_arrived), and again that it came online once more
	// meanwhile, so the giving goes round once more rather than beside it.
	arriving bool
	again    bool
	// told is when the account's contacts were last sent the client's
	// presence, and telling the send due once xmpp_presence_interval has
	// passed since (tell); parting is what the client said as it last went
	// unavailable. When the contacts' presence was last asked for it is kept
	// apart from the connection (xmpp_probed).
	told    time.Time
	telling *time.Timer
	parting string
}

// An xmpp_queued is text waiting for a client: a stanza, which stream
// management counts, or an element of the stream itself, one of them the
// answer enabling it, from which the counting starts. A message kept for the
// account while no client was online names its row, which goes once the
// client has it.
type xmpp_queued struct {
	text    string
	stanza  bool
	enable  bool
	offline int64
}

// An xmpp_held is presence an inactive client is spared, by whom it is from.
type xmpp_held struct {
	from string
	text string
}

// An xmpp_seat is a room a client is in, or asks to join: the nick it goes by
// there, as the room last told it, and the password it gave.
type xmpp_seat struct {
	nick     string
	password string
}

// An xmpp_kept is where a client was as its user went quiet (xmpp_quiet), kept
// for the quiet's lifting to put it back (xmpp_reappear): the rooms it was
// in, or asked to join, by address; the addresses it had sent presence of its
// own; and the moment, from which a room's history is asked for.
type xmpp_kept struct {
	rooms    map[string]xmpp_seat
	directed map[string]bool
	since    int64
}

// The bound resources, by account address and resource.
var (
	xmpp_resources      = map[string]map[string]*xmpp_resource{}
	xmpp_resources_lock sync.Mutex
)

// xmpp_resource_new is a resource of an account, not yet bound.
func xmpp_resource_new(user *User, account string, address jid.JID, full jid.JID) *xmpp_resource {
	return &xmpp_resource{user: user, account: account, address: address, full: full, wake: make(chan struct{}, 1), drained: make(chan struct{}, 1), done: make(chan struct{}), connection: "xmpp-" + uid(), directed: map[string]bool{}, rooms: map[string]xmpp_seat{}, joining: map[string]xmpp_seat{}, lookups: map[string]xmpp_lookup{}}
}

// xmpp_password_ended ends every resource whose stream signed in with a minted
// password just revoked, the one waiting to be resumed included: its client is
// told to start again, and its next sign-in is refused.
func xmpp_password_ended(password string) {
	xmpp_resources_lock.Lock()
	var ended []*xmpp_resource
	for _, resources := range xmpp_resources {
		for _, r := range resources {
			r.lock.Lock()
			if r.password == password {
				ended = append(ended, r)
			}
			r.lock.Unlock()
		}
	}
	xmpp_resources_lock.Unlock()
	// Each ends on its own, so a client that has stopped reading neither
	// holds up the revocation nor keeps the others live meanwhile.
	for _, r := range ended {
		go r.end("reset")
	}
}

// xmpp_quiet takes away the presence of each of a user's clients still
// connected, as each going offline would, as the user goes quiet closing
// their account or being restored (user_quiet): nothing of them is published
// from then. Each stays connected; what it sends is refused or goes nowhere
// (xmpp_client_quiet), its presence kept, withheld, and where it was kept
// (keep), for the quiet's lifting to show (xmpp_reappear). A suspended user's
// clients are told gone here too, and then ended (user_suspend). Each is
// taken under its hold, so presence the client sent as the user went quiet
// has gone out before it is told gone.
func xmpp_quiet(uid string) {
	for _, r := range xmpp_resources_user(uid) {
		r.took(func() {
			r.lock.Lock()
			r.withheld = r.withheld || r.available
			r.keep()
			r.lock.Unlock()
			r.unavailable("")
		})
	}
}

// took runs f under the resource's hold, released however f ends: a panic
// in what it routes, as a failed database's must() raises, leaves the client
// able to send.
func (r *xmpp_resource) took(f func()) {
	r.taking.Lock()
	defer r.taking.Unlock()
	f()
}

// keep holds where the client is - the rooms it is in or asks to join, and
// the addresses it sent presence of its own - as its user goes quiet
// (xmpp_quiet), beside what an earlier quiet kept, for the quiet's lifting to
// put it back (rejoin). Taken under the resource's lock.
func (r *xmpp_resource) keep() {
	kept := r.keeping()
	for room, seat := range r.joining {
		kept.rooms[room] = seat
	}
	for room, seat := range r.rooms {
		kept.rooms[room] = seat
	}
	for address := range r.directed {
		if target, err := jid.Parse(address); err == nil {
			if _, room := kept.rooms[target.Bare().String()]; room {
				continue
			}
		}
		kept.directed[address] = true
	}
}

// keeping is where the client is kept for its user's quiet to be lifted
// (keep), made the first time, from when a room's history is asked for.
// Taken under the resource's lock.
func (r *xmpp_resource) keeping() *xmpp_kept {
	if r.kept == nil {
		r.kept = &xmpp_kept{rooms: map[string]xmpp_seat{}, directed: map[string]bool{}, since: now()}
	}
	return r.kept
}

// hold keeps a join of a room, or presence of its own to one address, that
// the client sends while its user is quiet (xmpp_withhold), for the quiet's
// lifting to send (rejoin), as where it was when they went quiet is kept
// (keep): a client signed in again while its user is closing joins its rooms
// only now. A join of a room kept takes the place of its seat, the nick and
// password asked for last being those the room is to have, and presence to
// a room kept goes with its join. Taken under the resource's lock.
func (r *xmpp_resource) hold(to jid.JID, joining bool, seat xmpp_seat) {
	kept := r.keeping()
	room := to.Bare().String()
	_, in := kept.rooms[room]
	if !joining {
		if !in && len(kept.directed) < xmpp_directed_maximum {
			kept.directed[to.String()] = true
		}
		return
	}
	if in || len(kept.rooms) < xmpp_directed_maximum {
		kept.rooms[room] = seat
		xmpp_directed_drop(kept.directed, to.Bare())
	}
}

// unkeep forgets a room, and an address, the client says it is unavailable
// to: it is not put back there (rejoin). Taken under the resource's lock.
func (r *xmpp_resource) unkeep(to jid.JID) {
	if r.kept != nil {
		delete(r.kept.rooms, to.Bare().String())
		xmpp_directed_drop(r.kept.directed, to)
	}
}

// xmpp_unkept forgets a room of this server's that has ended, and each
// address in it, for every client kept to be put back where its user's quiet
// took it from (keep): putting it back (rejoin) would make the room anew, or
// pull the client into one someone made at the address since. It runs as the
// room ends (destroy), before a quiet lifted meanwhile can take what is kept
// (xmpp_reappear). An address is the same in any case (xmpp_folded). It
// answers the accounts whose clients were kept in the room, which were of it
// (conference_end).
func xmpp_unkept(room string) []string {
	folded := xmpp_folded(room)
	xmpp_resources_lock.Lock()
	var bound []*xmpp_resource
	for _, resources := range xmpp_resources {
		for _, r := range resources {
			bound = append(bound, r)
		}
	}
	xmpp_resources_lock.Unlock()
	var accounts []string
	for _, r := range bound {
		r.lock.Lock()
		if r.kept != nil {
			for kept := range r.kept.rooms {
				if xmpp_folded(kept) == folded {
					delete(r.kept.rooms, kept)
					accounts = append(accounts, xmpp_folded(r.address.String()))
				}
			}
			for address := range r.kept.directed {
				if target, err := jid.Parse(address); err == nil && target.Bare().String() == folded {
					delete(r.kept.directed, address)
				}
			}
		}
		r.lock.Unlock()
	}
	return accounts
}

// xmpp_directed_drop forgets an address a client sent presence of its own,
// and with a bare address each of its resources, as presence to a bare
// address reaches each of them.
func xmpp_directed_drop(directed map[string]bool, to jid.JID) {
	delete(directed, to.String())
	if to.Resourcepart() != "" {
		return
	}
	for address := range directed {
		if strings.HasPrefix(address, to.String()+"/") {
			delete(directed, address)
		}
	}
}

// xmpp_reappear shows again each of a user's clients still connected as the
// user's quiet is lifted (xmpp_quiet): one whose presence is withheld has the
// last it sent go out as its own does (xmpp_available, which passes over one
// ended since the list was read), the account's contacts asked for theirs
// again; and each is put back in the rooms it was in, and given back to the
// addresses it sent presence of its own (rejoin). Each is taken under its
// hold, and only while the user is not quiet, read afresh, so presence the
// client sends meanwhile is taken after it, and a quiet since keeps it
// withheld.
func xmpp_reappear(uid string) {
	for _, r := range xmpp_resources_user(uid) {
		r.took(func() {
			if user_quiet_now(uid) {
				return
			}
			r.lock.Lock()
			withheld, inner, kept := r.withheld, r.presence, r.kept
			r.withheld, r.kept = false, nil
			r.lock.Unlock()
			a := &xmpp_account{user: r.user, id: r.account, address: r.address}
			if withheld {
				xmpp_available(a, r, xmpp_make("presence", inner))
			}
			if kept != nil {
				r.rejoin(a, kept, inner)
			}
		})
	}
}

// rejoin puts a client back where its user's quiet took it from (keep): each
// room it was in, or asked to join, is joined again under its nick, with the
// password it gave and asking for what the room said since; and each address
// it had sent presence of its own is sent the presence it has now. One it has
// blocked since is passed over, and all of them once the client has ended.
func (r *xmpp_resource) rejoin(a *xmpp_account, kept *xmpp_kept, inner string) {
	history := `<history since="` + time.Unix(kept.since, 0).UTC().Format(time.RFC3339) + `"/>`
	for room, seat := range kept.rooms {
		full, err := jid.Parse(room + "/" + seat.nick)
		if err != nil || xmpp_blocked(a.user, full) {
			continue
		}
		password := ""
		if seat.password != "" {
			password = `<password>` + xmpp_escape(seat.password) + `</password>`
		}
		if !r.returning(full.String(), room, seat) {
			return
		}
		xmpp_returned(r)
		xmpp_route(xmpp_make("presence", `<x xmlns="`+xmpp_ns_muc+`">`+password+history+`</x>`+inner), r.full, full)
		if r.gone(full) {
			return
		}
	}
	for address := range kept.directed {
		target, err := jid.Parse(address)
		if err != nil || xmpp_blocked(a.user, target) {
			continue
		}
		if !r.returning(address, "", xmpp_seat{}) {
			return
		}
		xmpp_returned(r)
		xmpp_route(xmpp_make("presence", inner), r.full, target)
		if r.gone(target) {
			return
		}
	}
}

// xmpp_returned runs once a client's return to an address is recorded
// (returning), before it is sent. It does nothing; a test ends the client
// there, as its end racing the return would.
var xmpp_returned = func(r *xmpp_resource) {}

// gone reports whether the client has ended, and where it has, tells an
// address it returned to that it is gone after all: its end tells each
// address recorded (unavailable), and may have done so before the return was
// sent.
func (r *xmpp_resource) gone(address jid.JID) bool {
	r.lock.Lock()
	ended := r.ended
	r.lock.Unlock()
	if ended {
		xmpp_route(xmpp_make("presence", "", "type", "unavailable"), r.full, address)
	}
	return ended
}

// returning records a client's presence going back to an address, and the
// room it joins again there, as its own would be recorded
// (xmpp_client_presence), and reports false where the client has ended.
func (r *xmpp_resource) returning(address string, room string, seat xmpp_seat) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.ended {
		return false
	}
	if len(r.directed) < xmpp_directed_maximum {
		r.directed[address] = true
	}
	if _, in := r.rooms[room]; room != "" && !in && len(r.joining) < xmpp_directed_maximum {
		r.joining[room] = seat
	}
	return true
}

// xmpp_resources_user lists a user's bound resources, of every account.
func xmpp_resources_user(uid string) []*xmpp_resource {
	xmpp_resources_lock.Lock()
	defer xmpp_resources_lock.Unlock()
	var out []*xmpp_resource
	for _, resources := range xmpp_resources {
		for _, r := range resources {
			if r.user != nil && r.user.UID == uid {
				out = append(out, r)
			}
		}
	}
	return out
}

// xmpp_resources_of lists an account's bound resources.
func xmpp_resources_of(address string) []*xmpp_resource {
	xmpp_resources_lock.Lock()
	defer xmpp_resources_lock.Unlock()
	var out []*xmpp_resource
	for _, r := range xmpp_resources[address] {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].full.String() < out[j].full.String() })
	return out
}

// xmpp_resource_get is an account's bound resource by its name, or nil.
func xmpp_resource_get(address string, resource string) *xmpp_resource {
	xmpp_resources_lock.Lock()
	defer xmpp_resources_lock.Unlock()
	return xmpp_resources[address][resource]
}

// xmpp_live reports whether any of an account's clients has a connection.
func xmpp_live(a *xmpp_account) bool {
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		live := r.stream != nil && !r.ended
		r.lock.Unlock()
		if live {
			return true
		}
	}
	return false
}

// === Writing ===

// send queues a stanza for the client, ending a resource that has let too
// much wait. An inactive client is spared what it can do without.
func (r *xmpp_resource) send(text string) {
	r.enqueue(xmpp_queued{text: text, stanza: true})
}

// enqueue queues a stanza for the client, or spares an inactive one it, and
// reports whether it was taken: not by a resource that has ended, nor by one
// that has let more wait than any client may, which it ends.
func (r *xmpp_resource) enqueue(q xmpp_queued) bool {
	r.lock.Lock()
	if r.ended {
		r.lock.Unlock()
		return false
	}
	spared := r.inactive && r.spare(q.text)
	behind := r.size > xmpp_queue_size
	if !spared {
		behind = behind || len(r.queue)+len(r.unacked) >= xmpp_queue_maximum || r.size+len(q.text) > xmpp_queue_size
	}
	if behind {
		r.lock.Unlock()
		info("XMPP client %s fell behind; closing its stream", r.full)
		r.end("policy-violation")
		return false
	}
	if spared {
		r.lock.Unlock()
		return true
	}
	r.queue = append(r.queue, q)
	r.size += len(q.text)
	r.lock.Unlock()
	r.poke()
	return true
}

// room waits until the client has taken enough of what waits for it that more
// of what waited while it was away may be queued, leaving room for what comes
// as it happens, and reports false where the resource ends meanwhile.
func (r *xmpp_resource) room() bool {
	for {
		r.lock.Lock()
		ended := r.ended
		free := len(r.queue)+r.writing+len(r.unacked) < xmpp_backlog_maximum && r.size < xmpp_queue_size/4
		r.lock.Unlock()
		if ended {
			return false
		}
		if free {
			return true
		}
		select {
		case <-r.drained:
		case <-r.done:
			return false
		}
	}
}

// drain tells what waits for room that the client has taken some.
func (r *xmpp_resource) drain() {
	select {
	case r.drained <- struct{}{}:
	default:
	}
}

// control queues an element of the stream, in order with the stanzas.
func (r *xmpp_resource) control(text string, enable bool) {
	r.lock.Lock()
	if !r.ended {
		r.queue = append(r.queue, xmpp_queued{text: text, enable: enable})
		r.size += len(text)
	}
	r.lock.Unlock()
	r.poke()
}

// poke wakes the writer.
func (r *xmpp_resource) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// writer writes what is queued for the client on one stream until the stream
// breaks or the resource ends. Where the client manages its stream, each
// stanza written is kept until it is acknowledged, and an acknowledgement is
// asked for once enough wait; where it does not, a stanza written is the
// client's, and a message kept for it while it was away goes from the store.
// What it had taken to write when the resource ended, and did not write or
// had no acknowledgement for, is kept as what waited for the resource is.
func (r *xmpp_resource) writer(stream xmpp_stream, broken chan struct{}) {
	for {
		r.lock.Lock()
		if r.stream != stream || r.ended {
			r.lock.Unlock()
			return
		}
		queue := r.queue
		r.queue = nil
		r.writing = len(queue)
		r.lock.Unlock()
		var delivered []int64
		for i, q := range queue {
			if err := stream.write(q.text); err != nil {
				r.lock.Lock()
				ended := r.ended
				if !ended {
					r.queue = append(append([]xmpp_queued{}, queue[i:]...), r.queue...)
				}
				r.writing = 0
				r.lock.Unlock()
				stream.abort()
				xmpp_offline_delivered(r, delivered)
				if ended {
					xmpp_resource_keep(r, queue[i:])
				}
				return
			}
			r.lock.Lock()
			if r.ended {
				managed := r.managed
				r.lock.Unlock()
				left := queue[i+1:]
				if managed && q.stanza {
					left = queue[i:]
				} else if q.offline != 0 {
					delivered = append(delivered, q.offline)
				}
				xmpp_offline_delivered(r, delivered)
				xmpp_resource_keep(r, left)
				return
			}
			r.writing--
			if q.enable {
				r.managed = true
				r.sent, r.acked = 0, 0
				for _, u := range r.unacked {
					r.size -= len(u.text)
				}
				r.unacked = nil
			}
			ask := false
			if q.stanza && r.managed {
				r.unacked = append(r.unacked, q)
				r.sent++
				ask = !r.asked && len(r.unacked) >= xmpp_ask_after
				r.asked = r.asked || ask
			} else {
				r.size -= len(q.text)
				if q.offline != 0 {
					delivered = append(delivered, q.offline)
				}
			}
			r.lock.Unlock()
			r.drain()
			if ask {
				stream.write(`<r xmlns="` + xmpp_ns_management + `"/>`)
			}
		}
		xmpp_offline_delivered(r, delivered)
		select {
		case <-r.wake:
		case <-broken:
			return
		case <-r.done:
			return
		}
	}
}

// === A resource's streams ===

// xmpp_client_run reads a bound client's stream until it ends: the stanzas
// it routes, and what it says of its stream's management and its state. A
// stream that breaks leaves a resumable resource waiting; one that ends
// otherwise ends the resource.
func xmpp_client_run(r *xmpp_resource, stream xmpp_stream) {
	broken := make(chan struct{})
	r.lock.Lock()
	// A resource ended between its binding and here, by a revocation or a
	// newer client taking it, never had this stream to close: it is closed
	// here, as ending it would have.
	if r.ended {
		condition := r.condition
		r.lock.Unlock()
		if condition != "" {
			stream.fail(condition)
		} else {
			stream.close()
		}
		return
	}
	if r.expiry != nil {
		r.expiry.Stop()
		r.expiry = nil
	}
	r.stream = stream
	r.lock.Unlock()
	go r.writer(stream, broken)
	r.poke()
	clean := false
	for {
		stream.deadline(time.Now().Add(xmpp_idle_timeout))
		s, err := stream.next()
		if err != nil {
			// What the stream is ended for ends the resource with it.
			if condition := xmpp_condition_of(err); condition != "" {
				close(broken)
				r.end(condition)
				return
			}
			clean = err == io.EOF
			break
		}
		// A stream open when the owner switches XMPP off carries nothing more:
		// the client is told the service has stopped, and its resource ends.
		if !network_enabled("xmpp") {
			close(broken)
			r.end("system-shutdown")
			return
		}
		switch s.space {
		case xmpp_ns_management:
			r.manage(stream, s)
		case xmpp_ns_state:
			r.state(s.name)
		case xmpp_ns_client:
			switch s.name {
			case "message", "presence", "iq":
				r.lock.Lock()
				if r.counting {
					r.handled++
				}
				r.lock.Unlock()
				xmpp_from_client(r, s)
			}
		}
	}
	close(broken)
	r.detach(stream, clean)
}

// detach is a stream's end: the resource waits to be resumed where the client
// asked for that and the stream broke, and ends otherwise. A stream a newer
// one has taken over from changes nothing.
func (r *xmpp_resource) detach(stream xmpp_stream, clean bool) {
	r.lock.Lock()
	if r.stream != stream || r.ended {
		r.lock.Unlock()
		return
	}
	if clean || !r.resumable {
		r.lock.Unlock()
		r.end("")
		return
	}
	r.stream = nil
	r.expiry = time.AfterFunc(xmpp_resume_timeout, func() { r.end("") })
	r.lock.Unlock()
	stream.abort()
	debug("XMPP client %s waits to be resumed", r.full)
}

// end ends the resource, once: its stream with an error where one is given,
// its presence, and what waited for it, kept for the account's next client.
func (r *xmpp_resource) end(condition string) {
	r.once.Do(func() {
		r.lock.Lock()
		r.ended = true
		r.condition = condition
		stream := r.stream
		r.stream = nil
		if r.expiry != nil {
			r.expiry.Stop()
		}
		pending := append([]xmpp_queued{}, r.unacked...)
		for _, q := range r.queue {
			if q.stanza {
				pending = append(pending, q)
			}
		}
		r.unacked, r.queue, r.held, r.size = nil, nil, nil, 0
		r.lock.Unlock()
		close(r.done)
		// Forgotten before its stream is closed, which may wait on the client;
		// guarded, as it runs on goroutines and timers of its own, and a
		// panic forgetting it still closes the stream.
		guard("XMPP client end", nil, func() { xmpp_resource_end(r, pending) })
		if stream != nil {
			if condition != "" {
				stream.fail(condition)
			} else {
				stream.close()
			}
		}
	})
}

// xmpp_resource_end forgets a client that has ended: its presence goes, to
// the account's contacts and to wherever it sent presence of its own, and the
// messages it was not given are kept (xmpp_resource_keep).
func xmpp_resource_end(r *xmpp_resource, pending []xmpp_queued) {
	xmpp_resources_lock.Lock()
	if xmpp_resources[r.address.String()][r.full.Resourcepart()] == r {
		delete(xmpp_resources[r.address.String()], r.full.Resourcepart())
		if len(xmpp_resources[r.address.String()]) == 0 {
			delete(xmpp_resources, r.address.String())
		}
	}
	xmpp_resources_lock.Unlock()
	r.unavailable("")
	xmpp_offline_release(&xmpp_account{user: r.user, id: r.account, address: r.address}, r)
	xmpp_resource_keep(r, pending)
}

// xmpp_resource_keep keeps the messages a client that has ended was not
// given: for the account's next client where no other is online, else those
// for it alone for the others that did not take a copy. One kept already
// while no client was online stays kept for the next.
func xmpp_resource_keep(r *xmpp_resource, pending []xmpp_queued) {
	if len(pending) == 0 {
		return
	}
	a := &xmpp_account{user: r.user, id: r.account, address: r.address}
	var others []*xmpp_resource
	for _, other := range xmpp_resources_of(r.address.String()) {
		other.lock.Lock()
		online, copies := other.available, other.carbons
		other.lock.Unlock()
		if online && !copies {
			others = append(others, other)
		} else if online {
			others = append(others, nil)
		}
	}
	for _, q := range pending {
		if q.offline != 0 || !q.stanza {
			continue
		}
		text := q.text
		s, err := xmpp_parse(text)
		if err != nil || s.name != "message" || !xmpp_keepable(s) {
			continue
		}
		if len(others) == 0 {
			xmpp_offline_keep(a, s)
			continue
		}
		// One for this client alone goes to the others online, but for those
		// that took a copy; one for the account they had already.
		to, err := jid.Parse(s.get("to"))
		if err != nil || to.Resourcepart() != r.full.Resourcepart() {
			continue
		}
		for _, other := range others {
			if other != nil {
				other.send(text)
			}
		}
	}
}

// xmpp_keepable reports whether a message is one kept for a client that
// missed it: one of a conversation, with content.
func xmpp_keepable(s *xmpp_stanza) bool {
	if kind := s.get("type"); kind != "" && kind != "chat" && kind != "normal" {
		return false
	}
	var m xmpp_message
	if s.decode(&m) != nil || len(m.Carbons) > 0 || len(m.Sent) > 0 || m.Result != nil {
		return false
	}
	return strings.TrimSpace(m.Body) != "" || m.encrypted()
}

// === Stream management ===

// manage takes what a client says of its stream's management: to enable it,
// asking for an acknowledgement, or acknowledging.
func (r *xmpp_resource) manage(stream xmpp_stream, s *xmpp_stanza) {
	switch s.name {
	case "enable":
		r.lock.Lock()
		if r.counting {
			r.lock.Unlock()
			stream.write(`<failed xmlns="` + xmpp_ns_management + `"><unexpected-request xmlns="` + xmpp_ns_stanzas + `"/></failed>`)
			return
		}
		r.counting, r.handled = true, 0
		text := `<enabled xmlns="` + xmpp_ns_management + `"`
		if resume := s.get("resume"); resume == "true" || resume == "1" {
			r.resumable = true
			r.token = random_alphanumeric(24)
			text += ` id="` + r.token + `" resume="true" max="` + strconv.Itoa(int(xmpp_resume_timeout/time.Second)) + `"`
		}
		r.lock.Unlock()
		r.control(text+`/>`, true)
	case "r":
		r.lock.Lock()
		counting, handled := r.counting, r.handled
		r.lock.Unlock()
		if counting {
			stream.write(`<a xmlns="` + xmpp_ns_management + `" h="` + strconv.FormatUint(uint64(handled), 10) + `"/>`)
		}
	case "a":
		h, err := strconv.ParseUint(s.get("h"), 10, 32)
		if err != nil {
			return
		}
		r.lock.Lock()
		count := int(uint32(h) - r.acked)
		if count > len(r.unacked) {
			r.lock.Unlock()
			r.end("undefined-condition")
			return
		}
		delivered := r.handed(count)
		r.acked = uint32(h)
		r.asked = false
		r.lock.Unlock()
		r.drain()
		xmpp_offline_delivered(r, delivered)
	}
}

// handed drops the oldest unacknowledged stanzas, which the client has
// acknowledged, answering the stored messages among them. The lock is held.
func (r *xmpp_resource) handed(count int) []int64 {
	var delivered []int64
	for _, q := range r.unacked[:count] {
		r.size -= len(q.text)
		if q.offline != 0 {
			delivered = append(delivered, q.offline)
		}
	}
	r.unacked = r.unacked[count:]
	return delivered
}

// xmpp_resume takes up a resource waiting to be resumed on a new stream, for
// the account that signed in on it, and answers with what the client last
// handled; what it did not acknowledge is written again. A resource that
// cannot be resumed is refused, and the client binds a new one. The resource
// goes on under the password the new stream signed in with.
func xmpp_resume(x xmpp_stream, user *User, address jid.JID, s *xmpp_stanza, password string) *xmpp_resource {
	token := s.get("previd")
	h, err := strconv.ParseUint(s.get("h"), 10, 32)
	var found *xmpp_resource
	for _, r := range xmpp_resources_of(address.String()) {
		r.lock.Lock()
		match := token != "" && r.token == token && r.resumable && !r.ended && r.user.UID == user.UID
		r.lock.Unlock()
		if match {
			found = r
		}
	}
	if found == nil || err != nil {
		x.write(`<failed xmlns="` + xmpp_ns_management + `"><item-not-found xmlns="` + xmpp_ns_stanzas + `"/></failed>`)
		return nil
	}
	r := found
	r.lock.Lock()
	count := int(uint32(h) - r.acked)
	if count > len(r.unacked) || r.ended {
		r.lock.Unlock()
		x.write(`<failed xmlns="` + xmpp_ns_management + `"><undefined-condition xmlns="` + xmpp_ns_stanzas + `"/></failed>`)
		return nil
	}
	delivered := r.handed(count)
	r.queue = append(append([]xmpp_queued{}, r.unacked...), r.queue...)
	r.unacked = nil
	r.acked, r.sent = uint32(h), uint32(h)
	r.asked = false
	r.password = password
	old := r.stream
	r.stream = nil
	handled := r.handled
	r.lock.Unlock()
	xmpp_offline_delivered(r, delivered)
	if old != nil {
		old.abort()
	}
	// A password revoked since the stream signed in, before revoking it could
	// find the resource under it, is found here.
	if !password_held(password) {
		r.end("")
		x.write(`<failed xmlns="` + xmpp_ns_management + `"><not-authorized xmlns="` + xmpp_ns_stanzas + `"/></failed>`)
		return nil
	}
	x.write(`<resumed xmlns="` + xmpp_ns_management + `" previd="` + xmpp_escape(token) + `" h="` + strconv.FormatUint(uint64(handled), 10) + `"/>`)
	return r
}

// === Client state ===

// state takes a client saying it is active or inactive. Becoming active, it
// is given the presence it was spared.
func (r *xmpp_resource) state(name string) {
	switch name {
	case "inactive":
		r.lock.Lock()
		r.inactive = true
		r.lock.Unlock()
	case "active":
		r.lock.Lock()
		r.inactive = false
		held := r.held
		r.held = nil
		for _, h := range held {
			r.size -= len(h.text)
		}
		r.lock.Unlock()
		for _, h := range held {
			r.send(h.text)
		}
	}
}

// spare reports whether an inactive client can do without a stanza for now:
// presence, of which only each contact's latest is kept for later, counted
// with what waits for it, and typing, which is dropped. The lock is held.
func (r *xmpp_resource) spare(text string) bool {
	if !strings.HasPrefix(text, "<presence") && !strings.HasPrefix(text, "<message") {
		return false
	}
	s, err := xmpp_parse(text)
	if err != nil {
		return false
	}
	if s.name == "presence" {
		if kind := s.get("type"); kind != "" && kind != "unavailable" {
			return false
		}
		from := s.get("from")
		for i, h := range r.held {
			if h.from == from {
				r.size -= len(h.text)
				r.held = append(r.held[:i], r.held[i+1:]...)
				break
			}
		}
		r.held = append(r.held, xmpp_held{from: from, text: text})
		r.size += len(text)
		if len(r.held) > xmpp_held_maximum {
			r.size -= len(r.held[0].text)
			r.held = r.held[1:]
		}
		return true
	}
	var m xmpp_message
	if s.decode(&m) != nil {
		return false
	}
	states := m.Composing != nil || m.Paused != nil || m.Active != nil || m.Inactive != nil || m.Gone != nil
	other := strings.TrimSpace(m.Body) != "" || m.encrypted() || m.Received != nil || m.Marked != nil || m.Displayed != nil || m.Acknowledged != nil || m.Retract != nil || m.Replace != nil || m.Reactions != nil || len(m.Carbons) > 0 || len(m.Sent) > 0 || m.Result != nil || m.Subject != nil || m.Invitation != nil || m.Conference != nil || len(m.Links) > 0
	return states && !other
}

// === Push ===

// The pushes waiting for their service's answer, by id, and when each
// registration was last woken.
var (
	xmpp_pushes      = map[string]xmpp_push{}
	xmpp_pushed      = map[string]time.Time{}
	xmpp_pushes_lock sync.Mutex
)

// The least time between two wakings of one registration.
const xmpp_push_interval = 2 * time.Second

// An xmpp_push is a client's registration with its push service: the service
// and the node it names the client by.
type xmpp_push struct {
	account string
	service string
	node    string
}

// xmpp_push_iq answers a client enabling or disabling push (XEP-0357): the
// service and node kept for the account, with the options its pushes carry,
// or those dropped.
func xmpp_push_iq(a *xmpp_account, s *xmpp_stanza, name string) *xmpp_stanza {
	if s.get("type") != "set" {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	var request struct {
		Enable *struct {
			JID     string `xml:"jid,attr"`
			Node    string `xml:"node,attr"`
			Options *struct {
				Inner string `xml:",innerxml"`
				Type  string `xml:"type,attr"`
			} `xml:"jabber:x:data x"`
		} `xml:"urn:xmpp:push:0 enable"`
		Disable *struct {
			JID  string `xml:"jid,attr"`
			Node string `xml:"node,attr"`
		} `xml:"urn:xmpp:push:0 disable"`
	}
	if s.decode(&request) != nil {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	db := db_user(a.user, "networks")
	defer db.close()
	switch {
	case name == "enable" && request.Enable != nil:
		service, err := jid.Parse(request.Enable.JID)
		node := request.Enable.Node
		if err != nil || node == "" || len(node) > 1024 {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		options := ""
		if o := request.Enable.Options; o != nil {
			if len(o.Inner) > 4096 || o.Type != "submit" {
				return xmpp_failure(s, "bad-request", "modify", "")
			}
			options = `<x xmlns="jabber:x:data" type="submit">` + o.Inner + `</x>`
			if _, err := xmpp_parse(options); err != nil {
				return xmpp_failure(s, "bad-request", "modify", "")
			}
		}
		db.exec("insert into pushes (account, service, node, options, created) values (?, ?, ?, ?, ?) on conflict(account, service, node) do update set options=excluded.options", a.id, service.String(), node, options, now())
	case name == "disable" && request.Disable != nil:
		service, err := jid.Parse(request.Disable.JID)
		if err != nil {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		if request.Disable.Node != "" {
			db.exec("delete from pushes where account=? and service=? and node=?", a.id, service.String(), request.Disable.Node)
		} else {
			db.exec("delete from pushes where account=? and service=?", a.id, service.String())
		}
	default:
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	return xmpp_result(s, "")
}

// xmpp_push_wake wakes the apps of an account's clients registered for push,
// none of which has a connection: a notification with no content but that a
// message came, from the account's own address to each service.
func xmpp_push_wake(a *xmpp_account) {
	rows, _ := db_user_brief(a.user, "networks").rows("select service, node, options from pushes where account=?", a.id)
	for _, row := range rows {
		p := xmpp_push{account: a.id, service: row_string(row, "service"), node: row_string(row, "node")}
		key := p.account + " " + p.service + " " + p.node
		xmpp_pushes_lock.Lock()
		if time.Since(xmpp_pushed[key]) < xmpp_push_interval {
			xmpp_pushes_lock.Unlock()
			continue
		}
		xmpp_pushed[key] = time.Now()
		id := "push-" + uid()
		xmpp_pushes[id] = p
		xmpp_pushes_lock.Unlock()
		service, err := jid.Parse(p.service)
		if err != nil {
			continue
		}
		options := ""
		if text := row_string(row, "options"); text != "" {
			options = `<publish-options>` + text + `</publish-options>`
		}
		inner := `<pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="` + xmpp_escape(p.node) + `"><item><notification xmlns="` + xmpp_ns_push + `"><x xmlns="jabber:x:data" type="form"><field var="FORM_TYPE"><value>urn:xmpp:push:summary</value></field><field var="message-count"><value>1</value></field></x></notification></item></publish>` + options + `</pubsub>`
		xmpp_route(xmpp_make("iq", inner, "type", "set", "id", id), a.address, service)
	}
}

// xmpp_push_answered takes a service's answer to a push: an error stops the
// registration, so a service that no longer knows the client is not woken
// again. It reports whether the stanza was such an answer.
func xmpp_push_answered(a *xmpp_account, s *xmpp_stanza) bool {
	id := s.get("id")
	xmpp_pushes_lock.Lock()
	p, found := xmpp_pushes[id]
	delete(xmpp_pushes, id)
	xmpp_pushes_lock.Unlock()
	if !found || p.account != a.id {
		return false
	}
	if s.get("type") == "error" {
		info("XMPP push to %s for %s refused; stopping it", p.service, a.address)
		db_user_brief(a.user, "networks").exec("delete from pushes where account=? and service=? and node=?", p.account, p.service, p.node)
	}
	return true
}

// xmpp_push_prune drops the pushes no answer came for.
func xmpp_push_prune() {
	xmpp_pushes_lock.Lock()
	defer xmpp_pushes_lock.Unlock()
	for id := range xmpp_pushes {
		delete(xmpp_pushes, id)
	}
	for key, at := range xmpp_pushed {
		if time.Since(at) > time.Hour {
			delete(xmpp_pushed, key)
		}
	}
}
