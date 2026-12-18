// Mochi server: Peer connection lifecycle - connect/disconnect, the reconnect
// backoff manager, the disconnect-hook registry, and the peer-discovery pubsub.
// The registry is peers.go; the reachability silent-cache is
// peer_reachability.go.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	p2p_network "github.com/libp2p/go-libp2p/core/network"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	multiaddr "github.com/multiformats/go-multiaddr"
)

// peers_init registers the built-in peers app and its handlers. Called from
// main_serve, not a package init(): registration has a defined startup
// position.
func peers_init() {
	a := app("peers")
	a.service("peers")
	a.event_anonymous("request", peer_request_event) // Unsigned pubsub broadcast
	a.event_anonymous("publish", peer_publish_event) // Unsigned pubsub broadcast
	a.event_anonymous("record", peer_record_event)   // Unsigned pubsub broadcast; record self-certifies
}

// Reconnection state for a disconnected peer.
type PeerReconnect struct {
	NextRetry int64
	Attempts  int
}

var (
	peer_reconnects     = map[string]PeerReconnect{}
	peer_reconnect_lock = &sync.Mutex{}

	peer_publish_chan = make(chan bool, 1) // buffer-1 so peer_request_event doesn't block on a slow publisher
)

// peer_disconnect_hooks fires once per disconnect, in registration order.
// Subsystems with per-peer state self-register via
// peer_register_disconnect_hook.
var (
	peer_disconnect_hooks      []func(string)
	peer_disconnect_hooks_lock sync.Mutex
)

// peer_register_disconnect_hook adds a callback run on each peer_disconnected.
// Hooks run synchronously on the libp2p disconnect dispatch path, so keep them
// cheap and offload anything expensive.
func peer_register_disconnect_hook(fn func(string)) {
	if fn == nil {
		return
	}
	peer_disconnect_hooks_lock.Lock()
	defer peer_disconnect_hooks_lock.Unlock()
	peer_disconnect_hooks = append(peer_disconnect_hooks, fn)
}

// peer_dials holds, for each peer being dialled, a channel closed when that
// dial ends, so peer_connect_waiting can wait on it. Guarded by peers_lock.
var peer_dials = map[string]chan struct{}{}

// peer_dial makes peer_connect's dial; a variable so tests can hold a dial open.
var peer_dial = net_connect

// peer_dial_wait bounds how long peer_connect_waiting waits on a dial another
// caller started; libp2p bounds the dial itself.
var peer_dial_wait = 30 * time.Second

// peer_connect_waiting is peer_connect for a caller that would rather wait on
// a dial already in flight than be told no at once. Streams a script opens
// together to one server's entities find all but one of them mid-dial, and
// told no, each fell into remote_reach's wait for addresses the peer already
// had: a broadcast for nothing, and a failed open whenever the dial took
// longer than that wait.
// Stops waiting, and answers what the peer's state is then, once ctx ends.
func peer_connect_waiting(ctx context.Context, id string) bool {
	if peer_connect(id) {
		return true
	}
	peers_lock.Lock()
	dialed, dialing := peer_dials[id]
	peers_lock.Unlock()
	if dialing {
		timer := time.NewTimer(peer_dial_wait)
		defer timer.Stop()
		select {
		case <-dialed:
		case <-timer.C:
		case <-ctx.Done():
		}
	}
	peers_lock.Lock()
	defer peers_lock.Unlock()
	return peers[id].state == peer_state_connected
}

// Connect to a peer if possible. Call peer_add_known(), peer_discovered() or
// peer_discovered_address() first. A peer the registry does not hold is
// reachable over a connection libp2p already has to it: one that dialled in
// before its first stream ended, or a stranger a newcomer displaced. Returns
// false at once if a connect is already in flight, so a caller needing "wait
// for the connect" must loop and retry.
func peer_connect(id string) bool {
	if id == net_id {
		return true
	}

	peers_lock.Lock()
	p, found := peers[id]
	if !found {
		peers_lock.Unlock()
		return peer_linked(id)
	}
	switch p.state {
	case peer_state_connected:
		peers_lock.Unlock()
		return true
	case peer_state_connecting:
		peers_lock.Unlock()
		return false // another caller has it; don't race onto net_connect
	}
	p.state = peer_state_connecting
	peers[id] = p
	dialed := make(chan struct{})
	peer_dials[id] = dialed
	addrs := peer_address_strings(p.addresses)
	peers_lock.Unlock()

	// A dial to a peer already connected inbound succeeds without making a
	// connection of this host's own, except with no address to hand the dialer,
	// when the connection is used as it is.
	ok := peer_dial(id, addrs) || peer_linked(id)
	dialled := ok && peer_dialled(id)

	peers_lock.Lock()
	// A peer reset mid-dial (a disconnect, a prune) can have a second dial under
	// way. That dial owns the peer's state and its entry, so its waiters keep
	// waiting on it; this one only marks a connection it made. A peer pruned
	// while it dialled, and not added since, is not put back: the entry would
	// hold no addresses and count against the registry.
	current := peer_dials[id] == dialed
	if current {
		delete(peer_dials, id)
	}
	if p, held := peers[id]; held {
		switch {
		case ok:
			p.state = peer_state_connected
			p.dialled = dialled
		case current:
			p.state = peer_state_disconnected
		}
		peers[id] = p
	}
	close(dialed)
	peers_lock.Unlock()

	if !ok {
		peer_addresses_failed(id)
	}

	if ok {
		peer_refresh_connected_address(id)
		peer_recovered(id)
	}

	return ok
}

// peer_linked reports whether libp2p holds a live connection to the peer, in
// either direction.
func peer_linked(id string) bool {
	pid, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil {
		return false
	}
	return net_me.Network().Connectedness(pid) == p2p_network.Connected
}

// peer_dialled reports whether this host holds a connection to the peer that it
// dialled itself, rather than one the peer opened to it.
func peer_dialled(id string) bool {
	pid, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil {
		return false
	}
	for _, c := range net_me.Network().ConnsToPeer(pid) {
		if c.Stat().Direction == p2p_network.DirOutbound {
			return true
		}
	}
	return false
}

// peer_recovered clears what a peer's absence left behind once it is connected:
// its reconnect probing, its silence, and the deferral of its queued rows.
func peer_recovered(id string) {
	peer_reconnected(id)
	// Clear the silent cache before resurrecting deferred rows, or peer_is_silent
	// short-circuits every resurrected row straight back into deferral.
	peer_mark_reachable(id)
	// Rows deferred by queue_screen while the peer was silent become ready at
	// once, rather than waiting out the deferral with the peer back.
	queue_resurrect_peer(id)
}

// peer_connect_retry dials a peer and, on failure, enrolls it in the reconnect
// manager's backoff probes. Startup dials need this: every other enrollment
// trigger requires having already reached the peer.
func peer_connect_retry(id string) {
	if !peer_connect(id) {
		peer_schedule_reconnect(id)
	}
}

// Refresh the address we actually connected on, recording the success —
// the evidence that protects it from cap eviction and early pruning, and that
// takes the peer out of the strangers admission displaces. Only a connection
// this host dialled is that evidence for an address: the far end of one the
// peer opened says nothing of where it listens. A peer that only dialled in
// stays a stranger (peer_hello).
func peer_refresh_connected_address(id string) {
	pid, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil {
		return
	}

	remote := peer_dialled_address(net_me.Network().ConnsToPeer(pid))
	if remote == nil {
		return
	}

	t := now()
	addr := remote.String() + "/p2p/" + id

	peers_lock.Lock()
	if p, found := peers[id]; found {
		peer_address_insert(&p, addr, t)
		for i, a := range p.addresses {
			if a.Address == addr {
				p.addresses[i].Success = t
				p.addresses[i].Failure = 0
				p.addresses[i].Saved = t
				break
			}
		}
		peers[id] = p
		peer_stranger_remove(id)
	}
	peers_lock.Unlock()

	db := db_open("db/peers.db")
	db.exec_bg("peer connected address", "insert into peers ( id, address, updated, success ) values ( ?, ?, ?, ? ) on conflict ( id, address ) do update set updated=excluded.updated, success=excluded.success, failure=0", id, addr, t, t)
}

// peer_dialled_address is the remote address of the first of conns this host
// dialled whose address may be dialled back (peer_returnable), nil for none.
func peer_dialled_address(conns []p2p_network.Conn) multiaddr.Multiaddr {
	for _, c := range conns {
		if c.Stat().Direction == p2p_network.DirOutbound && peer_returnable(c.RemoteMultiaddr()) {
			return c.RemoteMultiaddr()
		}
	}
	return nil
}

// Peer has become disconnected. It is probed for reconnection only when this
// host has a reason to reach it (peer_reconnect_wanted): libp2p reports every
// peer gone, including those that only ever dialled in, and probing one of
// those costs a dial and a mesh-wide address request every few minutes for a
// server this host never needed.
func peer_disconnected(id string) {
	if id == "" {
		return
	}
	debug("Peer %q disconnected", id)

	dialled := false
	peers_lock.Lock()
	if p, found := peers[id]; found {
		dialled = p.dialled
		p.state = peer_state_disconnected
		peers[id] = p
	}
	peers_lock.Unlock()

	peer_disconnect_hooks_lock.Lock()
	hooks := peer_disconnect_hooks
	peer_disconnect_hooks_lock.Unlock()
	for _, fn := range hooks {
		fn(id)
	}

	if dialled || peer_reconnect_needed(id) {
		peer_schedule_reconnect(id)
	}
}

// peer_reconnect_wanted reports whether this host has a reason to reach a peer:
// the connection it last held was one this host dialled, or something needs the
// peer (peer_reconnect_needed). Only such a peer is probed when it drops, and
// only for such a peer is the mesh asked for its addresses.
func peer_reconnect_wanted(id string) bool {
	peers_lock.Lock()
	dialled := peers[id].dialled
	peers_lock.Unlock()
	return dialled || peer_reconnect_needed(id)
}

// peer_schedule_reconnect adds id to peer_reconnects[] with an initial retry
// delay if not already scheduled; self and empty id are no-ops. Silence is
// durable, so enrollment here is the only path back for a peer never reached.
func peer_schedule_reconnect(id string) {
	if id == "" || id == net_id {
		return
	}
	peer_reconnect_lock.Lock()
	if _, scheduled := peer_reconnects[id]; !scheduled {
		delay := int64(10) + rand.Int64N(5) // 10-14 seconds initial delay with jitter
		peer_reconnects[id] = PeerReconnect{NextRetry: now() + delay, Attempts: 0}
	}
	peer_reconnect_lock.Unlock()
}

// Clear reconnection state for a peer (called when peer connects by any means).
func peer_reconnected(id string) {
	peer_reconnect_lock.Lock()
	delete(peer_reconnects, id)
	peer_reconnect_lock.Unlock()
}

// peer_reconnect_parallel caps concurrent reconnect attempts. Each can block
// for the full libp2p connect timeout (~10s), so serial retries do not scale.
const peer_reconnect_parallel = 20

// Reconnect to disconnected peers with exponential backoff. Per-tick:
// scan peer_reconnects for entries whose NextRetry is due, fire each
// in its own goroutine through a semaphore. Goroutines update
// per-peer backoff state on failure under peer_reconnect_lock.
func peer_reconnect_manager() {
	semaphore := make(chan struct{}, peer_reconnect_parallel)
	for range time.Tick(10 * time.Second) {
		t := now()
		var ready []string

		peer_reconnect_lock.Lock()
		for id, r := range peer_reconnects {
			if r.NextRetry <= t {
				ready = append(ready, id)
			}
		}
		peer_reconnect_lock.Unlock()

		for _, id := range ready {
			semaphore <- struct{}{}
			go func(id string) {
				defer func() { <-semaphore }()
				peer_reconnect_probe(id)
			}(id)
		}
	}
}

// peer_reconnect_probe makes one reconnect attempt for a peer the manager holds.
func peer_reconnect_probe(id string) {
	if peer_connect(id) {
		// A probe that finds the peer connected completes as a reconnect does.
		// peer_connect answers at once for a peer already connected - one
		// connected inbound since, or silenced while its connection stayed up -
		// without the recovery its own dial runs; without it here the peer
		// would stay silent and be probed every tick.
		debug("Peer %q reconnected successfully", id)
		peer_recovered(id)
		return
	}
	// The peer may be unreachable because our addresses for it are stale (or
	// were never known); ask the mesh for fresh ones alongside the backoff
	// probe, for a peer this host has a reason to reach.
	if peer_reconnect_wanted(id) {
		peer_request_addresses(id)
	}
	peer_reconnect_failed(id)
}

// peer_reconnect_attempts_maximum is how many failed probes, about an hour of
// them at the capped backoff, a peer gets before it is let go when nothing
// needs it.
const peer_reconnect_attempts_maximum = 16

// peer_reconnect_failed backs off a failed probe: 10s, 20s, 40s, 80s, 160s,
// then 300s. A peer that has failed peer_reconnect_attempts_maximum probes with
// nothing needing it is let go.
func peer_reconnect_failed(id string) {
	peer_reconnect_lock.Lock()
	r, scheduled := peer_reconnects[id]
	if !scheduled {
		// Reconnected, or let go, while this probe was in flight.
		peer_reconnect_lock.Unlock()
		return
	}
	r.Attempts++
	delay := int64(10) << min(r.Attempts, 5)
	if delay > 300 {
		delay = 300
	}
	delay += rand.Int64N(delay/4 + 1) // 0-25% jitter
	r.NextRetry = now() + delay
	peer_reconnects[id] = r
	peer_reconnect_lock.Unlock()

	if r.Attempts >= peer_reconnect_attempts_maximum && !peer_reconnect_needed(id) {
		peer_reconnect_abandon(id)
	}
}

// peer_reconnect_needed reports whether anything still needs a peer: it is a
// bootstrap peer, it hosts directory entries, or deliveries are queued for it.
// Probing anything else only broadcasts an address request every few minutes
// for a server that is gone. Holding addresses for a peer is no need: the
// address an inbound stream was observed on is held for any peer that opened
// one.
func peer_reconnect_needed(id string) bool {
	if peer_is_bootstrap(id) {
		return true
	}
	if count_rows(db_open("db/directory.db"), "select count(*) from ( select 1 from entries where peer=? limit 1 )", id) > 0 {
		return true
	}
	return count_rows(db_open("db/queue.db"), "select count(*) from ( select 1 from queue where target=? limit 1 )", id) > 0
}

// peer_reconnect_abandon stops probing a peer and forgets its send failures,
// so a delivery queued for it later counts afresh and enrolls it again.
func peer_reconnect_abandon(id string) {
	peer_reconnect_lock.Lock()
	delete(peer_reconnects, id)
	peer_reconnect_lock.Unlock()
	peer_reachability_lock.Lock()
	delete(peer_reachability, id)
	peer_reachability_lock.Unlock()
	debug("Peer %q unreachable after %d probes and nothing needs it; no longer probing", id, peer_reconnect_attempts_maximum)
}

// peers_publish_minimum_interval throttles how often the publish loop
// fires: a flood of peers/request broadcasts naming this server (or a
// burst of local address changes) collapses into one publish per
// interval instead of one per request.
const peers_publish_minimum_interval = 30 * time.Second

// peers_publish_interval is how far apart the publish loop's announcements
// are when nothing asks for one: half of peer_record_relay_maximum_age. A
// record is as fresh as its subject's own clock says its last announcement
// was (peer_record_issued), so a subject whose clock runs slow is relayable
// for that much less of the age after each announcement, and announcing once
// in the whole age would leave even a correct clock no room. At half, a clock
// up to half the age slow, less the time an announcement takes to arrive, is
// always relayable. A relay's flag, kept peer_relay_maximum_age from each
// announcement, has the same room.
const peers_publish_interval = peer_record_relay_maximum_age / 2 * time.Second

// peers_publish_addresses_maximum caps how many addresses one publish carries
// and how many a receiver applies, bounding what a hostile publisher can push
// into receivers' peers.db.
const peers_publish_addresses_maximum = 16

// Publish our identity and dialable addresses to the pubsub: regularly, on
// request, and when our address set changes (net_watch_addresses). This is how
// a server that knows us only by peer id learns where to dial.
func peers_publish() {
	for {
		m := message("", "", "peers", "publish")
		if addresses := net_addresses(); len(addresses) > 0 {
			if len(addresses) > peers_publish_addresses_maximum {
				addresses = addresses[:peers_publish_addresses_maximum]
			}
			m.set("addresses", strings.Join(addresses, ","))
		}
		// The signed record is the authoritative, replay-protected,
		// relayable form of the same addresses; the plain list above
		// stays for receivers that predate it.
		if record := peer_record_announce(); record != "" {
			m.set("record", record)
		}
		// Advertise that we relay so NAT'd peers can reserve a slot, plus
		// our reservation load (0-100) so they prefer a relay with headroom.
		if relay_enabled() {
			m.set("relay", "true")
			m.set("relay/load", itoa(relay_load_percent()))
		}
		if name := peer_names_announce(); name != "" {
			m.set("name", name)
		}
		m.publish(false)

		// The throttle's sleep below is part of the wait for a routine
		// publish, so those are peers_publish_interval apart.
		select {
		case <-peer_publish_chan:
			debug("Peer publish requested")
		case <-time.After(peers_publish_interval - peers_publish_minimum_interval):
			debug("Peer routine publish")
		}
		time.Sleep(peers_publish_minimum_interval)
	}
}

// peers_publish_request nudges the publish loop. Non-blocking — if a
// publish is already pending the second request collapses with it.
func peers_publish_request() {
	select {
	case peer_publish_chan <- true:
	default:
	}
}

// Merge an announcing peer's addresses, preferring its signed record
// (self-certifying, replay-protected) over the plain list (trusted only via the
// StrictSign-verified origin). An empty origin is a direct-stream spoof.
//
// An origin is only a keypair, and one connected peer can publish for any
// number it mints, so its name, relay flag and record are kept only once its
// addresses have made it a peer the registry holds, under the admission rule:
// as a stranger introduced by the neighbour that relayed the publish, all of
// whose strangers share one ceiling (peer_strangers_displace).
func peer_publish_event(e *Event) {
	if e.origin == "" || e.origin == net_id {
		return
	}
	source := peer_source(e, e.origin)

	// Prefer the signed record: self-certifying and replay-protected.
	// Fall back to the plain address list when absent or unverifiable,
	// so peers that predate signed records still publish addresses.
	if !peer_record_apply(e.origin, e.get("record", ""), source, atoi(e.expires, 0)) {
		if announced := e.get("addresses", ""); announced != "" {
			peer_apply_addresses(e.origin, strings.Split(announced, ","), source)
		}
	}
	if !peer_held(e.origin) {
		return
	}

	// Names apply independently of addresses: a publish with no claims from a peer
	// that previously claimed one clears it.
	var names []string
	if n := strings.ToLower(strings.TrimSpace(e.get("name", ""))); n != "" && peer_name_valid(n) {
		names = append(names, n)
	}
	peer_names_apply(e.origin, names)

	// Note whether this peer offers relay, for AutoRelay candidate selection. A
	// false claim fails to grant a reservation; a true one from a hostile peer
	// is why net_relay_candidates prefers the configured relays.
	if e.get("relay", "") == "true" {
		peer_relay_seen(e.origin, int(atoi(e.get("relay/load", "0"), 0)))
	}
}

// peer_source is what introduced a peer an announcement or record names: the
// network of the connection of the neighbour that relayed it, or of the subject
// itself when the event names no neighbour (peer_network), so the identities
// one host mints, whether announcing themselves or relaying each other, share
// one source. A relaying neighbour this host holds no readable connection to is
// its own source; a subject with none shares peer_source_self.
func peer_source(e *Event, subject string) string {
	relayer := e.peer
	if relayer == "" {
		relayer = subject
	}
	if network := peer_network(relayer); network != "" {
		return network
	}
	if relayer == subject {
		return peer_source_self
	}
	return relayer
}

// peer_apply_addresses merges the addresses source gave for a peer through the
// receive-side hygiene shared by direct announcements and relayed records: at
// most peers_publish_addresses_maximum, each one peer_address_valid holds valid
// for the peer, and none relaying through this host.
func peer_apply_addresses(id string, addresses []string, source string) {
	applied := 0
	for _, address := range addresses {
		if applied >= peers_publish_addresses_maximum {
			break
		}
		address = strings.TrimSpace(address)
		if !peer_address_valid(id, address) {
			continue
		}
		// A circuit address relaying through ourselves is dead weight: we hold the
		// direct connection it reserved. It stays valid for every other peer.
		if net_id != "" && strings.Contains(address, "/p2p/"+net_id+"/p2p-circuit") {
			continue
		}
		debug("Peer %q discovered at address %q", id, address)
		peer_introduced(id, address, source)
		applied++
	}
}

// Reply to a peers/request: republish ourselves if it names us, else relay that
// peer's signed record if we hold one. Check the origin first - peers/* only
// arrives over pubsub, so an unverified event must not trigger our announce.
func peer_request_event(e *Event) {
	if e.origin == "" || e.origin == net_id {
		return
	}
	id := e.get("id", "")
	if id == "" {
		return
	}
	if id == net_id {
		peers_publish_request()
		return
	}
	peer_record_relay(id)
}

// A relayed signed record vouches for a third party's addresses. Trust is in
// the record's own signature, so which server carried it is irrelevant - but it
// must have come over pubsub: peers/record is broadcast only, and a direct
// stream would be a second carrier with no rate limit at all. The subject is a
// stranger the relaying neighbour introduced, and its record is kept only once
// the admission rule has taken it into the registry.
func peer_record_event(e *Event) {
	if e.origin == "" || e.origin == net_id {
		return
	}
	id, addresses, sequence, data, ok := peer_record_verify(e.get("record", ""))
	if !ok || id == net_id {
		return
	}
	current := peer_record_current(id, sequence)
	newer := peer_record_newer(id, sequence)
	// A record as new as the one held is that record relayed again. Its
	// addresses still restore a peer this host holds the record of but no
	// longer holds in its registry: the recovery a peers/request asked for.
	if newer || (current && !peer_held(id)) {
		peer_apply_addresses(id, addresses, peer_source(e, e.origin))
	}
	if !peer_held(id) {
		return
	}
	// Only a non-stale answer suppresses our relay: signed records never expire,
	// so a replayed old one would otherwise silence every legitimate relay. Only
	// a peer the registry holds has a record this host could relay.
	if current {
		peer_record_seen(id)
	}
	// Only the subject's own Expires bounds its later refreshes: a third
	// party's says nothing of when the subject last announced.
	expires := int64(0)
	if e.origin == id {
		expires = atoi(e.expires, 0)
	}
	if newer {
		peer_record_store(id, sequence, data, expires)
	} else if e.origin == id {
		// The subject relaying its own record held: as fresh as its own
		// announcement (peer_record_apply). Another's relay refreshes nothing.
		peer_record_refresh(id, sequence, data, expires)
	}
}

// peer_request_addresses broadcasts a peers/request asking a peer to publish
// itself - the recovery path for a peer known only by id or at stale addresses.
// Rate limited per target. Returns whether a request was broadcast.
func peer_request_addresses(id string) bool {
	if id == "" || id == net_id {
		return false
	}
	if !rate_limit_peer_request.allow(id) {
		return false
	}
	debug("Peer %q addresses unknown or unreachable; requesting publish", id)
	message("", "", "peers", "request").set("id", id).publish(false)
	return true
}

// Notify peers of shutdown (best effort). Every open /mochi/2/messages
// Sender gets a `bye` frame on its existing stream, then we wait for
// in-flight to drain (capped by peers_shutdown_drain_timeout) before
// forcing the close.
func peers_shutdown() {
	senders_bye_all(peers_shutdown_drain_timeout)
}

// peers_shutdown_drain_timeout — how long peers_shutdown waits for
// senders' inflight to drain on bye. Long enough for most inflight to
// ack on a healthy link; short enough not to delay shutdown noticeably.
var peers_shutdown_drain_timeout = 5 * time.Second
