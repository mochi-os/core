// Mochi server: Peer registry - identity, addresses, and the peers.db that
// backs the in-memory map. Connection lifecycle is peer_connect.go; the
// silent-cache is peer_reachability.go. libp2p's Peerstore is not the store of
// record: we need a hard per-peer address cap, on-disk persistence, and
// last-seen for pruning.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"cmp"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	p2p_network "github.com/libp2p/go-libp2p/core/network"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	multiaddr "github.com/multiformats/go-multiaddr"
)

// peer_state is the libp2p-level connection state, gated by peers_lock. The
// connecting state stops two callers racing onto net_connect, which runs
// outside the lock because a libp2p connect can block for the full TCP timeout.
type peer_state int

const (
	peer_state_disconnected peer_state = iota
	peer_state_connecting
	peer_state_connected
)

type Peer struct {
	ID        string
	addresses []PeerAddress
	state     peer_state
	// dialled is whether the connection this host last held to the peer was one
	// it dialled itself: a peer it had a reason to reach, so worth reconnecting
	// to when that connection drops.
	dialled bool
}

// PeerAddress tracks an address with usefulness evidence. Dialing hands every
// address to libp2p at once, so failures only accrue peer-wide; per-address
// differentiation comes from successes.
type PeerAddress struct {
	Address string
	Updated int64
	Saved   int64 // last time this address's peers.db row was written; throttles the writes
	Success int64 // last successful connection on this address; 0 = never proven
	Failure int64 // failed dial rounds since the last success
}

// peer_row is the sqlx scan target for peers.db rows — one row per
// (peer, address) tuple. Kept separate from Peer so the in-memory Peer
// struct doesn't carry a singular `Address` field that's only
// meaningful during SQL scanning.
type peer_row struct {
	ID      string
	Address string
	Updated int64
	Success int64
	Failure int64
}

// peer_address_strings extracts address strings from a slice of PeerAddress.
func peer_address_strings(addrs []PeerAddress) []string {
	out := make([]string, len(addrs))
	for i, a := range addrs {
		out[i] = a.Address
	}
	return out
}

const (
	peers_minimum          = 1
	peer_maximum_addresses = 20
	peer_expiry            = 14 * 86400 // addresses unseen this long prune
	// peer_unproven_maximum bounds the strangers the registry holds: peers
	// another host introduced, or that introduced themselves, that this host has
	// not reached by dialling. An announcement is self-signed and a keypair is
	// free, so without a ceiling a flood of minted ids grows `peers` and peers.db
	// at the inbound pubsub rate. At the ceiling a newcomer is still taken, and a
	// stranger gives way (peer_strangers_displace).
	peer_unproven_maximum = 1000
	peer_unproven         = 3 * 86400 // never-successful addresses prune sooner
	// peer_address_maximum bounds the length of an address a remote host
	// supplies. A multiaddr parses at any length (a /dns name has no limit of
	// its own); the longest real transport address, an IPv6 circuit through a
	// relay with both peer ids, is under 200 characters.
	peer_address_maximum = 512
	// peer_save_interval throttles how often one address's peers.db row is
	// rewritten when it is seen again.
	peer_save_interval = 3600
	// peers_dial_maximum is how many of the stored peers, the most recently seen
	// first, are dialled at startup. The rest are loaded and dialled on demand.
	peers_dial_maximum = 100
)

// peer_default_publisher_hardcoded is the fallback publisher peer ID
// when mochi.conf doesn't override [publisher] peer. Yuzu's libp2p id;
// serves the published-app catalogue.
const peer_default_publisher_hardcoded = "12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR" // yuzu

// bootstrap_addresses_hardcoded is the fallback bootstrap list when mochi.conf
// does not set [bootstrap] addresses: comma-separated multiaddrs, each carrying
// /p2p/<peer-id>, in priority order. The 443 entries are the hostile-network
// fallback - QUIC over UDP/443 and WSS over TCP/443 on the project's own name,
// which a firewall cannot tell from HTTPS.
const bootstrap_addresses_hardcoded = "/ip4/51.178.97.142/tcp/1443/p2p/12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR, /ip6/2001:41d0:30f:8e00::1/tcp/1443/p2p/12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR, /ip4/51.178.97.142/udp/443/quic-v1/p2p/12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR, /ip6/2001:41d0:30f:8e00::1/udp/443/quic-v1/p2p/12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR, /ip4/217.182.75.108/tcp/1443/p2p/12D3KooWNihpp7bEMpqhMZT2pBDX6ej4Say4rL7Gw4bd37m5AGaL, /ip6/2001:41d0:601:1100::61f7/tcp/1443/p2p/12D3KooWNihpp7bEMpqhMZT2pBDX6ej4Say4rL7Gw4bd37m5AGaL, /ip4/217.182.75.108/udp/443/quic-v1/p2p/12D3KooWNihpp7bEMpqhMZT2pBDX6ej4Say4rL7Gw4bd37m5AGaL, /ip6/2001:41d0:601:1100::61f7/udp/443/quic-v1/p2p/12D3KooWNihpp7bEMpqhMZT2pBDX6ej4Say4rL7Gw4bd37m5AGaL, /dns/mochi-os.org/tcp/443/tls/ws/p2p/12D3KooWELMRq3U9TrJE2FJs8pcXSQotDrtXwhajTNV2CN7fWdyR"

var (
	// Hardcoded defaults so anything reading these before net_start (tests,
	// package init) sees a usable list; peers_bootstrap_load() replaces them at
	// startup.
	peer_default_publisher                 = peer_default_publisher_hardcoded
	peers_bootstrap                        = bootstrap_addresses_parse(bootstrap_addresses_hardcoded)
	peers                  map[string]Peer = map[string]Peer{}
	peers_lock                             = &sync.Mutex{}
)

// peer_held reports whether this host already knows the peer at all.
func peer_held(id string) bool {
	peers_lock.Lock()
	defer peers_lock.Unlock()
	_, held := peers[id]
	return held
}

// peer_stranger is a held peer nothing has proven: no address of it this host
// dialled has connected, and this host's configuration does not name it.
// source is what introduced it (peer_network): the network of the connection
// an announcement or record came over, or of the peer's own for one that came
// of its own accord, "" for one restored from peers.db - and seen is when the
// registry last took an address for it.
type peer_stranger struct {
	source string
	seen   int64
}

// peer_strangers holds the registry's strangers, and peer_sources how many of
// them each source introduced. Both guarded by peers_lock; every key of
// peer_strangers is a key of peers.
var (
	peer_strangers = map[string]peer_stranger{}
	peer_sources   = map[string]int{}
)

// peer_stranger_add records id as a stranger introduced by source, seen at t.
// Caller holds peers_lock.
func peer_stranger_add(id, source string, t int64) {
	if _, held := peer_strangers[id]; held {
		return
	}
	peer_strangers[id] = peer_stranger{source: source, seen: t}
	peer_sources[source]++
}

// peer_stranger_remove takes id out of the strangers: it is proven, or gone
// from the registry. Caller holds peers_lock.
func peer_stranger_remove(id string) {
	s, held := peer_strangers[id]
	if !held {
		return
	}
	delete(peer_strangers, id)
	if peer_sources[s.source] <= 1 {
		delete(peer_sources, s.source)
	} else {
		peer_sources[s.source]--
	}
}

// peer_source_self is the source of a peer that introduced itself over no
// connection this host can read a network from: all such share one.
const peer_source_self = "self"

// peer_network_address is the source introductions arriving over a connection
// from address are charged to: the IPv4 /24 or IPv6 /56 its IP lies in, so the
// identities one host mints share one source and displace each other
// (peer_strangers_displace). A circuit address names the relay's IP, so the
// peers reaching this host through one relay share a source of their own,
// apart from the relay's direct neighbours; one with no IP is charged to the
// relay's id. "" for an address with neither.
func peer_network_address(address multiaddr.Multiaddr) string {
	relay, circuit := "", false
	for i := range address {
		component := &address[i]
		switch component.Protocol().Code {
		case multiaddr.P_P2P:
			if !circuit {
				relay = component.Value()
			}
		case multiaddr.P_CIRCUIT:
			circuit = true
		}
	}
	network := ""
	for _, protocol := range []int{multiaddr.P_IP4, multiaddr.P_IP6} {
		value, err := address.ValueForProtocol(protocol)
		if err != nil {
			continue
		}
		parsed, err := netip.ParseAddr(value)
		if err != nil {
			break
		}
		parsed = parsed.Unmap().WithZone("")
		bits := 56
		if parsed.Is4() {
			bits = 24
		}
		if prefix, err := parsed.Prefix(bits); err == nil {
			network = prefix.String()
		}
		break
	}
	switch {
	case circuit && network != "":
		return "relay " + network
	case circuit && relay != "":
		return "relay " + relay
	case network != "":
		return "network " + network
	}
	return ""
}

// peer_network is the source introductions arriving from a connected peer are
// charged to: the network of its connection (peer_network_address), "" when
// this host holds no connection to it it can read one from.
func peer_network(id string) string {
	pid, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil {
		return ""
	}
	for _, c := range net_me.Network().ConnsToPeer(pid) {
		if source := peer_network_address(c.RemoteMultiaddr()); source != "" {
			return source
		}
	}
	return ""
}

// peer_network_self is the source of a peer that introduced itself at address:
// the network the address lies in, else that of its connection, else
// peer_source_self.
func peer_network_self(id string, address multiaddr.Multiaddr) string {
	if address != nil {
		if source := peer_network_address(address); source != "" {
			return source
		}
	}
	if source := peer_network(id); source != "" {
		return source
	}
	return peer_source_self
}

// peer_registry_remove takes id out of the registry with its stranger record,
// so every key of peer_strangers stays a key of peers. Caller holds peers_lock.
func peer_registry_remove(id string) {
	delete(peers, id)
	peer_stranger_remove(id)
}

// peer_strangers_displace makes room for a newcomer source introduces once the
// strangers reach peer_unproven_maximum: the least recently seen stranger of
// the source that introduced the most gives way, the newcomer's own source when
// it is tied for the most. Sources are networks (peer_network), so a host
// minting ids, whether announcing each itself or relaying them, displaces only
// its own once it holds more than any other, never the peers other networks
// introduced. None connected or being dialled is displaced; with none to
// displace the newcomer is taken over the ceiling, which the host's connection
// limits then bound. Removes the one displaced from the registry and answers it
// with when it was last seen, "" for none. Caller holds peers_lock.
func peer_strangers_displace(source string) (string, int64) {
	if len(peer_strangers) < peer_unproven_maximum {
		return "", 0
	}

	largest, most := source, peer_sources[source]
	for other, count := range peer_sources {
		if count > most || (count == most && largest != source && other < largest) {
			largest, most = other, count
		}
	}
	victim := peer_strangers_oldest(largest, false)
	if victim == "" {
		victim = peer_strangers_oldest("", true)
	}
	if victim == "" {
		return "", 0
	}
	seen := peer_strangers[victim].seen
	peer_registry_remove(victim)
	return victim, seen
}

// peer_strangers_oldest is the least recently seen stranger source introduced,
// or of every source, that is neither connected nor being dialled. Caller holds
// peers_lock.
func peer_strangers_oldest(source string, every bool) string {
	victim, seen := "", int64(0)
	for id, s := range peer_strangers {
		if !every && s.source != source {
			continue
		}
		if peers[id].state != peer_state_disconnected {
			continue
		}
		if victim == "" || s.seen < seen || (s.seen == seen && id < victim) {
			victim, seen = id, s.seen
		}
	}
	return victim
}

// peer_hello records that a peer completed a /mochi/2 hello with this host,
// either way round: the evidence the relay admits on (peer_greet). It does not
// prove the peer to the registry: a hello costs a minted identity one
// connection, so only an address this host dialled connecting
// (peer_refresh_connected_address) or this host's own configuration
// (peer_add_known) takes a peer out of the strangers. A peer this host needs is
// dialled, and so proven; one that only ever dials in is answered over its own
// connection and needs no registry entry.
func peer_hello(id string) {
	peer_greet(id)
}

// peer_forget drops what was kept of a stranger the registry let go, last seen
// at seen: its peers.db rows, signed record and its relays' suppression,
// announced name and relay flag, none of which is kept for a peer the registry
// does not hold. One taken back since keeps them, and a row written for it
// since is not deleted.
func peer_forget(id string, seen int64) {
	if peer_held(id) {
		return
	}
	debug("Peer %q displaced: holding %d strangers", id, peer_unproven_maximum)
	db := db_open("db/peers.db")
	db.exec_bg("peer displaced", "delete from peers where id=? and updated<=?", id, seen)
	db.exec_bg("peer displaced record", "delete from records where id=?", id)
	peer_records_lock.Lock()
	delete(peer_records, id)
	peer_records_lock.Unlock()
	peer_records_answered_lock.Lock()
	delete(peer_records_answered, id)
	peer_records_answered_lock.Unlock()
	peer_names_apply(id, nil)
	peer_relays_lock.Lock()
	delete(peer_relays, id)
	peer_relays_lock.Unlock()
}

// bootstrap_addresses_parse turns a comma-separated list of multiaddrs
// (each carrying its /p2p/<id> suffix) into a slice of Peer entries,
// grouping addresses that share a peer id. Invalid entries log a
// warning and are skipped. Caller is responsible for shuffling.
func bootstrap_addresses_parse(list string) []Peer {
	parts := strings.Split(list, ",")
	grouped := map[string][]PeerAddress{}
	order := []string{}
	for _, entry := range parts {
		addr := strings.TrimSpace(entry)
		if addr == "" {
			continue
		}
		ma, err := multiaddr.NewMultiaddr(addr)
		if err != nil {
			warn("Bootstrap: invalid multiaddress %q: %v", addr, err)
			continue
		}
		information, err := p2p_peer.AddrInfoFromP2pAddr(ma)
		if err != nil {
			warn("Bootstrap: cannot extract peer id from %q: %v", addr, err)
			continue
		}
		id := information.ID.String()
		if _, seen := grouped[id]; !seen {
			order = append(order, id)
		}
		grouped[id] = append(grouped[id], PeerAddress{Address: addr})
	}
	out := make([]Peer, 0, len(order))
	for _, id := range order {
		out = append(out, Peer{ID: id, addresses: grouped[id]})
	}
	return out
}

// peers_bootstrap_load reloads peers_bootstrap and peer_default_publisher from
// mochi.conf after ini_load, falling back to the hardcoded defaults. Each
// [bootstrap] addresses entry carries its own /p2p/<id>: address and identity.
// net_isolated is [development] isolated: a server that joins no Mochi
// network, neither by its bootstrap peers nor by multicast DNS.
var net_isolated = false

func peers_bootstrap_load() {
	peer_default_publisher = ini_string("publisher", "peer", peer_default_publisher_hardcoded)

	// A server a test suite runs, isolated in development, never meets the
	// Mochi network: it has no bootstrap peers to find it through, and its
	// test people go into no one's directory.
	if net_isolated {
		peers_bootstrap = nil
		return
	}
	raw := ini_strings_commas("bootstrap", "addresses")
	list := bootstrap_addresses_hardcoded
	if len(raw) > 0 {
		list = strings.Join(raw, ",")
	}
	// Order is preserved as priority order — the first entry is the
	// primary bootstrap, later entries are backups. bootstrap_manager
	// connects to the most-preferred reachable one (no shuffle: we want a
	// deterministic primary, not load-spread across equals).
	peers_bootstrap = bootstrap_addresses_parse(list)
}

// bootstrap_recheck is how often bootstrap_manager re-evaluates which
// bootstrap to hold a connection to, so the primary is preferred again
// promptly once it recovers from an outage.
const bootstrap_recheck = 30 * time.Second

// bootstrap_manager holds a connection to the most-preferred reachable
// bootstrap. peers_bootstrap is priority order: it makes every bootstrap's
// addresses known, then dials down the list and stops at the first connected.
func bootstrap_manager() {
	for _, p := range peers_bootstrap {
		if p.ID != net_id {
			peer_add_known(p.ID, peer_address_strings(p.addresses))
		}
	}
	bootstrap_connect_preferred()
	for range time.Tick(bootstrap_recheck) {
		bootstrap_connect_preferred()
	}
}

// bootstrap_connect_preferred walks peers_bootstrap in priority order and stops
// at the first that connects (peer_connect is true for an already-open
// connection).
func bootstrap_connect_preferred() {
	for _, p := range peers_bootstrap {
		if p.ID == net_id {
			continue
		}
		if peer_connect(p.ID) {
			return
		}
	}
}

// mesh_isolation_recheck is how often mesh_isolation_manager samples the
// broadcast mesh while watching for, and recovering from, isolation.
const mesh_isolation_recheck = 15 * time.Second

// mesh_isolation_confirm is how many consecutive empty samples confirm
// isolation before remediation starts, so ordinary GossipSub churn (a peer
// briefly leaving the mesh) doesn't trigger a re-dial round on its own.
const mesh_isolation_confirm = 2

// mesh_isolation_alert_after is how long confirmed isolation must persist
// before the operator is warned: long enough that a bootstrap restart or a
// transient partition reconverges unnoticed, short enough that a genuinely
// cut-off server is reported within the hour.
const mesh_isolation_alert_after = 10 * time.Minute

// mesh_isolation_state carries mesh_isolation_step's memory between
// samples: consecutive empty samples seen, the unix time isolation was
// confirmed (0 when not isolated), and whether the operator alert has
// fired for this episode.
type mesh_isolation_state struct {
	empty   int
	since   int64
	alerted bool
}

// mesh_isolation_step folds one mesh sample into the isolation state and
// reports what the manager should do this tick. Pure (no I/O, no clock) so the
// confirm / stand-down / alert logic is unit-testable.
func mesh_isolation_step(s mesh_isolation_state, peers int, t int64) (next mesh_isolation_state, remediate, alert, recovered bool) {
	if peers > 0 {
		// A peer is in the mesh: stand down, resetting all memory. Report
		// recovery only if we had escalated to an alert this episode.
		return mesh_isolation_state{}, false, false, s.since != 0 && s.alerted
	}

	s.empty++
	if s.empty < mesh_isolation_confirm {
		return s, false, false, false
	}
	if s.since == 0 {
		s.since = t
	}
	if !s.alerted && t-s.since >= int64(mesh_isolation_alert_after/time.Second) {
		s.alerted = true
		return s, true, true, false
	}
	return s, true, false, false
}

// mesh_isolation_manager watches the GossipSub mesh and, while it is empty,
// re-dials every bootstrap, resets known-peer reconnect backoffs, and requests
// fresh addresses. Warns the operator once if isolation outlasts
// mesh_isolation_alert_after. Each sample also reconnects the peers whose
// subscription GossipSub forgot (mesh_forgotten_step), which no re-dial
// reaches since they are still connected.
func mesh_isolation_manager() {
	var state mesh_isolation_state
	var forgotten mesh_forgotten_state
	for range time.Tick(mesh_isolation_recheck) {
		if net_pubsub == nil {
			continue
		}
		members := map[string]bool{}
		for _, id := range net_pubsub.ListPeers() {
			members[id.String()] = true
		}
		var lost []string
		forgotten, lost = mesh_forgotten_step(forgotten, mesh_senders_take(), members, now())
		for _, id := range lost {
			mesh_forgotten_reconnect(id)
		}

		previous := state.since
		var remediate, alert, recovered bool
		state, remediate, alert, recovered = mesh_isolation_step(state, len(members), now())
		if recovered {
			info("Mesh isolation cleared after %s; broadcast mesh recovered", time.Duration(now()-previous)*time.Second)
		}
		if remediate {
			mesh_isolation_remediate()
		}
		if alert {
			warn("Broadcast mesh isolated for %s: no GossipSub peers. Re-dialling all bootstraps and known peers.", time.Duration(now()-state.since)*time.Second)
		}
	}
}

// mesh_isolation_remediate makes one aggressive attempt to rejoin the mesh.
func mesh_isolation_remediate() {
	for _, p := range peers_bootstrap {
		if p.ID != net_id {
			go peer_connect(p.ID)
		}
	}

	peer_reconnect_lock.Lock()
	for id, r := range peer_reconnects {
		r.NextRetry = now()
		peer_reconnects[id] = r
	}
	peer_reconnect_lock.Unlock()

	peers_publish_request()
}

// mesh_forgotten_cooldown is how long a peer reconnected for a forgotten
// subscription is left before it may be reconnected again, so a peer that
// relays to the topic without joining it is not reconnected every sample.
const mesh_forgotten_cooldown = 5 * time.Minute

// mesh_senders holds the peers that relayed a /mochi/2 message to this server
// since mesh_isolation_manager last took them. A peer relays only to servers
// it believes joined the topic, and every Mochi server joins it, so each is a
// member whatever this server's own list of members says.
var mesh_senders = struct {
	sync.Mutex
	peers map[string]bool
}{peers: map[string]bool{}}

// mesh_sender_note records a peer that relayed a /mochi/2 message.
func mesh_sender_note(id string) {
	mesh_senders.Lock()
	mesh_senders.peers[id] = true
	mesh_senders.Unlock()
}

// mesh_senders_take answers the peers noted since the last call, and starts
// the next set empty.
func mesh_senders_take() map[string]bool {
	mesh_senders.Lock()
	taken := mesh_senders.peers
	mesh_senders.peers = map[string]bool{}
	mesh_senders.Unlock()
	return taken
}

// mesh_forgotten_state carries mesh_forgotten_step's memory between samples:
// the peers that relayed a message last sample without being members, and
// when each recently reconnected peer was reconnected.
type mesh_forgotten_state struct {
	suspects map[string]bool
	reset    map[string]int64
}

// mesh_forgotten_step finds the peers GossipSub has forgotten joined the
// topic. When this server's outbound pubsub stream to a peer dies while the
// connection lives on (a duplicate connection being closed), the library drops
// the peer from every topic and reopens only its own stream. The peer's stream
// to us never closes, so it never announces its subscriptions again: it goes on
// relaying to us while we list it as no member and send it nothing, until the
// connection itself drops. senders are the peers that relayed a message since
// the last sample, members the peers the topic lists. A sender missing from
// members is a suspect; a suspect still missing at the next sample is answered,
// to be reconnected, unless it was reconnected within mesh_forgotten_cooldown.
// Pure (no I/O, no clock), so it is unit-testable.
func mesh_forgotten_step(s mesh_forgotten_state, senders map[string]bool, members map[string]bool, t int64) (mesh_forgotten_state, []string) {
	next := mesh_forgotten_state{suspects: map[string]bool{}, reset: map[string]int64{}}
	for id, at := range s.reset {
		if t-at < int64(mesh_forgotten_cooldown/time.Second) {
			next.reset[id] = at
		}
	}
	var lost []string
	for id := range s.suspects {
		if _, cooling := next.reset[id]; cooling || members[id] {
			continue
		}
		lost = append(lost, id)
		next.reset[id] = t
	}
	for id := range senders {
		if _, cooling := next.reset[id]; cooling || members[id] {
			continue
		}
		next.suspects[id] = true
	}
	slices.Sort(lost)
	return next, lost
}

// mesh_forgotten_reconnect closes every connection to a peer whose
// subscription GossipSub forgot. The disconnect schedules the usual reconnect
// (peer_disconnected), and the new connection opens fresh pubsub streams on
// both sides, each announcing its subscriptions.
func mesh_forgotten_reconnect(id string) {
	pid, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil || net_me.Network().Connectedness(pid) != p2p_network.Connected {
		return
	}
	info("Broadcast mesh lost the subscription of peer %q, which still relays to us; reconnecting", id)
	net_me.Network().ClosePeer(pid)
}

// peer_bootstrap_addresses returns the configured bootstrap addresses
// for a peer — the entries eviction and pruning must never remove.
func peer_bootstrap_addresses(id string) map[string]bool {
	out := map[string]bool{}
	for _, bp := range peers_bootstrap {
		if bp.ID == id {
			for _, a := range bp.addresses {
				out[a.Address] = true
			}
			break
		}
	}
	return out
}

// peer_address_insert merges one address into a peer's list, evicting the least
// useful entry at the cap: never a bootstrap address, never-proven before
// proven. Returns whether the address was new. Caller holds peers_lock.
func peer_address_insert(p *Peer, address string, t int64) bool {
	for i, a := range p.addresses {
		if a.Address == address {
			p.addresses[i].Updated = t
			return false
		}
	}
	pa := PeerAddress{Address: address, Updated: t}
	if len(p.addresses) < peer_maximum_addresses {
		p.addresses = append(p.addresses, pa)
		return true
	}
	bootstrap := peer_bootstrap_addresses(p.ID)
	victim := -1
	for i, a := range p.addresses {
		if bootstrap[a.Address] {
			continue
		}
		if victim < 0 {
			victim = i
			continue
		}
		v := p.addresses[victim]
		if a.Success != v.Success {
			if a.Success < v.Success {
				victim = i
			}
			continue
		}
		if a.Updated < v.Updated {
			victim = i
		}
	}
	if victim < 0 {
		return false // every slot is a bootstrap address; drop the newcomer
	}
	p.addresses[victim] = pa
	return true
}

// peer_is_bootstrap returns true if the peer ID is a bootstrap peer.
func peer_is_bootstrap(id string) bool {
	for _, p := range peers_bootstrap {
		if p.ID == id {
			return true
		}
	}
	return false
}

// peers_add_from_db restores every stored peer into the registry, with each
// address's evidence and the time its row was last written, and dials the
// `dial` most recently seen. The rest are dialled on demand: peer_connect knows
// only the registry, so a peer left on disk could not be reached at all until
// it announced itself again. The table is bounded by the prune and the
// admission ceiling.
func peers_add_from_db(dial int) {
	var rows []peer_row
	db := db_open("db/peers.db")
	if err := db.scans(&rows, "select id, address, updated, success, failure from peers order by updated"); err != nil {
		warn("Database error loading peers: %v", err)
		return
	}
	seen := map[string]int64{}
	held := map[string]bool{}
	peers_lock.Lock()
	for _, row := range rows {
		entry, found := peers[row.ID]
		if !found {
			entry = Peer{ID: row.ID}
		} else if _, restored := seen[row.ID]; !restored {
			held[row.ID] = true
		}
		peer_address_insert(&entry, row.Address, row.Updated)
		for i := range entry.addresses {
			if entry.addresses[i].Address == row.Address {
				entry.addresses[i].Saved = row.Updated
				entry.addresses[i].Success = row.Success
				entry.addresses[i].Failure = row.Failure
				break
			}
		}
		peers[row.ID] = entry
		// Rows come oldest first, so a peer's last is its most recent, and the
		// newest of its addresses survive the cap's eviction.
		seen[row.ID] = row.Updated
	}
	// A peer no dial of this host's ever reached is a stranger. One already
	// held keeps what it was.
	for id, at := range seen {
		if !held[id] && !peer_reached(peers[id]) {
			peer_stranger_add(id, "", at)
		}
	}
	// The ceiling holds across a restart: past it, the least recently seen of
	// the restored strangers are let go, as newcomers would have displaced them.
	dropped := peers_restored_shed()
	peers_lock.Unlock()
	for _, id := range dropped {
		peer_forget(id, seen[id])
		delete(seen, id)
	}

	// Most recently seen first: the peers this host was talking to last.
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b string) int {
		if order := cmp.Compare(seen[b], seen[a]); order != 0 {
			return order
		}
		return strings.Compare(a, b)
	})
	debug("Peers restored %d from the database; dialling %d", len(ids), min(len(ids), dial))
	for i, id := range ids {
		if i >= dial {
			break
		}
		go peer_connect_retry(id)
	}
}

// peers_restored_shed takes the strangers restored from peers.db (source "")
// out of the registry, least recently seen first, until the strangers are back
// at peer_unproven_maximum or none restored is left, and answers those taken.
// Caller holds peers_lock.
func peers_restored_shed() []string {
	over := len(peer_strangers) - peer_unproven_maximum
	if over <= 0 {
		return nil
	}
	restored := []string{}
	for id, s := range peer_strangers {
		if s.source == "" {
			restored = append(restored, id)
		}
	}
	slices.SortFunc(restored, func(a, b string) int {
		if order := cmp.Compare(peer_strangers[a].seen, peer_strangers[b].seen); order != 0 {
			return order
		}
		return strings.Compare(a, b)
	})
	if len(restored) > over {
		restored = restored[:over]
	}
	for _, id := range restored {
		peer_registry_remove(id)
	}
	return restored
}

// Add already known peer to memory, merging any new addresses with the
// existing entry via peer_address_insert's cap and eviction rules.
func peer_add_known(id string, addresses []string) {
	// Both arrive unchecked from a remote host's /_/p2p/info on the
	// mochi.remote.peer path, and this map is only pruned on a 24-hour tick. An
	// unparseable address would also be handed straight to the libp2p dialer.
	if !valid(id, "peer") {
		info("Peers refusing malformed peer id %q", id)
		return
	}

	peers_lock.Lock()
	defer peers_lock.Unlock()

	t := now()
	p, found := peers[id]
	if !found {
		p = Peer{ID: id}
	}
	for _, address := range addresses {
		if !peer_address_valid(id, address) {
			continue
		}
		peer_address_insert(&p, address, t)
	}
	peers[id] = p
	// Named by this host's own configuration or a caller of its own, not
	// introduced by another host: never displaced.
	peer_stranger_remove(id)
}

// peer_reached reports whether an address of p this host dialled has connected.
func peer_reached(p Peer) bool {
	for _, address := range p.addresses {
		if address.Success > 0 {
			return true
		}
	}
	return false
}

// peer_address_valid reports whether an address another host supplied for peer
// id may be kept and handed to the dialer: it parses, is no longer than
// peer_address_maximum, ends in a /p2p suffix naming id, and names no
// unspecified IP. Without the suffix the dialer cannot use it, and refused it
// with an operator warning at every dial; one naming another peer is address
// poisoning.
//
// Loopback and private ranges are NOT refused: the two local instances talk to
// each other over 127.0.0.1, and peers on a LAN reach each other on RFC1918
// addresses, so filtering those would break ordinary operation to narrow an
// already-narrow exposure.
//
// Deliberately NOT net_address_dialable, which drops loopback. That one filters
// what this host publishes about itself, where a loopback address is useless to
// every reader; this one filters what a remote host tells us, where it is how
// the local pair finds each other.
func peer_address_valid(id, address string) bool {
	if len(address) > peer_address_maximum {
		return false
	}
	ma, err := multiaddr.NewMultiaddr(address)
	if err != nil {
		return false
	}
	information, err := p2p_peer.AddrInfoFromP2pAddr(ma)
	if err != nil || information.ID.String() != id {
		return false
	}
	for _, protocol := range []int{multiaddr.P_IP4, multiaddr.P_IP6} {
		value, err := ma.ValueForProtocol(protocol)
		if err != nil {
			continue
		}
		parsed := net.ParseIP(value)
		if parsed == nil || parsed.IsUnspecified() {
			return false
		}
	}
	return true
}

// peer_discovered registers a connected peer at the addresses libp2p holds for
// it, under the admission rule, as introduced by itself: charged to the network
// of its connection (peer_network_self). The queue is woken only when that
// added the peer or an address: this runs for the relaying neighbour of every
// pubsub message, almost always one already known at those addresses, and each
// wake is a queue pass and a claim from every open Sender.
func peer_discovered(id string) {
	p, err := p2p_peer.Decode(id)
	if err != nil || net_me == nil {
		return
	}

	changed := false
	source := ""
	for _, a := range net_me.Peerstore().Addrs(p) {
		if source == "" {
			source = peer_network_self(id, nil)
		}
		if peer_discovered_work(id, a.String()+"/p2p/"+id, source) {
			changed = true
		}
	}
	if changed {
		go queue_check_peer(id)
	}
}

// peer_observed registers a peer at the address its inbound connection came
// from, under the admission rule. Callers have seen it act as a Mochi server on
// the connection.
func peer_observed(id string, conn p2p_network.Conn) {
	address := conn.RemoteMultiaddr()
	if !peer_returnable(address) {
		return
	}
	peer_discovered_address(id, address.String()+"/p2p/"+id)
}

// peer_returnable reports whether the remote address of a connection may be
// dialled back. A WebSocket's far end is a client socket, never a listener - the
// 443 bridge's connections among them - so it may not, and recording it only
// takes one of the peer's address slots.
func peer_returnable(address multiaddr.Multiaddr) bool {
	for _, protocol := range []int{multiaddr.P_WS, multiaddr.P_WSS} {
		if _, err := address.ValueForProtocol(protocol); err == nil {
			return false
		}
	}
	return true
}

// peer_discovered_address registers a peer at one address it gave of itself -
// an mDNS answer, the far end of a stream it opened - under the admission rule,
// charged to the network the address lies in (peer_network_self), not to the
// peer itself: one host's minted identities then share one source.
func peer_discovered_address(id string, address string) {
	parsed, _ := multiaddr.NewMultiaddr(address)
	peer_introduced(id, address, peer_network_self(id, parsed))
}

// peer_introduced registers a peer at one address source gave for it under the
// admission rule, waking the queue only when that added the peer or the
// address.
func peer_introduced(id, address, source string) {
	if peer_discovered_work(id, address, source) {
		go queue_check_peer(id)
	}
}

// peer_discovered_work merges one discovered address and reports whether it
// added the peer or the address. This is the admission rule for every path by
// which another host can introduce a peer id: an announcement, a relayed
// record, a pubsub neighbour, an mDNS answer, an inbound stream. A peer already
// held is updated. A peer new to the registry is taken as a stranger source
// introduced, displacing another at the ceiling (peer_strangers_displace) under
// the lock the insert takes, so concurrent discoveries cannot overshoot it:
// a hello it completed proves nothing (peer_hello), since one costs a minted
// identity a connection. The
// row is written when the address is new to this host or its last write is
// peer_save_interval old: the throttle is per address, so every address of a
// peer discovered with several reaches peers.db and keeps its row clear of the
// prune.
func peer_discovered_work(id, address, source string) bool {
	t := now()

	peers_lock.Lock()
	p, found := peers[id]
	displaced, seen := "", int64(0)
	if !found {
		p = Peer{ID: id}
		displaced, seen = peer_strangers_displace(source)
		peer_stranger_add(id, source, t)
	} else if s, stranger := peer_strangers[id]; stranger {
		s.seen = t
		peer_strangers[id] = s
	}
	added := peer_address_insert(&p, address, t)
	save := false
	for i := range p.addresses {
		if p.addresses[i].Address == address {
			if p.addresses[i].Saved < t-peer_save_interval {
				p.addresses[i].Saved = t
				save = true
			}
			break
		}
	}
	peers[id] = p
	peers_lock.Unlock()

	if displaced != "" {
		peer_forget(displaced, seen)
	}
	peer_addresses_arrived(id)

	if save {
		// Upsert, not replace: a replace would wipe the row's
		// success/failure evidence.
		db := db_open("db/peers.db")
		db.exec_bg("peer discovered", "insert into peers ( id, address, updated ) values ( ?, ?, ? ) on conflict ( id, address ) do update set updated=excluded.updated", id, address, t)
	}
	return !found || added
}

// Waiters blocked in peer_await_addresses, keyed by peer id. Signalled
// by peer_addresses_arrived each time a discovered address lands in the
// peers map.
var (
	peer_waiters      = map[string][]chan struct{}{}
	peer_waiters_lock sync.Mutex
)

// peer_await_addresses blocks until a discovered address lands for id or
// timeout elapses, reporting which - the bounded inline wait for synchronous
// paths (remote_reach). The queue recovers through its retry loop instead.
func peer_await_addresses(id string, timeout time.Duration) bool {
	arrival := make(chan struct{})
	peer_waiters_lock.Lock()
	peer_waiters[id] = append(peer_waiters[id], arrival)
	peer_waiters_lock.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-arrival:
		return true
	case <-timer.C:
		peer_waiters_lock.Lock()
		waiters := peer_waiters[id]
		for i, w := range waiters {
			if w == arrival {
				peer_waiters[id] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		if len(peer_waiters[id]) == 0 {
			delete(peer_waiters, id)
		}
		peer_waiters_lock.Unlock()
		// An arrival may race the timeout: signalled after the timer
		// fired but before deregistration. Report it either way.
		select {
		case <-arrival:
			return true
		default:
			return false
		}
	}
}

// peer_addresses_arrived wakes every peer_await_addresses call blocked
// on `id`. Companion to peer_addresses_failed.
func peer_addresses_arrived(id string) {
	peer_waiters_lock.Lock()
	waiters := peer_waiters[id]
	delete(peer_waiters, id)
	peer_waiters_lock.Unlock()
	for _, w := range waiters {
		close(w)
	}
}

// peer_addresses_failed counts a failed whole-peer dial round against
// every address, in memory and on disk. Dialing hands all addresses to
// libp2p at once, so a failure means none of them worked.
func peer_addresses_failed(id string) {
	peers_lock.Lock()
	if p, found := peers[id]; found {
		for i := range p.addresses {
			p.addresses[i].Failure++
		}
		peers[id] = p
	}
	peers_lock.Unlock()

	db := db_open("db/peers.db")
	db.exec_bg("peer addresses failed", "update peers set failure=failure+1 where id=?", id)
}

// peer_address_drop removes one stale address from id, in memory and peers.db.
// `bare` is the multiaddr as a swarm dial error reports it, without the
// /p2p/<id> suffix the stored form carries, so match either shape. See #48.
func peer_address_drop(id, bare string) {
	peers_lock.Lock()
	if p, found := peers[id]; found {
		kept := make([]PeerAddress, 0, len(p.addresses))
		for _, a := range p.addresses {
			if a.Address == bare || strings.HasPrefix(a.Address, bare+"/p2p/") {
				continue
			}
			kept = append(kept, a)
		}
		p.addresses = kept
		peers[id] = p
	}
	peers_lock.Unlock()

	db := db_open("db/peers.db")
	db.exec_bg("peer address drop", "delete from peers where id=? and ( address=? or address like ? )", id, bare, bare+"/p2p/%")
}

// Clean up stale peers.
func peers_manager() {
	for range time.Tick(24 * time.Hour) {
		peers_prune()

		// Announced names age out with the same expiry. Signed records
		// and relay flags age out too.
		expiry := now() - peer_expiry
		peer_names_sweep(expiry)
		peer_records_sweep(expiry)
		peer_relays_sweep()
		peer_greetings_sweep()
	}
}

// peers_prune drops addresses unseen for peer_expiry, and never-proven ones
// unseen for peer_unproven, so a roaming machine's dead LAN addresses die in
// days while proven ones get the full window. Bootstrap addresses never prune.
func peers_prune() {
	t := now()
	expiry := t - peer_expiry
	unproven := t - peer_unproven

	// Prune stale addresses from the database
	db := db_open("db/peers.db")
	db.exec_bg("peers prune", "delete from peers where updated<? or ( success=0 and updated<? )", expiry, unproven)

	// Prune stale addresses from memory
	peers_lock.Lock()
	for id, p := range peers {
		bootstrap := peer_bootstrap_addresses(id)
		kept := []PeerAddress{}
		for _, a := range p.addresses {
			if bootstrap[a.Address] || a.Updated >= unproven || (a.Success > 0 && a.Updated >= expiry) {
				kept = append(kept, a)
			}
		}
		p.addresses = kept

		// Remove peer from memory if no addresses remain and not connected
		if len(p.addresses) == 0 && p.state != peer_state_connected {
			peer_registry_remove(id)
		} else {
			peers[id] = p
		}
	}
	peers_lock.Unlock()
}

// peers_purge_self_relay drops stored addresses that relay through this server:
// we hold the direct connection the reservation was made on, so our own relay
// can never reach the peer. Startup sweep; peer_apply_addresses keeps new ones
// out.
func peers_purge_self_relay() {
	if net_id == "" {
		return
	}
	marker := "/p2p/" + net_id + "/p2p-circuit"

	db_open("db/peers.db").exec("delete from peers where address like ?", "%"+marker+"%")

	peers_lock.Lock()
	for id, p := range peers {
		kept := p.addresses[:0]
		for _, a := range p.addresses {
			if !strings.Contains(a.Address, marker) {
				kept = append(kept, a)
			}
		}
		p.addresses = kept
		peers[id] = p
	}
	peers_lock.Unlock()
}

// Check whether we have enough peers in the pubsub mesh to send broadcast
// messages to. Nil before net_start (unit tests).
func peers_sufficient() bool {
	return net_pubsub != nil && len(net_pubsub.ListPeers()) >= peers_minimum
}
