// Mochi server: Rate limiting
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

type rate_limit_entry struct {
	count int
	reset int64
}

type rate_limiter struct {
	entries map[string]*rate_limit_entry
	lock    sync.Mutex
	limit   int
	window  int64 // seconds
}

var (
	// General API rate limiter: 10,000 requests per minute per address. An
	// office, school or carrier NAT shares one address, and a signed-in page
	// load makes 5-15 action requests; the static files it also fetches are
	// refunded when they cost no more than a stat and a send (refund).
	rate_limit_api = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10000,
		window:  60,
	}

	// Static files answered cheaply (web_static_refund) are charged here
	// instead of to rate_limit_api: about 700 page loads a minute, as a
	// bound on the work a request does before routing finds the file, which
	// a refund alone left unbounded.
	rate_limit_static = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   60000,
		window:  60,
	}

	rate_limit_login = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   20,
		window:  300,
	}

	// The sign-in steps whose success is what is bounded, never given back
	// (rate_limit_login_charge): the first step, a code request and a passkey
	// or provider sign-in's begin. 30 a minute per address, sized for many
	// people signing in behind one address, each spending two or three, and
	// apart from rate_limit_login, so neither use starves the other.
	rate_limit_starts = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   30,
		window:  60,
	}

	// Matrix profile lookups of someone on another server made without
	// signing in, which the specification lets anyone make: 30 per minute
	// per address. Each has this server resolve and reach a server the caller
	// names.
	rate_limit_profile = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   30,
		window:  60,
	}

	// Login-code sends, keyed on the account rather than the IP: 5 per 15 minutes.
	// code_send is reachable from /_/auth/code and from mochi.user.code.send(), so
	// the limit lives on the shared function. Each send leaves an hour-long code
	// valid.
	rate_limit_code = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   5,
		window:  900,
	}

	// Net stream rate limiter: 100 per second per peer
	rate_limit_p2p = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   100,
		window:  1,
	}

	// Claims verified and entity proofs signed on /mochi/2/messages: 6,000 a
	// minute per peer across all its streams (Receiver.sign). The per-stream
	// budgets bound one stream, and a peer may open rate_limit_p2p's streams.
	rate_limit_p2p_signatures = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   6000,
		window:  60,
	}

	// Pubsub inbound rate limiter: 20 per second per peer. Applies to
	// application traffic — directory announcements and lookups — whose
	// volume follows user activity.
	rate_limit_pubsub_in = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   20,
		window:  1,
	}

	// Pubsub inbound, host-wide: 200 per second regardless of hop. The two
	// per-peer limiters below are keyed on the RELAYING neighbour, so a node
	// whose neighbour is the bootstrap - the normal case for a small or NAT'd
	// server - meters nothing at all, and even with several neighbours the
	// ceiling is per-peer times neighbours. This is the only bound on what the
	// whole mesh can make this host verify and route.
	rate_limit_pubsub_host = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   200,
		window:  1,
	}

	// Pubsub inbound control plane: 10 per second per peer, peers service only.
	// Separate from rate_limit_pubsub_in so application traffic cannot starve
	// address learning; legitimate control traffic is a few messages per minute.
	rate_limit_pubsub_control = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10,
		window:  1,
	}

	// Directory sync serving: 6 per minute per requesting peer. Answering streams
	// every row at or after the requester's watermark, so capping the row count
	// would break bootstrap; capping how often it may be asked does not.
	rate_limit_directory_sync = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   6,
		window:  60,
	}

	// Directory push receiving: 6 per minute per pushing peer. The sibling of
	// rate_limit_directory_sync and costlier: each row the peer chooses to send
	// costs validators, SQLite queries and an ed25519 verification.
	rate_limit_directory_push = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   6,
		window:  60,
	}

	// Entity creation from an app: 30 per minute per user. entity_create mints a
	// keypair, writes users.db and directory.db and floods the mesh, so one call
	// is N remote writes. Keyed on the user so one app's loop cannot bind other
	// accounts.
	rate_limit_entity_create = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   30,
		window:  60,
	}

	// Peer address-request rate limiter: 1 broadcast per minute per
	// target peer. The queue retries unreachable peers every tick;
	// without this each retry would re-flood a peers/request.
	rate_limit_peer_request = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  60,
	}

	// Relay admission probes: 4 per ten minutes per peer. A peer this host's
	// relay has no hello on record for is asked for one before it may reserve
	// or be connected through; a client that is not a Mochi server keeps
	// failing the probe, and this bounds how often it is asked.
	rate_limit_relay_probe = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   4,
		window:  600,
	}

	// Peer record-relay rate limiter: 1 relayed answer per minute per
	// target peer. A peers/request is a broadcast every holder of the
	// target's record could answer; this bounds how often any one of
	// them does so for the same target.
	rate_limit_record_relay = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  60,
	}

	// Directory ghost-withdrawal: 1 broadcast per hour per entity. Until a
	// withdrawal propagates every 5-minute directory sync echoes the ghost row
	// back, and this bounds the duplicate deletes entry_store would answer with.
	rate_limit_entry_withdraw = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  3600,
	}

	// Directory ghost-withdrawals of entities this server knows nothing of: 60
	// per minute for the whole server, one key (entry_ghost). The per-entity
	// limit above refuses nothing when each row names an entity its sender
	// minted, and each costs a broadcast in the pace republishes share
	// (directory_republish_rate), of which 60 a minute is an eighth. The cost
	// is a host that lost its entities: its first sync echoes every row it
	// listed, of which 60 are withdrawn, and each later sync, only those last
	// attested within the hour before the newest row it holds, 60 more. The
	// rest stay listed on its peers until they age out, and a stranger who
	// spends the budget can keep any of them there.
	rate_limit_entry_ghosts = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   60,
		window:  60,
	}

	// Directory requests the queue makes for an entity no directory row
	// places: 1 per minute per entity (entity_locate_queue). A request is a
	// broadcast, and every pass of the queue retries a row with no known
	// host; once a minute asks again after a lost answer without flooding the
	// network for an entity nobody hosts.
	rate_limit_entity_request = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  60,
	}

	// The same for an app's or the server's own lookup of an entity it names
	// (entity_peer): 1 per 5 seconds per entity. Someone is waiting on the
	// answer, and an answer can be lost - dropped by a neighbour's meter
	// while the host asked floods withdrawals - so a minute's wait turned one
	// lost answer into a minute of "not found" however often they tried. The
	// host holding the entity answers as often (rate_limit_directory_answer),
	// so a request asked again brings the answer again. The caller budgets
	// (rate_limit_directory_caller, rate_limit_directory_callers) and the
	// server's bound the flood.
	rate_limit_entity_lookup = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  5,
	}

	// Directory requests across every entity: 60 per minute for the whole
	// server, one key (entity_locate_within). The per-entity limit above leaves N
	// recipients nobody places - a fan-out to subscribers whose directory rows
	// aged out - N floods on every retry, and neighbours meter this server's
	// application plane, its own announcements included, at 20 a second. The
	// queue and the callers draw on it through budgets of their own below, so
	// that neither can spend all of it.
	rate_limit_directory_request = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   60,
		window:  60,
	}

	// Directory requests across every entity in any one second: 4 for the
	// whole server, one key (entity_locate_within), beside the 60 a minute above,
	// which one pass of the queue over a fan-out could otherwise send in a
	// second. The 4 are this host's requests in the sum of what it originates
	// on the application plane (directory_republish_rate). A request refused
	// costs its caller nothing: a queue row backs off whether or not its
	// request went out, and finds room by its next retry; a call answers that
	// the entity is not in the directory, and asks again on the next.
	rate_limit_directory_burst = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   4,
		window:  1,
	}

	// The queue's directory requests, for rows whose recipient no directory
	// row places: 40 per minute, one key (entity_locate_queue), leaving the
	// callers at least 20 of the server's 60.
	rate_limit_directory_queue = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   40,
		window:  60,
	}

	// Each sender's share of the queue's directory requests: 10 per minute,
	// keyed on the user the row's sending entity is one of (entity_caller),
	// so one user's fan-out to recipients no directory row places cannot
	// spend every sender's share and hold back the first deliveries of all.
	rate_limit_directory_sender = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10,
		window:  60,
	}

	// Callers' directory requests - an app's call naming an entity as the peer
	// to reach, a lookup of an app's publisher: 40 per minute in all, one key
	// (entity_locate), leaving the queue at least 20 of the server's 60.
	rate_limit_directory_callers = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   40,
		window:  60,
	}

	// Each caller's directory requests: 10 per minute, keyed on whom the
	// request is made for (entity_caller), so one user, or anyone passing
	// fresh entity ids, cannot spend every caller's share.
	rate_limit_directory_caller = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10,
		window:  60,
	}

	// Answers to directory requests: 1 per local entity in the window a caller
	// asks again after (rate_limit_entity_lookup). The answer is a broadcast,
	// which reaches every server that asked before it; one asking after it
	// within the window waits for a fresh one. A window as long as a minute
	// refused every request asked again after an answer was lost, so the lost
	// answer meant a minute of "not found" and each request asked again a
	// wasted flood. The server's budget below bounds what the requests cost.
	rate_limit_directory_answer = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  rate_limit_entity_lookup.window,
	}

	// Answers to directory requests across every local entity: 4 a second for
	// the whole server, one key. The per-entity limit above leaves a peer
	// asking after each of N public entities N broadcasts a window, and the
	// requests reach this server at up to 20 a second a neighbour, the meter
	// neighbours hold its application plane to. A second's window rather than
	// a minute's, which those requests would spend in its first seconds; the 4
	// are the answers in the sum of what this host originates there
	// (directory_republish_rate).
	rate_limit_directory_answers = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   4,
		window:  1,
	}

	// AI calls, keyed on the account whose provider key is spent: 60 per hour.
	// URL request rate limiter: 100 requests per minute per app, unless the
	// app's app.json declares its own budget (url_budget)
	rate_limit_url = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   100,
		window:  60,
	}

	// Direct Net message rate limiter: 1000 per second per app
	rate_limit_net_send = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1000,
		window:  1,
	}

	// Broadcast fan-out, charged one per RECIPIENT: one mochi.broadcast.send
	// becomes N wire messages and N queue rows. Separate from rate_limit_net_send
	// so a fan-out cannot exhaust the app's direct-send budget; the minute window
	// absorbs a backfill. Keyed on the app and the user sending, so one account's
	// fan-out to a large following does not refuse every other user of the app.
	rate_limit_broadcast = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   20000,
		window:  60,
	}

	// The same per app, as a circuit breaker against a flood spread across many
	// accounts. Far above any plausible honest minute, as rate_limit_stream_app
	// is beside rate_limit_stream_client.
	rate_limit_broadcast_app = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10 * 20000,
		window:  60,
	}

	// broadcast/resync requests an origin answers, per subscriber and stream:
	// each rewrites up to broadcast_replay_limit replay rows. A requester asks
	// again only once its watermark moves, so a catch-up of several rounds,
	// with live events gapping between them, stays well below this; one over
	// it waits out the requester's in-flight timeout and asks again.
	rate_limit_broadcast_resync = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   20,
		window:  60,
	}

	// Outbound remote request/stream/ping/peer, per app, target AND caller
	// (remote_caller). Keyed on the target, so a flood against one entity cannot
	// exhaust the budget every other user of that app shares, and on the caller,
	// so one client - an anonymous visitor driving a public route that proxies
	// one entity - cannot spend what every other user of the app shares with
	// that entity. Sized to clear the apps update sweep, which costs one call per
	// catalogue app against a single publisher.
	rate_limit_remote_caller = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   600,
		window:  60,
	}

	// Same calls per app and target, as a circuit breaker against a flood spread
	// across many callers: four callers' budgets, and below the app's total
	// (rate_limit_remote) so one target cannot take all of that.
	rate_limit_remote_entity = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   2400,
		window:  60,
	}

	// Same calls per app and target again, from strangers alone (remote_payer),
	// inside the breaker above: one pool for anonymous visitors and another for
	// event senders, keyed on the pool, so a visitor cannot stop the remote
	// calls of the event handlers that carry subscriptions and fan-out, nor a
	// sender lock visitors out. Addresses are cheap - an IPv6 /62 is four of the
	// /64s an address is keyed on - so with a share each, four of them filled
	// the breaker and every signed-in user of the app was refused that target, a
	// marketplace's checkout with them. Each pool is a quarter of the breaker,
	// so the two together fill at most half of it and signed-in users keep the
	// rest: the pools are what bounds strangers. A pool holds two strangers'
	// shares (remote_stranger_share), which stops one key filling it, not one
	// client: a household's /56 is many /64 keys, and peer ids cost nothing.
	// The exception is an event sender's own entity (remote_payer_own), whose
	// whole share fills that target's pool, and which only its own sender's
	// handlers call back.
	rate_limit_remote_stranger = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   600,
		window:  60,
	}

	// Strangers' calls per app across every target, per pool, a quarter of the
	// app's total (rate_limit_remote) for the same reason: a public route that
	// names its target lets one address fan out across targets and fill that,
	// and the two pools together leave users half of it.
	rate_limit_remote_strangers = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   750,
		window:  60,
	}

	// Bytes relayed out of a.write.stream, per app and CLIENT, 2GB per minute. In
	// kilobytes: rate_limit_entry.count is an int and a byte count would overflow
	// it. Keyed on the client, not the target, so it does not meter popularity.
	// Sized to clear one object_maximum transfer, and held there by
	// TestStorageLimitsAgree.
	rate_limit_stream_client = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10 * 1024 * 1024, // kilobytes: one object_maximum transfer
		window:  60,
	}

	// Same accounting per app, as a circuit breaker against a flood spread across
	// many addresses. Far above any plausible honest minute: a binding limit would
	// refuse every user of an app because one is being abused.
	rate_limit_stream_app = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   80 * 1024 * 1024, // kilobytes: eight per-client budgets
		window:  60,
	}

	// Outbound stream bytes, per app. Separate from the relay pair above, which
	// meters what comes IN from a peer: the 600 streams/minimum per target cap says
	// nothing about how much each stream carries, so an app could hold one open
	// and write forever. Sized like the per-client relay budget.
	rate_limit_stream_outbound = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10 * 1024 * 1024, // kilobytes
		window:  60,
	}

	// Not a budget: a once-per-minute-per-app gate on the log line written when a
	// refusal is turned into a 429. A limit of 1 used this way is the same trick
	// rate_limit_entry_withdraw uses to log an event at most once per window.
	rate_limit_refusal_log = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  60,
	}

	// Aggregate backstop for the same path: 3000 per minute per app. Per-target
	// limiting bounds hammering ONE entity but not fanning out across every
	// entity the directory knows, so this bounds the total. High enough that a
	// legitimate list view fetching many different avatars never reaches it.
	rate_limit_remote = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   3000,
		window:  60,
	}

	// Account verification, in two buckets: per recipient bounds what one mailbox
	// receives, per sender bounds a spray across many addresses. Separate from
	// rate_limit_code so verification cannot lock an address out of login codes.
	rate_limit_verification = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   5,
		window:  900,
	}

	rate_limit_verification_sender = &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   20,
		window:  900,
	}
)

// RateLimitError is a refusal the HTTP layer turns into a 429 rather than the
// generic 500 every other builtin error becomes: a 500 reads as a server fault,
// so clients retry and each retry recharges the budget. Retry is seconds until
// reset (0 = unknown, no header); detail names the budget and reaches the log
// only.
type RateLimitError struct {
	Retry  int
	detail string
}

func (e *RateLimitError) Error() string {
	if e.detail == "" {
		return "rate limit exceeded"
	}
	return "rate limit exceeded (" + e.detail + ")"
}

// retry reports seconds until key's window resets, for Retry-After. Zero means
// no live window, which the caller reports as unknown rather than as retry now.
func (r *rate_limiter) retry(key string) int {
	r.lock.Lock()
	defer r.lock.Unlock()

	entry := r.entries[key]
	if entry == nil {
		return 0
	}
	remaining := entry.reset - now()
	if remaining <= 0 {
		return 0
	}
	return int(remaining)
}

// remote_rate_limit charges one outbound mochi.remote.* call against the
// per-caller, per-target and per-app budgets, and a stranger's against the
// strangers' pools too, returning a *RateLimitError so the caller answers 429.
// The target is an entity id or fingerprint, or a URL for peer - whatever is
// about to be dialled. A call one budget refuses is given back to those it was
// charged to first, so a caller retrying while the breaker is open does not
// spend its own share on calls never made.
func remote_rate_limit(t *sl.Thread, target string) error {
	app, _ := t.Local("app").(*App)
	if app == nil {
		// No app in the thread: an internal call, not app-attributable. There is
		// no budget to charge and no untrusted caller to bound.
		return nil
	}
	entity_key := app.id + "/" + remote_target(target)
	payer := remote_caller(t)
	type charge struct {
		limiter *rate_limiter
		key     string
		limit   int
		what    string
	}
	share := rate_limit_remote_caller.limit
	if payer.pool != "" && !remote_payer_own(payer, target) {
		share = remote_stranger_share
	}
	charges := []charge{{rate_limit_remote_caller, entity_key + "\n" + payer.key, share, "remote calls per minute per target and caller"}}
	if payer.pool != "" {
		charges = append(charges,
			charge{rate_limit_remote_stranger, entity_key + "\n" + payer.pool, rate_limit_remote_stranger.limit, "remote calls per minute per target from " + payer.pool},
			charge{rate_limit_remote_strangers, app.id + "\n" + payer.pool, rate_limit_remote_strangers.limit, "remote calls per minute from " + payer.pool})
	}
	charges = append(charges,
		charge{rate_limit_remote_entity, entity_key, rate_limit_remote_entity.limit, "remote calls per minute per target"},
		charge{rate_limit_remote, app.id, rate_limit_remote.limit, "remote calls per minute"})
	for i, c := range charges {
		if !c.limiter.admit(c.key, c.limit) {
			for _, charged := range charges[:i] {
				charged.limiter.refund(charged.key)
			}
			return &RateLimitError{Retry: c.limiter.retry(c.key), detail: strconv.Itoa(c.limit) + " " + c.what}
		}
	}
	return nil
}

// remote_stranger_share is a stranger's share of rate_limit_remote_caller: half
// a signed-in caller's, so each strangers' pool (rate_limit_remote_stranger)
// holds two of them while the two pools together stay within half the breaker.
// An event handler's calls back to the sender's own entity draw a whole share
// (remote_payer_own), the whole of that target's pool: they load no one but the
// sender, and a subscriber's pull of a feed or forum is sized on it. They still
// count in the senders' pools, the app-wide one among them
// (rate_limit_remote_strangers), so two such pulls in a minute share it. A
// tighter bound per sender would refuse the pull and hold no one hostile, whose
// entities cost nothing.
const remote_stranger_share = 300

// remote_payer_own reports whether target is the payer's own entity: an event
// sender's handler calling back to the entity that sent the event.
func remote_payer_own(payer remote_payer, target string) bool {
	sender, found := strings.CutPrefix(payer.key, "sender ")
	return found && remote_target(sender) == remote_target(target)
}

// remote_target is the key a call's target is charged under: one per entity
// however the call spells it, since an entity id and its fingerprint dial the
// same entity, so an id is keyed on its fingerprint; and one per server for a
// URL, whose scheme, port and path mochi.remote.peer drops or defaults.
func remote_target(target string) string {
	if valid(target, "entity") {
		return fingerprint(target)
	}
	if strings.HasPrefix(target, "p2p/") || valid(target, "fingerprint") {
		return target
	}
	if host, err := domain_extract(remote_https(target)); err == nil {
		return "https://" + host
	}
	return target
}

// remote_payer is who an outbound remote call is charged to. key names one
// caller's share: "user <uid>", "address <prefix>", "sender <entity>", "peer
// <id>" for an anonymous sender, or "" for calls made for no one (an OpenGraph
// render for a visitor; a schedule runs for its user), which share one. A self-loop
// they open carries no payer, so its handler's calls are its sender's
// (stream_open_or_self). A stranger is a caller this server holds no
// account for, and draws on the strangers' pool its kind names as well as its
// own share: "visitors" for an anonymous visitor, "senders" for the sender of
// an event a handler answers; "" for anyone else.
type remote_payer struct {
	key  string
	pool string
}

// remote_payer_context is the context key a remote open carries its caller's
// payer under, for the loopback to hand to the event it raises (Event.payer).
type remote_payer_context struct{}

// remote_caller is the payer for a call: the one carried into a service call
// from the thread that made it, which the nested thread cannot tell; else, in
// an event handler, the caller on this server whose request raised the event,
// or else its sender, since a handler runs as the recipient and the calls a
// stranger provokes would refuse the recipient's own - one with no entity
// keyed on the peer it came from, so anonymous senders do not share one share;
// else the user the call runs for; else the address of the client whose
// request it serves; else no one.
func remote_caller(t *sl.Thread) remote_payer {
	if payer, ok := t.Local("payer").(remote_payer); ok {
		return payer
	}
	if e, ok := t.Local("event").(*Event); ok && e != nil {
		if e.payer != nil {
			return *e.payer
		}
		if e.from == "" {
			return remote_payer{key: "peer " + e.peer, pool: "senders"}
		}
		return remote_payer{key: "sender " + e.from, pool: "senders"}
	}
	if user := principal_caller(t); user != nil {
		return remote_payer{key: "user " + user.UID}
	}
	if action, ok := t.Local("action").(*Action); ok && action != nil && action.web != nil {
		return remote_payer{key: "address " + rate_limit_client_key(action.web), pool: "visitors"}
	}
	return remote_payer{}
}

// spend charges n units against key's budget, for limiters metering a quantity
// rather than counting events. False means the budget was already gone before
// this charge, which still lands, so an overshoot is not forgiven.
func (r *rate_limiter) spend(key string, n int) bool {
	r.lock.Lock()
	defer r.lock.Unlock()

	now := now()
	entry := r.entries[key]
	if entry == nil || now >= entry.reset {
		r.entries[key] = &rate_limit_entry{count: n, reset: now + r.window}
		return true
	}

	open := entry.count < r.limit
	entry.count += n
	return open
}

// exhausted reports whether key's budget is gone, without charging it. Used to
// refuse before a relay starts, so the caller gets a clean 429 rather than a body
// that stops partway.
func (r *rate_limiter) exhausted(key string) bool {
	r.lock.Lock()
	defer r.lock.Unlock()

	entry := r.entries[key]
	if entry == nil || now() >= entry.reset {
		return false
	}
	return entry.count >= r.limit
}

// stream_bytes_charge meters one read against the per-client and per-app budgets.
// Rounds up to whole kilobytes: a read of a few bytes still costs 1, so a peer
// dribbling single bytes cannot relay indefinitely for free.
func stream_bytes_charge(client, app string, bytes int) {
	kilobytes := (bytes + 1023) / 1024
	rate_limit_stream_client.spend(client, kilobytes)
	rate_limit_stream_app.spend(app, kilobytes)
}

// stream_bytes_refusal returns the refusal for a relay whose byte budget is
// already spent, or nil to proceed.
func stream_bytes_refusal(client, app string) error {
	if rate_limit_stream_client.exhausted(client) {
		return rate_limit_refuse(rate_limit_stream_client, client, "kilobytes relayed per minute per client")
	}
	if rate_limit_stream_app.exhausted(app) {
		return rate_limit_refuse(rate_limit_stream_app, app, "kilobytes relayed per minute")
	}
	return nil
}

// rate_limit_refuse builds the refusal for a limiter that has just declined key.
// Kept in one place so every limiter reports Retry-After from its own window
// rather than each call site deriving it, and so the log line always names which
// budget was hit while the client response never does.
func rate_limit_refuse(limiter *rate_limiter, key, what string) error {
	return &RateLimitError{
		Retry:  limiter.retry(key),
		detail: strconv.Itoa(limiter.limit) + " " + what,
	}
}

// Check if request is allowed; returns true if allowed, false if rate limited
func (r *rate_limiter) allow(key string) bool {
	return r.admit(key, r.limit)
}

// admit is allow against a limit the caller names for this key rather than
// the limiter's own, for a budget a key declares for itself (url_budget).
func (r *rate_limiter) admit(key string, limit int) bool {
	r.lock.Lock()
	defer r.lock.Unlock()

	now := now()
	entry := r.entries[key]

	if entry == nil {
		r.entries[key] = &rate_limit_entry{count: 1, reset: now + r.window}
		return true
	}

	// Window expired, reset counter
	if now >= entry.reset {
		entry.count = 1
		entry.reset = now + r.window
		return true
	}

	// Within window, check limit
	if entry.count >= limit {
		return false
	}

	entry.count++
	return true
}

// url_budget_maximum bounds the budget an app may declare: an installed app is
// trusted with its own users, not with this server's outbound capacity.
const url_budget_maximum = 1000

// url_budget is how many outbound mochi.url requests an app version may make
// a minute: what its app.json declares under limits.url, at most
// url_budget_maximum, or core's default when it declares none. One app serving
// every buyer and seller of a marketplace calls a payment API per checkout,
// and the default meant one busy minute refused the next customer's.
func url_budget(av *AppVersion) int {
	if av == nil || av.Limits.URL <= 0 {
		return rate_limit_url.limit
	}
	if av.Limits.URL > url_budget_maximum {
		return url_budget_maximum
	}
	return av.Limits.URL
}

// url_admit charges one outbound mochi.url request to the calling app, against
// the budget of the version the call runs under, answering nil when it is
// admitted and else the refusal, which names that budget, not the limiter's
// default. A call with no app context is core's own and is not charged.
func url_admit(t *sl.Thread) error {
	app := principal_app(t)
	if app == nil {
		return nil
	}
	user, _ := principal_storage(t)
	budget := url_budget(app.active(user))
	if rate_limit_url.admit(app.id, budget) {
		return nil
	}
	return &RateLimitError{
		Retry:  rate_limit_url.retry(app.id),
		detail: strconv.Itoa(budget) + " requests per minute",
	}
}

// refund gives back one request allow counted against key in its current
// window, for a request that turned out to cost nothing worth limiting.
func (r *rate_limiter) refund(key string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if entry := r.entries[key]; entry != nil && entry.count > 0 && now() < entry.reset {
		entry.count--
	}
}

// rate_limit_charge is one budget a call draws on: a limiter and the key the
// call is counted under.
type rate_limit_charge struct {
	limiter *rate_limiter
	key     string
}

// rate_limit_take takes a turn from each of charges in order and reports
// whether every one allowed it. One refusing gives back the turns taken before
// it, so a call no budget let through spends none of them.
func rate_limit_take(charges []rate_limit_charge) bool {
	for i, c := range charges {
		if !c.limiter.allow(c.key) {
			rate_limit_refund(charges[:i])
			return false
		}
	}
	return true
}

// rate_limit_refund gives back a turn rate_limit_take took from each of
// charges, for a call that in the end was not made.
func rate_limit_refund(charges []rate_limit_charge) {
	for _, c := range charges {
		c.limiter.refund(c.key)
	}
}

// since reports how long ago key's current window began, or a large sentinel
// when no window is live, so "no recent action" needs no special case.
// remote_reach uses it to bound the wait for an already-sent address request.
func (r *rate_limiter) since(key string) time.Duration {
	r.lock.Lock()
	defer r.lock.Unlock()

	entry := r.entries[key]
	if entry == nil || now() >= entry.reset {
		return time.Duration(1<<62) * time.Nanosecond
	}
	// The window began at reset - r.window; its age is now minus that.
	began := entry.reset - r.window
	return time.Duration(now()-began) * time.Second
}

// Reset counter for a key (e.g., on successful login)
func (r *rate_limiter) reset(key string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	delete(r.entries, key)
}

// Clean up expired entries
func (r *rate_limiter) cleanup() {
	r.lock.Lock()
	defer r.lock.Unlock()

	now := now()
	for key, entry := range r.entries {
		if now >= entry.reset {
			delete(r.entries, key)
		}
	}
}

// rate_limit_client_ip is the client's address on the direct connection, as
// the audit trail and the logs record it. No header moves it. A limiter keys
// on rate_limit_client_key instead.
func rate_limit_client_ip(c *gin.Context) string {
	return c.RemoteIP()
}

// rate_limit_client_key is the key every per-address limiter charges a
// request to: the client's address, an IPv6 one cut to its /64.
func rate_limit_client_key(c *gin.Context) string {
	return rate_limit_prefix(c.RemoteIP())
}

// rate_limit_prefix is the part of an address one client is taken to hold: an
// IPv4 address whole, IPv4-mapped IPv6 as the IPv4 address it maps, and other
// IPv6 the /64 it lies in, since a client is delegated at least that much and
// can send each request from another address of it. Anything that does not
// parse as an address is its own key.
func rate_limit_prefix(address string) string {
	parsed, err := netip.ParseAddr(address)
	if err != nil {
		return address
	}
	parsed = parsed.Unmap()
	if parsed.Is4() {
		return parsed.String()
	}
	prefix, err := parsed.WithZone("").Prefix(64)
	if err != nil {
		return address
	}
	return prefix.String()
}

// rate_limit_site is the /48 enclosing an IPv6 address, the largest prefix an
// end site is normally delegated: tunnel brokers and hosting providers hand
// out a /48, so one holder of it holds 65,536 of rate_limit_prefix's /64s. It
// carries its length ("2001:db8:1::/48"), so it never reads as a /64 or an
// IPv4 address. "" for IPv4, IPv4-mapped IPv6, and anything that does not
// parse as an address.
func rate_limit_site(address string) string {
	parsed, err := netip.ParseAddr(address)
	if err != nil {
		return ""
	}
	parsed = parsed.Unmap()
	if !parsed.Is6() {
		return ""
	}
	prefix, err := parsed.WithZone("").Prefix(48)
	if err != nil {
		return ""
	}
	return prefix.String()
}

// limits_configure reads [web] requests, the number of requests one address
// may make per minute before the server answers 429. The default suits
// production; a development instance driven by test suites, which mint tokens
// and drive hundreds of actions a minute from one address, raises it. Zero or
// a negative number is not a budget and leaves the default in place.
func limits_configure() {
	if n := ini_int("web", "requests", 0); n > 0 {
		rate_limit_api.limit = n
	}
}

// Middleware for general API rate limiting
func rate_limit_api_middleware(c *gin.Context) {
	if !rate_limit_api.allow(rate_limit_client_key(c)) {
		audit_rate_limit(rate_limit_client_ip(c), "api")
		respond_error(c, http.StatusTooManyRequests, "rate_limit_exceeded_please_try_again_later", "errors.rate_limit_exceeded", nil)
		c.Abort()
		return
	}

	c.Next()
}

// rate_limit_flight_maximum is how many requests one address may have in
// flight at once. The request budget counts requests as they start and says
// nothing of how long each is held: a body sent a byte at a time keeps what
// has arrived of it in memory, and an address that starts its budget's worth
// and stalls each holds all of them for as long as it likes.
const rate_limit_flight_maximum = 256

// rate_limit_flight counts each address's requests in flight.
var rate_limit_flight = struct {
	lock  sync.Mutex
	count map[string]int
}{count: map[string]int{}}

// rate_limit_flight_take counts one more request in flight for an address, or
// reports false, counting nothing, when it already has its maximum.
func rate_limit_flight_take(address string, maximum int) bool {
	rate_limit_flight.lock.Lock()
	defer rate_limit_flight.lock.Unlock()
	if rate_limit_flight.count[address] >= maximum {
		return false
	}
	rate_limit_flight.count[address]++
	return true
}

// rate_limit_flight_release counts one request of an address's as finished.
func rate_limit_flight_release(address string) {
	rate_limit_flight.lock.Lock()
	defer rate_limit_flight.lock.Unlock()
	rate_limit_flight.count[address]--
	if rate_limit_flight.count[address] <= 0 {
		delete(rate_limit_flight.count, address)
	}
}

// rate_limit_flight_middleware refuses a request from an address that already
// has rate_limit_flight_maximum in flight, and counts each other one until its
// handler returns, or, for a websocket, until it is accepted
// (rate_limit_flight_leave): a websocket is held for the life of the
// connection by design, and each user may hold only websockets_maximum. A
// request's Upgrade header exempts nothing by itself: one nothing upgrades is
// counted to its end like any other.
func rate_limit_flight_middleware(c *gin.Context) {
	address := rate_limit_client_key(c)
	if !rate_limit_flight_take(address, rate_limit_flight_maximum) {
		audit_rate_limit(rate_limit_client_ip(c), "flight")
		respond_error(c, http.StatusTooManyRequests, "rate_limit_exceeded_please_try_again_later", "errors.rate_limit_exceeded", nil)
		c.Abort()
		return
	}
	var once sync.Once
	release := func() { once.Do(func() { rate_limit_flight_release(address) }) }
	c.Set(rate_limit_flight_key, release)
	defer release()
	c.Next()
}

// rate_limit_flight_key is where rate_limit_flight_middleware leaves a
// request's release in its context.
const rate_limit_flight_key = "rate_limit_flight_release"

// rate_limit_flight_leave gives back the in-flight count of a request whose
// connection a websocket handler has just accepted, once however often it is
// called.
func rate_limit_flight_leave(c *gin.Context) {
	if value, found := c.Get(rate_limit_flight_key); found {
		if release, ok := value.(func()); ok {
			release()
		}
	}
}

// Per-account login throttle for the guessable factors, keyed by uid so it
// follows the account across rotating addresses. A reservation gate, not a
// read-then-sleep: each attempt claims the next slot under the lock, so
// concurrent guesses cannot all slip through on one pre-failure count. Past
// account_wait_maximum it refuses (429).
type account_gate_entry struct {
	failures int
	pending  int   // reservations issued but not yet settled (in-flight attempts)
	next     int64 // unix seconds: earliest the next attempt may verify
	seen     int64 // last activity, for cleanup
}

type account_gate struct {
	lock    sync.Mutex
	entries map[string]*account_gate_entry
}

// account_login is the gate keyed on account and source address
// (account_key): one address guessing at one account is serialised, then
// refused, without touching the owner's own address.
var account_login = &account_gate{entries: make(map[string]*account_gate_entry)}

// account_shared spaces attempts on one account across every source address,
// so rotating addresses does not multiply the guess rate, and refuses an
// attempt it has no slot for, as account_login does: an attempt that waited
// and then verified anyway would let any number run at once. A stranger's
// flood can therefore cost the owner a guessable factor for a while, never the
// emailed code, a passkey or OAuth, which no gate stands in front of.
var account_shared = &account_gate{entries: make(map[string]*account_gate_entry)}

// account_key is account_login's key: the account and the address guessing at
// it, as rate_limit_client_key gives it.
func account_key(uid string, address string) string {
	return uid + "\n" + address
}

// Tunables (vars, not consts, so tests can adjust them). The first few
// failures reserve at the floor spacing; beyond that the spacing doubles up to
// account_wait_maximum, which is also the deepest queue a request will wait in
// before being refused outright.
var (
	account_gate_free          = 3
	account_gate_floor   int64 = 1   // seconds between consecutive slots at minimum
	account_wait_maximum int64 = 8   // seconds: refuse rather than wait/hold longer
	account_gate_ttl     int64 = 900 // seconds idle before an entry is dropped
)

// account_gate_spacing is the gap (seconds) reserved between consecutive
// verification slots given the failures seen so far — always at least the
// floor, so even a burst with no failures yet is serialised.
func account_gate_spacing(failures int) int64 {
	steps := failures - account_gate_free
	if steps <= 0 {
		return account_gate_floor
	}
	if steps > 20 { // guard the shift below from overflowing
		return account_wait_maximum
	}
	gap := int64(1) << (steps - 1) // 1, 2, 4, 8, ...
	if gap > account_wait_maximum {
		return account_wait_maximum
	}
	if gap < account_gate_floor {
		return account_gate_floor
	}
	return gap
}

// reserve atomically assigns this attempt a verification slot, returning the
// seconds to wait and false when the queue is deeper than account_wait_maximum
// - in which case the caller answers 429 instead of holding a goroutine.
func (g *account_gate) reserve(uid string) (int64, bool) {
	g.lock.Lock()
	defer g.lock.Unlock()
	now := now()
	entry := g.entries[uid]
	if entry == nil {
		entry = &account_gate_entry{}
		g.entries[uid] = entry
	}
	entry.seen = now
	start := entry.next
	if start < now {
		start = now
	}
	wait := start - now
	// Accept only when the whole slot (wait plus the spacing it reserves) fits
	// inside the window, so entry.next never climbs past now+account_wait_maximum
	// under sustained load. A front-of-queue attempt always fits.
	gap := account_gate_spacing(entry.failures)
	if wait+gap > account_wait_maximum {
		return wait, false
	}
	entry.next = start + gap
	entry.pending++
	return wait, true
}

// cancel gives back a reservation from reserve for an attempt that will not
// verify, because the other gate refused it. Its outcome counts neither way,
// and the slot it took stays taken: spacing is only ever widened.
func (g *account_gate) cancel(uid string) {
	g.lock.Lock()
	defer g.lock.Unlock()
	if entry := g.entries[uid]; entry != nil && entry.pending > 0 {
		entry.pending--
	}
}

// refused reports whether reserve would turn this account away, without
// mutating the entry. It mirrors reserve's window test exactly.
func (g *account_gate) refused(uid string) bool {
	if uid == "" {
		return true
	}
	g.lock.Lock()
	defer g.lock.Unlock()
	entry := g.entries[uid]
	if entry == nil {
		return false
	}
	start := entry.next
	if start < now() {
		start = now()
	}
	return (start-now())+account_gate_spacing(entry.failures) > account_wait_maximum
}

// done settles a reservation from reserve. A wrong guess widens the spacing; a
// correct one clears the penalty but drops the entry only when no other
// reservation is still sleeping, so a mid-flight success cannot rewind their
// slots.
func (g *account_gate) done(uid string, ok bool) {
	g.lock.Lock()
	defer g.lock.Unlock()
	entry := g.entries[uid]
	if entry == nil {
		return
	}
	if entry.pending > 0 {
		entry.pending--
	}
	entry.seen = now()
	if !ok {
		entry.failures++
		return
	}
	if entry.pending == 0 {
		delete(g.entries, uid)
		return
	}
	entry.failures = 0
}

func (g *account_gate) cleanup() {
	g.lock.Lock()
	defer g.lock.Unlock()
	now := now()
	for uid, entry := range g.entries {
		if entry.pending == 0 && now-entry.seen > account_gate_ttl && entry.next <= now {
			delete(g.entries, uid)
		}
	}
}

// account_gate_guard reserves a slot on both gates and waits out the longer
// delay. False means it already answered 429 and the caller should return:
// either gate may refuse, and an attempt neither gives a slot never verifies.
// Otherwise the caller MUST settle exactly once with account_gate_settle.
func account_gate_guard(c *gin.Context, uid string) bool {
	key := account_key(uid, rate_limit_client_key(c))
	wait, ok := account_login.reserve(key)
	if ok {
		shared, fits := account_shared.reserve(uid)
		if !fits {
			account_login.cancel(key)
			wait, ok = shared, false
		} else if shared > wait {
			wait = shared
		}
	}
	if !ok {
		audit_rate_limit(rate_limit_client_ip(c), "account")
		c.Header("Retry-After", strconv.FormatInt(max(wait, 1), 10))
		respond_error(c, http.StatusTooManyRequests, "too_many_login_attempts_please_try_again_later", "errors.too_many_logins", nil)
		return false
	}
	if wait > 0 {
		time.Sleep(time.Duration(wait) * time.Second)
	}
	return true
}

// account_gate_settle reports the outcome of a guarded attempt to both gates.
func account_gate_settle(c *gin.Context, uid string, verified bool) {
	account_login.done(account_key(uid, rate_limit_client_key(c)), verified)
	account_shared.done(uid, verified)
}

// The account gates space guesses at a guessable factor - an authenticator
// code, six digits with three accepted at any moment, or a recovery code - and
// the failures table in sessions.db bounds them: every wrong one counts against
// the account, from whatever address, and once account_failures_maximum have
// been made neither factor opens a sign-in for the account any more. The
// emailed code, a passkey or OAuth still does, and clears the count; an
// authenticator code still completes a sign-in one of them began. A count is
// forgotten account_failures_expiry after its last failure. Variables, not
// constants, so tests can adjust them.
var (
	account_failures_maximum       = 10
	account_failures_expiry  int64 = 86400 // seconds
)

// account_failures_tripped reports whether an account has had
// account_failures_maximum wrong guesses at its guessable factors with none
// forgotten yet.
func account_failures_tripped(uid string) bool {
	if uid == "" {
		return false
	}
	row, _ := db_open("db/sessions.db").row("select count from failures where user=? and updated>=?", uid, now()-account_failures_expiry)
	return row != nil && row_int(row, "count") >= int64(account_failures_maximum)
}

// account_failures_add counts one wrong guess at a guessable factor against an
// account, starting the count again when the last was forgotten.
func account_failures_add(uid string) {
	if uid == "" {
		return
	}
	moment := now()
	db_open("db/sessions.db").exec("insert into failures (user, count, updated) values (?, 1, ?) on conflict(user) do update set count=case when failures.updated<? then 1 else failures.count+1 end, updated=excluded.updated",
		uid, moment, moment-account_failures_expiry)
}

// account_failures_clear forgets an account's count, once one of its
// unguessable factors has signed it in.
func account_failures_clear(uid string) {
	if uid == "" {
		return
	}
	db_open("db/sessions.db").exec("delete from failures where user=?", uid)
}

// account_failures_sweep drops the counts already forgotten, and the
// authenticator locks whose run and trips are.
func account_failures_sweep() {
	cutoff := now() - account_failures_expiry
	sessions := db_open("db/sessions.db")
	sessions.exec_bg("failures sweep", "delete from failures where updated<?", cutoff)
	sessions.exec_bg("lockouts sweep", "delete from lockouts where updated<? and expires<?", cutoff, cutoff)
}

// An authenticator code made after another factor proved the sign-in is still
// a guess, and whoever makes it already holds that factor (the account's
// mailbox, its provider, or its passkey), which clears the failures count. So
// those codes have a run of their own in lockouts, which no other factor
// clears: once account_failures_maximum are wrong in a row the authenticator
// is refused for account_lockout_base, doubling with each further trip up to
// account_lockout_maximum, and the owner is told by email. A right code ends
// the run but not the trips, which are forgotten account_failures_expiry after
// the last lock ends with no wrong code since. Variables, not constants, so
// tests can adjust them.
var (
	account_lockout_base    int64 = 3600   // seconds
	account_lockout_maximum int64 = 604800 // seconds
)

// account_lockout_until answers when the authenticator lock on an account
// ends, or 0 when it is not locked. A lock that cannot be read is taken as
// held: it is a refusal that could not be checked.
func account_lockout_until(uid string) int64 {
	if uid == "" {
		return 0
	}
	row, err := db_open("db/sessions.db").row("select expires from lockouts where user=? and expires>?", uid, now())
	if err != nil {
		warn("Authenticator lock for %q could not be read: %v", uid, err)
		return now() + account_lockout_base
	}
	if row == nil {
		return 0
	}
	return row_int(row, "expires")
}

// account_lockout_length is how long the trips'th lock lasts.
func account_lockout_length(trips int64) int64 {
	length := account_lockout_base
	for i := int64(1); i < trips && length < account_lockout_maximum; i++ {
		length *= 2
	}
	return min(length, account_lockout_maximum)
}

// account_lockout_add counts one wrong authenticator code made after another
// factor, and answers when the lock it tripped ends, or 0 when it tripped
// none. A run and its trips long forgotten start again.
func account_lockout_add(uid string) int64 {
	if uid == "" {
		return 0
	}
	moment := now()
	cutoff := moment - account_failures_expiry
	sessions := db_open("db/sessions.db")
	row, err := sessions.row("insert into lockouts (user, count, trips, expires, updated) values (?, 1, 0, 0, ?) on conflict(user) do update set count=case when lockouts.updated<? and lockouts.expires<? then 1 else lockouts.count+1 end, trips=case when lockouts.updated<? and lockouts.expires<? then 0 else lockouts.trips end, updated=excluded.updated returning count, trips",
		uid, moment, cutoff, cutoff, cutoff, cutoff)
	if err != nil || row == nil {
		warn("Authenticator run for %q could not be counted: %v", uid, err)
		return 0
	}
	if row_int(row, "count") < int64(account_failures_maximum) {
		return 0
	}
	trips := row_int(row, "trips") + 1
	expires := moment + account_lockout_length(trips)
	// Only the guess that reached the run trips it, however many arrive
	// together: the others find the count already started again.
	row, err = sessions.row("update lockouts set count=0, trips=?, expires=?, updated=? where user=? and count>=? returning trips", trips, expires, moment, uid, account_failures_maximum)
	if err != nil || row == nil {
		return 0
	}
	return expires
}

// account_lockout_clear ends the run after a right authenticator code; the
// trips stay, so a guesser the owner interrupts meets the next lock doubled.
func account_lockout_clear(uid string) {
	if uid == "" {
		return
	}
	db_open("db/sessions.db").exec_bg("lockout clear", "update lockouts set count=0 where user=?", uid)
}

// rate_limit_password charges one password tried at another network's sign-in
// from a client address on a domain to the sign-in limit, and audits the
// address once it has had its tries: false where it has. The tries are counted
// per address and domain, apart from Mochi's own sign-in routes, so failures
// through one domain show nothing at another the server answers for; an
// account signs in only on its own domain (signin_arrived), so no account's
// tries grow. The caller answers the refusal in its protocol's terms
// (rate_limit_password_retry), and gives the try back once the password is
// right (rate_limit_password_refund), so that only wrong ones count, as on
// Mochi's own sign-in routes.
func rate_limit_password(ip string, domain string, network string) bool {
	if rate_limit_login.allow(rate_limit_password_key(ip, domain)) {
		return true
	}
	audit_repeated_failures(ip, rate_limit_login.limit, network)
	return false
}

// rate_limit_password_key is the count a password tried from an address on a
// domain is charged to (rate_limit_domain).
func rate_limit_password_key(ip string, domain string) string {
	return rate_limit_prefix(ip) + " " + rate_limit_domain(domain)
}

// rate_limit_domain is a host as a count kept per domain names it: the domain
// as the server keeps it, without a port, a host under a wildcard domain
// counting as the wildcard. A host the server does not serve is "", one
// count with every other such host, so a request cannot open, and make the
// server hold, a new count with each name or port it sends.
func rate_limit_domain(host string) string {
	if d := domain_lookup(host); d != nil {
		return d.Domain
	}
	return ""
}

// rate_limit_password_refund gives back the try a right password was charged.
// Only that one: a sign-in to an account of the caller's own forgives nothing
// of what the address spent on someone else's.
func rate_limit_password_refund(ip string, domain string) {
	rate_limit_login.refund(rate_limit_password_key(ip, domain))
}

// rate_limit_password_retry is how many seconds an address refused a password
// on a domain waits before it may try again, at least one.
func rate_limit_password_retry(ip string, domain string) int {
	return max(rate_limit_login.retry(rate_limit_password_key(ip, domain)), 1)
}

// rate_limit_login_middleware bounds the failed requests an address may make
// to the sign-in routes. A request is charged as it starts, so concurrent ones
// cannot all slip under the limit, and given back when its answer is not an
// error: what is counted is wrong codes, unknown accounts and refused
// ceremonies, and signing in to an account of one's own - which anyone may -
// buys no more of them.
func rate_limit_login_middleware(c *gin.Context) {
	key := rate_limit_client_key(c)
	if !rate_limit_login_admit(c, rate_limit_login, key) {
		return
	}

	c.Next()

	if c.Writer.Status() < http.StatusBadRequest {
		rate_limit_login.refund(key)
	}
}

// rate_limit_login_charge bounds the sign-in routes whose success is itself
// what is bounded, so it is never given back: the first step answers for any
// address whether it has an account and which factors it signs in with, a
// code request mails the address it names, and a passkey or provider sign-in's
// begin stores a ceremony for anyone who asks. They are charged to
// rate_limit_starts, apart from the failures rate_limit_login counts, so
// honest sign-ins from a shared address leave room for a mistyped code, and
// wrong codes for the people starting.
func rate_limit_login_charge(c *gin.Context) {
	if rate_limit_login_admit(c, rate_limit_starts, rate_limit_client_key(c)) {
		c.Next()
	}
}

// rate_limit_login_admit charges one request to limiter, the address's
// sign-in limit, answering the refusal and auditing the address once it has
// had its tries.
func rate_limit_login_admit(c *gin.Context, limiter *rate_limiter, key string) bool {
	if limiter.allow(key) {
		return true
	}
	ip := rate_limit_client_ip(c)
	audit_rate_limit(ip, "login")
	audit_repeated_failures(ip, limiter.limit, "login")
	respond_error(c, http.StatusTooManyRequests, "too_many_login_attempts_please_try_again_later", "errors.too_many_logins", nil)
	c.Abort()
	return false
}

// Background cleanup goroutine for expired rate limit entries
func ratelimit_manager() {
	for range time.Tick(time.Minute) {
		ratelimit_sweep()
	}
}

// ratelimit_sweep drops every limiter's expired entries, once a minute.
func ratelimit_sweep() {
	rate_limit_api.cleanup()
	rate_limit_static.cleanup()
	rate_limit_host.cleanup()
	rate_limit_provoked.cleanup()
	// Keyed on a host and an address a sender names, on a client's address
	// or on a peer's, so each grows from remote input until swept.
	network_unverified.cleanup()
	network_disowns.cleanup()
	rate_limit_webmention.cleanup()
	rate_limit_websub.cleanup()
	rate_limit_registration.cleanup()
	rate_limit_proofs.cleanup()
	rate_limit_authorize.cleanup()
	rate_limit_world_publish.cleanup()
	rate_limit_world_gossip.cleanup()
	rate_limit_world_inbound.cleanup()
	account_login.cleanup()
	account_shared.cleanup()
	account_stepup.cleanup()
	account_failures_sweep()
	rate_limit_login.cleanup()
	rate_limit_starts.cleanup()
	rate_limit_code.cleanup()
	rate_limit_verification.cleanup()
	rate_limit_verification_sender.cleanup()
	rate_limit_p2p.cleanup()
	rate_limit_p2p_signatures.cleanup()
	rate_limit_pubsub_in.cleanup()
	rate_limit_pubsub_host.cleanup()
	rate_limit_pubsub_control.cleanup()
	rate_limit_peer_request.cleanup()
	rate_limit_record_relay.cleanup()
	rate_limit_relay_probe.cleanup()
	rate_limit_entry_withdraw.cleanup()
	rate_limit_entry_ghosts.cleanup()
	rate_limit_entity_request.cleanup()
	rate_limit_entity_lookup.cleanup()
	rate_limit_directory_request.cleanup()
	rate_limit_directory_burst.cleanup()
	rate_limit_directory_queue.cleanup()
	rate_limit_directory_sender.cleanup()
	rate_limit_directory_callers.cleanup()
	rate_limit_directory_caller.cleanup()
	rate_limit_directory_answer.cleanup()
	rate_limit_directory_answers.cleanup()
	rate_limit_url.cleanup()
	rate_limit_net_send.cleanup()
	rate_limit_broadcast.cleanup()
	rate_limit_broadcast_app.cleanup()
	rate_limit_broadcast_resync.cleanup()
	rate_limit_git_archive.cleanup()
	domains_automatic_lookups.cleanup()
	domains_automatic_share.cleanup()
	// Keyed on values a caller chooses, so the map grows from remote
	// input until swept. rate_limit_stream_client is keyed on the app
	// AND the client address, so its ceiling is the address space.
	rate_limit_directory_sync.cleanup()
	rate_limit_directory_push.cleanup()
	rate_limit_profile.cleanup()
	rate_limit_entity_create.cleanup()
	rate_limit_remote_caller.cleanup()
	rate_limit_remote_entity.cleanup()
	rate_limit_remote_stranger.cleanup()
	rate_limit_stream_client.cleanup()
	rate_limit_stream_outbound.cleanup()
	// Keyed on an app id, so bounded by what is installed. Swept anyway:
	// a list that covers most limiters invites the next reader to assume
	// each omission was deliberate.
	rate_limit_refusal_log.cleanup()
	rate_limit_remote.cleanup()
	rate_limit_remote_strangers.cleanup()
	rate_limit_stream_app.cleanup()
}

// account_stepup is the guessing gate for step-up re-authentication, keyed on
// the account like account_login and with the same spacing. Separate on
// purpose: a shared bucket would let a step-up attacker exhaust the user's
// LOGIN budget.
var account_stepup = &account_gate{entries: make(map[string]*account_gate_entry)}

// stepup_gate_reserve sleeps out the spacing this account has earned, reporting
// false when the queue is deeper than account_wait_maximum. Settle every
// reservation with stepup_gate_done - a wrong guess is what widens the spacing.
func stepup_gate_reserve(uid string) bool {
	if uid == "" {
		return false
	}
	wait, ok := account_stepup.reserve(uid)
	if !ok {
		return false
	}
	if wait > 0 {
		time.Sleep(time.Duration(wait) * time.Second)
	}
	return true
}

// stepup_gate_refused reports whether stepup_gate_reserve would turn this
// account away right now, taking no slot and sleeping for nothing. A caller
// that cannot catch an error - Starlark has no try/except - pre-checks with
// this so a throttled attempt becomes its own refusal rather than an aborted
// handler, which core reports as a 500 and mails to the operator.
func stepup_gate_refused(uid string) bool {
	return account_stepup.refused(uid)
}

// stepup_gate_done settles a reservation from stepup_gate_reserve.
func stepup_gate_done(uid string, verified bool) {
	account_stepup.done(uid, verified)
}

// stream_outbound_charge meters bytes an app has written to a peer.
func stream_outbound_charge(app string, bytes int) {
	rate_limit_stream_outbound.spend(app, (bytes+1023)/1024)
}

// stream_outbound_refusal reports whether the app has spent its outbound budget.
func stream_outbound_refusal(app string) error {
	if rate_limit_stream_outbound.exhausted(app) {
		return rate_limit_refuse(rate_limit_stream_outbound, app, "kilobytes written per minute")
	}
	return nil
}
