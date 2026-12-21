// Mochi server: Events
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	sl "go.starlark.net/starlark"
	rd "runtime/debug"
	"strings"
	"sync"

	"github.com/fxamacker/cbor/v2"
	multiaddr "github.com/multiformats/go-multiaddr"
)

type Event struct {
	id              int64
	message         string
	from            string
	to              string
	service         string
	event           string
	sender_app      string
	sender_services []string
	peer            string
	origin          string // pubsub only: signature-verified originating peer (GetFrom); "" for direct streams
	content         map[string]any
	expires         string // pubsub only: the signed freshness bound, so a handler can persist the announcement verbatim
	signature       []byte // pubsub only: the entity signature over the whole frame, verified before routing
	user            *User
	app             *App
	db              *DB
	stream          *Stream
	payer           *remote_payer // loopback only: the caller on this server whose request this is (remote_caller)
	// opened is set when the event came in on a stream opened for it
	// (stream_dispatch), the only way an internal stream protocol is served
	// (event_stream).
	opened bool
	// network is the address class of the connection the event arrived on
	// (event_network), "" when it is not known: a broadcast, a self-loop, a
	// buffered event replayed. site is the class of the IPv6 /48 enclosing
	// that address, "" for IPv4. relayed is set when that connection came
	// through a relay, whose own address the classes then name.
	network string
	site    string
	relayed bool
}

// event_network_secret is the key event_network classes addresses under,
// read once from networks.db (networks_key); nil until it could be.
var (
	event_network_secret      []byte
	event_network_secret_lock sync.Mutex
)

// event_network is the address class of a connection's remote address, as
// e.header("network") gives it to a handler: an HMAC under a key of this
// server's own of the IPv4 address or IPv6 /64 the connection came from
// (rate_limit_prefix), so an app can count requests by network without
// learning addresses, and identities a host mints share its class. site, as
// e.header("site") gives it, is the HMAC under the same key of the IPv6 /48
// enclosing the address (rate_limit_site), so a host holding a /48, and with
// it 65,536 /64s, is still one key an app can count; it is "" for IPv4,
// whose whole address is its only class. relayed says the connection came
// through a relay: the address is then the relay's. Both classes are "" for
// an address with no IP in it, or before the key can be read.
func event_network(address multiaddr.Multiaddr) (network string, site string, relayed bool) {
	if address == nil {
		return "", "", false
	}
	_, err := address.ValueForProtocol(multiaddr.P_CIRCUIT)
	relayed = err == nil
	ip := ""
	for _, protocol := range []int{multiaddr.P_IP4, multiaddr.P_IP6} {
		if value, err := address.ValueForProtocol(protocol); err == nil {
			ip = value
			break
		}
	}
	if ip == "" {
		return "", "", relayed
	}
	event_network_secret_lock.Lock()
	if event_network_secret == nil {
		guard("event network key", nil, func() {
			if key := networks_key("events-network", key_p256); key != "" {
				event_network_secret = []byte(key)
			}
		})
	}
	secret := event_network_secret
	event_network_secret_lock.Unlock()
	if secret == nil {
		return "", "", relayed
	}
	class := func(prefix string) string {
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte(prefix))
		return hex.EncodeToString(mac.Sum(nil)[:16])
	}
	network = class(rate_limit_prefix(ip))
	// A /48's text ends /48 ("2001:db8:1::/48"), a /64's /64 and an IPv4
	// address carries no length, so a site's input never equals a network's.
	if prefix := rate_limit_site(ip); prefix != "" {
		site = class(prefix)
	}
	return network, site, relayed
}

var (
	events_lock       = &sync.Mutex{}
	event_next  int64 = 1
)

func event_id() int64 {
	events_lock.Lock()
	id := event_next
	event_next = event_next + 1
	events_lock.Unlock()
	return id
}

// events_init wires the broadcast pending-drain dispatcher; called from
// main_serve.
func events_init() {
	// Decoupled via a package-level var so broadcast_pending.go does not have to
	// depend on the routing graph.
	broadcast_pending_dispatch = broadcast_pending_dispatch_run
}

// broadcast_pending_dispatch_run replays one buffered row. sysdb is the per-app
// system DB where pending rows live; the handler runs against the app's data
// DB, opened here, so mochi.db.* reaches the app's own tables. False on lookup
// or handler failure, leaving the row for a future drain.
func broadcast_pending_dispatch_run(row *broadcast_pending_row, sysdb *DB) bool {
	if sysdb == nil || sysdb.user == nil {
		return false
	}
	a := app_for_service(sysdb.user, row.Service)
	if a == nil {
		return false
	}
	av := a.active(sysdb.user)
	if av == nil {
		return false
	}
	apps_lock.Lock()
	ae, ok := av.Events[row.Event]
	if !ok {
		ae, ok = av.Events[""]
	}
	apps_lock.Unlock()
	if !ok {
		return false
	}
	// Same reason as the live event path: a drained broadcast can be an app's
	// first contact with this user, and its handler needs the app's default
	// grants in place before it runs.
	app_user_setup(sysdb.user, a.id)
	var content map[string]any
	if err := cbor.Unmarshal(row.Content, &content); err != nil {
		info("Broadcast pending drain: decode content failed for seq=%d (peer=%s, entity=%s, key=%s): %v", row.Sequence, row.Peer, row.From, row.Key, err)
		return false
	}
	// Open the data DB so the handler's mochi.db.* writes land in
	// the app's regular tables. Apps without a declared data DB
	// (av.Database.File == "") get e.db == nil; the handler is
	// expected to cope (most don't call mochi.db at all).
	var datadb *DB
	if av.Database.File != "" {
		datadb = db_app(sysdb.user, a)
		if datadb == nil {
			debug("Broadcast pending drain: cannot open data DB for app %q (user %q)", a.id, sysdb.user.UID)
			return false
		}
		defer datadb.close()
	}
	e := &Event{
		id:              event_id(),
		message:         row.Message,
		from:            row.From,
		to:              row.To,
		service:         row.Service,
		event:           row.Event,
		sender_app:      row.SenderApp,
		sender_services: split_services(row.SenderServices),
		peer:            row.Peer,
		content:         content,
		user:            sysdb.user,
		app:             a,
		db:              datadb,
	}
	// A buffered row this receiver must not apply is applied as a no-op: the
	// drain advances past it, which is all the live path does for one.
	if broadcast_skip_for(sysdb.user, row.From, row.To, content) {
		return true
	}
	if err := e.run_handler(a, av, ae); err != nil {
		debug("Broadcast pending drain: handler failed for seq=%d (peer=%s, entity=%s, key=%s): %v", row.Sequence, row.Peer, row.From, row.Key, err)
		return false
	}
	return true
}

// Get a string field from the content segment of a received event
func (e *Event) get(field string, def string) string {
	result, found := e.content[field]
	if found {
		if s, ok := result.(string); ok {
			return s
		}
	}
	return def
}

// event_target picks the app an event goes to: the app the user or the system
// binds the service the sender named to. An event addressed to an app's own
// entity goes to that app instead only when it handles the event and provides
// that service, or no app here provides it: the service says what is asked
// for, and an app's entity is also where other services' requests about the
// app are sent - its publisher's, which an app declaring an event of the same
// name, such as `information`, otherwise answered in the publisher's place. A
// core service is always core's. Shared by Event.route and event_admit, so the
// app a frame is admitted for and keyed on is the app it runs in.
func event_target(user *User, to, service, event string) *App {
	if core := internal_service_app(service); core != nil {
		return core
	}
	handler := app_for_service(user, service)
	if a := app_by_id(to); a != nil && a != handler {
		if av := a.active(user); av != nil {
			if _, ok := av.event(event); ok && (handler == nil || av.provides(service)) {
				return a
			}
		}
	}
	return handler
}

// event_broadcast reports whether event is one of the broadcast events core
// handles for every app, which no app declares.
func event_broadcast(event string) bool {
	return event == "broadcast/resync" || event == "broadcast/acknowledge" || event == "broadcast/floor"
}

// event_admit decides whether an inbound event can be delivered before anything
// of it is marked, queued or read: the app it goes to, or the failure reason
// that refuses it. It answers as Event.route would for an unknown app, version
// or event, and for a sender that is not authenticated to an event that does not
// accept one - none of which a retry can change, so all are fail_unsupported.
// user is the owner of the event's target, nil for none.
func event_admit(user *User, to, service, event, from string) (*App, string) {
	a := event_target(user, to, service, event)
	if a == nil {
		return nil, fail_unsupported
	}
	if dev_reload && a.latest != nil {
		a.latest.reload()
	}
	av := a.active(user)
	if av == nil {
		return nil, fail_unsupported
	}
	if event_broadcast(event) {
		if from == "" || user == nil {
			return nil, fail_unsupported
		}
		return a, ""
	}
	ae, found := av.event(event)
	if !found || (from == "" && !ae.Anonymous) {
		return nil, fail_unsupported
	}
	return a, ""
}

// event_refusal is an Event.route failure no retry can change: the event is
// for no one here, no app takes it, or its sender may not send it. reason is
// the wire failure reason the sender hears (worker_failure_reason), which
// fail_dispositions makes a drop.
type event_refusal struct {
	reason string
	err    error
}

func (r *event_refusal) Error() string { return r.err.Error() }
func (r *event_refusal) Unwrap() error { return r.err }

// event_refuse builds an event_refusal answered with reason.
func event_refuse(reason, format string, args ...any) error {
	return &event_refusal{reason: reason, err: fmt.Errorf(format, args...)}
}

// Route a received event to the correct app. Returns error on failure. A
// caller that has resolved the target (target_resolve) sets e.to to the entity
// id and e.user to its owner, and it is not looked up again.
func (e *Event) route() error {
	if e.to != "" && e.user == nil {
		to, user, reason := target_resolve(e.to)
		e.to = to
		if reason != "" {
			debug("Event dropping to user %q: %s", e.to, reason)
			return event_refuse(reason, "user %q: %s", e.to, reason)
		}
		e.user = user
	}
	// A worker or stream that resolved the target before its owner was
	// removed: answered as an unknown user, as it would have been had it
	// arrived after (user_absent).
	if e.user != nil && user_absent(e.user.UID) {
		debug("Event dropping to absent user %q", e.user.UID)
		return event_refuse(fail_unknown_user, "absent user %q", e.user.UID)
	}

	a := event_target(e.user, e.to, e.service, e.event)
	if a == nil {
		debug("Event dropping to unknown service %q", e.service)
		return event_refuse(fail_unsupported, "unknown service %q", e.service)
	}
	e.app = a
	if dev_reload && a.latest != nil {
		a.latest.reload()
	}

	// Get the version to use for this event
	av := a.active(e.user)
	if av == nil {
		// The same nil the app_by_id branch screens for, reached by service instead:
		// app_external registers an app before its version loads, so a failed load
		// leaves an empty map that app_for_service_resolve can reach from the wire.
		debug("Event dropping to app %q with no active version for service %q", a.id, e.service)
		return event_refuse(fail_unsupported, "no active version for app %q", a.id)
	}

	// System broadcast events. Handled internally, bypassing app-level
	// event registration since every subscription app gets the same
	// mechanism for free.
	if event_broadcast(e.event) {
		if e.from == "" {
			info("Event dropping unsigned broadcast event %q to app %q", e.event, a.id)
			return event_refuse(fail_unsupported, "unsigned broadcast event")
		}
		if e.user == nil {
			info("Event dropping broadcast event for nil user")
			return event_refuse(fail_unsupported, "broadcast event requires user")
		}
		// Broadcast tables live in the per-app system DB (app.db), not the app's
		// writable data DB, so apps cannot tamper with metadata the server reads back
		// trustingly.
		e.db = db_app_system(e.user, a)
		if e.db == nil {
			info("Event app %q failed to open system database", a.id)
			return fmt.Errorf("no system database")
		}
		defer e.db.close()
		switch e.event {
		case "broadcast/resync":
			return e.broadcast_resync(a, av)
		case "broadcast/acknowledge":
			return e.broadcast_acknowledge()
		case "broadcast/floor":
			return e.broadcast_floor(a)
		}
	}

	// Find event in app
	ae, found := av.event(e.event)

	if !found {
		debug("Event dropping to unknown event %q in app %q for service %q", e.event, a.id, e.service)
		return event_refuse(fail_unsupported, "unknown event %q", e.event)
	}
	if ae.stream && !e.opened {
		debug("Event dropping stream protocol %q for service %q from peer %q: not on a stream", e.event, e.service, e.peer)
		return event_refuse(fail_unsupported, "stream event %q off a stream", e.event)
	}

	// Seed the app's default permissions, as web_action does for an HTTP action:
	// an inbound event can be a user's first touch of an app, and a handler denied
	// a permissioned service fails silently, with no user in front of it.
	app_user_setup(e.user, a.id)

	// Load a database file for the app
	if av.Database.File != "" {
		if e.user == nil {
			info("Event dropping broadcast for service requiring user")
			return event_refuse(fail_unsupported, "broadcast for service requiring user")
		}

		e.db = db_app(e.user, a)
		if e.db == nil {
			info("Event app %q has no database file", a.id)
			return fmt.Errorf("no database file")
		}
		defer e.db.close()
	}

	// Reject events without a verified sender (unless anonymous is allowed)
	if e.from == "" && !ae.Anonymous {
		info("Event dropping unsigned message to app %q", a.id)
		audit_message_rejected("", "unsigned")
		return event_refuse(fail_unsupported, "unsigned message")
	}

	// A ROUTING HINT, NOT AUTHORIZATION. This list and the services list below
	// match fields the sender writes about ITSELF; the claim signature covers who
	// is speaking, never what app they run. A handler that must restrict its
	// callers authorises on e.header("from"), the authenticated sender.
	if len(ae.Apps) > 0 {
		allowed := false
		for _, entry := range ae.Apps {
			switch v := entry.(type) {
			case bool:
				if v && e.sender_app == a.id {
					allowed = true
				}
			case string:
				if e.sender_app == v {
					allowed = true
				}
			}
		}
		if !allowed {
			info("Event dropping message from app %q not in allowed list for event %q in app %q", e.sender_app, e.event, a.id)
			return event_refuse(fail_unsupported, "app %q not allowed", e.sender_app)
		}
	}

	// Check sender services against allowed services list (if specified)
	// Skip for anonymous senders (e.from == "") since they have no services context
	if len(ae.Services) > 0 && e.from != "" {
		allowed := false
		for _, entry := range ae.Services {
			if entry == "." {
				// "." means sender must handle the same service being called
				if string_in_slice(e.service, e.sender_services) {
					allowed = true
				}
			} else {
				// Named service: sender must handle that specific service
				if string_in_slice(entry, e.sender_services) {
					allowed = true
				}
			}
		}
		if !allowed {
			info("Event dropping message: sender services %v not in allowed list for event %q in app %q", e.sender_services, e.event, a.id)
			return event_refuse(fail_unsupported, "sender services not allowed")
		}
	}

	// Broadcast gap detection. Events carrying _key + _sequence are part of a
	// sequenced stream: the one the sender e.from sends under the key from
	// e.peer. Duplicates are dropped, out-of-order events buffered in pending
	// and acknowledged, and received advanced after a successful handler.
	// Keyed on the sender as well as its peer: each member of a chat numbers
	// its own stream from 1 under the chat's key, and any user of a server
	// could otherwise move the watermark of another's stream from it.
	// Tracking lives in the per-app system DB; the handler runs against e.db.
	bkey, _ := e.content[broadcast_content_key].(string)
	bseq := event_int64(e.content[broadcast_content_sequence])
	if len(bkey) > broadcast_key_maximum {
		info("Event dropping %q to app %q: its broadcast key is over %d bytes", e.event, a.id, broadcast_key_maximum)
		return event_refuse(fail_unsupported, "broadcast key over %d bytes", broadcast_key_maximum)
	}
	broadcast_check := bkey != "" && bseq > 0 && e.peer != "" && e.from != "" && e.user != nil
	var bdb *DB
	if broadcast_check {
		bdb = db_app_system(e.user, a)
		if bdb == nil {
			info("Event app %q failed to open system database for broadcast tracking", a.id)
			return fmt.Errorf("no system database")
		}
		defer bdb.close()
		last := broadcast_received_inbound(bdb, e.peer, e.from, bkey, bseq)
		class := broadcast_inbound_class(last, bseq)
		// Receive-side, since existing logs hold events a replay would re-emit;
		// the drain applies the same rule to a buffered row - see
		// broadcast_pending_dispatch_run.
		skip := broadcast_skip_for(e.user, e.from, e.to, e.content)
		action := broadcast_inbound_action(class, skip)
		if action == "drop" {
			//debug("Broadcast duplicate seq=%d <= last=%d for (peer=%s, key=%s)", bseq, last, e.peer, bkey)
			return nil
		}
		if action == "skip" {
			broadcast_advance_local(bdb, e.peer, e.from, bkey, bseq)
			broadcast_acknowledge_watermark(bdb, e.user, a, e.to, e.from, bkey, e.peer)
			return nil
		}
		// "apply" falls through: the in-order next event, or a fresh stream at
		// seq 1 - see broadcast_inbound_class.
		if action == "buffer" {
			// A replay of an event a stream with no position holds answers
			// its request for a start without one: it starts where the first
			// event it holds put it - see broadcast_inbound_class.
			if !broadcast_received_anchored(bdb, e.peer, e.from, bkey) && broadcast_pending_replayed(bdb, e.peer, e.from, bkey, bseq, e.message) {
				debug("Broadcast stream (peer=%s, entity=%s, key=%s) replayed without a start; starting before its first held event", e.peer, e.from, bkey)
				broadcast_advance_local(bdb, e.peer, e.from, bkey, broadcast_pending_lowest(bdb, e.peer, e.from, bkey)-1)
				broadcast_acknowledge_watermark(bdb, e.user, a, e.to, e.from, bkey, e.peer)
				return nil
			}
			after, start := broadcast_resync_point(bdb, e.peer, e.from, bkey, last, bseq)
			debug("Broadcast gap seq=%d > last+1=%d for (peer=%s, entity=%s, key=%s); buffering + requesting resync", bseq, last+1, e.peer, e.from, bkey)
			broadcast_stall_note(e.user.UID, a.id, e.peer, e.from, bkey, last, bseq)
			stored := broadcast_pending_insert(bdb, e.peer, bkey, bseq,
				e.from, e.to, e.service, e.event, e.message, e.sender_app,
				strings.Join(e.sender_services, ","),
				cbor_encode(e.content))
			// A stream with no position asks where it starts only once it holds
			// an event: one the buffer refused has nothing for the answer to
			// release, and asking for it let a sender fill the resync maps with
			// streams it invents.
			if stored || !start {
				broadcast_request_resync(e.user, a, e.to, e.from, bkey, e.peer, after, start)
			}
			if !stored {
				// Buffer full: NACK with pending-full so the sender keeps the row and
				// retries with backoff. ACKing would lose the event outright - the sender
				// deletes the queue row on ACK and never resends this sequence.
				return fmt.Errorf("pending buffer full for (peer=%s, entity=%s, key=%s): %w", e.peer, e.from, bkey, ErrBroadcastPendingFull)
			}
			// ACK to the sender (return nil) - we have the event
			// stored; the sender's queue can delete the row. The
			// gap fills as resync replies arrive and advance
			// _received, at which point the buffered tail drains.
			return nil
		}
	}

	// Check which engine the app uses, and run it
	handler_error := e.run_handler(a, av, ae)

	if broadcast_check && handler_error == nil {
		broadcast_advance_local(bdb, e.peer, e.from, bkey, bseq)
		// A copy of this event held from when it was past a hole, whose drain
		// failed, stays below the cursor once this one applies: the drain only
		// deletes what it dispatches.
		broadcast_pending_delete(bdb, e.peer, e.from, bkey, bseq)
		// The watermark as the drain left it, which may be far past bseq.
		broadcast_acknowledge_watermark(bdb, e.user, a, e.to, e.from, bkey, e.peer)
		// This apply advanced the watermark but buffered rows remain above the new
		// cursor - request the next batch now, or catch-up on a quiet stream stalls
		// until the next live event trips the gap detector.
		if last := broadcast_received_get(bdb, e.peer, e.from, bkey); last >= bseq {
			if pending, _ := bdb.exists("select 1 from pending where peer=? and source=? and key=? and sequence > ? limit 1", e.peer, e.from, bkey, last); pending {
				broadcast_request_resync(e.user, a, e.to, e.from, bkey, e.peer, last, false)
			}
		}
	}
	return handler_error
}

// run_handler invokes the per-app event handler under the correct
// engine. Factored out so the broadcast wrapper can call it once and
// check the result.
func (e *Event) run_handler(a *App, av *AppVersion, ae AppEvent) (handler_error error) {
	switch av.Architecture.Engine {
	case "": // Internal app
		if ae.internal_function == nil {
			info("Event dropping to event %q in internal app %q for service %q without handler", e.event, a.id, e.service)
			return event_refuse(fail_unsupported, "no handler for event %q", e.event)
		}

		defer func() {
			r := recover()
			if r != nil {
				warn("Event handler error: %v\n\n%s", r, string(rd.Stack()))
				handler_error = fmt.Errorf("handler panic: %v", r)
			}
		}()

		ae.internal_function(e)
		return handler_error

	case "starlark":
		if ae.Function == "" {
			info("Event dropping to event %q in internal app %q for service %q without handler", e.event, a.id, e.service)
			return event_refuse(fail_unsupported, "no handler for event %q", e.event)
		}

		s := av.starlark()
		s.set("event", e)
		s.set("app", a)
		s.set("user", e.user)
		s.set("owner", e.user)

		// Returned, not discarded: the caller treats nil as "the handler ran", acks
		// and advances the watermark, so a dropped error loses the event. Not
		// wrapped, because worker_failure_reason classifies on the message prefix.
		_, handler_error = s.call(ae.Function, sl.Tuple{e})
		if handler_error != nil {
			if e.stream != nil && e.stream.abandoned {
				// The requester went away mid-transfer - a browser navigating off a page
				// abandons every image in flight. Ordinary, so info: warn() mails.
				info("Event handler %s:%s() for %q abandoned by the requester: %v", a.id, ae.Function, e.event, handler_error)
			} else if e.user != nil && user_absent(e.user.UID) {
				// The account was removed while the handler ran, and its storage
				// refused the handler from then on: expected, so info.
				info("Event handler %s:%s() for %q stopped: user %q has no account: %v", a.id, ae.Function, e.event, e.user.UID, handler_error)
			} else {
				warn("Event handler %s:%s() for %q failed: %v", a.id, ae.Function, e.event, handler_error)
			}
		}
		// Returned unchanged in both cases: worker_failure_reason classifies on
		// the message, and the caller acks on nil. Only the log level moved.
		return handler_error

	default:
		info("Event unknown engine %q version %q", av.Architecture.Engine, av.Architecture.Version)
		return event_refuse(fail_unsupported, "unknown engine %q", av.Architecture.Engine)
	}
}

// event_int64 normalises a content field that may decode as int64,
// uint64, or float64 depending on the JSON/CBOR path.
func event_int64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case uint64:
		return int64(x)
	case int:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// Starlark methods
func (e *Event) AttrNames() []string {
	return []string{"content", "dump", "header", "read", "stream", "user", "write"}
}

func (e *Event) Attr(name string) (sl.Value, error) {
	switch name {
	case "content":
		return sl.NewBuiltin("content", e.sl_content), nil
	case "dump":
		return sl.NewBuiltin("dump", e.sl_dump), nil
	case "header":
		return sl.NewBuiltin("header", e.sl_header), nil
	case "read":
		return &EventRead{event: e}, nil
	case "stream":
		// sl.None, not the typed nil: a nil *Stream returned as an sl.Value is a
		// non-nil interface, so Truth() reports true and String() panics. e.stream is
		// nil for any frame that carried no packed segments.
		if e.stream == nil {
			return sl.None, nil
		}
		return e.stream, nil
	case "user":
		// Same shape: (*User).Truth() is unconditionally true and
		// (*User).String() dereferences UID.
		if e.user == nil {
			return sl.None, nil
		}
		return e.user, nil
	case "write":
		return &EventWrite{event: e}, nil
	default:
		return nil, nil
	}
}

// EventRead is callable as e.read() and exposes e.read.file(path).
type EventRead struct {
	event *Event
}

func (er *EventRead) String() string        { return "event.read" }
func (er *EventRead) Type() string          { return "event.read" }
func (er *EventRead) Freeze()               {}
func (er *EventRead) Truth() sl.Bool        { return true }
func (er *EventRead) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable: event.read") }
func (er *EventRead) Name() string          { return "read" }

// Callable: e.read() -> dict | None: Read the next decoded segment from the event's stream
func (er *EventRead) CallInternal(t *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return er.event.stream.sl_read(t, nil, args, kwargs)
}

func (er *EventRead) AttrNames() []string {
	return []string{"file"}
}

func (er *EventRead) Attr(name string) (sl.Value, error) {
	switch name {
	case "file":
		// er.event.stream is nil for any frame with no packed segments, and binding a
		// method value to a nil receiver is legal and silent - without this the app
		// gets a handler panic instead of an error it can read.
		if er.event.stream == nil {
			return nil, fmt.Errorf("e.read.file: this event carries no stream")
		}
		return sl.NewBuiltin("read.file", er.event.stream.sl_read_file), nil
	}
	return nil, nil
}

// EventWrite is callable as e.write(values...) and exposes e.write.{file, asset}.
type EventWrite struct {
	event *Event
}

func (ew *EventWrite) String() string        { return "event.write" }
func (ew *EventWrite) Type() string          { return "event.write" }
func (ew *EventWrite) Freeze()               {}
func (ew *EventWrite) Truth() sl.Bool        { return true }
func (ew *EventWrite) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable: event.write") }
func (ew *EventWrite) Name() string          { return "write" }

// Callable: e.write(values...) -> bool: Write encoded segments to the event's stream
func (ew *EventWrite) CallInternal(t *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return ew.event.stream.sl_write(t, nil, args, kwargs)
}

func (ew *EventWrite) AttrNames() []string {
	return []string{"asset", "cache", "file"}
}

func (ew *EventWrite) Attr(name string) (sl.Value, error) {
	// Each builtin below binds to ew.event.stream, nil for any frame with no
	// packed segments, and none of the three can send on or end the write side
	// of a nil stream.
	switch name {
	case "asset", "cache", "file":
		if ew.event.stream == nil {
			return nil, fmt.Errorf("e.write.%s: this event carries no stream", name)
		}
	}

	switch name {
	case "asset":
		return sl.NewBuiltin("write.asset", ew.event.stream.sl_write_asset), nil
	case "cache":
		return sl.NewBuiltin("write.cache", ew.event.stream.sl_write_cache), nil
	case "file":
		return sl.NewBuiltin("write.file", ew.event.stream.sl_write_file), nil
	}
	return nil, nil
}

func (e *Event) Freeze() {}

func (e *Event) Hash() (uint32, error) {
	return sl.String(fmt.Sprintf("%d", e.id)).Hash()
}

func (e *Event) String() string {
	return fmt.Sprintf("Event %d", e.id)
}

func (e *Event) Truth() sl.Bool {
	return sl.True
}

func (e *Event) Type() string {
	return "Event"
}

// e.content(field, default?) -> any: Get a content field from the event
func (e *Event) sl_content(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <field: string>, [default: any]")
	}

	field, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid field %q", field)
	}

	value, found := e.content[field]
	if found {
		return sl_encode(value), nil
	}

	if len(args) > 1 {
		return args[1], nil
	}

	return sl.None, nil
}

// e.dump() -> dict: Return event details as a dictionary
func (e *Event) sl_dump(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl_encode(map[string]any{"from": e.from, "to": e.to, "service": e.service, "event": e.event, "app": e.sender_app, "services": e.sender_services, "content": e.content}), nil
}

// e.header(name) -> string: Get an event header (from, to, service, event,
// app, services, peer). "local" -> bool: true iff the event originated
// in-process on this host (see the case below). "network" -> string: an
// opaque key for the address class of the connection the event arrived on
// (event_network), "" when not known. "site" -> string: an opaque key for the
// IPv6 /48 enclosing that address, so an app can count a host by the /48 it
// holds as well as by each /64 (event_network), "" for IPv4 or when not known.
// "relayed" -> string: "1" when that connection came through a relay, whose
// address "network" and "site" then name, else "".
func (e *Event) sl_header(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <header: string>")
	}

	header, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid header %q", header)
	}

	switch header {
	case "from":
		return sl_encode(e.from), nil
	case "to":
		return sl_encode(e.to), nil
	case "service":
		return sl_encode(e.service), nil
	case "event":
		return sl_encode(e.event), nil
	case "app":
		return sl_encode(e.sender_app), nil
	case "services":
		return sl_encode(e.sender_services), nil
	case "peer":
		return sl_encode(e.peer), nil
	case "local":
		// True only for an in-process self-loop: a remote peer cannot make e.peer
		// equal our net_id, so handlers may grant a local caller access a remote peer
		// must not have - the publisher's own app-update loopback.
		return sl.Bool(net_id != "" && e.peer == net_id), nil
	case "network":
		return sl.String(e.network), nil
	case "site":
		return sl.String(e.site), nil
	case "relayed":
		if e.relayed {
			return sl.String("1"), nil
		}
		return sl.String(""), nil
	default:
		return sl_error(fn, "invalid header %q", header)
	}
}

// split_services is a small helper to split a comma-separated services
// string into a slice; same logic queue_send_direct uses inline.
func split_services(s string) []string {
	if s == "" {
		return nil
	}
	out := []string{}
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}
