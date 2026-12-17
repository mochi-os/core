// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests for the failure path of a Starlark event handler.
//
// A discarded handler error reads as "the handler ran": the caller acks and
// advances the broadcast watermark, and the retry then arrives below it as a
// duplicate. Propagating the error is only half - the dedup record is taken
// before dispatch, so the retry is coalesced away unless the worker's failure
// leaves the record due a retry (message_end).

package main

import (
	sl "go.starlark.net/starlark"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	multiaddr "github.com/multiformats/go-multiaddr"
)

// starlark_event_app writes a one-file Starlark app exporting the handlers
// the tests below need, and returns the App/AppVersion pair to run them.
func starlark_event_app(t *testing.T) (*App, *AppVersion) {
	t.Helper()
	// main() sizes the concurrency semaphore at startup; in a test binary it is
	// nil and every acquire returns "no concurrency slot available", so a test
	// asserting only that an error came back passes without the handler running.
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 4)
	}
	// Likewise the compute timeout, which is read from configuration at
	// startup and is zero here — time.After(0) fires at once, so every call
	// returns "cancelled: timeout" before the handler executes a step.
	original_timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = original_timeout })

	path := filepath.Join(t.TempDir(), "handlers.star")
	source := `
def handler_ok(e):
    return None

def handler_boom(e):
    return 1 // 0
`
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatalf("writing test Starlark app: %v", err)
	}
	av := &AppVersion{Execute: []string{path}}
	av.Architecture.Engine = "starlark"
	// Fail fast if the source itself did not load: starlark() logs and
	// continues on a parse error, which would otherwise show up here as a
	// misleading "function not found".
	if _, found := av.starlark().globals["handler_ok"]; !found {
		t.Fatal("test Starlark app did not load; handler_ok is not defined")
	}
	return &App{id: "test-app"}, av
}

// TestRunHandlerReturnsStarlarkError: a handler that raises must surface as
// an error. This is the defect itself — the error was dropped and the
// caller saw success.
func TestRunHandlerReturnsStarlarkError(t *testing.T) {
	a, av := starlark_event_app(t)
	e := &Event{event: "test/event"}

	err := e.run_handler(a, av, AppEvent{Function: "handler_boom"})
	if err == nil {
		t.Fatal("run_handler returned nil for a handler that raised; the caller will ack and advance the watermark past a sequence that was never applied")
	}
	// Pin the error to the division, not just to non-nil: an uninitialised
	// semaphore or a failed load also produces an error, and either would
	// let this test pass without the handler having run at all.
	if !strings.Contains(err.Error(), "division by zero") {
		t.Errorf("run_handler error = %v, want the handler's own runtime error; the call may not have reached the handler", err)
	}
}

// TestRunHandlerReturnsMissingFunctionError: a handler named in the manifest
// but absent from the app's globals is a permanent failure, and must not be
// reported as a successful apply.
func TestRunHandlerReturnsMissingFunctionError(t *testing.T) {
	a, av := starlark_event_app(t)
	e := &Event{event: "test/event"}

	err := e.run_handler(a, av, AppEvent{Function: "handler_absent"})
	if err == nil {
		t.Fatal("run_handler returned nil for a function that does not exist")
	}
	// The wire classification keys off this message, so pin the pairing
	// rather than just the presence of an error.
	if reason := worker_failure_reason(err); reason != fail_unsupported {
		t.Errorf("worker_failure_reason for a missing handler = %q, want %q — a retryable reason means 50 redeliveries of a failure that can never succeed", reason, fail_unsupported)
	}
}

// TestRunHandlerSucceedsQuietly: the happy path still returns nil, so the
// change does not turn working deliveries into NACKs.
func TestRunHandlerSucceedsQuietly(t *testing.T) {
	a, av := starlark_event_app(t)
	e := &Event{event: "test/event"}

	if err := e.run_handler(a, av, AppEvent{Function: "handler_ok"}); err != nil {
		t.Fatalf("run_handler returned %v for a handler that succeeded; want nil", err)
	}
}

// TestWorkerFailClearsDedupForRetryableReason: the retry a transient failure
// asks for has to be dispatched when it arrives. With the mark left in
// place the receiver acks it without running the handler and the sender
// deletes its queue row — silent loss, the same outcome the fix removed.
func TestWorkerFailClearsDedupForRetryableReason(t *testing.T) {
	dedup_isolate(t)
	const id = "message-retryable"
	if state, _ := message_begin(id, "peer", "", nil); state != message_new {
		t.Fatalf("id %q was already marked seen before the test", id)
	}

	wf := &worker_frame{
		frame:  &Frame{Type: frame_type_message, ID: id},
		reply:  local_reply{message: id},
		marked: true,
	}
	worker_fail(wf, fail_transient)

	if state, _ := message_begin(id, "peer", "", nil); state != message_new {
		t.Errorf("after a transient failure the retry was answered %d, not run; it will be coalesced away as a duplicate and the message lost", state)
	}
}

// TestWorkerFailKeepsDedupForDropReason: the mirror. A reason the sender
// treats as final must leave the mark, so a stray redelivery of a message
// the receiver has deliberately given up on is answered the same.
func TestWorkerFailKeepsDedupForDropReason(t *testing.T) {
	dedup_isolate(t)
	const id = "message-dropped"
	if state, _ := message_begin(id, "peer", "", nil); state != message_new {
		t.Fatalf("id %q was already marked seen before the test", id)
	}

	wf := &worker_frame{
		frame:  &Frame{Type: frame_type_message, ID: id},
		reply:  local_reply{message: id},
		marked: true,
	}
	worker_fail(wf, fail_unsupported)

	if state, reason := message_begin(id, "peer", "", nil); state != message_refused || reason != fail_unsupported {
		t.Errorf("a redelivery after a drop was answered %d %q, want the drop again; it would be applied after the receiver had rejected it", state, reason)
	}
}

// TestFailRetryableMatchesSenderDisposition pins fail_retryable, the one
// table Sender.resolve_fail, queue_reply.fail and the dedup record all read: a
// reason the sender re-queues but the receiver counts as final leaves the mark
// set and loses the retry.
func TestFailRetryableMatchesSenderDisposition(t *testing.T) {
	drops := []string{fail_unsupported, fail_unknown_user}
	for _, reason := range drops {
		if fail_retryable(reason) {
			t.Errorf("fail_retryable(%q) = true, want false — the sender drops this", reason)
		}
	}

	retries := []string{
		fail_transient, fail_handler_panic, fail_unproven,
		fail_buffer_full, fail_unclaimed, "", "reason-from-a-newer-peer",
	}
	for _, reason := range retries {
		if !fail_retryable(reason) {
			t.Errorf("fail_retryable(%q) = false, want true — the sender re-queues this", reason)
		}
	}
}

// Mochi server: e.header("local") unit tests
//
// "local" is true ONLY for an in-process self-loop (e.peer == net_id): it gates
// serving restricted apps to a host's own app-update loopback.
func event_header_local(t *testing.T, peer string) bool {
	t.Helper()
	e := &Event{peer: peer}
	v, err := e.sl_header(nil, sl.NewBuiltin("header", e.sl_header), sl.Tuple{sl.String("local")}, nil)
	if err != nil {
		t.Fatalf("sl_header(\"local\"): %v", err)
	}
	b, ok := v.(sl.Bool)
	if !ok {
		t.Fatalf("sl_header(\"local\") returned %T, want sl.Bool", v)
	}
	return bool(b)
}

func TestEventHeaderLocal(t *testing.T) {
	saved := net_id
	defer func() { net_id = saved }()

	net_id = "12D3KooWSelfPeerIdentityForTest"

	// In-process self-loop: peer == net_id -> local.
	if !event_header_local(t, net_id) {
		t.Errorf("self-loop (peer==net_id): local = false, want true")
	}

	// Remote peer: peer != net_id -> not local.
	if event_header_local(t, "12D3KooWRemotePeerIdentity") {
		t.Errorf("remote peer: local = true, want false")
	}

	// Empty peer (e.g. non-stream event) is not local.
	if event_header_local(t, "") {
		t.Errorf("empty peer: local = true, want false")
	}

	// Guard: when net_id is unset, nothing is local — even an empty peer must
	// not match an empty net_id.
	net_id = ""
	if event_header_local(t, "") {
		t.Errorf("empty net_id with empty peer: local = true, want false")
	}
}

// TestRouteTakesTheDispatchersResolution is #163: every dispatcher resolves a
// frame's target with target_resolve, and Event.route then looked it up a
// second time with a copy of its own. A caller that resolved the target hands
// route the entity and its owner, and route does not look again.
func TestRouteTakesTheDispatchersResolution(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	ran := make(chan *Event, 1)
	test_service(t, "resolvedapp", "arrive", func(e *Event) { ran <- e })
	// Resolved by the dispatcher; users.db holds the account but not the
	// target entity.
	user := &User{UID: "resolved-user"}
	test_account(user.UID)
	target := test_entity_id('q')
	e := &Event{id: event_id(), to: target, user: user, service: "resolvedapp", event: "arrive"}
	if err := e.route(); err != nil {
		t.Fatalf("THE POINT: route looked up a target its caller had resolved: %v", err)
	}
	select {
	case got := <-ran:
		if got.user != user || got.to != target {
			t.Errorf("the handler ran for user %v, target %q; want the dispatcher's", got.user, got.to)
		}
	default:
		t.Error("the handler did not run")
	}
	// Control: unresolved, the same target is refused for good.
	unresolved := &Event{id: event_id(), to: target, service: "resolvedapp", event: "arrive"}
	if reason := worker_failure_reason(unresolved.route()); reason != fail_unknown_user {
		t.Errorf("control: an unresolvable target was answered %q, want %q", reason, fail_unknown_user)
	}
}

// target_app registers a published app declaring services and events.
func target_app(id string, services []string, events ...string) *App {
	av := &AppVersion{Version: "1.0", Services: services, Events: map[string]AppEvent{}}
	for _, event := range events {
		av.Events[event] = AppEvent{Function: "event_handler"}
	}
	a := &App{id: id, versions: map[string]*AppVersion{"1.0": av}, latest: av}
	av.app = a
	apps_lock.Lock()
	apps[id] = a
	apps_lock.Unlock()
	resolution_invalidate()
	return a
}

// An app's entity is also where other services' requests about the app are
// sent: a publisher request for an app that declares an `information` event
// of its own, as Forums, Wikis, CRM, People, Projects and Recommendations do,
// went to the app instead of the publisher. The service named decides; the
// app the entity names takes an event only for a service it provides, or one
// no app here provides.
func TestEventTargetFollowsTheServiceNamed(t *testing.T) {
	create_test_routing_env(t)
	forums := target_app("1ForumsAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXX", []string{"forums"}, "information", "post/create")
	publisher := target_app("1PublisherAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXX", []string{"publisher"}, "information", "version", "get")

	if a := event_target(nil, forums.id, "publisher", "information"); a != publisher {
		t.Errorf("THE POINT: a publisher request addressed to the forums app went to %v, want the publisher", a)
	}
	if a, reason := event_admit(nil, forums.id, "publisher", "information", "sender"); a != publisher || reason != "" {
		t.Errorf("THE POINT: the publisher request was admitted for %v (%q), want the publisher", a, reason)
	}
	if a := event_target(nil, forums.id, "forums", "information"); a != forums {
		t.Errorf("THE POINT: the forums app's own service addressed to it went to %v", a)
	}

	// Its own service reaches it even where another app is bound to the
	// service; an entity that is no app goes to the binding.
	other := target_app("1OtherForumsAppEntityIdentifierXXXXXXXXXXXXXXXXXXX", []string{"forums"}, "information")
	apps_service_set("forums", other.id)
	if a := event_target(nil, forums.id, "forums", "information"); a != forums {
		t.Errorf("the forums app's own service, bound elsewhere, went to %v", a)
	}
	if a := event_target(nil, "1SomeForumEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXX", "forums", "information"); a != other {
		t.Errorf("a forum's event went to %v, want the bound app", a)
	}

	// No app provides the service named: the app the entity names takes it.
	if a := event_target(nil, forums.id, "unprovided", "information"); a != forums {
		t.Errorf("an event for a service nobody provides went to %v, want the app addressed", a)
	}
	// An event the addressed app does not handle goes by the service.
	if a := event_target(nil, forums.id, "publisher", "version"); a != publisher {
		t.Errorf("a version request went to %v, want the publisher", a)
	}
}

// A core service is core's, whatever an app's entity declares.
func TestEventTargetKeepsCoreServicesWithCore(t *testing.T) {
	create_test_routing_env(t)
	test_service(t, "coreservice", "information", func(*Event) {})
	app := target_app("1ShadowAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXXX", []string{"coreservice"}, "information")

	if a := event_target(nil, app.id, "coreservice", "information"); a == nil || a.id != "coreservice" {
		t.Errorf("THE POINT: a core service's event addressed to an app went to %v", a)
	}
}

// event_network_test_secret gives event_network a key for the test, and
// restores the server's own at cleanup.
func event_network_test_secret(t *testing.T) {
	t.Helper()
	event_network_secret_lock.Lock()
	saved := event_network_secret
	event_network_secret = []byte("test secret")
	event_network_secret_lock.Unlock()
	t.Cleanup(func() {
		event_network_secret_lock.Lock()
		event_network_secret = saved
		event_network_secret_lock.Unlock()
	})
}

// event_header reads one of an event's headers as a handler would.
func event_header(t *testing.T, e *Event, name string) string {
	t.Helper()
	value, err := e.sl_header(nil, sl.NewBuiltin("header", nil), sl.Tuple{sl.String(name)}, nil)
	if err != nil {
		t.Fatalf("e.header(%q): %v", name, err)
	}
	text, _ := sl.AsString(value)
	return text
}

// The address class an event handler reads names a connection's IPv4
// address or IPv6 /64, keyed so it reveals neither, and a relayed
// connection's relay; one the class cannot be read for is "".
func TestEventNetworkClassesAddresses(t *testing.T) {
	event_network_test_secret(t)
	relay, _ := test_host(t)
	class := func(address string) (string, bool) {
		t.Helper()
		network, _, relayed := event_network(multiaddr.StringCast(address))
		return network, relayed
	}
	same, relayed := class("/ip6/2001:db8:1:2::1/tcp/1443")
	if same == "" || relayed {
		t.Fatalf("CONTROL: a direct IPv6 connection was classed %q, relayed %v", same, relayed)
	}
	if other, _ := class("/ip6/2001:db8:1:2:ffff::9/udp/443/quic-v1"); other != same {
		t.Error("THE POINT: two addresses of one /64 were classed apart")
	}
	if other, _ := class("/ip6/2001:db8:1:3::1/tcp/1443"); other == same {
		t.Error("THE POINT: two /64s were classed alike")
	}
	first, _ := class("/ip4/192.0.2.1/tcp/1443")
	if second, _ := class("/ip4/192.0.2.2/tcp/1443"); second == first || first == "" {
		t.Error("THE POINT: two IPv4 addresses were classed alike")
	}
	if strings.Contains(first, "192.0.2") || len(first) != 32 {
		t.Errorf("the class %q is not an opaque key", first)
	}
	through, relayed := class("/ip4/198.51.100.7/tcp/1443/p2p/" + relay + "/p2p-circuit")
	direct, _ := class("/ip4/198.51.100.7/tcp/9999")
	if !relayed || through != direct {
		t.Errorf("a relayed connection was classed %q relayed %v, want the relay's own class %q and relayed", through, relayed, direct)
	}
	if none, _ := class("/dns4/example.com/tcp/1443"); none != "" {
		t.Errorf("an address with no IP was classed %q", none)
	}
}

// The site an event handler reads names the IPv6 /48 an address lies in, so
// the /64s of one /48 share it while each keeps its own network; it is keyed
// apart from every network, a relayed connection's is its relay's, and IPv4
// and an address with no IP have none.
func TestEventSiteClassesSlash48(t *testing.T) {
	event_network_test_secret(t)
	relay, _ := test_host(t)
	class := func(address string) (string, string, bool) {
		t.Helper()
		return event_network(multiaddr.StringCast(address))
	}
	network, site, _ := class("/ip6/2001:db8:1:2::1/tcp/1443")
	if network == "" || site == "" {
		t.Fatalf("CONTROL: a direct IPv6 connection was classed network %q site %q", network, site)
	}
	if len(site) != 32 || strings.Contains(site, "2001") {
		t.Errorf("the site %q is not an opaque key", site)
	}
	other, shared, _ := class("/ip6/2001:db8:1:ffff::9/udp/443/quic-v1")
	if shared != site {
		t.Error("THE POINT: two /64s of one /48 were given different sites")
	}
	if other == network {
		t.Error("CONTROL: two /64s of one /48 were given one network")
	}
	if _, apart, _ := class("/ip6/2001:db8:2:2::1/tcp/1443"); apart == site {
		t.Error("THE POINT: two /48s were given one site")
	}
	// The /64 2001:db8:1:: and the /48 2001:db8:1:: hold the same bits; the
	// length each carries keeps their keys apart.
	if zero, _, _ := class("/ip6/2001:db8:1::1/tcp/1443"); zero == site {
		t.Error("THE POINT: a /48's site equals the network of its first /64")
	}
	if _, four, _ := class("/ip4/192.0.2.1/tcp/1443"); four != "" {
		t.Errorf("THE POINT: an IPv4 address was given site %q", four)
	}
	if _, mapped, _ := class("/ip6/::ffff:192.0.2.1/tcp/1443"); mapped != "" {
		t.Errorf("an IPv4-mapped address was given site %q", mapped)
	}
	_, through, relayed := class("/ip6/2001:db8:7:1::7/tcp/1443/p2p/" + relay + "/p2p-circuit")
	_, direct, _ := class("/ip6/2001:db8:7:2::9/tcp/9999")
	if !relayed || through == "" || through != direct {
		t.Errorf("THE POINT: a relayed connection was given site %q relayed %v, want its relay's /48 %q and relayed", through, relayed, direct)
	}
	if _, none, _ := class("/dns6/example.com/tcp/1443"); none != "" {
		t.Errorf("an address with no IP was given site %q", none)
	}
}

// Both receive paths give a handler the classes of the connection its event
// came on: a message frame through its stream's Receiver, a stream open
// through the stream's remote address.
func TestEventNetworkReachesTheHandler(t *testing.T) {
	setup_replication_test(t)
	reset_workers(t)
	defer reset_workers(t)
	event_network_test_secret(t)
	heard := make(chan *Event, 2)
	test_service(t, "networktest", "arrive", func(e *Event) { heard <- e })
	const address = "/ip6/2001:db8:9:1::9/tcp/1443"
	want, site, _ := event_network(multiaddr.StringCast(address))
	if want == "" || site == "" {
		t.Fatalf("CONTROL: the address was classed network %q site %q", want, site)
	}

	r := &Receiver{peer: "12D3KooWNetwork", replies: make(chan *Frame, 4), claimed: map[string]bool{}, network: want, site: site, relayed: true}
	r.dispatch_message(&Frame{Type: frame_type_message, ID: uid(), Service: "networktest", Event: "arrive"})
	select {
	case e := <-heard:
		if event_header(t, e, "network") != want || event_header(t, e, "relayed") != "1" {
			t.Errorf("THE POINT: a message's handler read network %q relayed %q, want %q and 1", event_header(t, e, "network"), event_header(t, e, "relayed"), want)
		}
		if event_header(t, e, "site") != site {
			t.Errorf("THE POINT: a message's handler read site %q, want %q", event_header(t, e, "site"), site)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the message was not delivered")
	}

	opened, answering := yamux_pair(t)
	st := stream_rw(answering, answering)
	st.remote = address
	go stream_dispatch(st, &Frame{Type: frame_type_open, ID: uid(), Service: "networktest", Event: "arrive"}, nil, "", "12D3KooWNetwork")
	s := stream_rw(opened, opened)
	t.Cleanup(s.close)
	if err := s.write(map[string]any{}); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	select {
	case e := <-heard:
		if event_header(t, e, "network") != want || event_header(t, e, "relayed") != "" {
			t.Errorf("THE POINT: a stream's handler read network %q relayed %q, want %q and \"\"", event_header(t, e, "network"), event_header(t, e, "relayed"), want)
		}
		if event_header(t, e, "site") != site {
			t.Errorf("THE POINT: a stream's handler read site %q, want %q", event_header(t, e, "site"), site)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream's event was not delivered")
	}
	for _, name := range []string{"network", "site"} {
		if header := event_header(t, &Event{}, name); header != "" {
			t.Errorf("an event from no connection read %s %q", name, header)
		}
	}
}
