// Mochi server: outbound mochi.remote.* rate limiting.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// remote_limit_thread builds a Starlark thread carrying an app, which is what
// remote_rate_limit charges against.
func remote_limit_thread(app string) *sl.Thread {
	t := &sl.Thread{}
	t.SetLocal("app", &App{id: app})
	return t
}

// remote_limit_visitor is a thread serving an anonymous request from address,
// as a public action's is.
func remote_limit_visitor(app, address string) *sl.Thread {
	t := remote_limit_thread(app)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/market/-/photo/1photo/thumbnail", nil)
	c.Request.RemoteAddr = address + ":40000"
	t.SetLocal("action", &Action{web: c})
	return t
}

// remote_limit_user is a thread serving a request signed in as uid, from the
// address every such thread shares.
func remote_limit_user(app, uid string) *sl.Thread {
	t := remote_limit_visitor(app, "198.51.100.1")
	t.SetLocal("user", &User{UID: uid})
	return t
}

// remote_limit_reset clears every bucket so each test starts from a full budget;
// the limiters are package-level and would otherwise leak state between tests.
func remote_limit_reset() {
	for _, limiter := range []*rate_limiter{rate_limit_remote_caller, rate_limit_remote_entity, rate_limit_remote, rate_limit_remote_stranger, rate_limit_remote_strangers} {
		limiter.lock.Lock()
		limiter.entries = make(map[string]*rate_limit_entry)
		limiter.lock.Unlock()
	}
}

// TestRemoteRateLimitPerTarget is the point of the change: a public action that
// proxies a remote entity's assets can be driven by an anonymous caller, so the
// caller's budget for that target has to run out.
func TestRemoteRateLimitPerTarget(t *testing.T) {
	remote_limit_reset()
	thread := remote_limit_thread("people")

	limit := rate_limit_remote_caller.limit
	for i := 0; i < limit; i++ {
		if reason := remote_rate_limit(thread, "1victim"); reason != nil {
			t.Fatalf("call %d of %d refused (%v); the limit must clear real use - a profile view is five fetches", i+1, limit, reason)
		}
	}

	reason := remote_rate_limit(thread, "1victim")
	if reason == nil {
		t.Fatalf("call %d was allowed; the per-target budget is not enforced", limit+1)
	}
	if !strings.Contains(reason.Error(), "per target and caller") {
		t.Errorf("refusal is %v, want the per-caller message - otherwise another limit tripped first and this test proves nothing about the caller's", reason)
	}
}

// TestRemoteRateLimitIsolatesCallers is #60: market's public routes are each a
// call to the one Comptroller, and keyed on app and target alone, one anonymous
// client driving a photo route emptied the budget every user of the server
// shared, so checkout and every other market action answered 429 for all of
// them. Each caller now has its own share: an address, or a signed-in user
// whatever address they come from.
func TestRemoteRateLimitIsolatesCallers(t *testing.T) {
	remote_limit_reset()
	flooding := remote_limit_visitor("market", "203.0.113.9")
	for i := 0; i < rate_limit_remote_caller.limit+10; i++ {
		remote_rate_limit(flooding, "1comptroller")
	}
	if reason := remote_rate_limit(flooding, "1comptroller"); reason == nil {
		t.Fatal("CONTROL: the flooding address is not limited, so this test cannot show isolation")
	}

	// Signed in from the flooding address: keyed on the user, not on where the
	// request came from.
	neighbour := remote_limit_visitor("market", "203.0.113.9")
	neighbour.SetLocal("user", &User{UID: "u-seller"})
	for _, other := range []struct {
		name   string
		thread *sl.Thread
	}{
		{"another address", remote_limit_visitor("market", "203.0.113.10")},
		{"a signed-in user", remote_limit_user("market", "u-buyer")},
		{"a user signed in at the flooding address", neighbour},
	} {
		if reason := remote_rate_limit(other.thread, "1comptroller"); reason != nil {
			t.Errorf("THE POINT: %s was refused (%v) after one address spent its share", other.name, reason)
		}
	}

	// Users are kept apart from each other as addresses are.
	remote_limit_reset()
	spender := remote_limit_user("market", "u-spender")
	for i := 0; i < rate_limit_remote_caller.limit; i++ {
		remote_rate_limit(spender, "1comptroller")
	}
	if reason := remote_rate_limit(spender, "1comptroller"); reason == nil {
		t.Fatal("CONTROL: the spending user is not limited")
	}
	if reason := remote_rate_limit(remote_limit_user("market", "u-other"), "1comptroller"); reason != nil {
		t.Errorf("THE POINT: another user at the same address was refused (%v)", reason)
	}
}

// TestRemoteRateLimitCircuitBreaker keeps the app and target figure as the
// circuit breaker against a flood spread across many callers: each stays under
// its own share, and the target's budget still runs out before the app's.
func TestRemoteRateLimitCircuitBreaker(t *testing.T) {
	remote_limit_reset()
	if rate_limit_remote_entity.limit <= rate_limit_remote_caller.limit {
		t.Fatalf("the breaker (%d) is no higher than one caller's share (%d), so one caller still empties it", rate_limit_remote_entity.limit, rate_limit_remote_caller.limit)
	}
	if rate_limit_remote_entity.limit >= rate_limit_remote.limit {
		t.Fatalf("the breaker (%d) is not below the app's total (%d), so it can never trip", rate_limit_remote_entity.limit, rate_limit_remote.limit)
	}
	// Two pools, visitors and senders, each holding more than a stranger's
	// share, so one address or sender cannot refuse every other of its kind,
	// and together within half the breaker and half the app's total, so
	// strangers of both kinds cannot refuse signed-in users.
	pools := 2
	if rate_limit_remote_stranger.limit <= remote_stranger_share || pools*rate_limit_remote_stranger.limit > rate_limit_remote_entity.limit/2 {
		t.Fatalf("each strangers' pool (%d) must hold more than a stranger's share (%d), and the %d pools together at most half the breaker (%d)", rate_limit_remote_stranger.limit, remote_stranger_share, pools, rate_limit_remote_entity.limit)
	}
	if rate_limit_remote_strangers.limit <= remote_stranger_share || pools*rate_limit_remote_strangers.limit > rate_limit_remote.limit/2 {
		t.Fatalf("each strangers' total (%d) must hold more than a stranger's share (%d), and the %d together at most half the app's total (%d)", rate_limit_remote_strangers.limit, remote_stranger_share, pools, rate_limit_remote.limit)
	}
	if remote_stranger_share >= rate_limit_remote_caller.limit {
		t.Fatalf("a stranger's share (%d) is no smaller than a signed-in caller's (%d)", remote_stranger_share, rate_limit_remote_caller.limit)
	}

	// Signed in, as strangers draw on a pool of their own inside the breaker.
	share := rate_limit_remote_caller.limit / 2
	var refused error
	calls := 0
	for caller := 0; refused == nil && calls <= rate_limit_remote_entity.limit; caller++ {
		thread := remote_limit_user("market", "u-"+strconv.Itoa(caller))
		for i := 0; i < share && refused == nil; i++ {
			refused = remote_rate_limit(thread, "1comptroller")
			calls++
		}
	}
	if refused == nil {
		t.Fatalf("THE POINT: %d calls to one target from callers each under their share were all allowed", calls)
	}
	if calls != rate_limit_remote_entity.limit+1 {
		t.Errorf("the breaker tripped at call %d, want %d", calls, rate_limit_remote_entity.limit+1)
	}
	if message := refused.Error(); !strings.Contains(message, "per target") || strings.Contains(message, "caller") || strings.Contains(message, "strangers") {
		t.Errorf("refusal is %v, want the per-target breaker's", refused)
	}
}

// TestRemoteRateLimitStrangersLeaveUsersTheBreaker is #149: keyed on the
// address alone, four addresses - four IPv4 hosts, or one IPv6 /62, whose four
// /64s are four keys - spent the whole of the breaker for app and target, and
// every signed-in user of market was refused the Comptroller, checkout with
// them, for the rest of the minute. Strangers draw on pools of their own
// inside the breaker, and users keep the rest of it. Both kinds count: giving
// visitors and event senders a pool each at the old size let two addresses
// and two anonymous peers fill the breaker again, so the two pools together
// are held within half of it.
func TestRemoteRateLimitStrangersLeaveUsersTheBreaker(t *testing.T) {
	remote_limit_reset()
	for _, address := range []string{"[2001:db8:0:0::1]", "[2001:db8:0:1::1]", "[2001:db8:0:2::1]", "[2001:db8:0:3::1]"} {
		visitor := remote_limit_visitor("market", address)
		for i := 0; i < rate_limit_remote_caller.limit; i++ {
			remote_rate_limit(visitor, "1comptroller")
		}
	}
	refused := remote_rate_limit(remote_limit_visitor("market", "192.0.2.1"), "1comptroller")
	if refused == nil || !strings.Contains(refused.Error(), "per target from visitors") {
		t.Errorf("a fifth address was answered %v, want the visitors' pool's refusal", refused)
	}

	// Event senders, named and anonymous, each spending all it may.
	for _, sender := range [][2]string{{"1sender-a", ""}, {"1sender-b", ""}, {"", "12D3KooWa"}, {"", "12D3KooWb"}} {
		handler := remote_limit_handler("market", sender[0], sender[1])
		for i := 0; i < rate_limit_remote_caller.limit; i++ {
			remote_rate_limit(handler, "1comptroller")
		}
	}
	refused = remote_rate_limit(remote_limit_handler("market", "", "12D3KooWc"), "1comptroller")
	if refused == nil || !strings.Contains(refused.Error(), "per target from senders") {
		t.Errorf("a fifth sender was answered %v, want the senders' pool's refusal", refused)
	}

	// Users keep at least half the breaker, whatever the pools are set to.
	room := rate_limit_remote_entity.limit / 2
	for i := 0; i < room; i++ {
		if reason := remote_rate_limit(remote_limit_user("market", "u-"+strconv.Itoa(i/100)), "1comptroller"); reason != nil {
			t.Fatalf("THE POINT: signed-in call %d of the %d strangers cannot take was refused (%v)", i+1, room, reason)
		}
	}
}

// TestRemoteRateLimitStrangersLeaveUsersTheTotal: a public route that names
// its target let one address spend its share on each of five targets and fill
// the app's total, which every user of the app draws on for every target.
func TestRemoteRateLimitStrangersLeaveUsersTheTotal(t *testing.T) {
	remote_limit_reset()
	// An address and a sender, each spending all it may on target after target.
	for _, stranger := range []*sl.Thread{remote_limit_visitor("people", "203.0.113.9"), remote_limit_handler("people", "", "12D3KooWa")} {
		for target := 0; target <= rate_limit_remote.limit/remote_stranger_share; target++ {
			for i := 0; i < rate_limit_remote_caller.limit; i++ {
				remote_rate_limit(stranger, "1person"+strconv.Itoa(target))
			}
		}
	}

	// Users keep at least half the app's total, whatever the pools are set to.
	room := rate_limit_remote.limit / 2
	for i := 0; i < room; i++ {
		if reason := remote_rate_limit(remote_limit_user("people", "u-"+strconv.Itoa(i/100)), "1other"+strconv.Itoa(i/500)); reason != nil {
			t.Fatalf("THE POINT: signed-in call %d of the %d strangers cannot take was refused (%v)", i+1, room, reason)
		}
	}
}

// TestRemoteRateLimitRefusalChargesNothing is #149 too: a caller's share was
// charged before the breaker was asked, so a user retrying while it was open
// spent the share on calls never made, and was refused after it closed. A call
// one budget refuses is given back to those charged before it.
func TestRemoteRateLimitRefusalChargesNothing(t *testing.T) {
	remote_limit_reset()
	for i := 0; i < rate_limit_remote_entity.limit; i++ {
		remote_rate_limit(remote_limit_user("market", "u-"+strconv.Itoa(i/500)), "1comptroller")
	}
	for name, retrying := range map[string]*sl.Thread{
		"a user":    remote_limit_user("market", "u-retrying"),
		"a visitor": remote_limit_visitor("market", "203.0.113.9"),
	} {
		for i := 0; i < rate_limit_remote_stranger.limit+10; i++ {
			if reason := remote_rate_limit(retrying, "1comptroller"); reason == nil {
				t.Fatalf("CONTROL: %s's call %d was allowed while the breaker was open", name, i+1)
			}
		}
	}

	// The breaker's window ends.
	rate_limit_remote_entity.reset("market/" + remote_target("1comptroller"))
	for name, retrying := range map[string]*sl.Thread{
		"a user":    remote_limit_user("market", "u-retrying"),
		"a visitor": remote_limit_visitor("market", "203.0.113.9"),
	} {
		if reason := remote_rate_limit(retrying, "1comptroller"); reason != nil {
			t.Errorf("THE POINT: %s was refused (%v) once the breaker closed, for calls it refused", name, reason)
		}
	}
}

// TestRemoteRateLimitChargesTheEventsSender is #150: an event handler runs as
// its recipient, so the calls a stranger's events provoked were charged to the
// recipient's own share and refused the recipient's own calls.
func TestRemoteRateLimitChargesTheEventsSender(t *testing.T) {
	remote_limit_reset()
	handler := remote_limit_thread("forums")
	handler.SetLocal("user", &User{UID: "u-owner"})
	handler.SetLocal("event", &Event{from: "1stranger"})
	for i := 0; i < rate_limit_remote_caller.limit+10; i++ {
		remote_rate_limit(handler, "1forum")
	}
	if reason := remote_rate_limit(handler, "1forum"); reason == nil {
		t.Fatal("CONTROL: the sender's events are not limited, so this test cannot show who paid")
	}
	if reason := remote_rate_limit(remote_limit_user("forums", "u-owner"), "1forum"); reason != nil {
		t.Errorf("THE POINT: the recipient's own call was refused (%v) after a stranger's events spent a share", reason)
	}
}

// TestRemoteRateLimitKeysTheEntity is #150 too: the target was keyed as the
// call spelled it, so an entity's id and its fingerprint were two budgets, and
// a route taking its target from the request doubled what one caller could
// spend on one entity. A server named by URL is likewise one target however
// the URL is written.
func TestRemoteRateLimitKeysTheEntity(t *testing.T) {
	entity := test_entity_id('c')
	for name, spellings := range map[string][2]string{
		"an entity and its fingerprint": {entity, fingerprint(entity)},
		"a server and its URL":          {"example.com", "https://Example.com:443/somewhere"},
	} {
		t.Run(name, func(t *testing.T) {
			remote_limit_reset()
			thread := remote_limit_user("market", "u-buyer")
			for i := 0; i < rate_limit_remote_caller.limit; i++ {
				if reason := remote_rate_limit(thread, spellings[0]); reason != nil {
					t.Fatalf("CONTROL: call %d to %q was refused (%v)", i+1, spellings[0], reason)
				}
			}
			if reason := remote_rate_limit(thread, spellings[1]); reason == nil {
				t.Errorf("THE POINT: %q was allowed after %q spent the share; they are one target", spellings[1], spellings[0])
			}
			if reason := remote_rate_limit(thread, test_entity_id('d')); reason != nil {
				t.Errorf("CONTROL: another entity was refused (%v)", reason)
			}
		})
	}
}

// TestRemoteRateLimitReportsTheEnforcedNumber catches the message drifting from
// the behaviour. The limit was raised from 120 to 600 during development while
// the message still said 120, so the refusal named a budget that was not the one
// being enforced - anyone debugging it would have been chasing the wrong number.
func TestRemoteRateLimitReportsTheEnforcedNumber(t *testing.T) {
	for _, c := range []struct {
		name    string
		limiter *rate_limiter
		refuse  func(*sl.Thread) error
	}{
		{"per caller", rate_limit_remote_caller, func(th *sl.Thread) error {
			for i := 0; i < rate_limit_remote_caller.limit+1; i++ {
				if reason := remote_rate_limit(th, "1victim"); reason != nil {
					return reason
				}
			}
			return nil
		}},
		{"per target", rate_limit_remote_entity, func(th *sl.Thread) error {
			// Spread over callers, each well inside its own share.
			for i := 0; i < rate_limit_remote_entity.limit+1; i++ {
				caller := remote_limit_user("people", "u-"+strconv.Itoa(i/100))
				if reason := remote_rate_limit(caller, "1victim"); reason != nil {
					return reason
				}
			}
			return nil
		}},
		{"strangers per target", rate_limit_remote_stranger, func(th *sl.Thread) error {
			// Spread over addresses, each well inside its own share.
			for i := 0; i < rate_limit_remote_stranger.limit+1; i++ {
				visitor := remote_limit_visitor("people", "192.0.2."+strconv.Itoa(i/100))
				if reason := remote_rate_limit(visitor, "1victim"); reason != nil {
					return reason
				}
			}
			return nil
		}},
		{"strangers per app", rate_limit_remote_strangers, func(th *sl.Thread) error {
			// Spread over targets, each inside a stranger's share.
			visitor := remote_limit_visitor("people", "192.0.2.1")
			for i := 0; i < rate_limit_remote_strangers.limit+1; i++ {
				if reason := remote_rate_limit(visitor, "1entity"+strconv.Itoa(i/(remote_stranger_share/2))); reason != nil {
					return reason
				}
			}
			return nil
		}},
		{"aggregate", rate_limit_remote, func(th *sl.Thread) error {
			for i := 0; i < rate_limit_remote.limit+1; i++ {
				if reason := remote_rate_limit(th, "1entity"+strconv.Itoa(i)); reason != nil {
					return reason
				}
			}
			return nil
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			remote_limit_reset()
			reason := c.refuse(remote_limit_thread("people"))
			if reason == nil {
				t.Fatalf("no refusal, so there is no message to check")
			}
			want := strconv.Itoa(c.limiter.limit)
			if !strings.Contains(reason.Error(), want) {
				t.Errorf("refusal is %v but the enforced limit is %s; the message must name the limit actually applied", reason, want)
			}
		})
	}
}

// TestRemoteRateLimitReportsTheStrangersShare: a stranger is held to half a
// caller's share of a target, and its refusal names that half, not the
// signed-in caller's figure the limiter carries.
func TestRemoteRateLimitReportsTheStrangersShare(t *testing.T) {
	remote_limit_reset()
	visitor := remote_limit_visitor("people", "192.0.2.1")
	for i := 0; i < remote_stranger_share; i++ {
		if reason := remote_rate_limit(visitor, "1victim"); reason != nil {
			t.Fatalf("CONTROL: a stranger's call %d of its %d was refused (%v)", i+1, remote_stranger_share, reason)
		}
	}
	reason := remote_rate_limit(visitor, "1victim")
	if reason == nil {
		t.Fatalf("THE POINT: a stranger's call %d was allowed; its share is %d", remote_stranger_share+1, remote_stranger_share)
	}
	if want := strconv.Itoa(remote_stranger_share) + " remote calls per minute per target and caller"; !strings.Contains(reason.Error(), want) {
		t.Errorf("refusal is %v, want it to name %q", reason, want)
	}
}

// TestRemoteRateLimitIsolatesTargets is the reason the key is not the app alone.
// Keying on the app would give shared fate: a flood against one entity would
// exhaust the budget every other user of that app draws on, converting a
// bandwidth nuisance into a denial of service against ourselves.
func TestRemoteRateLimitIsolatesTargets(t *testing.T) {
	remote_limit_reset()
	thread := remote_limit_thread("people")

	for i := 0; i < rate_limit_remote_entity.limit+10; i++ {
		remote_rate_limit(thread, "1flooded")
	}
	if reason := remote_rate_limit(thread, "1flooded"); reason == nil {
		t.Fatalf("the flooded target is not limited, so this test cannot show isolation")
	}

	if reason := remote_rate_limit(thread, "1bystander"); reason != nil {
		t.Errorf("an unrelated target was refused (%v); one entity's traffic must not starve another's", reason)
	}
}

// TestRemoteRateLimitIsolatesApps keeps one app's flood off another's budget.
func TestRemoteRateLimitIsolatesApps(t *testing.T) {
	remote_limit_reset()
	flooding := remote_limit_thread("people")

	for i := 0; i < rate_limit_remote_entity.limit+10; i++ {
		remote_rate_limit(flooding, "1victim")
	}
	if reason := remote_rate_limit(flooding, "1victim"); reason == nil {
		t.Fatalf("the flooding app is not limited, so this test cannot show isolation")
	}

	if reason := remote_rate_limit(remote_limit_thread("feeds"), "1victim"); reason != nil {
		t.Errorf("a different app was refused (%v); budgets are per app", reason)
	}
}

// TestRemoteRateLimitAggregate covers the fan-out the per-target limit cannot:
// an attacker who spreads the load across every entity the directory knows stays
// under each target's budget forever, so the total needs its own ceiling.
func TestRemoteRateLimitAggregate(t *testing.T) {
	remote_limit_reset()
	thread := remote_limit_thread("people")

	var refused error
	// Each target is distinct, so the per-target budget is never reached and only
	// the aggregate can stop this.
	for i := 0; i < rate_limit_remote.limit+1; i++ {
		if reason := remote_rate_limit(thread, "1entity"+strconv.Itoa(i)); reason != nil {
			refused = reason
			break
		}
	}
	if refused == nil {
		t.Fatalf("%d calls across distinct targets were all allowed; the aggregate ceiling is not enforced", rate_limit_remote.limit+1)
	}
	if strings.Contains(refused.Error(), "per target") {
		t.Errorf("refusal is %v, want the aggregate message - each target was distinct so per-target should not have fired", refused)
	}
}

// TestRemoteRateLimitInternalCallsUncharged keeps core's own use of these
// helpers working: with no app in the thread there is no budget to charge and no
// untrusted caller to bound.
func TestRemoteRateLimitInternalCallsUncharged(t *testing.T) {
	remote_limit_reset()
	bare := &sl.Thread{}

	for i := 0; i < rate_limit_remote.limit+rate_limit_remote_entity.limit+10; i++ {
		if reason := remote_rate_limit(bare, "1victim"); reason != nil {
			t.Fatalf("an appless thread was refused at call %d (%v)", i+1, reason)
		}
	}
}

// TestRemoteRateLimitClearsRealUse pins the headroom claim rather than leaving it
// in a comment. A profile view is five fetches (information, avatar, banner,
// favicon, style); the budget must absorb a viewer reloading repeatedly.
func TestRemoteRateLimitClearsRealUse(t *testing.T) {
	remote_limit_reset()
	thread := remote_limit_thread("people")

	const fetches_per_view = 5
	const views = 20
	for i := 0; i < views; i++ {
		for j := 0; j < fetches_per_view; j++ {
			if reason := remote_rate_limit(thread, "1person"); reason != nil {
				t.Fatalf("refused during view %d of %d (%v); %d views of one profile is ordinary use, not abuse",
					i+1, views, reason, views)
			}
		}
	}
}

// TestRemoteRateLimitClearsUpdateSweep pins the constraint that sizes the
// per-target ceiling: a cold-cache update sweep costs one call per catalogue
// app against one publisher, and a refusal aborts the whole action rather than
// skipping one app.
func TestRemoteRateLimitClearsUpdateSweep(t *testing.T) {
	// Well above today's catalogue, so growth does not quietly walk into the
	// ceiling. If this fails, the limit was lowered - raise it or batch the
	// sweep into one request per publisher instead.
	const catalogue = 400

	remote_limit_reset()
	thread := remote_limit_thread("apps")
	for i := 0; i < catalogue; i++ {
		if reason := remote_rate_limit(thread, "1publisher"); reason != nil {
			t.Fatalf("the update sweep was refused at app %d of %d (%v); a cold-cache sweep of a %d-app catalogue must complete, and a refusal here aborts the whole action rather than skipping one app",
				i+1, catalogue, reason, catalogue)
		}
	}
}

// remote_limit_handler is a thread running an event handler for a signed-in
// recipient, the event from entity from (none for an anonymous sender) and
// peer peer.
func remote_limit_handler(app, from, peer string) *sl.Thread {
	t := remote_limit_thread(app)
	t.SetLocal("user", &User{UID: "u-recipient"})
	t.SetLocal("event", &Event{from: from, peer: peer})
	return t
}

// TestRemoteRateLimitAnonymousSendersShareNoShare is #175: an anonymous event
// carries no sender entity, so every anonymous sender from every peer was
// charged to one share, and one peer spending it refused every other
// anonymous event's calls to that target. An anonymous sender's share is its
// peer's.
func TestRemoteRateLimitAnonymousSendersShareNoShare(t *testing.T) {
	remote_limit_reset()
	t.Cleanup(remote_limit_reset)
	spender := remote_limit_handler("market", "", "12D3KooWspender")
	for i := 0; i < remote_stranger_share; i++ {
		if reason := remote_rate_limit(spender, "1comptroller"); reason != nil {
			t.Fatalf("CONTROL: call %d of the share refused: %v", i+1, reason)
		}
	}
	if reason := remote_rate_limit(spender, "1comptroller"); reason == nil || !strings.Contains(reason.Error(), "per target and caller") {
		t.Fatalf("CONTROL: the peer's call past its share was answered %v, want its share's refusal", reason)
	}
	if reason := remote_rate_limit(remote_limit_handler("market", "", "12D3KooWother"), "1comptroller"); reason != nil {
		t.Errorf("THE POINT: another peer's anonymous event was refused by the first peer's spent share: %v", reason)
	}
}

// TestRemoteRateLimitLoopbackCarriesTheCaller is #175 too: an event the
// loopback raises for a request on this server is charged as that request's
// caller, so local visitors, who all arrive from this server's own peer, keep
// their own shares.
func TestRemoteRateLimitLoopbackCarriesTheCaller(t *testing.T) {
	remote_limit_reset()
	t.Cleanup(remote_limit_reset)
	handler := func(address string) *sl.Thread {
		t := remote_limit_handler("people", "", "12D3KooWself")
		t.Local("event").(*Event).payer = &remote_payer{key: "address " + address, pool: "visitors"}
		return t
	}
	first := handler("203.0.113.9")
	for i := 0; i < remote_stranger_share; i++ {
		if reason := remote_rate_limit(first, "1person"); reason != nil {
			t.Fatalf("CONTROL: call %d of the share refused: %v", i+1, reason)
		}
	}
	if reason := remote_rate_limit(handler("198.51.100.7"), "1person"); reason != nil {
		t.Errorf("THE POINT: a second local visitor's event was refused by the first visitor's spent share: %v", reason)
	}
	if payer := remote_caller(first); payer.key != "address 203.0.113.9" || payer.pool != "visitors" {
		t.Errorf("THE POINT: the loopback event was charged to %+v, not the visitor whose request it is", payer)
	}
}

// TestLoopbacksCarryTheCaller: every way an app opens a stream to an entity
// on this server - mochi.stream, mochi.stream.peer and mochi.remote.request,
// as well as mochi.remote.stream - raises its event with the caller whose
// request it is, so the handler's remote calls are that caller's and not the
// event sender's, a stranger's pool any remote sender can fill.
func TestLoopbacksCarryTheCaller(t *testing.T) {
	entity := upload_entity(t)
	saved := net_id
	net_id = "12D3KooWself"
	t.Cleanup(func() { net_id = saved })
	payers := make(chan *remote_payer, 1)
	test_service(t, "uploadtest", "payer", func(e *Event) {
		payers <- e.payer
		e.stream.write(map[string]any{"status": "200"})
	})
	caller := func() *sl.Thread {
		thread := remote_limit_visitor("market", "203.0.113.9")
		thread.SetLocal("owner", &User{UID: "u-uploads", Identity: &Entity{ID: entity}})
		thread.SetLocal("user", &User{UID: "u-uploads", Identity: &Entity{ID: entity}})
		return thread
	}
	headers := func() *sl.Dict {
		d := sl.NewDict(4)
		_ = d.SetKey(sl.String("from"), sl.String(entity))
		_ = d.SetKey(sl.String("to"), sl.String(entity))
		_ = d.SetKey(sl.String("service"), sl.String("uploadtest"))
		_ = d.SetKey(sl.String("event"), sl.String("payer"))
		return d
	}
	for name, open := range map[string]func(*sl.Thread) (sl.Value, error){
		"mochi.stream": func(th *sl.Thread) (sl.Value, error) {
			return api_stream(th, sl.NewBuiltin("mochi.stream", api_stream), sl.Tuple{headers(), sl.NewDict(0)}, nil)
		},
		"mochi.stream.peer": func(th *sl.Thread) (sl.Value, error) {
			return api_stream_peer(th, sl.NewBuiltin("mochi.stream.peer", api_stream_peer), sl.Tuple{sl.String(net_id), headers(), sl.NewDict(0)}, nil)
		},
		"mochi.remote.request": func(th *sl.Thread) (sl.Value, error) {
			return api_remote_request(th, sl.NewBuiltin("mochi.remote.request", api_remote_request), sl.Tuple{sl.String(entity), sl.String("uploadtest"), sl.String("payer"), sl.NewDict(0), sl.String(net_id)}, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			remote_limit_reset()
			t.Cleanup(remote_limit_reset)
			thread := caller()
			want := remote_caller(thread)
			value, err := open(thread)
			if err != nil {
				t.Fatalf("CONTROL: %s to an entity on this server failed: %v", name, err)
			}
			if s, ok := value.(*Stream); ok {
				defer s.close()
			}
			select {
			case payer := <-payers:
				if payer == nil || *payer != want {
					t.Errorf("THE POINT: %s raised its event with payer %+v, want the caller %+v", name, payer, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("CONTROL: %s raised no event within 5 s", name)
			}
		})
	}

	// A request no caller is named for - a render no request attributes -
	// carries no payer, so the handler's calls are charged to the sender, in
	// the senders' pool, not to a payer for no one outside every pool.
	t.Run("a request for no one", func(t *testing.T) {
		remote_limit_reset()
		t.Cleanup(remote_limit_reset)
		thread := remote_limit_thread("market")
		thread.SetLocal("owner", &User{UID: "u-uploads", Identity: &Entity{ID: entity}})
		if got := remote_caller(thread); got.key != "" {
			t.Fatalf("CONTROL: the thread names a caller, %+v", got)
		}
		value, err := api_stream_peer(thread, sl.NewBuiltin("mochi.stream.peer", api_stream_peer), sl.Tuple{sl.String(net_id), headers(), sl.NewDict(0)}, nil)
		if err != nil {
			t.Fatalf("CONTROL: mochi.stream.peer failed: %v", err)
		}
		if s, ok := value.(*Stream); ok {
			defer s.close()
		}
		select {
		case payer := <-payers:
			if payer != nil {
				t.Errorf("THE POINT: a request for no one raised its event with payer %+v, want none", payer)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("CONTROL: no event within 5 s")
		}
	})
}

// TestRemoteRateLimitSenderCallsItsOwnEntity: an event handler's calls back to
// the entity that sent the event, a subscriber's pull of a feed or forum among
// them, draw a whole caller's share, while its calls to any other target are
// held to a stranger's.
func TestRemoteRateLimitSenderCallsItsOwnEntity(t *testing.T) {
	remote_limit_reset()
	t.Cleanup(remote_limit_reset)
	forum := test_entity_id('f')
	handler := remote_limit_handler("forums", forum, "")
	pull := 500
	for i := 0; i < pull; i++ {
		if reason := remote_rate_limit(handler, forum); reason != nil {
			t.Fatalf("THE POINT: call %d of a %d-part pull back to the sender was refused (%v)", i+1, pull, reason)
		}
	}
	if reason := remote_rate_limit(handler, fingerprint(forum)); reason != nil {
		t.Errorf("THE POINT: the sender's fingerprint is its own entity too, refused (%v)", reason)
	}
	// The pull still counts in the senders' pools, which bound strangers in
	// total: a whole share fills its target's, which then refuses any other
	// sender's handler, and with another sender's calls to its own entity
	// exhausts the app's.
	remote_limit_reset()
	for i := 0; i < rate_limit_remote_caller.limit; i++ {
		if reason := remote_rate_limit(handler, forum); reason != nil {
			t.Fatalf("CONTROL: call %d of a whole share was refused (%v)", i+1, reason)
		}
	}
	if reason := remote_rate_limit(handler, forum); reason == nil || !strings.Contains(reason.Error(), strconv.Itoa(rate_limit_remote_caller.limit)+" remote calls per minute per target and caller") {
		t.Errorf("CONTROL: a call past the whole share answered %v", reason)
	}
	feed := test_entity_id('d')
	second := remote_limit_handler("forums", feed, "")
	if reason := remote_rate_limit(second, forum); reason == nil || !strings.Contains(reason.Error(), "per target from senders") {
		t.Errorf("THE POINT: own-entity calls do not count in the target's pool; another sender's call to it answered %v", reason)
	}
	for i := 0; i < rate_limit_remote_strangers.limit-rate_limit_remote_caller.limit; i++ {
		if reason := remote_rate_limit(second, feed); reason != nil {
			t.Fatalf("CONTROL: call %d of the rest of the app's pool was refused (%v)", i+1, reason)
		}
	}
	if reason := remote_rate_limit(second, feed); reason == nil || !strings.Contains(reason.Error(), strconv.Itoa(rate_limit_remote_strangers.limit)+" remote calls per minute from senders") {
		t.Errorf("THE POINT: own-entity calls do not count in the app's senders' pool; the call past it answered %v", reason)
	}

	// The share for another target is measured afresh.
	remote_limit_reset()
	other := test_entity_id('o')
	for i := 0; i < remote_stranger_share; i++ {
		if reason := remote_rate_limit(handler, other); reason != nil {
			t.Fatalf("CONTROL: call %d to another target was refused (%v)", i+1, reason)
		}
	}
	if reason := remote_rate_limit(handler, other); reason == nil || !strings.Contains(reason.Error(), strconv.Itoa(remote_stranger_share)+" remote calls per minute per target and caller") {
		t.Errorf("CONTROL: another target is held to a stranger's share; answered %v", reason)
	}
}

// TestRemoteRateLimitVisitorsLeaveSendersTheirPool is #176: event senders
// and anonymous visitors drew on one strangers' pool, so one address spending
// its share on three targets filled the strangers' total for the app, and
// every event handler's remote call in it - subscriptions, fan-out - was
// refused for the rest of the minute. Each kind of stranger has its own.
func TestRemoteRateLimitVisitorsLeaveSendersTheirPool(t *testing.T) {
	remote_limit_reset()
	t.Cleanup(remote_limit_reset)
	for target := 0; target < 3; target++ {
		visitor := remote_limit_visitor("feeds", "203.0.113.9")
		for i := 0; i < rate_limit_remote_caller.limit; i++ {
			remote_rate_limit(visitor, "1target"+strconv.Itoa(target))
		}
	}
	if reason := remote_rate_limit(remote_limit_visitor("feeds", "198.51.100.7"), "1target3"); reason == nil || !strings.Contains(reason.Error(), "from visitors") {
		t.Fatalf("CONTROL: another visitor was answered %v, want the visitors' total's refusal", reason)
	}
	handler := remote_limit_handler("feeds", test_entity_id('f'), "12D3KooWfeed")
	if reason := remote_rate_limit(handler, test_entity_id('f')); reason != nil {
		t.Errorf("THE POINT: a subscribed feed's event handler was refused after one visitor filled the visitors' pool: %v", reason)
	}
}
