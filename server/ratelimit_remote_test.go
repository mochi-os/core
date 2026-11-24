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
	for _, limiter := range []*rate_limiter{rate_limit_remote_caller, rate_limit_remote_entity, rate_limit_remote} {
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

	share := rate_limit_remote_caller.limit / 2
	var refused error
	calls := 0
	for caller := 0; refused == nil && calls <= rate_limit_remote_entity.limit; caller++ {
		thread := remote_limit_visitor("market", "192.0.2."+strconv.Itoa(caller))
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
	if message := refused.Error(); !strings.Contains(message, "per target") || strings.Contains(message, "caller") {
		t.Errorf("refusal is %v, want the per-target breaker's", refused)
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
