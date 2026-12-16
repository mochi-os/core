// Mochi server: Rate limiting unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"

	sl "go.starlark.net/starlark"
)

// reset drops an account's throttle unconditionally, for test cleanup:
// handlers settle through done so in-flight reservations are respected.
func (g *account_gate) reset(uid string) {
	g.lock.Lock()
	defer g.lock.Unlock()
	delete(g.entries, uid)
	for key := range g.entries {
		if strings.HasPrefix(key, uid+"\n") {
			delete(g.entries, key)
		}
	}
}

// Test rate_limiter.allow basic functionality
func TestRateLimiterAllow(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   3,
		window:  60,
	}

	key := "test-client"

	// First 3 requests should be allowed
	for i := 1; i <= 3; i++ {
		if !limiter.allow(key) {
			t.Errorf("Request %d should be allowed", i)
		}
	}

	// 4th request should be denied
	if limiter.allow(key) {
		t.Error("Request 4 should be denied (over limit)")
	}

	// 5th request should also be denied
	if limiter.allow(key) {
		t.Error("Request 5 should be denied (over limit)")
	}
}

// Test rate_limiter.allow with different keys
func TestRateLimiterAllowDifferentKeys(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   2,
		window:  60,
	}

	// Exhaust limit for key1
	limiter.allow("key1")
	limiter.allow("key1")
	if limiter.allow("key1") {
		t.Error("key1 should be rate limited")
	}

	// key2 should still be allowed
	if !limiter.allow("key2") {
		t.Error("key2 should be allowed (independent of key1)")
	}
	if !limiter.allow("key2") {
		t.Error("key2 second request should be allowed")
	}
	if limiter.allow("key2") {
		t.Error("key2 third request should be denied")
	}
}

// Test rate_limiter.reset functionality
func TestRateLimiterReset(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   2,
		window:  60,
	}

	key := "test-client"

	// Use up the limit
	limiter.allow(key)
	limiter.allow(key)
	if limiter.allow(key) {
		t.Error("Should be rate limited before reset")
	}

	// Reset the key
	limiter.reset(key)

	// Should be allowed again
	if !limiter.allow(key) {
		t.Error("Should be allowed after reset")
	}
}

// Test rate_limiter.cleanup functionality
func TestRateLimiterCleanup(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10,
		window:  1, // 1 second window for testing
	}

	// Add some entries
	limiter.allow("key1")
	limiter.allow("key2")
	limiter.allow("key3")

	if len(limiter.entries) != 3 {
		t.Errorf("Should have 3 entries, got %d", len(limiter.entries))
	}

	// Manually set one entry to be expired
	limiter.lock.Lock()
	limiter.entries["key1"].reset = now() - 10 // expired
	limiter.entries["key2"].reset = now() - 5  // expired
	limiter.entries["key3"].reset = now() + 60 // not expired
	limiter.lock.Unlock()

	// Run cleanup
	limiter.cleanup()

	if len(limiter.entries) != 1 {
		t.Errorf("Should have 1 entry after cleanup, got %d", len(limiter.entries))
	}

	if limiter.entries["key3"] == nil {
		t.Error("key3 should still exist after cleanup")
	}
}

// Test rate_limiter.reset on non-existent key (should not panic)
func TestRateLimiterResetNonExistent(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   10,
		window:  60,
	}

	// Should not panic
	limiter.reset("non-existent-key")
}

// Test rate_limiter with limit of 1
func TestRateLimiterSingleRequest(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1,
		window:  60,
	}

	key := "single-test"

	if !limiter.allow(key) {
		t.Error("First request should be allowed")
	}

	if limiter.allow(key) {
		t.Error("Second request should be denied")
	}
}

// Test concurrent access to rate_limiter
func TestRateLimiterConcurrent(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   100,
		window:  60,
	}

	key := "concurrent-test"
	var wg sync.WaitGroup
	allowed := 0
	var mu sync.Mutex

	// Launch 200 goroutines, each making a request
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if limiter.allow(key) {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	// Exactly 100 should be allowed
	if allowed != 100 {
		t.Errorf("Expected 100 allowed requests, got %d", allowed)
	}
}

// Test that window reset works
func TestRateLimiterWindowReset(t *testing.T) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   2,
		window:  1, // 1 second window
	}

	key := "window-test"

	// Use up the limit
	limiter.allow(key)
	limiter.allow(key)
	if limiter.allow(key) {
		t.Error("Should be rate limited")
	}

	// Manually expire the window
	limiter.lock.Lock()
	limiter.entries[key].reset = now() - 1
	limiter.lock.Unlock()

	// Should be allowed again
	if !limiter.allow(key) {
		t.Error("Should be allowed after window expires")
	}
}

// Benchmark rate_limiter.allow
func BenchmarkRateLimiterAllow(b *testing.B) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   1000000, // high limit so we don't get blocked
		window:  60,
	}

	key := "benchmark-key"

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		limiter.allow(key)
	}
}

// Benchmark rate_limiter.allow with many different keys
func BenchmarkRateLimiterAllowManyKeys(b *testing.B) {
	limiter := &rate_limiter{
		entries: make(map[string]*rate_limit_entry),
		limit:   100,
		window:  60,
	}

	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = random_alphanumeric(16)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		limiter.allow(keys[i%len(keys)])
	}
}

// Test rate_limit_url configuration
func TestRateLimitURLConfig(t *testing.T) {
	if rate_limit_url.limit != 100 {
		t.Errorf("rate_limit_url.limit = %d, want 100", rate_limit_url.limit)
	}
	if rate_limit_url.window != 60 {
		t.Errorf("rate_limit_url.window = %d, want 60", rate_limit_url.window)
	}
}

// An app serving many users through one installation declares its outbound
// URL budget in app.json under limits.url. url_budget reads it, bounded by
// url_budget_maximum, and falls back to the default for an app declaring none;
// url_admit holds each app to its own version's figure.
func TestRateLimitURLBudget(t *testing.T) {
	version := func(manifest string) *AppVersion {
		var av AppVersion
		if err := json.Unmarshal([]byte(manifest), &av); err != nil {
			t.Fatalf("app.json %s: %v", manifest, err)
		}
		return &av
	}

	cases := []struct {
		manifest string
		budget   int
	}{
		{`{"limits": {"url": 600}}`, 600},
		{`{}`, rate_limit_url.limit},
		{`{"limits": {}}`, rate_limit_url.limit},
		{`{"limits": {"url": 0}}`, rate_limit_url.limit},
		{`{"limits": {"url": -5}}`, rate_limit_url.limit},
		{`{"limits": {"url": 1000000}}`, url_budget_maximum},
	}
	for _, c := range cases {
		if got := url_budget(version(c.manifest)); got != c.budget {
			t.Errorf("url_budget(%s) = %d, want %d", c.manifest, got, c.budget)
		}
	}
	if got := url_budget(nil); got != rate_limit_url.limit {
		t.Errorf("url_budget(nil) = %d, want the default %d", got, rate_limit_url.limit)
	}

	limiter := &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	for i := 1; i <= 5; i++ {
		if !limiter.admit("raised", 5) {
			t.Fatalf("admit %d of 5 refused", i)
		}
	}
	if limiter.admit("raised", 5) {
		t.Error("admit 6 passed a limit of 5")
	}
	if !limiter.allow("default") || !limiter.allow("default") || limiter.allow("default") {
		t.Error("allow no longer holds a key to the limiter's own limit")
	}

	// Through a thread, as mochi.url.* charges it: the declaring app gets its
	// figure, and the app beside it on the same limiter keeps the default.
	charge := func(id string, av *AppVersion) int {
		app := &App{id: id, internal: av}
		thread := &sl.Thread{}
		thread.SetLocal("app", app)
		defer rate_limit_url.reset(id)
		admitted := 0
		for i := 0; i < url_budget_maximum+10; i++ {
			if url_admit(thread) == nil {
				admitted++
			}
		}
		return admitted
	}
	if got := charge("test-url-budget-raised", version(`{"limits": {"url": 250}}`)); got != 250 {
		t.Errorf("an app declaring 250 was admitted %d requests in a window", got)
	}
	if got := charge("test-url-budget-default", version(`{}`)); got != rate_limit_url.limit {
		t.Errorf("an app declaring nothing was admitted %d requests, want %d", got, rate_limit_url.limit)
	}
	if url_admit(&sl.Thread{}) != nil {
		t.Error("a call with no app context was charged")
	}

	// mochi.rss.fetch's refusal names the budget it was held to, not the
	// limiter's default.
	app := &App{id: "test-url-budget-rss", internal: version(`{"limits": {"url": 3}}`)}
	thread := &sl.Thread{}
	thread.SetLocal("app", app)
	defer rate_limit_url.reset(app.id)
	fetch := sl.NewBuiltin("mochi.rss.fetch", api_rss_fetch)
	for i := 0; i < 3; i++ {
		if url_admit(thread) != nil {
			t.Fatalf("CONTROL: request %d of a budget of 3 was refused", i+1)
		}
	}
	_, err := api_rss_fetch(thread, fetch, sl.Tuple{sl.String("https://example.com/feed")}, nil)
	if err == nil || !strings.Contains(err.Error(), "(3 requests per minute)") {
		t.Errorf("THE POINT: a fetch past a budget of 3 was refused as %v, want it to name 3 requests per minute", err)
	}
}

// Test rate_limit_net_send configuration
func TestRateLimitP2PSendConfig(t *testing.T) {
	if rate_limit_net_send.limit != 1000 {
		t.Errorf("rate_limit_net_send.limit = %d, want 1000", rate_limit_net_send.limit)
	}
	if rate_limit_net_send.window != 1 {
		t.Errorf("rate_limit_net_send.window = %d, want 1", rate_limit_net_send.window)
	}
}

// TestRateLimitCodeConfigured guards the login-code limiter's existence and
// shape. code_send is reachable from /_/auth/code and from
// mochi.user.code.send(), which no HTTP middleware sees, so the limit has to
// live on the shared function — and it is keyed on the account rather than the
// client IP so it cannot be sidestepped by dialling from elsewhere.
func TestRateLimitCodeConfigured(t *testing.T) {
	if rate_limit_code == nil {
		t.Fatal("rate_limit_code must exist; code_send is otherwise unthrottled")
	}
	if rate_limit_code.limit < 1 {
		t.Errorf("limit = %d, want at least 1", rate_limit_code.limit)
	}
	if rate_limit_code.window < 60 {
		t.Errorf("window = %ds, want a window long enough to bound mail volume", rate_limit_code.window)
	}

	// Each send leaves another hour-long code valid, so the limit is also the
	// ceiling on codes outstanding at once.
	key := "code-limit-test@example.com"
	rate_limit_code.reset(key)
	allowed := 0
	for i := 0; i < rate_limit_code.limit+5; i++ {
		if rate_limit_code.allow(key) {
			allowed++
		}
	}
	if allowed != rate_limit_code.limit {
		t.Errorf("allowed %d sends, want exactly the limit of %d", allowed, rate_limit_code.limit)
	}

	// A different account is unaffected by the first one's exhaustion.
	other := "code-limit-other@example.com"
	rate_limit_code.reset(other)
	if !rate_limit_code.allow(other) {
		t.Error("one account exhausting its codes must not block another")
	}
	rate_limit_code.reset(key)
	rate_limit_code.reset(other)
}
