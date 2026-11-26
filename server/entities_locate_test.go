// Mochi server: asking the network where an entity is, within its limits.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"testing"
)

// entity_locate_limiters are the budgets entity_locate draws on.
func entity_locate_limiters() []*rate_limiter {
	return []*rate_limiter{rate_limit_entity_request, rate_limit_entity_lookup, rate_limit_directory_request, rate_limit_directory_queue, rate_limit_directory_callers, rate_limit_directory_caller, rate_limit_directory_burst}
}

// entity_locate_second starts a fresh second of the server's requests, as if
// each request a test makes after it came in a second of its own.
func entity_locate_second() {
	rate_limit_directory_burst.reset("server")
}

// entity_locate_fresh empties every budget entity_locate draws on.
func entity_locate_fresh() {
	for _, limiter := range entity_locate_limiters() {
		limiter.lock.Lock()
		clear(limiter.entries)
		limiter.lock.Unlock()
	}
}

// entity_locate_test stands in for the request, counting the requests made
// for each entity, each reported as gone out while *sent holds, with every
// budget fresh.
func entity_locate_test(t *testing.T) (map[string]int, *bool) {
	t.Helper()
	asked := map[string]int{}
	sent := true
	saved := entity_request
	entity_request = func(id string) bool {
		asked[id]++
		return sent
	}
	entity_locate_fresh()
	t.Cleanup(func() {
		entity_request = saved
		entity_locate_fresh()
	})
	return asked, &sent
}

// entity_locate_id is the i-th of a run of entity ids for a test.
func entity_locate_id(name string, i int) string {
	return fmt.Sprintf("%s%0*d", name, 50-len(name), i)
}

// entity_locate_run has caller ask about n fresh entities named after it, each
// in a second of its own, and answers how many were asked about.
func entity_locate_run(asked map[string]int, caller string, name string, n int) int {
	count := 0
	for i := range n {
		id := entity_locate_id(name, i)
		entity_locate_second()
		entity_locate(id, caller)
		count += asked[id]
	}
	return count
}

// TestEntityLocateKeepsEachCallerToItsShare: every caller drew on the one
// budget the queue drew on too, so one user, or an app passing fresh entity
// ids as the peer to reach, took all of it at the start of every minute and
// first-contact lookups failed for everyone. Each caller has a share of its
// own.
func TestEntityLocateKeepsEachCallerToItsShare(t *testing.T) {
	asked, _ := entity_locate_test(t)
	share := rate_limit_directory_caller.limit
	server := rate_limit_directory_request.limit

	if count := entity_locate_run(asked, "user a", "a", server); count != share {
		t.Errorf("THE POINT: one caller asking about %d entities was asked about %d; want its share of %d", server, count, share)
	}
	if count := entity_locate_run(asked, "user b", "b", share); count != share {
		t.Errorf("THE POINT: once one caller had spent what it could, another was asked about %d of %d entities", count, share)
	}
}

// TestEntityLocateKeepsTheQueueAndCallersApart: the queue's retries for rows
// nobody places and the callers' lookups drew on one budget, so either could
// spend all of it. The queue has a budget of its own, and the callers one in
// all, and each leaves the other some of the server's.
func TestEntityLocateKeepsTheQueueAndCallersApart(t *testing.T) {
	asked, _ := entity_locate_test(t)
	server := rate_limit_directory_request.limit

	queue := rate_limit_directory_queue.limit
	if count := entity_locate_run(asked, "queue", "queue", server); count != queue {
		t.Errorf("THE POINT: the queue asking about %d entities was asked about %d; want its own budget of %d", server, count, queue)
	}
	if count := entity_locate_run(asked, "user a", "a", 1); count != 1 {
		t.Error("THE POINT: the queue's requests left a caller none")
	}

	entity_locate_fresh()
	share := rate_limit_directory_caller.limit
	callers := rate_limit_directory_callers.limit
	count := 0
	for i := 0; i*share < server; i++ {
		count += entity_locate_run(asked, fmt.Sprintf("user %d", i), fmt.Sprintf("caller%d", i), share)
	}
	if count != callers {
		t.Errorf("THE POINT: callers asking about %d entities were asked about %d; want the callers' budget of %d", server, count, callers)
	}
	if count := entity_locate_run(asked, "queue", "queueafter", 1); count != 1 {
		t.Error("THE POINT: the callers' requests left the queue none")
	}
}

// TestEntityLocateKeepsToTheServerBudget: requests for entities no directory
// row places were limited per entity alone, so a fan-out to a thousand
// subscribers whose rows had aged out flooded the network a thousand times on
// every retry. The server asks within one budget a minute, whoever asks, and
// an entity the budget refuses keeps its turn, asking once there is budget
// again rather than a minute after.
func TestEntityLocateKeepsToTheServerBudget(t *testing.T) {
	asked, _ := entity_locate_test(t)
	limit := rate_limit_directory_request.limit
	queue := rate_limit_directory_queue.limit
	share := rate_limit_directory_caller.limit

	count := entity_locate_run(asked, "queue", "queue", queue)
	for i := 0; queue+i*share < limit; i++ {
		count += entity_locate_run(asked, fmt.Sprintf("user %d", i), fmt.Sprintf("caller%d", i), share)
	}
	if count != limit {
		t.Fatalf("CONTROL: %d of the first %d requests were asked", count, limit)
	}
	late := entity_locate_id("late", 0)
	entity_locate_second()
	entity_locate(late, "user late")
	if asked[late] != 0 {
		t.Errorf("THE POINT: asked about entity %d in a minute; want the server's budget of %d", limit+1, limit)
	}

	// The next minute's budgets: the entity refused asks at once, and once.
	for _, limiter := range entity_locate_limiters()[1:] {
		limiter.lock.Lock()
		clear(limiter.entries)
		limiter.lock.Unlock()
	}
	entity_locate(late, "user late")
	if asked[late] != 1 {
		t.Errorf("THE POINT: refused by the budget, the entity was not asked about when there was budget again: %d requests", asked[late])
	}
	entity_locate(late, "user late")
	if asked[late] != 1 {
		t.Errorf("the entity was asked about %d times in a minute, want 1", asked[late])
	}
}

// TestEntityLocateKeepsToTheSecond: within its budget a minute the server
// could send every request in one second - one pass of the queue over a
// fan-out - past the 20 a second neighbours meter its application plane at,
// and they dropped the excess with its own announcements. It sends at most
// rate_limit_directory_burst's a second, whoever asks, and an entity the second
// refuses keeps its turn, asking in the next.
func TestEntityLocateKeepsToTheSecond(t *testing.T) {
	asked, _ := entity_locate_test(t)
	burst := rate_limit_directory_burst.limit
	// One second that lasts out the test, so its own seconds ending do not
	// refill it.
	second := func() {
		rate_limit_directory_burst.lock.Lock()
		rate_limit_directory_burst.entries["server"] = &rate_limit_entry{reset: now() + 60}
		rate_limit_directory_burst.lock.Unlock()
	}
	callers := []string{"queue", "user a", "user b"}

	second()
	count := 0
	for i := range burst + 2 {
		id := entity_locate_id("second", i)
		entity_locate(id, callers[i%len(callers)])
		count += asked[id]
	}
	if count != burst {
		t.Errorf("THE POINT: %d requests in one second were asked %d; want the server's %d a second", burst+2, count, burst)
	}

	second()
	late := entity_locate_id("second", burst)
	entity_locate(late, callers[burst%len(callers)])
	if asked[late] != 1 {
		t.Errorf("THE POINT: refused by the second, the entity was not asked about in the next: %d requests", asked[late])
	}
}

// TestEntityLocateGivesBackARequestThatDidNotGo: a request that found too few
// peers to flood it to - as at startup - went nowhere, but spent the entity's
// minute and its share of every budget, so the entity was not asked about
// again for a minute and the budgets emptied on requests never made.
func TestEntityLocateGivesBackARequestThatDidNotGo(t *testing.T) {
	asked, sent := entity_locate_test(t)
	share := rate_limit_directory_caller.limit
	id := entity_locate_id("unsent", 0)

	*sent = false
	for range share + 1 {
		entity_locate(id, "user a")
	}
	if asked[id] != share+1 {
		t.Errorf("THE POINT: a request that did not go out kept the entity's turn: asked %d times, want %d", asked[id], share+1)
	}
	*sent = true
	if count := entity_locate_run(asked, "user a", "after", share); count != share {
		t.Errorf("THE POINT: requests that did not go out spent the caller's share: %d of %d asked after them", count, share)
	}

	// The request itself: with no mesh to flood to, nothing goes out, and
	// nothing is spent.
	entity_request = saved_entity_request
	entity_locate_fresh()
	entity_locate(id, "user a")
	for _, limiter := range entity_locate_limiters() {
		limiter.lock.Lock()
		spent := 0
		for _, entry := range limiter.entries {
			spent += entry.count
		}
		limiter.lock.Unlock()
		if spent != 0 {
			t.Errorf("THE POINT: a request with no peers to flood it to spent %d of a budget of %d", spent, limiter.limit)
		}
	}
}

// saved_entity_request is the request entity_request makes, before any test
// stands in for it.
var saved_entity_request = entity_request

// TestEntityPeerAsksWithinTheLimits: entity_peer, which an app's call to an
// entity reaches, asked the network on every call for an entity no directory
// row places, with neither the entity's limit nor the server's budget.
func TestEntityPeerAsksWithinTheLimits(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	id := test_entity_id('l')
	asked, _ := entity_locate_test(t)

	if peer := entity_peer(id, "server"); peer != "" {
		t.Fatalf("CONTROL: an entity nobody places was found at %q", peer)
	}
	if asked[id] != 1 {
		t.Fatalf("CONTROL: entity_peer asked %d times where the entity is, want 1", asked[id])
	}
	entity_peer(id, "server")
	if asked[id] != 1 {
		t.Errorf("THE POINT: entity_peer asked again within five seconds: %d requests", asked[id])
	}

	rate_limit_entity_lookup.reset(id)
	for rate_limit_directory_request.allow("server") {
	}
	entity_peer(id, "server")
	if asked[id] != 1 {
		t.Errorf("THE POINT: entity_peer asked past the server's budget: %d requests", asked[id])
	}
}

// entity_locate_age moves key's window in limiter seconds into the past.
func entity_locate_age(limiter *rate_limiter, key string, seconds int64) {
	limiter.lock.Lock()
	defer limiter.lock.Unlock()
	if entry := limiter.entries[key]; entry != nil {
		entry.reset -= seconds
	}
}

// TestEntityLookupAsksAgainAfterAFewSeconds: a caller's lookup of an entity
// was held to the queue's once a minute, so an answer a neighbour's meter
// dropped (the host flooding withdrawals) left "not found" standing for a
// minute however often the person tried. A caller asks again five seconds
// on; the queue still once a minute.
func TestEntityLookupAsksAgainAfterAFewSeconds(t *testing.T) {
	asked, _ := entity_locate_test(t)
	looked := entity_locate_id("looked", 0)
	entity_locate(looked, "user one")
	entity_locate_second()
	entity_locate(looked, "user one")
	if asked[looked] != 1 {
		t.Fatalf("CONTROL: a caller asked %d times about one entity within five seconds, want 1", asked[looked])
	}
	entity_locate_age(rate_limit_entity_lookup, looked, 5)
	entity_locate_second()
	entity_locate(looked, "user one")
	if asked[looked] != 2 {
		t.Errorf("THE POINT: a caller asked %d times about an entity five seconds on, want 2", asked[looked])
	}

	queued := entity_locate_id("queued", 0)
	entity_locate(queued, "queue")
	entity_locate_age(rate_limit_entity_request, queued, 5)
	entity_locate_second()
	entity_locate(queued, "queue")
	if asked[queued] != 1 {
		t.Errorf("THE POINT: the queue asked %d times about an entity within the minute, want 1", asked[queued])
	}
	entity_locate_age(rate_limit_entity_request, queued, 60)
	entity_locate_second()
	entity_locate(queued, "queue")
	if asked[queued] != 2 {
		t.Errorf("CONTROL: the queue asked %d times about an entity a minute on, want 2", asked[queued])
	}
}

// TestRemoteDialChargesTheCallingUser: a call naming an entity as the peer to
// reach asks the network where it is, charged to the user the call is made
// for, a visitor not signed in to the anonymous share, and a lookup of an
// app's publisher to the server's own, so none of them spends another's.
func TestRemoteDialChargesTheCallingUser(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := func(user string) string {
		id := entity_locate_id("identity"+user, 0)
		users.exec("insert into users (uid, username) values (?, ?)", user, user+"@example.com")
		users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', ?)", id, fingerprint(id), user, user)
		return id
	}
	first, second := identity("first"), identity("second")
	share := rate_limit_directory_caller.limit
	// dial has from call for each of n fresh entities, answering how many the
	// network was asked about.
	dial := func(from string, name string, n int) int {
		count := 0
		for i := range n {
			id := entity_locate_id(name, i)
			entity_locate_second()
			if _, err := remote_dial(context.Background(), from, "", id); err == nil {
				t.Fatalf("CONTROL: an entity nobody places was reached")
			}
			count += asked[id]
		}
		return count
	}

	if count := dial(first, "first", share); count != share {
		t.Fatalf("CONTROL: %d of a user's first %d calls asked where the entity is, want all", count, share)
	}
	if count := dial(first, "firstlate", 1); count != 0 {
		t.Error("THE POINT: a user's calls asked past the user's share")
	}
	if count := dial(second, "second", 1); count != 1 {
		t.Error("THE POINT: one user's calls spent another user's share")
	}
	if count := dial("", "anonymous", share); count != share {
		t.Errorf("THE POINT: calls for no one were charged to a user's share: %d of %d asked", count, share)
	}

	publisher := entity_locate_id("publisher", 0)
	entity_locate_second()
	if _, err := app_publisher_open("app", publisher, "version", map[string]any{}); err == nil {
		t.Fatal("CONTROL: a publisher nobody places was reached")
	}
	if asked[publisher] != 1 {
		t.Error("THE POINT: the server's lookup of a publisher was charged to the calls made for no one")
	}
}
