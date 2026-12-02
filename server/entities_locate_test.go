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
	"os"
	"path/filepath"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// entity_locate_limiters are the budgets entity_locate draws on.
func entity_locate_limiters() []*rate_limiter {
	return []*rate_limiter{rate_limit_entity_request, rate_limit_entity_lookup, rate_limit_directory_request, rate_limit_directory_queue, rate_limit_directory_sender, rate_limit_directory_callers, rate_limit_directory_caller, rate_limit_directory_burst}
}

// entity_locate_spent is how much of key's window in limiter has been spent.
func entity_locate_spent(limiter *rate_limiter, key string) int {
	limiter.lock.Lock()
	defer limiter.lock.Unlock()
	if entry := limiter.entries[key]; entry != nil {
		return entry.count
	}
	return 0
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

// entity_locate_queue_run is entity_locate_run for the queue's requests for
// rows sender sends.
func entity_locate_queue_run(asked map[string]int, sender string, name string, n int) int {
	count := 0
	for i := range n {
		id := entity_locate_id(name, i)
		entity_locate_second()
		entity_locate_queue(id, sender)
		count += asked[id]
	}
	return count
}

// entity_locate_queue_all has the queue ask about n fresh entities named after
// name for as many senders as it takes, each asking its share, and answers how
// many were asked about.
func entity_locate_queue_all(asked map[string]int, name string, n int) int {
	share := rate_limit_directory_sender.limit
	count := 0
	for i := 0; i*share < n; i++ {
		count += entity_locate_queue_run(asked, fmt.Sprintf("user %s%d", name, i), fmt.Sprintf("%s%d", name, i), min(share, n-i*share))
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
	if count := entity_locate_queue_all(asked, "queue", server); count != queue {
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
	if count := entity_locate_queue_run(asked, "user after", "queueafter", 1); count != 1 {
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

	count := entity_locate_queue_all(asked, "queue", queue)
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
	callers := []func(id string){
		func(id string) { entity_locate_queue(id, "user q") },
		func(id string) { entity_locate(id, "user a") },
		func(id string) { entity_locate(id, "user b") },
	}

	second()
	count := 0
	for i := range burst + 2 {
		id := entity_locate_id("second", i)
		callers[i%len(callers)](id)
		count += asked[id]
	}
	if count != burst {
		t.Errorf("THE POINT: %d requests in one second were asked %d; want the server's %d a second", burst+2, count, burst)
	}

	second()
	late := entity_locate_id("second", burst)
	callers[burst%len(callers)](late)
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
	entity_locate_queue(queued, "user one")
	entity_locate_age(rate_limit_entity_request, queued, 5)
	entity_locate_second()
	entity_locate_queue(queued, "user one")
	if asked[queued] != 1 {
		t.Errorf("THE POINT: the queue asked %d times about an entity within the minute, want 1", asked[queued])
	}
	entity_locate_age(rate_limit_entity_request, queued, 60)
	entity_locate_second()
	entity_locate_queue(queued, "user one")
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

	// The same function's stream to an app nobody places, from no entity, is
	// the server's lookup too, and the visitors' share spent above does not
	// refuse it.
	app := entity_locate_id("app", 0)
	entity_locate_second()
	if _, err := stream(context.Background(), "", app, "publisher", "version", "", nil, map[string]any{}); err == nil {
		t.Fatal("CONTROL: a stream to an app nobody places opened")
	}
	if asked[app] != 1 {
		t.Error("THE POINT: the server's stream to an app's publisher was charged to the visitors' share")
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "server"); spent != 2 {
		t.Errorf("THE POINT: the server's two lookups spent %d of its share, want 2", spent)
	}
}

// TestLookupsAskWhereAnUnplacedEntityIs: only a call naming an entity as the
// peer to reach asked the network where it was. The ordinary call, naming it
// as the entity with no peer, and mochi.directory.get answered "not found" and
// asked nothing, so they went on failing until the entity's host next
// announced it. Each asks, charged to the user the call is made for, and
// neither asks about an entity a directory row places or one of this
// server's own.
func TestLookupsAskWhereAnUnplacedEntityIs(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))

	unplaced := entity_locate_id("unplaced", 0)
	entity_locate_second()
	if _, err := remote_dial(context.Background(), identity, unplaced, ""); err == nil {
		t.Fatal("CONTROL: an entity nobody places was reached")
	}
	if asked[unplaced] != 1 {
		t.Errorf("THE POINT: a call to an entity nobody places asked %d times where it is, want 1", asked[unplaced])
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "user first"); spent != 1 {
		t.Errorf("THE POINT: the call's request spent %d of the calling user's share, want 1", spent)
	}

	// A stream (mochi.remote.stream) likewise.
	streamed := entity_locate_id("streamed", 0)
	entity_locate_second()
	if _, err := stream(context.Background(), identity, streamed, "service", "event", "", nil, nil); err == nil {
		t.Fatal("CONTROL: a stream to an entity nobody places opened")
	}
	if asked[streamed] != 1 {
		t.Errorf("THE POINT: a stream to an entity nobody places asked %d times where it is, want 1", asked[streamed])
	}

	// The user's own action (principal_interactive).
	thread := &sl.Thread{}
	thread.SetLocal("action", &Action{})
	thread.SetLocal("user", &User{UID: "first", Identity: &Entity{ID: identity}})
	get := func(id string) sl.Value {
		t.Helper()
		entity_locate_second()
		found, err := api_directory_get(thread, sl.NewBuiltin("mochi.directory.get", nil), sl.Tuple{sl.String(id)}, nil)
		if err != nil {
			t.Fatalf("mochi.directory.get: %v", err)
		}
		return found
	}
	looked := entity_locate_id("looked", 0)
	if found := get(looked); found != sl.None {
		t.Fatalf("CONTROL: an entity nobody places was found: %v", found)
	}
	if asked[looked] != 1 {
		t.Errorf("THE POINT: mochi.directory.get of an entity nobody places asked %d times where it is, want 1", asked[looked])
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "user first"); spent != 3 {
		t.Errorf("THE POINT: the lookups spent %d of the calling user's share, want 3", spent)
	}

	placed := entity_locate_id("placed", 0)
	add_directory_location(t, placed, "peer-a", now())
	if found := get(placed); found == sl.None {
		t.Fatal("CONTROL: an entity a directory row places was not found")
	}
	if found := get(identity); found != sl.None {
		t.Fatalf("CONTROL: an entity of this server's with no row was found: %v", found)
	}
	if asked[placed] != 0 || asked[identity] != 0 {
		t.Errorf("THE POINT: asked where an entity is that a row places (%d) or that is this server's own (%d)", asked[placed], asked[identity])
	}
}

// entity_locate_provider registers an app providing the service "provider",
// whose open function "look" answers mochi.directory.get of the id it is
// given, as the only installed app, and answers an app to call it from.
func entity_locate_provider(t *testing.T) *App {
	t.Helper()
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	star := filepath.Join(t.TempDir(), "provider.star")
	if err := os.WriteFile(star, []byte("def function_look(context, id):\n    return mochi.directory.get(id)\n"), 0o600); err != nil {
		t.Fatalf("writing the providing app: %v", err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Services: []string{"provider"}, Functions: map[string]AppFunction{
		"look": {Function: "function_look", Open: true},
	}}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	provider := &App{id: "provider", internal: av}
	av.app = provider
	saved := apps
	apps = map[string]*App{"provider": provider}
	resolution_invalidate()
	t.Cleanup(func() {
		apps = saved
		resolution_invalidate()
		starlark_default_timeout = timeout
		db_purge_prefix("users")
	})
	return create_external_app("caller")
}

// TestDirectoryGetAsksForTheCallersOwnRequestAlone: mochi.directory.get asked
// the network about every id nothing placed, charged to the user the call ran
// for, and apps look up ids a stranger names - an event handler the sender of
// a submit, a public page an id in a visitor's request, a schedule what an
// event stored - so a stranger sending from freshly minted entities kept a
// user's share, or the visitors' one, at nothing, and the user's own calls to
// an entity nobody placed then asked nothing. Only a signed-in user's own
// request asks: an action, or a service call one makes.
func TestDirectoryGetAsksForTheCallersOwnRequestAlone(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	caller := entity_locate_provider(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))
	if err := os.MkdirAll(filepath.Join(data_dir, "users", "first"), 0o755); err != nil {
		t.Fatal(err)
	}
	user := &User{UID: "first", Identity: &Entity{ID: identity}}
	stranger := entity_locate_id("stranger", 0)

	thread := func(locals map[string]any) *sl.Thread {
		thread := &sl.Thread{Name: "test"}
		thread.SetLocal("app", caller)
		for key, value := range locals {
			thread.SetLocal(key, value)
		}
		return thread
	}
	// get looks up a fresh entity on thread, directly or through a service
	// call, and answers how often the network was asked where it is.
	get := func(thread *sl.Thread, name string, service bool) int {
		t.Helper()
		id := entity_locate_id(name, 0)
		entity_locate_second()
		var found sl.Value
		var err error
		if service {
			found, err = api_service_call(thread, sl.NewBuiltin("mochi.service.call", nil), sl.Tuple{sl.String("provider"), sl.String("look"), sl.String(id)}, nil)
		} else {
			found, err = api_directory_get(thread, sl.NewBuiltin("mochi.directory.get", nil), sl.Tuple{sl.String(id)}, nil)
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if found != sl.None {
			t.Fatalf("CONTROL: %s found an entity nobody places: %v", name, found)
		}
		return asked[id]
	}

	action := map[string]any{"action": &Action{definition: &AppAction{}}, "user": user, "owner": user}
	if n := get(thread(action), "action", false); n != 1 {
		t.Errorf("CONTROL: a signed-in user's own action asked %d times where an entity is, want 1", n)
	}
	if n := get(thread(action), "service", true); n != 1 {
		t.Errorf("THE POINT: a service call made from a signed-in user's own action asked %d times where an entity is, want 1", n)
	}

	refused := []struct {
		name   string
		locals map[string]any
	}{
		{"handler", map[string]any{"event": &Event{from: stranger, peer: "peer-stranger"}, "user": user, "owner": user}},
		{"schedule", map[string]any{"event": &ScheduledEventWrapper{source: "schedule", user: user}, "user": user, "owner": user}},
		{"visitor", map[string]any{"action": &Action{}, "owner": user}},
		{"asset", map[string]any{"action": &Action{definition: &AppAction{Asset: true}}, "user": user, "owner": user}},
	}
	for _, c := range refused {
		if n := get(thread(c.locals), c.name, false); n != 0 {
			t.Errorf("THE POINT: mochi.directory.get in a %s asked %d times where an entity is, want none", c.name, n)
		}
		if n := get(thread(c.locals), c.name+"service", true); n != 0 {
			t.Errorf("THE POINT: a service call made from a %s asked %d times where an entity is, want none", c.name, n)
		}
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "user first"); spent != 2 {
		t.Errorf("THE POINT: the user's share spent %d, want the 2 asked for their own action", spent)
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "anonymous"); spent != 0 {
		t.Errorf("THE POINT: the visitors' share spent %d, want none", spent)
	}
}

// TestRemoteCallsAskForTheCallersOwnRequestAlone: mochi.remote.request, its
// stream, streams and ping forms, and mochi.stream asked the network about an
// entity nothing placed, charged to the user the call ran for, from an event
// handler, a schedule or an anonymous request as from the user's own action,
// so a stranger's events naming fresh entities spent the recipient's share as
// mochi.directory.get's did. Only a signed-in user's own request asks; the
// server's own lookups still do (TestRemoteDialChargesTheCallingUser).
func TestRemoteCallsAskForTheCallersOwnRequestAlone(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))
	user := &User{UID: "first", Identity: &Entity{ID: identity}}
	stranger := entity_locate_id("stranger", 0)

	text := func(s string) sl.Value { return sl.String(s) }
	calls := []struct {
		name string
		call func(thread *sl.Thread, id string)
	}{
		{"mochi.remote.request", func(thread *sl.Thread, id string) {
			api_remote_request(thread, sl.NewBuiltin("mochi.remote.request", nil), sl.Tuple{text(id), text("service"), text("event"), sl.None}, nil)
		}},
		{"mochi.remote.stream", func(thread *sl.Thread, id string) {
			api_remote_stream(thread, sl.NewBuiltin("mochi.remote.stream", nil), sl.Tuple{text(id), text("service"), text("event"), sl.None}, nil)
		}},
		{"mochi.remote.streams", func(thread *sl.Thread, id string) {
			ask := sl.NewDict(4)
			ask.SetKey(text("entity"), text(id))
			ask.SetKey(text("service"), text("service"))
			ask.SetKey(text("event"), text("event"))
			ask.SetKey(text("payload"), sl.None)
			api_remote_streams(thread, sl.NewBuiltin("mochi.remote.streams", nil), sl.Tuple{sl.NewList([]sl.Value{ask})}, nil)
		}},
		{"mochi.remote.ping", func(thread *sl.Thread, id string) {
			api_remote_ping(thread, sl.NewBuiltin("mochi.remote.ping", nil), sl.Tuple{text(id)}, nil)
		}},
		{"mochi.remote.ping naming the peer", func(thread *sl.Thread, id string) {
			api_remote_ping(thread, sl.NewBuiltin("mochi.remote.ping", nil), sl.Tuple{text(identity), text(id)}, nil)
		}},
		{"mochi.stream", func(thread *sl.Thread, id string) {
			headers := sl.NewDict(4)
			headers.SetKey(text("from"), text(identity))
			headers.SetKey(text("to"), text(id))
			headers.SetKey(text("service"), text("service"))
			headers.SetKey(text("event"), text("event"))
			api_stream(thread, sl.NewBuiltin("mochi.stream", nil), sl.Tuple{headers, sl.None}, nil)
		}},
	}
	kinds := []struct {
		name   string
		asks   bool
		locals map[string]any
	}{
		{"action", true, map[string]any{"action": &Action{definition: &AppAction{}}, "user": user, "owner": user}},
		{"handler", false, map[string]any{"event": &Event{from: stranger, peer: "peer-stranger"}, "user": user, "owner": user}},
		{"schedule", false, map[string]any{"event": &ScheduledEventWrapper{source: "schedule", user: user}, "user": user, "owner": user}},
		{"visitor", false, map[string]any{"action": &Action{}, "owner": user}},
		{"asset", false, map[string]any{"action": &Action{definition: &AppAction{Asset: true}}, "user": user, "owner": user}},
	}
	for _, kind := range kinds {
		// Each kind on fresh budgets, so none is refused for a share another
		// spent.
		entity_locate_fresh()
		for i, c := range calls {
			thread := &sl.Thread{Name: "test"}
			for key, value := range kind.locals {
				thread.SetLocal(key, value)
			}
			id := entity_locate_id(kind.name, i)
			entity_locate_second()
			c.call(thread, id)
			switch {
			case kind.asks && asked[id] != 1:
				t.Errorf("CONTROL: %s in a signed-in user's own action asked %d times where an entity is, want 1", c.name, asked[id])
			case !kind.asks && asked[id] != 0:
				t.Errorf("THE POINT: %s in a %s asked %d times where an entity is, want none", c.name, kind.name, asked[id])
			}
		}
		spent := entity_locate_spent(rate_limit_directory_caller, "user first") + entity_locate_spent(rate_limit_directory_caller, "anonymous")
		if kind.asks && spent != len(calls) {
			t.Errorf("CONTROL: the user's own action spent %d of the shares, want %d", spent, len(calls))
		}
		if !kind.asks && spent != 0 {
			t.Errorf("THE POINT: calls in a %s spent %d of the user's or the visitors' share, want none", kind.name, spent)
		}
	}
}

// TestDirectoryGetLeavesALearnedEntityUnasked: mochi.directory.get read the
// directory's rows alone, and asked the network for an entity only the user's
// own learned rows place: a private friend, whom no host answers for, so every
// ask was wasted, spent the user's share and told every server the friend's
// id.
func TestDirectoryGetLeavesALearnedEntityUnasked(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))
	user := &User{UID: "first", Identity: &Entity{ID: identity}}
	friend, unknown := entity_locate_id("friend", 0), entity_locate_id("unknown", 0)
	directory_user_learn(user, friend, "12D3KooWFriendPeer")
	if len(directory_user_peers(user, friend)) != 1 {
		t.Fatal("CONTROL: the friend was not learned")
	}

	thread := &sl.Thread{}
	thread.SetLocal("action", &Action{definition: &AppAction{}})
	thread.SetLocal("user", user)
	for _, id := range []string{friend, unknown} {
		entity_locate_second()
		if found, err := api_directory_get(thread, sl.NewBuiltin("mochi.directory.get", nil), sl.Tuple{sl.String(id)}, nil); err != nil || found != sl.None {
			t.Fatalf("CONTROL: mochi.directory.get(%q) = %v, %v", id, found, err)
		}
	}
	if asked[friend] != 0 {
		t.Errorf("THE POINT: the network was asked %d times for an entity the user's learned rows place", asked[friend])
	}
	if asked[unknown] != 1 {
		t.Errorf("CONTROL: the network was asked %d times for an entity nothing places, want 1", asked[unknown])
	}
}

// TestRemoteDialToALearnedPeerAsksNothing: a call naming an entity as the peer
// to reach resolved it from the public directory alone, so a private friend
// only the user's learned rows place was not found, and the network was asked
// for them: an ask no host answers, which spent the user's share and told every
// server the friend's id.
func TestRemoteDialToALearnedPeerAsksNothing(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))
	user := &User{UID: "first", Identity: &Entity{ID: identity}}
	friend, unknown := entity_locate_id("friend", 0), entity_locate_id("unknown", 0)
	directory_user_learn(user, friend, "12D3KooWFriendPeer")
	if len(directory_user_peers(user, friend)) != 1 {
		t.Fatal("CONTROL: the friend was not learned")
	}

	for _, id := range []string{friend, unknown} {
		entity_locate_second()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := remote_dial(ctx, identity, id, id)
		cancel()
		if err == nil {
			t.Fatalf("CONTROL: %q was reached with no peer to reach it at", id)
		}
		if id == friend && err.Error() == "entity not found in directory" {
			t.Error("THE POINT: a peer the user's learned rows place was not found")
		}
	}
	if asked[friend] != 0 {
		t.Errorf("THE POINT: the network was asked %d times for a peer the user's learned rows place", asked[friend])
	}
	if asked[unknown] != 1 {
		t.Errorf("CONTROL: the network was asked %d times for a peer nothing places, want 1", asked[unknown])
	}
}

// TestBridgeAvatarAsksNothing: a chat's event handler seats a member its
// sender chose, whose stand-in's avatar was fetched by a dial that asked the
// network for an unplaced member, charged to the recipient: adding and
// removing minted ids kept the recipient's share spent.
func TestBridgeAvatarAsksNothing(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema()
	asked, _ := entity_locate_test(t)
	users := db_open("db/users.db")
	identity := entity_locate_id("identity", 0)
	users.exec("insert into users (uid, username) values ('first', 'first@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'first', 'person', 'First')", identity, fingerprint(identity))
	user := &User{UID: "first", Identity: &Entity{ID: identity}}

	member := entity_locate_id("member", 0)
	if data, _ := bridge_avatar(user, member); data != nil {
		t.Fatal("CONTROL: an avatar was fetched of a member nothing places")
	}
	if spent := entity_locate_spent(rate_limit_directory_caller, "user first"); asked[member] != 0 || spent != 0 {
		t.Errorf("THE POINT: a stand-in's avatar asked the network %d times where a member is, spending %d of the user's share", asked[member], spent)
	}
	entity_locate_second()
	if _, err := remote_dial(context.Background(), identity, member, ""); err == nil || asked[member] != 1 {
		t.Errorf("CONTROL: an unmarked dial asked %d times, want 1", asked[member])
	}
}
