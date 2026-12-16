// Mochi server: WebSub hub queue and bounds tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// create_websub_hub_topic is alice's app publishing a topic here, which it
// says it still publishes, with the document it gives for it.
func create_websub_hub_topic(t *testing.T) (*websub_calls, string) {
	t.Helper()
	alice, a, calls := create_websub_test_env(t)
	topic := "https://example.com/feeds/abc/rss?token=t1"
	if _, err := api_websub_hub(create_test_thread(alice, a), sl.NewBuiltin("mochi.websub.hub", nil), sl.Tuple{sl.String(topic), sl.String("t1")}, nil); err != nil {
		t.Fatal(err)
	}
	calls.answers["websub/topic"] = true
	calls.answers["websub/content"] = map[string]any{"content": "<rss>one</rss>", "type": "application/rss+xml"}
	return calls, topic
}

// websub_subscriber adds a subscriber to a topic as a confirmed subscription
// leaves one.
func websub_subscriber(topic string, callback string, secret string) {
	networks_database().exec("insert into subscribers (topic, callback, host, secret, expires, created) values (?, ?, ?, ?, ?, ?)", topic, callback, websub_host(callback), secret, now()+3600, now())
}

// TestWebsubHubBounds: a topic takes no new subscriber once it holds
// websub_topic_maximum, nor one more at a host holding websub_host_maximum of
// them, whether asked at the hub or checked with the subscriber at once; a
// subscriber renewing is taken however full the topic is.
func TestWebsubHubBounds(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	saved_topic, saved_host := websub_topic_maximum, websub_host_maximum
	websub_topic_maximum, websub_host_maximum = 4, 2
	t.Cleanup(func() { websub_topic_maximum, websub_host_maximum = saved_topic, saved_host })
	reader := create_websub_reader(t)
	db := networks_database()
	ask := func(callback string) int {
		return websub_request("POST", "/websub", url.Values{"hub.mode": {"subscribe"}, "hub.topic": {topic}, "hub.callback": {callback}, "hub.secret": {"s"}}, nil, "").Code
	}
	held := func(callback string) bool {
		found, _ := db.exists("select 1 from subscribers where topic=? and callback=?", topic, callback)
		return found
	}

	first, second, third := reader.server.URL+"/1", reader.server.URL+"/2", reader.server.URL+"/3"
	for _, callback := range []string{first, second} {
		if code := ask(callback); code != http.StatusAccepted {
			t.Fatalf("subscription of %s = %d", callback, code)
		}
		websub_eventually(t, "a subscription with room was not kept", func() bool { return held(callback) })
	}
	if row, _ := db.row("select host from subscribers where callback=?", first); row_string(row, "host") != "127.0.0.1" {
		t.Errorf("THE POINT: the subscriber's host kept is %q", row_string(row, "host"))
	}
	if code := ask(third); code != http.StatusForbidden {
		t.Errorf("THE POINT: a third subscription at a host holding two = %d", code)
	}
	websub_intent(nil, "subscribe", topic, third, "s", 3600, "")
	if held(third) {
		t.Error("THE POINT: a subscription checked past the hub's refusal passed the host's maximum")
	}
	if code := ask(first); code != http.StatusAccepted {
		t.Errorf("THE POINT: renewing a subscription at a full host = %d", code)
	}

	websub_subscriber(topic, "https://one.example/cb", "")
	websub_subscriber(topic, "https://two.example/cb", "")
	other := "http://localhost" + strings.TrimPrefix(reader.server.URL, "http://127.0.0.1") + "/4"
	if code := ask(other); code != http.StatusForbidden {
		t.Errorf("THE POINT: a subscription to a topic holding its maximum = %d", code)
	}
	websub_intent(nil, "subscribe", topic, other, "s", 3600, "")
	if held(other) {
		t.Error("THE POINT: a subscription checked past the hub's refusal passed the topic's maximum")
	}
	before, _ := db.row("select expires from subscribers where callback=?", second)
	db.exec("update subscribers set expires=? where callback=?", now()+60, second)
	websub_intent(nil, "subscribe", topic, second, "renewed", 7200, "")
	after, _ := db.row("select secret, expires from subscribers where callback=?", second)
	if row_string(after, "secret") != "renewed" || row_int(after, "expires") < now()+7000 {
		t.Errorf("THE POINT: a renewal at a full topic was not kept: %v (was %v)", after, before)
	}
	if n := db.integer("select count(*) from subscribers where topic=?", topic); n != 4 {
		t.Errorf("the topic holds %d subscribers, want its maximum of 4", n)
	}
}

// TestWebsubIntentWriteFails: a subscription the subscriber confirms while
// networks.db cannot be written is not kept, and the failed write does not
// end the process: websub_intent runs on a goroutine of its own, where a
// panic is not recovered by any request.
func TestWebsubIntentWriteFails(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	reader := create_websub_reader(t)
	// The handle stays where networks_database finds it, and cannot write.
	networks_database().internal.Close()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("THE POINT: a confirmed subscription whose write failed panicked: %v", r)
		}
	}()
	websub_intent(nil, "subscribe", topic, reader.server.URL+"/1", "s", 3600, "")
	websub_intent(nil, "unsubscribe", topic, reader.server.URL+"/1", "", 0, "")
	if len(reader.checks) != 2 {
		t.Errorf("CONTROL: the subscriber was asked %d times, want 2", len(reader.checks))
	}
}

// TestWebsubIntentIsAStrangers is #31: the callback a subscription request
// names is its asker's choice, so the check with the subscriber is a
// stranger's request, on the budget for the requests strangers cause and the
// share of the address that asked, never on the budget the server's own
// requests to the host draw on.
func TestWebsubIntentIsAStrangers(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	reader := create_websub_reader(t)
	saved_host, saved_provoked, saved_share := rate_limit_host, rate_limit_provoked, network_share
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	network_share = 1
	t.Cleanup(func() { rate_limit_host, rate_limit_provoked, network_share = saved_host, saved_provoked, saved_share })
	address, _ := url.Parse(reader.server.URL)
	if !rate_limit_host.allow(url_host(address.Hostname())) {
		t.Fatal("CONTROL: the server's own budget for the host was spent before the test spent it")
	}
	ask := func(from string, callback string) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/websub", strings.NewReader(url.Values{"hub.mode": {"subscribe"}, "hub.topic": {topic}, "hub.callback": {callback}, "hub.secret": {"s"}}.Encode()))
		c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		c.Request.Host = "example.com"
		c.Request.RemoteAddr = from + ":1234"
		websub_route(c)
		if w.Code != http.StatusAccepted {
			t.Fatalf("CONTROL: the subscription of %s from %s = %d", callback, from, w.Code)
		}
		websub_settle(t)
	}
	held := func(callback string) bool {
		found, _ := networks_database().exists("select 1 from subscribers where topic=? and callback=?", topic, callback)
		return found
	}
	first, second := reader.server.URL+"/1", reader.server.URL+"/2"
	ask("192.0.2.1", first)
	if !held(first) {
		t.Error("THE POINT: a subscription checked with the server's own budget for its host spent was not kept")
	}
	ask("192.0.2.1", second)
	if held(second) {
		t.Error("THE POINT: a subscription past its asker's share was checked")
	}
	ask("192.0.2.2", second)
	if !held(second) {
		t.Error("THE POINT: another address's subscription was not checked once the first's share was spent")
	}
}

// A publish runs on a timer goroutine of its own, which a panic would end
// with the process: a write it cannot make is reported, never a panic, and
// an edition no delivery was queued for is not kept.
func TestWebsubDistributeSurvivesARefusedWrite(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	reader := create_websub_reader(t)
	db := networks_database()
	websub_subscriber(topic, reader.server.URL+"/1", "s1")
	db.exec("create trigger refuse before insert on dispatches begin select raise(fail, 'refused'); end")
	func() {
		defer func() {
			if fault := recover(); fault != nil {
				t.Fatalf("THE POINT: websub_distribute panicked on a write it could not make: %v", fault)
			}
		}()
		websub_distribute(topic)
	}()
	if n := db.integer("select count(*) from editions where topic=?", topic); n != 0 {
		t.Errorf("%d editions kept with no delivery queued for them", n)
	}
	db.exec("drop trigger refuse")
	websub_distribute(topic)
	if n := db.integer("select count(*) from dispatches where topic=?", topic); n != 1 {
		t.Errorf("CONTROL: %d deliveries queued once the write was allowed, want 1", n)
	}
}

// TestWebsubHubQueue: a publish keeps its document once and queues a
// delivery to each subscriber, sending nothing itself; a publish while one
// waits replaces it and lets the old document go; a failed delivery stays
// queued with its attempt counted, to be sent again later, as after a
// restart; one sent is done with and its document let go; a subscriber that
// answers gone is dropped; one the host's budget holds back waits with no
// attempt counted.
func TestWebsubHubQueue(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	saved_retries := websub_retries
	websub_retries = []time.Duration{time.Hour}
	t.Cleanup(func() { websub_retries = saved_retries })
	reader := create_websub_reader(t)
	db := networks_database()
	first, second := reader.server.URL+"/1", reader.server.URL+"/2"
	websub_subscriber(topic, first, "s1")
	websub_subscriber(topic, second, "s2")

	websub_distribute(topic)
	if n := db.integer("select count(*) from editions where topic=?", topic); n != 1 {
		t.Errorf("THE POINT: the document was kept %d times, not once", n)
	}
	if n := db.integer("select count(*) from dispatches where topic=? and edition=(select id from editions)", topic); n != 2 {
		t.Errorf("THE POINT: %d deliveries queued, want one for each subscriber", n)
	}
	time.Sleep(100 * time.Millisecond)
	if reader.received() != 0 {
		t.Error("THE POINT: the publish sent the document itself rather than queue it")
	}
	calls.answers["websub/content"] = map[string]any{"content": "<rss>two</rss>", "type": "application/rss+xml"}
	websub_distribute(topic)
	if n := db.integer("select count(*) from editions"); n != 1 {
		t.Errorf("THE POINT: %d documents kept after a second publish, want the newer alone", n)
	}
	if n := db.integer("select count(*) from dispatches where edition=(select id from editions where content='<rss>two</rss>')"); n != 2 {
		t.Errorf("THE POINT: the waiting deliveries were not given the newer document: %d", n)
	}

	reader.lock.Lock()
	reader.status = http.StatusInternalServerError
	reader.lock.Unlock()
	websub_work()
	if reader.received() != 2 {
		t.Fatalf("%d deliveries tried, want 2", reader.received())
	}
	rows, _ := db.rows("select attempts, next from dispatches")
	if len(rows) != 2 {
		t.Fatalf("THE POINT: %d failed deliveries kept, want 2", len(rows))
	}
	for _, row := range rows {
		if row_int(row, "attempts") != 1 || row_int(row, "next") < now()+3500 {
			t.Errorf("THE POINT: a failed delivery was kept as %v, not with its attempt and the wait", row)
		}
	}

	// As after a restart: the queue is in the database, and the next round
	// once the wait is over sends what failed.
	db.exec("update dispatches set next=?", now())
	reader.lock.Lock()
	reader.status = http.StatusOK
	reader.lock.Unlock()
	websub_work()
	reader.lock.Lock()
	body, headers := reader.bodies[2], reader.headers[2]
	reader.lock.Unlock()
	if reader.received() != 4 || body != "<rss>two</rss>" || (headers.Get("X-Hub-Signature") != websub_signature("s1", body) && headers.Get("X-Hub-Signature") != websub_signature("s2", body)) {
		t.Errorf("THE POINT: the retry sent %d, %q, %v", reader.received(), body, headers)
	}
	if n := db.integer("select count(*) from dispatches"); n != 0 {
		t.Errorf("THE POINT: %d deliveries kept once sent", n)
	}
	if n := db.integer("select count(*) from editions"); n != 0 {
		t.Errorf("THE POINT: the document was kept once every delivery of it was sent")
	}

	// The host's budget spent: the delivery waits for it, its attempts as
	// they were.
	saved_limiter := rate_limit_host
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() { rate_limit_host = saved_limiter })
	websub_distribute(topic)
	websub_work()
	if reader.received() != 5 {
		t.Errorf("%d deliveries made inside the budget, want 1 more", reader.received()-4)
	}
	row, _ := db.row("select attempts, next from dispatches")
	if row == nil || row_int(row, "attempts") != 0 || row_int(row, "next") <= now() {
		t.Errorf("THE POINT: a delivery the budget held back was kept as %v", row)
	}
	rate_limit_host = saved_limiter

	db.exec("delete from dispatches")
	reader.lock.Lock()
	reader.status = http.StatusGone
	reader.lock.Unlock()
	websub_distribute(topic)
	websub_work()
	if n := db.integer("select count(*) from subscribers where topic=?", topic); n != 0 {
		t.Errorf("THE POINT: %d subscribers kept that answered gone", n)
	}
	if n := db.integer("select count(*) from dispatches") + db.integer("select count(*) from editions"); n != 0 {
		t.Errorf("THE POINT: %d rows kept for subscribers gone", n)
	}
}

// TestWebsubHubOneToAHost: the workers send to one host one delivery at a
// time, while another host is sent to beside it.
func TestWebsubHubOneToAHost(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	var lock sync.Mutex
	running, peak := map[string]int{}, map[string]int{}
	together, most := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.Split(r.Host, ":")[0]
		lock.Lock()
		running[host]++
		together++
		peak[host] = max(peak[host], running[host])
		most = max(most, together)
		lock.Unlock()
		time.Sleep(150 * time.Millisecond)
		lock.Lock()
		running[host]--
		together--
		lock.Unlock()
		io.Copy(io.Discard, r.Body)
	}))
	t.Cleanup(server.Close)
	port := strings.TrimPrefix(server.URL, "http://127.0.0.1")
	for _, path := range []string{"/1", "/2", "/3"} {
		websub_subscriber(topic, server.URL+path, "")
	}
	websub_subscriber(topic, "http://localhost"+port+"/4", "")

	websub_distribute(topic)
	websub_work()
	lock.Lock()
	defer lock.Unlock()
	if peak["127.0.0.1"] != 1 {
		t.Errorf("THE POINT: %d deliveries made to one host at once", peak["127.0.0.1"])
	}
	if peak["localhost"] != 1 || most < 2 {
		t.Errorf("THE POINT: another host was not sent to beside the first: %v, %d at once", peak, most)
	}
	if n := networks_database().integer("select count(*) from dispatches"); n != 0 {
		t.Errorf("%d deliveries left", n)
	}
}

// websub_loopback is a server on a loopback address of its own, 127.0.0.n,
// each another host to the hub, answering with handle.
func websub_loopback(t *testing.T, n int, handle http.HandlerFunc) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0."+strconv.Itoa(n)+":0")
	if err != nil {
		t.Skipf("no loopback address 127.0.0.%d: %v", n, err)
	}
	server := httptest.NewUnstartedServer(handle)
	server.Listener.Close()
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return server
}

// TestWebsubHubTopicShare: the deliveries of one topic take no more than
// websub_topic_workers of the workers at once, so another topic's subscriber
// is sent to while the first topic's are slow to answer.
func TestWebsubHubTopicShare(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	other := "https://example.com/feeds/def/rss?token=t1"
	networks_database().exec("insert into topics (topic, user, app, key, created) select ?, user, app, 'other', created from topics where topic=?", other, topic)
	calls.answers["websub/topic"] = true
	var lock sync.Mutex
	running, peak := 0, 0
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	slow := func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		running++
		peak = max(peak, running)
		lock.Unlock()
		<-release
		lock.Lock()
		running--
		lock.Unlock()
	}
	for n := 2; n <= 5; n++ {
		websub_subscriber(topic, websub_loopback(t, n, slow).URL+"/cb", "")
	}
	reached := make(chan struct{}, 1)
	websub_subscriber(other, websub_loopback(t, 6, func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
	}).URL+"/cb", "")

	websub_distribute(topic)
	websub_distribute(other)
	done := make(chan struct{})
	go func() {
		websub_work()
		close(done)
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: another topic's subscriber was not sent to while the first topic's were slow")
	}
	lock.Lock()
	if peak > websub_topic_workers {
		t.Errorf("THE POINT: %d deliveries of one topic made at once, past its %d", peak, websub_topic_workers)
	}
	lock.Unlock()
	close(release)
	<-done
}

// TestWebsubHubTopicLate: a topic published while a round of deliveries is
// under way, with the workers it may have held by another topic's subscribers
// slow to answer, is sent to by the workers that topic leaves, not once the
// round is over.
func TestWebsubHubTopicLate(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	other := "https://example.com/feeds/def/rss?token=t1"
	networks_database().exec("insert into topics (topic, user, app, key, created) select ?, user, app, 'other', created from topics where topic=?", other, topic)
	calls.answers["websub/topic"] = true
	var lock sync.Mutex
	running := 0
	release := make(chan struct{})
	slow := func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		running++
		lock.Unlock()
		<-release
	}
	for n := 2; n <= 5; n++ {
		websub_subscriber(topic, websub_loopback(t, n, slow).URL+"/cb", "")
	}
	reached := make(chan struct{}, 1)
	websub_subscriber(other, websub_loopback(t, 6, func(w http.ResponseWriter, r *http.Request) {
		select {
		case reached <- struct{}{}:
		default:
		}
	}).URL+"/cb", "")
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	websub_distribute(topic)
	done := make(chan struct{})
	go func() {
		websub_work()
		close(done)
	}()
	websub_eventually(t, "the first topic's subscribers were not sent to", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return running == websub_topic_workers
	})
	websub_distribute(other)
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Error("THE POINT: a topic published during a round waited for the round while another topic's subscribers held their workers")
	}
	close(release)
	<-done
}

// TestWebsubHubDeliveryTimeout: a callback that does not answer a delivery
// holds a worker no longer than websub_delivery_timeout, and the delivery is
// kept as one failed, to be tried again.
func TestWebsubHubDeliveryTimeout(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	saved_timeout, saved_retries := websub_delivery_timeout, websub_retries
	websub_delivery_timeout, websub_retries = 200*time.Millisecond, []time.Duration{time.Hour}
	t.Cleanup(func() { websub_delivery_timeout, websub_retries = saved_timeout, saved_retries })
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	websub_subscriber(topic, server.URL+"/cb", "")
	websub_distribute(topic)
	began := time.Now()
	websub_work()
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("THE POINT: a callback that does not answer held the worker %v", took)
	}
	if row, _ := networks_database().row("select attempts from dispatches where topic=?", topic); row == nil || row_int(row, "attempts") != 1 {
		t.Errorf("a delivery given up for time was kept as %v, want its attempt counted", row)
	}
}

// TestWebsubHubFailingKept: a publish gives a delivery already failing the
// newer document but leaves its attempts, its wait and its age, so a callback
// that never answers is not tried afresh on every publish; a delivery being
// made as a publish queues the newer document is left for it, which goes on
// from its outcome rather than waiting out the claim: sent at once with its
// attempts begun again where the callback answered, the failure counted and
// waited as a retry would be where it failed, and still tried where that was
// the last attempt.
func TestWebsubHubFailingKept(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	saved_retries := websub_retries
	websub_retries = []time.Duration{time.Hour, time.Hour}
	t.Cleanup(func() { websub_retries = saved_retries })
	reader := create_websub_reader(t)
	reader.lock.Lock()
	reader.status = http.StatusInternalServerError
	reader.lock.Unlock()
	db := networks_database()
	websub_subscriber(topic, reader.server.URL+"/1", "")
	websub_distribute(topic)
	db.exec("update dispatches set created=created-3600")
	websub_work()
	before, _ := db.row("select attempts, next, created, edition from dispatches")
	if row_int(before, "attempts") != 1 || row_int(before, "next") <= now() {
		t.Fatalf("CONTROL: a failed delivery kept as %v", before)
	}
	calls.answers["websub/content"] = map[string]any{"content": "<rss>two</rss>", "type": "application/rss+xml"}
	websub_distribute(topic)
	after, _ := db.row("select attempts, next, created, edition from dispatches")
	if row_int(after, "attempts") != 1 || row_int(after, "next") != row_int(before, "next") || row_int(after, "created") != row_int(before, "created") {
		t.Errorf("THE POINT: a publish began a failing delivery again: %v, was %v", after, before)
	}
	if row_string(after, "edition") == row_string(before, "edition") {
		t.Error("THE POINT: a failing delivery was not given the newer document")
	}

	// Claimed, and its document replaced and let go by a publish before it
	// is read: nothing is sent, and the newer document is sent at once
	// rather than after the claim, its attempts as they were.
	db.exec("update dispatches set next=?", now())
	d := websub_claim(map[string]bool{}, map[string]int{})
	if d == nil {
		t.Fatal("no delivery to claim")
	}
	calls.answers["websub/content"] = map[string]any{"content": "<rss>three</rss>", "type": "application/rss+xml"}
	websub_distribute(topic)
	sent := reader.received()
	websub_deliver(d)
	row, _ := db.row("select attempts, next, edition from dispatches")
	if reader.received() != sent || row == nil || row_string(row, "edition") == d.edition || row_int(row, "attempts") != 1 || row_int(row, "next") > now() {
		t.Errorf("THE POINT: a delivery whose document a publish let go as it was claimed left %v, %d sent", row, reader.received()-sent)
	}
}

// A websub_publishing is a subscriber whose callback has its topic published
// again while each delivery to it is made, and answers it with status.
type websub_publishing struct {
	lock      sync.Mutex
	status    int
	publishes int
}

// create_websub_publishing subscribes such a callback to a topic, with a
// delivery queued for it.
func create_websub_publishing(t *testing.T, calls *websub_calls, topic string) *websub_publishing {
	t.Helper()
	p := &websub_publishing{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		p.lock.Lock()
		defer p.lock.Unlock()
		p.publishes++
		calls.answers["websub/content"] = map[string]any{"content": "<rss>" + strconv.Itoa(p.publishes) + "</rss>", "type": "application/rss+xml"}
		websub_distribute(topic)
		w.WriteHeader(p.status)
	}))
	t.Cleanup(server.Close)
	websub_subscriber(topic, server.URL+"/cb", "")
	websub_distribute(topic)
	return p
}

// deliver makes the subscriber's delivery due now, with the attempts given or
// as they are kept where that is below zero, claims it and makes it, answered
// with status.
func (p *websub_publishing) deliver(t *testing.T, status int, attempts int64) *websub_dispatch {
	t.Helper()
	p.lock.Lock()
	p.status = status
	before := p.publishes
	p.lock.Unlock()
	if attempts >= 0 {
		networks_database().exec("update dispatches set attempts=?, next=?", attempts, now())
	} else {
		networks_database().exec("update dispatches set next=?", now())
	}
	d := websub_claim(map[string]bool{}, map[string]int{})
	if d == nil {
		t.Fatal("no delivery to claim")
	}
	websub_deliver(d)
	p.lock.Lock()
	made := p.publishes - before
	p.lock.Unlock()
	if made != 1 {
		t.Fatalf("CONTROL: %d deliveries made, want 1", made)
	}
	return d
}

// TestWebsubHubSupersededOutcome: a delivery being made as a publish queues
// the newer document leaves it to the newer one, which goes on from the
// outcome rather than waiting out the claim: sent at once with its attempts
// begun again where the callback answered, the failure counted and waited as
// a retry would be where it failed, given up with the subscriber's last
// attempt, and dropped with a subscriber gone.
func TestWebsubHubSupersededOutcome(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	saved_retries := websub_retries
	websub_retries = []time.Duration{time.Hour, time.Hour}
	t.Cleanup(func() { websub_retries = saved_retries })
	db := networks_database()
	p := create_websub_publishing(t, calls, topic)

	for _, test := range []struct {
		status   int
		attempts int64
		want     int64
		wait     int64
	}{
		{http.StatusOK, 1, 0, 0},
		{http.StatusBadRequest, 1, 0, 0},
		{http.StatusInternalServerError, 1, 2, 3600},
		{http.StatusInternalServerError, 2, -1, 0},
	} {
		d := p.deliver(t, test.status, test.attempts)
		row, _ := db.row("select attempts, next, edition from dispatches")
		if test.want < 0 {
			if row != nil {
				t.Errorf("THE POINT: a delivery on its last attempt answered %d as a publish queued the newer document left %v, want it given up", test.status, row)
			}
			continue
		}
		if row == nil || row_string(row, "edition") == d.edition {
			t.Errorf("THE POINT: a delivery answered %d as a publish queued the newer document left %v", test.status, row)
			continue
		}
		if next := row_int(row, "next"); row_int(row, "attempts") != test.want || next < now()+test.wait-5 || next > now()+test.wait+5 {
			t.Errorf("THE POINT: a delivery on attempt %d answered %d as a publish queued the newer document left it %v, want %d attempts and due in %ds", test.attempts, test.status, row, test.want, test.wait)
		}
	}

	// Gone: the subscriber is dropped, and the newer document with them.
	websub_distribute(topic)
	p.deliver(t, http.StatusGone, 1)
	if n := db.integer("select count(*) from subscribers") + db.integer("select count(*) from dispatches"); n != 0 {
		t.Errorf("THE POINT: %d rows kept for a subscriber that answered gone as a publish queued the newer document", n)
	}
}

// TestWebsubHubSupersededCounted: a callback failing while a publish queues a
// newer document during every try, its first included, has each failure
// counted all the same: it backs off after each and is given up once its
// retries are spent.
func TestWebsubHubSupersededCounted(t *testing.T) {
	calls, topic := create_websub_hub_topic(t)
	saved_retries := websub_retries
	websub_retries = []time.Duration{time.Hour, time.Hour}
	t.Cleanup(func() { websub_retries = saved_retries })
	db := networks_database()
	p := create_websub_publishing(t, calls, topic)
	for _, want := range []int64{1, 2} {
		p.deliver(t, http.StatusInternalServerError, -1)
		row, _ := db.row("select attempts, next from dispatches")
		if row == nil || row_int(row, "attempts") != want || row_int(row, "next") < now()+3600-5 {
			t.Errorf("THE POINT: failure %d of a callback superseded on every try left its delivery %v, want %d attempts and the retry's wait", want, row, want)
		}
	}
	p.deliver(t, http.StatusInternalServerError, -1)
	if row, _ := db.row("select attempts, next from dispatches"); row != nil {
		t.Errorf("THE POINT: a callback superseded on every try was not given up once its retries were spent: %v", row)
	}
}

// TestWebsubClaimUnclaimable: a delivery whose claim matches nothing is
// looked past for the next, so it never holds the round.
func TestWebsubClaimUnclaimable(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	db := networks_database()
	for i, callback := range []string{"https://held.example/cb", "https://free.example/cb"} {
		db.exec("insert into dispatches (topic, callback, host, edition, next, created) values (?, ?, ?, 'e1', ?, ?)", topic, callback, websub_host(callback), now()-10+int64(i), now())
	}
	claim := func() *websub_dispatch {
		t.Helper()
		got := make(chan *websub_dispatch, 1)
		go func() {
			got <- websub_claim(map[string]bool{}, map[string]int{})
		}()
		select {
		case d := <-got:
			return d
		case <-time.After(3 * time.Second):
			t.Fatal("THE POINT: a claim went on and on at a delivery it could not claim")
			return nil
		}
	}

	db.exec("create trigger dispatches_held before update on dispatches when old.callback='https://held.example/cb' begin select raise(ignore); end")
	if d := claim(); d == nil || d.callback != "https://free.example/cb" {
		t.Errorf("THE POINT: a claim past a delivery whose claim matched nothing took %+v, want the next one", d)
	}
	db.exec("drop trigger dispatches_held")
}

// TestWebsubClaimRegistered: a subscriber kept before hosts were counted by
// their registered names, with its callback's whole host name, is claimed
// under the name it is registered under, and held back while a delivery is
// made under it.
func TestWebsubClaimRegistered(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	db := networks_database()
	for _, name := range []string{"one.old.example", "two.old.example"} {
		db.exec("insert into dispatches (topic, callback, host, edition, next, created) values (?, ?, ?, 'e1', ?, ?)", topic, "https://"+name+"/cb", name, now(), now())
	}
	first := websub_claim(map[string]bool{}, map[string]int{})
	if first == nil || first.host != "old.example" {
		t.Fatalf("THE POINT: a subscriber kept with its whole host name was claimed as %+v, want under old.example", first)
	}
	if second := websub_claim(map[string]bool{first.host: true}, map[string]int{}); second != nil {
		t.Errorf("THE POINT: %s was claimed beside a delivery to %s, under the same domain", second.callback, first.callback)
	}
	if second := websub_claim(map[string]bool{"other.example": true}, map[string]int{}); second == nil || second.host != "old.example" {
		t.Errorf("CONTROL: the other subscriber, its domain free, was claimed as %+v", second)
	}
}

// TestWebsubHostRegistered: subscribers are counted by the name their
// callback's host is registered under, so the names under one domain share
// its maximum; a host that is an address, or itself a public suffix, counts
// as itself. Subscribers kept before, with their callbacks' whole host names,
// count under the name they are registered under all the same.
func TestWebsubHostRegistered(t *testing.T) {
	for callback, want := range map[string]string{
		"https://a.b.example.co.uk/cb":   "example.co.uk",
		"https://Sub.Example.COM./cb":    "example.com",
		"https://alice.github.io/feed":   "alice.github.io",
		"http://127.0.0.1:8080/cb":       "127.0.0.1",
		"http://[::1]:8080/cb":           "::1",
		"http://localhost:8080/cb":       "localhost",
		"https://bücher.example.org/cb":  "example.org",
		"https://xn--bcher-kva.example/": "xn--bcher-kva.example",
	} {
		if got := websub_host(callback); got != want {
			t.Errorf("THE POINT: the host of %s is %q, want %q", callback, got, want)
		}
	}

	_, topic := create_websub_hub_topic(t)
	saved := websub_host_maximum
	websub_host_maximum = 2
	t.Cleanup(func() { websub_host_maximum = saved })
	websub_subscriber(topic, "https://one.evil.example/cb", "")
	websub_subscriber(topic, "https://two.evil.example/cb", "")
	if code := websub_request("POST", "/websub", url.Values{"hub.mode": {"subscribe"}, "hub.topic": {topic}, "hub.callback": {"https://three.evil.example/cb"}, "hub.secret": {"s"}}, nil, "").Code; code != http.StatusForbidden {
		t.Errorf("THE POINT: a third subscription under a domain holding two = %d", code)
	}

	db := networks_database()
	for _, name := range []string{"one.old.example", "two.old.example"} {
		db.exec("insert into subscribers (topic, callback, host, secret, expires, created) values (?, ?, ?, '', ?, ?)", topic, "https://"+name+"/cb", name, now()+3600, now())
	}
	if code := websub_request("POST", "/websub", url.Values{"hub.mode": {"subscribe"}, "hub.topic": {topic}, "hub.callback": {"https://three.old.example/cb"}, "hub.secret": {"s"}}, nil, "").Code; code != http.StatusForbidden {
		t.Errorf("THE POINT: a third subscription under a domain holding two kept with their whole host names = %d", code)
	}
}

// TestWebsubTendApart: the hourly round is made while a delivery holds the
// hub's workers, on a round of its own.
func TestWebsubTendApart(t *testing.T) {
	_, topic := create_websub_hub_topic(t)
	saved := websub_tending
	websub_tending = 50 * time.Millisecond
	t.Cleanup(func() { websub_tending = saved })
	db := networks_database()
	db.exec("insert into subscribers (topic, callback, host, secret, expires, created) values (?, 'https://lapsed.example/cb', 'lapsed.example', '', ?, 1)", topic, now()-10)

	// A delivery under way: the workers are held.
	websub_working.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	websub_wake()
	go func() {
		websub_run(ctx)
		close(stopped)
	}()
	lapsed := func() bool {
		found, _ := db.exists("select 1 from subscribers where callback='https://lapsed.example/cb'")
		return !found
	}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline) && !lapsed(); time.Sleep(20 * time.Millisecond) {
	}
	if !lapsed() {
		t.Error("THE POINT: the hourly round waited behind a delivery")
	}
	websub_working.Unlock()
	cancel()
	<-stopped
}

// A websub_body is a request body counting what is read of it.
type websub_body struct {
	reader *strings.Reader
	read   int
}

func (b *websub_body) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read += n
	return n, err
}

// websub_push_request posts a body to a callback, answering the status and
// how much of the body was read.
func websub_push_request(path string, kind string, signature string, body string) (int, int) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	counted := &websub_body{reader: strings.NewReader(body)}
	c.Request = httptest.NewRequest("POST", path, counted)
	c.Request.Header.Set("Content-Type", kind)
	if signature != "" {
		c.Request.Header.Set("X-Hub-Signature", signature)
	}
	c.Request.Host = "example.com"
	websub_route(c)
	return w.Code, counted.read
}

// TestWebsubPushReadsOnlyWhatItChecks: a push to a callback that names no
// subscription answers gone, and one to a subscription not active is
// acknowledged, neither with its body read; a push to an active one is read
// to check its signature, up to the most a feed's body may be whatever type
// it claims, so a longer one prompts no poll.
func TestWebsubPushReadsOnlyWhatItChecks(t *testing.T) {
	_, _, calls := create_websub_test_env(t)
	db := networks_database()
	db.exec("insert into websub (id, user, app, source, topic, hub, secret, state, created) values ('pending1', 'u-alice', 'feeds1', 's1', 'https://blog.example/feed', 'https://hub.example/', 'sekret', 'pending', 1)")
	db.exec("insert into websub (id, user, app, source, topic, hub, secret, state, created) values ('active1', 'u-alice', 'feeds1', 's2', 'https://blog.example/feed', 'https://hub.example/', 'sekret', 'active', 1)")
	body := "<rss/>"

	if code, read := websub_push_request("/websub/nobody", "application/rss+xml", "", body); code != http.StatusGone || read != 0 {
		t.Errorf("THE POINT: a push to no subscription = %d, %d bytes read", code, read)
	}
	if code, read := websub_push_request("/websub/pending1", "application/rss+xml", websub_signature("sekret", body), body); code != http.StatusAccepted || read != 0 {
		t.Errorf("THE POINT: a push to a subscription not active = %d, %d bytes read", code, read)
	}
	long := strings.Repeat("x", web_body_maximum+1)
	if code, read := websub_push_request("/websub/active1", "multipart/form-data; boundary=x", websub_signature("sekret", long), long); code != http.StatusAccepted || read > web_body_maximum {
		t.Errorf("THE POINT: a push past the most a feed may be = %d, %d bytes read", code, read)
	}
	time.Sleep(100 * time.Millisecond)
	if calls.count("websub/notify") != 0 {
		t.Error("THE POINT: a push past the most a feed may be prompted a poll")
	}
	if code, read := websub_push_request("/websub/active1", "application/rss+xml", websub_signature("sekret", body), body); code != http.StatusAccepted || read != len(body) {
		t.Errorf("a push to an active subscription = %d, %d bytes read", code, read)
	}
	websub_eventually(t, "a signed push prompted no poll", func() bool { return calls.count("websub/notify") == 1 })
}

// TestSchema38KeepsSubscriberHosts: schema 38 gives each subscriber kept
// before it its callback's host, and lays the hub's queue as websub_tables
// lays it for a new install.
func TestSchema38KeepsSubscriberHosts(t *testing.T) {
	test_bare_directory(t)
	db_upgrade_18()
	networks := networks_database()
	if versioning_column(networks, "subscribers", "host") {
		t.Fatal("CONTROL: step 18 laid subscribers with their hosts")
	}
	networks.exec("insert into subscribers (topic, callback, secret, expires, created) values ('https://example.com/feed', 'https://Reader.Example:8443/cb?x=1', '', 9, 1)")
	db_upgrade_38()
	if row, _ := networks.row("select host from subscribers"); row_string(row, "host") != "reader.example" {
		t.Errorf("THE POINT: a subscriber kept before schema 38 has the host %q", row_string(row, "host"))
	}
	upgraded := versioning_schema(networks)

	test_bare_directory(t)
	fresh := networks_database()
	websub_tables(fresh)
	for _, name := range []string{"subscribers", "subscribers_host", "editions", "editions_topic", "dispatches", "dispatches_next", "dispatches_host", "dispatches_edition"} {
		row, _ := fresh.row("select type, sql from sqlite_master where name=?", name)
		line := row_string(row, "type") + " " + name + ": " + strings.Join(strings.Fields(row_string(row, "sql")), " ")
		if row == nil || !strings.Contains(upgraded, line+"\n") {
			t.Errorf("THE POINT: a new install's %s is not as schema 38 lays it: %s", name, line)
		}
	}
}
