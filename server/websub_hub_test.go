// Mochi server: WebSub hub queue and bounds tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	websub_intent(nil, "subscribe", topic, third, "s", 3600)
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
	websub_intent(nil, "subscribe", topic, other, "s", 3600)
	if held(other) {
		t.Error("THE POINT: a subscription checked past the hub's refusal passed the topic's maximum")
	}
	before, _ := db.row("select expires from subscribers where callback=?", second)
	db.exec("update subscribers set expires=? where callback=?", now()+60, second)
	websub_intent(nil, "subscribe", topic, second, "renewed", 7200)
	after, _ := db.row("select secret, expires from subscribers where callback=?", second)
	if row_string(after, "secret") != "renewed" || row_int(after, "expires") < now()+7000 {
		t.Errorf("THE POINT: a renewal at a full topic was not kept: %v (was %v)", after, before)
	}
	if n := db.integer("select count(*) from subscribers where topic=?", topic); n != 4 {
		t.Errorf("the topic holds %d subscribers, want its maximum of 4", n)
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
