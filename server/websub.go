// Mochi server: WebSub
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// WebSub (a W3C Recommendation) pushes a web feed's changes to the readers
// subscribed to it, through a hub the feed names. Core speaks both sides, for
// the apps.
//
// As a subscriber, core subscribes at the hub a source's feed names, with a
// callback under /websub/ that only that subscription knows, answers the
// hub's check of intent there, and on each push signed with the
// subscription's secret asks the app to poll the source now. The push's own
// body is not read: the app's poll fetches the feed as it always does, so
// nothing about a source's items changes, and its timer stays as a safety
// net.
//
// As a hub, core takes subscriptions at /websub to the feeds an app has
// named as topics, up to websub_topic_maximum a topic and websub_host_maximum
// of them at one host, checks each subscriber's intent at its callback, and on
// each change the app announces queues the feed's current document, kept
// once, for every subscriber, which a few workers send, signed with the
// subscriber's secret where it gave one.

package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/net/publicsuffix"
)

// websub_lease is the life, in seconds, core asks for and grants a
// subscription; websub_lease_minimum the shortest it grants.
const websub_lease = 10 * 24 * 3600
const websub_lease_minimum = 24 * 3600

// websub_quiet is the least time between two polls a hub's pushes prompt for
// one subscription; a push inside it is folded into the next.
var websub_quiet = time.Minute

// websub_gather is how long a hub waits after a change before sending, so a
// run of changes goes out as one document.
var websub_gather = 10 * time.Second

// websub_retries are the waits before a delivery is tried again.
var websub_retries = []time.Duration{30 * time.Second, 5 * time.Minute}

// websub_poll is how often the hub's queue is looked at unprompted, for the
// deliveries waiting to be tried again; websub_workers is how many deliveries
// are made at once, one to a host at a time, and websub_topic_workers how
// many of them may be one topic's, so the subscribers of a topic that are slow
// to answer leave the other workers to every other topic.
var websub_poll = 30 * time.Second
var websub_workers = 4
var websub_topic_workers = 2

// websub_timeout bounds a request to a hub, or to a subscriber checking its
// intent; websub_delivery_timeout a delivery, which a callback slow to
// answer holds a worker for.
var websub_timeout = 30 * time.Second
var websub_delivery_timeout = 10 * time.Second

// websub_topic_maximum is the most subscribers a topic takes, and
// websub_host_maximum the most of them whose callbacks are at one host.
// Variables so tests can lower them.
var websub_topic_maximum = 1000
var websub_host_maximum = 100

// websub_push_maximum is the most of a push read to check its signature: the
// most any body of a feed's type may be (web_body_limit), so a body sent as
// another type to pass that limit is held to it too. A longer push fails its
// signature and is ignored, as an unsigned one is.
const websub_push_maximum = web_body_maximum

// websub_url_maximum is the longest topic, hub or callback taken.
const websub_url_maximum = 2000

// rate_limit_websub bounds the subscription requests one address makes.
var rate_limit_websub = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 30, window: 60}

// websub_caller calls an app's function as a user; tests replace it.
var websub_caller = app_call_as_server

// websub_tables makes the engine's tables in networks.db: this server's
// subscriptions at other hubs, by the callback's private id; the topics the
// apps publish here; those subscribed to them, with their callbacks' hosts;
// and the hub's queue, each document a publish sends (an edition) kept once,
// and for each subscriber the edition waiting to be sent to them. A change
// here is also a new db_upgrade_N step.
func websub_tables(db *DB) {
	db.exec("create table if not exists websub (id text not null primary key, user text not null, app text not null, source text not null, topic text not null, hub text not null, secret text not null, state text not null, expires integer not null default 0, attempts integer not null default 0, asked integer not null default 0, created integer not null, unique (user, app, source))")
	db.exec("create table if not exists topics (topic text not null primary key, user text not null, app text not null, key text not null, created integer not null)")
	db.exec("create index if not exists topics_key on topics(user, app, key)")
	db.exec("create table if not exists subscribers (topic text not null, callback text not null, secret text not null default '', expires integer not null, created integer not null, host text not null default '', primary key (topic, callback))")
	db.exec("create index if not exists subscribers_host on subscribers(topic, host)")
	db.exec("create table if not exists editions (id text not null primary key, topic text not null, type text not null, content text not null, created integer not null)")
	db.exec("create index if not exists editions_topic on editions(topic)")
	db.exec("create table if not exists dispatches (topic text not null, callback text not null, host text not null, edition text not null, attempts integer not null default 0, next integer not null, created integer not null, primary key (topic, callback))")
	db.exec("create index if not exists dispatches_next on dispatches(next)")
	db.exec("create index if not exists dispatches_host on dispatches(host, next)")
	db.exec("create index if not exists dispatches_edition on dispatches(edition)")
}

// websub_engine is the engine answering hubs and subscribers.
func websub_engine() *engine {
	return &engine{name: "websub", prefixes: []string{"/websub"}, handler: websub_route}
}

// websub_route answers /websub, the hub, and /websub/<id>, a subscription's
// callback. Like every engine of the federation work it answers nothing while
// the development switch is off.
func websub_route(c *gin.Context) bool {
	if !networks_development {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return true
	}
	rest := strings.TrimPrefix(c.Request.URL.Path, "/websub")
	switch {
	case rest == "" || rest == "/":
		if c.Request.Method != http.MethodPost {
			c.AbortWithStatus(http.StatusMethodNotAllowed)
			return true
		}
		websub_intake(c)
	case strings.HasPrefix(rest, "/") && !strings.Contains(rest[1:], "/"):
		switch c.Request.Method {
		case http.MethodGet:
			websub_verify(c, rest[1:])
		case http.MethodPost:
			websub_push(c, rest[1:])
		default:
			c.AbortWithStatus(http.StatusMethodNotAllowed)
		}
	default:
		c.AbortWithStatus(http.StatusNotFound)
	}
	return true
}

// websub_web reports whether a value is an absolute http or https address of
// a length core takes.
func websub_web(value string) bool {
	if value == "" || len(value) > websub_url_maximum {
		return false
	}
	u, err := url.Parse(value)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != ""
}

// websub_declares reports whether an app's active version declares every
// function named.
func websub_declares(user *User, a *App, functions ...string) bool {
	if a == nil {
		return false
	}
	av := a.active(user)
	if av == nil {
		return false
	}
	for _, f := range functions {
		if _, found := av.Functions[f]; !found {
			return false
		}
	}
	return true
}

// websub_send makes one request on the protocol's behalf, through the host
// policy, within a time, in the context given (whose doing the request is),
// and answers its status and the start of its body.
func websub_send(base context.Context, user *User, timeout time.Duration, method string, target string, kind string, body []byte, headers map[string]string) (int, string, error) {
	ctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	r, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, "", err
	}
	if kind != "" {
		r.Header.Set("Content-Type", kind)
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	response, err := network_request(ctx, user, "", r, 3)
	if err != nil {
		return 0, "", err
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	return response.StatusCode, string(answer), nil
}

// === Subscribing at other hubs ===

// websub_base is where a user's subscriptions have their callbacks: on the
// domain of the user's first hosted account the server still serves by a row
// of its own (domain_hosted, server_public_url), which a subscription renewed
// or ended with no request at hand finds again; with none, on the public URL
// the owner set; else nowhere. No domain is the server's own, and the user's
// own shows the hub no other domain the server serves.
func websub_base(user *User) string {
	rows, _ := networks_database().rows("select domain from actors where user=? and deleted=0 order by created, id", user.UID)
	for _, row := range rows {
		if domain := row_string(row, "domain"); domain_hosted(domain) {
			return server_public_url(domain)
		}
	}
	return server_public_url("")
}

// websub_ask asks a subscription's hub to subscribe or to unsubscribe; the
// hub then checks with the callback, on the user's domain (websub_base).
func websub_ask(row map[string]any, mode string) error {
	user := user_by_uid(row_string(row, "user"))
	if user == nil {
		return fmt.Errorf("no callback")
	}
	base := websub_base(user)
	if base == "" {
		return fmt.Errorf("no callback")
	}
	form := url.Values{}
	form.Set("hub.mode", mode)
	form.Set("hub.topic", row_string(row, "topic"))
	form.Set("hub.callback", base+"/websub/"+row_string(row, "id"))
	if mode == "subscribe" {
		form.Set("hub.secret", row_string(row, "secret"))
		form.Set("hub.lease_seconds", strconv.Itoa(websub_lease))
	}
	status, answer, err := websub_send(context.Background(), user, websub_timeout, http.MethodPost, row_string(row, "hub"), "application/x-www-form-urlencoded", []byte(form.Encode()), nil)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("the hub answered %d: %s", status, strings.TrimSpace(answer))
	}
	return nil
}

// websub_subscribe asks a pending subscription's hub, counting the attempt;
// one the hub refuses is failed.
func websub_subscribe(id string) {
	db := networks_database()
	row, _ := db.row("select * from websub where id=?", id)
	if row == nil {
		return
	}
	db.exec_bg("websub subscribe", "update websub set attempts=attempts+1, asked=? where id=?", now(), id)
	if err := websub_ask(row, "subscribe"); err != nil {
		info("WebSub subscription to %s at %s failed: %v", row_string(row, "topic"), row_string(row, "hub"), err)
		db.exec_bg("websub subscribe", "update websub set state='failed' where id=? and state='pending'", id)
	}
}

// websub_verify answers a hub's check of intent at a subscription's callback:
// the challenge echoed where the hub confirms what this server asked for, and
// not found otherwise. A hub's refusal is kept, so the source is polled.
func websub_verify(c *gin.Context, id string) {
	mode, topic, challenge := c.Query("hub.mode"), c.Query("hub.topic"), c.Query("hub.challenge")
	db := networks_database()
	row, _ := db.row("select * from websub where id=?", id)
	if row == nil || row_string(row, "topic") != topic {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	state := row_string(row, "state")
	switch {
	case mode == "subscribe" && challenge != "" && (state == "pending" || state == "active"):
		lease, _ := strconv.ParseInt(c.Query("hub.lease_seconds"), 10, 64)
		if lease <= 0 {
			lease = websub_lease
		}
		db.exec("update websub set state='active', expires=?, attempts=0 where id=?", now()+lease, id)
		c.Data(http.StatusOK, "text/plain; charset=utf-8", []byte(challenge))
	case mode == "unsubscribe" && challenge != "" && state == "leaving":
		db.exec("delete from websub where id=?", id)
		c.Data(http.StatusOK, "text/plain; charset=utf-8", []byte(challenge))
	case mode == "denied":
		db.exec("update websub set state='denied' where id=?", id)
		c.AbortWithStatus(http.StatusOK)
	default:
		c.AbortWithStatus(http.StatusNotFound)
	}
}

// websub_signed reports whether a push carries the signature its body has
// under the subscription's secret, by any of the methods the protocol names.
func websub_signed(header string, secret string, body []byte) bool {
	method, signature, found := strings.Cut(strings.TrimSpace(header), "=")
	if !found || secret == "" {
		return false
	}
	var digest func() hash.Hash
	switch strings.ToLower(method) {
	case "sha1":
		digest = sha1.New
	case "sha256":
		digest = sha256.New
	case "sha384":
		digest = sha512.New384
	case "sha512":
		digest = sha512.New
	default:
		return false
	}
	mac := hmac.New(digest, []byte(secret))
	mac.Write(body)
	given, err := hex.DecodeString(signature)
	return err == nil && hmac.Equal(given, mac.Sum(nil))
}

// websub_push takes a hub's push to a subscription's callback. A push to a
// subscription that is gone answers gone, which tells the hub to stop; one
// that is not active, or not signed with its secret, is acknowledged and
// ignored, as the protocol asks; a signed one prompts a poll. The body is
// read, to check its signature, only for an active subscription.
func websub_push(c *gin.Context, id string) {
	row, _ := networks_database().row("select * from websub where id=?", id)
	if row == nil {
		c.AbortWithStatus(http.StatusGone)
		return
	}
	if row_string(row, "state") != "active" {
		c.AbortWithStatus(http.StatusAccepted)
		return
	}
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, websub_push_maximum))
	if err != nil {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	c.AbortWithStatus(http.StatusAccepted)
	if !websub_signed(c.GetHeader("X-Hub-Signature"), row_string(row, "secret"), body) {
		return
	}
	websub_prompt(id, row_string(row, "user"), row_string(row, "app"), row_string(row, "source"))
}

// A websub_prompting is one subscription's prompting: when the app was last
// told to poll, and whether a prompt waits.
type websub_prompting struct {
	last    time.Time
	waiting bool
}

var websub_prompts = map[string]*websub_prompting{}
var websub_prompts_lock sync.Mutex

// websub_prompt tells the app to poll a source, at most once in
// websub_quiet: a push inside it waits for its end, and pushes meanwhile join
// it.
func websub_prompt(id string, uid string, app string, source string) {
	websub_prompts_lock.Lock()
	p := websub_prompts[id]
	if p == nil {
		p = &websub_prompting{}
		websub_prompts[id] = p
	}
	if p.waiting {
		websub_prompts_lock.Unlock()
		return
	}
	p.waiting = true
	wait := time.Until(p.last.Add(websub_quiet))
	websub_prompts_lock.Unlock()
	if wait < 0 {
		wait = 0
	}
	time.AfterFunc(wait, func() {
		websub_prompts_lock.Lock()
		p.waiting = false
		p.last = time.Now()
		websub_prompts_lock.Unlock()
		user, a := user_by_uid(uid), app_by_id(app)
		if user == nil || a == nil {
			return
		}
		if _, err := websub_caller(user, a, "websub/notify", Map{"source": source}); err != nil {
			info("WebSub push for source %s not taken: %v", source, err)
		}
	})
}

// === Hub ===

// websub_room is the condition on which a topic takes a subscriber at a
// callback counted under host (websub_host), with its values: the topic holds
// the callback already, or it holds fewer than websub_topic_maximum
// subscribers and fewer than websub_host_maximum under the host
// (websub_names).
func websub_room(topic string, callback string, host string) (string, []any) {
	t := now()
	names := websub_names(topic, host)
	condition := "(exists (select 1 from subscribers where topic=? and callback=?) or ((select count(*) from subscribers where topic=? and expires>?)<? and (select count(*) from subscribers where topic=? and host in (" + strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ") + ") and expires>?)<?))"
	values := append([]any{topic, callback, topic, t, websub_topic_maximum, topic}, names...)
	return condition, append(values, t, websub_host_maximum)
}

// websub_names are the hosts kept with a topic's subscribers that count under
// host: host itself, and the whole host names of subscribers kept before hosts
// were counted by their registered names, which they keep until they renew.
func websub_names(topic string, host string) []any {
	names := []any{host}
	rows, _ := networks_database().rows("select distinct host from subscribers where topic=? and host!=?", topic, host)
	for _, row := range rows {
		name := row_string(row, "host")
		if !strings.Contains(name, ":") && websub_host("https://"+name+"/") == host {
			names = append(names, name)
		}
	}
	return names
}

// websub_host is the host subscribers are counted by, and one delivery at a
// time is made to: the name a callback's host is registered under, as the
// transport writes it (url_host), so the names under one domain count as
// one; a host that is an address, or itself a public suffix, as it is.
func websub_host(callback string) string {
	u, err := url.Parse(callback)
	if err != nil {
		return ""
	}
	host := url_host(u.Hostname())
	if host == "" || net.ParseIP(host) != nil {
		return host
	}
	if registered, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return registered
	}
	return host
}

// websub_pending counts the subscriptions asked at the hub still being
// checked with their subscribers (websub_intent), which a test waits for
// before its databases go.
var websub_pending sync.WaitGroup

// websub_intake takes a request to subscribe to, or unsubscribe from, a topic
// published here: refused at once where the topic is none the app still
// publishes, or a new subscription would pass the topic's or the host's
// maximum; accepted otherwise and checked with the subscriber afterwards.
func websub_intake(c *gin.Context) {
	if !rate_limit_websub.allow(rate_limit_client_key(c)) {
		c.AbortWithStatus(http.StatusTooManyRequests)
		return
	}
	mode, topic, callback, secret := c.PostForm("hub.mode"), c.PostForm("hub.topic"), c.PostForm("hub.callback"), c.PostForm("hub.secret")
	if (mode != "subscribe" && mode != "unsubscribe") || !websub_web(callback) || len(secret) > 200 {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	lease, _ := strconv.ParseInt(c.PostForm("hub.lease_seconds"), 10, 64)
	if lease <= 0 || lease > websub_lease {
		lease = websub_lease
	}
	if lease < websub_lease_minimum {
		lease = websub_lease_minimum
	}
	db := networks_database()
	row, _ := db.row("select * from topics where topic=?", topic)
	if row == nil {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	user, a := user_by_uid(row_string(row, "user")), app_by_id(row_string(row, "app"))
	if user == nil || a == nil {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	if mode == "subscribe" {
		condition, values := websub_room(topic, callback, websub_host(callback))
		if room, _ := db.exists("select 1 where "+condition, values...); !room {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		published, err := websub_caller(user, a, "websub/topic", app_call_on(activitypub_host_of(topic), Map{"key": row_string(row, "key"), "topic": topic}))
		if err != nil || published != true {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
	}
	c.AbortWithStatus(http.StatusAccepted)
	address := rate_limit_client_ip(c)
	websub_pending.Add(1)
	go func() {
		defer websub_pending.Done()
		guard("websub intent", nil, func() { websub_intent(user, mode, topic, callback, secret, lease, address) })
	}()
}

// websub_intent checks with a subscriber that it asked for what the hub was
// asked, by the challenge it must echo, and only then keeps or ends its
// subscription. A new one is kept only while the topic has room for it
// (websub_room), which the insert itself asks, so subscriptions checked at
// once cannot pass the maximum together. The callback is the asker's choice,
// so the check is a stranger's request (network_stranger), charged to the
// share of the address that asked, never to the budget the server's own
// requests to its host draw on.
func websub_intent(user *User, mode string, topic string, callback string, secret string, lease int64, address string) {
	challenge := random_alphanumeric(32)
	u, err := url.Parse(callback)
	if err != nil {
		return
	}
	query := u.Query()
	query.Set("hub.mode", mode)
	query.Set("hub.topic", topic)
	query.Set("hub.challenge", challenge)
	if mode == "subscribe" {
		query.Set("hub.lease_seconds", strconv.FormatInt(lease, 10))
	}
	u.RawQuery = query.Encode()
	status, answer, err := websub_send(network_stranger(context.Background(), address), user, websub_timeout, http.MethodGet, u.String(), "", nil, nil)
	if err != nil || status < 200 || status >= 300 || answer != challenge {
		debug("WebSub subscriber %s did not confirm %s of %s", callback, mode, topic)
		return
	}
	db := networks_database()
	if mode == "unsubscribe" {
		db.exec_bg("websub intent", "delete from subscribers where topic=? and callback=?", topic, callback)
		return
	}
	host := websub_host(callback)
	condition, room := websub_room(topic, callback, host)
	values := append([]any{topic, callback, host, secret, now() + lease, now()}, room...)
	db.exec_bg("websub intent", "insert into subscribers (topic, callback, host, secret, expires, created) select ?, ?, ?, ?, ?, ? where "+condition+" on conflict(topic, callback) do update set host=excluded.host, secret=excluded.secret, expires=excluded.expires", values...)
	if held, _ := db.exists("select 1 from subscribers where topic=? and callback=?", topic, callback); !held {
		debug("WebSub subscriber %s not kept: %s holds as many subscribers as it takes", callback, topic)
	}
}

var websub_waiting = map[string]bool{}
var websub_waiting_lock sync.Mutex

// websub_announce sends a topic's current document to its subscribers once
// websub_gather has passed, so a run of changes goes out once.
func websub_announce(topic string) {
	websub_waiting_lock.Lock()
	if websub_waiting[topic] {
		websub_waiting_lock.Unlock()
		return
	}
	websub_waiting[topic] = true
	websub_waiting_lock.Unlock()
	time.AfterFunc(websub_gather, func() {
		websub_waiting_lock.Lock()
		delete(websub_waiting, topic)
		websub_waiting_lock.Unlock()
		guard("websub distribute", nil, func() { websub_distribute(topic) })
	})
}

// websub_distribute asks the app for a topic's document, keeps it once as an
// edition, and queues it for each subscriber whose lease runs in place of an
// edition still waiting for them, so each is sent the feed as it now is. A
// delivery already failing keeps its attempts, its wait and its age, so a
// publish does not begin a callback's retries again.
func websub_distribute(topic string) {
	db := networks_database()
	row, _ := db.row("select * from topics where topic=?", topic)
	if row == nil {
		return
	}
	if held, _ := db.exists("select 1 from subscribers where topic=? and expires>?", topic, now()); !held {
		return
	}
	user, a := user_by_uid(row_string(row, "user")), app_by_id(row_string(row, "app"))
	if user == nil || a == nil {
		return
	}
	answer, err := websub_caller(user, a, "websub/content", app_call_on(activitypub_host_of(topic), Map{"key": row_string(row, "key"), "topic": topic}))
	document, _ := answer.(map[string]any)
	if err != nil || document == nil {
		return
	}
	content, _ := document["content"].(string)
	kind, _ := document["type"].(string)
	if content == "" {
		return
	}
	if kind == "" {
		kind = "application/rss+xml"
	}
	// Each write stops the distribution when it fails: dispatches naming an
	// edition that was not kept would send nothing, and the next publish
	// distributes the feed as it then is.
	edition, t := uid(), now()
	if err := db.exec_e("insert into editions (id, topic, type, content, created) values (?, ?, ?, ?, ?)", edition, topic, kind, content, t); err != nil {
		warn("WebSub could not keep an edition of %q: %v", topic, err)
		return
	}
	if err := db.exec_e("insert into dispatches (topic, callback, host, edition, next, created) select topic, callback, host, ?, ?, ? from subscribers where topic=? and expires>? on conflict(topic, callback) do update set host=excluded.host, edition=excluded.edition, next=case when dispatches.attempts=0 then excluded.next else dispatches.next end, created=case when dispatches.attempts=0 then excluded.created else dispatches.created end", edition, t, t, topic, t); err != nil {
		warn("WebSub could not queue an edition of %q: %v", topic, err)
		db.exec_bg("websub distribute", "delete from editions where id=? and not exists (select 1 from dispatches where edition=editions.id)", edition)
		return
	}
	db.exec_bg("websub distribute", "delete from editions where topic=? and id!=? and not exists (select 1 from dispatches where edition=editions.id)", topic, edition)
	websub_wake()
}

var websub_wakeup = make(chan struct{}, 1)

// websub_signal wakes the workers of a round of deliveries (websub_work)
// waiting for one they may make: a delivery queued, or one made, after which
// its host and its topic may be sent to again. websub_signals counts them, so
// a worker knows whether anything changed since it last looked at the queue.
// Its lock also guards the round's own state.
var websub_signal = sync.NewCond(&sync.Mutex{})
var websub_signals int

// websub_wake has the hub's queue looked at now rather than at the next poll:
// by the workers of a round under way, and by a round of its own otherwise.
func websub_wake() {
	websub_signal.L.Lock()
	websub_signals++
	websub_signal.Broadcast()
	websub_signal.L.Unlock()
	select {
	case websub_wakeup <- struct{}{}:
	default:
	}
}

// A websub_dispatch is a delivery the hub's queue holds, as claimed: the
// subscriber, the edition to send them, the attempts made, and the time the
// claim set, which no later publish of the topic leaves in place.
type websub_dispatch struct {
	topic    string
	callback string
	host     string
	edition  string
	attempts int
	claimed  int64
}

// websub_claim_time is how long a claimed delivery waits before it may be
// claimed again, should the server stop while sending it.
const websub_claim_time = 600

var websub_working sync.Mutex

// websub_work sends the hub's due deliveries, websub_workers at once, one to
// a host at a time and websub_topic_workers of a topic at a time. A worker
// finding none it may make waits for one to be queued (websub_wake) or made,
// so a topic whose subscribers are slow to answer leaves the other workers to
// what is queued meanwhile; the round answers once nothing is being sent and
// nothing may be sent now.
func websub_work() {
	if !networks_development {
		return
	}
	websub_working.Lock()
	defer websub_working.Unlock()
	lock := websub_signal.L
	hosts := map[string]bool{}
	topics := map[string]int{}
	sending, finished := 0, false
	var wait sync.WaitGroup
	for range websub_workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for {
				lock.Lock()
				var d *websub_dispatch
				for !finished {
					seen := websub_signals
					if d = websub_claim(hosts, topics); d != nil {
						break
					}
					if sending == 0 {
						finished = true
						websub_signal.Broadcast()
						break
					}
					for !finished && seen == websub_signals {
						websub_signal.Wait()
					}
				}
				if d == nil {
					lock.Unlock()
					return
				}
				hosts[d.host] = true
				topics[d.topic]++
				sending++
				lock.Unlock()
				guard("websub delivery", nil, func() { websub_deliver(d) })
				lock.Lock()
				delete(hosts, d.host)
				topics[d.topic]--
				if topics[d.topic] <= 0 {
					delete(topics, d.topic)
				}
				sending--
				websub_signals++
				websub_signal.Broadcast()
				lock.Unlock()
			}
		}()
	}
	wait.Wait()
}

// websub_claim takes the earliest due delivery to a host not being sent to,
// of a topic not sending websub_topic_workers already, moving it on by
// websub_claim_time, or answers nil when there is none. The queue is read in
// the order of when each is due, from the first that may be sent, so a claim
// reads past only the deliveries of the hosts and topics being sent to. The
// host is the callback's (websub_host), not the one kept with it: a
// subscriber kept before hosts were counted by their registered names keeps
// its callback's whole host name until it renews, and is held back all the
// same while a delivery is made under the name it is registered under.
func websub_claim(hosts map[string]bool, topics map[string]int) *websub_dispatch {
	t := now()
	claimed := t + websub_claim_time
	query, values := "select rowid, callback, host from dispatches where next<=?", []any{t}
	for host := range hosts {
		query += " and host!=?"
		values = append(values, host)
	}
	for topic, sending := range topics {
		if sending >= websub_topic_workers {
			query += " and topic!=?"
			values = append(values, topic)
		}
	}
	db := networks_database()
	for {
		row, _ := db.row(query+" order by next limit 1", values...)
		if row == nil {
			return nil
		}
		host := websub_host(row_string(row, "callback"))
		if hosts[host] {
			query += " and host!=?"
			values = append(values, row_string(row, "host"))
			continue
		}
		// A delivery whose claim matches nothing, changed since it was read
		// or whose update fails as it runs (which reads as no row), is looked
		// past, so a row that cannot be claimed never holds the round; an
		// update that cannot be run at all ends the search.
		claim, err := db.row("update dispatches set next=? where rowid=? and next<=? returning topic, callback, edition, attempts", claimed, row_int(row, "rowid"), t)
		if err != nil {
			return nil
		}
		if claim == nil {
			query += " and rowid!=?"
			values = append(values, row_int(row, "rowid"))
			continue
		}
		return &websub_dispatch{topic: row_string(claim, "topic"), callback: row_string(claim, "callback"), host: host, edition: row_string(claim, "edition"), attempts: int(row_int(claim, "attempts")), claimed: claimed}
	}
}

// websub_deliver sends a subscriber the edition queued for them, signed with
// their secret, and settles the delivery: done when sent, or refused with a
// client error; the subscriber dropped too when they answer gone; tried again
// after each of websub_retries on any other failure, or later without an
// attempt counted when the host's budget is spent. A delivery a later publish
// queued again meanwhile, with a newer edition, is left for it, still held at
// the claim's time, and given the outcome: sent at once, its attempts begun
// again, where the callback answered; the failure counted against the
// subscriber, with its wait or its end, where it failed; later where the
// host's budget is spent; and dropped with the subscriber, or with a host
// refused. An edition no delivery waits for any more is let go.
func websub_deliver(d *websub_dispatch) {
	db := networks_database()
	match := []any{d.topic, d.callback, d.claimed, d.edition}
	done := func() {
		db.exec("delete from dispatches where topic=? and callback=? and next=? and edition=?", match...)
	}
	answered := func() {
		done()
		db.exec("update dispatches set attempts=0, next=? where topic=? and callback=? and next=? and edition!=?", append([]any{now()}, match...)...)
	}
	dropped := func() {
		db.exec("delete from dispatches where topic=? and callback=? and next=?", d.topic, d.callback, d.claimed)
	}
	defer db.exec("delete from editions where id=? and not exists (select 1 from dispatches where edition=?)", d.edition, d.edition)
	subscriber, _ := db.row("select secret from subscribers where topic=? and callback=? and expires>?", d.topic, d.callback, now())
	topic, _ := db.row("select user from topics where topic=?", d.topic)
	edition, _ := db.row("select type, content from editions where id=?", d.edition)
	var user *User
	if topic != nil {
		user = user_by_uid(row_string(topic, "user"))
	}
	if subscriber == nil || user == nil {
		dropped()
		return
	}
	if edition == nil {
		// Replaced and let go as the claim was made: the newer edition is
		// sent at once, nothing having been tried.
		done()
		db.exec("update dispatches set next=? where topic=? and callback=? and next=? and edition!=?", append([]any{now()}, match...)...)
		return
	}
	body := []byte(row_string(edition, "content"))
	// The hub on the topic's own domain, as mochi.websub.hub named it.
	hub := ""
	if u, err := url.Parse(d.topic); err == nil {
		hub = server_public_url(url_host(u.Hostname()))
	}
	headers := map[string]string{"Link": "<" + hub + "/websub>; rel=\"hub\", <" + d.topic + ">; rel=\"self\""}
	if secret := row_string(subscriber, "secret"); secret != "" {
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		headers["X-Hub-Signature"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	status, _, err := websub_send(context.Background(), user, websub_delivery_timeout, http.MethodPost, d.callback, row_string(edition, "type"), body, headers)
	var limited *RateLimitError
	var refusal *host_refusal
	switch {
	case err == nil && status >= 200 && status < 300:
		answered()
	case err == nil && status == http.StatusGone:
		db.exec("delete from subscribers where topic=? and callback=?", d.topic, d.callback)
		dropped()
	case err == nil && status >= 400 && status < 500 && status != http.StatusTooManyRequests:
		answered()
	case errors.As(err, &limited):
		db.exec("update dispatches set next=? where topic=? and callback=? and next=?", now()+int64(limited.Retry)+1, d.topic, d.callback, d.claimed)
	case errors.As(err, &refusal):
		dropped()
	default:
		// Counted against the subscriber, whatever edition a publish has
		// queued for them meanwhile and whenever it is due, so a callback
		// failing as publishes keep coming backs off and is given up all
		// the same. Nothing else sends to them while this is made: their
		// host is held.
		if d.attempts >= len(websub_retries) {
			debug("WebSub delivery of %s to %s abandoned: %d %v", d.topic, d.callback, status, err)
			db.exec("delete from dispatches where topic=? and callback=?", d.topic, d.callback)
		} else {
			db.exec("update dispatches set attempts=?, next=? where topic=? and callback=?", d.attempts+1, now()+int64(websub_retries[d.attempts]/time.Second), d.topic, d.callback)
		}
	}
}

// === Upkeep ===

// websub_tending is how often websub_tend's round is made.
var websub_tending = time.Hour

// websub_manager sends the hub's deliveries as they are queued and every
// websub_poll, and every websub_tending, on a round of its own that no
// delivery holds up, renews the subscriptions here before their leases end,
// asks again of hubs that never checked, and lets go of what has lapsed.
func websub_manager() {
	websub_run(context.Background())
}

// websub_run is websub_manager's work, until ctx ends and both its rounds
// have stopped.
func websub_run(ctx context.Context) {
	tending := make(chan struct{})
	defer func() { <-tending }()
	go func() {
		defer close(tending)
		tend := time.NewTicker(websub_tending)
		defer tend.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tend.C:
				guard("websub tending", nil, websub_tend)
			}
		}
	}()
	poll := time.NewTicker(websub_poll)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
		case <-websub_wakeup:
		}
		websub_work()
	}
}

// websub_tend is the hourly round of websub_manager. A delivery queued a day
// ago is given up, as is an edition no delivery has waited for since an hour;
// a failing one a publish queued again keeps the day of its first.
func websub_tend() {
	if !networks_development {
		return
	}
	db := networks_database()
	t := now()
	db.exec("delete from subscribers where expires<?", t)
	db.exec("delete from dispatches where created<?", t-24*3600)
	db.exec("delete from editions where created<? and not exists (select 1 from dispatches where edition=editions.id)", t-3600)
	db.exec("delete from websub where state='leaving' and asked<?", t-24*3600)
	db.exec("update websub set state='failed' where state='pending' and attempts>=5")
	renewing, _ := db.rows("select id from websub where (state='active' and expires<?) or (state='pending' and asked<?)", t+24*3600, t-3600)
	for _, row := range renewing {
		db.exec("update websub set state='pending' where id=?", row_string(row, "id"))
		websub_subscribe(row_string(row, "id"))
	}
}

// === Starlark API ===

var api_websub = sls.FromStringDict(sl.String("mochi.websub"), sl.StringDict{
	"get":         sl.NewBuiltin("mochi.websub.get", api_websub_get),
	"hub":         sl.NewBuiltin("mochi.websub.hub", api_websub_hub),
	"publish":     sl.NewBuiltin("mochi.websub.publish", api_websub_publish),
	"subscribe":   sl.NewBuiltin("mochi.websub.subscribe", api_websub_subscribe),
	"unsubscribe": sl.NewBuiltin("mochi.websub.unsubscribe", api_websub_unsubscribe),
})

// websub_calling is the user and app a call is made for.
func websub_calling(t *sl.Thread) (*User, *App) {
	user, _ := principal_storage(t)
	a, _ := t.Local("app").(*App)
	return user, a
}

// mochi.websub.subscribe(source, topic, hub) -> bool: Subscribe a source of
// the app's to a web feed through the hub the feed names, so the hub's pushes
// call the app's websub/notify function with the source; answers whether the
// subscription is asked for or held. A source already subscribed to the same
// topic at the same hub stays as it is; one that moves to another lets the
// old subscription go. The hub reaches the callback on the domain of the
// user's hosted account, else on the public URL the owner set. False where
// there is neither, or a hub refused the same subscription within the day
func api_websub_subscribe(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var source, topic, hub string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "source", &source, "topic", &topic, "hub", &hub); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, a := websub_calling(t)
	if user == nil || a == nil {
		return sl_error(fn, "no user")
	}
	if !websub_declares(user, a, "websub/notify") {
		return sl_error(fn, "the app declares no websub/notify function")
	}
	if source == "" || !websub_web(topic) || !websub_web(hub) {
		return sl_error(fn, "invalid source, topic or hub")
	}
	if !networks_development || websub_base(user) == "" {
		return sl.False, nil
	}
	db := networks_database()
	if row, _ := db.row("select * from websub where user=? and app=? and source=?", user.UID, a.id, source); row != nil {
		state := row_string(row, "state")
		if row_string(row, "topic") == topic && row_string(row, "hub") == hub {
			switch {
			case state == "pending" || state == "active":
				return sl.True, nil
			case state == "failed" && row_int(row, "asked") > now()-24*3600:
				return sl.False, nil
			case state == "denied":
				return sl.False, nil
			}
		}
		db.exec("delete from websub where id=?", row_string(row, "id"))
		if state == "active" || state == "pending" {
			go guard("websub unsubscribe", nil, func() { websub_ask(row, "unsubscribe") })
		}
	}
	id := random_alphanumeric(32)
	db.exec("insert into websub (id, user, app, source, topic, hub, secret, state, created) values (?, ?, ?, ?, ?, ?, ?, 'pending', ?)", id, user.UID, a.id, source, topic, hub, random_alphanumeric(40), now())
	go guard("websub subscribe", nil, func() { websub_subscribe(id) })
	return sl.True, nil
}

// mochi.websub.unsubscribe(source) -> None: End a source's subscription,
// telling its hub
func api_websub_unsubscribe(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var source string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "source", &source); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, a := websub_calling(t)
	if user == nil || a == nil {
		return sl_error(fn, "no user")
	}
	db := networks_database()
	row, _ := db.row("select * from websub where user=? and app=? and source=?", user.UID, a.id, source)
	if row == nil {
		return sl.None, nil
	}
	state := row_string(row, "state")
	if state != "active" && state != "pending" {
		db.exec("delete from websub where id=?", row_string(row, "id"))
		return sl.None, nil
	}
	db.exec("update websub set state='leaving', asked=? where id=?", now(), row_string(row, "id"))
	go guard("websub unsubscribe", nil, func() {
		if err := websub_ask(row, "unsubscribe"); err != nil {
			db.exec_bg("websub unsubscribe", "delete from websub where id=?", row_string(row, "id"))
		}
	})
	return sl.None, nil
}

// mochi.websub.get(source) -> dict: A source's subscription as {topic, hub,
// state, expires}, its state pending, active, leaving, failed or denied, or
// None
func api_websub_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var source string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "source", &source); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, a := websub_calling(t)
	if user == nil || a == nil {
		return sl_error(fn, "no user")
	}
	row, _ := networks_database().row("select topic, hub, state, expires from websub where user=? and app=? and source=?", user.UID, a.id, source)
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(row), nil
}

// mochi.websub.hub(topic, key) -> string: Name a web feed the app serves as a
// topic this server's hub publishes, under a key of the app's own, and answer
// the hub's address for the feed to name, on the topic's own domain, or on
// the public URL the owner set where it names that domain; "" while the
// development switch is off. The topic must be an address on a domain this
// server serves, or on the host of the public URL the owner set. The hub asks
// the app's websub/topic function whether the topic is still published before
// it takes a subscription, and its websub/content function for the document
func api_websub_hub(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var topic, key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "topic", &topic, "key", &key); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, a := websub_calling(t)
	if user == nil || a == nil {
		return sl_error(fn, "no user")
	}
	if !websub_declares(user, a, "websub/topic", "websub/content") {
		return sl_error(fn, "the app declares no websub/topic and websub/content functions")
	}
	if !websub_web(topic) || key == "" {
		return sl_error(fn, "invalid topic or key")
	}
	if !networks_development {
		return sl.String(""), nil
	}
	u, _ := url.Parse(topic)
	host := strings.ToLower(u.Hostname())
	if host == "" || (!domain_served(host) && server_public_setting(host) == "") {
		return sl_error(fn, "the topic is not on this server")
	}
	base := server_public_url(host)
	db := networks_database()
	if row, _ := db.row("select user, app from topics where topic=?", topic); row != nil && (row_string(row, "user") != user.UID || row_string(row, "app") != a.id) {
		return sl_error(fn, "the topic is another's")
	}
	db.exec("insert into topics (topic, user, app, key, created) values (?, ?, ?, ?, ?) on conflict(topic) do update set key=excluded.key", topic, user.UID, a.id, key, now())
	return sl.String(base + "/websub"), nil
}

// mochi.websub.publish(key) -> int: Tell the subscribers of the app's topics
// under a key that they have changed: shortly after, the hub asks the app's
// websub/content function for each one's document and sends it to them.
// Answers how many topics are announced
func api_websub_publish(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key); err != nil {
		return sl_error(fn, "%v", err)
	}
	user, a := websub_calling(t)
	if user == nil || a == nil {
		return sl_error(fn, "no user")
	}
	if !networks_development {
		return sl.MakeInt(0), nil
	}
	rows, _ := networks_database().rows("select topic from topics where user=? and app=? and key=?", user.UID, a.id, key)
	for _, row := range rows {
		websub_announce(row_string(row, "topic"))
	}
	return sl.MakeInt(len(rows)), nil
}
