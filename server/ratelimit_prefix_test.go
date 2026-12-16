// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// What a per-address limit counts as one address, and what the sign-in limit
// counts at all.

package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestRateLimitPrefix: an IPv6 client is delegated a /64 and can send each
// request from another address of it, so the /64 is the key; IPv4 and
// IPv4-mapped addresses are keyed whole.
func TestRateLimitPrefix(t *testing.T) {
	for _, c := range []struct{ address, want string }{
		{"203.0.113.5", "203.0.113.5"},
		{"::ffff:203.0.113.5", "203.0.113.5"},
		{"2001:db8:1:2:3:4:5:6", "2001:db8:1:2::/64"},
		{"2001:db8:1:2:ffff:ffff:ffff:ffff", "2001:db8:1:2::/64"},
		{"2001:db8:1:3::1", "2001:db8:1:3::/64"},
		{"fe80::1%eth0", "fe80::/64"},
		{"::1", "::/64"},
		{"not an address", "not an address"},
		{"", ""},
	} {
		if got := rate_limit_prefix(c.address); got != c.want {
			t.Errorf("rate_limit_prefix(%q) = %q, want %q", c.address, got, c.want)
		}
	}
}

// prefix_context is a request from one address.
func prefix_context(address string) (*gin.Context, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/totp", nil)
	c.Request.RemoteAddr = net.JoinHostPort(address, "4000")
	return c, w
}

// TestLimitersKeyOnTheSlash64: two addresses of one /64 share every
// per-address budget - requests, requests in flight, the account gate - while
// the audit trail keeps each full address.
func TestLimitersKeyOnTheSlash64(t *testing.T) {
	gin.SetMode(gin.TestMode)
	first, _ := prefix_context("2001:db8:1:2::1")
	second, _ := prefix_context("2001:db8:1:2::2")
	elsewhere, _ := prefix_context("2001:db8:1:3::1")
	if rate_limit_client_key(first) != rate_limit_client_key(second) {
		t.Error("THE POINT: two addresses of one /64 are separate keys")
	}
	if rate_limit_client_key(first) == rate_limit_client_key(elsewhere) {
		t.Error("two /64s share a key")
	}
	if rate_limit_client_ip(first) == rate_limit_client_ip(second) {
		t.Error("the audit address lost the full address")
	}

	saved := rate_limit_api
	rate_limit_api = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() { rate_limit_api = saved })
	request := func(c *gin.Context) int {
		rate_limit_api_middleware(c)
		if c.IsAborted() {
			return c.Writer.Status()
		}
		return http.StatusOK
	}
	if code := request(first); code != http.StatusOK {
		t.Fatalf("CONTROL: the first request: %d", code)
	}
	if code := request(second); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a second address of the /64 had a request budget of its own: %d", code)
	}
	if code := request(elsewhere); code != http.StatusOK {
		t.Errorf("another /64 shared the budget: %d", code)
	}

	// In flight: the count the handler sees is the /64's.
	engine := gin.New()
	engine.Use(rate_limit_flight_middleware)
	during := 0
	engine.POST("/", func(c *gin.Context) {
		rate_limit_flight.lock.Lock()
		during = rate_limit_flight.count["2001:db8:1:2::/64"]
		rate_limit_flight.lock.Unlock()
	})
	if !rate_limit_flight_take("2001:db8:1:2::/64", rate_limit_flight_maximum) {
		t.Fatal("CONTROL: could not count one in flight")
	}
	t.Cleanup(func() { rate_limit_flight_release("2001:db8:1:2::/64") })
	r := httptest.NewRequest("POST", "/", nil)
	r.RemoteAddr = "[2001:db8:1:2::9]:4000"
	engine.ServeHTTP(httptest.NewRecorder(), r)
	if during != 2 {
		t.Errorf("THE POINT: in flight for the /64 during a request from another of its addresses = %d, want 2", during)
	}

	// The account gate's per-address key is the /64's.
	defer account_login.reset(account_key("u-prefix", "2001:db8:1:2::/64"))
	defer account_shared.reset("u-prefix")
	saved_floor, saved_free := account_gate_floor, account_gate_free
	account_gate_floor, account_gate_free = 0, 1_000_000
	defer func() { account_gate_floor, account_gate_free = saved_floor, saved_free }()
	c, _ := prefix_context("2001:db8:1:2::77")
	if !account_gate_guard(c, "u-prefix") {
		t.Fatal("CONTROL: the gate refused")
	}
	account_gate_settle(c, "u-prefix", false)
	if account_login.entries[account_key("u-prefix", "2001:db8:1:2::/64")] == nil {
		t.Error("THE POINT: the account gate keyed one address of a /64 apart from the rest")
	}
}

// prefix_listener hands out connections a test queues, each from the address
// it was given.
type prefix_listener struct {
	connections chan net.Conn
}

func (l *prefix_listener) Accept() (net.Conn, error) {
	connection, ok := <-l.connections
	if !ok {
		return nil, net.ErrClosed
	}
	return connection, nil
}

func (l *prefix_listener) Close() error   { return nil }
func (l *prefix_listener) Addr() net.Addr { return &net.TCPAddr{} }

type prefix_connection struct {
	net.Conn
	remote net.Addr
	closed atomic.Bool
}

func (c *prefix_connection) RemoteAddr() net.Addr { return c.remote }
func (c *prefix_connection) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// TestConnectionShareKeysOnTheSlash64: the share of the connection slots one
// address may hold is the /64's, so its addresses cannot each take a share.
func TestConnectionShareKeysOnTheSlash64(t *testing.T) {
	listener := &prefix_listener{connections: make(chan net.Conn, 4)}
	shared := &web_shared{Listener: listener, share: 1, held: map[string]int{}}
	queue := func(address string) *prefix_connection {
		near, far := net.Pipe()
		t.Cleanup(func() { far.Close() })
		connection := &prefix_connection{Conn: near, remote: &net.TCPAddr{IP: net.ParseIP(address), Port: 4000}}
		listener.connections <- connection
		return connection
	}
	first := queue("2001:db8:1:2::1")
	if accepted, err := shared.Accept(); err != nil || accepted.RemoteAddr() != first.remote {
		t.Fatalf("CONTROL: the first connection was not accepted: %v", err)
	}
	second := queue("2001:db8:1:2::2")
	third := queue("2001:db8:1:3::1")
	accepted, err := shared.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if !second.closed.Load() {
		t.Error("THE POINT: a second address of the /64 took a share of its own")
	}
	if accepted.RemoteAddr() != third.remote {
		t.Error("another /64 was refused a share")
	}
}

// TestLoginLimitCountsFailuresOnly: the sign-in limit charges a request whose
// answer is an error, and only that one: successes, the caller's own sign-ins
// among them, neither use the budget up nor give back what failures spent.
func TestLoginLimitCountsFailuresOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	saved := rate_limit_login
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3, window: 300}
	t.Cleanup(func() { rate_limit_login = saved })
	engine := gin.New()
	engine.POST("/", rate_limit_login_middleware, func(c *gin.Context) {
		if c.Query("fail") != "" {
			c.Status(http.StatusUnauthorized)
			return
		}
		c.Status(http.StatusOK)
	})
	send := func(fail bool) int {
		target := "/"
		if fail {
			target = "/?fail=1"
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, httptest.NewRequest("POST", target, nil))
		return w.Code
	}
	for i := 0; i < 10; i++ {
		if code := send(false); code != http.StatusOK {
			t.Fatalf("THE POINT: success %d was charged: %d", i, code)
		}
	}
	if send(true) != http.StatusUnauthorized || send(true) != http.StatusUnauthorized {
		t.Fatal("CONTROL: the first failures were refused")
	}
	if code := send(false); code != http.StatusOK {
		t.Fatalf("CONTROL: a success between failures: %d", code)
	}
	if code := send(true); code != http.StatusUnauthorized {
		t.Fatalf("THE POINT: the third failure was refused: a success was charged: %d", code)
	}
	if code := send(true); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a success gave back what the failures spent: %d", code)
	}
}

// The sign-in's first step and the code request are charged for every answer:
// a success there is the probe or the mail the limit bounds. They have a limit
// of their own, apart from the failures rate_limit_login counts, so neither
// spends the other's.
func TestLoginChargeCountsSuccesses(t *testing.T) {
	gin.SetMode(gin.TestMode)
	saved, starts := rate_limit_login, rate_limit_starts
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3, window: 300}
	rate_limit_starts = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 5, window: 60}
	t.Cleanup(func() { rate_limit_login, rate_limit_starts = saved, starts })
	engine := gin.New()
	engine.POST("/", rate_limit_login_charge, func(c *gin.Context) { c.Status(http.StatusOK) })
	engine.POST("/verify", rate_limit_login_middleware, func(c *gin.Context) { c.Status(http.StatusUnauthorized) })
	send := func(path string) int {
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		return w.Code
	}
	for i := 0; i < 5; i++ {
		if code := send("/"); code != http.StatusOK {
			t.Fatalf("THE POINT: start %d within its own limit, past the failures' limit: %d", i, code)
		}
	}
	if code := send("/"); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: successes past the limit were not refused: %d", code)
	}
	// The starts spent none of the failures' limit, nor the failures any of
	// the starts'.
	for i := 0; i < 3; i++ {
		if code := send("/verify"); code != http.StatusUnauthorized {
			t.Errorf("THE POINT: wrong code %d after the starts were spent got %d, want 401", i, code)
		}
	}
	if code := send("/verify"); code != http.StatusTooManyRequests {
		t.Errorf("a wrong code past the failures' limit got %d, want 429", code)
	}
	rate_limit_starts = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 5, window: 60}
	if code := send("/"); code != http.StatusOK {
		t.Errorf("THE POINT: a start after the failures were spent got %d, want 200", code)
	}
}

// TestRateLimitDomain: a count kept per domain names the domain as the
// server keeps it, without the port and in lower case, a host under a
// wildcard domain counting as the wildcard; every host the server does not
// serve shares one count, so a request cannot open a new count with each
// name or port it sends. A host with no row is one of those, no domain being
// the server's own.
func TestRateLimitDomain(t *testing.T) {
	test_data_directory(t)
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("insert into domains (domain, verified, created, updated) values ('example.com', 1, 1, 1), ('*.wild.example', 1, 1, 1)")
	for host, want := range map[string]string{
		"example.com":                     "example.com",
		"example.com:1":                   "example.com",
		"EXAMPLE.com:01":                  "example.com",
		"a.wild.example":                  "*.wild.example",
		"b.wild.example:8443":             "*.wild.example",
		"home.example":                    "",
		"home.example:443":                "",
		"unknown.example":                 "",
		"example.com:x:" + "unknown-tail": "",
		strings.Repeat("x", 4096):         "",
	} {
		if got := rate_limit_domain(host); got != want {
			t.Errorf("THE POINT: %.40q counts as %q, want %q", host, got, want)
		}
	}
	if rate_limit_password_key("192.0.2.1", "one.invalid") != rate_limit_password_key("192.0.2.1", "two.invalid") {
		t.Error("THE POINT: two hosts the server does not serve were given counts of their own")
	}
}
