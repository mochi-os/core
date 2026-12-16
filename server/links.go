// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP server links
//
// Stanzas for an address on another server go over a link to it: a stream
// from one of this server's domains to that server's, found by its SRV
// records or on port 5269, secured by TLS with its certificate checked for the
// domain, and authenticated by dialback (XEP-0220, keys as XEP-0185 makes
// them). A link carries stanzas one way; the other server opens its own to
// send this way, and that link is authenticated by asking this server's link
// to it whether the key it gave is one the other server made. A stanza on an
// incoming link is taken only from the domain the link was authenticated for,
// to the domain it was opened to.
//
// A link opens when something is to be sent and closes after ten idle
// minutes. What waits while it opens goes once it is authenticated; where the
// other server cannot be reached or refuses the link, what waits is answered
// with an error to whoever sent it, and for a while after a failure new
// stanzas are answered so at once rather than waiting on a server that is
// down.

package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mellium.im/xmpp/jid"
)

const xmpp_ns_dialback_feature = "urn:xmpp:features:dialback"

// How long a link may stay idle, how much longer a link in waits for the
// other server to say something before giving it up, and the longest wait
// before a failed link out is tried again.
var (
	xmpp_link_idle    = 10 * time.Minute
	xmpp_link_grace   = time.Minute
	xmpp_link_backoff = time.Hour
)

// xmpp_confirm_timeout is how long xmpp_confirmed waits for the other server
// to answer: long enough for a link to open and authenticate first.
var xmpp_confirm_timeout = xmpp_negotiate_timeout + xmpp_query_timeout

// xmpp_tables lays the server-wide XMPP database, for db_create: the secret
// dialback keys are made with, the files hosted accounts' clients upload,
// which anyone fetches by their address, and the room service's rooms, their
// affiliations, their history and who from other servers is in them. A
// change here is also a new db_upgrade_N step; db_upgrade_18 keeps a copy of
// this as it was, and db_upgrade_59 gives the rooms their makers.
func xmpp_tables(db *DB) {
	db.exec("create table if not exists secrets (name text not null primary key, value text not null)")
	db.exec("create table if not exists uploads (id text not null primary key, user text not null, account text not null default '', domain text not null, name text not null, type text not null, size integer not null, token text not null default '', created integer not null, stored integer not null default 0)")
	db.exec("create table if not exists conferences (address text not null primary key, name text not null default '', description text not null default '', subject text not null default '', subjector text not null default '', persistent integer not null default 0, members integer not null default 0, public integer not null default 0, moderated integer not null default 0, open integer not null default 0, invite integer not null default 0, whois text not null default 'moderators', history integer not null default 20, locked integer not null default 0, created integer not null, updated integer not null, maker text not null default '')")
	db.exec("create table if not exists affiliations (room text not null, address text not null, affiliation text not null, nick text not null default '', primary key (room, address))")
	db.exec("create table if not exists chatlog (id integer primary key autoincrement, room text not null, archive text not null, nick text not null, sender text not null default '', stanza text not null, created integer not null)")
	db.exec("create index if not exists chatlog_room on chatlog(room, id)")
	db.exec("create unique index if not exists chatlog_archive on chatlog(room, archive)")
	db.exec("create table if not exists occupants (room text not null, address text not null, nick text not null, bare text not null, role text not null, presence text not null default '', primary key (room, address))")
}

// xmpp_hosted is every hosted XMPP account on this server, of the users with
// one who are not quiet.
func xmpp_hosted() []*xmpp_account {
	rows, _ := networks_database().rows("select distinct user from actors where network='xmpp' and deleted=0")
	var out []*xmpp_account
	for _, row := range rows {
		user := user_by_uid(row_string(row, "user"))
		if user == nil || user_quiet(user) {
			continue
		}
		for _, account := range accounts_hosted(user, "xmpp") {
			if a := xmpp_hosted_of(user, account); a != nil {
				out = append(out, a)
			}
		}
	}
	return out
}

// xmpp_secret is the server's secret for dialback keys, made on first use.
func xmpp_secret() string {
	db := networks_database()
	if row, _ := db.row("select value from secrets where name='dialback'"); row != nil {
		return row_string(row, "value")
	}
	db.exec("insert or ignore into secrets (name, value) values ('dialback', ?)", random_alphanumeric(48))
	row, _ := db.row("select value from secrets where name='dialback'")
	return row_string(row, "value")
}

// xmpp_local reports whether this server answers for a domain on XMPP: one
// with hosted XMPP accounts, which its notices come from, or the room service
// of one.
func xmpp_local(domain string) bool {
	return xmpp_served(domain) || xmpp_room_base(domain) != ""
}

// xmpp_served reports whether a domain is one with hosted XMPP accounts.
func xmpp_served(domain string) bool {
	domain = strings.ToLower(domain)
	if domain == "" || !network_enabled("xmpp") {
		return false
	}
	found, _ := networks_database().exists("select 1 from actors where network='xmpp' and domain=? and deleted=0", domain)
	return found
}

// xmpp_sending reports whether this server sends from a domain over its links,
// and answers the other servers' checks of what it sends: one it answers for,
// or one whose accounts have gone with changes to their subscriptions queued
// while it was served, until they have gone out.
func xmpp_sending(domain string) bool {
	if xmpp_local(domain) {
		return true
	}
	domain = strings.ToLower(domain)
	if domain == "" || !network_enabled("xmpp") {
		return false
	}
	found, _ := networks_database().exists("select 1 from actors where network='xmpp' and domain=? and exists (select 1 from deliveries where network='xmpp' and account=actors.id)", domain)
	return found
}

// xmpp_dialback_key is the key the originating domain gives the receiving one
// on a stream, which only this server can make again (XEP-0185).
func xmpp_dialback_key(receiving string, originating string, id string) string {
	secret := sha256.Sum256([]byte(xmpp_secret()))
	m := hmac.New(sha256.New, secret[:])
	m.Write([]byte(strings.ToLower(receiving) + " " + strings.ToLower(originating) + " " + id))
	return hex.EncodeToString(m.Sum(nil))
}

// xmpp_server_dial opens the connection to a domain's server: the hosts its
// SRV records name in their order, else the domain itself on port 5269, each
// address checked as every outbound request's is. A variable so tests can
// connect to a server of their own.
var xmpp_server_dial = func(ctx context.Context, domain string) (net.Conn, error) {
	dialer := net.Dialer{
		Timeout: 10 * time.Second,
		Control: func(network string, address string, _ syscall.RawConn) error {
			return url_address_allowed(address)
		},
	}
	var targets []string
	if _, records, err := net.DefaultResolver.LookupSRV(ctx, "xmpp-server", "tcp", domain); err == nil {
		for _, r := range records {
			if r.Target != "." {
				targets = append(targets, net.JoinHostPort(strings.TrimSuffix(r.Target, "."), strconv.Itoa(int(r.Port))))
			}
		}
	}
	if len(targets) == 0 {
		targets = []string{net.JoinHostPort(domain, "5269")}
	}
	var last error
	for _, target := range targets {
		conn, err := dialer.DialContext(ctx, "tcp", target)
		if err == nil {
			return conn, nil
		}
		last = err
	}
	return nil, last
}

// === Links out ===

// An xmpp_peer is a link from one of this server's domains to another
// server's: its stream once open, whether the other server has accepted it,
// the stanzas waiting for it, the dialback checks asked on it, and whether it
// has been shut, as a link opened for a check alone is once it is done.
type xmpp_peer struct {
	local    string
	remote   string
	lock     sync.Mutex
	conn     *xmpp_conn
	ready    bool
	running  bool
	shut     bool
	waiting  []string
	checks   map[string]chan bool
	failures int
	retry    time.Time
	wake     chan struct{}
}

var (
	xmpp_peers      = map[string]*xmpp_peer{}
	xmpp_peers_lock sync.Mutex
)

// xmpp_running counts the streams served, the links running and the work
// queued for the apps, which a test waits for before its databases go and
// the settings they read are put back.
var xmpp_running sync.WaitGroup

// xmpp_peer_key is the key the link between two domains is kept under.
func xmpp_peer_key(local string, remote string) string {
	return strings.ToLower(local) + " " + strings.ToLower(remote)
}

// xmpp_peer_new is a link from a domain of this server's to another's, not
// yet kept or opened.
func xmpp_peer_new(local string, remote string) *xmpp_peer {
	return &xmpp_peer{local: strings.ToLower(local), remote: strings.ToLower(remote), checks: map[string]chan bool{}, wake: make(chan struct{}, 1)}
}

// xmpp_peer_of is the link from a domain of this server's to another's.
func xmpp_peer_of(local string, remote string) *xmpp_peer {
	key := xmpp_peer_key(local, remote)
	xmpp_peers_lock.Lock()
	defer xmpp_peers_lock.Unlock()
	l := xmpp_peers[key]
	if l == nil {
		l = xmpp_peer_new(local, remote)
		xmpp_peers[key] = l
	}
	return l
}

// xmpp_send_remote sends a stanza to another server over the link from the
// sender's domain, refusing a domain the owner blocks.
func xmpp_send_remote(s *xmpp_stanza, from jid.JID, to jid.JID) {
	xmpp_send_together([]*xmpp_stanza{s}, from, to)
}

// xmpp_send_together sends stanzas, each with its from and to set, over the
// link from one domain of this server's to another server's, written as one,
// so all go on one connection or none does.
func xmpp_send_together(stanzas []*xmpp_stanza, from jid.JID, to jid.JID) {
	if err := host_allowed(nil, "xmpp", to.Domainpart()); err != nil {
		for _, s := range stanzas {
			xmpp_bounce(s, "service-unavailable")
		}
		return
	}
	l := xmpp_peer_of(from.Domainpart(), to.Domainpart())
	var text strings.Builder
	for _, s := range stanzas {
		text.WriteString(s.text(xmpp_ns_server))
	}
	l.lock.Lock()
	if !l.running && time.Now().Before(l.retry) {
		l.lock.Unlock()
		for _, s := range stanzas {
			xmpp_bounce(s, "remote-server-timeout")
		}
		return
	}
	l.waiting = append(l.waiting, text.String())
	start := !l.running
	l.running = true
	l.lock.Unlock()
	if start {
		xmpp_running.Add(1)
		go l.run()
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// xmpp_confirmed sends a stanza to another server with a ping after it, the two
// written as one over the link between the domains, and reports whether the
// other server answered the ping. A link takes its stanzas in order, so an
// answer, whatever it says, shows the stanza arrived; sent apart, the stanza
// could go into a connection the other server had closed and the ping on the
// next one. An error this server made for a link that is down or failing
// shows nothing of the kind.
func xmpp_confirmed(s *xmpp_stanza, from jid.JID, to jid.JID) bool {
	id := "confirm-" + uid()
	answer := make(chan *xmpp_stanza, 1)
	xmpp_asks_lock.Lock()
	xmpp_asks[id] = answer
	xmpp_asks_lock.Unlock()
	defer func() {
		xmpp_asks_lock.Lock()
		delete(xmpp_asks, id)
		xmpp_asks_lock.Unlock()
	}()
	s.set("from", from.String())
	s.set("to", to.String())
	ping := xmpp_make("iq", `<ping xmlns="`+xmpp_ns_ping+`"/>`, "type", "get", "id", id, "from", from.Domain().String(), "to", to.Domain().String())
	xmpp_send_together([]*xmpp_stanza{s, ping}, from, to)
	select {
	case s := <-answer:
		if s.get("type") == "error" {
			switch xmpp_condition(s) {
			case "remote-server-not-found", "remote-server-timeout":
				return false
			}
		}
		return true
	case <-time.After(xmpp_confirm_timeout):
		return false
	}
}

// delivery_xmpp sends a row of the delivery queue's XMPP network, a change to
// a subscription (xmpp_subscription_send), and keeps it until the contact's
// server has answered the ping that follows it.
func delivery_xmpp(db *DB, d *delivery) delivery_outcome {
	// A worker sends the rows it claimed; one a later change to the same side
	// replaced since is gone, and is not sent.
	if found, _ := db.exists("select 1 from deliveries where id=?", d.ID); !found {
		return delivery_dropped
	}
	s, err := xmpp_parse(d.Body)
	if err != nil {
		db.exec_bg("delivery", "delete from deliveries where id=?", d.ID)
		return delivery_dropped
	}
	from, err := jid.Parse(s.get("from"))
	to, err2 := jid.Parse(s.get("to"))
	if err != nil || err2 != nil {
		db.exec_bg("delivery", "delete from deliveries where id=?", d.ID)
		return delivery_dropped
	}
	if !network_enabled("xmpp") {
		delivery_defer(db, d.ID, now()+3600)
		return delivery_deferred
	}
	// A change queued while its domain was served goes out though the
	// account, and with it the domain, has gone since.
	if !xmpp_sending(from.Domainpart()) || host_allowed(nil, "xmpp", to.Domainpart()) != nil {
		debug("Delivery to %s dropped: %s is not served here, or is blocked", d.Address, from.Domainpart())
		db.exec_bg("delivery", "delete from deliveries where id=?", d.ID)
		return delivery_dropped
	}
	if xmpp_local(to.Domainpart()) {
		// A domain this server has come to serve since: told at once.
		xmpp_route(s, from, to)
	} else if !xmpp_confirmed(s, from, to) {
		return delivery_failed_attempt(db, d, to.Domainpart()+" did not answer")
	}
	db.exec_bg("delivery", "delete from deliveries where id=?", d.ID)
	delivery_host_alive(d.Host)
	delivery_sent.Add(1)
	// An approval is followed by the account's presence, now the contact's
	// server has it (RFC 6121 3.1.5): sent before it, the presence is dropped
	// there as from someone the contact does not see.
	// Only while the contact may still see it: the account may have taken the
	// approval back while it was on its way.
	if s.get("type") == "subscribed" {
		if a := xmpp_account_of(from); a != nil {
			address := strings.ToLower(to.Bare().String())
			item := xmpp_roster_item(a, address)
			_, friend := xmpp_friends(a)[address]
			if friend || (item != nil && (item.subscription == "from" || item.subscription == "both")) {
				xmpp_presence_send(a, to)
			}
		}
	}
	return delivery_success
}

// xmpp_bounce answers a stanza that could not be sent with an error to its
// sender, routed as any stanza is.
func xmpp_bounce(s *xmpp_stanza, condition string) {
	reply := xmpp_failure(s, condition, "cancel", "")
	if reply == nil || s.name == "presence" {
		return
	}
	from, err := jid.Parse(reply.get("from"))
	to, err2 := jid.Parse(reply.get("to"))
	if err != nil || err2 != nil || !xmpp_local(to.Domainpart()) {
		return
	}
	xmpp_deliver(reply, from, to)
}

// run opens the link, authenticates it, and writes what waits until it has
// been idle too long or fails. A failure answers what waits with an error and
// holds new stanzas off for a backoff; what came as the link closed cleanly
// opens it again.
func (l *xmpp_peer) run() {
	defer xmpp_running.Done()
	for {
		// A link whose serving panics has failed, and is opened again after
		// the wait a failure brings.
		var err error
		guard("XMPP link", func() { err = fmt.Errorf("the link failed") }, func() { err = l.serve() })
		l.lock.Lock()
		l.ready = false
		l.conn = nil
		for id, check := range l.checks {
			close(check)
			delete(l.checks, id)
		}
		if err == nil && len(l.waiting) > 0 {
			l.lock.Unlock()
			continue
		}
		waiting := l.waiting
		l.waiting = nil
		l.running = false
		if err != nil {
			l.failures++
			wait := min(time.Duration(1<<min(l.failures, 10))*15*time.Second, xmpp_link_backoff)
			l.retry = time.Now().Add(wait)
			info("XMPP link %s to %s failed: %v; retrying after %v", l.local, l.remote, err, wait)
		}
		l.lock.Unlock()
		guard("XMPP link bounce", nil, func() {
			for _, text := range waiting {
				for _, s := range xmpp_parse_all(text) {
					xmpp_bounce(s, "remote-server-not-found")
				}
			}
		})
		return
	}
}

// xmpp_parse reads a stanza from text.
func xmpp_parse(text string) (*xmpp_stanza, error) {
	x := &xmpp_conn{maximum: len(text) + 1}
	x.limited = &xmpp_limited{r: strings.NewReader(text), left: len(text) + 1}
	x.buffer = bufio.NewReader(x.limited)
	x.restart()
	return x.next()
}

// xmpp_parse_all reads every stanza in text, as a link's waiting entry holds
// those sent together.
func xmpp_parse_all(text string) []*xmpp_stanza {
	x := &xmpp_conn{maximum: len(text) + 1}
	x.limited = &xmpp_limited{r: strings.NewReader(text), left: len(text) + 1}
	x.buffer = bufio.NewReader(x.limited)
	x.restart()
	var out []*xmpp_stanza
	for {
		s, err := x.next()
		if err != nil {
			return out
		}
		out = append(out, s)
	}
}

// serve is the link's life: open, authenticate, write what waits.
func (l *xmpp_peer) serve() error {
	ctx, cancel := context.WithTimeout(context.Background(), xmpp_negotiate_timeout)
	defer cancel()
	conn, err := xmpp_server_dial(ctx, l.remote)
	if err != nil {
		return fmt.Errorf("the server could not be reached: %v", err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(xmpp_negotiate_timeout))
	x := xmpp_conn_new(conn, xmpp_stanza_server)
	features, err := l.begin(x)
	if err != nil {
		return err
	}
	if !strings.Contains(features, `<starttls`) {
		return fmt.Errorf("the server does not offer TLS")
	}
	x.write(`<starttls xmlns="` + xmpp_ns_tls + `"/>`)
	if s, err := x.next(); err != nil || s.name != "proceed" {
		return fmt.Errorf("the server refused TLS")
	}
	secured := tls.Client(conn, &tls.Config{ServerName: l.remote, RootCAs: xmpp_roots, MinVersion: tls.VersionTLS12})
	if err := secured.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("TLS: %v", err)
	}
	secured.SetDeadline(time.Now().Add(xmpp_negotiate_timeout))
	x = xmpp_conn_new(secured, xmpp_stanza_server)
	if _, err := l.begin(x); err != nil {
		return err
	}
	// The stream is open: dialback checks may go on it from now, while it
	// authenticates itself. A link shut meanwhile goes no further.
	l.lock.Lock()
	if l.shut {
		l.lock.Unlock()
		return nil
	}
	l.conn = x
	l.lock.Unlock()
	x.write(`<db:result from="` + xmpp_escape(l.local) + `" to="` + xmpp_escape(l.remote) + `">` + xmpp_dialback_key(l.remote, l.local, x.id) + `</db:result>`)
	failed := make(chan error, 1)
	// The reader is guarded: a panic fails the link, to be opened again.
	go guard("XMPP link reader", func() { failed <- fmt.Errorf("the link failed") }, func() {
		for {
			// The other server sends nothing on this link once it has accepted
			// it: its own stanzas come on a link of its own. A deadline on a
			// quiet link in use failed it every eleven minutes, and for the
			// backoff after, what was sent to that server was refused or lost.
			// It is held open until it is idle, and TCP's keepalive finds a
			// peer that has gone.
			l.lock.Lock()
			ready := l.ready
			l.lock.Unlock()
			if ready {
				secured.SetReadDeadline(time.Time{})
			} else {
				secured.SetReadDeadline(time.Now().Add(xmpp_negotiate_timeout))
			}
			s, err := x.next()
			if err != nil {
				xmpp_refuse(x, err)
				failed <- err
				return
			}
			if s.space != xmpp_ns_dialback {
				continue
			}
			switch s.name {
			case "result":
				if s.get("type") != "valid" {
					failed <- fmt.Errorf("the server refused dialback")
					return
				}
				l.lock.Lock()
				l.ready = true
				l.failures = 0
				l.lock.Unlock()
				select {
				case l.wake <- struct{}{}:
				default:
				}
			case "verify":
				l.lock.Lock()
				check := l.checks[s.get("id")]
				delete(l.checks, s.get("id"))
				l.lock.Unlock()
				if check != nil {
					check <- s.get("type") == "valid"
				}
			}
		}
	})
	idle := time.NewTimer(xmpp_link_idle)
	defer idle.Stop()
	deadline := time.NewTimer(xmpp_negotiate_timeout)
	defer deadline.Stop()
	for {
		select {
		case err := <-failed:
			l.lock.Lock()
			ready, shut := l.ready, l.shut
			l.lock.Unlock()
			if shut || (ready && errors.Is(err, io.EOF)) {
				return nil
			}
			return err
		case <-deadline.C:
			l.lock.Lock()
			ready := l.ready
			l.lock.Unlock()
			if !ready {
				return fmt.Errorf("dialback was not answered")
			}
		case <-idle.C:
			l.lock.Lock()
			if len(l.waiting) == 0 && len(l.checks) == 0 {
				l.lock.Unlock()
				x.close()
				return nil
			}
			l.lock.Unlock()
			idle.Reset(xmpp_link_idle)
		case <-l.wake:
			l.lock.Lock()
			if !l.ready {
				l.lock.Unlock()
				continue
			}
			waiting := l.waiting
			l.waiting = nil
			l.lock.Unlock()
			for _, text := range waiting {
				if err := x.write(text); err != nil {
					l.lock.Lock()
					l.waiting = append(waiting, l.waiting...)
					l.lock.Unlock()
					return err
				}
			}
			idle.Reset(xmpp_link_idle)
		}
	}
}

// begin opens the link's stream and reads the other server's header and
// features, keeping the stream's id.
func (l *xmpp_peer) begin(x *xmpp_conn) (string, error) {
	if err := x.open(xmpp_ns_server, l.local, l.remote, ""); err != nil {
		return "", err
	}
	attrs, err := x.header()
	if err != nil {
		return "", fmt.Errorf("no stream: %v", err)
	}
	if attrs["xmlns"] != xmpp_ns_server {
		return "", fmt.Errorf("not a server stream")
	}
	x.id = attrs["id"]
	if x.id == "" {
		return "", fmt.Errorf("the stream has no id")
	}
	s, err := x.next()
	if err != nil {
		return "", fmt.Errorf("no features: %v", err)
	}
	if s.space != xmpp_ns_stream || s.name != "features" {
		return "", fmt.Errorf("no features")
	}
	return s.inner, nil
}

// xmpp_dialback_check asks the server a domain is on, over this server's link
// to it, whether a key given on a stream is one it made, and answers whether
// it is. The link opens for the asking where it is not open. Where no link to
// the domain is kept, one is opened for the check alone, and kept only once
// the other server has answered that the key is its own: a stream claiming
// domains that do not answer so leaves nothing behind.
func xmpp_dialback_check(local string, remote string, id string, key string) bool {
	name := xmpp_peer_key(local, remote)
	xmpp_peers_lock.Lock()
	l := xmpp_peers[name]
	xmpp_peers_lock.Unlock()
	if l != nil {
		return l.check(id, key)
	}
	l = xmpp_peer_new(local, remote)
	valid := l.check(id, key)
	kept := false
	if valid {
		xmpp_peers_lock.Lock()
		if xmpp_peers[name] == nil {
			xmpp_peers[name] = l
			kept = true
		}
		xmpp_peers_lock.Unlock()
	}
	if !kept {
		l.close()
	}
	return valid
}

// close shuts a link no one is to use: its stream, or the one it would open.
func (l *xmpp_peer) close() {
	l.lock.Lock()
	l.shut = true
	conn := l.conn
	l.lock.Unlock()
	if conn != nil {
		conn.conn.Close()
	}
}

// check asks over the link whether a key given on a stream is one the other
// server made.
func (l *xmpp_peer) check(id string, key string) bool {
	local, remote := l.local, l.remote
	l.lock.Lock()
	if !l.running {
		if time.Now().Before(l.retry) {
			l.lock.Unlock()
			return false
		}
		l.running = true
		xmpp_running.Add(1)
		go l.run()
	}
	check := make(chan bool, 1)
	l.checks[id] = check
	l.lock.Unlock()
	deadline := time.Now().Add(xmpp_negotiate_timeout)
	sent := false
	for time.Now().Before(deadline) {
		if !sent {
			l.lock.Lock()
			conn := l.conn
			l.lock.Unlock()
			if conn != nil {
				conn.write(`<db:verify from="` + xmpp_escape(local) + `" to="` + xmpp_escape(remote) + `" id="` + xmpp_escape(id) + `">` + xmpp_escape(key) + `</db:verify>`)
				sent = true
			}
		}
		select {
		case valid, ok := <-check:
			return ok && valid
		case <-time.After(50 * time.Millisecond):
		}
	}
	l.lock.Lock()
	delete(l.checks, id)
	l.lock.Unlock()
	return false
}

// === Links in ===

// The most domains a link in may claim, and the checks of them one address may
// ask for in a minute.
var (
	xmpp_claims_maximum = 10
	rate_limit_dialback = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 30, window: 60}
)

// An xmpp_claim is a link's claim to send from a domain: the domain of this
// server's it sends to, the domain, and the key it gave on its stream.
type xmpp_claim struct {
	local  string
	remote string
	key    string
}

// xmpp_domain_named reports whether a name has the shape of a domain: at most
// 253 bytes, each of its labels at least one and at most 63.
func xmpp_domain_named(name string) bool {
	if name == "" || len(name) > 253 {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
	}
	return true
}

// xmpp_server_serve takes a link another server opens: TLS, then dialback,
// then the stanzas it carries, each from a domain the link was authenticated
// for. Until a domain is authenticated the stream holds its place among those
// not yet signed in, may send no more than a client's stanza at once, and has
// the negotiation's time to claim one and the check's to have it checked.
// The domains it claims are checked one at a time, each a domain of another
// server, and a stream claiming too many or checking too often is ended.
func xmpp_server_serve(conn net.Conn, admission *xmpp_admission) {
	defer conn.Close()
	defer admission.release()
	address, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
	conn.SetDeadline(time.Now().Add(xmpp_negotiate_timeout))
	x := xmpp_conn_new(conn, xmpp_stanza_client)
	secure := false
	local := ""
	var lock sync.Mutex
	authenticated := map[string]bool{}
	claimed := map[string]bool{}
	for {
		attrs, err := x.header()
		if err != nil {
			return
		}
		to := strings.ToLower(attrs["to"])
		if local == "" {
			local = to
		}
		x.id = uid()
		x.open(xmpp_ns_server, local, attrs["from"], x.id)
		if attrs["xmlns"] != xmpp_ns_server {
			x.fail("invalid-namespace")
			return
		}
		if to != local || !xmpp_sending(local) {
			x.fail("host-unknown")
			return
		}
		if !secure {
			x.write(`<stream:features><starttls xmlns="` + xmpp_ns_tls + `"><required/></starttls></stream:features>`)
			s, err := x.next()
			if err != nil || s.space != xmpp_ns_tls || s.name != "starttls" {
				x.write(`<failure xmlns="` + xmpp_ns_tls + `"/></stream:stream>`)
				return
			}
			x.write(`<proceed xmlns="` + xmpp_ns_tls + `"/>`)
			if err := x.secure(local); err != nil {
				return
			}
			secure = true
			continue
		}
		x.write(`<stream:features><dialback xmlns="` + xmpp_ns_dialback_feature + `"><errors/></dialback></stream:features>`)
		break
	}
	// The checks wait on other links, so the stream is read meanwhile; they
	// are made in turn, one at a time. A check that panics ends the stream.
	checks := make(chan xmpp_claim, xmpp_claims_maximum)
	defer close(checks)
	id := x.id
	go guard("XMPP dialback checks", func() { conn.Close() }, func() {
		for c := range checks {
			valid := xmpp_dialback_check(c.local, c.remote, id, c.key)
			answer := "invalid"
			if valid {
				answer = "valid"
				lock.Lock()
				authenticated[c.local+" "+c.remote] = true
				lock.Unlock()
				admission.release()
			}
			x.write(`<db:result from="` + xmpp_escape(c.local) + `" to="` + xmpp_escape(c.remote) + `" type="` + answer + `"/>`)
		}
	})
	limit := time.Now().Add(2 * xmpp_negotiate_timeout)
	for {
		lock.Lock()
		proven := len(authenticated) > 0
		lock.Unlock()
		if proven {
			x.maximum = xmpp_stanza_server
			x.conn.SetReadDeadline(time.Now().Add(xmpp_link_idle + xmpp_link_grace))
		} else {
			x.conn.SetReadDeadline(limit)
		}
		x.conn.SetWriteDeadline(time.Time{})
		s, err := x.next()
		if err != nil {
			xmpp_refuse(x, err)
			return
		}
		// A link open when the owner switches XMPP off carries nothing more.
		if !network_enabled("xmpp") {
			x.fail("system-shutdown")
			return
		}
		switch {
		case s.space == xmpp_ns_dialback && s.name == "result":
			to := strings.ToLower(s.get("to"))
			from := ""
			if domain, err := jid.Parse(s.get("from")); err == nil && domain.Localpart() == "" && domain.Resourcepart() == "" {
				from = strings.ToLower(domain.Domainpart())
			}
			if from == "" || !xmpp_domain_named(from) || xmpp_local(from) || !xmpp_sending(to) || host_allowed(nil, "xmpp", from) != nil {
				x.write(`<db:result from="` + xmpp_escape(to) + `" to="` + xmpp_escape(s.get("from")) + `" type="invalid"/>`)
				continue
			}
			many := !claimed[to+" "+from] && len(claimed) >= xmpp_claims_maximum
			claimed[to+" "+from] = true
			if many || !rate_limit_dialback.allow(rate_limit_prefix(address)) {
				x.fail("policy-violation")
				return
			}
			select {
			case checks <- xmpp_claim{local: to, remote: from, key: strings.TrimSpace(s.inner)}:
			default:
				x.fail("policy-violation")
				return
			}
		case s.space == xmpp_ns_dialback && s.name == "verify":
			from, to := strings.ToLower(s.get("from")), strings.ToLower(s.get("to"))
			answer := "invalid"
			if xmpp_sending(to) && hmac.Equal([]byte(strings.TrimSpace(s.inner)), []byte(xmpp_dialback_key(from, to, s.get("id")))) {
				answer = "valid"
			}
			x.write(`<db:verify from="` + xmpp_escape(to) + `" to="` + xmpp_escape(from) + `" id="` + xmpp_escape(s.get("id")) + `" type="` + answer + `"/>`)
		case s.space == xmpp_ns_server && (s.name == "message" || s.name == "presence" || s.name == "iq"):
			from, err := jid.Parse(s.get("from"))
			to, err2 := jid.Parse(s.get("to"))
			if err != nil || err2 != nil {
				if reply := xmpp_failure(s, "jid-malformed", "modify", ""); reply != nil {
					x.write(reply.text(xmpp_ns_server))
				}
				continue
			}
			lock.Lock()
			allowed := authenticated[strings.ToLower(to.Domainpart())+" "+strings.ToLower(from.Domainpart())]
			lock.Unlock()
			if !allowed {
				x.fail("not-authorized")
				return
			}
			// Someone the owner blocks reaches nobody here.
			if from.Localpart() != "" && server_blocked("xmpp:"+strings.ToLower(from.Bare().String())) {
				if s.name != "presence" {
					if reply := xmpp_failure(s, "service-unavailable", "cancel", ""); reply != nil {
						x.write(reply.text(xmpp_ns_server))
					}
				}
				continue
			}
			xmpp_from_server(s, from, to)
		}
	}
}

// === Upkeep ===

// xmpp_links_manager keeps the engine's tables in bounds: messages kept for
// clients that have not come back for thirty days go, as do subscription
// requests the user has not answered in as long, the acceptance rule's
// answers, the addresses written to, pushes no answer came for, upload slots
// never used, and what the rate limits keep. Each pass is guarded: one that
// panics is logged, and the next runs as ever.
func xmpp_links_manager() {
	for range time.Tick(time.Hour) {
		if network_enabled("xmpp") {
			guard("XMPP upkeep", nil, xmpp_links_upkeep)
		}
	}
}

// xmpp_links_upkeep is a pass of xmpp_links_manager. Each account's part is
// its own pass, so one whose database fails is passed over and the accounts
// after it, and the rest of the pass, still run.
func xmpp_links_upkeep() {
	for _, a := range xmpp_hosted() {
		guard("XMPP upkeep of "+a.address.String(), nil, func() { xmpp_account_upkeep(a) })
	}
	xmpp_accepted_prune()
	xmpp_written_prune()
	xmpp_push_prune()
	xmpp_uploads_prune()
	rate_limit_dialback.cleanup()
	rate_limit_subscription_sender.cleanup()
	rate_limit_subscription_domain.cleanup()
	xmpp_peers_lock.Lock()
	defer xmpp_peers_lock.Unlock()
	keys := make([]string, 0, len(xmpp_peers))
	for key := range xmpp_peers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		l := xmpp_peers[key]
		l.lock.Lock()
		if !l.running && time.Now().After(l.retry) && len(l.checks) == 0 {
			delete(xmpp_peers, key)
		}
		l.lock.Unlock()
	}
}

// xmpp_account_upkeep is an account's part of xmpp_links_upkeep: the messages
// kept for its clients past thirty days go, as do the subscription requests
// it has not answered in as long.
func xmpp_account_upkeep(a *xmpp_account) {
	db_user_brief(a.user, "networks").exec_bg("XMPP offline expiry", "delete from offline where account=? and created<?", a.id, now()-30*86400)
	xmpp_pending_expire(a)
}
