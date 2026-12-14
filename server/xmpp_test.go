// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/xml"
	"errors"
	"log"
	"math/big"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"mellium.im/sasl"
	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"
)

// An xmpp_fake is an XMPP server for one account, reached over a TLS pipe:
// every dial makes a new pipe with a server session on its far end that
// accepts the password given, sends what it was told to and then listens.
type xmpp_fake struct {
	password string
	send     []string
	lock     sync.Mutex
	dials    int
	sessions []*xmpp.Session
	// spoke and ended say, of each session, whether its client has sent
	// the fake anything and whether it has gone.
	spoke    []bool
	ended    []bool
	cert     tls.Certificate
	received []string
	// hearers is the session each received stanza came on, by index.
	hearers []int
	answer  func(stanza string) []string
	past    int
}

// An xmpp_watched is the client's end of a fake connection, counting each
// deadline set long past: mellium's way to interrupt a write, which under TLS
// fails every write after it. Closing sets one at the present.
type xmpp_watched struct {
	net.Conn
	fake *xmpp_fake
}

func (w *xmpp_watched) SetDeadline(t time.Time) error {
	w.fake.passed(t)
	return w.Conn.SetDeadline(t)
}

func (w *xmpp_watched) SetWriteDeadline(t time.Time) error {
	w.fake.passed(t)
	return w.Conn.SetWriteDeadline(t)
}

// passed counts a deadline long gone.
func (f *xmpp_fake) passed(t time.Time) {
	if !t.IsZero() && t.Before(time.Now().Add(-time.Minute)) {
		f.lock.Lock()
		f.past++
		f.lock.Unlock()
	}
}

func create_xmpp_fake(t *testing.T, password string, send ...string) *xmpp_fake {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "example.org"}, DNSNames: []string{"example.org"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	certificate, _ := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	f := &xmpp_fake{password: password, send: send, cert: tls.Certificate{Certificate: [][]byte{certificate}, PrivateKey: key}}
	saved := xmpp_dial
	xmpp_dial = f.dial
	t.Cleanup(func() {
		xmpp_dial = saved
		f.lock.Lock()
		defer f.lock.Unlock()
		for _, s := range f.sessions {
			s.Close()
			s.Conn().Close()
		}
	})
	return f
}

// dial hands the client one end of a new TLS connection over loopback and
// serves the other. A pipe would hold nothing, so the two ends each writing
// an answer at once would wait for each other for ever.
func (f *xmpp_fake) dial(ctx context.Context, address jid.JID) (net.Conn, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		return nil, err
	}
	server := <-accepted
	if server == nil {
		client.Close()
		return nil, errors.New("the fake did not accept")
	}
	f.lock.Lock()
	f.dials++
	f.lock.Unlock()
	go f.serve(server, tls.Server(server, &tls.Config{Certificates: []tls.Certificate{f.cert}}))
	return tls.Client(&xmpp_watched{Conn: client, fake: f}, &tls.Config{InsecureSkipVerify: true}), nil
}

// serve runs the server's side of a connection. A failed negotiation closes
// the raw pipe, since closing the TLS layer would wait for the client to read
// the alert, which a client closing its own end never does.
func (f *xmpp_fake) serve(raw net.Conn, conn net.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	permissions := func(n *sasl.Negotiator) bool {
		user, password, _ := n.Credentials()
		return string(user) == "alice" && string(password) == f.password
	}
	session, err := xmpp.ReceiveClientSession(ctx, jid.MustParse("example.org"), conn,
		xmpp.SASLServer(permissions, sasl.Plain),
		xmpp.BindCustom(func(j jid.JID, resource string) (jid.JID, error) { return j.WithResource("fake") }),
	)
	if err != nil {
		raw.Close()
		return
	}
	f.lock.Lock()
	f.sessions = append(f.sessions, session)
	f.spoke = append(f.spoke, false)
	f.ended = append(f.ended, false)
	n := len(f.sessions)
	f.lock.Unlock()
	xmpp_fake_log("session %d began, from %s", n, raw.RemoteAddr())
	// The pipe is synchronous, so the stream is read before anything is sent
	// on it; each stanza goes as its own element.
	go func() {
		err := session.Serve(xmpp.HandlerFunc(func(t xmlstream.TokenReadEncoder, start *xml.StartElement) error {
			var b bytes.Buffer
			e := xml.NewEncoder(&b)
			e.EncodeToken(start.Copy())
			xmlstream.Copy(e, t)
			e.Flush()
			text := b.String()
			xmpp_fake_log("session %d heard %s", n, xmpp_fake_summary(text))
			f.lock.Lock()
			f.received = append(f.received, text)
			f.hearers = append(f.hearers, n-1)
			f.spoke[n-1] = true
			answer := f.answer
			f.lock.Unlock()
			if answer != nil {
				for _, reply := range answer(text) {
					xmpp_fake_log("session %d answers %s", n, xmpp_fake_summary(reply))
					xmpp_write(t, reply)
				}
			}
			return nil
		}))
		f.lock.Lock()
		f.ended[n-1] = true
		f.lock.Unlock()
		xmpp_fake_log("session %d ended: %v", n, err)
	}()
	for _, element := range f.send {
		if err := session.Send(ctx, xml.NewDecoder(strings.NewReader(element))); err != nil {
			return
		}
	}
}

// xmpp_fake_log notes what a fake server did, timed beside the server's own
// log: when each session began and ended, and what each heard, answered and
// was sent. A test's output is shown where it fails, which is when it is read.
func xmpp_fake_log(format string, values ...any) {
	log.Printf("XMPP fake "+format, values...)
}

// xmpp_fake_elements are the names of a stanza's elements, in order.
var xmpp_fake_elements = regexp.MustCompile(`<([A-Za-z][\w:.-]*)`)

// xmpp_fake_summary names a stanza for the fake's log without its content:
// its element, type, id and first child.
func xmpp_fake_summary(text string) string {
	names := xmpp_fake_elements.FindAllStringSubmatch(text, 2)
	summary := ""
	if len(names) > 0 {
		summary = names[0][1]
	}
	if kind := xml_attribute(text, "type"); kind != "" {
		summary += " type=" + kind
	}
	if id := xml_attribute(text, "id"); id != "" {
		summary += " id=" + id
	}
	if len(names) > 1 {
		summary += " <" + names[1][1] + ">"
	}
	return summary
}

// listener answers the session that last heard a stanza containing every part
// given, or nil. A link's sign-in opens a session of its own that ends at
// once, beside the account's, and in no set order, so the last session to
// begin is not always the account's.
func (f *xmpp_fake) listener(parts ...string) *xmpp.Session {
	f.lock.Lock()
	defer f.lock.Unlock()
	for i := len(f.received) - 1; i >= 0; i-- {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(f.received[i], part)
		}
		if all {
			return f.sessions[f.hearers[i]]
		}
	}
	return nil
}

// heard answers the stanzas the fake has received that contain every part
// given.
func (f *xmpp_fake) heard(parts ...string) []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	var out []string
	for _, text := range f.received {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(text, part)
		}
		if all {
			out = append(out, text)
		}
	}
	return out
}

// TestXMPPLink: an XMPP account links by signing in once over TLS, keeping the
// password since the protocol has no token; a refused password is reported;
// the manager's connection sends presence and hands messages and presence to
// linked_inbound; and stopping the session closes the stream.
func TestXMPPLink(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret",
		`<message xmlns="jabber:client" type="chat" id="m1" from="bob@example.org/phone" to="alice@example.org"><body>hello</body></message>`,
		`<presence xmlns="jabber:client" from="bob@example.org/phone"><show>away</show></presence>`)
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)

	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "wrong")); !refused(err, "errors.link_failed", "did not accept") {
		t.Errorf("wrong password: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "example.org", "password", "secret")); !refused(err, "errors.link_failed", "invalid address") {
		t.Errorf("address without a name: %v", err)
	}
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "xmpp:Alice@Example.org", "password", "secret")))
	id := account["id"].(string)
	if account["identifier"] != "alice@example.org" || account["label"] != "alice" || account["server"] != "example.org" || account["url"] != "xmpp:alice@example.org" {
		t.Fatalf("linked account = %v", account)
	}
	if granted, _ := account["granted"].([]any); len(granted) != 2 || granted[0] != "chat" || granted[1] != "notify" {
		t.Errorf("granted = %v", account["granted"])
	}
	if l := linked_get(alice, id); l.get("password") != "secret" || l.get("address") != "alice@example.org" || l.get("id") != "xmpp:alice@example.org" {
		t.Fatalf("stored data = %v", l.data)
	}

	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	log.find(t, "session", nil)
	message := log.find(t, "message", nil)
	presence := log.find(t, "presence", nil)
	if message["body"] != "hello" || message["from"] != "xmpp:bob@example.org" || message["conversation"] != "xmpp:bob@example.org" || message["room"] != false || message["id"] != "m1" || message["network"] != "xmpp" || message["account"] != id {
		t.Errorf("message = %v", message)
	}
	if presence["status"] != "away" || presence["from"] != "xmpp:bob@example.org" {
		t.Errorf("presence = %v", presence)
	}
	if present := decoded(t)(api_account_get(thread, fn, sl.Tuple{sl.String(id)}, nil)); present["connected"] != true {
		t.Errorf("present = %v", present)
	}
	fake.lock.Lock()
	dials := fake.dials
	fake.lock.Unlock()
	if dials != 3 {
		t.Errorf("%d dials, want 3: the refused sign-in, the link and the session", dials)
	}

	// The session ends with what it began (its device's opening, the
	// archive), before the test's databases go.
	linked_halted(t, alice.UID, id)
	if connected, _ := linked_connected(alice.UID, id); connected {
		t.Error("connected after the stop")
	}
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test = %v", tested)
	}
}

// TestXMPPRefusedStopsTheSession: a session whose password the server stops
// accepting ends without retrying, marks the account, and starts again when
// the account is linked afresh.
func TestXMPPRefusedStopsTheSession(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', 'alice', 'alice@example.org', ?, 1, 1)", json_encode(map[string]any{"id": "xmpp:alice@example.org", "address": "alice@example.org", "server": "example.org", "password": "old"}))
	linked_start(linked_get(alice, "x1"))
	wait(t, "the session to give up", func() bool {
		linked_lock.Lock()
		defer linked_lock.Unlock()
		_, running := linked_sessions[linked_session_key(alice.UID, "x1")]
		return !running
	})
	if l := linked_get(alice, "x1"); !strings.Contains(l.get("error"), "link it again") {
		t.Errorf("error = %q", l.get("error"))
	}
	fake.lock.Lock()
	dials := fake.dials
	fake.lock.Unlock()
	if dials != 1 {
		t.Errorf("%d dials, want 1: no retry of a refused credential", dials)
	}
	if present := account_present(alice, map[string]any{"id": "x1", "type": "xmpp", "data": json_encode(linked_get(alice, "x1").data)}); present["connected"] != false || present["error"] == nil {
		t.Errorf("present = %v", present)
	} else if failure, _ := present["failure"].(map[string]any); failure["reason"] != "signed_out" {
		t.Errorf("THE POINT: failure = %v", present["failure"])
	}
}

// TestXMPPSessionEndsWhileServed: a session stopped while its stream is being
// read closes the stream from another goroutine than the reader's, and ends.
// The stream is closed by its closing tag under the connection's deadline,
// not by mellium's SetCloseDeadline, which replaces the input context Serve
// reads with no lock held: a data race on every session stopped, which the
// race detector reports.
func TestXMPPSessionEndsWhileServed(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret", `<message xmlns="jabber:client" type="chat" id="m1" from="bob@example.org/phone" to="alice@example.org"><body>hello</body></message>`)
	log := &inbound_log{}
	log.install(t)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', 'alice', 'alice@example.org', ?, 1, 1)", json_encode(map[string]any{"id": "xmpp:alice@example.org", "address": "alice@example.org", "server": "example.org", "password": "secret"}))
	linked_start(linked_get(alice, "x1"))
	// The message read, Serve is reading the stream again.
	log.find(t, "message", nil)
	linked_halted(t, alice.UID, "x1")
	wait(t, "the fake's session to end", func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return len(fake.ended) == 1 && fake.ended[0]
	})
}

// TestXMPPSessionPanicCloses: a linked session whose run panics, as a failed
// database's must() raises telling the apps it began, closes its stream: it
// is not left connected, its stanzas handled and what they bring dropped,
// beside the session run again in its place.
func TestXMPPSessionPanicCloses(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	var panicked atomic.Bool
	linked_test_set(t, &linked_inbound, func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "session" && !panicked.Swap(true) {
				panic("told")
			}
		}
		return true
	})
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', 'alice', 'alice@example.org', ?, 1, 1)", json_encode(map[string]any{"id": "xmpp:alice@example.org", "address": "alice@example.org", "server": "example.org", "password": "secret"}))
	linked_start(linked_get(alice, "x1"))
	wait(t, "CONTROL: the session's run panicked", panicked.Load)
	wait(t, "THE POINT: the stream of the session that panicked closed", func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return len(fake.ended) == 1 && fake.ended[0]
	})
	linked_halted(t, alice.UID, "x1")
}

// TestXMPPRetractionFallback: a withdrawal carries the text a client that
// cannot apply it shows, marked as that (XEP-0424), from a linked account as
// from a hosted one or a relay; and Mochi reading one applies it rather than
// showing the text.
// TestXMPPInvitationNamed: an invitation a linked account hears reaches chat
// named as the room names itself, which the invitation does not carry, not
// by the local part of its address.
func TestXMPPInvitationNamed(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret",
		`<message xmlns="jabber:client" id="i1" from="0a1b2c@rooms.example.org" to="alice@example.org"><x xmlns="http://jabber.org/protocol/muc#user"><invite from="bob@example.org/phone"/></x></message>`)
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		if strings.Contains(text, "disco#info") && strings.Contains(text, "0a1b2c@rooms.example.org") {
			return []string{`<iq xmlns="jabber:client" type="result" from="0a1b2c@rooms.example.org" id="` + xml_attribute(text, "id") + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Book club"/></query></iq>`}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
	}
	log := &inbound_log{}
	log.install(t)
	xmpp_names_reset(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	invite := log.find(t, "invite", nil)
	if invite["conversation"] != "xmpp:0a1b2c@rooms.example.org" || invite["name"] != "0a1b2c" {
		t.Errorf("THE POINT: the invitation as chat hears it at once, named by its room's local part: %v", invite)
	}
	named := log.find(t, "named", nil)
	if named["conversation"] != "xmpp:0a1b2c@rooms.example.org" || named["name"] != "Book club" {
		t.Errorf("THE POINT: the room's name told once it answers: %v", named)
	}
}

// xmpp_names_reset forgets the rooms' names asked in another test.
func xmpp_names_reset(t *testing.T) {
	t.Helper()
	reset := func() {
		xmpp_names_lock.Lock()
		xmpp_names = map[string]xmpp_asked{}
		xmpp_names_lock.Unlock()
	}
	reset()
	t.Cleanup(reset)
}

// TestXMPPInvitationNotAwaited: an invitation to a room whose server never
// answers holds up nothing the session hears after it, on a linked account
// as on a hosted one; it keeps its room's local part as its name.
func TestXMPPInvitationNotAwaited(t *testing.T) {
	t.Run("linked", func(t *testing.T) {
		alice := create_linked_test_env(t)
		fake := create_xmpp_fake(t, "secret",
			`<message xmlns="jabber:client" id="i1" from="silent@rooms.example.org" to="alice@example.org"><x xmlns="http://jabber.org/protocol/muc#user"><invite from="bob@example.org/phone"/></x></message>`,
			`<message xmlns="jabber:client" type="chat" id="m1" from="bob@example.org/phone" to="alice@example.org"><body>After it</body></message>`)
		// The room's answer is held until the test ends.
		held := make(chan struct{})
		t.Cleanup(func() { close(held) })
		fake.answer = func(text string) []string {
			if !strings.HasPrefix(text, "<iq") {
				return nil
			}
			if strings.Contains(text, "silent@rooms.example.org") {
				<-held
			}
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		log := &inbound_log{}
		log.install(t)
		xmpp_names_reset(t)
		decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
		if invite := log.find(t, "invite", nil); invite["name"] != "silent" {
			t.Errorf("THE POINT: the invitation named by its room's local part: %v", invite)
		}
		log.find(t, "message", func(e map[string]any) bool { return e["body"] == "After it" })
	})
	t.Run("hosted", func(t *testing.T) {
		saved := xmpp_query_timeout
		xmpp_query_timeout = 10 * time.Second
		t.Cleanup(func() { xmpp_query_timeout = saved })
		env := create_xmpp_server_env(t)
		// The room's server takes the link and never answers.
		remote := env.remote(t, "remote.test")
		if _, answer := remote.link(t, false); answer != "valid" {
			t.Fatalf("the remote's link refused: %s", answer)
		}
		xmpp_names_reset(t)
		a := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
		xmpp_tell(a, []map[string]any{{"kind": "invite", "conversation": "xmpp:silent@remote.test", "from": "xmpp:alice@example.com", "name": "silent"}})
		xmpp_tell(a, []map[string]any{{"kind": "message", "conversation": "xmpp:alice@example.com", "from": "xmpp:alice@example.com", "id": "m1", "body": "After it"}})
		if invite := env.log.find(t, "invite", nil); invite["name"] != "silent" {
			t.Errorf("THE POINT: the invitation named by its room's local part: %v", invite)
		}
		env.log.find(t, "message", func(e map[string]any) bool { return e["body"] == "After it" })
	})
}

// TestXMPPInvitationNamingGivesUp: a hosted account's question for a room's
// name gives up when the lookup's own time runs out, freeing its place among
// the few asked at once, rather than waiting on a room that never answers
// for as long as any question may take.
func TestXMPPInvitationNamingGivesUp(t *testing.T) {
	saved_query, saved_naming := xmpp_query_timeout, xmpp_naming_timeout
	xmpp_query_timeout, xmpp_naming_timeout = 30*time.Second, 300*time.Millisecond
	t.Cleanup(func() { xmpp_query_timeout, xmpp_naming_timeout = saved_query, saved_naming })
	env := create_xmpp_server_env(t)
	// The room's server takes the link and never answers.
	remote := env.remote(t, "remote.test")
	if _, answer := remote.link(t, false); answer != "valid" {
		t.Fatalf("the remote's link refused: %s", answer)
	}
	xmpp_names_reset(t)
	a := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
	xmpp_tell(a, []map[string]any{{"kind": "invite", "conversation": "xmpp:silent@remote.test", "from": "xmpp:alice@example.com", "name": "silent"}})
	env.log.find(t, "invite", nil)
	wait(t, "THE POINT: the unanswered question given up within the lookup's time, its place freed", func() bool {
		xmpp_names_lock.Lock()
		asked := xmpp_names["x2|silent@remote.test"].asked
		xmpp_names_lock.Unlock()
		return asked != 0 && len(xmpp_naming) == 0
	})
}

// TestXMPPEmitEnded: a session that has ended takes no more events, rather
// than holding whatever hands them on for ever.
func TestXMPPEmitEnded(t *testing.T) {
	c := &xmpp_client{queue: make(chan xmpp_delivery, 1), done: make(chan struct{})}
	c.emit([]map[string]any{{"kind": "typing"}})
	close(c.done)
	returned := make(chan struct{})
	go func() {
		c.emit([]map[string]any{{"kind": "typing"}})
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: an event for a session that ended held its sender")
	}
}

// TestXMPPLeftRoomSetAside: what a room the session left or gave up joining
// says after - the answer to a join that timed out, its word on the leave -
// is set aside rather than taken for a contact's presence, for a while; a
// contact's presence is told as ever, and so is the room's once that while
// has passed.
func TestXMPPLeftRoomSetAside(t *testing.T) {
	c := &xmpp_client{address: jid.MustParse("alice@example.org"), rooms: map[string]string{}, joins: map[string]*xmpp_attempt{}, queue: make(chan xmpp_delivery, 8), done: make(chan struct{})}
	told := func() int {
		n := 0
		for {
			select {
			case <-c.queue:
				n++
			default:
				return n
			}
		}
	}
	// A join given up for want of an answer.
	j := &xmpp_attempt{nick: "alice", done: make(chan struct{})}
	c.joins["late@rooms.example.org"], c.rooms["late@rooms.example.org"] = j, "alice"
	c.unjoin("late@rooms.example.org", j, errors.New("the room did not answer"))
	c.presence(&xmpp_presence{From: "late@rooms.example.org/alice"})
	// A room left.
	c.rooms["club@rooms.example.org"] = "alice"
	c.forget("club@rooms.example.org")
	c.presence(&xmpp_presence{From: "club@rooms.example.org/alice", Type: "unavailable"})
	if n := told(); n != 0 {
		t.Errorf("THE POINT: what rooms left or given up said after was told as %d presences", n)
	}
	c.presence(&xmpp_presence{From: "bob@example.org/phone"})
	if n := told(); n != 1 {
		t.Errorf("CONTROL: a contact's presence was told %d times", n)
	}
	c.lock.Lock()
	c.left["club@rooms.example.org"] = xmpp_departure{at: now() - xmpp_left_seconds}
	c.lock.Unlock()
	c.presence(&xmpp_presence{From: "club@rooms.example.org/alice"})
	if n := told(); n != 1 {
		t.Errorf("THE POINT: a room left longer ago than the while was told %d times", n)
	}
}

// TestXMPPEventsEncrypted: a correction, a withdrawal and a reaction say
// whether the account's device read them encrypted.
func TestXMPPEventsEncrypted(t *testing.T) {
	from := jid.MustParse("bob@example.org/phone")
	for _, inner := range []string{
		`<body>New text</body><replace xmlns="urn:xmpp:message-correct:0" id="X"/>`,
		`<retract xmlns="urn:xmpp:message-retract:1" id="X"/>`,
		`<reactions xmlns="urn:xmpp:reactions:0" id="X"><reaction>+</reaction></reactions>`,
	} {
		for _, opened := range []bool{false, true} {
			m := omemo_test_message(t, `<message from="bob@example.org/phone" type="chat" id="c1">`+inner+`</message>`)
			if opened {
				// As the device gives a message what it read in the original
				// version, the stanza's elements beside it.
				omemo_apply(m, omemo_legacy, "New text")
			}
			events := xmpp_events(m, nil, from, "xmpp:bob@example.org", "xmpp:bob@example.org", "", "", false)
			if len(events) != 1 || events[0]["encrypted"] != opened {
				t.Errorf("THE POINT: %s read encrypted %v: %v", inner, opened, events)
			}
		}
	}
}

// TestXMPPModeration: a withdrawal is the room's moderation only where it
// says so (XEP-0425, either version) from the room's own address; the same
// from someone in the room, or a plain withdrawal, is not. A Matrix
// redaction, which the room's rules allowed before it came, is.
func TestXMPPModeration(t *testing.T) {
	for _, c := range []struct {
		from, inner string
		moderated   bool
	}{
		{"club@rooms.example.org", `<retract xmlns="urn:xmpp:message-retract:1" id="X"><moderated xmlns="urn:xmpp:message-moderate:1" by="club@rooms.example.org/mod"/><reason>Spam</reason></retract>`, true},
		{"club@rooms.example.org", `<apply-to xmlns="urn:xmpp:fasten:0" id="X"><moderated xmlns="urn:xmpp:message-moderate:0" by="club@rooms.example.org/mod"><retract xmlns="urn:xmpp:message-retract:0"/></moderated></apply-to>`, true},
		{"club@rooms.example.org/mallory", `<retract xmlns="urn:xmpp:message-retract:1" id="X"><moderated xmlns="urn:xmpp:message-moderate:1" by="club@rooms.example.org/mallory"/></retract>`, false},
		{"club@rooms.example.org/mallory", `<retract xmlns="urn:xmpp:message-retract:1" id="X"/>`, false},
	} {
		m := omemo_test_message(t, `<message from="`+c.from+`" type="groupchat" id="w1">`+c.inner+`</message>`)
		from := jid.MustParse(c.from)
		events := xmpp_events(m, nil, from, "xmpp:club@rooms.example.org", "xmpp:"+c.from, from.Resourcepart(), "", false)
		if len(events) != 1 || events[0]["kind"] != "delete" || events[0]["id"] != "X" || events[0]["moderated"] != c.moderated {
			t.Errorf("THE POINT: a withdrawal from %s moderation %v: %v", c.from, c.moderated, events)
		}
	}
	state := &matrix_state{user: "@me:example.org"}
	if event := state.timeline("!room:example.org", &matrix_event{Type: "m.room.redaction", Sender: "@mod:example.org", Redacts: "$x"}); event == nil || event["moderated"] != true {
		t.Errorf("THE POINT: a Matrix redaction as the room's moderation: %v", event)
	}
}

// TestXMPPDelayStamped: a message's own delay is taken only from whoever may
// stamp it - the room for its message, the account's own server or archive
// for a message between people - and a delay a forwarder gives apart from
// the message is its own; none is ever later than now.
func TestXMPPDelayStamped(t *testing.T) {
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	future := "2099-01-01T00:00:00Z"
	for _, c := range []struct {
		kind, from, stamper, stamp string
		taken                      bool
	}{
		{"groupchat", "club@rooms.example.org/bob", "club@rooms.example.org", past, true},
		{"groupchat", "club@rooms.example.org/bob", "rooms.example.org", past, true},
		{"groupchat", "club@rooms.example.org/bob", "bob@example.org", past, false},
		{"groupchat", "club@rooms.example.org/bob", "club@rooms.example.org/bob", past, false},
		{"groupchat", "club@rooms.example.org/bob", "", past, false},
		{"chat", "bob@remote.test/phone", "example.org", past, true},
		{"chat", "bob@remote.test/phone", "alice@example.org", past, true},
		{"chat", "bob@remote.test/phone", "remote.test", past, false},
		{"chat", "bob@remote.test/phone", "bob@remote.test", past, false},
	} {
		m := omemo_test_message(t, `<message from="`+c.from+`" to="alice@example.org/mochi" type="`+c.kind+`" id="d1"><body>Hi</body><delay xmlns="urn:xmpp:delay" from="`+c.stamper+`" stamp="`+c.stamp+`"/></message>`)
		from := jid.MustParse(c.from)
		events := xmpp_events(m, m.Delay, from, "xmpp:club@rooms.example.org", "xmpp:"+c.from, "", "", false)
		stamped := as_int64(events[len(events)-1]["created"]) < now()-60
		if stamped != c.taken {
			t.Errorf("THE POINT: a %s message's delay stamped by %q taken %v: %v", c.kind, c.stamper, c.taken, events)
		}
	}
	m := omemo_test_message(t, `<message from="club@rooms.example.org/bob" to="alice@example.org" type="groupchat" id="d2"><body>Hi</body><delay xmlns="urn:xmpp:delay" from="club@rooms.example.org" stamp="`+future+`"/></message>`)
	if created := as_int64(xmpp_events(m, m.Delay, jid.MustParse("club@rooms.example.org/bob"), "xmpp:club@rooms.example.org", "xmpp:club@rooms.example.org/bob", "bob", "", false)[0]["created"]); created > now() {
		t.Errorf("THE POINT: a message's time never later than now: %d", created)
	}
	forwarded := &xmpp_delay{Stamp: future}
	if created := as_int64(xmpp_events(m, forwarded, jid.MustParse("club@rooms.example.org/bob"), "xmpp:club@rooms.example.org", "xmpp:club@rooms.example.org/bob", "bob", "", false)[0]["created"]); created > now() {
		t.Errorf("THE POINT: a forwarder's time never later than now: %d", created)
	}
	forwarded.Stamp = past
	if created := as_int64(xmpp_events(m, forwarded, jid.MustParse("club@rooms.example.org/bob"), "xmpp:club@rooms.example.org", "xmpp:club@rooms.example.org/bob", "bob", "", false)[0]["created"]); created >= now()-60 {
		t.Errorf("THE POINT: a forwarder's delay taken: %d", created)
	}
}

// TestXMPPRoomSeen: a linked account keeps when a room's latest message came
// never later than now, a time kept from the future giving way, and asks for
// a room's history since no later than now.
func TestXMPPRoomSeen(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	row, _ := db_user_brief(alice, "user").row("select * from accounts where id=?", id)
	c, err := linked_client(linked_from(alice, row))
	if err != nil {
		t.Fatal(err)
	}
	room := "club@rooms.example.org"
	// The room joined, and kept as a join keeps it, with order held.
	c.lock.Lock()
	c.rooms[room] = "alice"
	c.lock.Unlock()
	c.order.Lock()
	kept := c.keep(room, "alice", "Club")
	c.order.Unlock()
	if !kept {
		t.Fatal("CONTROL: the room joined was not kept")
	}
	c.seen(room, now()+86400*365*70)
	if seen := as_int64(xmpp_rooms(c.l)[room]["seen"]); seen > now() {
		t.Errorf("THE POINT: a room's latest message kept as come from the future: %d", seen)
	}
	rooms := xmpp_rooms(c.l)
	rooms[room]["seen"] = now() + 86400*365*70
	c.l.store("rooms", rooms)
	c.seen(room, now()-10)
	if seen := as_int64(xmpp_rooms(c.l)[room]["seen"]); seen > now() {
		t.Errorf("THE POINT: a time kept from the future gives way: %d", seen)
	}
	c.join(context.Background(), room, "alice", now()+86400*365*70, false)
	joins := fake.heard(`to="club@rooms.example.org/alice"`, "<history ")
	if len(joins) == 0 || strings.Contains(joins[0], "2096") || strings.Contains(joins[0], "2095") || !strings.Contains(joins[0], time.Now().UTC().Format("2006-01-02")) {
		t.Errorf("THE POINT: the room's history asked for since no later than now: %v", joins)
	}
}

// TestXMPPFallbacks: a reply's fallback cuts what it marks from a message in
// the clear; from a body read in OMEMO 2 only the envelope's fallbacks cut;
// from one read in the original version, which carries none inside, only a
// quote of the message replied to at its start is cut.
func TestXMPPFallbacks(t *testing.T) {
	cut := `<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="3" end="7"/></fallback>`
	quote := `<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="9"/></fallback>`
	reply := `<reply xmlns="urn:xmpp:reply:0" id="r1"/>`
	clear := omemo_test_message(t, `<message><body>do not pay</body>`+cut+`</message>`)
	if text := clear.text(); text != "do pay" {
		t.Errorf("a message in the clear cut where its fallback marks: %q", text)
	}
	legacy := omemo_test_message(t, `<message><body>fallback</body>`+reply+cut+`</message>`)
	omemo_apply(legacy, omemo_legacy, "do not pay")
	if text := legacy.text(); text != "do not pay" {
		t.Errorf("THE POINT: a body read in the original version not cut by a fallback outside its encryption: %q", text)
	}
	quoted := omemo_test_message(t, `<message><body>fallback</body>`+reply+quote+`</message>`)
	omemo_apply(quoted, omemo_legacy, "> quoted\nanswer")
	if text := quoted.text(); text != "answer" {
		t.Errorf("THE POINT: the quote of the message replied to cut: %q", text)
	}
	unreplied := omemo_test_message(t, `<message><body>fallback</body>`+quote+`</message>`)
	omemo_apply(unreplied, omemo_legacy, "> quoted\nanswer")
	if text := unreplied.text(); text != "> quoted\nanswer" {
		t.Errorf("THE POINT: a quote cut where the message replies to nothing: %q", text)
	}
	current := omemo_test_message(t, `<message><body>fallback</body>`+cut+`</message>`)
	omemo_apply(current, omemo_current, `<body xmlns="jabber:client">do not pay</body>`)
	if text := current.text(); text != "do not pay" {
		t.Errorf("THE POINT: a body read in OMEMO 2 not cut by a fallback outside its envelope: %q", text)
	}
	inner := omemo_test_message(t, `<message><body>fallback</body></message>`)
	omemo_apply(inner, omemo_current, `<body xmlns="jabber:client">&gt; quoted&#10;answer</body>`+reply+quote)
	if text := inner.text(); text != "answer" {
		t.Errorf("THE POINT: a body read in OMEMO 2 cut by its envelope's fallback: %q", text)
	}
}

func TestXMPPRetractionFallback(t *testing.T) {
	s, err := xmpp_parse(`<message xmlns="jabber:client" type="chat" id="r1" from="bob@example.org/phone">` + xmpp_retraction("m1") + `</message>`)
	if err != nil {
		t.Fatal(err)
	}
	var m xmpp_message
	if err := s.decode(&m); err != nil {
		t.Fatal(err)
	}
	from, _ := jid.Parse("bob@example.org/phone")
	events := xmpp_events(&m, nil, from, "xmpp:bob@example.org", "xmpp:bob@example.org", "", "", false)
	if len(events) != 1 || events[0]["kind"] != "delete" || events[0]["id"] != "m1" {
		t.Errorf("THE POINT: Mochi applies the withdrawal, not its text: %v", events)
	}

	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("k1")}, []sl.Tuple{{sl.String("conversation"), sl.String("xmpp:bob@example.org")}}); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "THE POINT: the linked account's withdrawal, with the text", "message-retract:1", `id="k1"`, "urn:xmpp:fallback:0", `for="urn:xmpp:message-retract:1"`, "retracted a previous message")
}
