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
	answer   func(stanza string) []string
	past     int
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
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	invite := log.find(t, "invite", nil)
	if invite["conversation"] != "xmpp:0a1b2c@rooms.example.org" || invite["name"] != "Book club" {
		t.Errorf("THE POINT: the invitation as chat hears it: %v", invite)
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
