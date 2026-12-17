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
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"mellium.im/sasl"
	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"
	"nhooyr.io/websocket"
)

// An xmpp_env is two users with hosted XMPP accounts on example.com - alice
// (x1) and bob (x2) - the engine's client and server listeners open on
// loopback, every domain's certificate issued by an authority the test
// trusts, other servers reached at the addresses the test names, and the
// inbound log.
//
// It ends with the test: its listeners and every stream, link and piece of
// work they started stop before the settings they read are put back. A test
// that changes such a setting for itself changes it before the environment
// is made, which the environment's goroutines then see, and puts it back
// with a cleanup registered then, which runs once the environment has ended;
// one that must be changed after, puts it back with restore.
type xmpp_env struct {
	alice     *User
	bob       *User
	log       *inbound_log
	client    string
	server    string
	roots     *x509.CertPool
	authority *x509.Certificate
	key       *ecdsa.PrivateKey
	lock      sync.Mutex
	addresses map[string]string
	certs     map[string]*tls.Certificate
	restores  []func()
}

// restore has the environment run a function as it ends, after what it
// started has stopped: the last given first.
func (env *xmpp_env) restore(restore func()) {
	env.lock.Lock()
	env.restores = append(env.restores, restore)
	env.lock.Unlock()
}

// An xmpp_held_listener keeps the connections it accepts, for the
// environment to close as it ends.
type xmpp_held_listener struct {
	net.Listener
	lock        sync.Mutex
	connections []net.Conn
}

func (l *xmpp_held_listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.lock.Lock()
		l.connections = append(l.connections, conn)
		l.lock.Unlock()
	}
	return conn, err
}

// close closes every connection the listener accepted.
func (l *xmpp_held_listener) close() {
	l.lock.Lock()
	defer l.lock.Unlock()
	for _, conn := range l.connections {
		conn.Close()
	}
}

func create_xmpp_server_env(t *testing.T) *xmpp_env {
	t.Helper()
	alice := create_signin_test_env(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role) values ('u-bob', 'bob@example.com', 'user')")
	users.exec("insert into entities (id, fingerprint, user, class, name) values ('e-bob', 'fp-bob123', 'u-bob', 'person', 'Bob')")
	users.exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'bob', 'u-bob', 'handle', 1)")
	bob := user_by_uid("u-bob")
	db_user(bob, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x2', 'xmpp', '', 'bob@example.com', '{\"hosted\":true,\"handle\":\"bob\",\"domain\":\"example.com\"}', 1, 1)")
	actor_register(alice, "x1", "xmpp", "example.com", "alice")
	actor_register(bob, "x2", "xmpp", "example.com", "bob")
	db_open("db/sessions.db").exec("create table if not exists seen (user text not null primary key, time integer not null)")
	if !network_enabled("xmpp") {
		t.Fatal("xmpp is off in the test environment")
	}
	// What Mochi's own sessions last showed on each account is kept by the
	// account's id, which the tests reuse.
	xmpp_shown_lock.Lock()
	xmpp_shown, xmpp_returning = map[string]string{}, map[string]bool{}
	xmpp_shown_lock.Unlock()
	// So is when each client last had its contacts' presence asked for.
	xmpp_probed_lock.Lock()
	xmpp_probed = map[string]time.Time{}
	xmpp_probed_lock.Unlock()
	env := &xmpp_env{alice: alice, bob: bob, addresses: map[string]string{}, certs: map[string]*tls.Certificate{}}
	env.key, _ = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test authority"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, _ := x509.CreateCertificate(rand.Reader, template, template, &env.key.PublicKey, env.key)
	env.authority, _ = x509.ParseCertificate(der)
	env.roots = x509.NewCertPool()
	env.roots.AddCert(env.authority)

	saved_certificate, saved_roots, saved_dial, saved_pause := xmpp_certificate, xmpp_roots, xmpp_server_dial, xmpp_pause
	xmpp_certificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		return env.certificate(hello.ServerName), nil
	}
	xmpp_roots = env.roots
	xmpp_server_dial = func(ctx context.Context, domain string) (net.Conn, error) {
		env.lock.Lock()
		address := env.addresses[domain]
		env.lock.Unlock()
		if address == "" {
			return nil, fmt.Errorf("no such host %s", domain)
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", address)
	}
	xmpp_pause = 200 * time.Millisecond
	// A client's presence goes to its contacts, and their presence is asked
	// for it, each time, as the tests of what goes where expect; the tests
	// of how often set the intervals they test.
	saved_presence, saved_probe := xmpp_presence_interval, xmpp_probe_interval
	xmpp_presence_interval, xmpp_probe_interval = 0, 0
	t.Cleanup(func() { xmpp_presence_interval, xmpp_probe_interval = saved_presence, saved_probe })

	client, _ := net.Listen("tcp", "127.0.0.1:0")
	server, _ := net.Listen("tcp", "127.0.0.1:0")
	env.client, env.server = client.Addr().String(), server.Addr().String()
	listeners := []*xmpp_held_listener{{Listener: client}, {Listener: server}}
	var accepting sync.WaitGroup
	accepting.Go(func() { xmpp_accept(listeners[0], "client") })
	accepting.Go(func() { xmpp_accept(listeners[1], "server") })
	env.log = &inbound_log{}
	env.log.install(t)
	t.Cleanup(func() {
		client.Close()
		server.Close()
		accepting.Wait()
		xmpp_resources_lock.Lock()
		var running []*xmpp_resource
		for _, resources := range xmpp_resources {
			for _, r := range resources {
				running = append(running, r)
			}
		}
		xmpp_resources = map[string]map[string]*xmpp_resource{}
		xmpp_resources_lock.Unlock()
		for _, r := range running {
			r.end("")
		}
		xmpp_peers_lock.Lock()
		peers := xmpp_peers
		xmpp_peers = map[string]*xmpp_peer{}
		xmpp_peers_lock.Unlock()
		for _, l := range peers {
			l.lock.Lock()
			if l.conn != nil {
				l.conn.conn.Close()
			}
			l.lock.Unlock()
		}
		// A stream the test left open ends with its connection, and one over
		// BOSH with its session.
		for _, l := range listeners {
			l.close()
		}
		xmpp_bosh_sessions_lock.Lock()
		var sessions []*xmpp_bosh
		for _, b := range xmpp_bosh_sessions {
			sessions = append(sessions, b)
		}
		xmpp_bosh_sessions_lock.Unlock()
		for _, b := range sessions {
			b.finish("", io.EOF)
			b.forget()
		}
		// The devices' work and the engine's start each other's: a device's
		// stanzas open links, and a stream's message has a device read it.
		// Twice each, so what one started as the other ended is waited for.
		xmpp_queues_drain()
		for range 2 {
			encryption_settle()
			xmpp_settle()
		}
		// What is kept in memory of this environment's database goes with it,
		// once nothing is left to write to it: a stream ending tells the
		// contacts it had elsewhere and leaves its rooms, and a link it opens
		// to a server gone from the test backs off.
		conferences_lock.Lock()
		conferences = map[string]*conference{}
		conferences_lock.Unlock()
		xmpp_joinings_lock.Lock()
		xmpp_joinings, xmpp_rejoining, xmpp_leavings = map[string]*xmpp_joining{}, map[string]bool{}, map[string]time.Time{}
		xmpp_joinings_lock.Unlock()
		xmpp_echoes_lock.Lock()
		xmpp_echoes = map[string]time.Time{}
		xmpp_echoes_lock.Unlock()
		xmpp_written_lock.Lock()
		xmpp_written = map[string]time.Time{}
		xmpp_written_lock.Unlock()
		for _, limiter := range []*rate_limiter{rate_limit_dialback, rate_limit_subscription_sender, rate_limit_subscription_domain} {
			limiter.lock.Lock()
			limiter.entries = map[string]*rate_limit_entry{}
			limiter.lock.Unlock()
		}
		relay_keys_lock.Lock()
		relay_keys = map[string]relay_key{}
		relay_keys_lock.Unlock()
		xmpp_pushes_lock.Lock()
		xmpp_pushes = map[string]xmpp_push{}
		xmpp_pushed = map[string]time.Time{}
		xmpp_pushes_lock.Unlock()
		xmpp_peers_lock.Lock()
		xmpp_peers = map[string]*xmpp_peer{}
		xmpp_peers_lock.Unlock()
		xmpp_reached_lock.Lock()
		xmpp_reached = map[string]xmpp_reach{}
		xmpp_reached_lock.Unlock()
		presence_lock.Lock()
		presence_connections = map[string]map[string]*presence_connection{}
		presence_lock.Unlock()
		xmpp_acceptances_lock.Lock()
		xmpp_acceptances = map[string]xmpp_acceptance{}
		xmpp_acceptances_lock.Unlock()
		xmpp_friend_lists_lock.Lock()
		xmpp_friend_lists = map[string]xmpp_friend_list{}
		xmpp_friend_lists_lock.Unlock()
		xmpp_cards_lock.Lock()
		xmpp_cards = map[string]xmpp_card{}
		xmpp_cards_lock.Unlock()
		xmpp_heard_lock.Lock()
		xmpp_heard, xmpp_told = map[string]map[string]map[string][2]string{}, map[string]string{}
		xmpp_heard_lock.Unlock()
		xmpp_shown_lock.Lock()
		xmpp_shown = map[string]string{}
		xmpp_shown_lock.Unlock()
		xmpp_markable_lock.Lock()
		xmpp_markable = map[string]string{}
		xmpp_markable_lock.Unlock()
		rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))
		env.lock.Lock()
		restores := env.restores
		env.lock.Unlock()
		for i := len(restores) - 1; i >= 0; i-- {
			restores[i]()
		}
		xmpp_certificate, xmpp_roots, xmpp_server_dial, xmpp_pause = saved_certificate, saved_roots, saved_dial, saved_pause
	})
	return env
}

// xmpp_settle waits, for up to five seconds, for the links still running, the
// work queued for the apps and the presence notifications still going out, so
// none outlives the test's databases.
func xmpp_settle() {
	done := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		xmpp_running.Wait()
		presence_pending.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// xmpp_queues_drain waits for each user's queue to the apps to empty, so no
// work outlives the test's databases.
func xmpp_queues_drain() {
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		xmpp_queues_lock.Lock()
		waiting := 0
		for _, queue := range xmpp_queues {
			waiting += len(queue)
		}
		xmpp_queues_lock.Unlock()
		if waiting == 0 {
			time.Sleep(20 * time.Millisecond)
			return
		}
	}
}

// certificate is a domain's certificate, issued by the test's authority.
func (env *xmpp_env) certificate(domain string) *tls.Certificate {
	env.lock.Lock()
	defer env.lock.Unlock()
	if cert := env.certs[domain]; cert != nil {
		return cert
	}
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: domain}, DNSNames: []string{domain}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, _ := x509.CreateCertificate(rand.Reader, template, env.authority, &key.PublicKey, env.key)
	cert := &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	env.certs[domain] = cert
	return cert
}

// mint mints a password for a user's hosted account.
func (env *xmpp_env) mint(t *testing.T, user *User, account string, name string) string {
	t.Helper()
	app := create_external_app("minter")
	permission_grant(user, app.id, "accounts/write")
	permission_grant(user, app.id, "tokens/create")
	value, err := api_account_password(create_test_thread(user, app), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(account), sl.String(name)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return string(value.(sl.String))
}

// An xmpp_test_client is a client of the engine's, built on another
// implementation of the protocol: the stanzas it has received, as text.
type xmpp_test_client struct {
	session  *xmpp.Session
	full     jid.JID
	lock     sync.Mutex
	received []string
}

// connect signs a client in to an account with a password by the mechanisms
// given, bound to a resource.
func (env *xmpp_env) connect(t *testing.T, address string, password string, resource string, mechanisms ...sasl.Mechanism) (*xmpp_test_client, error) {
	t.Helper()
	if len(mechanisms) == 0 {
		mechanisms = []sasl.Mechanism{sasl.ScramSha256}
	}
	conn, err := net.Dial("tcp", env.client)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	origin := jid.MustParse(address)
	if resource != "" {
		origin, _ = origin.WithResource(resource)
	}
	session, err := xmpp.NewClientSession(ctx, origin, conn,
		xmpp.StartTLS(&tls.Config{ServerName: origin.Domainpart(), RootCAs: env.roots}),
		xmpp.SASL("", password, mechanisms...),
		xmpp.BindResource(),
	)
	if err != nil {
		conn.Close()
		return nil, err
	}
	c := &xmpp_test_client{session: session, full: session.LocalAddr()}
	go session.Serve(xmpp.HandlerFunc(func(r xmlstream.TokenReadEncoder, start *xml.StartElement) error {
		var b bytes.Buffer
		e := xml.NewEncoder(&b)
		e.EncodeToken(start.Copy())
		xmlstream.Copy(e, r)
		e.Flush()
		c.lock.Lock()
		c.received = append(c.received, b.String())
		c.lock.Unlock()
		return nil
	}))
	t.Cleanup(func() {
		session.Close()
		session.Conn().Close()
	})
	return c, nil
}

// send writes a stanza from the client.
func (c *xmpp_test_client) send(t *testing.T, text string) {
	t.Helper()
	if err := c.session.Send(context.Background(), xmpp_reader(text)); err != nil {
		t.Fatalf("send: %v", err)
	}
}

// heard answers the stanzas the client received that contain every part.
func (c *xmpp_test_client) heard(parts ...string) []string {
	c.lock.Lock()
	defer c.lock.Unlock()
	var out []string
	for _, text := range c.received {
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

// expect waits for a stanza with every part, and answers it.
func (c *xmpp_test_client) expect(t *testing.T, what string, parts ...string) string {
	t.Helper()
	var found string
	wait(t, what, func() bool {
		heard := c.heard(parts...)
		if len(heard) > 0 {
			found = heard[0]
			return true
		}
		return false
	})
	return found
}

// silent checks that no stanza with every part arrives within a moment.
func (c *xmpp_test_client) silent(t *testing.T, what string, parts ...string) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	if heard := c.heard(parts...); len(heard) > 0 {
		t.Errorf("%s: %v", what, heard)
	}
}

// online sends the client's initial presence, and waits for it to be taken.
func (c *xmpp_test_client) online(t *testing.T) {
	t.Helper()
	c.send(t, `<presence xmlns="jabber:client"/>`)
	xmpp_online(t, c.full.Bare().String(), c.full.Resourcepart())
}

// xmpp_online waits for a client's initial presence to be taken, so what is
// sent to the account next finds it online: the resource available and its
// connection recorded, which the server does only once the presence has gone
// to the account's contacts (routing.go), so a contact a test approves next
// is not sent it by that broadcast.
func xmpp_online(t *testing.T, address string, resource string) {
	t.Helper()
	wait(t, "the client online", func() bool {
		r := xmpp_resource_get(address, resource)
		if r == nil {
			return false
		}
		r.lock.Lock()
		available, connection, uid := r.available, r.connection, r.user.UID
		r.lock.Unlock()
		if !available {
			return false
		}
		presence_lock.Lock()
		defer presence_lock.Unlock()
		_, found := presence_connections[uid][connection]
		return found
	})
}

// TestXMPPSignIn: a client signs in with a minted password by SCRAM-SHA-256,
// SCRAM-SHA-1 or PLAIN after STARTTLS, and binds the resource it asks for;
// every password of the account shares one salt, so each signs in by SCRAM;
// a wrong password, another account's password and an unknown account are
// refused alike; a stream to a domain with no XMPP accounts is refused; and a
// second client taking a resource ends the first one's stream.
func TestXMPPSignIn(t *testing.T) {
	env := create_xmpp_server_env(t)
	phone := env.mint(t, env.alice, "x1", "Phone")
	laptop := env.mint(t, env.alice, "x1", "Laptop")
	other := env.mint(t, env.bob, "x2", "Phone")

	forms := password_scram("xmpp", "alice@example.com", "sha256")
	if len(forms) != 2 || string(forms[0].salt) != string(forms[1].salt) {
		t.Fatalf("the account's passwords do not share a salt: %d forms", len(forms))
	}
	for _, c := range []struct {
		name      string
		password  string
		mechanism sasl.Mechanism
	}{{"SCRAM-SHA-256 with the first password", phone, sasl.ScramSha256}, {"SCRAM-SHA-256 with the second", laptop, sasl.ScramSha256}, {"SCRAM-SHA-1", laptop, sasl.ScramSha1}, {"PLAIN", phone, sasl.Plain}} {
		client, err := env.connect(t, "alice@example.com", c.password, "desk", c.mechanism)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if !strings.HasPrefix(client.full.String(), "alice@example.com/mochi-") {
			t.Errorf("%s bound %s", c.name, client.full)
		}
		client.session.Close()
	}
	for _, c := range []struct {
		name     string
		address  string
		password string
	}{{"a wrong password", "alice@example.com", "mochi-wrong"}, {"bob's password", "alice@example.com", other}, {"no such account", "carol@example.com", phone}} {
		for _, mechanism := range []sasl.Mechanism{sasl.ScramSha256, sasl.Plain} {
			if _, err := env.connect(t, c.address, c.password, "", mechanism); err == nil || !strings.Contains(err.Error(), "not-authorized") {
				t.Errorf("%s by %s: %v", c.name, mechanism.Name, err)
			}
		}
		rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))
	}
	if _, err := env.connect(t, "alice@elsewhere.test", phone, ""); err == nil || !strings.Contains(err.Error(), "host-unknown") {
		t.Errorf("a stream to another domain: %v", err)
	}

	// The resource asked for is bound; the same resource again ends the
	// first client's stream, as the newer client holds it.
	older := env.raw(t, "alice@example.com", phone, "desk")
	if older.full != "alice@example.com/desk" {
		t.Errorf("bound %s, not the resource asked for", older.full)
	}
	newer := env.raw(t, "alice@example.com", laptop, "desk")
	older.expect(t, "the conflict", "<conflict")
	if r := xmpp_resource_get("alice@example.com", "desk"); r == nil || r.full.String() != newer.full {
		t.Error("the second client does not hold the resource")
	}
	if strings.HasPrefix(env.raw(t, "alice@example.com", phone, "mochi").full, "alice@example.com/mochi-") == false {
		t.Error("a client took the resource Mochi's own sessions show under")
	}
}

// TestXMPPPasswordLimited: a password tried at the XMPP sign-in counts
// against the sign-in limit per address and domain when it is wrong, and a
// right one gives back its own try without forgiving the wrong ones.
func TestXMPPPasswordLimited(t *testing.T) {
	env := create_xmpp_server_env(t)
	phone := env.mint(t, env.alice, "x1", "Phone")
	saved := rate_limit_login
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 300}
	t.Cleanup(func() { rate_limit_login = saved })
	try := func(password string) error {
		t.Helper()
		client, err := env.connect(t, "alice@example.com", password, "", sasl.Plain)
		if client != nil {
			client.session.Close()
		}
		return err
	}
	refused := func(err error, reason string) bool {
		return err != nil && strings.Contains(err.Error(), reason)
	}
	for range 2 {
		if err := try("mochi-wrong"); !refused(err, "not-authorized") {
			t.Fatalf("CONTROL: a wrong password: %v", err)
		}
	}
	if err := try(phone); !refused(err, "temporary-auth-failure") {
		t.Errorf("THE POINT: a password past the limit: %v", err)
	}
	rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))
	try("mochi-wrong")
	if err := try(phone); err != nil {
		t.Fatalf("CONTROL: the right password: %v", err)
	}
	if err := try("mochi-wrong"); !refused(err, "not-authorized") {
		t.Errorf("THE POINT: a right password was charged as a wrong one: %v", err)
	}
	if err := try("mochi-wrong"); !refused(err, "temporary-auth-failure") {
		t.Errorf("THE POINT: a right password forgave the wrong one before it: %v", err)
	}
}

// TestXMPPBindHeld: a client signed in to an account binds the address its
// handle makes, not the one its identifier names, which a restored bundle
// writes: bob's account naming alice's address binds bob's.
func TestXMPPBindHeld(t *testing.T) {
	env := create_xmpp_server_env(t)
	password := env.mint(t, env.bob, "x2", "Phone")
	db_user_brief(env.bob, "user").exec("update accounts set identifier='alice@example.com' where id='x2'")
	client := env.raw(t, "bob@example.com", password, "desk")
	if client.full != "bob@example.com/desk" {
		t.Errorf("THE POINT: bob's sign-in bound %s", client.full)
	}
	if xmpp_resource_get("alice@example.com", "desk") != nil {
		t.Error("THE POINT: bob's sign-in holds a resource of alice's address")
	}
}

// TestXMPPStandInSalt: the salt a SCRAM sign-in for an address with no
// account is given has the form of a real one - sixteen letters and digits -
// and is the same each time for the address, and another for another.
func TestXMPPStandInSalt(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.mint(t, env.alice, "x1", "Phone")
	kept, _, candidates := xmpp_scram_candidates("alice@example.com", "sha256")
	salt, iterations, none := xmpp_scram_candidates("nobody@example.com", "sha256")
	shaped := regexp.MustCompile(`^[0-9A-Za-z]{16}$`)
	if len(candidates) != 1 || !shaped.Match(kept) {
		t.Fatalf("CONTROL: the real salt %q, %d candidates", kept, len(candidates))
	}
	if !shaped.Match(salt) || iterations != password_scram_iterations || len(none) != 0 {
		t.Errorf("THE POINT: the stand-in salt %q is not in a real one's form", salt)
	}
	again, _, _ := xmpp_scram_candidates("Nobody@example.com", "sha256")
	other, _, _ := xmpp_scram_candidates("somebody@example.com", "sha256")
	if string(again) != string(salt) || string(other) == string(salt) || !shaped.Match(other) {
		t.Errorf("THE POINT: the stand-in salts %q, %q and %q are not the same for an address and another for another", salt, again, other)
	}
}

// TestXMPPPasswordRevoked: revoking a minted password ends every stream it
// signed in with a reset, a resource waiting to be resumed among them, and the
// password signs in no more. A stream the account's other password signed in
// goes on, and a resource resumed on a stream signed in with the other
// password goes with that password, not the one it was bound with.
func TestXMPPPasswordRevoked(t *testing.T) {
	env := create_xmpp_server_env(t)
	phone := env.mint(t, env.alice, "x1", "Phone")
	laptop := env.mint(t, env.alice, "x1", "Laptop")
	waiting := func(resource string) {
		t.Helper()
		wait(t, "the resource to wait to be resumed", func() bool {
			r := xmpp_resource_get("alice@example.com", resource)
			if r == nil {
				return false
			}
			r.lock.Lock()
			defer r.lock.Unlock()
			return r.stream == nil
		})
	}
	managed := func(resource string) string {
		t.Helper()
		c := env.raw(t, "alice@example.com", phone, resource)
		c.send(`<enable xmlns="urn:xmpp:sm:3" resume="true"/>`)
		enabled := c.expect(t, "stream management enabled", "<enabled", `resume="true"`)
		c.conn.Close()
		waiting(resource)
		return regexp.MustCompile(`id="([^"]+)"`).FindStringSubmatch(enabled)[1]
	}

	desk := env.raw(t, "alice@example.com", phone, "desk")
	couch := env.raw(t, "alice@example.com", laptop, "couch")
	scram, err := env.connect(t, "alice@example.com", phone, "", sasl.ScramSha256)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { scram.session.Close() })
	managed("away")
	token := managed("moved")
	resumed := env.signed(t, "alice@example.com", laptop)
	if s := resumed.step(t, `<resume xmlns="urn:xmpp:sm:3" previd="`+token+`" h="0"/>`); s.name != "resumed" {
		t.Fatalf("the resumption: %s", s.text(s.space))
	}
	resumed.listen()

	token_delete(token_hash(phone))
	desk.expect(t, "THE POINT: the stream the revoked password signed in is reset", "<reset")
	wait(t, "THE POINT: the resource waiting to be resumed to end", func() bool { return xmpp_resource_get("alice@example.com", "away") == nil })
	wait(t, "THE POINT: the stream signed in by SCRAM to end", func() bool { return xmpp_resource_get("alice@example.com", scram.full.Resourcepart()) == nil })
	couch.silent(t, "the other password's stream was reset", "<reset")
	resumed.silent(t, "THE POINT: the stream resumed with the other password was reset", "<reset")
	if _, err := env.connect(t, "alice@example.com", phone, "", sasl.ScramSha256); err == nil || !strings.Contains(err.Error(), "not-authorized") {
		t.Errorf("the revoked password signed in: %v", err)
	}
	rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))

	token_delete(token_hash(laptop))
	resumed.expect(t, "THE POINT: the resumed stream ends with the password it resumed with", "<reset")
	couch.expect(t, "the other password's stream ends with it", "<reset")
}

// TestXMPPAccountRemoved: a hosted XMPP account going takes its minted
// passwords with it, off the Sessions page, and resets the clients they signed
// in, whichever way it goes: removed, its handle released, or its user
// deleted. Another account's password and client stay until theirs goes.
func TestXMPPAccountRemoved(t *testing.T) {
	env := create_xmpp_server_env(t)
	app := create_external_app("remover")
	permission_grant(env.alice, app.id, "accounts/write")
	listed := func(user *User) int {
		return len(token_list_kind(user, token_password))
	}

	phone := env.mint(t, env.alice, "x1", "Phone")
	other := env.mint(t, env.bob, "x2", "Phone")
	desk := env.raw(t, "alice@example.com", phone, "desk")
	kept := env.raw(t, "bob@example.com", other, "desk")
	if value, err := api_account_remove(reauthenticated_thread(create_test_thread(env.alice, app)), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("x1")}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v %v", value, err)
	}
	if n := listed(env.alice); n != 0 {
		t.Errorf("THE POINT: the removed account's passwords are still listed: %d", n)
	}
	desk.expect(t, "THE POINT: the removed account's client is reset", "<reset")
	kept.silent(t, "another account's client was reset", "<reset")
	if n := listed(env.bob); n != 1 {
		t.Errorf("another account's passwords = %d", n)
	}

	// The handle released: its accounts go, with their passwords.
	if err := handle_release(env.bob, "example.com", "bob"); err != nil {
		t.Fatal(err)
	}
	if n := listed(env.bob); n != 0 {
		t.Errorf("THE POINT: the passwords of an account whose handle was released are still listed: %d", n)
	}
	kept.expect(t, "THE POINT: the released handle's client is reset", "<reset")

	// The user deleted: their accounts' clients are reset with them.
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'carol', 'u-alice', 'handle', 1)")
	db_user(env.alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x3', 'xmpp', '', 'carol@example.com', '{\"hosted\":true,\"handle\":\"carol\",\"domain\":\"example.com\"}', 1, 1)")
	actor_register(env.alice, "x3", "xmpp", "example.com", "carol")
	laptop := env.mint(t, env.alice, "x3", "Laptop")
	couch := env.raw(t, "carol@example.com", laptop, "couch")
	// The rest of core's schema, which a purge goes through.
	db_create()
	if _, err := user_delete(env.alice.UID); err != nil {
		t.Fatal(err)
	}
	couch.expect(t, "THE POINT: a deleted user's client is reset", "<reset")
}

// TestXMPPPasswordRevokedWhileSigningIn: a password revoked while a client
// signs in with it opens nothing. Revoked after the sign-in and before the
// bind, the bind is refused; before a resumption, the resumption is; between
// the challenge and the proof, the proof is. A resource ended before its
// stream starts has the stream closed, not run.
func TestXMPPPasswordRevokedWhileSigningIn(t *testing.T) {
	env := create_xmpp_server_env(t)

	phone := env.mint(t, env.alice, "x1", "Phone")
	c := env.signed(t, "alice@example.com", phone)
	token_delete(token_hash(phone))
	if s := c.step(t, `<iq xmlns="jabber:client" type="set" id="b1"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind"><resource>desk</resource></bind></iq>`); !strings.Contains(s.text(s.space), "<reset") {
		t.Errorf("THE POINT: a bind after the password was revoked = %s", s.text(s.space))
	}
	if xmpp_resource_get("alice@example.com", "desk") != nil {
		t.Error("THE POINT: the resource stayed bound under a revoked password")
	}

	tablet := env.mint(t, env.alice, "x1", "Tablet")
	laptop := env.mint(t, env.alice, "x1", "Laptop")
	away := env.raw(t, "alice@example.com", tablet, "away")
	away.send(`<enable xmlns="urn:xmpp:sm:3" resume="true"/>`)
	enabled := away.expect(t, "stream management enabled", "<enabled", `resume="true"`)
	token := regexp.MustCompile(`id="([^"]+)"`).FindStringSubmatch(enabled)[1]
	away.conn.Close()
	wait(t, "the resource to wait to be resumed", func() bool {
		r := xmpp_resource_get("alice@example.com", "away")
		if r == nil {
			return false
		}
		r.lock.Lock()
		defer r.lock.Unlock()
		return r.stream == nil
	})
	again := env.signed(t, "alice@example.com", laptop)
	token_delete(token_hash(laptop))
	if s := again.step(t, `<resume xmlns="urn:xmpp:sm:3" previd="`+token+`" h="0"/>`); s.name != "failed" {
		t.Errorf("THE POINT: a resumption after the password was revoked = %s", s.text(s.space))
	}
	wait(t, "THE POINT: the resource a revoked password resumed to end", func() bool { return xmpp_resource_get("alice@example.com", "away") == nil })

	address := jid.MustParse("alice@example.com")
	full, _ := address.WithResource("late")
	r := xmpp_resource_new(env.alice, "x1", address, full)
	r.end("reset")
	server, client := net.Pipe()
	t.Cleanup(func() { server.Close(); client.Close() })
	done := make(chan struct{})
	go func() { xmpp_client_run(r, xmpp_conn_new(server, 1<<20)); close(done) }()
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 512)
	n, _ := client.Read(buffer)
	if !strings.Contains(string(buffer[:n]), "<reset") {
		t.Errorf("THE POINT: the stream of a resource already ended was not reset: %q", buffer[:n])
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: the stream of a resource already ended was run")
	}

	// Last, as the hook revokes every password of the account.
	scram := env.mint(t, env.alice, "x1", "Scram")
	saved := password_read
	password_read = func(hash string) { token_delete(hash) }
	t.Cleanup(func() { password_read = saved })
	if _, err := env.connect(t, "alice@example.com", scram, "", sasl.ScramSha256); err == nil || !strings.Contains(err.Error(), "not-authorized") {
		t.Errorf("THE POINT: the proof of a password revoked after the challenge: %v", err)
	}
	password_read = saved
	rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))
}

// An xmpp_stalled is a client's stream that has stopped reading: nothing
// written to it, nor its ending, returns until it is released.
type xmpp_stalled struct{ release chan struct{} }

func (s *xmpp_stalled) header() (map[string]string, error)        { return nil, io.EOF }
func (s *xmpp_stalled) open(string, string, string, string) error { return nil }
func (s *xmpp_stalled) next() (*xmpp_stanza, error)               { <-s.release; return nil, io.EOF }
func (s *xmpp_stalled) write(string) error                        { <-s.release; return nil }
func (s *xmpp_stalled) fail(string)                               { <-s.release }
func (s *xmpp_stalled) close()                                    { <-s.release }
func (s *xmpp_stalled) abort()                                    {}
func (s *xmpp_stalled) restart()                                  {}
func (s *xmpp_stalled) deadline(time.Time)                        {}

// TestXMPPRevocationNotHeldUp: a client that has stopped reading neither holds
// up the revocation of its password nor keeps the password's other clients
// live meanwhile.
func TestXMPPRevocationNotHeldUp(t *testing.T) {
	env := create_xmpp_server_env(t)
	phone := env.mint(t, env.alice, "x1", "Phone")
	stalled := &xmpp_stalled{release: make(chan struct{})}
	t.Cleanup(func() { close(stalled.release) })
	address := jid.MustParse("alice@example.com")
	full, _ := address.WithResource("stalled")
	r := xmpp_resource_new(env.alice, "x1", address, full)
	r.password, r.stream = token_hash(phone), stalled
	xmpp_resources_lock.Lock()
	if xmpp_resources[address.String()] == nil {
		xmpp_resources[address.String()] = map[string]*xmpp_resource{}
	}
	xmpp_resources[address.String()]["stalled"] = r
	xmpp_resources_lock.Unlock()
	desk := env.raw(t, "alice@example.com", phone, "desk")

	deleted := make(chan struct{})
	go func() { token_delete(token_hash(phone)); close(deleted) }()
	select {
	case <-deleted:
	case <-time.After(3 * time.Second):
		t.Error("THE POINT: the revocation waited on a client that stopped reading")
	}
	desk.expect(t, "THE POINT: the password's other client reset meanwhile", "<reset")
}

// An xmpp_raw_client is a client written stanza by stanza, for what the
// other implementation cannot ask: what it received, as text.
type xmpp_raw_client struct {
	x        *xmpp_conn
	conn     net.Conn
	full     string
	features string
	lock     sync.Mutex
	received []string
}

// raw signs a client in by PLAIN and binds the resource asked for.
func (env *xmpp_env) raw(t *testing.T, address string, password string, resource string) *xmpp_raw_client {
	t.Helper()
	c := env.signed(t, address, password)
	s := c.step(t, `<iq xmlns="jabber:client" type="set" id="b1"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind"><resource>`+resource+`</resource></bind></iq>`)
	var bound struct {
		JID string `xml:"bind>jid"`
	}
	s.decode(&bound)
	c.full = bound.JID
	c.listen()
	return c
}

// signed signs a client in by PLAIN on a new stream, before it binds a
// resource: its stream's features are kept.
func (env *xmpp_env) signed(t *testing.T, address string, password string) *xmpp_raw_client {
	t.Helper()
	conn, err := net.Dial("tcp", env.client)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	local, domain, _ := strings.Cut(address, "@")
	c := &xmpp_raw_client{x: xmpp_conn_new(conn, 1<<20), conn: conn}
	begin := func() {
		t.Helper()
		c.x.write(`<?xml version='1.0'?><stream:stream xmlns="jabber:client" xmlns:stream="http://etherx.jabber.org/streams" to="` + domain + `" version="1.0">`)
		if _, err := c.x.header(); err != nil {
			t.Fatalf("raw client header: %v", err)
		}
		c.features = c.step(t, "").inner
	}
	begin()
	if s := c.step(t, `<starttls xmlns="urn:ietf:params:xml:ns:xmpp-tls"/>`); s.name != "proceed" {
		t.Fatalf("starttls answered %s", s.name)
	}
	secured := tls.Client(conn, &tls.Config{ServerName: domain, RootCAs: env.roots})
	if err := secured.Handshake(); err != nil {
		t.Fatal(err)
	}
	c.conn = secured
	c.x = xmpp_conn_new(secured, 1<<20)
	begin()
	credentials := base64.StdEncoding.EncodeToString([]byte("\x00" + local + "\x00" + password))
	if s := c.step(t, `<auth xmlns="urn:ietf:params:xml:ns:xmpp-sasl" mechanism="PLAIN">`+credentials+`</auth>`); s.name != "success" {
		t.Fatalf("auth answered %s", s.name)
	}
	c.x.restart()
	begin()
	return c
}

// step writes text, where there is any, and reads what comes next.
func (c *xmpp_raw_client) step(t *testing.T, text string) *xmpp_stanza {
	t.Helper()
	if text != "" {
		c.x.write(text)
	}
	s, err := c.x.next()
	if err != nil {
		t.Fatalf("raw client: %v", err)
	}
	return s
}

// listen keeps what arrives from now on, in the background.
func (c *xmpp_raw_client) listen() {
	c.conn.SetDeadline(time.Time{})
	go func() {
		for {
			s, err := c.x.next()
			if err != nil {
				c.lock.Lock()
				c.received = append(c.received, fmt.Sprintf("<closed>%v</closed>", err))
				c.lock.Unlock()
				return
			}
			c.lock.Lock()
			c.received = append(c.received, s.text(s.space))
			c.lock.Unlock()
		}
	}()
}

// forget drops what the client has received so far, under the lock its
// listener keeps it under.
func (c *xmpp_raw_client) forget() {
	c.lock.Lock()
	c.received = nil
	c.lock.Unlock()
}

// send writes a stanza from the client.
func (c *xmpp_raw_client) send(text string) {
	c.x.write(text)
}

// heard answers what the client received that contains every part.
func (c *xmpp_raw_client) heard(parts ...string) []string {
	c.lock.Lock()
	defer c.lock.Unlock()
	var out []string
	for _, text := range c.received {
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

// silent checks that nothing with every part arrives within a moment.
func (c *xmpp_raw_client) silent(t *testing.T, what string, parts ...string) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	if heard := c.heard(parts...); len(heard) > 0 {
		t.Errorf("%s: %v", what, heard)
	}
}

// expect waits for a stanza with every part, and answers it.
func (c *xmpp_raw_client) expect(t *testing.T, what string, parts ...string) string {
	t.Helper()
	var found string
	wait(t, what, func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		for _, text := range c.received {
			all := true
			for _, part := range parts {
				all = all && strings.Contains(text, part)
			}
			if all {
				found = text
				return true
			}
		}
		return false
	})
	return found
}

// TestXMPPListeners: a listener whose port is taken makes XMPP unavailable on
// the Status page, with the reason, logged once however often it is tried,
// and is tried again until it opens; switching XMPP off closes the listener,
// and on again opens it.
func TestXMPPListeners(t *testing.T) {
	create_xmpp_server_env(t)
	taken, _ := net.Listen("tcp", "127.0.0.1:0")
	defer taken.Close()
	_, port, _ := net.SplitHostPort(taken.Addr().String())
	saved_address, saved_ports, saved_retry := xmpp_listen_address, xmpp_ports, xmpp_listen_retry
	xmpp_listen_address = "127.0.0.1"
	xmpp_ports = map[string]int{"client": 0, "direct": 0, "server": int(atoi(port, 0))}
	xmpp_listen_retry = 20 * time.Millisecond
	log_repeat_mutex.Lock()
	log_repeat_state = map[string]*log_repeat_record{}
	log_repeat_mutex.Unlock()
	captured := log_captured(t)
	// The manager ends before the settings it reads are put back.
	stop, done := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		<-done
		xmpp_listen_address, xmpp_ports, xmpp_listen_retry = saved_address, saved_ports, saved_retry
		setting_set("xmpp", "true")
	})
	go func() {
		xmpp_listen_manager(stop)
		close(done)
	}()
	wait(t, "the listener to fail", func() bool { return xmpp_unavailable() == "port" })
	if state, reason := network_state("xmpp"); state != "unavailable" || reason != "port" {
		t.Errorf("state = %s %s", state, reason)
	}
	time.Sleep(10 * xmpp_listen_retry)
	refusals := 0
	for _, line := range captured.copied() {
		if strings.Contains(line, "listener on port "+port+" not opened") {
			refusals++
		}
	}
	if refusals != 1 {
		t.Errorf("THE POINT: a port held through ten tries was logged %d times, want once", refusals)
	}
	taken.Close()
	wait(t, "THE POINT: the listener tried again until it opens", func() bool { return xmpp_unavailable() == "" })
	connects := func() bool {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, time.Second)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}
	if !connects() {
		t.Fatal("CONTROL: the open listener takes no connection")
	}

	setting_set("xmpp", "false")
	wait(t, "THE POINT: switching XMPP off closes the listener", func() bool { return !connects() })
	if reason := xmpp_unavailable(); reason != "" {
		t.Errorf("XMPP switched off is unavailable for %q", reason)
	}
	setting_set("xmpp", "true")
	wait(t, "THE POINT: switching XMPP on again opens the listener", connects)
}

// xmpp_stream_over reads a stream written as text, as a connection's.
func xmpp_stream_over(text string, maximum int) *xmpp_conn {
	server, client := net.Pipe()
	go func() {
		client.Write([]byte(text))
		client.Close()
	}()
	return xmpp_conn_new(server, maximum)
}

// TestXMPPStanzaChecked: a stanza is refused with the stream error its
// content calls for - a prefix declared nowhere, a comment, processing
// instruction or declaration, an attribute written twice or twice by
// namespace, an end that does not match its start, or content that writes out
// too large - and one taken is written out again with every element naming
// its namespace and every prefixed attribute declaring its prefix, those of
// the stream's header and of the elements around it included, so that a part
// taken from it stands on its own.
func TestXMPPStanzaChecked(t *testing.T) {
	for _, c := range []struct {
		name      string
		text      string
		condition string
	}{
		{"a prefix declared nowhere", `<message xmlns="jabber:client" to="bob@example.com"><a:b/></message>`, "bad-namespace-prefix"},
		{"an attribute's prefix declared nowhere", `<message xmlns="jabber:client"><x a:b="1"/></message>`, "bad-namespace-prefix"},
		{"a comment", `<message xmlns="jabber:client"><body>hi<!-- there --></body></message>`, "restricted-xml"},
		{"a processing instruction", `<message xmlns="jabber:client"><?mochi now?></message>`, "restricted-xml"},
		{"a declaration", `<message xmlns="jabber:client"><!DOCTYPE x [<!ENTITY y "z">]></message>`, "restricted-xml"},
		{"the stanza's attribute twice", `<message xmlns="jabber:client" type="chat" type="groupchat"/>`, "not-well-formed"},
		{"an attribute twice inside", `<message xmlns="jabber:client"><x a="1" a="2"/></message>`, "not-well-formed"},
		{"an attribute twice by namespace", `<message xmlns="jabber:client" xmlns:p="urn:p" xmlns:q="urn:p"><x p:a="1" q:a="2"/></message>`, "not-well-formed"},
		{"an end that is not the start's", `<message xmlns="jabber:client"><a:x xmlns:a="urn:x" xmlns:b="urn:x"></b:x></message>`, "not-well-formed"},
		{"a prefix undeclared", `<message xmlns="jabber:client"><x xmlns:p=""/></message>`, "not-well-formed"},
	} {
		_, err := xmpp_parse(c.text)
		if condition := xmpp_condition_of(err); condition != c.condition {
			t.Errorf("THE POINT: %s: %q (%v), not %q", c.name, condition, err, c.condition)
		}
	}

	s, err := xmpp_parse(`<message xmlns="jabber:client" xmlns:x="urn:x" to="a@example.com" xml:lang="en"><x:y x:z="1" a="2" xml:lang="de"><x:w/>this &amp; &lt;that&gt; ]]&gt;</x:y><body>hi</body><q xmlns="urn:q"><r xmlns=""/></q></message>`)
	if err != nil {
		t.Fatal(err)
	}
	if want := `<y xmlns="urn:x" xmlns:x="urn:x" x:z="1" a="2" xml:lang="de"><w/>this &amp; &lt;that> ]]&gt;</y><body>hi</body><q xmlns="urn:q"><r xmlns=""/></q>`; s.inner != want {
		t.Errorf("THE POINT: written out again as\n%s\nnot\n%s", s.inner, want)
	}
	if text := s.text(xmpp_ns_server); text != `<message xmlns="jabber:server" to="a@example.com" xml:lang="en">`+s.inner+`</message>` {
		t.Errorf("the stanza: %s", text)
	}

	// The stream header's namespaces are the stanza's to use, and are
	// declared where they are used.
	x := xmpp_stream_over(`<?xml version='1.0'?><stream:stream xmlns="jabber:client" xmlns:stream="`+xmpp_ns_stream+`" xmlns:x="urn:x" to="example.com"><message><x:y/></message><stream:features/></stream:stream>`, 1<<20)
	if _, err := x.header(); err != nil {
		t.Fatal(err)
	}
	if s, err := x.next(); err != nil || s.space != xmpp_ns_client || s.inner != `<y xmlns="urn:x"/>` {
		t.Errorf("THE POINT: a prefix the stream's header declares: %v %+v", err, s)
	}
	if s, err := x.next(); err != nil || s.space != xmpp_ns_stream || s.name != "features" {
		t.Errorf("an element in the stream's own namespace: %v %+v", err, s)
	}
	if _, err := x.next(); err != io.EOF {
		t.Errorf("the stream's end: %v", err)
	}
	broken := xmpp_stream_over(`<stream:stream xmlns="jabber:client" xmlns:stream="`+xmpp_ns_stream+`" to="example.com"><message/>`, 1<<20)
	broken.header()
	broken.next()
	if _, err := broken.next(); err == nil || err == io.EOF {
		t.Errorf("a stream that stops before its end: %v", err)
	}

	// A part taken from inside a stanza stands on its own, in the namespaces
	// declared on the elements around it.
	iq, err := xmpp_parse(`<iq xmlns="jabber:client" type="set" xmlns:x="urn:x"><pubsub xmlns="` + xmpp_ns_pubsub + `"><publish node="n"><item id="i"><x:y x:z="1"/><plain/></item></publish></pubsub></iq>`)
	if err != nil {
		t.Fatal(err)
	}
	var request xmpp_pep_request
	if err := iq.decode(&request); err != nil || request.Pubsub == nil || request.Pubsub.Publish == nil || request.Pubsub.Publish.Item == nil {
		t.Fatalf("the request: %v", err)
	}
	payload, err := xmpp_fragment(request.Pubsub.Publish.Item.Inner, xmpp_ns_pubsub)
	if want := `<y xmlns="urn:x" xmlns:x="urn:x" x:z="1"/><plain xmlns="` + xmpp_ns_pubsub + `"/>`; err != nil || payload != want {
		t.Errorf("THE POINT: the item taken out: %v\n%s\nnot\n%s", err, payload, want)
	}

	// Written out larger than the stream's stanzas may be: a prefix with a
	// long name declared once on the header and used on many elements.
	long := strings.Repeat("u", 1000)
	large := xmpp_stream_over(`<stream:stream xmlns="jabber:client" xmlns:stream="`+xmpp_ns_stream+`" xmlns:p="urn:`+long+`" to="example.com"><message>`+strings.Repeat(`<b p:c=""/>`, 40)+`</message>`, 4096)
	if _, err := large.header(); err != nil {
		t.Fatal(err)
	}
	if _, err := large.next(); xmpp_condition_of(err) != "policy-violation" {
		t.Errorf("THE POINT: a stanza written out too large: %v", err)
	}
}

// TestXMPPStanzaScope: a namespace an element declares is in scope inside it
// and nowhere after its end, where the one it hid, declared around it or on
// the stream's header, is in scope again.
func TestXMPPStanzaScope(t *testing.T) {
	if _, err := xmpp_parse(`<message xmlns="jabber:client"><a xmlns:p="urn:p"><p:b/></a><p:c/></message>`); xmpp_condition_of(err) != "bad-namespace-prefix" {
		t.Errorf("THE POINT: a prefix used after the end of the element declaring it: %v", err)
	}
	s, err := xmpp_parse(`<message xmlns="jabber:client" xmlns:p="urn:outer"><a xmlns:p="urn:inner"><p:b p:d="1"/><e xmlns="urn:e"><f/></e><g/></a><p:c/><h/></message>`)
	if err != nil {
		t.Fatal(err)
	}
	if want := `<a><b xmlns="urn:inner" xmlns:p="urn:inner" p:d="1"/><e xmlns="urn:e"><f/></e><g/></a><c xmlns="urn:outer"/><h/>`; s.inner != want {
		t.Errorf("THE POINT: the namespaces hidden inside an element, in scope again after it:\n%s\nnot\n%s", s.inner, want)
	}
	x := xmpp_stream_over(`<stream:stream xmlns="jabber:client" xmlns:stream="`+xmpp_ns_stream+`" xmlns:p="urn:header" to="example.com"><message xmlns:p="urn:stanza"><p:a/></message><message><p:b/></message></stream:stream>`, 1<<20)
	if _, err := x.header(); err != nil {
		t.Fatal(err)
	}
	if s, err := x.next(); err != nil || s.inner != `<a xmlns="urn:stanza"/>` {
		t.Errorf("the stanza's own declaration over the header's: %v %+v", err, s)
	}
	if s, err := x.next(); err != nil || s.inner != `<b xmlns="urn:header"/>` {
		t.Errorf("THE POINT: the header's declaration in the next stanza: %v %+v", err, s)
	}
}

// TestXMPPStanzaDepth: an element nested deeper than xmpp_depth is refused
// with policy-violation, by a stream on the client or server port, a
// WebSocket's message and a BOSH request alike, and one at the depth is
// taken. What reading an element holds grows with the declarations it
// carries, not with their depth times their number: a client's largest
// stanza, every level to the depth declaring prefixes of its own and naming
// itself by the outermost's, is read in a few megabytes and well within a
// second, where a scope copied at each level held tens of millions of
// bindings in one element.
func TestXMPPStanzaDepth(t *testing.T) {
	nested := func(levels int) string {
		return `<message xmlns="jabber:client">` + strings.Repeat(`<a>`, levels-1) + strings.Repeat(`</a>`, levels-1) + `</message>`
	}
	if _, err := xmpp_parse(nested(xmpp_depth)); err != nil {
		t.Errorf("a stanza nested to the depth: %v", err)
	}
	if _, err := xmpp_parse(nested(xmpp_depth + 1)); xmpp_condition_of(err) != "policy-violation" {
		t.Errorf("THE POINT: a WebSocket's stanza nested past the depth: %v", err)
	}
	header := `<stream:stream xmlns="jabber:client" xmlns:stream="` + xmpp_ns_stream + `" to="example.com">`
	x := xmpp_stream_over(header+nested(xmpp_depth)+nested(xmpp_depth+1), xmpp_stanza_client)
	if _, err := x.header(); err != nil {
		t.Fatal(err)
	}
	if _, err := x.next(); err != nil {
		t.Errorf("a stream's stanza nested to the depth: %v", err)
	}
	if _, err := x.next(); xmpp_condition_of(err) != "policy-violation" {
		t.Errorf("THE POINT: a stream's stanza nested past the depth: %v", err)
	}
	if _, err := xmpp_bosh_read(`<body xmlns="` + xmpp_ns_bosh + `" rid="5">` + nested(xmpp_depth+1) + `</body>`); xmpp_condition_of(err) != "policy-violation" {
		t.Errorf("THE POINT: a BOSH request's stanza nested past the depth: %v", err)
	}

	// The largest stanza a client may send, each level declaring prefixes no
	// other level has, as many as fit.
	prefix := func(i int) string {
		return string([]byte{'a' + byte(i/17576%26), 'a' + byte(i/676%26), 'a' + byte(i/26%26), 'a' + byte(i%26)})
	}
	var b strings.Builder
	b.WriteString(`<message xmlns="jabber:client">`)
	budget := (xmpp_stanza_client - 8192) / (xmpp_depth - 1)
	declared := 0
	for level := 1; level < xmpp_depth; level++ {
		first := declared
		start := `<` + prefix(0) + `:a`
		if level == 1 {
			start = `<a`
		}
		var opening strings.Builder
		opening.WriteString(start)
		for opening.Len()+len(` xmlns:aaaa="c">`)+len(`</aaaa:a>`) < budget {
			opening.WriteString(` xmlns:` + prefix(declared) + `="c"`)
			declared++
		}
		if level == 1 && declared == first {
			t.Fatal("the outermost level declares nothing")
		}
		b.WriteString(opening.String() + `>`)
	}
	for level := xmpp_depth - 1; level > 1; level-- {
		b.WriteString(`</` + prefix(0) + `:a>`)
	}
	b.WriteString(`</a></message>`)
	text := b.String()
	if len(text) > xmpp_stanza_client-4096 || declared < 10000 {
		t.Fatalf("the stanza is %d bytes with %d declarations", len(text), declared)
	}
	x = xmpp_stream_over(header+text, xmpp_stanza_client)
	if _, err := x.header(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	began := time.Now()
	s, err := x.next()
	took := time.Since(began)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("the largest stanza nested to the depth: %v", err)
	}
	if !strings.HasPrefix(s.inner, `<a><a xmlns="c">`) {
		t.Errorf("the largest stanza written out as %.60s...", s.inner)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 32<<20 {
		t.Errorf("THE POINT: reading a stanza of %d bytes with %d declarations nested %d deep allocated %d bytes", len(text), declared, xmpp_depth, allocated)
	}
	if took > 5*time.Second {
		t.Errorf("THE POINT: reading a stanza of %d bytes with %d declarations nested %d deep took %v", len(text), declared, xmpp_depth, took)
	}
	t.Logf("%d bytes, %d declarations, %d deep: %d bytes allocated in %v", len(text), declared, xmpp_depth, after.TotalAlloc-before.TotalAlloc, took)

	// Half a client's largest stanza declarations and half elements, each
	// resolving its name, is read about as fast as the same elements with no
	// declarations: no name is found by passing over every declaration made
	// before it, which took tens of times as long. The fastest of a few reads
	// of each is compared, so a busy machine slows both alike.
	timed := func(text string) time.Duration {
		t.Helper()
		var fastest time.Duration
		for i := range 3 {
			x := xmpp_stream_over(header+text, xmpp_stanza_client)
			if _, err := x.header(); err != nil {
				t.Fatal(err)
			}
			began := time.Now()
			if _, err := x.next(); err != nil {
				t.Fatalf("a stanza of %d bytes: %v", len(text), err)
			}
			if took := time.Since(began); i == 0 || took < fastest {
				fastest = took
			}
		}
		return fastest
	}
	b.Reset()
	b.WriteString(`<message xmlns="jabber:client"`)
	for i := 0; b.Len() < (xmpp_stanza_client-8192)/2; i++ {
		b.WriteString(` xmlns:` + prefix(i) + `="c"`)
	}
	b.WriteString(`>`)
	elements := (xmpp_stanza_client - 8192 - b.Len()) / len(`<b/>`)
	b.WriteString(strings.Repeat(`<b/>`, elements) + `</message>`)
	wide := timed(b.String())
	plain := timed(`<message xmlns="jabber:client">` + strings.Repeat(`<b/>`, elements) + `</message>`)
	if wide > 3*plain+30*time.Millisecond {
		t.Errorf("THE POINT: %d elements under %d bytes of declarations read in %v, the same elements alone in %v", elements, b.Len()-elements*len(`<b/>`), wide, plain)
	}
	t.Logf("%d elements under declarations in %v, alone in %v", elements, wide, plain)
}

// TestXMPPStanzaCheckedEndsStreams: a client's stanza with a prefix declared
// nowhere ends its stream with bad-namespace-prefix and reaches no one; a
// BOSH request carrying a comment ends its session with the stream error; and
// an encrypted message's content the archive gives back is given checked.
func TestXMPPStanzaCheckedEndsStreams(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.bob, "alice@example.com")
	_, b := env.pair(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Desk"), "desk")
	alice.send(`<message xmlns="jabber:client" to="bob@example.com" type="chat" id="u1"><a:b/><body>Unbound</body></message>`)
	alice.expect(t, "THE POINT: the stream ended for the prefix", "bad-namespace-prefix")
	b.silent(t, "THE POINT: the stanza reached bob", "Unbound")
	wait(t, "the resource to end", func() bool { return xmpp_resource_get("alice@example.com", "desk") == nil })

	body, err := xmpp_bosh_read(`<body xmlns="` + xmpp_ns_bosh + `" rid="5" sid="s1"><message xmlns="jabber:client"><!-- c --></message></body>`)
	if xmpp_condition_of(err) != "restricted-xml" || body == nil || body.attrs["sid"] != "s1" {
		t.Errorf("THE POINT: a BOSH body carrying a comment: %v %+v", err, body)
	}
	web := xmpp_web(t)
	session := &xmpp_bosh_client{address: web.URL + "/xmpp/bosh", rid: 30}
	first := session.post(t, `to="example.com" wait="2" hold="1" ver="1.6" xmlns:xmpp="urn:xmpp:xbosh" xmpp:version="1.0"`, "")
	match := regexp.MustCompile(`sid="([^"]+)"`).FindStringSubmatch(first)
	if match == nil {
		t.Fatalf("the session's first answer: %s", first)
	}
	session.sid = match[1]
	if answer := session.post(t, "", `<message xmlns="jabber:client" to="bob@example.com"><!-- c --></message>`); !strings.Contains(answer, "remote-stream-error") || !strings.Contains(answer, "<restricted-xml") {
		t.Errorf("THE POINT: the session's answer to a comment: %s", answer)
	}
	if answer := session.post(t, "", ""); !strings.Contains(answer, `type="terminate"`) {
		t.Errorf("THE POINT: the session after the stream error: %s", answer)
	}
	if body, err := xmpp_bosh_read(`<body xmlns="` + xmpp_ns_bosh + `" xmlns:x="urn:x" rid="5"><message xmlns="jabber:client"><x:y/></message></body>`); err != nil || len(body.stanzas) != 1 || body.stanzas[0].inner != `<y xmlns="urn:x"/>` {
		t.Errorf("THE POINT: a prefix the body declares: %v %+v", err, body)
	}

	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	message := func(payload string) string {
		items := xmpp_archive_items(a, map[string]any{"archive": "a1", "person": "xmpp:bob@example.com", "id": "m1", "body": "Text", "payload": payload, "created": int64(1)})
		if len(items) != 1 {
			t.Fatalf("items = %v", items)
		}
		return items[0].text
	}
	if text := message(`<encrypted xmlns="eu.siacs.conversations.axolotl"><!-- c --></encrypted>`); strings.Contains(text, "encrypted") || !strings.Contains(text, "Text") {
		t.Errorf("THE POINT: content with a comment given back: %s", text)
	}
	if text := message(`<o:encrypted xmlns:o="urn:xmpp:omemo:2"/>`); !strings.Contains(text, `<encrypted xmlns="urn:xmpp:omemo:2"/>`) {
		t.Errorf("THE POINT: content given back as it was written: %s", text)
	}

	// An item published is kept standing on its own.
	iq, err := xmpp_parse(`<iq xmlns="jabber:client" type="set" id="p1" xmlns:x="urn:x"><pubsub xmlns="` + xmpp_ns_pubsub + `"><publish node="urn:test"><item id="i1"><x:y x:z="1"/><plain/></item></publish></pubsub></iq>`)
	if err != nil {
		t.Fatal(err)
	}
	if reply := xmpp_pep_iq(a, iq); reply == nil || reply.get("type") != "result" {
		t.Errorf("THE POINT: the publish: %+v", reply)
	}
	row, _ := db_user_brief(env.alice, "networks").row("select payload from items where account='x1' and node='urn:test' and item='i1'")
	if payload, want := row_string(row, "payload"), `<y xmlns="urn:x" xmlns:x="urn:x" x:z="1"/><plain xmlns="`+xmpp_ns_pubsub+`"/>`; payload != want {
		t.Errorf("THE POINT: the item kept as\n%s\nnot\n%s", payload, want)
	}

	// A push's options are kept with the prefixes declared around them.
	enable, err := xmpp_parse(`<iq xmlns="jabber:client" type="set" id="e1" xmlns:p="urn:p"><enable xmlns="urn:xmpp:push:0" jid="push.remote.test" node="n1"><x xmlns="jabber:x:data" type="submit"><field var="secret" p:a="1"><value>s</value></field></x></enable></iq>`)
	if err != nil {
		t.Fatal(err)
	}
	if reply := xmpp_push_iq(a, enable, "enable"); reply == nil || reply.get("type") != "result" {
		t.Errorf("THE POINT: push options using a prefix declared around them: %+v", reply)
	}
	row, _ = db_user_brief(env.alice, "networks").row("select options from pushes where account='x1'")
	if options := row_string(row, "options"); !strings.Contains(options, `<field var="secret" xmlns:p="urn:p" p:a="1">`) {
		t.Errorf("THE POINT: the push's options kept as %s", options)
	}
}

// TestXMPPStreamsAdmittedByNetwork: a stream not yet signed in is held to the
// cap of every network its address is in, an IPv6 /64, /56 and /48 and an
// IPv4 address and /24, so many addresses of one network take no more than its
// broadest share; a stream that ends gives its place back at each.
func TestXMPPStreamsAdmittedByNetwork(t *testing.T) {
	pool := xmpp_pool_new(10000)
	admit := func(count int, format string, start int) []*xmpp_admission {
		t.Helper()
		admitted := []*xmpp_admission{}
		for i := 0; i < count; i++ {
			a := xmpp_admit(fmt.Sprintf(format, start+i), pool)
			if a == nil {
				t.Fatalf("CONTROL: %s refused", fmt.Sprintf(format, start+i))
			}
			admitted = append(admitted, a)
		}
		return admitted
	}

	admit(20, "2001:db8:0:100::%x", 1)
	if xmpp_admit("2001:db8:0:100::ff", pool) != nil {
		t.Error("a /64 took more than its streams")
	}
	admit(20, "2001:db8:0:101::%x", 1)
	admit(10, "2001:db8:0:102::%x", 1)
	if xmpp_admit("2001:db8:0:103::1", pool) != nil {
		t.Error("THE POINT: a /56's fresh /64 took more than the /56's streams")
	}
	admit(20, "2001:db8:0:200::%x", 1)
	admit(20, "2001:db8:0:201::%x", 1)
	admit(10, "2001:db8:0:202::%x", 1)
	if xmpp_admit("2001:db8:0:300::1", pool) != nil {
		t.Error("THE POINT: a /48's fresh /56 took more than the /48's streams")
	}
	if xmpp_admit("2001:db8:1::1", pool) == nil {
		t.Error("another /48 was refused")
	}

	same := []*xmpp_admission{}
	for i := 0; i < 20; i++ {
		a := xmpp_admit("198.51.100.1", pool)
		if a == nil {
			t.Fatalf("CONTROL: stream %d from one address refused", i+1)
		}
		same = append(same, a)
	}
	if xmpp_admit("198.51.100.1", pool) != nil {
		t.Error("an IPv4 address took more than its streams")
	}
	admit(30, "198.51.100.%d", 100)
	if xmpp_admit("198.51.100.200", pool) != nil {
		t.Error("THE POINT: a /24's fresh address took more than the /24's streams")
	}
	same[0].release()
	same[0].release()
	if xmpp_admit("198.51.100.200", pool) == nil {
		t.Error("THE POINT: a stream that ended did not give its /24's place back")
	}
	if xmpp_admit("198.51.100.201", pool) != nil {
		t.Error("a stream released twice gave its place back twice")
	}
	if xmpp_admit("203.0.113.1", pool) == nil {
		t.Error("another /24 was refused")
	}
}

// TestXMPPStreamsShedWhenFull: a full pool takes a newcomer by shedding the
// oldest stream of the network it holds most of, ending it, rather than
// refusing; a newcomer from that network itself is refused, and a stream shed
// before it could be ended is ended as soon as it can be.
func TestXMPPStreamsShedWhenFull(t *testing.T) {
	pool := xmpp_pool_new(6)
	ended := map[string]bool{}
	admit := func(address string) *xmpp_admission {
		t.Helper()
		a := xmpp_admit(address, pool)
		if a != nil {
			a.closing(func() { ended[address] = true })
		}
		return a
	}
	for _, address := range []string{"198.51.100.1", "203.0.113.1", "203.0.113.2", "198.51.100.2", "203.0.113.3", "203.0.113.4"} {
		if admit(address) == nil {
			t.Fatalf("CONTROL: %s refused below the cap", address)
		}
	}

	newcomer := admit("192.0.2.1")
	if newcomer == nil {
		t.Fatal("THE POINT: a full pool refused a newcomer from a network it holds none of")
	}
	if !ended["203.0.113.1"] || len(ended) != 1 {
		t.Errorf("THE POINT: the pool shed %v, want the oldest of 203.0.113.0/24 alone", ended)
	}
	if pool.order.Len() != 6 || pool.counts["203.0.113.0/24"] != 3 {
		t.Errorf("the pool holds %d, %d of the shed network", pool.order.Len(), pool.counts["203.0.113.0/24"])
	}
	if admit("203.0.113.9") != nil {
		t.Error("a newcomer from the network the pool holds most of shed its own")
	}
	newcomer.release()
	if pool.order.Len() != 5 {
		t.Errorf("a release left %d in the pool, want 5", pool.order.Len())
	}

	early := xmpp_pool_new(1)
	first := xmpp_admit("10.0.0.1", early)
	if xmpp_admit("10.1.0.1", early) == nil {
		t.Fatal("CONTROL: the second stream was refused")
	}
	shed := false
	first.closing(func() { shed = true })
	if !shed {
		t.Error("THE POINT: a stream shed before it could be ended kept running")
	}
}

// TestXMPPStreamsAdmitted: an address may hold only so many streams not yet
// signed in, whatever carries them: one more is closed at once, a stream
// that signs in gives its place up, and one that ends gives it back.
func TestXMPPStreamsAdmitted(t *testing.T) {
	saved := xmpp_unproven_four
	xmpp_unproven_four = []xmpp_breadth{{32, 2}, {24, 50}}
	t.Cleanup(func() { xmpp_unproven_four = saved })
	env := create_xmpp_server_env(t)
	unproven := func(pool *xmpp_pool) int {
		xmpp_unproven_lock.Lock()
		defer xmpp_unproven_lock.Unlock()
		return pool.counts["127.0.0.1/32"]
	}
	open := func(address string, local string) net.Conn {
		dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(local)}}
		conn, err := dialer.Dial("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	closed := func(conn net.Conn) bool {
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, err := conn.Read(make([]byte, 1))
		return err == io.EOF
	}
	first, second := open(env.client, "127.0.0.1"), open(env.client, "127.0.0.1")
	wait(t, "the two streams taken", func() bool { return unproven(xmpp_unproven_clients) == 2 })
	if third := open(env.client, "127.0.0.1"); !closed(third) {
		t.Error("THE POINT: a third stream not yet signed in was taken")
	}
	link := open(env.server, "127.0.0.1")
	wait(t, "THE POINT: a server's link taken from its own pool while the address's clients are full", func() bool { return unproven(xmpp_unproven_servers) == 1 })
	link.Close()
	second.Close()
	wait(t, "THE POINT: the place of a stream that ended given back", func() bool { return unproven(xmpp_unproven_clients) == 1 })
	env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Desk"), "desk")
	if n := unproven(xmpp_unproven_clients); n != 1 {
		t.Errorf("THE POINT: a stream that signed in kept its place: %d", n)
	}

	// A full pool sheds the oldest stream of the network it holds most of to
	// take a newcomer from another.
	xmpp_unproven_lock.Lock()
	maximum := xmpp_unproven_clients.maximum
	xmpp_unproven_clients.maximum = xmpp_unproven_clients.order.Len()
	xmpp_unproven_lock.Unlock()
	t.Cleanup(func() {
		xmpp_unproven_lock.Lock()
		xmpp_unproven_clients.maximum = maximum
		xmpp_unproven_lock.Unlock()
	})
	newcomer := open(env.client, "127.0.1.1")
	if !closed(first) {
		t.Error("THE POINT: a full pool did not shed the oldest stream of the network it holds most of")
	}
	wait(t, "the newcomer taken", func() bool {
		xmpp_unproven_lock.Lock()
		defer xmpp_unproven_lock.Unlock()
		return xmpp_unproven_clients.counts["127.0.1.1/32"] == 1
	})
	newcomer.Close()
	wait(t, "the newcomer's place given back", func() bool {
		xmpp_unproven_lock.Lock()
		defer xmpp_unproven_lock.Unlock()
		return xmpp_unproven_clients.counts["127.0.1.1/32"] == 0
	})
	xmpp_unproven_lock.Lock()
	xmpp_unproven_clients.maximum = maximum
	xmpp_unproven_lock.Unlock()

	xmpp_unproven_four = []xmpp_breadth{{32, 0}, {24, 50}}
	web := xmpp_web(t)
	bosh := &xmpp_bosh_client{address: web.URL + "/xmpp/bosh", rid: 10}
	if answer := bosh.post(t, `to="example.com" wait="2" hold="1" xmlns:xmpp="urn:xmpp:xbosh" xmpp:version="1.0"`, ""); !strings.Contains(answer, "policy-violation") {
		t.Errorf("THE POINT: a BOSH session past the limit: %s", answer)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(web.URL, "http")+"/xmpp/websocket", &websocket.DialOptions{Subprotocols: []string{"xmpp"}}); err == nil || response == nil || response.StatusCode != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a WebSocket past the limit: %v", err)
	}
}
