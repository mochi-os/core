// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP streams
//
// The server side of XMPP for hosted accounts (the federation plan, phase 25):
// the listeners, and the streams on them. Clients connect on the client port,
// securing the stream with STARTTLS, or on the direct port in TLS from the
// start (XEP-0368); other servers connect on the server port (links.go). A
// listener the address or port of is already taken marks XMPP unavailable on
// the Status page and is tried again each minute; the server goes on without
// it.
//
// A stream belongs to the domain its header names, which must be one with
// hosted XMPP accounts, and TLS answers with that domain's certificate. A
// client signs in with a password minted for the account (signin.go), by
// SCRAM-SHA-256, SCRAM-SHA-1 or PLAIN, binds a resource and from then on its
// stanzas are routed (routing.go). The account's minted passwords share one
// salt, so one SCRAM exchange tries each of them.
//
// A stanza is checked as it is read: every prefix it uses declared, on it or
// on the stream's header, no attribute written twice, and no comment,
// processing instruction or declaration, any of which ends the stream with
// the error it calls for. It is kept as text written out again from what was
// read - its element, its attributes and its content, each element of which
// names its own namespace - so what passes through is passed on unchanged but
// for the addresses and the namespace of the stream it goes out on, and is
// well-formed on any stream.

package main

import (
	"bufio"
	"container/list"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The namespaces of the stream and of what is negotiated on it.
const (
	xmpp_ns_client   = "jabber:client"
	xmpp_ns_server   = "jabber:server"
	xmpp_ns_stream   = "http://etherx.jabber.org/streams"
	xmpp_ns_streams  = "urn:ietf:params:xml:ns:xmpp-streams"
	xmpp_ns_stanzas  = "urn:ietf:params:xml:ns:xmpp-stanzas"
	xmpp_ns_tls      = "urn:ietf:params:xml:ns:xmpp-tls"
	xmpp_ns_sasl     = "urn:ietf:params:xml:ns:xmpp-sasl"
	xmpp_ns_bind     = "urn:ietf:params:xml:ns:xmpp-bind"
	xmpp_ns_session  = "urn:ietf:params:xml:ns:xmpp-session"
	xmpp_ns_dialback = "jabber:server:dialback"
	xmpp_ns_xml      = "http://www.w3.org/XML/1998/namespace"
	xmpp_ns_xmlns    = "http://www.w3.org/2000/xmlns/"
)

// The largest stanza a client and another server may send.
const (
	xmpp_stanza_client = 256 << 10
	xmpp_stanza_server = 1 << 20
)

// How long a stream has to negotiate, and how long a stream may be silent
// before it is closed. Clients keep theirs open with whitespace or pings.
var (
	xmpp_negotiate_timeout = 30 * time.Second
	xmpp_idle_timeout      = 15 * time.Minute
)

// The listeners, from mochi.conf's [xmpp] section: the address they take,
// every address by default, and the port for clients, for clients in TLS from
// the start and for other servers; 0 turns one off.
var (
	xmpp_listen_address = ""
	xmpp_ports          = map[string]int{"client": 5222, "direct": 5223, "server": 5269}
)

// The listeners that could not be opened, which make XMPP unavailable.
var (
	xmpp_closed      []string
	xmpp_closed_lock sync.Mutex
)

// xmpp_certificate answers a TLS handshake with the certificate of the domain
// asked for. A variable so tests can answer with one of their own.
var xmpp_certificate = domains_get_certificate

// xmpp_roots are the authorities another server's certificate is checked
// against; nil for the system's. A variable so tests can trust their own.
var xmpp_roots *x509.CertPool

// xmpp_start starts the managers of the listeners, of the server links and
// of the rooms Mochi's own sessions are in.
func xmpp_start() {
	// The room service's host under a wildcard domain is one this server
	// answers for, so its certificate may be asked for on demand.
	certificate_answer(func(host string) bool { return xmpp_room_base(host) != "" })
	xmpp_listen_address = ini_string("xmpp", "address", "")
	for name, port := range xmpp_ports {
		xmpp_ports[name] = ini_int("xmpp", name, port)
	}
	go xmpp_listen_manager(nil)
	go xmpp_links_manager()
	go xmpp_rooms_manager()
}

// xmpp_unavailable says why XMPP is unavailable on this server, for the
// Status page: "port" while a listener could not be opened.
func xmpp_unavailable() string {
	xmpp_closed_lock.Lock()
	defer xmpp_closed_lock.Unlock()
	if len(xmpp_closed) > 0 {
		return "port"
	}
	return ""
}

// xmpp_listen_retry is how often the listeners are brought in line with the
// xmpp setting, and those not opened tried again. A variable so tests can try
// sooner.
var xmpp_listen_retry = time.Minute

// xmpp_listen_manager keeps each listener open while XMPP is on and closed
// while it is off, so a server not offering XMPP holds none of its ports,
// trying those it could not open again each minute. It runs until stop is
// closed (never, on a server: nil), closing the listeners it holds. Each pass
// is guarded, as are the listeners' goroutines and each stream's: nothing
// above them would recover a panic, which would end the server; a pass that
// panics is tried again.
func xmpp_listen_manager(stop <-chan struct{}) {
	listeners := map[string]net.Listener{}
	refused := map[string]string{}
	defer func() {
		for _, listener := range listeners {
			listener.Close()
		}
	}()
	for {
		guard("XMPP listeners", nil, func() { xmpp_listen_pass(listeners, refused) })
		select {
		case <-stop:
			return
		case <-time.After(xmpp_listen_retry):
		}
	}
}

// xmpp_listen_pass opens the listeners not open while XMPP is on, and closes
// those open while it is off (xmpp_listen_manager). A port that cannot be
// opened is logged once, and again only when the reason changes, as one held
// by another XMPP server stays held.
func xmpp_listen_pass(listeners map[string]net.Listener, refused map[string]string) {
	on := network_enabled("xmpp")
	var closed []string
	names := make([]string, 0, len(xmpp_ports))
	for name := range xmpp_ports {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		port := xmpp_ports[name]
		listener := listeners[name]
		if !on || port <= 0 {
			delete(refused, name)
			if listener != nil {
				listener.Close()
				delete(listeners, name)
				info("XMPP %s listener on port %d closed", name, port)
			}
			continue
		}
		if listener != nil {
			continue
		}
		listener, err := net.Listen("tcp", net.JoinHostPort(xmpp_listen_address, strconv.Itoa(port)))
		if err != nil {
			closed = append(closed, name)
			if refused[name] != err.Error() {
				refused[name] = err.Error()
				info("XMPP %s listener on port %d not opened: %v", name, port, err)
			}
			continue
		}
		delete(refused, name)
		listeners[name] = listener
		info("XMPP %s listener on port %d", name, port)
		go xmpp_accept(listener, name)
	}
	xmpp_closed_lock.Lock()
	xmpp_closed = closed
	xmpp_closed_lock.Unlock()
}

// xmpp_accept takes the connections to a listener, each in its own goroutine.
// While XMPP is off they are closed as they come, as is one from an address
// with as many streams not yet signed in as it may have. Each is taken
// guarded, a connection whose taking panics closed, and each stream is served
// guarded, its connection closed and its place given up as it unwinds.
func xmpp_accept(listener net.Listener, name string) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(time.Second)
			continue
		}
		guard("XMPP connection", func() { conn.Close() }, func() { xmpp_connected(conn, name) })
	}
}

// xmpp_connected takes a connection to a listener (xmpp_accept).
func xmpp_connected(conn net.Conn, name string) {
	if !network_enabled("xmpp") {
		conn.Close()
		return
	}
	address, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
	pool := xmpp_unproven_clients
	if name == "server" {
		pool = xmpp_unproven_servers
	}
	admission := xmpp_admit(address, pool)
	if admission == nil {
		conn.Close()
		return
	}
	admission.closing(func() { conn.Close() })
	switch name {
	case "client":
		xmpp_running.Go(func() {
			guard("XMPP client stream", nil, func() { xmpp_client_serve(conn, false, admission) })
		})
	case "direct":
		xmpp_running.Go(func() {
			guard("XMPP client stream", nil, func() { xmpp_client_serve(tls.Server(conn, xmpp_tls_config("")), true, admission) })
		})
	case "server":
		xmpp_running.Go(func() {
			guard("XMPP server stream", nil, func() { xmpp_server_serve(conn, admission) })
		})
	}
}

// An xmpp_breadth is a network an address is counted in, by the bits of its
// prefix, and the most streams not yet signed in the network may hold.
type xmpp_breadth struct {
	bits    int
	maximum int
}

// The networks a stream not yet signed in - a client's before its sign-in,
// another server's before a domain is authenticated on it - is counted in,
// narrowest first: an IPv4 address and its /24, an IPv6 /64, /56 and /48. A
// stream is held to each, so a network holding many addresses holds no more
// than its broadest share.
var (
	xmpp_unproven_four = []xmpp_breadth{{32, 20}, {24, 50}}
	xmpp_unproven_six  = []xmpp_breadth{{64, 20}, {56, 50}, {48, 100}}
)

// An xmpp_pool is the streams not yet signed in of one kind - clients,
// whatever carries them, or other servers' links - oldest first, how many each
// network holds, and the most it may hold in all.
type xmpp_pool struct {
	maximum int
	order   *list.List
	counts  map[string]int
}

// xmpp_pool_new makes an empty pool holding at most maximum streams.
func xmpp_pool_new(maximum int) *xmpp_pool {
	return &xmpp_pool{maximum: maximum, order: list.New(), counts: map[string]int{}}
}

// The pools of streams not yet signed in, kept apart so clients cannot crowd
// out the links of other servers, nor those links the clients.
var (
	xmpp_unproven_clients = xmpp_pool_new(1000)
	xmpp_unproven_servers = xmpp_pool_new(500)
	xmpp_unproven_lock    sync.Mutex
)

// An xmpp_admission is a stream's place in a pool of those not yet signed in,
// held until it signs in or ends, or until a full pool sheds it: the networks
// it is counted in, narrowest first, and how its stream is ended.
type xmpp_admission struct {
	pool     *xmpp_pool
	networks []string
	element  *list.Element
	close    func()
	released bool
	shed     bool
}

// xmpp_networks answers the networks an address is counted in, narrowest
// first, with the most each may hold; something not an address is counted
// as one.
func xmpp_networks(address string) ([]string, []int) {
	parsed, err := netip.ParseAddr(address)
	if err != nil {
		return []string{address}, []int{xmpp_unproven_four[0].maximum}
	}
	parsed = parsed.Unmap().WithZone("")
	breadths := xmpp_unproven_six
	if parsed.Is4() {
		breadths = xmpp_unproven_four
	}
	networks, maximums := []string{}, []int{}
	for _, breadth := range breadths {
		if prefix, err := parsed.Prefix(breadth.bits); err == nil {
			networks = append(networks, prefix.String())
			maximums = append(maximums, breadth.maximum)
		}
	}
	if len(networks) == 0 {
		return []string{address}, []int{xmpp_unproven_four[0].maximum}
	}
	return networks, maximums
}

// xmpp_admit gives a stream from an address a place in a pool of those not yet
// signed in, or nil where a network the address is in holds as many as it may.
// A full pool sheds the oldest stream of the broadest network it holds most
// of, unless that is the newcomer's own, which is refused instead.
func xmpp_admit(address string, pool *xmpp_pool) *xmpp_admission {
	networks, maximums := xmpp_networks(address)
	xmpp_unproven_lock.Lock()
	for i, network := range networks {
		if pool.counts[network] >= maximums[i] {
			xmpp_unproven_lock.Unlock()
			debug("XMPP stream from %s refused: too many from %s not yet signed in", address, network)
			return nil
		}
	}
	var shed func()
	if pool.order.Len() >= pool.maximum {
		crowded := pool.crowded(networks[len(networks)-1])
		if crowded == nil {
			xmpp_unproven_lock.Unlock()
			debug("XMPP stream from %s refused: too many not yet signed in", address)
			return nil
		}
		pool.remove(crowded)
		crowded.shed = true
		shed = crowded.close
	}
	a := &xmpp_admission{pool: pool, networks: networks}
	a.element = pool.order.PushBack(a)
	for _, network := range networks {
		pool.counts[network]++
	}
	xmpp_unproven_lock.Unlock()
	if shed != nil {
		shed()
	}
	return a
}

// crowded answers the oldest stream of the broadest network the pool holds
// most of, or nil where that is no more than the newcomer's network, own,
// holds. The lock is held.
func (p *xmpp_pool) crowded(own string) *xmpp_admission {
	var oldest *xmpp_admission
	most := 0
	for element := p.order.Front(); element != nil; element = element.Next() {
		a := element.Value.(*xmpp_admission)
		if count := p.counts[a.networks[len(a.networks)-1]]; count > most {
			oldest, most = a, count
		}
	}
	if oldest == nil || most <= p.counts[own] {
		return nil
	}
	return oldest
}

// remove takes an admission out of its pool. The lock is held.
func (p *xmpp_pool) remove(a *xmpp_admission) {
	a.released = true
	p.order.Remove(a.element)
	for _, network := range a.networks {
		p.counts[network]--
		if p.counts[network] <= 0 {
			delete(p.counts, network)
		}
	}
}

// closing gives the admission the way to end its stream, should a full pool
// shed it; a stream shed before it had one is ended at once.
func (a *xmpp_admission) closing(close func()) {
	if a == nil {
		return
	}
	xmpp_unproven_lock.Lock()
	shed := a.shed
	if !shed {
		a.close = close
	}
	xmpp_unproven_lock.Unlock()
	if shed {
		close()
	}
}

// release gives the stream's place up, once, as it signs in or ends.
func (a *xmpp_admission) release() {
	if a == nil {
		return
	}
	xmpp_unproven_lock.Lock()
	defer xmpp_unproven_lock.Unlock()
	if !a.released {
		a.pool.remove(a)
	}
	a.close = nil
}

// xmpp_tls_config is the TLS a stream is secured with: the certificate of the
// domain asked for by name, else of the domain the stream is for.
func xmpp_tls_config(domain string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if hello.ServerName == "" {
				hello.ServerName = domain
			}
			return xmpp_certificate(hello)
		},
	}
}

// === A stream ===

// An xmpp_conn is one side of a stream: the connection, read stanza by stanza
// through a buffer that outlives each restart of the stream, and written
// under a lock; the stream's element as its header wrote it, and the
// namespaces the header declares, which its stanzas may use.
type xmpp_conn struct {
	conn    net.Conn
	limited *xmpp_limited
	buffer  *bufio.Reader
	decoder *xml.Decoder
	lock    sync.Mutex
	maximum int
	id      string
	stream  xml.Name
	scope   map[string]string
}

// An xmpp_limited reader refuses more than a stanza's worth of input between
// two resets.
type xmpp_limited struct {
	r    io.Reader
	left int
}

var xmpp_too_large = errors.New("stanza too large")

func (l *xmpp_limited) Read(p []byte) (int, error) {
	if l.left <= 0 {
		return 0, xmpp_too_large
	}
	if len(p) > l.left {
		p = p[:l.left]
	}
	n, err := l.r.Read(p)
	l.left -= n
	return n, err
}

// xmpp_conn_new reads and writes a stream on a connection.
func xmpp_conn_new(conn net.Conn, maximum int) *xmpp_conn {
	x := &xmpp_conn{conn: conn, maximum: maximum}
	x.limited = &xmpp_limited{r: conn, left: maximum}
	x.buffer = bufio.NewReader(x.limited)
	x.restart()
	return x
}

// restart reads a new stream on the same connection, from where the last one
// ended.
func (x *xmpp_conn) restart() {
	x.decoder = xml.NewDecoder(x.buffer)
	x.decoder.Strict = true
	x.stream, x.scope = xml.Name{}, nil
}

// header reads a stream's opening: its attributes, and under "db" whether
// it declares the dialback namespace.
func (x *xmpp_conn) header() (map[string]string, error) {
	x.limited.left = x.maximum
	for {
		t, err := x.decoder.RawToken()
		if err != nil {
			return nil, err
		}
		switch t := t.(type) {
		case xml.ProcInst:
			if t.Target != "xml" {
				return nil, fmt.Errorf("processing instruction in stream")
			}
		case xml.CharData:
		case xml.StartElement:
			scope := &xmpp_scope{}
			if err := scope.declare(t.Attr); err != nil {
				return nil, err
			}
			if space, err := xmpp_resolve(scope, t.Name, true); err != nil || space != xmpp_ns_stream || t.Name.Local != "stream" {
				return nil, fmt.Errorf("not a stream")
			}
			if _, err := xmpp_attributes(scope, t.Attr); err != nil {
				return nil, err
			}
			x.stream, x.scope = t.Name, scope.flat()
			attrs := map[string]string{}
			for _, a := range t.Attr {
				switch {
				case a.Name.Space == "" && a.Name.Local == "xmlns":
					attrs["xmlns"] = a.Value
				case a.Name.Space == "xmlns" && a.Name.Local == "db" && a.Value == xmpp_ns_dialback:
					attrs["db"] = "true"
				case a.Name.Space == "":
					attrs[a.Name.Local] = a.Value
				}
			}
			return attrs, nil
		default:
			return nil, fmt.Errorf("restricted XML in stream")
		}
	}
}

// open writes this side's stream header in a namespace, with the dialback
// namespace for another server.
func (x *xmpp_conn) open(space string, from string, to string, id string) error {
	text := `<?xml version='1.0'?><stream:stream xmlns="` + space + `" xmlns:stream="` + xmpp_ns_stream + `"`
	if space == xmpp_ns_server {
		text += ` xmlns:db="` + xmpp_ns_dialback + `"`
	}
	if from != "" {
		text += ` from="` + xmpp_escape(from) + `"`
	}
	if to != "" {
		text += ` to="` + xmpp_escape(to) + `"`
	}
	if id != "" {
		text += ` id="` + xmpp_escape(id) + `"`
	}
	return x.write(text + ` version="1.0" xml:lang="en">`)
}

// next reads the next element of the stream: a stanza, or one of what is
// negotiated before them, checked and written out again (xmpp_element). The
// stream's end is io.EOF; input the stream is ended for is an xmpp_violation.
func (x *xmpp_conn) next() (*xmpp_stanza, error) {
	x.limited.left = x.maximum
	for {
		t, err := x.decoder.RawToken()
		if err != nil {
			// A stream that stops before its end has broken.
			if err == io.EOF && x.stream.Local != "" {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		switch t := t.(type) {
		case xml.StartElement:
			return xmpp_element(x.decoder, t, x.scope, 2*x.maximum)
		case xml.EndElement:
			if t.Name != x.stream {
				return nil, &xmpp_violation{condition: "not-well-formed"}
			}
			return nil, io.EOF
		case xml.CharData:
		default:
			return nil, &xmpp_violation{condition: "restricted-xml"}
		}
	}
}

// === Reading an element ===

// An xmpp_violation is input a stream is ended for, with the stream error's
// condition.
type xmpp_violation struct {
	condition string
}

func (v *xmpp_violation) Error() string {
	return "stream error " + v.condition
}

// xmpp_condition_of is the stream error a reading error calls for, or "".
func xmpp_condition_of(err error) string {
	var v *xmpp_violation
	switch {
	case errors.As(err, &v):
		return v.condition
	case errors.Is(err, xmpp_too_large):
		return "policy-violation"
	}
	return ""
}

// xmpp_refuse ends a stream with the error what it sent calls for, where it
// calls for one.
func xmpp_refuse(x xmpp_stream, err error) {
	if condition := xmpp_condition_of(err); condition != "" {
		x.fail(condition)
	}
}

// xmpp_depth is the deepest an element read may nest, the element's own level
// included; one nested deeper is refused with policy-violation. The deepest
// stanzas in use nest a few tens of levels - an archived message forwarded
// inside a result, carrying an encrypted payload's header and keys, or a
// published Atom entry with XHTML content - so 256 is far beyond any, while it
// holds what reading one element keeps for the elements open in it to a few
// hundred entries, whatever its size allows.
const xmpp_depth = 256

// An xmpp_binding is a namespace declared inside an element being read: its
// prefix, "" for the default, the namespace, and the index of the binding of
// the same prefix it hides, -1 for none.
type xmpp_binding struct {
	prefix    string
	namespace string
	hidden    int
}

// An xmpp_scope is the namespaces in scope while an element is read: one for
// the whole element, never a copy at each level, so what it holds grows with
// the declarations the element carries and not with their depth. The
// bindings declared inside the element are kept in one list that each start
// adds its own to and its end truncates back from (unbind), over the scope
// around the element - a stream header's or a BOSH body's - which is read and
// never changed. innermost is the index of each prefix's innermost binding,
// so a name resolves at once rather than by a scan of every binding the
// element has declared.
type xmpp_scope struct {
	around    map[string]string
	bindings  []xmpp_binding
	innermost map[string]int
}

// declare adds an element's declarations to the scope, innermost. A
// declaration XML's namespaces forbid is refused.
func (s *xmpp_scope) declare(attrs []xml.Attr) error {
	for _, a := range attrs {
		prefix := ""
		switch {
		case a.Name.Space == "" && a.Name.Local == "xmlns":
		case a.Name.Space == "xmlns":
			prefix = a.Name.Local
		default:
			continue
		}
		switch {
		case prefix == "xml" && a.Value == xmpp_ns_xml:
			continue
		case prefix == "xml" || prefix == "xmlns" || a.Value == xmpp_ns_xml || a.Value == xmpp_ns_xmlns || (prefix != "" && a.Value == ""):
			return &xmpp_violation{condition: "not-well-formed"}
		}
		if s.innermost == nil {
			s.innermost = map[string]int{}
		}
		hidden, found := s.innermost[prefix]
		if !found {
			hidden = -1
		}
		s.innermost[prefix] = len(s.bindings)
		s.bindings = append(s.bindings, xmpp_binding{prefix: prefix, namespace: a.Value, hidden: hidden})
	}
	return nil
}

// unbind takes the bindings past a length out of scope, as an element's end
// does those it declared, bringing back each binding one of them hid.
func (s *xmpp_scope) unbind(length int) {
	for i := len(s.bindings) - 1; i >= length; i-- {
		b := s.bindings[i]
		if b.hidden < 0 {
			delete(s.innermost, b.prefix)
		} else {
			s.innermost[b.prefix] = b.hidden
		}
	}
	s.bindings = s.bindings[:length]
}

// namespace is the namespace a prefix is bound to, "" for the default: the
// innermost binding declared inside the element, else the scope around it.
func (s *xmpp_scope) namespace(prefix string) (string, bool) {
	if i, found := s.innermost[prefix]; found {
		return s.bindings[i].namespace, true
	}
	space, found := s.around[prefix]
	return space, found
}

// flat is the scope as namespaces by prefix, for the scope a stream header or
// a BOSH body leaves around the elements in it.
func (s *xmpp_scope) flat() map[string]string {
	out := make(map[string]string, len(s.around)+len(s.innermost))
	for prefix, space := range s.around {
		out[prefix] = space
	}
	for prefix, i := range s.innermost {
		out[prefix] = s.bindings[i].namespace
	}
	return out
}

// xmpp_resolve is the namespace a name as written is in, in a scope: an
// element's name without a prefix is in the default namespace, an
// attribute's in none. A prefix declared nowhere is refused.
func xmpp_resolve(scope *xmpp_scope, name xml.Name, element bool) (string, error) {
	if name.Local == "" || strings.Contains(name.Local, ":") {
		return "", &xmpp_violation{condition: "not-well-formed"}
	}
	switch name.Space {
	case "":
		if element {
			space, _ := scope.namespace("")
			return space, nil
		}
		return "", nil
	case "xml":
		if element {
			return "", &xmpp_violation{condition: "not-well-formed"}
		}
		return xmpp_ns_xml, nil
	case "xmlns":
		return "", &xmpp_violation{condition: "not-well-formed"}
	}
	if space, found := scope.namespace(name.Space); found {
		return space, nil
	}
	return "", &xmpp_violation{condition: "bad-namespace-prefix"}
}

// xmpp_attributes is an element's attributes but for its declarations, each
// named by the namespace it is in. An attribute written twice, or two that
// name the same attribute of one namespace, are refused.
func xmpp_attributes(scope *xmpp_scope, attrs []xml.Attr) ([]xml.Attr, error) {
	var out []xml.Attr
	written := make(map[xml.Name]bool, len(attrs))
	named := make(map[xml.Name]bool, len(attrs))
	for _, a := range attrs {
		if written[a.Name] {
			return nil, &xmpp_violation{condition: "not-well-formed"}
		}
		written[a.Name] = true
		if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
			continue
		}
		space, err := xmpp_resolve(scope, a.Name, false)
		if err != nil {
			return nil, err
		}
		name := xml.Name{Space: space, Local: a.Name.Local}
		if named[name] {
			return nil, &xmpp_violation{condition: "not-well-formed"}
		}
		named[name] = true
		out = append(out, xml.Attr{Name: name, Value: a.Value})
	}
	return out, nil
}

// xmpp_element reads the rest of an element whose start a decoder has just
// read, raw, in the namespaces declared around it: checked, its attributes
// those of no namespace and of XML's own, and its content written out again
// (xmpp_content) no larger than limit.
func xmpp_element(d *xml.Decoder, start xml.StartElement, around map[string]string, limit int) (*xmpp_stanza, error) {
	scope := &xmpp_scope{around: around}
	if err := scope.declare(start.Attr); err != nil {
		return nil, err
	}
	space, err := xmpp_resolve(scope, start.Name, true)
	if err != nil {
		return nil, err
	}
	attrs, err := xmpp_attributes(scope, start.Attr)
	if err != nil {
		return nil, err
	}
	s := &xmpp_stanza{space: space, name: start.Name.Local}
	for _, a := range attrs {
		if a.Name.Space == "" || a.Name.Space == xmpp_ns_xml {
			s.attrs = append(s.attrs, a)
		}
	}
	s.inner, err = xmpp_content(d, start.Name, scope, space, limit)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// An xmpp_open is an element being read: its name as written, which its end
// must repeat, how many bindings were in scope before its own declarations,
// which its end truncates the scope's back to, and the namespace its content
// is written out in.
type xmpp_open struct {
	name     xml.Name
	bindings int
	space    string
}

// xmpp_content reads an element's content up to its end, raw, and writes it
// out again: each element by its name alone, declaring its namespace where it
// is not the one around it - space, for those at the top - and each attribute
// in a namespace with the declaration of its prefix, so that the content and
// each element in it is well-formed wherever it is written. The scope is the
// element's own, its declarations made, which the content's add to and take
// back as each element in it starts and ends. An element's end that does not
// match its start, an attribute written twice, a prefix declared nowhere, a
// comment, a processing instruction or a declaration is refused, as is
// content written out larger than limit, and an element nested deeper than
// xmpp_depth, with policy-violation.
func xmpp_content(d *xml.Decoder, name xml.Name, scope *xmpp_scope, space string, limit int) (string, error) {
	var b strings.Builder
	stack := []xmpp_open{{name: name, bindings: len(scope.bindings), space: space}}
	// Whether the last start written waits for its '>': an element with no
	// content is written as an empty one.
	waiting := false
	for {
		t, err := d.RawToken()
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return "", err
		}
		top := stack[len(stack)-1]
		switch t := t.(type) {
		case xml.StartElement:
			if len(stack) >= xmpp_depth {
				return "", &xmpp_violation{condition: "policy-violation"}
			}
			if waiting {
				b.WriteByte('>')
			}
			before := len(scope.bindings)
			if err := scope.declare(t.Attr); err != nil {
				return "", err
			}
			space, err := xmpp_resolve(scope, t.Name, true)
			if err != nil {
				return "", err
			}
			attrs, err := xmpp_attributes(scope, t.Attr)
			if err != nil {
				return "", err
			}
			b.WriteString("<" + t.Name.Local)
			if space != top.space {
				b.WriteString(` xmlns="` + xmpp_escape(space) + `"`)
			}
			declared := map[string]bool{}
			i := 0
			for _, a := range t.Attr {
				if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
					continue
				}
				value := xmpp_escape(attrs[i].Value)
				switch a.Name.Space {
				case "":
					b.WriteString(" " + a.Name.Local + `="` + value + `"`)
				case "xml":
					b.WriteString(" xml:" + a.Name.Local + `="` + value + `"`)
				default:
					if !declared[a.Name.Space] {
						declared[a.Name.Space] = true
						b.WriteString(" xmlns:" + a.Name.Space + `="` + xmpp_escape(attrs[i].Name.Space) + `"`)
					}
					b.WriteString(" " + a.Name.Space + ":" + a.Name.Local + `="` + value + `"`)
				}
				i++
			}
			waiting = true
			stack = append(stack, xmpp_open{name: t.Name, bindings: before, space: space})
		case xml.EndElement:
			if t.Name != top.name {
				return "", &xmpp_violation{condition: "not-well-formed"}
			}
			scope.unbind(top.bindings)
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				return b.String(), nil
			}
			if waiting {
				b.WriteString("/>")
				waiting = false
			} else {
				b.WriteString("</" + t.Name.Local + ">")
			}
		case xml.CharData:
			if waiting {
				b.WriteByte('>')
				waiting = false
			}
			xmpp_escape_content(&b, t)
		default:
			return "", &xmpp_violation{condition: "restricted-xml"}
		}
		if b.Len() > limit {
			return "", xmpp_too_large
		}
	}
}

// xmpp_escape_content writes text as an element's content: what XML requires
// escaped, and a carriage return, which a reader would take as a line's end.
func xmpp_escape_content(b *strings.Builder, text []byte) {
	for _, c := range text {
		switch c {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '\r':
			b.WriteString("&#xD;")
		case '>':
			// Only where it would end a CDATA section.
			if strings.HasSuffix(b.String(), "]]") {
				b.WriteString("&gt;")
			} else {
				b.WriteByte(c)
			}
		default:
			b.WriteByte(c)
		}
	}
}

// xmpp_fragment writes content read inside an element of a namespace out
// again to stand on its own: each element at its top naming its namespace,
// which it inherited before.
func xmpp_fragment(inner string, space string) (string, error) {
	text := `<w xmlns="` + xmpp_escape(space) + `">` + inner + `</w>`
	d := xml.NewDecoder(strings.NewReader(text))
	d.Strict = true
	t, err := d.RawToken()
	if err != nil {
		return "", err
	}
	start, ok := t.(xml.StartElement)
	if !ok {
		return "", &xmpp_violation{condition: "not-well-formed"}
	}
	scope := &xmpp_scope{}
	if err := scope.declare(start.Attr); err != nil {
		return "", err
	}
	return xmpp_content(d, start.Name, scope, "", 2*len(text))
}

// write sends text on the stream.
func (x *xmpp_conn) write(text string) error {
	x.lock.Lock()
	defer x.lock.Unlock()
	x.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err := io.WriteString(x.conn, text)
	return err
}

// fail ends the stream with an error.
func (x *xmpp_conn) fail(condition string) {
	x.write(`<stream:error><` + condition + ` xmlns="` + xmpp_ns_streams + `"/></stream:error></stream:stream>`)
	x.conn.Close()
}

// close ends the stream.
func (x *xmpp_conn) close() {
	x.write(`</stream:stream>`)
	x.conn.Close()
}

// tls secures the connection as the server for a domain, and reads the
// stream from it.
func (x *xmpp_conn) secure(domain string) error {
	conn := tls.Server(x.conn, xmpp_tls_config(domain))
	conn.SetDeadline(time.Now().Add(xmpp_negotiate_timeout))
	if err := conn.Handshake(); err != nil {
		return err
	}
	x.conn = conn
	x.limited = &xmpp_limited{r: conn, left: x.maximum}
	x.buffer = bufio.NewReader(x.limited)
	x.restart()
	return nil
}

// === Stanzas ===

// An xmpp_stanza is an element of a stream: its namespace and name, its
// attributes of no namespace and of XML's own, and its content, each element
// of which names its namespace where it is not the stanza's.
type xmpp_stanza struct {
	space string
	name  string
	attrs []xml.Attr
	inner string
}

// get is the value of one of the stanza's own attributes.
func (s *xmpp_stanza) get(name string) string {
	for _, a := range s.attrs {
		if a.Name.Space == "" && a.Name.Local == name {
			return a.Value
		}
	}
	return ""
}

// set gives an attribute a value, or removes it for an empty one.
func (s *xmpp_stanza) set(name string, value string) {
	out := s.attrs[:0:0]
	for _, a := range s.attrs {
		if a.Name.Space == "" && a.Name.Local == name {
			continue
		}
		out = append(out, a)
	}
	if value != "" {
		out = append(out, xml.Attr{Name: xml.Name{Local: name}, Value: value})
	}
	s.attrs = out
}

// copy is a stanza of its own to change.
func (s *xmpp_stanza) copy() *xmpp_stanza {
	c := *s
	c.attrs = append([]xml.Attr{}, s.attrs...)
	return &c
}

// text writes the stanza in a stream's namespace: its attributes and its
// language, and its content.
func (s *xmpp_stanza) text(space string) string {
	var b strings.Builder
	b.WriteString("<" + s.name + ` xmlns="` + space + `"`)
	for _, a := range s.attrs {
		switch a.Name.Space {
		case "":
			b.WriteString(" " + a.Name.Local)
		case xmpp_ns_xml:
			b.WriteString(" xml:" + a.Name.Local)
		default:
			continue
		}
		b.WriteString(`="` + xmpp_escape(a.Value) + `"`)
	}
	if s.inner == "" {
		b.WriteString("/>")
		return b.String()
	}
	b.WriteString(">" + s.inner + "</" + s.name + ">")
	return b.String()
}

// decode reads the stanza into one of the types xmpp.go reads.
func (s *xmpp_stanza) decode(v any) error {
	return xml.Unmarshal([]byte(s.text(xmpp_ns_client)), v)
}

// child is the namespace and name of the stanza's first element: an IQ's
// request.
func (s *xmpp_stanza) child() (string, string) {
	d := xml.NewDecoder(strings.NewReader("<x>" + s.inner + "</x>"))
	depth := 0
	for {
		t, err := d.Token()
		if err != nil {
			return "", ""
		}
		switch t := t.(type) {
		case xml.StartElement:
			depth++
			if depth == 2 {
				return t.Name.Space, t.Name.Local
			}
		case xml.EndElement:
			depth--
		}
	}
}

// xmpp_make is a stanza the server writes: its name, its attributes in pairs,
// and its content.
func xmpp_make(name string, inner string, attrs ...string) *xmpp_stanza {
	s := &xmpp_stanza{space: xmpp_ns_client, name: name, inner: inner}
	for i := 0; i+1 < len(attrs); i += 2 {
		if attrs[i+1] != "" {
			s.attrs = append(s.attrs, xml.Attr{Name: xml.Name{Local: attrs[i]}, Value: attrs[i+1]})
		}
	}
	return s
}

// xmpp_failure is the error answering a stanza: from where it went, to where
// it came from, with the condition, which a stanza of type error never gets.
func xmpp_failure(s *xmpp_stanza, condition string, kind string, extra string) *xmpp_stanza {
	if s.get("type") == "error" {
		return nil
	}
	return xmpp_make(s.name, `<error type="`+kind+`"><`+condition+` xmlns="`+xmpp_ns_stanzas+`"/>`+extra+`</error>`, "from", s.get("to"), "to", s.get("from"), "id", s.get("id"), "type", "error")
}

// === Clients ===

// xmpp_client_serve takes a connection on a client port: in TLS from the
// start on the direct port, else secured by STARTTLS.
func xmpp_client_serve(conn net.Conn, direct bool, admission *xmpp_admission) {
	defer conn.Close()
	defer admission.release()
	conn.SetDeadline(time.Now().Add(xmpp_negotiate_timeout))
	if direct {
		if err := conn.(*tls.Conn).Handshake(); err != nil {
			return
		}
	}
	x := xmpp_conn_new(conn, xmpp_stanza_client)
	ip, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
	xmpp_client_negotiate(x, ip, direct, x.secure, admission)
}

// xmpp_client_negotiate negotiates a client's stream - TLS where it is not
// secure already, then the sign-in, then the resource - and routes its
// stanzas until it ends. starttls secures a connection that offers it. The
// stream's place among those not yet signed in is given up once it signs in.
func xmpp_client_negotiate(x xmpp_stream, ip string, secure bool, starttls func(domain string) error, admission *xmpp_admission) {
	domain := ""
	var user *User
	var account map[string]any
	password := ""
	for {
		attrs, err := x.header()
		if err != nil {
			return
		}
		to := strings.ToLower(attrs["to"])
		if domain == "" {
			domain = to
		}
		id := uid()
		x.open(xmpp_ns_client, domain, "", id)
		if attrs["xmlns"] != xmpp_ns_client {
			x.fail("invalid-namespace")
			return
		}
		if to != domain || !xmpp_local(domain) || domain == "" || xmpp_room_base(domain) != "" {
			x.fail("host-unknown")
			return
		}
		switch {
		case !secure:
			x.write(xmpp_stream_features(`<starttls xmlns="` + xmpp_ns_tls + `"><required/></starttls>`))
			s, err := x.next()
			if err != nil || s.space != xmpp_ns_tls || s.name != "starttls" || starttls == nil {
				x.write(`<failure xmlns="` + xmpp_ns_tls + `"/>`)
				x.close()
				return
			}
			x.write(`<proceed xmlns="` + xmpp_ns_tls + `"/>`)
			if err := starttls(domain); err != nil {
				return
			}
			secure = true
		case user == nil:
			x.write(xmpp_stream_features(`<mechanisms xmlns="` + xmpp_ns_sasl + `"><mechanism>SCRAM-SHA-256</mechanism><mechanism>SCRAM-SHA-1</mechanism><mechanism>PLAIN</mechanism></mechanisms>`))
			user, account, password = xmpp_sasl(x, domain, ip)
			if user == nil {
				x.close()
				return
			}
			admission.release()
			x.restart()
		default:
			x.write(xmpp_stream_features(`<bind xmlns="` + xmpp_ns_bind + `"/><session xmlns="` + xmpp_ns_session + `"><optional/></session><sm xmlns="` + xmpp_ns_management + `"/><csi xmlns="` + xmpp_ns_state + `"/>`))
			r := xmpp_bind(x, user, account, password)
			if r == nil {
				return
			}
			x.deadline(time.Time{})
			// A stanza whose handling panics ends the client's resource, its
			// stream told the server failed, rather than leaving it bound to
			// a stream no one reads.
			guard("XMPP client", func() { r.end("internal-server-error") }, func() { xmpp_client_run(r, x) })
			return
		}
	}
}

// xmpp_bind waits for the client to bind a resource, or to resume one that
// waits for it, answering the requests that may come before. A resource
// already bound is taken over: the client holding it is told of the conflict
// and its stream ended, as the newer connection is the one in use. The
// resource keeps the hash of the password its stream signed in with. The
// address bound is the one the account's handle makes (xmpp_hosted_of).
func xmpp_bind(x xmpp_stream, user *User, account map[string]any, password string) *xmpp_resource {
	hosted := xmpp_hosted_of(user, account)
	if hosted == nil {
		x.fail("not-authorized")
		return nil
	}
	address := hosted.address
	for {
		s, err := x.next()
		if err != nil {
			xmpp_refuse(x, err)
			return nil
		}
		if s.space == xmpp_ns_management {
			switch s.name {
			case "resume":
				if r := xmpp_resume(x, user, address, s, password); r != nil {
					return r
				}
			default:
				x.write(`<failed xmlns="` + xmpp_ns_management + `"><unexpected-request xmlns="` + xmpp_ns_stanzas + `"/></failed>`)
			}
			continue
		}
		if s.name != "iq" || s.space != xmpp_ns_client {
			x.fail("not-authorized")
			return nil
		}
		space, name := s.child()
		switch {
		case space == xmpp_ns_session && name == "session":
			x.write(xmpp_make("iq", "", "type", "result", "id", s.get("id")).text(xmpp_ns_client))
			continue
		case space != xmpp_ns_bind || name != "bind" || s.get("type") != "set":
			x.write(xmpp_failure(s, "not-authorized", "auth", "").text(xmpp_ns_client))
			continue
		}
		var request struct {
			Resource string `xml:"bind>resource"`
		}
		s.decode(&request)
		resource := strings.TrimSpace(request.Resource)
		full, err := address.WithResource(resource)
		if resource == "" || err != nil || len(resource) > 1023 {
			full, _ = address.WithResource("mochi-" + random_alphanumeric(8))
		}
		if full.Resourcepart() == xmpp_mochi_resource {
			full, _ = address.WithResource(xmpp_mochi_resource + "-" + random_alphanumeric(8))
		}
		r := xmpp_resource_new(user, row_string(account, "id"), address, full)
		r.password = password
		xmpp_resources_lock.Lock()
		if xmpp_resources[address.String()] == nil {
			xmpp_resources[address.String()] = map[string]*xmpp_resource{}
		}
		old := xmpp_resources[address.String()][full.Resourcepart()]
		xmpp_resources[address.String()][full.Resourcepart()] = r
		xmpp_resources_lock.Unlock()
		if old != nil {
			old.end("conflict")
		}
		// A password revoked since the stream signed in, before revoking it
		// could find the resource, is found here: the resource is bound
		// before the password is asked for.
		if !password_held(password) {
			r.end("")
			x.fail("reset")
			return nil
		}
		// So is a suspension since, which ends the user's clients
		// (user_suspend).
		if user_suspended(user.UID) {
			r.end("")
			x.fail("not-authorized")
			return nil
		}
		x.write(xmpp_make("iq", `<bind xmlns="`+xmpp_ns_bind+`"><jid>`+xmpp_escape(full.String())+`</jid></bind>`, "type", "result", "id", s.get("id")).text(xmpp_ns_client))
		return r
	}
}

// === Signing in ===

// xmpp_sasl signs a client in by one of the mechanisms offered, against the
// passwords minted for the account the name names on the stream's domain,
// allowing three tries within the sign-in limit per address on that domain
// (rate_limit_password). It answers the
// user, the account and the hash of the password signed in with, or nil once
// the client has had its tries.
func xmpp_sasl(x xmpp_stream, domain string, ip string) (*User, map[string]any, string) {
	for range 3 {
		s, err := x.next()
		if err != nil {
			xmpp_refuse(x, err)
			return nil, nil, ""
		}
		if s.space != xmpp_ns_sasl {
			return nil, nil, ""
		}
		if s.name == "abort" {
			x.write(`<failure xmlns="` + xmpp_ns_sasl + `"><aborted/></failure>`)
			continue
		}
		if s.name != "auth" {
			return nil, nil, ""
		}
		if !rate_limit_password(ip, domain, "xmpp") {
			x.write(`<failure xmlns="` + xmpp_ns_sasl + `"><temporary-auth-failure/></failure>`)
			return nil, nil, ""
		}
		initial, ok := xmpp_sasl_data(s.inner)
		if !ok {
			x.write(`<failure xmlns="` + xmpp_ns_sasl + `"><incorrect-encoding/></failure>`)
			continue
		}
		var user *User
		var account map[string]any
		password, additional := "", ""
		switch mechanism := s.get("mechanism"); mechanism {
		case "PLAIN":
			user, account, password = xmpp_plain(initial, domain)
		case "SCRAM-SHA-256", "SCRAM-SHA-1":
			var aborted bool
			user, account, password, additional, aborted = xmpp_scram(x, mechanism, initial, domain)
			if aborted {
				return nil, nil, ""
			}
		default:
			x.write(`<failure xmlns="` + xmpp_ns_sasl + `"><invalid-mechanism/></failure>`)
			continue
		}
		if user == nil {
			x.write(`<failure xmlns="` + xmpp_ns_sasl + `"><not-authorized/></failure>`)
			continue
		}
		rate_limit_password_refund(ip, domain)
		if additional != "" {
			x.write(`<success xmlns="` + xmpp_ns_sasl + `">` + base64.StdEncoding.EncodeToString([]byte(additional)) + `</success>`)
		} else {
			x.write(`<success xmlns="` + xmpp_ns_sasl + `"/>`)
		}
		return user, account, password
	}
	return nil, nil, ""
}

// xmpp_sasl_data reads what an auth or response element carries: base64, or
// "=" for nothing.
func xmpp_sasl_data(text string) ([]byte, bool) {
	text = strings.TrimSpace(text)
	if text == "" || text == "=" {
		return []byte{}, true
	}
	data, err := base64.StdEncoding.DecodeString(text)
	return data, err == nil
}

// xmpp_name is the account a name given at sign-in names on a domain: the
// name alone, or the whole address on that domain.
func xmpp_name(name string, domain string) string {
	if local, host, found := strings.Cut(name, "@"); found {
		if !strings.EqualFold(host, domain) {
			return ""
		}
		name = local
	}
	if name == "" {
		return ""
	}
	return name + "@" + domain
}

// xmpp_plain checks a PLAIN sign-in: an identity to act as, which may only be
// the account itself, the name and the password. It answers the user, the
// account and the password's hash.
func xmpp_plain(data []byte, domain string) (*User, map[string]any, string) {
	parts := strings.Split(string(data), "\x00")
	if len(parts) != 3 {
		return nil, nil, ""
	}
	address := xmpp_name(parts[1], domain)
	if address == "" || (parts[0] != "" && !strings.EqualFold(parts[0], address)) {
		return nil, nil, ""
	}
	user, account, password := password_check("xmpp", address, parts[2])
	if user == nil {
		return nil, nil, ""
	}
	return user, account, password.Hash
}

// xmpp_scram runs a SCRAM exchange (RFC 5802) against the account's minted
// passwords. They share a salt, so the client's proof is tried against each.
// Someone with no account is given a salt all the same, made from the name,
// so a sign-in says nothing of whether the account exists. It answers the user,
// the account, the hash of the password that matched and the server's final
// message, or aborted where the client broke off.
func xmpp_scram(x xmpp_stream, mechanism string, first []byte, domain string) (*User, map[string]any, string, string, bool) {
	algorithm, hasher := "sha256", sha256.New
	if mechanism == "SCRAM-SHA-1" {
		algorithm, hasher = "sha1", sha1.New
	}
	// The GS2 header: no channel binding, since none is offered, and an
	// identity to act as only where it is the account itself.
	text := string(first)
	header, bare, found := xmpp_scram_cut(text)
	if !found || (header[0] != "n" && header[0] != "y") {
		return nil, nil, "", "", false
	}
	fields := xmpp_scram_fields(bare)
	name := strings.ReplaceAll(strings.ReplaceAll(fields["n"], "=2C", ","), "=3D", "=")
	address := xmpp_name(name, domain)
	nonce := fields["r"]
	if address == "" || nonce == "" {
		return nil, nil, "", "", false
	}
	if header[1] != "" && !strings.EqualFold(header[1], address) {
		return nil, nil, "", "", false
	}
	salt, iterations, candidates := xmpp_scram_candidates(address, algorithm)
	for _, c := range candidates {
		password_read(c.token)
	}
	server := nonce + random_alphanumeric(24)
	reply := "r=" + server + ",s=" + base64.StdEncoding.EncodeToString(salt) + ",i=" + strconv.Itoa(iterations)
	if x.write(`<challenge xmlns="`+xmpp_ns_sasl+`">`+base64.StdEncoding.EncodeToString([]byte(reply))+`</challenge>`) != nil {
		return nil, nil, "", "", true
	}
	s, err := x.next()
	if err != nil || s.space != xmpp_ns_sasl || s.name != "response" {
		return nil, nil, "", "", true
	}
	data, ok := xmpp_sasl_data(s.inner)
	if !ok {
		return nil, nil, "", "", false
	}
	final := string(data)
	at := strings.LastIndex(final, ",p=")
	if at < 0 {
		return nil, nil, "", "", false
	}
	answer := xmpp_scram_fields(final)
	if answer["c"] != base64.StdEncoding.EncodeToString([]byte(header[0]+","+header[2]+",")) || answer["r"] != server {
		return nil, nil, "", "", false
	}
	proof, err := base64.StdEncoding.DecodeString(answer["p"])
	if err != nil {
		return nil, nil, "", "", false
	}
	message := bare + "," + reply + "," + final[:at]
	for _, c := range candidates {
		// The proof is the client key masked by the stored key's signature
		// of the exchange: unmasked, it hashes to the stored key.
		signature := xmpp_hmac(hasher, c.stored, message)
		if len(proof) != len(signature) {
			continue
		}
		recovered := make([]byte, len(proof))
		for i := range proof {
			recovered[i] = proof[i] ^ signature[i]
		}
		check := hasher()
		check.Write(recovered)
		if subtle.ConstantTimeCompare(check.Sum(nil), c.stored) != 1 {
			continue
		}
		user, account := account_by_address("xmpp", address)
		if user == nil {
			return nil, nil, "", "", false
		}
		// The password proved must still be the account's: it was read
		// before the challenge, and since then may have been revoked or the
		// address taken by someone else.
		var held Token
		if !db_open("db/users.db").scan(&held, "select user, account from tokens where hash=? and kind=?", c.token, token_password) || held.User != user.UID || held.Account != row_string(account, "id") {
			return nil, nil, "", "", false
		}
		password_used(c.token, user.UID)
		verifier := xmpp_hmac(hasher, c.server, message)
		return user, account, c.token, "v=" + base64.StdEncoding.EncodeToString(verifier), false
	}
	return nil, nil, "", "", false
}

// xmpp_scram_cut splits a SCRAM client's first message into its GS2 header -
// the binding flag, the identity to act as, and what the flag carries - and
// the message proper.
func xmpp_scram_cut(text string) ([3]string, string, bool) {
	parts := strings.SplitN(text, ",", 3)
	if len(parts) != 3 || parts[0] == "" {
		return [3]string{}, "", false
	}
	identity := ""
	if parts[1] != "" {
		value, found := strings.CutPrefix(parts[1], "a=")
		if !found {
			return [3]string{}, "", false
		}
		identity = strings.ReplaceAll(strings.ReplaceAll(value, "=2C", ","), "=3D", "=")
	}
	return [3]string{parts[0][:1], identity, parts[1]}, parts[2], true
}

// xmpp_scram_fields reads a SCRAM message's attributes.
func xmpp_scram_fields(text string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(text, ",") {
		if key, value, found := strings.Cut(part, "="); found && len(key) == 1 {
			if _, seen := out[key]; !seen {
				out[key] = value
			}
		}
	}
	return out
}

// xmpp_scram_candidates are the salt, iterations and minted passwords a SCRAM
// sign-in for an address is checked against: those sharing the salt most of
// the account's passwords have, or for an address with none, a salt made from
// the address so that it is the same each time, in the form a real one has -
// sixteen letters and digits (password_salt).
func xmpp_scram_candidates(address string, algorithm string) ([]byte, int, []password_salted) {
	forms := password_scram("xmpp", address, algorithm)
	counts := map[string]int{}
	best := ""
	for _, f := range forms {
		key := string(f.salt) + "|" + strconv.Itoa(f.iterations)
		counts[key]++
		if counts[key] > counts[best] {
			best = key
		}
	}
	var out []password_salted
	for _, f := range forms {
		if string(f.salt)+"|"+strconv.Itoa(f.iterations) == best {
			out = append(out, f)
		}
	}
	if len(out) > 0 {
		return out[0].salt, out[0].iterations, out
	}
	// Each character from a byte of the HMAC below the largest multiple of
	// the alphabet's length, so each is as likely as any other, as a real
	// salt's are; more blocks are made where too few bytes are.
	salt := make([]byte, 0, 16)
	whole := 256 - 256%len(alphanumeric)
	secret := []byte(xmpp_secret())
	for block := 0; len(salt) < 16; block++ {
		text := "salt " + strings.ToLower(address)
		if block > 0 {
			text += " " + strconv.Itoa(block)
		}
		for _, b := range xmpp_hmac(sha256.New, secret, text) {
			if int(b) < whole && len(salt) < 16 {
				salt = append(salt, alphanumeric[int(b)%len(alphanumeric)])
			}
		}
	}
	return salt, password_scram_iterations, nil
}

// xmpp_hmac is an HMAC of text under a key.
func xmpp_hmac(hasher func() hash.Hash, key []byte, text string) []byte {
	m := hmac.New(hasher, key)
	m.Write([]byte(text))
	return m.Sum(nil)
}
