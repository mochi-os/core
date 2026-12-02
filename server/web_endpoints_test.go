// Mochi server: the sockets web_start serves, and each address's share of them
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// endpoints_free returns a port nothing is listening on, for a listener the
// test then opens by number.
func endpoints_free(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	return port
}

// Every listed port is served, not only the first: each socket serves in a
// goroutine of its own, so a port after the first answers as surely as the
// first does.
func TestWebServesEveryListedPort(t *testing.T) {
	ports := []int{endpoints_free(t), endpoints_free(t)}
	endpoints := web_endpoints("127.0.0.1", ports, false)
	if len(endpoints) != 2 || endpoints[0].kind != web_plain || endpoints[1].kind != web_plain {
		t.Fatalf("two plain ports gave endpoints %+v", endpoints)
	}
	sockets := web_open(endpoints, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "served")
	}))
	if len(sockets) != 2 {
		t.Fatalf("opened %d of 2 sockets", len(sockets))
	}
	t.Cleanup(func() {
		for _, socket := range sockets {
			socket.server.Close()
		}
	})
	go web_serve(sockets)

	client := &http.Client{Timeout: 2 * time.Second}
	for _, port := range ports {
		response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/", port))
		if err != nil {
			t.Errorf("THE POINT: port %d of two listed was not served: %v", port, err)
			continue
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if string(body) != "served" {
			t.Errorf("port %d answered %q, want the handler's answer", port, body)
		}
	}
}

// A port the certificate authority checks, held by another process when this
// server starts, is said to be: whoever holds it can obtain certificates for
// this server's domains. A plain port held is the bare warning.
func TestWebSaysWhoHoldsTheAuthoritysPort(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Close() })
	address := held.Addr().String()
	for _, c := range []struct {
		kind   string
		loudly bool
	}{{web_secure, true}, {web_plain, false}} {
		captured := capture_log(t)
		if sockets := web_open([]web_endpoint{{address: address, kind: c.kind}}, http.NotFoundHandler()); len(sockets) != 0 {
			t.Fatalf("%s: a held port was opened", c.kind)
		}
		said := captured.String()
		if !strings.Contains(said, "Unable to listen on "+address) {
			t.Errorf("%s: the log does not say the port was not bound: %q", c.kind, said)
		}
		if got := strings.Contains(said, "can answer the certificate authority"); got != c.loudly {
			t.Errorf("THE POINT: %s: the log says who could answer the authority: %v, want %v: %q", c.kind, got, c.loudly, said)
		}
	}
}

// web_endpoints_has reports whether an endpoint of that address and kind is
// among them.
func web_endpoints_has(endpoints []web_endpoint, address string, kind string) bool {
	return slices.Contains(endpoints, web_endpoint{address: address, kind: kind})
}

// While HTTPS is served on 443, port 80 is the ACME and redirect listener and
// never also a plain listener serving the application in clear text, in
// whichever order the ports are listed and whether or not 80 is listed.
func TestWebPortEightyBelongsToTheRedirect(t *testing.T) {
	for _, ports := range [][]int{{80, 443}, {443, 80}, {443}} {
		endpoints := web_endpoints("", ports, true)
		if web_endpoints_has(endpoints, ":80", web_plain) {
			t.Errorf("THE POINT: ports %v with a domain open a plain listener on 80: %+v", ports, endpoints)
		}
		if !web_endpoints_has(endpoints, ":80", web_redirect) || !web_endpoints_has(endpoints, ":443", web_secure) {
			t.Errorf("ports %v with a domain: %+v, want HTTPS on 443 and the redirect on 80", ports, endpoints)
		}
		if len(endpoints) != 2 {
			t.Errorf("ports %v with a domain gave %d endpoints, want 2: %+v", ports, len(endpoints), endpoints)
		}
	}

	// With no domain to hold a certificate there is no HTTPS, and 80 serves
	// the application.
	endpoints := web_endpoints("", []int{80, 443}, false)
	if len(endpoints) != 1 || !web_endpoints_has(endpoints, ":80", web_plain) {
		t.Errorf("ports 80, 443 with no domain: %+v, want only a plain listener on 80", endpoints)
	}

	// A port listed twice is one listener.
	if endpoints := web_endpoints("", []int{8080, 8080}, false); len(endpoints) != 1 {
		t.Errorf("a port listed twice gave %+v, want one listener", endpoints)
	}
}

// web_https_enabled, which the 443 fallback follows, answers by web_endpoints'
// rule: across the configurations these tests cover, it is on exactly when
// web_endpoints opens a secure socket.
func TestWebHttpsEnabledAgreesWithTheEndpoints(t *testing.T) {
	test_data_directory(t)
	domains := setup_domains_test_schema()
	for _, configuration := range []struct {
		ports  string
		domain bool
	}{
		{"80", false}, {"80,443", false}, {"443", false},
		{"80,443", true}, {"443,80", true}, {"443", true},
		{"8443", true}, {"8080,8080", false}, {"80,443,8080", true}, {"8080", true},
	} {
		t.Setenv("MOCHI_WEB_PORTS", configuration.ports)
		domains.exec("delete from domains")
		if configuration.domain {
			domains.exec("insert into domains (domain, verified, created, updated) values ('mochi-os.org', 1, 1, 1)")
		}
		secure := false
		for _, endpoint := range web_endpoints("", ini_ints_commas("web", "ports"), configuration.domain) {
			secure = secure || endpoint.kind == web_secure
		}
		if got := web_https_enabled(); got != secure {
			t.Errorf("THE POINT: ports %s with a domain %v: web_https_enabled %v, web_endpoints secure %v", configuration.ports, configuration.domain, got, secure)
		}
	}
}

// HTTPS is served on 443 alone: 8443 is a plain port like any other.
func TestWebServesHttpsOnFourFortyThreeAlone(t *testing.T) {
	endpoints := web_endpoints("", []int{8443}, true)
	if len(endpoints) != 1 || !web_endpoints_has(endpoints, ":8443", web_plain) {
		t.Errorf("port 8443 with a domain: %+v, want one plain listener", endpoints)
	}
}

// Every socket is bound on the configured listen address, the HTTPS and
// redirect sockets included.
func TestWebEndpointsBindTheListenAddress(t *testing.T) {
	endpoints := web_endpoints("127.0.0.1", []int{80, 443, 8080}, true)
	for _, want := range []web_endpoint{
		{address: "127.0.0.1:443", kind: web_secure},
		{address: "127.0.0.1:80", kind: web_redirect},
		{address: "127.0.0.1:8080", kind: web_plain},
	} {
		if !slices.Contains(endpoints, want) {
			t.Errorf("THE POINT: no %s socket on %s: %+v", want.kind, want.address, endpoints)
		}
	}
	// An IPv6 address is bracketed, so its port is a port.
	endpoints = web_endpoints("::1", []int{443}, true)
	if !web_endpoints_has(endpoints, "[::1]:443", web_secure) || !web_endpoints_has(endpoints, "[::1]:80", web_redirect) {
		t.Errorf("listen ::1 gave %+v, want [::1]:443 and [::1]:80", endpoints)
	}
}

// web_shared_accepted accepts in the background, reporting each connection
// accepted.
func web_shared_accepted(listener net.Listener) chan net.Conn {
	accepted := make(chan net.Conn, 16)
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			accepted <- connection
		}
	}()
	return accepted
}

// web_shared_dial connects from a local address, waits for the server to
// accept it, and returns both ends; the server end is nil when the server
// closed the connection instead of accepting it.
func web_shared_dial(t *testing.T, listener net.Listener, accepted chan net.Conn, from string) (net.Conn, net.Conn) {
	t.Helper()
	dialer := net.Dialer{Timeout: 2 * time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
	client, err := dialer.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial from %s: %v", from, err)
	}
	t.Cleanup(func() { client.Close() })
	select {
	case server := <-accepted:
		t.Cleanup(func() { server.Close() })
		return client, server
	case <-time.After(500 * time.Millisecond):
	}
	// Not accepted: the server should have closed it.
	client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("a connection from %s was neither accepted nor closed: %v", from, err)
	}
	return client, nil
}

// One address may hold only its share of the connection slots: past it a
// connection is closed as it is accepted, while another address is accepted
// as before, and a connection the address closes gives its place back.
func TestWebListenerSharesSlotsByAddress(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := web_bound(raw, 10, 2)
	t.Cleanup(func() { listener.Close() })
	accepted := web_shared_accepted(listener)

	_, first := web_shared_dial(t, listener, accepted, "127.0.0.1")
	_, second := web_shared_dial(t, listener, accepted, "127.0.0.1")
	if first == nil || second == nil {
		t.Fatal("a connection within the address's share was not accepted")
	}
	if _, third := web_shared_dial(t, listener, accepted, "127.0.0.1"); third != nil {
		t.Error("THE POINT: a third connection from an address with a share of two was accepted")
	}
	if _, other := web_shared_dial(t, listener, accepted, "127.0.0.2"); other == nil {
		t.Error("another address was refused while the first held its share")
	}
	first.Close()
	if _, again := web_shared_dial(t, listener, accepted, "127.0.0.1"); again == nil {
		t.Error("a connection closed did not give its address's place back")
	}
}

// The share is a thirty-second of the ceiling, never below 64 while the
// ceiling allows that many.
func TestWebConnectionsShare(t *testing.T) {
	for _, tt := range []struct{ maximum, share int }{{32768, 1024}, {1000, 64}, {2, 2}} {
		if got := web_connections_share(tt.maximum); got != tt.share {
			t.Errorf("share of %d = %d, want %d", tt.maximum, got, tt.share)
		}
	}
}
