// Mochi server: Email tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	gm "github.com/wneessen/go-mail"
	"net"
	"slices"
	"strings"
	"testing"
)

func TestEmailIdentifier(t *testing.T) {
	first := email_identifier("mochi-server@mail.example")
	if !strings.HasSuffix(first, "@mail.example") {
		t.Errorf("identifier %q does not carry the sender domain", first)
	}
	if len(strings.TrimSuffix(first, "@mail.example")) < 16 {
		t.Errorf("identifier %q has too short a unique part", first)
	}
	if second := email_identifier("mochi-server@mail.example"); second == first {
		t.Errorf("identifier %q not unique across calls", first)
	}

	// A display-name sender contributes only its address's domain.
	if id := email_identifier("Mochi <mochi-server@mail.example>"); !strings.HasSuffix(id, "@mail.example") {
		t.Errorf("identifier %q does not carry the sender domain", id)
	}

	// An unparseable sender falls back rather than panicking; the message
	// itself would already have failed to send.
	if id := email_identifier("not-an-address"); !strings.HasSuffix(id, "@localhost") {
		t.Errorf("identifier %q for unparseable sender should fall back to localhost", id)
	}
}

// The identifier must reach the rendered Message-ID header, angle-bracketed,
// in place of the library's hostname-derived default.
func TestEmailIdentifierHeader(t *testing.T) {
	m := gm.NewMsg()
	if err := m.From("mochi-server@mail.example"); err != nil {
		t.Fatalf("From: %v", err)
	}
	m.SetMessageIDWithValue(email_identifier("mochi-server@mail.example"))

	var rendered bytes.Buffer
	if _, err := m.WriteTo(&rendered); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	for _, line := range strings.Split(rendered.String(), "\r\n") {
		if !strings.HasPrefix(line, "Message-ID:") {
			continue
		}
		if !strings.HasSuffix(strings.TrimSpace(line), "@mail.example>") {
			t.Errorf("Message-ID %q right-hand side is not the sender domain", line)
		}
		return
	}
	t.Error("rendered message has no Message-ID header")
}

// Mochi server: email deliverability guard - never attempt delivery to the
// RFC 2606 / 6761 reserved domains, whose mail can only bounce.
func TestEmailDeliverable(t *testing.T) {
	blocked := []string{
		"p2ptest-owner-123@example.com", "x@example.net", "y@example.org",
		"a@sub.example.com", "b@anything.test", "c@host.invalid",
		"d@foo.localhost", "e@bar.example", "nodomain",
	}
	for _, a := range blocked {
		if email_deliverable(a) {
			t.Errorf("email_deliverable(%q) = true, want false (reserved/undeliverable)", a)
		}
	}
	allowed := []string{
		"alistair@acunningham.org", "duc@gmail.com", "user@mochi-os.org",
		"a@example.company", // NOT example.com - a real-looking TLD
		"b@testcorp.com",    // contains 'test' but not the .test TLD
	}
	for _, a := range allowed {
		if !email_deliverable(a) {
			t.Errorf("email_deliverable(%q) = false, want true (real address)", a)
		}
	}
}

// email_message is the one place the envelope is built; the three senders
// differ only in the body they add.
func TestEmailMessageBuildsEachShape(t *testing.T) {
	test_data_directory(t)
	setup_settings_test_schema()
	setting_set("email_from", "noreply@mochi-os.org")

	types := func(m *gm.Msg) []string {
		var out []string
		for _, part := range m.GetParts() {
			out = append(out, string(part.GetContentType()))
		}
		return out
	}
	plain, err := email_message("user@mochi-os.org", "Subject", email_body_plain("hello"))
	if err != nil || plain == nil || !slices.Equal(types(plain), []string{string(gm.TypeTextPlain)}) {
		t.Fatalf("plain message: %v %v", plain, err)
	}
	if from := plain.GetFrom(); len(from) != 1 || from[0].Address != "noreply@mochi-os.org" {
		t.Errorf("from = %v", from)
	}
	html, err := email_message("user@mochi-os.org", "Subject", email_body_html("<b>hi</b>"))
	if err != nil || html == nil || !slices.Equal(types(html), []string{string(gm.TypeTextHTML)}) {
		t.Errorf("html message: %v %v", html, err)
	}
	both, err := email_message("user@mochi-os.org", "Subject", email_body_multipart("hi", "<b>hi</b>"))
	if err != nil || both == nil || !slices.Equal(types(both), []string{string(gm.TypeTextPlain), string(gm.TypeTextHTML)}) {
		t.Errorf("multipart message: %v %v", both, err)
	}
	// Suppressed, which is no failure: nothing is built and nothing is wrong.
	if m, err := email_message("user@example.com", "Subject", func(m *gm.Msg) {}); m != nil || err != nil {
		t.Errorf("a reserved-domain address was built into a message: %v %v", m, err)
	}
}

// A relay across a network must take STARTTLS; one on the loopback interface
// is asked for it where it offers it; tls = false is plain SMTP anywhere.
func TestEmailTlsPolicyRequiresTlsOffTheLoopback(t *testing.T) {
	host, enabled := email_host, email_tls
	t.Cleanup(func() { email_host, email_tls = host, enabled })

	for _, tt := range []struct {
		host string
		tls  bool
		want gm.TLSPolicy
	}{
		{"127.0.0.1", true, gm.TLSOpportunistic},
		{"::1", true, gm.TLSOpportunistic},
		{"[::1]", true, gm.TLSOpportunistic},
		{"localhost", true, gm.TLSOpportunistic},
		{"127.0.0.2", true, gm.TLSOpportunistic},
		{"smtp.mochi-os.org", true, gm.TLSMandatory},
		{"192.0.2.25", true, gm.TLSMandatory},
		{"localhost.mochi-os.org", true, gm.TLSMandatory},
		{"smtp.mochi-os.org", false, gm.NoTLS},
		{"127.0.0.1", false, gm.NoTLS},
	} {
		email_host, email_tls = tt.host, tt.tls
		if got := email_tls_policy(); got != tt.want {
			t.Errorf("THE POINT: host %q with tls=%v: policy %v, want %v", tt.host, tt.tls, got, tt.want)
		}
	}
}

// A message the mail server cannot be reached for is reported, as a warning,
// and one to an address suppressed as undeliverable is no failure.
func TestEmailDeliverReportsAFailedSend(t *testing.T) {
	test_data_directory(t)
	setup_settings_test_schema()
	setting_set("email_from", "noreply@mochi-os.org")
	email_closed_relay(t)
	captured := log_captured(t)

	if err := email_send("user@mochi-os.org", "Subject", "body"); err == nil {
		t.Error("THE POINT: a send to a relay that refused the connection reported success")
	}
	if !strings.Contains(strings.Join(captured.lines, "\n"), "Email failed to send message") {
		t.Errorf("the failed send was not logged: %v", captured.lines)
	}
	if err := email_send("user@example.com", "Subject", "body"); err != nil {
		t.Errorf("a suppressed address reported a failure: %v", err)
	}
}

// email_closed_relay points the mail client at a local port nothing listens
// on, plainly, for the rest of the test: every send is refused at once.
func email_closed_relay(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	host, number, enabled := email_host, email_port, email_tls
	email_host, email_port, email_tls = "127.0.0.1", port, false
	t.Cleanup(func() { email_host, email_port, email_tls = host, number, enabled })
}
