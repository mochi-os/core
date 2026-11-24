//go:build !windows

// Mochi server: replacing a subject's access rules audits what it removed
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"log/syslog"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// audit_captured points the auth audit trail at a socket of the test's own
// and answers a function reading the lines written to it since the last call.
// Unix only: the trail is syslog there.
func audit_captured(t *testing.T) func() []string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "log")
	listener, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Skipf("no datagram socket to capture the audit trail with: %v", err)
	}
	writer, err := syslog.Dial("unixgram", path, syslog.LOG_AUTH|syslog.LOG_INFO, "mochi")
	if err != nil {
		listener.Close()
		t.Skipf("no syslog writer to capture the audit trail with: %v", err)
	}
	previous := audit_auth
	audit_auth = writer
	t.Cleanup(func() {
		audit_auth = previous
		writer.Close()
		listener.Close()
	})
	return func() []string {
		var lines []string
		buffer := make([]byte, 1<<16)
		for {
			listener.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			n, err := listener.Read(buffer)
			if err != nil {
				return lines
			}
			lines = append(lines, string(buffer[:n]))
		}
	}
}

// audit_permissions answers the permission changes among lines for subject on
// resource, as "operation action", sorted.
func audit_permissions(lines []string, subject string, resource string) []string {
	var found []string
	for _, line := range lines {
		_, event, ok := strings.Cut(line, "permission_changed ")
		if !ok {
			continue
		}
		fields := map[string]string{}
		for _, field := range strings.Fields(event) {
			if key, value, ok := strings.Cut(field, "="); ok {
				fields[key] = value
			}
		}
		if fields["subject"] == subject && fields["resource"] == resource {
			found = append(found, fields["operation"]+" "+fields["action"])
		}
	}
	sort.Strings(found)
	return found
}

// TestAccessReplaceAuditsWhatItRemoves: mochi.access.replace takes away every
// rule the subject held on the resource that the new rules leave out, so each
// of those is audited as revoked beside each new rule; an empty set, which
// clears the subject's rules, audits every rule it cleared. Only the new rules
// were audited, so a rule withdrawn this way left no trace.
func TestAccessReplaceAuditsWhatItRemoves(t *testing.T) {
	lines := audit_captured(t)
	db := access_test_database(t)
	access_test_grant(t, db, "u1", "project/p", "view", 1)
	access_test_grant(t, db, "u1", "project/p", "design", 1)
	access_test_grant(t, db, "u1", "project/q", "view", 1)
	lines()

	if err := db.access_replace("u1", "project/p", map[string]bool{"view": true, "write": false}, "owner"); err != nil {
		t.Fatal(err)
	}
	written := lines()
	if got, want := strings.Join(audit_permissions(written, "u1", "project/p"), ", "), "design revoke, view allow, write deny"; got != want {
		t.Errorf("THE POINT: replacing u1's rules audited %q, want %q", got, want)
	}
	if got := audit_permissions(written, "u1", "project/q"); len(got) != 0 {
		t.Errorf("a rule on another resource was audited: %v", got)
	}
	for _, line := range written {
		if strings.Contains(line, "permission_changed") && !strings.Contains(line, "admin=owner") {
			t.Errorf("a change was audited without its granter: %q", line)
		}
	}

	if err := db.access_replace("u1", "project/p", map[string]bool{}, "owner"); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(audit_permissions(lines(), "u1", "project/p"), ", "), "view revoke, write revoke"; got != want {
		t.Errorf("THE POINT: clearing u1's rules audited %q, want %q", got, want)
	}
	if held := db.integer("select count(*) from access where subject='u1' and resource='project/p'"); held != 0 {
		t.Errorf("CONTROL: clearing left %d rules", held)
	}
}
