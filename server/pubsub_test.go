// Mochi server: /mochi/2 pubsub unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	p2p "github.com/libp2p/go-libp2p"
	p2p_pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// TestMessageSeenMarkAtomic: with concurrent receivers sharing the dedup map,
// exactly one caller may win "not seen"; the rest must dedup.
func TestMessageSeenMarkAtomic(t *testing.T) {
	id := uid()
	const n = 64
	var processed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if !message_seen_mark(id, "peer") {
				processed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := processed.Load(); got != 1 {
		t.Errorf("message_seen_mark let %d concurrent callers process the same id, want exactly 1", got)
	}
}

// canonical_encoder is initialised by protocol2_test.go's package init();
// the signing tests below also call protocol2_init() defensively (it's
// idempotent) so they pass regardless of test file ordering.

// TestPubsubExpiresTTLExceedsMaxRetry: the freshness TTL must outlive the
// longest queue-broadcast retry interval, or a queue-held re-flood lands
// already expired.
func TestPubsubExpiresTTLExceedsMaxRetry(t *testing.T) {
	var maximum int64
	for _, d := range retry_delays {
		if d > maximum {
			maximum = d
		}
	}
	if pubsub_expires_ttl <= maximum {
		t.Errorf("pubsub_expires_ttl (%d) must exceed the max retry interval (%d)", pubsub_expires_ttl, maximum)
	}
}

// TestPubsubFresh: the freshness window accepts a now()+ttl stamp and
// rejects missing, zero, expired, and absurdly-far-future ones.
func TestPubsubFresh(t *testing.T) {
	base := now()
	cases := []struct {
		name    string
		expires string
		want    bool
	}{
		{"full-ttl", i64toa(base + pubsub_expires_ttl), true},
		{"near-future", i64toa(base + 60), true},
		{"missing", "", false},
		{"zero", "0", false},
		{"expired", i64toa(base - 1), false},
		{"far-future", i64toa(base + pubsub_expires_maximum + 60), false},
	}
	for _, c := range cases {
		if got := pubsub_fresh(c.expires); got != c.want {
			t.Errorf("%s: pubsub_fresh(%q) = %v, want %v", c.name, c.expires, got, c.want)
		}
	}
}

// TestPubsubStringContent: all-string content projects fully; any
// non-string value fails the projection so the caller rejects the frame.
func TestPubsubStringContent(t *testing.T) {
	if out, ok := pubsub_string_content(map[string]any{"a": "1", "b": "two"}); !ok || out["a"] != "1" || out["b"] != "two" {
		t.Errorf("all-string content: out=%v ok=%v", out, ok)
	}
	if _, ok := pubsub_string_content(map[string]any{"a": "1", "n": int64(2)}); ok {
		t.Error("non-string value should fail projection")
	}
	if out, ok := pubsub_string_content(nil); !ok || len(out) != 0 {
		t.Errorf("nil content: out=%v ok=%v", out, ok)
	}
}

// TestPubsubSignableDeterministic: the canonical signable is byte-identical for
// a freshly-built map[string]string and the map[string]any a frame decodes to.
func TestPubsubSignableDeterministic(t *testing.T) {
	protocol2_init()
	from := test_entity_id('a')
	expires := i64toa(now() + pubsub_expires_ttl)
	content := map[string]string{"id": from, "name": "Alice", "version": "100", "created": "1000"}

	direct, err := pubsub_signable("m1", from, "directory", "publish", expires, content)
	if err != nil {
		t.Fatalf("signable (direct): %v", err)
	}

	// Simulate the receiver: encode content as a frame would carry it,
	// decode to map[string]any, project back to map[string]string.
	var decoded map[string]any
	if err := cbor_decode_mode.Unmarshal(cbor_encode(content), &decoded); err != nil {
		t.Fatalf("content round-trip decode: %v", err)
	}
	proj, ok := pubsub_string_content(decoded)
	if !ok {
		t.Fatal("projection of round-tripped content failed")
	}
	roundtrip, err := pubsub_signable("m1", from, "directory", "publish", expires, proj)
	if err != nil {
		t.Fatalf("signable (round-trip): %v", err)
	}

	if !bytes.Equal(direct, roundtrip) {
		t.Error("canonical signable differs between map[string]string and decoded map[string]any — determinism broken")
	}
}

// TestPubsubSignVerify: a signature produced by the entity verifies, and a
// tamper to any signed field (content, expires, service, event) or the
// wrong verify key fails.
func TestPubsubSignVerify(t *testing.T) {
	protocol2_init()
	setup_replication_test(t)
	setup_users_test_schema()
	id, _ := new_entity_keys(t)

	expires := i64toa(now() + pubsub_expires_ttl)
	content := map[string]string{"id": id, "name": "Alice", "version": "100"}

	sig := pubsub_sign("m1", id, "directory", "publish", expires, content)
	if len(sig) != ed25519.SignatureSize {
		t.Fatalf("pubsub_sign returned %d-byte signature, want %d", len(sig), ed25519.SignatureSize)
	}

	if err := pubsub_verify("m1", id, "directory", "publish", expires, content, sig); err != nil {
		t.Errorf("verify of untampered signature failed: %v", err)
	}

	tampered := map[string]string{"id": id, "name": "Mallory", "version": "100"}
	if err := pubsub_verify("m1", id, "directory", "publish", expires, tampered, sig); err == nil {
		t.Error("verify accepted tampered content")
	}
	// Rewriting expires to extend the window must fail (expires is signed).
	if err := pubsub_verify("m1", id, "directory", "publish", i64toa(now()+pubsub_expires_maximum), content, sig); err == nil {
		t.Error("verify accepted tampered expires")
	}
	if err := pubsub_verify("m1", id, "directory", "delete", expires, content, sig); err == nil {
		t.Error("verify accepted tampered event")
	}
	other, _ := new_entity_keys(t)
	if err := pubsub_verify("m1", other, "directory", "publish", expires, content, sig); err == nil {
		t.Error("verify accepted signature under the wrong entity")
	}
}

// TestPubsubSignCoversId: id is signed so a captured announcement cannot be
// re-flooded under fresh ids to defeat dedup. The frame type is deliberately
// not signed — pubsub carries only message frames, so the domain implies it.
func TestPubsubSignCoversId(t *testing.T) {
	protocol2_init()
	setup_replication_test(t)
	setup_users_test_schema()
	id, _ := new_entity_keys(t)

	expires := i64toa(now() + pubsub_expires_ttl)
	content := map[string]string{"peer": "12D3KooW", "name": "Alice"}
	sig := pubsub_sign("msg-1", id, "directory", "publish", expires, content)

	if err := pubsub_verify("msg-1", id, "directory", "publish", expires, content, sig); err != nil {
		t.Fatalf("verify of untampered signature failed: %v", err)
	}
	if err := pubsub_verify("msg-2", id, "directory", "publish", expires, content, sig); err == nil {
		t.Error("verify accepted a rewritten id — dedup could be defeated by re-flooding under fresh ids")
	}
}

// directory_announcement builds a directory publish announcement: the entity
// rides as the from and signs the whole message, so the row is proven by
// identity rather than asserted in content.
func directory_announcement(t *testing.T, en *Entry, key ed25519.PrivateKey, expires string) *Announcement {
	t.Helper()
	id := uid()
	content := entry_content(en)
	signable, err := pubsub_signable(id, en.Entity, "directory", "publish", expires, content)
	if err != nil {
		t.Fatalf("pubsub_signable: %v", err)
	}
	any_content := map[string]any{}
	for k, v := range content {
		any_content[k] = v
	}
	return &Announcement{
		ID: id, From: en.Entity, Service: "directory", Event: "publish",
		Expires: expires, Content: any_content,
		Signature: ed25519.Sign(key, signable),
	}
}

// TestPubsubReceiveRoutesDirectory exercises the whole receive path: a signed
// directory publish lands in directory.db; a lower-version row is dropped by
// LWW; an expired announcement is dropped before routing.
func TestPubsubReceiveRoutesDirectory(t *testing.T) {
	protocol2_init()
	setup_replication_test(t)
	setup_users_test_schema()
	ddb := db_open("db/directory.db")
	ddb.exec(entries_schema)
	ddb.exec(tombstones_schema)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	fresh := i64toa(now() + pubsub_expires_ttl)
	base := now() - 100
	name_at := func() (string, int64) {
		row, _ := ddb.row("select name, version from entries where entity=? and peer=?", entity, peer)
		if row == nil {
			return "", 0
		}
		n, _ := row["name"].(string)
		return n, row_int(row, "version")
	}

	// A row announced by any peer but the one it names is not that peer's
	// to bring.
	pubsub_receive(directory_announcement(t, test_entry(t, entity, ek, peer, hk, "Alice Smith", 200, 50, base), ek, fresh), "relayZ", "")
	if name, _ := name_at(); name != "" {
		t.Fatalf("THE POINT: a row naming %q announced with no originator was stored", peer)
	}
	other, _ := test_host(t)
	pubsub_receive(directory_announcement(t, test_entry(t, entity, ek, peer, hk, "Alice Smith", 200, 50, base), ek, fresh), "relayZ", other)
	if name, _ := name_at(); name != "" {
		t.Fatalf("THE POINT: a row naming %q originated by %q was stored", peer, other)
	}

	// Newer row (version 200) routes, verifies, and writes.
	pubsub_receive(directory_announcement(t, test_entry(t, entity, ek, peer, hk, "Alice Smith", 200, 50, base), ek, fresh), "relayZ", peer)
	if name, ver := name_at(); name != "Alice Smith" || ver != 200 {
		t.Fatalf("after v200 frame: name=%q version=%d, want Alice Smith/200", name, ver)
	}

	// Older row (version 100) is dropped by LWW.
	pubsub_receive(directory_announcement(t, test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, base+1), ek, fresh), "relayZ", peer)
	if name, ver := name_at(); name != "Alice Smith" || ver != 200 {
		t.Errorf("stale v100 frame clobbered record: name=%q version=%d, want Alice Smith/200", name, ver)
	}

	// Expired frame is dropped at the freshness check, before routing.
	pubsub_receive(directory_announcement(t, test_entry(t, entity, ek, peer, hk, "Expired", 300, 50, base+2), ek, i64toa(now()-1)), "relayZ", peer)
	if name, ver := name_at(); name != "Alice Smith" || ver != 200 {
		t.Errorf("expired v300 frame was applied: name=%q version=%d, want Alice Smith/200", name, ver)
	}
}

// pubsub_test_topic joins a real GossipSub topic on a fresh host and makes it
// net_pubsub for the rest of the test.
func pubsub_test_topic(t *testing.T) *p2p_pubsub.Topic {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h, err := p2p.New(p2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("test host: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	gs, err := p2p_pubsub.NewGossipSub(ctx, h, p2p_pubsub.WithMaxMessageSize(pubsub_maximum))
	if err != nil {
		t.Fatal(err)
	}
	topic, err := gs.Join(pubsub_topic)
	if err != nil {
		t.Fatal(err)
	}
	saved := net_pubsub
	net_pubsub = topic
	t.Cleanup(func() { net_pubsub = saved })
	return topic
}

// TestPubsubPublishReportsWhatDidNotGo is #157. The size check used the 16 MB
// frame limit while GossipSub carries 1 MiB, and Publish's error was dropped:
// an announcement in between, or any failed publish, counted as sent and had
// its queue row deleted. An announcement refused for good answers no error, as
// there is nothing to retry, but reports that it did not go out, so a budget
// spent on it can be given back.
func TestPubsubPublishReportsWhatDidNotGo(t *testing.T) {
	protocol2_init()
	topic := pubsub_test_topic(t)

	before := pubsub_published.Load()
	oversized := cbor_encode(map[string]any{"blob": strings.Repeat("x", pubsub_maximum)})
	sent, err := pubsub_publish("", "directory", "publish", uid(), oversized)
	if err != nil {
		t.Errorf("an announcement over the size GossipSub carries answered %v; refused for good, it has nothing to retry", err)
	}
	if sent {
		t.Error("THE POINT: an announcement over the size GossipSub carries reported that it went out")
	}
	if pubsub_published.Load() != before {
		t.Error("THE POINT: an announcement over the size GossipSub carries was counted as published")
	}

	sent, err = pubsub_publish("", "directory", "publish", uid(), cbor_encode(map[string]any{"name": "small"}))
	if err != nil {
		t.Fatalf("control: a small announcement failed: %v", err)
	}
	if !sent {
		t.Error("THE POINT: a published announcement reported that it did not go out")
	}
	if pubsub_published.Load() != before+1 {
		t.Error("control: a published announcement was not counted")
	}

	topic.Close()
	sent, err = pubsub_publish("", "directory", "publish", uid(), cbor_encode(map[string]any{"name": "small"}))
	if err == nil {
		t.Error("THE POINT: a publish that failed reported success, so its queue row is deleted as sent")
	}
	if sent {
		t.Error("THE POINT: a publish that failed reported that it went out")
	}
	if pubsub_published.Load() != before+1 {
		t.Error("a failed publish was counted")
	}
}

// TestNetGossipSubSizeIsPubsubMaximum pins the router's limit to the constant
// pubsub_publish checks against: the check is only right while they agree.
func TestNetGossipSubSizeIsPubsubMaximum(t *testing.T) {
	source, err := os.ReadFile("net.go")
	if err != nil {
		t.Fatalf("reading net.go: %v", err)
	}
	if !strings.Contains(string(source), "p2p_pubsub.WithMaxMessageSize(pubsub_maximum)") {
		t.Error("net.go no longer sets the GossipSub message size from pubsub_maximum")
	}
}

// TestPubsubReadEndsWithItsSubscription is #2106: a read error was logged and
// the loop went straight round, so an ended subscription spun a core and mailed
// the administrator on every turn.
func TestPubsubReadEndsWithItsSubscription(t *testing.T) {
	topic := pubsub_test_topic(t)
	subscription, err := topic.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		pubsub_read(subscription)
	}()
	subscription.Cancel()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("THE POINT: the read loop carried on after its subscription ended")
	}
}
