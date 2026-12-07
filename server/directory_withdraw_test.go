// Mochi server: directory withdrawal unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// entry_store answers a self-row echo for a deleted entity with a host-signed
// entry_delete_self, and drops a row for a live entity without withdrawing.
// Withdrawals are recorded as an entity is deleted or made private and
// broadcast in the background within the directory's pace, each kept until it
// goes out.

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
)

// create_test_directory_db builds the users.db entities table and the
// directory.db entries table inside the create_test_users_db temp
// data_dir, and points net_id at a fixed test peer.
func create_test_directory_db(t *testing.T) {
	t.Helper()
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")

	db := db_open("db/directory.db")
	db.exec(entries_schema)
	db.exec(withdrawals_schema)
	db.exec(tombstones_schema)

	previous_id := net_id
	// Shaped as a peer id, as entry_store checks a row's peer is.
	net_id = "12D3KooWDirectoryWithdrawTestPeerAAAAAAAAAAAAAAAAAAA"
	t.Cleanup(func() { net_id = previous_id })
}

// withdraw_test_entity returns a fresh valid entity id (base58 ed25519
// public key). Used across the directory and broadcast tests wherever only
// the id matters.
func withdraw_test_entity(t *testing.T) string {
	t.Helper()
	id, _ := withdraw_test_signer(t)
	return id
}

// withdraw_test_signer returns the same, plus the private key that signs
// rows for it. Needed wherever the row has to verify, which since the
// verify-first reordering is every path into entry_store's later branches.
func withdraw_test_signer(t *testing.T) (string, ed25519.PrivateKey) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	return base58_encode(public), private
}

// withdraw_test_row builds a received-row Entry naming this host, signed by
// the entity, as a genuine echo of a row this host once published is.
func withdraw_test_row(t *testing.T, entity string, key ed25519.PrivateKey) *Entry {
	t.Helper()
	return withdraw_test_row_for(t, entity, key, net_id)
}

// withdraw_test_row_for is the same for an arbitrary peer, so a test can
// build the foreign-peer row the owner-authoritative branch refuses.
func withdraw_test_row_for(t *testing.T, entity string, key ed25519.PrivateKey, peer string) *Entry {
	t.Helper()
	ts := now()
	en := &Entry{
		Entity:  entity,
		Peer:    peer,
		Name:    "Ghost",
		Class:   "person",
		Version: ts,
		Created: ts,
		Seen:    ts,
		Message: "msg-" + entity,
		Expires: i64toa(now() + pubsub_expires_ttl),
	}
	signable, err := pubsub_signable(en.Message, entity, "directory", "publish", en.Expires, entry_content(en))
	if err != nil {
		t.Fatalf("pubsub_signable: %v", err)
	}
	en.Signature = base58_encode(ed25519.Sign(key, signable))
	return en
}

// withdraw_test_row_unsigned is the attacker's row: the same shape, with a
// signature that verifies against nothing. On push and sync every field
// here is read straight off the wire, so an unauthenticated peer chooses
// the entity id freely.
func withdraw_test_row_unsigned(entity string) *Entry {
	ts := now()
	return &Entry{
		Entity:    entity,
		Peer:      net_id,
		Name:      "Ghost",
		Class:     "person",
		Version:   ts,
		Created:   ts,
		Seen:      ts,
		Message:   "msg-" + entity,
		Expires:   i64toa(now() + pubsub_expires_ttl),
		Signature: base58_encode(make([]byte, ed25519.SignatureSize)),
	}
}

// TestEntryStoreWithdrawsGhostSelfRow confirms an echoed self-row for a
// nonexistent entity triggers entry_delete_self (observable as the local
// row for that (entity, net_id) pair being deleted) and is not stored.
func TestEntryStoreWithdrawsGhostSelfRow(t *testing.T) {
	create_test_directory_db(t)

	ghost, key := withdraw_test_signer(t)
	db := db_open("db/directory.db")
	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Ghost', 'person', 1, 1)", ghost, net_id)

	if entry_store(withdraw_test_row(t, ghost, key), "test") {
		t.Error("self-row echo must not be stored")
	}
	exists, _ := db.exists("select 1 from entries where entity=? and peer=?", ghost, net_id)
	if exists {
		t.Error("ghost self-row must be withdrawn (entry_delete_self not called)")
	}
}

// TestEntryStoreKeepsLiveSelfRow confirms an echoed self-row for an
// entity that exists locally is dropped WITHOUT withdrawal.
func TestEntryStoreKeepsLiveSelfRow(t *testing.T) {
	create_test_directory_db(t)

	live, key := withdraw_test_signer(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-live', 'live@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-live', 'person', 'Live')", live, fingerprint(live))

	db := db_open("db/directory.db")
	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Live', 'person', 1, 1)", live, net_id)

	if entry_store(withdraw_test_row(t, live, key), "test") {
		t.Error("self-row echo must not be stored")
	}
	exists, _ := db.exists("select 1 from entries where entity=? and peer=?", live, net_id)
	if !exists {
		t.Error("live entity's self-row must not be withdrawn")
	}
}

// TestEntryStoreRefusesForeignRowForLocalEntity: a row naming a DIFFERENT peer
// for a locally-owned entity is refused even though it verifies - ownership
// decides, not the signature. It must be genuinely signed, or it is refused a
// step earlier.
func TestEntryStoreRefusesForeignRowForLocalEntity(t *testing.T) {
	create_test_directory_db(t)

	owned, key := withdraw_test_signer(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-own', 'own@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-own', 'person', 'Owned')", owned, fingerprint(owned))

	foreign := withdraw_test_row_for(t, owned, key, "12D3KooWSomeForeignCopyPeerAAAAAAAAAAAAAAAAAAAAAAAAA")
	if entry_store(foreign, "test") {
		t.Error("foreign row for a locally-owned entity must be refused")
	}
	db := db_open("db/directory.db")
	exists, _ := db.exists("select 1 from entries where entity=? and peer<>?", owned, net_id)
	if exists {
		t.Error("foreign row for a locally-owned entity must not be stored")
	}
}

// TestEntryStoreWithdrawalRateLimited confirms repeated echoes of the
// same ghost within the window trigger only one withdrawal.
func TestEntryStoreWithdrawalRateLimited(t *testing.T) {
	create_test_directory_db(t)

	ghost, key := withdraw_test_signer(t)
	db := db_open("db/directory.db")

	entry_store(withdraw_test_row(t, ghost, key), "test")

	// Re-insert a marker row; a second echo inside the rate window must
	// NOT delete it, because the withdrawal budget is spent.
	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Ghost', 'person', 1, 1)", ghost, net_id)
	entry_store(withdraw_test_row(t, ghost, key), "test")
	exists, _ := db.exists("select 1 from entries where entity=? and peer=?", ghost, net_id)
	if !exists {
		t.Error("second echo within the rate window must not trigger another withdrawal")
	}
}

// TestEntryStoreIgnoresUnsignedGhostRow: the ghost branch answers an echo with
// a host-signed broadcast, so it must run after entry_verify. Observable as the
// marker row surviving - entry_delete_self must never have run.
func TestEntryStoreIgnoresUnsignedGhostRow(t *testing.T) {
	create_test_directory_db(t)

	ghost, _ := withdraw_test_signer(t)
	db := db_open("db/directory.db")
	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Ghost', 'person', 1, 1)", ghost, net_id)

	if entry_store(withdraw_test_row_unsigned(ghost), "push") {
		t.Error("unsigned row must not be stored")
	}
	exists, _ := db.exists("select 1 from entries where entity=? and peer=?", ghost, net_id)
	if !exists {
		t.Error("an unsigned row reached the ghost-withdrawal branch: it deleted the row, so it also signed and published a directory/delete")
	}
}

// TestEntryStoreUnsignedGhostSpendsNoRateLimit: the limiter is keyed on the
// entity, so a row reaching the branch unverified also inserts an
// attacker-chosen key. Spending no budget is what proves the branch was never
// entered.
func TestEntryStoreUnsignedGhostSpendsNoRateLimit(t *testing.T) {
	create_test_directory_db(t)

	ghost, key := withdraw_test_signer(t)
	db := db_open("db/directory.db")

	// An unsigned echo first. If it spends the entity's once-per-hour
	// budget, the genuine echo below is refused and the ghost is never
	// withdrawn - the fix turning into a denial of the real feature.
	entry_store(withdraw_test_row_unsigned(ghost), "push")

	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Ghost', 'person', 1, 1)", ghost, net_id)
	entry_store(withdraw_test_row(t, ghost, key), "test")
	exists, _ := db.exists("select 1 from entries where entity=? and peer=?", ghost, net_id)
	if exists {
		t.Error("the unsigned row spent the entity's withdrawal budget, so the genuine echo was refused")
	}
}

// TestEntryStoreIgnoresUnsignedForeignRow pins the same ordering for the
// owner-authoritative branch. It has no side effect of its own, so this is
// a cheaper claim than the ghost case - but it keeps the two branches
// reasoning from a signature that has actually been checked.
func TestEntryStoreIgnoresUnsignedForeignRow(t *testing.T) {
	create_test_directory_db(t)

	owned, _ := withdraw_test_signer(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-own', 'own@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-own', 'person', 'Owned')", owned, fingerprint(owned))

	foreign := withdraw_test_row_unsigned(owned)
	foreign.Peer = "12D3KooWSomeForeignCopyPeerAAAAAAAAAAAAAAAAAAAAAAAAA"
	if entry_store(foreign, "push") {
		t.Error("unsigned foreign row must not be stored")
	}
}

// TestEntryStoreVerifiesBeforeSideEffects is the ordering itself. The
// behavioural tests above see the outcome; this one fails if a later change
// moves either side-effecting branch back above the signature check.
func TestEntryStoreVerifiesBeforeSideEffects(t *testing.T) {
	source, err := os.ReadFile("directory.go")
	if err != nil {
		t.Fatalf("read directory.go: %v", err)
	}
	body := string(source)
	body = body[strings.Index(body, "func entry_keep("):]
	body = body[:strings.Index(body, "\n}\n")]

	verify := strings.Index(body, "if !entry_verify(en)")
	ghost := strings.Index(body, "if en.Peer == net_id")
	local := strings.Index(body, "entity_local(en.Entity)")
	if verify < 0 || ghost < 0 || local < 0 {
		t.Fatalf("entry_store no longer has the expected checks (verify=%d ghost=%d local=%d)", verify, ghost, local)
	}
	if verify > ghost {
		t.Error("the ghost-withdrawal branch runs before entry_verify: it signs and publishes on unauthenticated input")
	}
	if verify > local {
		t.Error("the owner-authoritative branch runs before entry_verify")
	}
}

// withdrawals_test_network stands in for the network and the pace the
// withdrawal sender keeps to: it records each withdrawal broadcast and each
// wait, and counts those during which another republish or withdrawal could
// have started.
type withdrawals_test_network struct {
	sent       []string
	times      []int64
	waits      []time.Duration
	overlapped int
	down       bool // nothing goes out, as with no peers up
}

// ghosts_test_fresh has no ghost waiting, before the test and after it, and
// opens a window of the server's budget for them that lasts the test out.
func ghosts_test_fresh(t *testing.T) {
	t.Helper()
	fresh := func() {
		directory_listing.Lock()
		directory_ghosts = nil
		directory_listing.Unlock()
		rate_limit_entry_ghosts.lock.Lock()
		rate_limit_entry_ghosts.entries["server"] = &rate_limit_entry{reset: now() + 3600}
		rate_limit_entry_ghosts.lock.Unlock()
		rate_limit_entry_withdraw.lock.Lock()
		clear(rate_limit_entry_withdraw.entries)
		rate_limit_entry_withdraw.lock.Unlock()
	}
	fresh()
	t.Cleanup(func() {
		fresh()
		rate_limit_entry_ghosts.reset("server")
	})
}

// ghosts_test_key reports whether the hourly limiter holds a key for an
// entity, spent or not.
func ghosts_test_key(id string) bool {
	rate_limit_entry_withdraw.lock.Lock()
	defer rate_limit_entry_withdraw.lock.Unlock()
	return rate_limit_entry_withdraw.entries[id] != nil
}

// ghosts_test_waiting is the entities whose ghosts wait, in order.
func ghosts_test_waiting() []string {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	out := []string{}
	for _, ghost := range directory_ghosts {
		out = append(out, ghost.entity)
	}
	return out
}

func withdrawals_test_stand_in(t *testing.T) *withdrawals_test_network {
	t.Helper()
	network := &withdrawals_test_network{}
	held := func() {
		if directory_republishing.TryLock() {
			directory_republishing.Unlock()
			network.overlapped++
		}
	}
	saved_withdraw, saved_pause := directory_withdraw, directory_pause
	directory_withdraw = func(entity string, when int64) bool {
		held()
		if network.down {
			return false
		}
		network.sent = append(network.sent, entity)
		network.times = append(network.times, when)
		return true
	}
	directory_pause = func(wait time.Duration) {
		held()
		network.waits = append(network.waits, wait)
	}
	t.Cleanup(func() { directory_withdraw, directory_pause = saved_withdraw, saved_pause })
	ghosts_test_fresh(t)
	// A wake-up an earlier test left is none of this one's.
	select {
	case <-directory_withdrawals_waiting:
	default:
	}
	return network
}

// withdrawals_test_entities makes count public entities and lays this host's
// row for each, as their creation does.
func withdrawals_test_entities(t *testing.T, count int) []Entity {
	t.Helper()
	users := db_open("db/users.db")
	entities := make([]Entity, count)
	for i := range entities {
		id, _ := new_entity_keys(t)
		if !users.scan(&entities[i], "select * from entities where id=?", id) {
			t.Fatalf("CONTROL: entity %q is not in users.db", id)
		}
		directory_create(&entities[i])
	}
	if laid := db_open("db/directory.db").integer("select count(*) from entries where peer=?", net_id); laid != count {
		t.Fatalf("CONTROL: %d of %d rows laid", laid, count)
	}
	return entities
}

// withdrawals_test_waiting is the entities whose withdrawals are recorded and
// not yet sent, sorted.
func withdrawals_test_waiting(t *testing.T) []string {
	t.Helper()
	rows, err := db_open("db/directory.db").rows("select entity from withdrawals")
	if err != nil {
		t.Fatalf("withdrawals: %v", err)
	}
	out := []string{}
	for _, row := range rows {
		out = append(out, row["entity"].(string))
	}
	slices.Sort(out)
	return out
}

// withdrawals_test_listed reports whether this host lists an entity.
func withdrawals_test_listed(id string) bool {
	listed, _ := db_open("db/directory.db").exists("select 1 from entries where entity=? and peer=?", id, net_id)
	return listed
}

// TestDirectoryWithdrawalsKeepToThePace: each entity deleted broadcast its
// withdrawal as it went, so a host deleting many accounts flooded its
// neighbours past the 20 a second they meter it at, and they dropped the rest
// with whatever else it sent that second. A deletion now records the
// withdrawal and returns, sending nothing and waiting on nothing, and the
// sender broadcasts each in its share of directory_republish_rate, one
// republish or withdrawal at a time across the host. Counted by the waits
// asked for, not timed.
func TestDirectoryWithdrawalsKeepToThePace(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	const count = 20
	entities := withdrawals_test_entities(t, count)
	network := withdrawals_test_stand_in(t)

	for i := range entities {
		entities[i].delete()
	}
	if len(network.sent) != 0 || len(network.waits) != 0 {
		t.Fatalf("THE POINT: deleting %d entities broadcast %d withdrawals and waited %d times itself; both are the sender's", count, len(network.sent), len(network.waits))
	}
	if rows := db_open("db/directory.db").integer("select count(*) from entries where peer=?", net_id); rows != 0 {
		t.Errorf("THE POINT: %d rows of deleted entities are still listed", rows)
	}
	want := []string{}
	for _, e := range entities {
		want = append(want, e.ID)
	}
	slices.Sort(want)
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, want) {
		t.Fatalf("THE POINT: %d withdrawals recorded for %d deletions", len(waiting), count)
	}
	select {
	case <-directory_withdrawals_waiting:
	default:
		t.Error("THE POINT: the deletions did not wake the sender")
	}

	// The sender reaches them a while after: each withdrawal carries the time
	// it was recorded, which deletes the rows peers hold from before it.
	directory := db_open("db/directory.db")
	directory.exec("update withdrawals set time=time-100")
	recorded := map[string]int64{}
	rows, _ := directory.rows("select entity, time from withdrawals")
	for _, row := range rows {
		recorded[row["entity"].(string)] = row["time"].(int64)
	}
	directory_withdrawals_send()
	sent := slices.Clone(network.sent)
	slices.Sort(sent)
	if !slices.Equal(sent, want) {
		t.Errorf("THE POINT: the sender broadcast %d withdrawals, want one for each of the %d entities", len(network.sent), count)
	}
	var waited time.Duration
	for _, wait := range network.waits {
		waited += wait
	}
	if len(network.waits) != count || waited < time.Duration(count)*time.Second/directory_republish_rate {
		t.Errorf("THE POINT: %d withdrawals sent with %d waits of %v in all; want a wait after each, at most %d a second", len(network.sent), len(network.waits), waited, directory_republish_rate)
	}
	if network.overlapped != 0 {
		t.Errorf("THE POINT: another republish or withdrawal could start during %d of the sends and waits", network.overlapped)
	}
	for i, when := range network.times {
		if when != recorded[network.sent[i]] {
			t.Errorf("THE POINT: a withdrawal went with the time %d, not %d, when it was recorded", when, recorded[network.sent[i]])
		}
	}
	if waiting := withdrawals_test_waiting(t); len(waiting) != 0 {
		t.Errorf("%d withdrawals are still recorded after they went out", len(waiting))
	}
}

// TestDirectoryWithdrawalsSurviveAStop: a withdrawal stays recorded until it
// goes out, so one that found no peers up, or that the process stopped
// before sending, goes after the next start; and the sweep of this host's
// rows withdraws one whose entity is gone or private with none recorded, as a
// stop between the entity's change and its row's removal leaves it.
func TestDirectoryWithdrawalsSurviveAStop(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 4)
	deleted, gone, private, public := entities[0], entities[1], entities[2], entities[3]
	network := withdrawals_test_stand_in(t)

	deleted.delete()
	network.down = true
	directory_withdrawals_send()
	if len(network.waits) != 0 {
		t.Errorf("a withdrawal that did not go out spent %d waits of the pace", len(network.waits))
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{deleted.ID}) {
		t.Fatalf("THE POINT: with no peers up the withdrawal's record went: %v", waiting)
	}

	// The process stops: its handles close, and the record is on disk.
	db_purge_prefix("db")
	network.down = false
	directory_withdrawals_send()
	if !slices.Equal(network.sent, []string{deleted.ID}) {
		t.Errorf("THE POINT: after a stop the sender broadcast %v, want the withdrawal recorded before it", network.sent)
	}

	users := db_open("db/users.db")
	users.exec("delete from entities where id=?", gone.ID)
	users.exec("update entities set privacy='private' where id=?", private.ID)
	network.sent = nil
	directory_withdraw_orphans()
	want := []string{gone.ID, private.ID}
	slices.Sort(want)
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, want) {
		t.Errorf("THE POINT: the sweep recorded withdrawals for %v, want the gone and the private entity's", waiting)
	}
	if withdrawals_test_listed(gone.ID) || withdrawals_test_listed(private.ID) {
		t.Error("THE POINT: the sweep left a gone or private entity listed")
	}
	if !withdrawals_test_listed(public.ID) {
		t.Error("the sweep withdrew a public entity's row")
	}
	directory_withdrawals_send()
	sent := slices.Clone(network.sent)
	slices.Sort(sent)
	if !slices.Equal(sent, want) {
		t.Errorf("THE POINT: the sweep's withdrawals sent were %v, want %v", sent, want)
	}
}

// TestDirectoryWithdrawalsOfAPrivateEntity: an entity made private is not
// listed from that moment, and its withdrawal is recorded and sent as a
// deleted entity's is. A republish under way with the entity read while it was
// public lays no row for it again, and leaves the withdrawal recorded. An
// entity made public again before its withdrawal went takes the withdrawal
// back, so one made in the same second cannot delete the row just announced.
func TestDirectoryWithdrawalsOfAPrivateEntity(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	network := withdrawals_test_stand_in(t)

	stale := entities[0]
	if err := entity_privacy_set(&entities[0], "private"); err != nil {
		t.Fatal(err)
	}
	if withdrawals_test_listed(stale.ID) || len(network.sent) != 0 {
		t.Fatalf("made private: still listed %v, %d withdrawals broadcast at once", withdrawals_test_listed(stale.ID), len(network.sent))
	}
	directory_republish(&stale, false)
	if withdrawals_test_listed(stale.ID) {
		t.Error("THE POINT: a republish of a copy read while the entity was public listed it again after it went private")
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{stale.ID}) {
		t.Errorf("THE POINT: the republish took the private entity's withdrawal away: %v", waiting)
	}
	directory_withdrawals_send()
	if !slices.Equal(network.sent, []string{stale.ID}) {
		t.Errorf("THE POINT: the sender broadcast %v, want the private entity's withdrawal", network.sent)
	}

	again := &entities[1]
	if err := entity_privacy_set(again, "private"); err != nil {
		t.Fatal(err)
	}
	if err := entity_privacy_set(again, "public"); err != nil {
		t.Fatal(err)
	}
	if !withdrawals_test_listed(again.ID) {
		t.Fatal("CONTROL: the entity made public again is not listed")
	}
	network.sent = nil
	directory_withdrawals_send()
	if len(network.sent) != 0 {
		t.Errorf("THE POINT: the withdrawal of an entity listed again went out after its new row: %v", network.sent)
	}
}

// TestDirectoryWithdrawalsLeaveAnEntityListedAgain: the sender read a page of
// withdrawals and sent each in its turn, a record taken back since by the
// entity's being listed again among them, so an entity made private and public
// again within a second had its new row deleted from every peer by the
// withdrawal arriving after it, and stayed unlisted for up to an hour. The
// record is read again, and the withdrawal sent, under the lock the entity's
// row is laid under.
func TestDirectoryWithdrawalsLeaveAnEntityListedAgain(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	network := withdrawals_test_stand_in(t)
	first, again := &entities[0], &entities[1]
	for _, e := range []*Entity{first, again} {
		if err := entity_privacy_set(e, "private"); err != nil {
			t.Fatal(err)
		}
	}
	directory := db_open("db/directory.db")
	directory.exec("update withdrawals set time=time-1 where entity=?", first.ID)

	// Once the sender has read the page and sent the first withdrawal, the
	// second entity is made public again, in the same second as its record.
	pause := directory_pause
	directory_pause = func(wait time.Duration) {
		pause(wait)
		if len(network.sent) == 1 && again.Privacy == "private" {
			if err := entity_privacy_set(again, "public"); err != nil {
				t.Error(err)
			}
		}
	}
	directory_withdrawals_send()
	if !withdrawals_test_listed(again.ID) {
		t.Fatal("CONTROL: the entity made public again is not listed")
	}
	if !slices.Equal(network.sent, []string{first.ID}) {
		t.Errorf("THE POINT: the sender broadcast %d withdrawals, the one of an entity listed again since it read the record among them; want only the first's", len(network.sent))
	}
	if waiting := withdrawals_test_waiting(t); len(waiting) != 0 {
		t.Errorf("withdrawals still recorded: %v", waiting)
	}
}

// TestEntryDeleteSelfLeavesAPublicEntityListed: the ghost withdrawal and the
// sweep of this host's rows decided an entity was gone or private before the
// lock its row is laid under, so one restored or made public in between had
// the row just laid removed and a withdrawal recorded, and the entity was
// public but unlisted. The entity is read again where its row is removed.
func TestEntryDeleteSelfLeavesAPublicEntityListed(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	withdrawals_test_stand_in(t)
	public, gone := entities[0], entities[1]
	db_open("db/users.db").exec("delete from entities where id=?", gone.ID)

	// Each found its entity gone; one was restored, its row laid, since.
	entry_delete_self(public.ID)
	entry_delete_self(gone.ID)
	if !withdrawals_test_listed(public.ID) {
		t.Error("THE POINT: a public entity's row was withdrawn")
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{gone.ID}) {
		t.Errorf("THE POINT: withdrawals recorded for %v, want the gone entity's alone", waiting)
	}
	if withdrawals_test_listed(gone.ID) {
		t.Error("CONTROL: the gone entity's row is still listed")
	}
}

// TestDirectoryWithdrawalsGoOnPastOneRecordedAgain: a withdrawal recorded
// again in the second one was just sent - a ghost echo of the row, an entity
// made private, public and private again - looked like one sent whose record
// had not gone: the sender warned the administrator and stopped the round,
// leaving every withdrawal behind it waiting. A round takes each record once,
// and one recorded again goes in the next.
func TestDirectoryWithdrawalsGoOnPastOneRecordedAgain(t *testing.T) {
	setup_directory_test(t)
	network := withdrawals_test_stand_in(t)
	directory := db_open("db/directory.db")
	first, later := withdraw_test_entity(t), withdraw_test_entity(t)
	when := now() - 100
	directory.exec("insert into withdrawals (entity, time) values (?, ?)", first, when)

	// As the first goes, it is recorded again in its second, and another
	// behind it.
	pause := directory_pause
	directory_pause = func(wait time.Duration) {
		pause(wait)
		if len(network.sent) == 1 {
			directory.exec("insert into withdrawals (entity, time) values (?, ?)", first, when)
			directory.exec("insert into withdrawals (entity, time) values (?, ?)", later, when+1)
		}
	}
	directory_withdrawals_send()
	if !slices.Equal(network.sent, []string{first, later}) {
		t.Errorf("THE POINT: the round sent %d withdrawals; want the first's, then the one recorded behind it", len(network.sent))
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{first}) {
		t.Fatalf("THE POINT: the withdrawal recorded again is not waiting for the next round: %v", waiting)
	}
	directory_withdrawals_send()
	if !slices.Equal(network.sent, []string{first, later, first}) {
		t.Errorf("THE POINT: the next round sent %v, want the withdrawal recorded again", network.sent[2:])
	}
	if waiting := withdrawals_test_waiting(t); len(waiting) != 0 {
		t.Errorf("withdrawals still recorded: %v", waiting)
	}
}

// withdrawals_test_queued is how many publishes of an entity's directory row
// wait in the queue.
func withdrawals_test_queued(queue *DB, id string) int {
	return queue.integer("select count(*) from queue where type='broadcast' and from_entity=? and service='directory' and event='publish'", id)
}

// TestEntryDeleteSelfDropsAQueuedPublish: an entity's row published while no
// peers were up (an entity created, renamed or made public) waited in the
// queue, and an entity made private meanwhile had its withdrawal go out first,
// since the withdrawal sender tries again every minute and the queue backs
// off further: the late publish then listed the private entity on every peer
// for up to 30 days. The withdrawal takes the queued publish with it.
func TestEntryDeleteSelfDropsAQueuedPublish(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	withdrawals_test_stand_in(t)
	private, other := &entities[0], &entities[1]

	// Renamed while no peers are up: each publish waits in the queue.
	for _, e := range []*Entity{private, other} {
		if err := entity_name_set(e, e.Name+" renamed"); err != nil {
			t.Fatal(err)
		}
	}
	// A broadcast of the entity's that is not its directory row.
	if err := queue_add_broadcast(uid(), private.ID, "", "feeds", "post", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	if withdrawals_test_queued(queue, private.ID) != 1 || withdrawals_test_queued(queue, other.ID) != 1 {
		t.Fatalf("CONTROL: publishes queued with no peers up: %d and %d, want 1 each", withdrawals_test_queued(queue, private.ID), withdrawals_test_queued(queue, other.ID))
	}

	if err := entity_privacy_set(private, "private"); err != nil {
		t.Fatal(err)
	}
	if n := withdrawals_test_queued(queue, private.ID); n != 0 {
		t.Errorf("THE POINT: %d publishes of the row of an entity made private wait to go out after its withdrawal", n)
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{private.ID}) {
		t.Errorf("CONTROL: withdrawals recorded for %v, want the private entity's", waiting)
	}
	if withdrawals_test_queued(queue, other.ID) != 1 {
		t.Error("another entity's queued publish went with the withdrawal")
	}
	if n := queue.integer("select count(*) from queue where from_entity=? and service='feeds'", private.ID); n != 1 {
		t.Errorf("the entity's other broadcasts went with its row's publish: %d left, want 1", n)
	}
}

// TestEntryStoreWithdrawsAnEchoOfAPrivateEntity: a row naming this host for an
// entity it holds was dropped without a withdrawal whenever the entity existed,
// so one made private whose announcement reached peers after its withdrawal -
// a publish queued while no peers were up, or two floods delivered out of
// order - stayed listed on them until the row aged out, though their syncs
// echoed it back here. An echo of a private entity's row is withdrawn as a
// gone entity's is.
func TestEntryStoreWithdrawsAnEchoOfAPrivateEntity(t *testing.T) {
	create_test_directory_db(t)

	private, key := withdraw_test_signer(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-private', 'private@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name, privacy) values (?, '', ?, 'u-private', 'person', 'Private', 'private')", private, fingerprint(private))

	if entry_store(withdraw_test_row(t, private, key), "sync") {
		t.Error("self-row echo must not be stored")
	}
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{private}) {
		t.Errorf("THE POINT: an echo of a private entity's row recorded withdrawals for %v, want the entity's", waiting)
	}
}

// TestDirectoryRelistingPassesTheWithdrawalSent: an entity made public again
// in the second its withdrawal went out was laid at the withdrawal's own time,
// and a peer deletes the rows a withdrawal names up to its time
// (directory_delete_event), in whichever order the two floods reach it:
// wherever the withdrawal came second the new row went, and the entity was
// public but unlisted there until the next hourly republish. The row is laid
// past the last withdrawal sent for the entity.
func TestDirectoryRelistingPassesTheWithdrawalSent(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	network := withdrawals_test_stand_in(t)
	again, late := &entities[0], &entities[1]
	for _, e := range []*Entity{again, late} {
		if err := entity_privacy_set(e, "private"); err != nil {
			t.Fatal(err)
		}
	}
	// One recorded two seconds on stands for the same second whichever second
	// the steps below fall in; the other long before it is sent.
	directory := db_open("db/directory.db")
	directory.exec("update withdrawals set time=? where entity=?", now()+2, again.ID)
	directory.exec("update withdrawals set time=? where entity=?", now()-100, late.ID)
	directory_withdrawals_send()
	if len(network.sent) != 2 {
		t.Fatalf("CONTROL: %d withdrawals sent, want 2", len(network.sent))
	}
	sent := map[string]int64{}
	for i, id := range network.sent {
		sent[id] = network.times[i]
	}

	for _, e := range []*Entity{again, late} {
		if err := entity_privacy_set(e, "public"); err != nil {
			t.Fatal(err)
		}
	}
	var row Entry
	if !directory.scan(&row, "select * from entries where entity=? and peer=?", again.ID, net_id) {
		t.Fatal("CONTROL: the entity made public again is not listed")
	}
	if row.Seen <= sent[again.ID] {
		t.Errorf("THE POINT: the entity was listed again at seen %d, whose row the withdrawal sent at %d deletes on every peer it reaches second", row.Seen, sent[again.ID])
	}
	if !entry_verify(&row) {
		t.Error("THE POINT: the row laid past the withdrawal does not verify")
	}
	if row.Seen > now()+3600 {
		t.Errorf("the row was laid at seen %d, further ahead than receivers take", row.Seen)
	}

	var later Entry
	if !directory.scan(&later, "select * from entries where entity=? and peer=?", late.ID, net_id) {
		t.Fatal("CONTROL: the entity whose withdrawal went long ago is not listed")
	}
	if later.Seen > now() {
		t.Errorf("CONTROL: an entity listed long after its withdrawal's time was laid at seen %d, ahead of now", later.Seen)
	}
	directory_listing.Lock()
	_, kept := directory_withdrawn[late.ID]
	directory_listing.Unlock()
	if kept {
		t.Error("a withdrawal sent long after its time is still held")
	}

	// Made private again in the same second, its withdrawal covers the row
	// just laid ahead of it.
	if err := entity_privacy_set(again, "private"); err != nil {
		t.Fatal(err)
	}
	directory_withdrawals_send()
	if last := network.times[len(network.times)-1]; network.sent[len(network.sent)-1] != again.ID || last < row.Seen {
		t.Errorf("THE POINT: the second withdrawal carried %d, behind the row it withdraws, seen at %d: peers keep the private entity's row", last, row.Seen)
	}
}

// TestDirectoryWithdrawalCoversTheRow: a withdrawal took the second it was
// recorded, though the row it withdrew may be laid a second ahead (a relisting
// in the second of the last withdrawal), and peers delete only rows no newer
// than it. It takes the row's seen where that is later, is never put back by
// another recorded before it goes, and no further ahead than peers take rows.
func TestDirectoryWithdrawalCoversTheRow(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 2)
	withdrawals_test_stand_in(t)
	ahead, adrift := &entities[0], &entities[1]
	directory := db_open("db/directory.db")
	seen := now() + 100
	directory.exec("update entries set seen=? where entity=?", seen, ahead.ID)
	directory.exec("update entries set seen=? where entity=?", now()+10*entry_seen_ahead, adrift.ID)
	for _, e := range []*Entity{ahead, adrift} {
		if err := entity_privacy_set(e, "private"); err != nil {
			t.Fatal(err)
		}
	}
	recorded := func(id string) int64 {
		return directory.integer64("select time from withdrawals where entity=?", id)
	}
	if when := recorded(ahead.ID); when != seen {
		t.Errorf("THE POINT: the withdrawal of a row seen at %d was recorded at %d", seen, when)
	}
	entry_delete_self(ahead.ID)
	if when := recorded(ahead.ID); when != seen {
		t.Errorf("THE POINT: recorded again with its row gone, the withdrawal went from %d to %d", seen, when)
	}
	if when := recorded(adrift.ID); when > now()+entry_seen_ahead {
		t.Errorf("THE POINT: the withdrawal of a row no peer holds was recorded at %d, further ahead than peers take rows", when)
	}
}

// TestDirectoryGhostsNeverHoldBackAWithdrawal: a row naming this host had a
// withdrawal recorded for whatever entity it named, and the one limit on it
// was the entity's, which a stranger mints freely: one push of rows recorded
// 100,000 ahead of every real withdrawal, hours of the pace, and an entity
// made private stayed listed everywhere meanwhile. Echoes of entities this
// host knows nothing of are held to one budget for them all, in memory, and
// the sender takes one only while nothing of this host's own waits.
func TestDirectoryGhostsNeverHoldBackAWithdrawal(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	network := withdrawals_test_stand_in(t)
	real := &entities[0]
	const flood = 300
	minted := make([]string, flood)
	for i := range minted {
		id, key := withdraw_test_signer(t)
		minted[i] = id
		if entry_store(withdraw_test_row(t, id, key), "publish") {
			t.Fatal("CONTROL: a row naming this host was stored")
		}
	}
	if waiting := withdrawals_test_waiting(t); len(waiting) != 0 {
		t.Errorf("THE POINT: %d withdrawals recorded for entities a stranger minted", len(waiting))
	}
	ghosts := ghosts_test_waiting()
	if !slices.Equal(ghosts, minted[:rate_limit_entry_ghosts.limit]) {
		t.Errorf("THE POINT: a flood of %d rows has %d ghosts waiting, want the first %d", flood, len(ghosts), rate_limit_entry_ghosts.limit)
	}
	if ghosts_test_key(minted[flood-1]) || !ghosts_test_key(minted[0]) {
		t.Errorf("THE POINT: a row past the server's budget kept a limiter key of its own")
	}

	// Three ghosts out, the owner makes an entity private: its withdrawal is
	// the next to go, within the pace's next turn.
	pause := directory_pause
	directory_pause = func(wait time.Duration) {
		pause(wait)
		if len(network.sent) == 3 && real.Privacy == "public" {
			if err := entity_privacy_set(real, "private"); err != nil {
				t.Error(err)
			}
		}
	}
	directory_withdrawals_send()
	if at := slices.Index(network.sent, real.ID); at != 3 {
		t.Errorf("THE POINT: the owner's withdrawal, recorded after 3 ghosts had gone, went out in place %d of %d; want the next, 3", at, len(network.sent))
	}
	if want := len(ghosts) + 1; len(network.sent) != want || len(network.waits) != want || network.overlapped != 0 {
		t.Errorf("sent %d withdrawals with %d waits, %d of them overlapped; want %d each and none", len(network.sent), len(network.waits), network.overlapped, want)
	}
	if left := ghosts_test_waiting(); len(left) != 0 {
		t.Errorf("%d ghosts wait after they went", len(left))
	}

	// One recorded as a ghost's turn comes goes ahead of it still.
	if !directory_ghost_add(withdraw_test_entity(t), now()) {
		t.Fatal("CONTROL: a fresh ghost was refused")
	}
	db := db_open("db/directory.db")
	db.exec("insert into withdrawals (entity, time) values (?, ?)", minted[1], now())
	if sent, more := directory_ghost_take(db); sent || !more {
		t.Errorf("THE POINT: a ghost went while a withdrawal waited (sent %v, more %v)", sent, more)
	}
	// With no peers up a ghost keeps its place.
	db.exec("delete from withdrawals")
	network.down = true
	if sent, more := directory_ghost_take(db); sent || more || len(ghosts_test_waiting()) != 1 {
		t.Errorf("with nothing going out, sent %v, more %v and %d ghosts wait; want the one kept", sent, more, len(ghosts_test_waiting()))
	}
}

// TestDirectoryGhostsAreBounded: ghosts waiting while no peers are up stop at
// directory_ghosts_maximum, and one refused for room spends neither budget and
// leaves the limiter no key, so a flood past the room grows nothing; one whose
// turn for the hour is spent gives the server's back; and an entity listed
// again takes its ghost back, whether it is relisted before the ghost's turn or
// found public when it comes.
func TestDirectoryGhostsAreBounded(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	network := withdrawals_test_stand_in(t)
	for i := range directory_ghosts_maximum {
		if !directory_ghost_add(entity_locate_id("ghost", i), now()) {
			t.Fatalf("CONTROL: ghost %d of %d refused", i, directory_ghosts_maximum)
		}
	}
	const flood = 2 * 60
	keys := 0
	for range flood {
		id, key := withdraw_test_signer(t)
		entry_store(withdraw_test_row(t, id, key), "sync")
		if ghosts_test_key(id) {
			keys++
		}
	}
	if n := len(ghosts_test_waiting()); n != directory_ghosts_maximum {
		t.Errorf("THE POINT: %d ghosts wait, past the %d that may", n, directory_ghosts_maximum)
	}
	if spent := entity_locate_spent(rate_limit_entry_ghosts, "server"); keys != 0 || spent != 0 {
		t.Errorf("THE POINT: %d ghosts refused for room left the limiter %d keys and spent %d of the server's budget", flood, keys, spent)
	}

	// One that had its turn this hour takes none of the server's.
	ghosts_test_fresh(t)
	id, key := withdraw_test_signer(t)
	for range 3 {
		entry_store(withdraw_test_row(t, id, key), "sync")
	}
	if spent := entity_locate_spent(rate_limit_entry_ghosts, "server"); spent != 1 {
		t.Errorf("THE POINT: three echoes of one entity spent %d of the server's budget, want 1", spent)
	}

	ghosts_test_fresh(t)
	directory_ghost_add(entities[0].ID, now())
	directory_create(&entities[0])
	if left := ghosts_test_waiting(); len(left) != 0 {
		t.Errorf("THE POINT: an entity listed again keeps its ghost: %v", left)
	}
	rate_limit_entry_withdraw.reset(entities[0].ID)
	if !directory_ghost_add(entities[0].ID, now()) {
		t.Fatal("CONTROL: a ghost was refused")
	}
	directory_withdrawals_send()
	if left := ghosts_test_waiting(); len(network.sent) != 0 || len(left) != 0 {
		t.Errorf("THE POINT: a public entity's ghost went out (%v) or waits still (%v)", network.sent, left)
	}
}

// TestDirectoryEchoOfAWithdrawalWaiting: an echo that came while the entity's
// withdrawal waited for peers spent the one turn an hour its entity has, so an
// echo after the withdrawal went was refused. One whose withdrawal already
// waits, and covers the row, spends nothing.
func TestDirectoryEchoOfAWithdrawalWaiting(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	private := &entities[0]
	if err := entity_privacy_set(private, "private"); err != nil {
		t.Fatal(err)
	}
	_, echo := test_identity(t)
	row := withdraw_test_row(t, private.ID, echo)
	before := db_open("db/directory.db").integer64("select time from withdrawals where entity=?", private.ID)
	row.Seen = before
	entry_ghost(row, "sync")
	if spent := entity_locate_spent(rate_limit_entry_withdraw, private.ID); spent != 0 {
		t.Error("THE POINT: an echo of a row whose withdrawal already waits spent the entity's turn for the hour")
	}
	row.Seen = before + 50
	entry_ghost(row, "sync")
	if spent := entity_locate_spent(rate_limit_entry_withdraw, private.ID); spent != 1 {
		t.Errorf("CONTROL: an echo of a row newer than the withdrawal waiting spent %d turns, want 1", spent)
	}
}

// TestDirectoryEchoAheadIsCovered: a withdrawal an echo made carried now, or
// this host's own row's seen, never the echoed row's, so a row laid ahead of
// now (a relisting in the second of a withdrawal, a clock since set back) was
// deleted on none of the peers holding it, while its entity's turn for the
// hour went; and a ghost waiting kept the time it was added at whatever was
// echoed after. The time goes no further ahead than peers take a row.
func TestDirectoryEchoAheadIsCovered(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	ghosts_test_fresh(t)
	private := &entities[0]
	if err := entity_privacy_set(private, "private"); err != nil {
		t.Fatal(err)
	}
	db := db_open("db/directory.db")
	db.exec("delete from withdrawals")
	_, echo := test_identity(t)
	row := withdraw_test_row(t, private.ID, echo)
	row.Seen = now() + 600
	entry_ghost(row, "sync")
	if at := db.integer64("select time from withdrawals where entity=?", private.ID); at < row.Seen {
		t.Errorf("THE POINT: the withdrawal of a held entity's echo seen at %d carries %d, before the row", row.Seen, at)
	}

	ghost_time := func(entity string) int64 {
		directory_listing.Lock()
		defer directory_listing.Unlock()
		for _, ghost := range directory_ghosts {
			if ghost.entity == entity {
				return ghost.time
			}
		}
		return 0
	}
	minted, key := withdraw_test_signer(t)
	echoed := withdraw_test_row(t, minted, key)
	echoed.Seen = now() + 600
	entry_ghost(echoed, "sync")
	if at := ghost_time(minted); at < echoed.Seen {
		t.Errorf("THE POINT: the ghost of an echo seen at %d carries %d, before the row", echoed.Seen, at)
	}
	echoed.Seen = now() + 900
	entry_ghost(echoed, "sync")
	if at := ghost_time(minted); at < echoed.Seen {
		t.Errorf("THE POINT: a ghost waiting kept %d past a later echo seen at %d", at, echoed.Seen)
	}
	if spent := entity_locate_spent(rate_limit_entry_ghosts, "server"); spent != 1 {
		t.Errorf("a later echo of a ghost waiting spent %d of the server's budget, want the first echo's 1", spent)
	}
	echoed.Seen = now() + 3*entry_seen_ahead
	entry_ghost(echoed, "sync")
	if at := ghost_time(minted); at > now()+entry_seen_ahead {
		t.Errorf("a ghost carries %d, further ahead than peers take a row", at-now())
	}
}

// TestDirectoryGhostWithItsTurnSpent: a ghost whose entity had its turn this
// hour does not wait, and gives back the server's budget it took.
func TestDirectoryGhostWithItsTurnSpent(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	withdrawals_test_stand_in(t)
	ghosts_test_fresh(t)
	minted, key := withdraw_test_signer(t)
	if !rate_limit_entry_withdraw.allow(minted) {
		t.Fatal("CONTROL: a fresh entity had no turn")
	}
	entry_store(withdraw_test_row(t, minted, key), "sync")
	if left := ghosts_test_waiting(); len(left) != 0 {
		t.Errorf("THE POINT: a ghost waits whose entity's turn was spent: %v", left)
	}
	if spent := entity_locate_spent(rate_limit_entry_ghosts, "server"); spent != 0 {
		t.Errorf("THE POINT: a ghost refused for its spent turn kept %d of the server's budget", spent)
	}
	other, other_key := withdraw_test_signer(t)
	entry_store(withdraw_test_row(t, other, other_key), "sync")
	if left := ghosts_test_waiting(); len(left) != 1 {
		t.Errorf("CONTROL: a fresh entity's ghost does not wait: %v", left)
	}
}

// TestDirectoryPushOfThisHostsRowIsRefused: a push carries the pusher's own
// rows, and one naming this host had a withdrawal made of it. Such a row is
// passed over, and the pusher's own beside it are stored.
func TestDirectoryPushOfThisHostsRowIsRefused(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	ghosts_test_fresh(t)
	users := db_open("db/users.db")
	private, key := withdraw_test_signer(t)
	users.exec("insert into users (uid, username) values ('u-private', 'private@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name, privacy) values (?, '', ?, 'u-private', 'person', 'Private', 'private')", private, fingerprint(private))
	minted, minted_key := withdraw_test_signer(t)
	theirs, theirs_key := withdraw_test_signer(t)
	peer, host := test_host(t)
	rows := []*Entry{withdraw_test_row(t, private, key), withdraw_test_row(t, minted, minted_key), test_entry(t, theirs, theirs_key, peer, host, "Theirs", 100, 50, now())}

	rate_limit_directory_push.reset(peer)
	r, w := io.Pipe()
	go func() {
		enc := cbor.NewEncoder(w)
		for _, row := range rows {
			_ = enc.Encode(row)
		}
		w.Close()
	}()
	directory_push_event(&Event{peer: peer, stream: &Stream{reader: r}})
	if waiting, ghosts := withdrawals_test_waiting(t), ghosts_test_waiting(); len(waiting) != 0 || len(ghosts) != 0 {
		t.Errorf("THE POINT: pushed rows naming this host had withdrawals recorded for %v and ghosts for %v", waiting, ghosts)
	}
	if n := db_open("db/directory.db").integer("select count(*) from entries where entity=? and peer=?", theirs, peer); n != 1 {
		t.Error("CONTROL: the pusher's own row was not stored")
	}
	entry_store(rows[0], "sync")
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{private}) {
		t.Errorf("CONTROL: the same row from a sync recorded withdrawals for %v, want the private entity's", waiting)
	}
}

// TestEntryDeleteSelfRemovesTheQueuedPublishFirst: the queued publish went
// after the row and its withdrawal were committed, so a stop between left it
// queued, to list the private entity again, with no row left for the sweep to
// find. It goes first: a stop between leaves the row, which the sweep
// withdraws.
func TestEntryDeleteSelfRemovesTheQueuedPublishFirst(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	e := &entities[0]
	if err := entity_name_set(e, "Renamed"); err != nil {
		t.Fatal(err)
	}
	if n := withdrawals_test_queued(queue, e.ID); n != 1 {
		t.Fatalf("CONTROL: %d publishes queued, want 1", n)
	}

	// The directory's transaction cannot run, as a stop before it would have
	// it.
	directory := db_open("db/directory.db")
	directory.exec("alter table withdrawals rename to aside")
	db_open("db/users.db").exec("update entities set privacy='private' where id=?", e.ID)
	// The failed transaction is logged, not raised: the sweep and the pubsub
	// loop withdraw rows too, where a panic would end the server.
	stopped := func() (stopped bool) {
		defer func() { stopped = recover() != nil }()
		entry_delete_self(e.ID)
		return false
	}()
	if stopped {
		t.Fatal("a withdrawal that could not be recorded raised")
	}
	if n := directory.integer("select count(*) from aside where entity=?", e.ID); n != 0 {
		t.Fatal("CONTROL: the withdrawal was recorded with no table to record it in")
	}
	if n := withdrawals_test_queued(queue, e.ID); n != 0 {
		t.Errorf("THE POINT: stopped before the row went, %d publishes of the private entity wait to go out", n)
	}
	if !withdrawals_test_listed(e.ID) {
		t.Error("THE POINT: the row went without its withdrawal, so no sweep finds it")
	}
	directory.exec("alter table aside rename to withdrawals")
	directory_withdraw_orphans()
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, []string{e.ID}) {
		t.Errorf("CONTROL: the sweep recorded withdrawals for %v, want the private entity's", waiting)
	}
}

// TestEntryDeleteSelfLeavesAPublicEntitysPublish: a caller that found an entity
// private may come to withdraw it once it is public again, its new publish
// queued: the publish is left for its retry, as the row is.
func TestEntryDeleteSelfLeavesAPublicEntitysPublish(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	e := &entities[0]
	for _, privacy := range []string{"private", "public"} {
		if err := entity_privacy_set(e, privacy); err != nil {
			t.Fatal(err)
		}
	}
	if n := withdrawals_test_queued(queue, e.ID); n != 1 {
		t.Fatalf("CONTROL: %d publishes queued by the relisting, want 1", n)
	}
	entry_delete_self(e.ID)
	if n := withdrawals_test_queued(queue, e.ID); n != 1 || !withdrawals_test_listed(e.ID) {
		t.Errorf("THE POINT: a late withdrawal of a public entity left %d publishes queued, listed %v; want 1 and true", n, withdrawals_test_listed(e.ID))
	}
}

// TestDirectoryRelistingStaysWithinWhatPeersTake: a row laid past the last
// withdrawal sent took its time plus a second however far ahead that was, and
// a clock since set back left it further than peers take: they refused the
// relisted row, and each hourly republish of it, until the clock caught up.
func TestDirectoryRelistingStaysWithinWhatPeersTake(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	e := &entities[0]
	t.Cleanup(func() {
		directory_listing.Lock()
		delete(directory_withdrawn, e.ID)
		directory_listing.Unlock()
	})
	lay := func(sent int64) int64 {
		directory_listing.Lock()
		directory_withdrawn[e.ID] = sent
		directory_listing.Unlock()
		directory_create(e)
		return db_open("db/directory.db").integer64("select seen from entries where entity=? and peer=?", e.ID, net_id)
	}
	if seen := lay(now() + 10*entry_seen_ahead); seen > now()+entry_seen_ahead || seen < now() {
		t.Errorf("THE POINT: the relisted row was laid at seen %d, which peers at %d refuse", seen, now())
	}
	near := now() + 100
	if seen := lay(near); seen != near+1 {
		t.Errorf("CONTROL: a row relisted after a withdrawal at %d was laid at %d, want a second past it", near, seen)
	}
	if seen := lay(now() - 100); seen > now() {
		t.Errorf("CONTROL: a row relisted long after its withdrawal was laid at %d, ahead of now", seen)
	}
}

// TestDirectoryListingNeverWaitsOnTheQueue: the pubsub loop takes
// directory_listing, to answer a directory request and for a ghost, and a
// publish and a withdrawal waited on queue.db under it, so one slow write there
// stopped the loop. Neither holds it while it waits, and a ghost does not wait
// at all.
func TestDirectoryListingNeverWaitsOnTheQueue(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 3)
	withdrawals_test_stand_in(t)
	publishing, withdrawing, ghost := &entities[0], &entities[1], &entities[2]
	for _, e := range []*Entity{withdrawing, ghost} {
		if err := entity_name_set(e, "Renamed"); err != nil {
			t.Fatal(err)
		}
		db_open("db/users.db").exec("update entities set privacy='private' where id=?", e.ID)
	}
	saved := queue_add_timeout
	queue_add_timeout = 30 * time.Second
	t.Cleanup(func() { queue_add_timeout = saved })

	// A writer holds queue.db.
	raw, err := sql.Open("sqlite3", filepath.Join(data_dir, "db", "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	writer, err := raw.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.ExecContext(context.Background(), "begin immediate"); err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			writer.ExecContext(context.Background(), "rollback")
		}
	}
	defer release()

	run := func(work func()) chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			work()
		}()
		return done
	}
	// held checks that work waits on queue.db, and that the lock is free while
	// it does.
	held := func(name string, work func()) chan struct{} {
		t.Helper()
		done := run(work)
		time.Sleep(500 * time.Millisecond)
		select {
		case <-done:
			t.Errorf("CONTROL: %s did not wait on queue.db", name)
		default:
		}
		select {
		case <-run(func() { directory_listing.Lock(); directory_listing.Unlock() }):
		case <-time.After(3 * time.Second):
			t.Errorf("THE POINT: %s holds directory_listing while it waits on queue.db", name)
		}
		return done
	}
	published := held("a publish", func() { directory_publish(publishing, true) })
	withdrawn := held("a withdrawal", func() { entry_delete_self(withdrawing.ID) })
	_, echo := test_identity(t)
	answered := run(func() { entry_ghost(withdraw_test_row(t, ghost.ID, echo), "publish") })
	select {
	case <-answered:
	case <-time.After(3 * time.Second):
		t.Error("THE POINT: a ghost, as the pubsub loop meets one, waits on queue.db")
	}

	release()
	for _, done := range []chan struct{}{published, withdrawn, answered} {
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			t.Fatal("CONTROL: work never ended once queue.db was free")
		}
	}
	if n := withdrawals_test_queued(queue, publishing.ID); n != 1 {
		t.Errorf("%d publishes queued with no peers up, want 1", n)
	}
	if n := withdrawals_test_queued(queue, withdrawing.ID); n != 0 {
		t.Errorf("%d publishes of the withdrawn entity are still queued", n)
	}
	want := []string{withdrawing.ID, ghost.ID}
	slices.Sort(want)
	if waiting := withdrawals_test_waiting(t); !slices.Equal(waiting, want) {
		t.Errorf("withdrawals recorded for %v, want %v", waiting, want)
	}
}

// TestDirectoryPublishWaitsForAWithdrawalUnderWay: a publish read the entity's
// row and then announced it, so a withdrawal recorded in between went out ahead
// of the announcement. The row is read and announced in one step under the lock
// the withdrawal takes, and one whose row has gone meanwhile announces and
// queues nothing.
func TestDirectoryPublishWaitsForAWithdrawalUnderWay(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	e := entities[0]

	// A withdrawal under way holds the lock.
	directory_listing.Lock()
	published := make(chan bool, 1)
	go func() { published <- directory_publish(&e, true) }()
	time.Sleep(300 * time.Millisecond)
	early := withdrawals_test_queued(queue, e.ID)
	db_open("db/users.db").exec("update entities set privacy='private' where id=?", e.ID)
	db_open("db/directory.db").exec("delete from entries where entity=?", e.ID)
	directory_listing.Unlock()
	select {
	case <-published:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the publish never ended")
	}
	if late := withdrawals_test_queued(queue, e.ID); early != 0 || late != 0 {
		t.Errorf("THE POINT: the entity's publish was queued while its withdrawal was under way (%d) or after it (%d)", early, late)
	}
}

// TestQueueDropsAPublishNoLongerPublic: a publish of an entity's row that its
// withdrawal could not remove from the queue ends there unsent when its turn
// comes, with or without peers to send to.
func TestQueueDropsAPublishNoLongerPublic(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	e := &entities[0]
	if err := entity_name_set(e, "Renamed"); err != nil {
		t.Fatal(err)
	}
	var q QueueEntry
	if !queue.scan(&q, "select id, type, target, from_entity, to_entity, service, event, content from queue where from_entity=?", e.ID) {
		t.Fatal("CONTROL: no publish queued")
	}
	if queue_send_broadcast(&q) {
		t.Error("CONTROL: a public entity's publish was settled with no peers to send it to")
	}
	db_open("db/users.db").exec("update entities set privacy='private' where id=?", e.ID)
	if !queue_send_broadcast(&q) {
		t.Error("THE POINT: a private entity's publish is kept to go out once there are peers")
	}
	q.Service, q.Event = "feeds", "post"
	if queue_send_broadcast(&q) {
		t.Error("CONTROL: another broadcast of the private entity's was settled unsent")
	}
}

// TestQueuePutsOffAPublishWhileTheListingIsHeld: a directory publish waited
// for directory_listing, and queue_process's pass waits for every row it
// sends, so a holder waiting on directory.db held up every peer's sends. One
// finding the listing held is put off a moment instead, its attempts
// uncounted, and goes as before once the listing is free.
func TestQueuePutsOffAPublishWhileTheListingIsHeld(t *testing.T) {
	setup_directory_test(t)
	queue := setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	withdrawals_test_stand_in(t)
	e := &entities[0]
	if err := entity_name_set(e, "Renamed"); err != nil {
		t.Fatal(err)
	}
	var q QueueEntry
	if !queue.scan(&q, "select id, type, target, from_entity, to_entity, service, event, content from queue where from_entity=?", e.ID) {
		t.Fatal("CONTROL: no publish queued")
	}
	attempts := queue.integer("select attempts from queue where id=?", q.ID)

	directory_listing.Lock()
	done := make(chan bool, 1)
	go func() { done <- queue_send_broadcast(&q) }()
	select {
	case sent := <-done:
		directory_listing.Unlock()
		if sent {
			t.Error("THE POINT: a publish was settled while the listing was held")
		}
	case <-time.After(5 * time.Second):
		directory_listing.Unlock()
		<-done
		t.Fatal("THE POINT: a publish waited for the listing")
	}
	if queue_untouched(q.ID) {
		t.Error("THE POINT: the publish put off is due again at once, for the pass to count a failure")
	}
	if n := queue.integer("select attempts from queue where id=? and status='pending'", q.ID); n != attempts {
		t.Errorf("the publish put off has %d attempts, want %d", n, attempts)
	}
	db_open("db/users.db").exec("update entities set privacy='private' where id=?", e.ID)
	if !queue_send_broadcast(&q) {
		t.Error("CONTROL: with the listing free, a private entity's publish is kept")
	}
}
