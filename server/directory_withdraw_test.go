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
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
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
	db.exec("create table entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', primary key ( entity, peer ) )")
	db.exec(withdrawals_schema)

	previous_id := net_id
	net_id = "12D3KooWDirectoryWithdrawTestPeer"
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

	foreign := withdraw_test_row_for(t, owned, key, "12D3KooWSomeForeignClonePeer")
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
	foreign.Peer = "12D3KooWSomeForeignClonePeer"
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
	body = body[strings.Index(body, "func entry_store("):]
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
}
