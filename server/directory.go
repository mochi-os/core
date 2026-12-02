// Mochi server: Directory
//
// One row per (entity, peer): a host publishes and deletes only rows naming
// itself, and every row carries the entity's ed25519 signature over the whole
// row, peer and seen included, so no arrival path has to be trusted.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Entry is one directory row and the sync stream's wire shape.
type Entry struct {
	Entity      string
	Peer        string
	Name        string
	Class       string
	Data        string
	Fingerprint string
	Version     int64
	Created     int64
	Seen        int64
	Message     string // the announcement's frame id
	Expires     string // the announcement's signed freshness bound
	Signature   string // the entity's signature over the whole announcement
}

// A row's own signature is the pubsub announcement's, so it carries
// pubsub_domain. Only the host-key withdrawal needs a domain of its own.
const entry_delete_domain = "mochi/2/entry/delete"

var api_directory = sls.FromStringDict(sl.String("mochi.directory"), sl.StringDict{
	"get":    sl.NewBuiltin("mochi.directory.get", api_directory_get),
	"search": sl.NewBuiltin("mochi.directory.search", api_directory_search),
})

// directory_init registers the directory app and its handlers; called from
// main_serve.
func directory_init() {
	a := app("directory")
	a.service("directory")
	// All payloads are self-verifying; the message envelope is anonymous.
	a.event_anonymous("publish", directory_publish_event)
	a.event_anonymous("delete", directory_delete_event)
	a.event_anonymous("request", directory_request_event)
	a.event_anonymous("sync", directory_sync_event)
	a.event_anonymous("push", directory_push_event)
}

// entry_content projects a row back to the content map its announcement
// carried. The entity is NOT in content — it is the announcement's from,
// which is what makes the row self-signing rather than self-asserted.
func entry_content(en *Entry) map[string]string {
	return map[string]string{
		"peer":    en.Peer,
		"name":    en.Name,
		"class":   en.Class,
		"data":    en.Data,
		"version": i64toa(en.Version),
		"created": i64toa(en.Created),
		"seen":    i64toa(en.Seen),
	}
}

// entry_verify checks a row against the entity signature its announcement
// carried. The row stores the whole signed announcement, so this works
// identically for one that arrived by flood and one re-served from the
// database over a sync stream — there is no second signature.
func entry_verify(en *Entry) bool {
	return pubsub_verify(en.Message, en.Entity, "directory", "publish",
		en.Expires, entry_content(en), base58_decode(en.Signature, "")) == nil
}

// entry_delete_signable returns the canonical CBOR a host signs to delete
// its own row.
func entry_delete_signable(entity, peer string, time int64) ([]byte, error) {
	return canonical_encoder.Marshal(map[string]any{
		"v":      entry_delete_domain,
		"entity": entity,
		"peer":   peer,
		"time":   i64toa(time),
	})
}

// entry_store is the single gate every received row passes through —
// live publish and sync alike: validate fields, verify both signatures,
// apply the ordering rules, upsert. Returns whether the row was stored.
func entry_store(en *Entry, source string) bool {
	if !valid(en.Entity, "entity") || !valid(en.Name, "display") || !valid(en.Class, "constant") || !valid(en.Data, "text") {
		debug("Directory dropping invalid row for %q from %s", en.Entity, source)
		return false
	}
	if en.Version <= 0 || en.Created <= 0 || en.Seen <= 0 || en.Seen > now()+entry_seen_ahead {
		debug("Directory dropping row with bad timestamps for %q from %s", en.Entity, source)
		return false
	}
	// Verify before the branches below act on the row: the ghost branch answers
	// with a host-signed broadcast, so an unverified entity id read off the wire
	// would buy a signature and a publish from us.
	if !entry_verify(en) {
		info("Directory dropping row with bad signature: entity=%q peer=%q from %s", en.Entity, en.Peer, source)
		return false
	}
	// A row naming this host for an entity gone or private locally is a ghost
	// only this host's key can withdraw: a pre-wipe row, or an announcement
	// that reached peers after the entity's withdrawal did (a publish queued
	// while no peers were up, or two floods delivered out of order). Answer
	// the echo with a deletion. A replayed copy never overrides local state,
	// which directory_create alone rebuilds.
	if en.Peer == net_id {
		entry_ghost(en, source)
		return false
	}
	// Owner-authoritative: a row naming a DIFFERENT peer for a locally-owned
	// entity is stale. A clone or restored backup holds the entity's keys, so its
	// rows VERIFY; ownership, not the signature, is what makes them wrong.
	if local, ok := entity_local(en.Entity); !ok || local {
		if local {
			debug("Directory dropping foreign row for locally-owned %q (peer=%q) from %s", en.Entity, en.Peer, source)
		}
		return false
	}

	db := db_open("db/directory.db")
	row, _ := db.row("select version, seen from entries where entity=? and peer=?", en.Entity, en.Peer)
	if row != nil {
		version, _ := row["version"].(int64)
		seen, _ := row["seen"].(int64)
		newer := en.Version > version || (en.Version == version && en.Seen > seen)
		if !newer {
			return false
		}
	}

	// Fingerprint is derived locally, never trusted from the wire.
	db.exec("replace into entries (entity, peer, name, class, data, fingerprint, version, created, seen, message, expires, signature) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		en.Entity, en.Peer, en.Name, en.Class, en.Data, fingerprint(en.Entity), en.Version, en.Created, en.Seen, en.Message, en.Expires, en.Signature)

	queue_checks.add(en.Entity)
	return true
}

// entry_seen_ahead is how many seconds ahead of now a row's seen may be, for
// a host whose clock runs ahead (entry_store).
const entry_seen_ahead = 3600

// entry_withdrawal_time is the time a withdrawal made now carries to cover a
// row seen at seen: now, or the row's seen where that is later, no further
// ahead than peers take a row (entry_seen_ahead).
func entry_withdrawal_time(seen int64) int64 {
	t := now()
	return max(t, min(seen, t+entry_seen_ahead))
}

// entry_ghost withdraws a verified row naming this host that came back to it,
// for an entity it does not list. One whose entity is held here as private, or
// that this host's own row still lists, is this host's own to withdraw and no
// stranger can make one, so it is withdrawn as any other change is
// (entry_withdraw), once an hour an entity (rate_limit_entry_withdraw).
// Any other may be a row this host laid before a wipe, or one a stranger
// signed for an entity it minted a moment ago, and nothing tells the two
// apart: it waits behind this host's own withdrawals (directory_ghosts),
// within a budget for all of them (rate_limit_entry_ghosts). One past the
// budget is dropped: it comes back only with a later sync whose window still
// covers the row, and otherwise ages out on the peers holding it. Nothing is
// spent on an entity whose withdrawal is already waiting and covers the row,
// and a ghost waiting for one takes the row's seen where that is later. Every
// withdrawal made here covers the echoed row's seen, so one laid ahead of now
// (a relisting in the second of a withdrawal, a clock since set back) is
// deleted on the peers holding it rather than left with the hour's turn spent.
func entry_ghost(en *Entry, source string) {
	held, err := db_open("db/users.db").row("select privacy from entities where id=?", en.Entity)
	if err != nil {
		info("Directory unable to read entity %q for a row naming this host from %s: %v", en.Entity, source, err)
		return
	}
	if held != nil && held["privacy"] == "public" {
		return
	}
	db := db_open("db/directory.db")
	waiting, err := db.exists("select 1 from withdrawals where entity=? and time>=?", en.Entity, en.Seen)
	if err != nil {
		info("Directory unable to read the withdrawal waiting for %q: %v", en.Entity, err)
		return
	}
	if waiting {
		return
	}
	listed, err := db.exists("select 1 from entries where entity=? and peer=?", en.Entity, net_id)
	if err != nil {
		info("Directory unable to read this host's row for %q: %v", en.Entity, err)
		return
	}
	if held != nil || listed {
		if rate_limit_entry_withdraw.allow(en.Entity) {
			info("Directory withdrawing ghost row for %q echoed by %s: entity not listed here", en.Entity, source)
			// Not entry_delete_self: the pubsub loop comes here, and waits on
			// no queue.db. A publish still queued is dropped when its turn
			// comes (queue_send_broadcast).
			entry_withdraw(en.Entity, en.Seen)
		}
		return
	}
	when := entry_withdrawal_time(en.Seen)
	if directory_ghost_raise(en.Entity, when) {
		return
	}
	// The server's budget first, and the entity's turn only for one that
	// waits, so a flood of minted entities keeps no limiter key for any the
	// budget or the room refuses.
	if !rate_limit_entry_ghosts.allow("server") {
		return
	}
	if !directory_ghost_add(en.Entity, when) {
		rate_limit_entry_ghosts.refund("server")
		return
	}
	info("Directory withdrawing ghost row for %q echoed by %s: entity not here", en.Entity, source)
}

// queue_checks holds the entities entry_store has stored a row for since its
// worker last looked, whose queued rows the row may make due
// (queue_check_entity). One worker at a time drains them off the path that
// stores directory rows, a batch per read, so a burst of rows - a directory
// sync catching up, or publishes from minted entities - costs one goroutine and
// a read a batch rather than a goroutine and a write lock each. A test waits
// for it before its databases go and starts none until they have.
var queue_checks = queue_checking{waiting: map[string]bool{}}

// queue_checking is the entities waiting for a check, whether the worker is
// running, a count of the checks running, and whether new ones may start:
// always in a server, and in a test except while its databases go. full is set
// when an entity arrived with queue_checks_maximum already waiting: the next
// pass then checks every recipient's rows (queue_check_unrouted), so none is
// missed.
type queue_checking struct {
	lock    sync.Mutex
	waiting map[string]bool
	full    bool
	working bool
	running int
	stopped bool
}

const (
	// queue_checks_maximum bounds the entities waiting for their check.
	queue_checks_maximum = 4096
	// queue_checks_batch is how many entities one read checks.
	queue_checks_batch = 256
)

// add has entity's rows checked, starting the worker when none is running.
// Nothing is checked while checks are stopped.
func (c *queue_checking) add(entity string) {
	c.lock.Lock()
	if c.stopped {
		c.lock.Unlock()
		return
	}
	switch {
	case c.waiting[entity]:
	case len(c.waiting) < queue_checks_maximum:
		c.waiting[entity] = true
	default:
		c.full = true
	}
	if c.working {
		c.lock.Unlock()
		return
	}
	c.working = true
	c.lock.Unlock()
	if !c.start() {
		// Stopped meanwhile: what waits is checked by the next worker.
		c.lock.Lock()
		c.working = false
		c.lock.Unlock()
		return
	}
	go guard("queue checks", c.finish, c.work)
}

// work drains the entities waiting, a batch at a time, and ends when none is
// left, deciding so under the lock add takes, so an entity added as it ends
// starts another. What was added before checks stopped is still checked: only
// adding stops.
func (c *queue_checking) work() {
	for {
		c.lock.Lock()
		if len(c.waiting) == 0 && !c.full {
			c.working = false
			c.lock.Unlock()
			c.end()
			return
		}
		full := c.full
		c.full = false
		batch := make([]string, 0, min(len(c.waiting), queue_checks_batch))
		for entity := range c.waiting {
			if len(batch) == queue_checks_batch {
				break
			}
			batch = append(batch, entity)
			delete(c.waiting, entity)
		}
		c.lock.Unlock()
		if full {
			queue_check_unrouted()
		}
		queue_checker(batch...)
	}
}

// queue_checker is what the worker checks a batch with: queue_check_entity, a
// var so a test can see the batches.
var queue_checker = queue_check_entity

// finish counts out a worker a fault ended. What it left waiting is checked by
// the worker the next add starts.
func (c *queue_checking) finish() {
	c.lock.Lock()
	c.working = false
	c.lock.Unlock()
	c.end()
}

// start counts in a check about to run, or answers false, and counts in none,
// while checks are stopped.
func (c *queue_checking) start() bool {
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.stopped {
		return false
	}
	c.running++
	return true
}

// end counts out a check start counted in, once it has run.
func (c *queue_checking) end() {
	c.lock.Lock()
	c.running--
	c.lock.Unlock()
}

// directory_listing holds laying an entity's row (directory_create),
// announcing it (directory_flood, queue_send_broadcast), withdrawing it
// (entry_withdraw) and sending the withdrawal (directory_withdrawal_take,
// directory_ghost_take) to one at a time. Each entity is made private or
// deleted before its row is withdrawn, so a row laid from an Entity read
// earlier is laid either before the withdrawal, which removes it, or after the
// change, which directory_create then reads and lays nothing; a row is
// announced only while its entity is listed, so before its withdrawal; and a
// withdrawal goes out either before the entity is listed again, or not at
// all. The pubsub loop takes it, so nothing waits on queue.db under it.
var directory_listing sync.Mutex

// directory_ghost is a withdrawal an echo asked for (entry_ghost).
type directory_ghost struct {
	entity string
	time   int64
}

// directory_ghosts is the withdrawals waiting that entry_ghost could not tell
// from a stranger's, oldest first, held under directory_listing. The sender
// takes one only while none of this host's own waits (directory_ghost_take).
// They are in memory alone: a stop drops them, as the budget drops any past
// it (entry_ghost).
var directory_ghosts []directory_ghost

// directory_ghosts_maximum bounds directory_ghosts, which grows while no
// peers are up to send to: ten minutes of rate_limit_entry_ghosts.
const directory_ghosts_maximum = 600

// directory_ghost_add has an entity's withdrawal, carrying when, wait behind
// this host's own, taking the entity's turn for the hour
// (rate_limit_entry_withdraw) and waking the sender. Reports whether it was
// added: false when it waits already, when as many as may wait do, or when its
// turn is spent. The turn is asked for last, so one refused for room leaves the
// limiter no key.
func directory_ghost_add(entity string, when int64) bool {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	for _, ghost := range directory_ghosts {
		if ghost.entity == entity {
			return false
		}
	}
	if len(directory_ghosts) >= directory_ghosts_maximum || !rate_limit_entry_withdraw.allow(entity) {
		return false
	}
	directory_ghosts = append(directory_ghosts, directory_ghost{entity, when})
	directory_withdrawals_wake()
	return true
}

// directory_ghost_raise has an entity's waiting ghost carry when, where that
// is later than its own time, so it covers a row echoed since it was added.
// Reports whether one waits.
func directory_ghost_raise(entity string, when int64) bool {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	for i := range directory_ghosts {
		if directory_ghosts[i].entity == entity {
			directory_ghosts[i].time = max(directory_ghosts[i].time, when)
			return true
		}
	}
	return false
}

// directory_ghost_remove drops an entity's waiting ghost: the entity is listed
// again, or this host's own withdrawal of it is recorded. Called under
// directory_listing.
func directory_ghost_remove(entity string) {
	directory_ghosts = slices.DeleteFunc(directory_ghosts, func(ghost directory_ghost) bool { return ghost.entity == entity })
}

// directory_withdrawn is the time each withdrawal this host sent in the last
// directory_withdrawn_age seconds carried, by entity, held under
// directory_listing. A row laid for the entity again takes a seen past it
// (directory_create): a peer deletes the rows a withdrawal names up to its
// time, and may deliver the two floods in either order, so a row relisted in
// the second a withdrawal went, at the same seen, would be deleted wherever
// the withdrawal arrived second.
var directory_withdrawn = map[string]int64{}

// directory_withdrawn_age is how many seconds a sent withdrawal's time is
// kept (directory_withdrawn): a row laid later than that is past it anyway.
const directory_withdrawn_age = 5

// directory_withdrawn_record notes that a withdrawal for entity carrying when
// went out, and forgets those older than directory_withdrawn_age. Called under
// directory_listing.
func directory_withdrawn_record(entity string, when int64) {
	if when > directory_withdrawn[entity] {
		directory_withdrawn[entity] = when
	}
	cutoff := now() - directory_withdrawn_age
	for id, sent := range directory_withdrawn {
		if sent < cutoff {
			delete(directory_withdrawn, id)
		}
	}
}

// directory_create builds or refreshes this host's row for a local public
// entity. Unchanged content keeps its version; a change takes version = now()
// and a rename also resets created, so an impersonator cannot inherit
// seniority. The row is laid from the entity as it is now, read again here,
// not from the caller's copy, which may be older than a change: a republish
// walking a list read minutes ago would otherwise lay and announce a name or
// data since changed, newer than the change's own row. An entity that is no
// longer public keeps no row.
func directory_create(caller *Entity) {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	directory_lay(caller)
}

// directory_lay is directory_create's work. Called under directory_listing.
func directory_lay(caller *Entity) {
	debug("Directory creating entry %q", caller.ID)
	var current []Entity
	if err := db_open("db/users.db").scans(&current, "select * from entities where id=? and privacy='public'", caller.ID); err != nil {
		warn("Directory unable to read entity %q: %v", caller.ID, err)
		return
	}
	if len(current) == 0 {
		debug("Directory skipping entry for %q: the entity is not public", caller.ID)
		return
	}
	e := &current[0]
	now := now()

	db := db_open("db/directory.db")
	var existing Entry
	have := db.scan(&existing, "select * from entries where entity=? and peer=?", e.ID, net_id)

	version := now
	created := now
	if have && existing.Name == e.Name && existing.Class == e.Class && existing.Data == e.Data {
		version = existing.Version
		created = existing.Created
	} else if have && existing.Name == e.Name {
		created = existing.Created
	}

	// Past the last withdrawal sent for the entity, which peers apply to the
	// rows seen up to its time in whichever order the two arrive
	// (directory_withdrawn), and the row is signed as laid. A second past the
	// last row laid, where the clock has run steadily. A clock since set back
	// leaves the withdrawal's time further ahead, and the row then goes no
	// further than receivers take (entry_seen_ahead): past that they would
	// refuse it outright.
	seen := now
	if sent, found := directory_withdrawn[e.ID]; found {
		seen = max(now, min(sent+1, now+entry_seen_ahead))
	}

	// Mint the announcement this row IS: the same signed artifact the network
	// receives, kept so the sync stream can re-serve it without re-signing.
	en := Entry{Entity: e.ID, Peer: net_id, Name: e.Name, Class: e.Class, Data: e.Data,
		Version: version, Created: created, Seen: seen,
		Message: uid(), Expires: i64toa(now + pubsub_expires_ttl)}
	sig := pubsub_sign(en.Message, en.Entity, "directory", "publish", en.Expires, entry_content(&en))
	if sig == nil {
		if !entity_present(e.ID) {
			debug("Directory skipping entry for %q: the entity is gone", e.ID)
			return
		}
		warn("Directory unable to sign entry for %q", e.ID)
		return
	}
	en.Signature = base58_encode(sig)

	db.exec("replace into entries (entity, peer, name, class, data, fingerprint, version, created, seen, message, expires, signature) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		en.Entity, en.Peer, en.Name, en.Class, en.Data, fingerprint(en.Entity), en.Version, en.Created, en.Seen, en.Message, en.Expires, en.Signature)
	// The entity is listed again, so a withdrawal still waiting for it would
	// only chase the row just laid: one made in the same second deletes it.
	db.exec("delete from withdrawals where entity=?", e.ID)
	directory_ghost_remove(e.ID)
}

// directory_publish broadcasts this host's row for a local entity to the
// network, laying the row first when there is none (directory_lay), and
// reports whether the broadcast went out. One that did not is queued for a
// retry with allow_queue, once directory_listing is released: an entity
// withdrawn in between has its queued announcement dropped when its turn comes
// (queue_send_broadcast), and one a stop cut short goes out with the startup's
// republish.
func directory_publish(e *Entity, allow_queue bool) bool {
	m, sent := directory_flood(e)
	if m == nil || sent || !allow_queue {
		return sent
	}
	if err := queue_add_broadcast(m.ID, m.From, m.To, m.Service, m.Event, m.FromApp, m.Services, cbor_encode(m.content), nil, m.expires); err != nil {
		info("Directory unable to queue the announcement of %q for retry: %v", e.ID, err)
	}
	return false
}

// directory_flood reads this host's row for a local entity, laying it first
// when there is none, and broadcasts it, in one step under directory_listing,
// so none is sent once the row's withdrawal is recorded. Answers the
// announcement and whether it went out, nil for an entity with no row. Sending
// waits on the pubsub loop, which waits on nothing that takes the lock, as
// directory_withdrawal_take's does.
func directory_flood(e *Entity) (*Message, bool) {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	db := db_open("db/directory.db")
	var en Entry
	if !db.scan(&en, "select * from entries where entity=? and peer=?", e.ID, net_id) {
		directory_lay(e)
		if !db.scan(&en, "select * from entries where entity=? and peer=?", e.ID, net_id) {
			return nil, false
		}
	}

	// The entity signs its own announcement, so it rides as the from — an
	// identity the receiver proves, not a field it reads out of content.
	m := message(en.Entity, "", "directory", "publish")
	for k, v := range entry_content(&en) {
		m.set(k, v)
	}
	return m, m.publish(false)
}

// directory_republish_rate is how many of this host's rows its republishes and
// withdrawals broadcast a second between them (directory_republish,
// directory_withdrawals_send). Neighbours meter what a host floods on the
// application plane at 20 a second (rate_limit_pubsub_in), and drop the rest.
// What this host originates there is held to 16 a second: republishes and
// withdrawals at 8, answers to directory requests at 4
// (rate_limit_directory_answers) and its own requests at 4
// (rate_limit_directory_burst), 8 + 4 + 4 = 16. That leaves 4 a second for
// what no budget paces - an entity created or renamed, an account restored,
// world gossip at 30 a minute, broadcasts the queue retries - and what the
// host relays for others.
const directory_republish_rate = 8

// directory_republishing holds the host's republishes and withdrawals to one
// at a time, so the startup and hourly republishes and the withdrawal sender
// share directory_republish_rate should they overlap.
var directory_republishing sync.Mutex

// directory_republish lays and broadcasts this host's row for a local entity
// (directory_create, directory_publish), for a republish of every public
// entity, and waits out its share of directory_republish_rate before another
// republish may start.
func directory_republish(e *Entity, allow_queue bool) {
	directory_republishing.Lock()
	defer directory_republishing.Unlock()
	directory_create(e)
	directory_publish(e, allow_queue)
	directory_pause(time.Second / directory_republish_rate)
}

// directory_pause is how a republish or withdrawal waits. A var so tests can
// count the waits rather than take them.
var directory_pause = time.Sleep

// entry_delete_self removes any publish of this host's row for an entity still
// queued (directory_unqueue), and then withdraws the row (entry_withdraw): in
// that order, so a stop between the two leaves a row the sweep withdraws
// (directory_withdraw_orphans).
func entry_delete_self(entity string) {
	directory_unqueue(entity)
	entry_withdraw(entity, 0)
}

// directory_unqueue removes the publishes of this host's row for an entity
// that were queued while no peers were up (directory_publish), and that would
// go out after its withdrawal, whose sender retries sooner than the queue backs
// off, and list the entity on every peer until the row aged out. Which are
// queued is read before whether the entity is public, so one queued by a
// relisting, which made the entity public first, is never among those removed.
// One that cannot be removed, or is queued as the withdrawal is made, is
// dropped when its turn comes (queue_send_broadcast).
func directory_unqueue(entity string) {
	queue := db_open("db/queue.db")
	rows, err := queue.rows("select id from queue where target='pubsub' and type='broadcast' and from_entity=? and service='directory' and event='publish'", entity)
	if err != nil {
		warn("Directory unable to read the publishes queued for %q: %v", entity, err)
		return
	}
	if len(rows) == 0 {
		return
	}
	public, err := db_open("db/users.db").exists("select 1 from entities where id=? and privacy='public'", entity)
	if err != nil || public {
		return
	}
	for _, row := range rows {
		if err := queue.exec_e("delete from queue where id=?", row["id"]); err != nil {
			warn("Directory unable to remove a publish queued for %q: %v", entity, err)
		}
	}
}

// entry_withdraw removes this host's row for an entity at once and records its
// withdrawal from the network, which the withdrawal sender broadcasts within
// directory_republish_rate (directory_withdrawals_send), so a caller deleting
// many entities never waits on the pace. The record is written with the row's
// removal, and stays until its withdrawal goes out, so one a stop cuts short
// goes out after the next start. The withdrawal takes the time it was
// recorded, or the latest of the row's seen (a row laid past a withdrawal of
// the same second, directory_lay), that of a withdrawal already waiting and
// floor (an echoed row's seen, entry_ghost) where that is later: it deletes the
// copies peers hold of a row this host listed before then, and none listed
// after. A seen a clock since set back left further ahead than any peer takes
// is on none of them, and counts no further than they take.
//
// Every caller withdraws an entity it found gone or private, and the entity
// may have been restored or made public, and its row laid again, since it
// looked: so the entity is read again here, under directory_listing, and one
// that is public is left listed, with nothing recorded.
func entry_withdraw(entity string, floor int64) {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	public, err := db_open("db/users.db").exists("select 1 from entities where id=? and privacy='public'", entity)
	if err != nil {
		warn("Directory unable to read entity %q; its row is left until the next sweep: %v", entity, err)
		return
	}
	if public {
		debug("Directory keeping this host's row for %q: the entity is public", entity)
		return
	}
	db := db_open("db/directory.db")
	tx, err := db.internal.Begin()
	must(err)
	defer tx.Rollback()
	t := now()
	_, err = tx.Exec(`replace into withdrawals (entity, time) values (?, max(?, min(?, max(
		coalesce((select seen from entries where entity=? and peer=?), 0),
		coalesce((select time from withdrawals where entity=?), 0), ?))))`,
		entity, t, t+entry_seen_ahead, entity, net_id, entity, floor)
	must(err)
	_, err = tx.Exec("delete from entries where entity=? and peer=?", entity, net_id)
	must(err)
	must(tx.Commit())
	directory_ghost_remove(entity)
	directory_withdrawals_wake()
}

// directory_withdrawals_waiting wakes the withdrawal sender when a withdrawal
// is recorded. One wake-up stands for any number recorded before the sender
// reads them.
var directory_withdrawals_waiting = make(chan struct{}, 1)

// directory_withdrawals_wake wakes the withdrawal sender.
func directory_withdrawals_wake() {
	select {
	case directory_withdrawals_waiting <- struct{}{}:
	default:
	}
}

// directory_withdrawals_retry is how long the withdrawal sender waits, with
// nothing newly recorded, before it tries again those that did not go out.
const directory_withdrawals_retry = time.Minute

// directory_withdrawals_page is how many recorded withdrawals the sender reads
// at a time.
const directory_withdrawals_page = 100

// directory_withdrawals_manager sends the withdrawals entry_delete_self
// records: at the start those a previous run left, then each as it is
// recorded, and again every directory_withdrawals_retry any that did not go
// out for want of peers.
func directory_withdrawals_manager() {
	for {
		guard("directory withdrawals", nil, directory_withdrawals_send)
		select {
		case <-directory_withdrawals_waiting:
		case <-time.After(directory_withdrawals_retry):
		}
	}
}

// directory_withdrawals_send broadcasts the recorded withdrawals, and then the
// ghosts waiting behind them (directory_ghosts), a round of the recorded ones
// before each, until none is left or one does not go out, which waits for the
// next call with every one after it.
func directory_withdrawals_send() {
	db := db_open("db/directory.db")
	for directory_withdrawals_round(db) && directory_ghost_send(db) {
	}
}

// directory_withdrawals_round broadcasts the recorded withdrawals, oldest
// first, each in its share of directory_republish_rate, and removes each
// record as its withdrawal goes out. Each page is read on from where the last
// one ended, so a round takes each record once, whatever becomes of it; one
// recorded meanwhile behind that place goes in the next round, which its
// recording wakes. It stops at the first that does not go out, which waits
// for the next call with every one after it. Reports whether it took them
// all.
func directory_withdrawals_round(db *DB) bool {
	// No record is older than this: each takes the time it was recorded.
	when, entity := int64(0), ""
	for {
		rows, err := db.rows("select entity, time from withdrawals where (time, entity)>(?, ?) order by time, entity limit ?", when, entity, directory_withdrawals_page)
		if err != nil {
			warn("Directory unable to read the withdrawals waiting: %v", err)
			return false
		}
		if len(rows) == 0 {
			return true
		}
		for _, row := range rows {
			entity, _ = row["entity"].(string)
			when, _ = row["time"].(int64)
			if !directory_withdrawal_send(db, entity, when) {
				return false
			}
		}
	}
}

// directory_ghost_send takes the oldest ghost waiting and broadcasts its
// withdrawal, then waits out its share of directory_republish_rate as
// directory_withdrawal_send does. Reports whether there may be more to send:
// false with none waiting, or with one that could not be sent.
func directory_ghost_send(db *DB) bool {
	directory_republishing.Lock()
	defer directory_republishing.Unlock()
	sent, more := directory_ghost_take(db)
	if sent {
		directory_pause(time.Second / directory_republish_rate)
	}
	return more
}

// directory_ghost_take is directory_ghost_send's step under directory_listing:
// whether a withdrawal went out, and whether there may be more to send. It
// sends none while one of this host's own is recorded, which goes first
// however many ghosts wait, and drops one whose entity is listed again.
func directory_ghost_take(db *DB) (sent bool, more bool) {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	if len(directory_ghosts) == 0 {
		return false, false
	}
	recorded, err := db.exists("select 1 from withdrawals limit 1")
	if err != nil {
		warn("Directory unable to read the withdrawals waiting: %v", err)
		return false, false
	}
	if recorded {
		return false, true
	}
	ghost := directory_ghosts[0]
	public, err := db_open("db/users.db").exists("select 1 from entities where id=? and privacy='public'", ghost.entity)
	if err != nil {
		warn("Directory unable to read entity %q: %v", ghost.entity, err)
		return false, false
	}
	if !public {
		if !directory_withdraw(ghost.entity, ghost.time) {
			return false, false
		}
		directory_withdrawn_record(ghost.entity, ghost.time)
	}
	directory_ghost_remove(ghost.entity)
	return !public, true
}

// directory_withdrawal_send takes one recorded withdrawal and broadcasts it,
// then waits out its share of directory_republish_rate before another
// republish or withdrawal may go. Reports whether the round may go on: false
// when the withdrawal did not go out, or its record could not be read or
// removed, each of which waits for the next round.
//
// The record is read, the withdrawal sent and the record removed in one step
// under directory_listing, which laying the entity's row (directory_create)
// and recording its withdrawal (entry_withdraw) take too. So a record that
// is gone by the time its turn comes, because the entity was listed again
// since the page was read, or its withdrawal recorded again at another time,
// which goes in its turn, is not sent: a withdrawal sent after a relisting in
// the same second would delete the new row from every peer.
func directory_withdrawal_send(db *DB, entity string, when int64) bool {
	directory_republishing.Lock()
	defer directory_republishing.Unlock()
	sent, ok := directory_withdrawal_take(db, entity, when)
	if sent {
		directory_pause(time.Second / directory_republish_rate)
	}
	return ok
}

// directory_withdrawal_take is directory_withdrawal_send's step under
// directory_listing: whether the withdrawal went out, and whether the round
// may go on.
func directory_withdrawal_take(db *DB, entity string, when int64) (sent bool, ok bool) {
	directory_listing.Lock()
	defer directory_listing.Unlock()
	recorded, err := db.exists("select 1 from withdrawals where entity=? and time=?", entity, when)
	if err != nil {
		warn("Directory unable to read the withdrawal recorded for %q: %v", entity, err)
		return false, false
	}
	if !recorded {
		debug("Directory withdrawal for %q not sent: listed again or recorded again since", entity)
		return false, true
	}
	if !directory_withdraw(entity, when) {
		return false, false
	}
	directory_withdrawn_record(entity, when)
	// Removed under the lock the record was read under, so the record is
	// there to remove. One that fails to go is sent again next round, for the
	// entity is still unlisted: a duplicate deletes nothing new.
	if err := db.exec_e("delete from withdrawals where entity=? and time=?", entity, when); err != nil {
		warn("Directory unable to remove the withdrawal sent for %q: %v", entity, err)
		return true, false
	}
	return true, true
}

// directory_withdraw broadcasts this host's withdrawal of its row for an
// entity, made at when, and reports whether it went out. Host-key signed, so
// it needs none of the entity's keys and goes as well after they are deleted.
// A var so tests can stand in for the network.
var directory_withdraw = func(entity string, when int64) bool {
	signable, err := entry_delete_signable(entity, net_id, when)
	if err != nil {
		warn("Directory delete canonical encode failed for %q: %v", entity, err)
		return false
	}
	m := message("", "", "directory", "delete")
	m.set("entity", entity, "peer", net_id, "time", i64toa(when), "attestation", base58_encode(server_sign(signable)))
	return m.publish(false)
}

// Received a directory publish from the network: one host's row for one
// entity, verified entirely from the payload.
func directory_publish_event(e *Event) {
	// from is the entity, already proven by pubsub_receive. It is never read
	// out of content: an identity you read is asserted, one you verify is
	// proven, and that difference is the whole point of the signature.
	en := Entry{
		Entity:    e.from,
		Peer:      e.get("peer", ""),
		Name:      e.get("name", ""),
		Class:     e.get("class", ""),
		Data:      e.get("data", ""),
		Version:   atoi(e.get("version", ""), 0),
		Created:   atoi(e.get("created", ""), 0),
		Seen:      atoi(e.get("seen", ""), 0),
		Message:   e.message,
		Expires:   e.expires,
		Signature: base58_encode(e.signature),
	}
	entry_store(&en, "publish")
}

// Received a directory delete from the network: a host withdrawing its own
// row. Only rows naming the signing peer can be affected, so the worst any
// sender can do is withdraw its own listings.
func directory_delete_event(e *Event) {
	entity := e.get("entity", "")
	peer := e.get("peer", "")
	t := atoi(e.get("time", ""), 0)
	if !valid(entity, "entity") || peer == "" || t <= 0 {
		return
	}
	if peer == net_id {
		return // we are authoritative for our own rows
	}
	signable, err := entry_delete_signable(entity, peer, t)
	if err != nil {
		return
	}
	if !server_verify(peer, signable, base58_decode(e.get("attestation", ""), "")) {
		info("Directory dropping delete with bad attestation: entity=%q peer=%q", entity, peer)
		return
	}
	db := db_open("db/directory.db")
	db.exec("delete from entries where entity=? and peer=? and seen<=?", entity, peer, t)
	debug("Directory removed row entity=%q peer=%q (withdrawal)", entity, peer)
}

// Reply to a directory request if we hold the requested public entity, once
// every few seconds an entity (rate_limit_directory_answer), as often as a
// caller may ask again (rate_limit_entity_lookup), and within the server's
// budget for answers (rate_limit_directory_answers). The reply is a
// broadcast, so one reaches every server that asked before it; one asking
// after it within the window waits for a fresh one. A reply that did not go
// out gives back the turns it took.
func directory_request_event(e *Event) {
	id := e.get("entity", "")
	if !valid(id, "entity") {
		return
	}
	var r Entity
	db := db_open("db/users.db")
	if !db.scan(&r, "select * from entities where id=? and privacy='public'", id) {
		return
	}
	charges := []rate_limit_charge{{rate_limit_directory_answer, id}, {rate_limit_directory_answers, "server"}}
	if rate_limit_take(charges) && !directory_answer(&r) {
		rate_limit_refund(charges)
	}
}

// directory_answer broadcasts this host's row for a local entity in reply to a
// directory request, and reports whether it went out. A var so tests can stand
// in for the network.
var directory_answer = func(e *Entity) bool {
	return directory_publish(e, false)
}

// directory_sync pulls rows from one reachable bootstrap peer (a bootstrap
// peer accumulates the wider fleet). The first success wins.
func directory_sync() {
	for _, p := range peers_bootstrap {
		if p.ID == net_id {
			continue // Don't sync from self
		}
		if directory_sync_from_peer(p.ID) {
			directory_push_to_peer(p.ID)
			break
		}
	}
}

// directory_push_watermark is the highest self-row `seen` already pushed to
// each sync peer. In-memory: a restart repeats one full push, which entry_store
// dedups. Touched only from the directory_manager goroutine.
var directory_push_watermark = map[string]int64{}

// directory_push_rows returns this host's own rows re-attested after the
// watermark, oldest first so the watermark can advance monotonically.
func directory_push_rows(watermark int64) []Entry {
	var rows []Entry
	db := db_open("db/directory.db")
	if err := db.scans(&rows, "select * from entries where peer=? and seen>? order by seen", net_id, watermark); err != nil {
		warn("Database error loading directory rows for push: %v", err)
		return nil
	}
	return rows
}

// directory_push_to_peer delivers this host's own rows to one sync peer over a
// stream. Pubsub republish is the low-latency path but silently truncates
// bursts larger than gossipsub's per-peer outbound queue, so correctness rides
// on this.
func directory_push_to_peer(peer string) {
	rows := directory_push_rows(directory_push_watermark[peer])
	if len(rows) == 0 {
		return
	}
	s, err := stream_open_or_self(context.Background(), peer, "", "", "directory", "push", "", nil, map[string]any{"version": build_version})
	if err != nil || s == nil {
		debug("Directory push stream unable to open to peer %q: %v", peer, err)
		return
	}
	defer s.close()
	for _, en := range rows {
		if err := s.write(en); err != nil {
			debug("Directory push write error to peer %q: %v", peer, err)
			return
		}
	}
	directory_push_watermark[peer] = rows[len(rows)-1].Seen
	debug("Directory pushed %d rows to peer %q", len(rows), peer)
}

// directory_push_rows_maximum bounds one push stream. The stream's own cap is
// cumulative bytes; the cost here is per ROW - four validators, up to three
// SQLite queries and an ed25519 verification each - and far above any
// legitimate push.
const directory_push_rows_maximum = 100000

// directory_push_event receives a peer's directory rows over a stream. Every
// row passes the same verification gate as a live publish, so the sender is
// only a carrier. Anonymous, so bounded on both axes: push rate and rows per
// push.
func directory_push_event(e *Event) {
	if e.peer != "" && !rate_limit_directory_push.allow(e.peer) {
		debug("Directory push refused: peer %q over the push rate limit", e.peer)
		return
	}
	stored := 0
	for read := 0; read < directory_push_rows_maximum; read++ {
		var en Entry
		if err := e.stream.read(&en); err != nil {
			debug("Directory push from peer %q finished: %d rows stored", e.peer, stored)
			return
		}
		// A push carries the pusher's own rows (directory_push_rows), never
		// this host's.
		if en.Peer == net_id {
			continue
		}
		if entry_store(&en, "push") {
			stored++
		}
	}
	// Counted on rows READ, not stored: a row rejected by entry_store still
	// cost the validation that rejected it.
	debug("Directory push from peer %q truncated at %d rows: %d stored", e.peer, directory_push_rows_maximum, stored)
}

// directory_sync_from_peer pulls rows updated since our watermark from one peer
// over /mochi/2/stream. The watermark is max(seen) minus an hour of overlap;
// entry_store makes the overlap idempotent and verifies every row.
func directory_sync_from_peer(peer string) bool {
	start := int64(0)
	db := db_open("db/directory.db")
	if row, err := db.row("select max(seen) as seen from entries"); err == nil && row != nil {
		if v, ok := row["seen"].(int64); ok {
			start = v
		}
	}
	if start > 3600 {
		start -= 3600
	}
	debug("Directory syncing rows since %s from peer %q", time_local(nil, start), peer)

	content := map[string]any{
		"start":   i64toa(start),
		"version": build_version,
	}
	s, err := stream_open_or_self(context.Background(), peer, "", "", "directory", "sync", "", nil, content)
	if err != nil || s == nil {
		debug("Directory stream unable to open to peer %q: %v", peer, err)
		return false
	}
	defer s.close()

	for {
		var en Entry
		if err := s.read(&en); err != nil {
			debug("Directory sync finished")
			return true
		}
		entry_store(&en, "sync")
	}
}

// Serve a directory sync request: stream every row at or after the
// requester's watermark. Rows carry their signatures, so the requester
// verifies each one itself.
func directory_sync_event(e *Event) {
	start := atoi(e.get("start", ""), 0)
	remote := ""
	if e.stream != nil {
		remote = e.stream.remote
	}
	debug("Directory received sync request from peer %q at %q since %s", e.peer, remote, time_local(nil, start))

	// Anonymous by design, and answering costs a full read of every row at or
	// after the watermark. Nothing bounds how often a peer may ask, so one
	// small frame repeated is an amplifier. Keyed on the requesting peer.
	if e.peer != "" && !rate_limit_directory_sync.allow(e.peer) {
		debug("Directory sync refused: peer %q over the request rate limit", e.peer)
		return
	}

	// Paged rather than materialised: with start=0 one scan held the whole
	// directory in memory per request, and peer ids are free, so concurrent
	// requests from minted identities multiplied the resident copies.
	db := db_open("db/directory.db")
	offset := 0
	for {
		var results []Entry
		err := db.scans(&results,
			"select * from entries where seen>=? order by seen limit ? offset ?",
			start, directory_sync_page, offset)
		if err != nil {
			warn("Database error loading directory rows: %v", err)
			return
		}
		for _, en := range results {
			if err := e.stream.write(en); err != nil {
				// The requesting peer closed the stream early: a transient, so debug rather
				// than an admin-emailing warn.
				debug("Directory sync to %q interrupted (peer closed stream): %v", en.Entity, err)
				return
			}
		}
		if len(results) < directory_sync_page {
			return
		}
		offset += len(results)
	}
}

// directory_sync_page is how many rows one sync answer reads at a time. The
// requester verifies every row's signature itself, so a page boundary that
// repeats or skips a row under a concurrent write costs nothing.
const directory_sync_page = 1000

// directory_location_age_maximum is how long a directory row may remain
// un-refreshed before a silenced peer's rows get forgotten. Live peers
// re-attest hourly; only a peer that's been dark for the full window gets
// considered.
const directory_location_age_maximum = 14 * 86400 // 14 days

// directory_cleanup_manager runs hourly and forgets peers unreachable for a
// long time. Separate from directory_manager because this sweep is per-peer:
// one dead peer means all its rows and its queue rows go together.
func directory_cleanup_manager() {
	// Stagger the first sweep so it doesn't pile on startup work.
	time.Sleep(5 * time.Minute)
	directory_cleanup_dead_peers()
	for range time.Tick(time.Hour) {
		directory_cleanup_dead_peers()
	}
}

// directory_cleanup_dead_peers forgets peers that are neither self nor
// bootstrap, whose newest `seen` predates directory_location_age_maximum AND
// that peer_is_silent confirms unreachable. Either alone forgets a
// merely-offline peer.
func directory_cleanup_dead_peers() {
	cutoff := now() - directory_location_age_maximum
	ddb := db_open("db/directory.db")
	rows, err := ddb.rows(
		"select peer, max(seen) as latest from entries where peer != ? group by peer having latest < ?",
		net_id, cutoff,
	)
	if err != nil {
		warn("Directory cleanup: entries query: %v", err)
		return
	}
	for _, row := range rows {
		peer, _ := row["peer"].(string)
		if peer == "" {
			continue
		}
		if peer_is_bootstrap(peer) {
			continue
		}
		if !peer_is_silent(peer) {
			// Stale `seen` but the silent-cache has not confirmed unreachable - a cold
			// cache after a restart looks the same. Retry next sweep.
			continue
		}
		directory_forget_peer(peer)
	}
}

// directory_forget_peer deletes every trace of `peer` from this host's local
// state. Not permanent: a fresh libp2p connect drives republish and sync, which
// re-populate the rows and addresses.
func directory_forget_peer(peer string) {
	if peer == "" || peer == net_id {
		return
	}
	ddb := db_open("db/directory.db")
	qdb := db_open("db/queue.db")
	pdb := db_open("db/peers.db")

	row_n := count_rows(ddb, "select count(*) from entries where peer=?", peer)
	queue_n := count_rows(qdb, "select count(*) from queue where target=?", peer)
	addr_n := count_rows(pdb, "select count(*) from peers where id=?", peer)

	ddb.exec("delete from entries where peer=?", peer)
	qdb.exec_bg("directory forget peer", "delete from queue where target=?", peer)
	pdb.exec("delete from peers where id=?", peer)

	// In-memory caches.
	peer_mark_reachable(peer)
	peer_reconnect_lock.Lock()
	delete(peer_reconnects, peer)
	peer_reconnect_lock.Unlock()
	peers_lock.Lock()
	delete(peers, peer)
	peers_lock.Unlock()

	info("Directory forgot dead peer %q: %d rows, %d queue rows, %d addresses",
		peer, row_n, queue_n, addr_n)
}

// count_rows is a small helper for directory_forget_peer's row-count
// logging. Returns 0 on error rather than panicking — the cleanup
// proceeds either way; the count is just diagnostic.
func count_rows(db *DB, query string, args ...any) int64 {
	row, err := db.row(query, args...)
	if err != nil || row == nil {
		return 0
	}
	for _, v := range row {
		if n, ok := v.(int64); ok {
			return n
		}
	}
	return 0
}

// Manage the directory
func directory_manager() {
	// directory.db is rebuildable network state: an operator may wipe it and
	// let republish and sync fill it again. A wiped file is laid again at
	// startup by db_create (db_rebuilt_dbs).
	time.Sleep(3 * time.Second)

	directory_startup()
	directory_sync()

	// Zero, not now(): a host restarted daily would never reach the 24h mark and
	// never clean at all. The sweep is idempotent and cheap.
	cleanup := int64(0)
	for range time.Tick(5 * time.Minute) {
		directory_sync()
		if now()-cleanup > 24*60*60 {
			cleanup = now()
			debug("Directory deleting stale entries")
			db := db_open("db/directory.db")
			db.exec("delete from entries where seen<?", now()-30*86400)

			directory_withdraw_orphans()

			// Owner-authoritative purge: clones and backups sign valid rows for our
			// entities, so ownership decides. Clears any stored before entry_store began
			// refusing them.
			rows, _ := db.rows("select distinct entity from entries where peer<>?", net_id)
			for _, row := range rows {
				id := row["entity"].(string)
				if local, ok := entity_local(id); ok && local {
					debug("Directory dropping foreign rows for locally-owned %q", id)
					db.exec("delete from entries where entity=? and peer<>?", id, net_id)
				}
			}
		}
	}
}

// directory_startup lays this host's row for every local public entity, then
// announces them in the background once peers are up to flood them to. After
// a schema rebuild or a wiped directory this is what repopulates the network's
// rows for this host. Laying is local and keeps no pace, so the first sync,
// whose push carries this host's rows to its bootstrap peer
// (directory_push_to_peer), finds them all laid, and neither it nor the daily
// cleanup waits on the announcements' pace. Nothing is queued while no peers
// are up: the queue would send every row it held at once when they came,
// past what neighbours meter this host at.
func directory_startup() {
	var locals []Entity
	if err := db_open("db/users.db").scans(&locals, "select * from entities where privacy='public'"); err != nil {
		warn("Directory unable to read the entities to republish: %v", err)
		return
	}
	for i := range locals {
		directory_create(&locals[i])
	}
	go guard("directory startup republish", nil, func() {
		directory_peers_wait()
		// Spread at directory_republish_rate: a tight burst overflows
		// gossipsub's per-peer outbound queue, and neighbours drop what
		// passes their meter. Each is read again as it is laid
		// (directory_create), so one changed meanwhile goes as it is now.
		for i := range locals {
			directory_republish(&locals[i], false)
		}
	})
}

// directory_peers_wait returns once enough peers are up to flood to
// (peers_sufficient). A var so tests can stand in for the mesh.
var directory_peers_wait = func() {
	for !peers_sufficient() {
		time.Sleep(time.Second)
	}
}

// directory_withdraw_orphans withdraws this host's rows for entities it does
// not list: one gone, or one private. An entity's row goes with its deletion
// or its turn to private (entry_delete_self); this withdraws any a stop left
// between that change and the row's removal. A row whose entity cannot be
// read is left for the next sweep.
func directory_withdraw_orphans() {
	users := db_open("db/users.db")
	rows, err := db_open("db/directory.db").rows("select entity from entries where peer=?", net_id)
	if err != nil {
		warn("Directory unable to read this host's rows: %v", err)
		return
	}
	for _, row := range rows {
		id, _ := row["entity"].(string)
		public, err := users.exists("select 1 from entities where id=? and privacy='public'", id)
		if err != nil {
			warn("Directory unable to read entity %q: %v", id, err)
			continue
		}
		if !public {
			debug("Directory withdrawing orphaned local row %q", id)
			entry_delete_self(id)
		}
	}
}

// entry_legacy maps a row to the dictionary shape mochi.directory.get and
// mochi.directory.search have always returned — apps depend on these keys,
// including parsing the "p2p/" location prefix.
func entry_legacy(row map[string]any) map[string]any {
	entity, _ := row["entity"].(string)
	peer, _ := row["peer"].(string)
	fp, _ := row["fingerprint"].(string)
	if fp == "" {
		fp = fingerprint(entity)
	}
	return map[string]any{
		"id":                  entity,
		"name":                row["name"],
		"class":               row["class"],
		"location":            "p2p/" + peer,
		"data":                row["data"],
		"fingerprint":         fp,
		"fingerprint_hyphens": fingerprint_hyphens(fp),
		"created":             row["created"],
		"updated":             row["seen"],
		"version":             row["version"],
	}
}

// mochi.directory.get(id) -> dict or None: Get a directory entry
func api_directory_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok || !valid(id, "entity") {
		return sl_error(fn, "invalid ID %q", id)
	}

	db := db_open("db/directory.db")
	d, err := db.row("select * from entries where entity=? order by version desc, seen desc limit 1", id)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	if d == nil {
		// Nothing here places it: ask the network where it is, charged to the
		// user the call is made for as a call naming it as the peer to reach
		// is (remote_dial), so a call made again once the answer has come
		// finds it. Only for a signed-in user's own request
		// (principal_interactive): apps look up ids a sender, a visitor or
		// stored remote input names, and an event handler, a schedule or an
		// anonymous request asking for them would let a stranger spend a
		// user's share, or the visitors' one, and refuse their own lookups.
		// None of this host's own is asked about: a private one has no row,
		// and no other host answers for it. Nor is one the user's own learned
		// rows place (entity_peers_failover_for), as a private friend is: no
		// host answers for a private entity, and the ask would only tell every
		// server its id.
		if user := principal_interactive(t); user != nil && user.Identity != nil {
			if local, ok := entity_local(id); ok && !local && len(entity_peers_failover_for(user.Identity.ID, id)) == 0 {
				entity_locate(id, entity_caller(user.Identity.ID))
			}
		}
		return sl.None, nil
	}
	return sl_encode(entry_legacy(d)), nil
}

// directory_sort orders search results by name, oldest first on a tie.
//
// The query cannot do this. SQLite collates by byte, so every uppercase ASCII
// name sorts ahead of every lowercase one and accented names land last - and
// the search API takes no limit while its callers keep only the first 20 or 50,
// so that ordering decides which entries a user sees at all, not merely their
// order. text_sortkey is the same fold mochi.text.sortkey gives Starlark, so
// the answer matches what a caller sorting for itself would get.
//
// Oldest first on equal names: an impersonator registering the same name later
// cannot sort above the original.
func directory_sort(ds []map[string]any) {
	key := make(map[string]string, len(ds))
	for _, d := range ds {
		name, _ := d["name"].(string)
		id, _ := d["id"].(string)
		key[id] = text_sortkey(name)
	}
	sort.SliceStable(ds, func(i, j int) bool {
		a, _ := ds[i]["id"].(string)
		b, _ := ds[j]["id"].(string)
		if key[a] != key[b] {
			return key[a] < key[b]
		}
		return created_of(ds[i]) < created_of(ds[j])
	})
}

// created_of reads a directory entry's created stamp, which sl_encode may hand
// back as any of the numeric shapes the database driver produces.
func created_of(d map[string]any) int64 {
	switch v := d["created"].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	}
	return 0
}

// mochi.directory.search(class, search, include_self, fingerprint="") -> list: Search the directory
func api_directory_search(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <class: string>, <search: string>, <include self: boolean>, [fingerprint: string]")
	}

	class, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid class %q", class)
	}

	search, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid search %q", search)
	}

	include_self := bool(args[2].Truth())

	// Optional fingerprint kwarg for indexed lookup
	fp_search := ""
	for _, kv := range kwargs {
		k, _ := sl.AsString(kv[0])
		if k == "fingerprint" {
			fp_search, _ = sl.AsString(kv[1])
		}
	}

	u := principal_caller(t)

	// One result per entity: the row with the newest content, freshest
	// claim breaking ties.
	db := db_open("db/directory.db")
	var rows []map[string]any
	var err error
	if fp_search != "" {
		rows, err = db.rows("select * from (select *, row_number() over (partition by entity order by version desc, seen desc) ranked from entries where class=? and fingerprint=?) where ranked=1 order by created", class, fp_search)
	} else {
		rows, err = db.rows("select * from (select *, row_number() over (partition by entity order by version desc, seen desc) ranked from entries where class=? and name like ? escape '\\') where ranked=1 order by created", class, "%"+like_escape(search)+"%")
	}
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	ds := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		ds = append(ds, entry_legacy(row))
	}
	directory_sort(ds)

	if u == nil || include_self || class != "person" {
		return sl_encode(ds), nil
	}

	dbu := db_open("db/users.db")
	var es []Entity
	err = dbu.scans(&es, "select id from entities where user=?", u.UID)
	if err != nil {
		warn("Database error loading user entities: %v", err)
		return sl_encode(ds), nil
	}
	me := map[string]bool{}
	for _, e := range es {
		me[e.ID] = true
	}

	var o []map[string]any
	for _, d := range ds {
		_, found := me[d["id"].(string)]
		if !found {
			o = append(o, d)
		}
	}
	return sl_encode(&o), nil
}
