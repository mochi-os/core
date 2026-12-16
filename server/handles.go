// Mochi server: Handles
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// A handle is the short name behind a hosted account's address: alice in
// alice@example.com, @alice:example.com and alice.example.com. It is reserved
// once per domain and is valid on every network, each switched on separately
// by creating that network's hosted account on it. The registry lives in
// users.db beside users and entities, since discovery requests arrive with no
// user signed in and app databases are per user.
//
// The rules (the federation plan, "Handles"): the owner limits how many bare
// handles each user may reserve, counted across the domains everyone shares;
// administrators are unlimited and may take the protected role names; a name
// under a handle, written handle_suffix, is free and belongs to whoever holds
// the handle; a forum's community name is a reservation of the same kind under
// the same rules; a released handle is freed for anyone; names that would claim
// a host under the domain on Bluesky are closed to everyone. Each domain is its
// own namespace, run by its owner, and handles on a user's own domain are free
// of the limit.

package main

import (
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// handle is one registry row. Parent is the handle a suffix name sits under,
// empty for a bare name; Kind is "handle" or "community".
type handle struct {
	Domain  string `db:"domain"`
	Name    string `db:"name"`
	User    string `db:"user"`
	Parent  string `db:"parent"`
	Kind    string `db:"kind"`
	Created int64  `db:"created"`
}

// The length a name may have, counting a suffix and its separator: the
// intersection of what the networks accept, with room for a suffix.
const handle_minimum = 3
const handle_maximum = 20

// A bare handle is lowercase letters and digits, starting with a letter; a name
// under a handle adds one suffix after an underscore. Hyphens, which Bluesky
// uses in place of the underscore, are accepted on input and stored as the
// underscore, so the two spellings are one reservation.
var handle_bare_re = regexp.MustCompile(`^[a-z][a-z0-9]*$`)
var handle_suffix_re = regexp.MustCompile(`^[a-z][a-z0-9]*_[a-z0-9]+$`)

// handle_protected are the role names only an administrator may reserve. They
// are not passed on: when their holder is demoted or deleted the name is freed
// for another administrator to reserve afresh.
var handle_protected = map[string]bool{
	"admin": true, "administrator": true, "abuse": true, "support": true, "moderator": true,
	"moderation": true, "security": true, "staff": true, "team": true, "official": true,
	"help": true, "info": true, "contact": true, "press": true, "postmaster": true,
	"webmaster": true, "hostmaster": true, "root": true, "noreply": true,
}

// handle_blocked are closed to everyone, administrators included: a handle is
// a host name under the domain on Bluesky, and these name hosts a domain has or
// may need, or paths and services the server itself answers.
var handle_blocked = map[string]bool{
	"www": true, "mail": true, "smtp": true, "imap": true, "pop": true, "pop3": true,
	"ftp": true, "ns": true, "ns1": true, "ns2": true, "dns": true, "mx": true,
	"autoconfig": true, "autodiscover": true, "localhost": true, "rooms": true,
	"matrix": true, "xmpp": true, "conference": true, "upload": true, "cdn": true,
	"static": true, "assets": true, "media": true, "api": true, "oauth": true,
	"xrpc": true, "pictrs": true, "mochi": true, "notices": true,
}

// handle_normalise lowercases a name and writes a hyphen as the underscore it
// is stored as.
func handle_normalise(name string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(name)), "-", "_")
}

// handle_bluesky writes a name as Bluesky wants it: the suffix separator is a
// hyphen, since an underscore is not valid in a host name.
func handle_bluesky(name string) string {
	return strings.ReplaceAll(name, "_", "-")
}

// handle_parent returns the handle a normalised name sits under, or empty for
// a bare name.
func handle_parent(name string) string {
	if i := strings.IndexByte(name, '_'); i > 0 {
		return name[:i]
	}
	return ""
}

// handle_name_valid reports whether a normalised name has the allowed shape.
func handle_name_valid(name string) bool {
	if len(name) < handle_minimum || len(name) > handle_maximum {
		return false
	}
	return handle_bare_re.MatchString(name) || handle_suffix_re.MatchString(name)
}

// domain_owned reports whether a user runs a domain: the route over the
// domain's whole (route_root) names them as owner.
func domain_owned(user *User, name string) bool {
	if user == nil || name == "" {
		return false
	}
	r := route_root(name)
	return r != nil && r.Owner == user.UID
}

// handle_domains lists the domains a user may reserve a handle on, each a
// registered domain: one nobody runs (no route over its whole, route_root) is
// open to every user where it is served (verified, or registered where the
// owner has switched domains_verification off, as domain_match serves it)
// and was not set up by automatic HTTPS, which offers no handles until an
// administrator routes it to an owner or opens it to everyone; one a user
// runs is open to that user alone, and an administrator may reserve on any. A
// wildcard is a pattern, never listed. No domain is the default: a caller
// names the one it means.
func handle_domains(user *User) []string {
	domains := []string{}
	if user == nil {
		return domains
	}
	seen := map[string]bool{}
	unverified := setting_effective("domains_verification") != "true"
	for _, d := range domain_list() {
		name := strings.ToLower(d.Domain)
		if name == "" || strings.HasPrefix(name, "*.") || seen[name] {
			continue
		}
		open := (d.Verified == 1 || unverified) && d.Automatic == 0 && route_root(name) == nil
		if user.administrator() || open || domain_owned(user, name) {
			seen[name] = true
			domains = append(domains, name)
		}
	}
	return domains
}

// handle_domain_allowed reports whether a user may reserve on a domain.
func handle_domain_allowed(user *User, name string) bool {
	for _, d := range handle_domains(user) {
		if d == name {
			return true
		}
	}
	return false
}

// handle_get returns a registry row by domain and normalised name, or nil.
func handle_get(domain string, name string) *handle {
	db := db_open("db/users.db")
	var h handle
	if !db.scan(&h, "select * from handles where domain=? and name=?", domain, name) {
		return nil
	}
	return &h
}

// handle_lookup resolves a name as it arrives from a network or a URL - any
// case, either separator - to its registry row, or nil.
func handle_lookup(domain string, name string) *handle {
	return handle_get(strings.ToLower(domain), handle_normalise(name))
}

// handles_user lists a user's reservations, parents before their suffix names.
func handles_user(uid string) []handle {
	db := db_open("db/users.db")
	var rows []handle
	db.scans(&rows, "select * from handles where user=? order by domain, parent, name", uid)
	return rows
}

// handles_all lists every reservation on the server, by domain, parents before
// their suffix names.
func handles_all() []handle {
	db := db_open("db/users.db")
	var rows []handle
	db.scans(&rows, "select * from handles order by domain, parent, name")
	return rows
}

// handle_limit is the number of bare names a user may hold in the shared
// namespace, from the owner's setting. Zero means administrators only.
func handle_limit() int {
	limit := 0
	fmt.Sscanf(setting_effective("handles"), "%d", &limit)
	return limit
}

// handle_counted reports how many bare names a user holds that count against
// the limit: handles and community names on domains the user does not run.
func handle_counted(user *User) int {
	count := 0
	for _, h := range handles_user(user.UID) {
		if h.Parent == "" && !domain_owned(user, h.Domain) {
			count++
		}
	}
	return count
}

// handle_available says whether a user may reserve a name on a domain, and if
// not why: invalid, domain, blocked, protected, taken, parent or limit. An
// empty domain is refused as domain: there is no default one. kind is
// "handle" or "community".
func handle_available(user *User, domain string, name string, kind string) (string, string, string) {
	name = handle_normalise(name)
	domain = strings.ToLower(strings.TrimSpace(domain))
	if kind != "handle" && kind != "community" {
		return domain, name, "invalid"
	}
	if !handle_name_valid(name) {
		return domain, name, "invalid"
	}
	// A name under a handle follows the handle (below), wherever the holder
	// came by it: one an administrator gave on a domain the holder may not
	// reserve on takes names under it all the same.
	parent := handle_parent(name)
	if domain == "" || (parent == "" && !handle_domain_allowed(user, domain)) {
		return domain, name, "domain"
	}
	if parent == "" {
		if handle_blocked[name] || engine_path_reserved(name) {
			return domain, name, "blocked"
		}
		// On a user's own domain the protected names are theirs to take.
		if handle_protected[name] && !user.administrator() && !domain_owned(user, domain) {
			return domain, name, "protected"
		}
	}
	if handle_get(domain, name) != nil {
		return domain, name, "taken"
	}
	if parent != "" {
		// A name under a handle belongs to whoever holds the handle; an
		// administrator may add one under any handle, as they may take any name.
		// None is added under a handle being freed (handle_free), which goes
		// as it ends.
		held := handle_get(domain, parent)
		if held == nil || (held.User != user.UID && !user.administrator()) || handle_releasing(domain, parent) {
			return domain, name, "parent"
		}
	}
	// A name being freed is held until its freeing ends.
	if handle_releasing(domain, name) {
		return domain, name, "taken"
	}
	if parent != "" {
		return domain, name, ""
	}
	if !user.administrator() && !domain_owned(user, domain) && handle_counted(user) >= handle_limit() {
		return domain, name, "limit"
	}
	return domain, name, ""
}

// handle_family is one handle's lock (handle_hold), with how many hold it or
// wait for it.
type handle_family struct {
	sync.Mutex
	holders int
}

// handle_families are the locks of the handles held or waited for now, by
// domain and handle (handle_head), under handle_families_lock. Each goes when
// its last holder releases it, so the names asked for, refused ones too, keep
// none for good. handle_freeing are the names being freed (handle_free), by
// domain and the name itself, under the same lock, each with the freeing
// that marked it.
var (
	handle_families      = map[string]*handle_family{}
	handle_freeing       = map[string]*handle_freer{}
	handle_families_lock sync.Mutex
)

// handle_freer is one freeing of a name (handle_free), as the mark it sets
// names it: only the freeing that set a mark removes it.
type handle_freer struct {
	name string
}

// handle_head is the key a name's handle is held by (handle_hold): its domain
// and the handle, for the handle and every name under it.
func handle_head(domain string, name string) string {
	if parent := handle_parent(name); parent != "" {
		name = parent
	}
	return domain + "/" + name
}

// handle_releasing reports whether a name is being freed (handle_free), or
// the handle it sits under is, which frees every name under it: no name is
// reserved or given there, and no hosted account made on one, until the
// freeing ends, so each look it takes finds only the accounts that were there
// before. A name under a handle being freed alone leaves the handle and the
// other names under it as they are: its freeing reads and frees that name
// only. Asked under the handle's lock (handle_hold), under which the mark is
// set.
func handle_releasing(domain string, name string) bool {
	handle_families_lock.Lock()
	defer handle_families_lock.Unlock()
	if handle_freeing[domain+"/"+name] != nil {
		return true
	}
	parent := handle_parent(name)
	return parent != "" && handle_freeing[domain+"/"+parent] != nil
}

// handle_hold takes the lock a name is reserved, given and released under,
// and answers its release: the handle's on a domain, for the handle and every
// name under it, as a name under a handle is judged on the handle
// (handle_available) and goes with it (handle_delete). A reservation under a
// handle and the handle's release go one at a time, so none lands under a
// handle just released, and so do a hosted account's making on a name and the
// name's release, so none is made on a name just released. Each handle has
// its own, so only that handle's operations wait, however long one holds it
// (an account made at the Bluesky directory). Taken after the user's own lock
// where both are held (handle_reserve, handle_give, and account_hosted_lock
// where an account is made), and after an identity's hold (plc_hold) where a
// restore's move reserves or releases a name, or puts the account on it
// (restore_moving, restore_onto); alone by a
// release and a deleted user's purge, which let it go before removing the
// accounts on their names, marking the name as being freed meanwhile
// (handle_free, handle_releasing); and never two at once, so no two
// operations each hold one the other waits for. The making of an account
// waits for its identity's hold under it only for an account it has just
// made, whose identity no one else holds.
func handle_hold(domain string, name string) func() {
	key := handle_head(domain, name)
	handle_families_lock.Lock()
	family := handle_families[key]
	if family == nil {
		family = &handle_family{}
		handle_families[key] = family
	}
	family.holders++
	handle_families_lock.Unlock()
	family.Lock()
	return func() {
		family.Unlock()
		handle_families_lock.Lock()
		defer handle_families_lock.Unlock()
		family.holders--
		if family.holders == 0 {
			delete(handle_families, key)
		}
	}
}

// handle_checked runs between a reservation's or a gift's checks and its
// insert, holding its locks; tests hold one there.
var handle_checked = func() {}

// handle_reserve reserves a name for a user, under the rules above. The
// user's reservations are made one at a time, so the limit is judged on every
// name they hold: several requests at once each passed the count before any
// inserted. A name someone else reserves between the check and the insert is
// answered as taken, and one under a handle waits for the handle's release
// (handle_hold), then is answered as parent, as is one under a handle being
// freed (handle_releasing).
func handle_reserve(user *User, domain string, name string, kind string) (*handle, error) {
	held := lock("handles " + user.UID)
	held.Lock()
	defer held.Unlock()
	release := handle_hold(strings.ToLower(strings.TrimSpace(domain)), handle_normalise(name))
	defer release()
	domain, name, reason := handle_available(user, domain, name, kind)
	if reason != "" {
		return nil, fmt.Errorf("%s", reason)
	}
	handle_checked()
	h := &handle{Domain: domain, Name: name, User: user.UID, Parent: handle_parent(name), Kind: kind, Created: time.Now().Unix()}
	db := db_open("db/users.db")
	result, err := db.internal.Exec("insert into handles (domain, name, user, parent, kind, created) values (?, ?, ?, ?, ?, ?) on conflict (domain, name) do nothing", h.Domain, h.Name, h.User, h.Parent, h.Kind, h.Created)
	if err != nil {
		return nil, err
	}
	if inserted, _ := result.RowsAffected(); inserted == 0 {
		return nil, fmt.Errorf("taken")
	}
	return h, nil
}

// handle_release frees a name: its hosted accounts and the names under it are
// deleted and the name may be reserved by anyone. The holder may release their
// own; an administrator may release any. A name is released on the domain
// named, there being no default one.
func handle_release(user *User, domain string, name string) error {
	h, err := handle_release_check(user, domain, name)
	if err != nil {
		return err
	}
	return handle_delete(h)
}

// handle_release_check is the row user may release, or why they may not:
// "domain" for none named, "unknown" for a name not reserved there, "not
// holder" for one another user holds and user is no administrator.
func handle_release_check(user *User, domain string, name string) (*handle, error) {
	domain = strings.ToLower(strings.TrimSpace(domain))
	if domain == "" {
		return nil, fmt.Errorf("domain")
	}
	h := handle_get(domain, handle_normalise(name))
	if h == nil {
		return nil, fmt.Errorf("unknown")
	}
	if h.User != user.UID && !user.administrator() {
		return nil, fmt.Errorf("not holder")
	}
	return h, nil
}

// handle_release_refusal is the refusal mochi.handle.release answers for a
// reason handle_release_check gives, nil for any other error or none.
func handle_release_refusal(domain string, name string, err error) *Refusal {
	if err == nil {
		return nil
	}
	switch err.Error() {
	case "domain":
		return refuse(http.StatusBadRequest, "errors.invalid_request", nil)
	case "unknown":
		return refuse(http.StatusNotFound, "errors.not_found", nil)
	case "not holder":
		return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": handle_normalise(name), "domain": strings.ToLower(strings.TrimSpace(domain))})
	}
	return nil
}

// handle_occupied reports whether a name or a name under it carries a hosted
// account, which releasing the name removes (handle_free): true where that
// cannot be read.
func handle_occupied(domain string, name string) bool {
	name = handle_normalise(name)
	var rows []handle
	if err := db_open("db/users.db").scans(&rows, "select * from handles where domain=? and (name=? or parent=?)", strings.ToLower(strings.TrimSpace(domain)), name, name); err != nil {
		return true
	}
	return len(handle_occupants(rows)) > 0
}

// handle_delete removes a row, the rows under it, and the hosted accounts on
// each, for whichever user holds them, one suspended too, whose accounts
// would otherwise stay on a name someone else may take next. An account that
// could not be removed keeps every name, to be released again, and says why
// in its user's language (account_unremoved). The rows go as handle_free
// frees them. The row is the one asked for, read again at each look by its
// holder and when it was reserved: one released since it was read, by
// another release, a purge or a demotion, is left alone with the names under
// it and the accounts on them, as whoever reserves the name next holds them.
func handle_delete(h *handle) error {
	return handle_free(h.Domain, h.Name, func(db *DB) ([]handle, bool, error) {
		var rows []handle
		if err := db.scans(&rows, "select * from handles where domain=? and name=? and user=? and created=?", h.Domain, h.Name, h.User, h.Created); err != nil {
			return nil, false, err
		}
		if len(rows) == 0 {
			return nil, true, nil
		}
		if h.Parent == "" {
			var under []handle
			if err := db.scans(&under, "select * from handles where domain=? and parent=?", h.Domain, h.Name); err != nil {
				return nil, false, err
			}
			rows = append(rows, under...)
		}
		return rows, false, nil
	}, func(db *DB) error {
		if h.Parent == "" {
			if err := db.exec_e("delete from handles where domain=? and parent=?", h.Domain, h.Name); err != nil {
				return err
			}
		}
		return db.exec_e("delete from handles where domain=? and name=? and user=? and created=?", h.Domain, h.Name, h.User, h.Created)
	})
}

// handle_vacating runs as handle_free lets a handle's lock go to remove the
// accounts on its names; tests hold one there.
var handle_vacating = func() {}

// handle_free frees a handle's names, for a release or a purge, once no
// hosted account is on any of them. Under the handle's lock (handle_hold),
// read lists the names whose accounts are to go, or answers that there is
// nothing to free; where no hosted account of their holders is on any of
// them, free deletes the names in the same hold, so no name is reserved under
// the handle, and no account made on one, between that look and their going.
// Otherwise the accounts are removed with the lock let go, and the names
// looked at again: removing a Bluesky account waits for its identity's hold
// (plc_hold), which a restore's move holds while it reserves or releases a
// name under the handle (restore_moving), so the handle's lock is never held
// while that hold is waited for. Before it is let go the name is marked as
// being freed, until this ends (handle_releasing): no account is made on it,
// nor, for a handle, a name reserved or given under it or an account made on
// one, meanwhile, so each look finds only accounts that were there at the
// first, and the freeing ends however fast its holders make them. Another
// release or purge of the name, finding it marked, goes on beside this one
// and never waits for it, as removing an account may call an app that
// releases a name in turn, on this goroutine (account_removed): it marks the
// name only once no mark stands, and leaves this one's mark for this one to
// remove. An account that could not be removed, or that is found on its name
// again once removed, keeps every name, to be freed again, and says why in
// its user's language (account_unremoved). So does one another removal is
// removing now - a release or purge beside this one, or mochi.account.remove
// - which removes each account once (account_hosted_end): this freeing
// neither waits for that removal nor removes the account again, and, the
// name still carrying it, frees nothing; it ends refused as being removed
// (errors.account_removing), to be asked again once that removal has ended.
func handle_free(domain string, name string, read func(db *DB) ([]handle, bool, error), free func(db *DB) error) error {
	freer := &handle_freer{name: domain + "/" + name}
	marked := false
	unmark := func() {
		if !marked {
			return
		}
		handle_families_lock.Lock()
		if handle_freeing[freer.name] == freer {
			delete(handle_freeing, freer.name)
		}
		handle_families_lock.Unlock()
		marked = false
	}
	defer unmark()
	removed := map[string]bool{}
	for {
		release := handle_hold(domain, name)
		db := db_open("db/users.db")
		rows, gone, err := read(db)
		if err != nil || gone {
			unmark()
			release()
			return err
		}
		occupants := handle_occupants(rows)
		if len(occupants) == 0 {
			err := free(db)
			unmark()
			release()
			return err
		}
		if !marked {
			handle_families_lock.Lock()
			if handle_freeing[freer.name] == nil {
				handle_freeing[freer.name] = freer
				marked = true
			}
			handle_families_lock.Unlock()
		}
		release()
		for _, o := range occupants {
			if removed[o.id] {
				return account_unremoved(o.user, o.domain+"/"+o.name, fmt.Errorf("account %s still on its name once removed", o.id))
			}
		}
		handle_vacating()
		emptied := map[string]bool{}
		for _, o := range occupants {
			removed[o.id] = true
			key := o.user.UID + "/" + o.domain + "/" + o.name
			if emptied[key] {
				continue
			}
			emptied[key] = true
			if err := accounts_hosted_remove(o.user, o.domain, o.name); err != nil {
				return account_unremoved(o.user, o.domain+"/"+o.name, err)
			}
		}
	}
}

// handle_occupant is a hosted account on a reserved name, with the user whose
// it is.
type handle_occupant struct {
	user   *User
	domain string
	name   string
	id     string
}

// handle_occupants are the hosted accounts on the names rows lists, of
// whichever user holds each, one suspended too.
func handle_occupants(rows []handle) []handle_occupant {
	var occupants []handle_occupant
	for _, r := range rows {
		holder := user_held(r.User)
		if holder == nil {
			continue
		}
		for _, account := range accounts_hosted(holder, "") {
			data := account_data(account)
			if data["domain"] == r.Domain && data["handle"] == r.Name {
				occupants = append(occupants, handle_occupant{user: holder, domain: r.Domain, name: r.Name, id: row_string(account, "id")})
			}
		}
	}
	return occupants
}

// handles_purge frees every name a deleted user held, and the names others
// hold under their handles with the accounts on those, as a release does
// (handle_delete): an administrator may add a name under anyone's handle, and
// one left would sit under no handle, kept under whoever takes the handle
// next. The user's own accounts went with their database
// (user_accounts_gone), and a restore that did not finish has none here to
// end, so for their own names only the registry is touched. An account that
// could not be removed ends the purge with why, keeping its name and the
// handle it is under, for the deletion to be tried again.
func handles_purge(uid string) error {
	db := db_open("db/users.db")
	// db_create builds the table at startup; only a users database that never
	// went through it - a test's, built by hand - lacks it.
	if present, _ := db.exists("select 1 from sqlite_master where type='table' and name='handles'"); !present {
		return nil
	}
	for _, h := range handles_user(uid) {
		if err := handle_purge(h); err != nil {
			return err
		}
	}
	return nil
}

// handle_purge frees one name of a deleted user's, as handle_free frees it,
// so no name is reserved or given under a handle as it goes: a handle with
// the names others hold under it and their accounts on them. The name is
// read again under the lock, at each look, and left alone unless it is still
// the user's: one released and taken by someone else since it was listed is
// theirs, with the names under it.
func handle_purge(h handle) error {
	return handle_free(h.Domain, h.Name, func(db *DB) ([]handle, bool, error) {
		var current []handle
		if err := db.scans(&current, "select * from handles where domain=? and name=? and user=?", h.Domain, h.Name, h.User); err != nil {
			return nil, false, err
		}
		if len(current) == 0 {
			return nil, true, nil
		}
		h = current[0]
		if h.Parent != "" {
			return nil, false, nil
		}
		var rows []handle
		err := db.scans(&rows, "select * from handles where domain=? and parent=? and user!=?", h.Domain, h.Name, h.User)
		return rows, false, err
	}, func(db *DB) error {
		if h.Parent == "" {
			if err := db.exec_e("delete from handles where domain=? and parent=?", h.Domain, h.Name); err != nil {
				return err
			}
		}
		return db.exec_e("delete from handles where domain=? and name=? and user=?", h.Domain, h.Name, h.User)
	})
}

// handles_demoted frees the protected role names an administrator held when
// they are demoted, with the accounts on them; their ordinary names stay.
func handles_demoted(uid string) {
	for _, h := range handles_user(uid) {
		if h.Parent == "" && handle_protected[h.Name] {
			if err := handle_delete(&h); err != nil {
				warn("Handle %s@%s of a demoted administrator not freed: %v", h.Name, h.Domain, err)
			}
		}
	}
}

// handle_host_answers reports whether a host name under a domain is a reserved
// handle whose holder has a Bluesky account on it: the one case in which a
// certificate for a name under a wildcard domain is requested on demand.
func handle_host_answers(host string) bool {
	_, row := atproto_host_holder(host)
	return row != nil
}

// === Starlark API ===

var api_handle = sls.FromStringDict(sl.String("mochi.handle"), sl.StringDict{
	"available": sl.NewBuiltin("mochi.handle.available", api_handle_available),
	"count":     sl.NewBuiltin("mochi.handle.count", api_handle_count),
	"domains":   sl.NewBuiltin("mochi.handle.domains", api_handle_domains),
	"give":      sl.NewBuiltin("mochi.handle.give", api_handle_give),
	"list":      sl.NewBuiltin("mochi.handle.list", api_handle_list),
	"registry":  sl.NewBuiltin("mochi.handle.registry", api_handle_registry),
	"release":   sl.NewBuiltin("mochi.handle.release", api_handle_release),
	"reserve":   sl.NewBuiltin("mochi.handle.reserve", api_handle_reserve),
})

// handle_arguments reads the name, domain and kind a handle call names.
func handle_arguments(fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (string, string, string, error) {
	if len(args) != 1 {
		return "", "", "", fmt.Errorf("syntax: <name: string>, [domain=...], [kind=...]")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return "", "", "", fmt.Errorf("invalid name")
	}
	domain, kind := "", "handle"
	for _, kv := range kwargs {
		value, _ := sl.AsString(kv[1])
		switch string(kv[0].(sl.String)) {
		case "domain":
			domain = value
		case "kind":
			kind = value
		default:
			return "", "", "", fmt.Errorf("unknown argument %q", kv[0])
		}
	}
	return name, domain, kind, nil
}

// handle_present is a registry row as the API returns it, with the addresses
// the name would have on each network.
func handle_present(h handle) map[string]any {
	addresses := map[string]any{}
	for _, n := range network_names {
		addresses[n] = network_address(n, h.Name, h.Domain)
	}
	return map[string]any{
		"domain":    h.Domain,
		"name":      h.Name,
		"parent":    h.Parent,
		"kind":      h.Kind,
		"created":   h.Created,
		"addresses": addresses,
	}
}

// mochi.handle.available(name, domain="", kind="handle") -> dict: Whether the
// caller may reserve a name on a domain, with the reason when not: invalid,
// domain, blocked, protected, taken, parent or limit. There is no default
// domain: an empty one answers the reason domain.
func api_handle_available(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	name, domain, kind, err := handle_arguments(fn, args, kwargs)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	domain, name, reason := handle_available(user, domain, name, kind)
	return sl_encode(map[string]any{
		"available": reason == "",
		"reason":    reason,
		"domain":    domain,
		"name":      name,
	}), nil
}

// mochi.handle.domains() -> list: The domains the caller may reserve on, by
// name: each registered domain nobody runs, those the caller runs, and for an
// administrator every one; none is the server's own or a default.
func api_handle_domains(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	return sl_encode(handle_domains(user)), nil
}

// mochi.handle.list() -> list: The caller's reservations, with the limit and
// how much of it is used.
func api_handle_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	handles := []map[string]any{}
	for _, h := range handles_user(user.UID) {
		handles = append(handles, handle_present(h))
	}
	return sl_encode(map[string]any{
		"handles":   handles,
		"limit":     handle_limit(),
		"counted":   handle_counted(user),
		"unlimited": user.administrator(),
	}), nil
}

// handle_holder is a reservation's holder as the registry shows them.
type handle_holder struct {
	user     *User
	username string
	name     string
}

// handle_holders answers a lookup of reservations' holders that reads each
// user once.
func handle_holders() func(string) *handle_holder {
	seen := map[string]*handle_holder{}
	return func(uid string) *handle_holder {
		if h, ok := seen[uid]; ok {
			return h
		}
		h := &handle_holder{}
		if u := user_by_uid(uid); u != nil {
			h.user, h.username = u, u.Username
			if identity := u.identity(); identity != nil {
				h.name = identity.Name
			}
		}
		seen[uid] = h
		return h
	}
}

// handles_registry answers the reservations a search matches, in the order
// of the owner's table: by domain, each name under a handle straight after
// its handle, then by name. Names and domains are lowercase ASCII, so byte
// order is alphabetical. A search matches a part of the name, or of the
// holder's username or name, ignoring case; an empty one matches every
// reservation.
func handles_registry(search string, holder func(string) *handle_holder) []handle {
	search = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(search), "@"))
	var matched []handle
	for _, h := range handles_all() {
		if search != "" && !strings.Contains(h.Name, search) {
			o := holder(h.User)
			if !strings.Contains(strings.ToLower(o.username), search) && !strings.Contains(strings.ToLower(o.name), search) {
				continue
			}
		}
		matched = append(matched, h)
	}
	group := func(h handle) string {
		if h.Parent != "" {
			return h.Parent
		}
		return h.Name
	}
	sort.SliceStable(matched, func(i, j int) bool {
		a, b := matched[i], matched[j]
		if a.Domain != b.Domain {
			return a.Domain < b.Domain
		}
		if group(a) != group(b) {
			return group(a) < group(b)
		}
		// A name under a handle is the handle and a suffix, so it sorts
		// after it.
		return a.Name < b.Name
	})
	return matched
}

// handle_registrar is the caller of a registry function, who must be an
// administrator with server/read.
func handle_registrar(t *sl.Thread, fn *sl.Builtin) (*User, error) {
	if err := require_permission(t, fn, "server/read"); err != nil {
		return nil, err
	}
	user := principal_caller(t)
	if user == nil {
		return nil, fmt.Errorf("no user")
	}
	if !user.administrator() {
		return nil, fmt.Errorf("not administrator")
	}
	return user, nil
}

// handle_recipient is the user an administrator names to give a handle to,
// by username or uid, a suspended one too so that the refusal can say so, or
// nil for no such user.
func handle_recipient(value string) *User {
	value = strings.TrimSpace(value)
	if address := email_address(value); address != "" {
		u := user_by_username(address)
		if u == nil {
			return nil
		}
		value = u.UID
	}
	return user_held(value)
}

// handle_give reserves a name on a domain for a user an administrator names,
// as if the user held it: they create their accounts on it and may release
// it. The domain is one the administrator may reserve on, which is every
// registered domain; the name's rules are judged for the user - a protected
// name only for an administrator or on a domain they run, a name under a
// handle only under one they hold - but neither their limit nor the domains
// they may reserve on applies, as an administrator may reserve anywhere. The
// reason when refused is unknown, suspended, inactive (closing their account
// or mid-restore), invalid, domain, blocked, protected, taken or parent.
func handle_give(administrator *User, user *User, domain string, name string) (*handle, string, error) {
	if administrator == nil || !administrator.administrator() {
		return nil, "", fmt.Errorf("not administrator")
	}
	domain = strings.ToLower(strings.TrimSpace(domain))
	name = handle_normalise(name)
	// A gift names its domain: none is refused, never taken as the server's.
	switch {
	case user == nil:
		return nil, "unknown", nil
	case user.Suspended:
		return nil, "suspended", nil
	case user.Status != "active":
		return nil, "inactive", nil
	case domain == "":
		return nil, "domain", nil
	}
	// One at a time with the user's own reservations, as handle_reserve makes
	// them, and with the release of the handle the name is or sits under.
	held := lock("handles " + user.UID)
	held.Lock()
	defer held.Unlock()
	release := handle_hold(domain, name)
	defer release()
	// The user as they stand now: one deleted, suspended or closing their
	// account since they were read is refused.
	switch user = user_held(user.UID); {
	case user == nil:
		return nil, "unknown", nil
	case user.Suspended:
		return nil, "suspended", nil
	case user.Status != "active":
		return nil, "inactive", nil
	}
	// The administrator's judgment: the name's shape, the domain, the names
	// closed to everyone, and whether it or the handle it sits under is held.
	if _, _, reason := handle_available(administrator, domain, name, "handle"); reason != "" {
		return nil, reason, nil
	}
	// The user's: the rules that depend on who holds the name.
	if parent := handle_parent(name); parent == "" {
		if handle_protected[name] && !user.administrator() && !domain_owned(user, domain) {
			return nil, "protected", nil
		}
	} else if above := handle_get(domain, parent); above == nil || (above.User != user.UID && !user.administrator()) {
		return nil, "parent", nil
	}
	handle_checked()
	h := &handle{Domain: domain, Name: name, User: user.UID, Parent: handle_parent(name), Kind: "handle", Created: time.Now().Unix()}
	result, err := db_open("db/users.db").internal.Exec("insert into handles (domain, name, user, parent, kind, created) values (?, ?, ?, ?, ?, ?) on conflict (domain, name) do nothing", h.Domain, h.Name, h.User, h.Parent, h.Kind, h.Created)
	if err != nil {
		return nil, "", err
	}
	if inserted, _ := result.RowsAffected(); inserted == 0 {
		return nil, "taken", nil
	}
	return h, "", nil
}

// mochi.handle.give(name, domain, user) -> dict: Reserve a name on one of the
// server's domains for another user, named by username or uid, as if they
// held it: they create their accounts on it and may release it. The name's
// rules are judged for that user - a protected name only for an
// administrator or on a domain they run, a name under a handle only under
// one they hold - but neither their limit nor the domains they may reserve
// on applies. Answers given, the reason when not (unknown, suspended,
// inactive, invalid, domain, blocked, protected, taken or parent), the domain
// and the name; given, the handle as mochi.handle.reserve answers it, with
// the holder's user and username. Administrators only
func api_handle_give(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var name, domain, recipient string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "name", &name, "domain", &domain, "user", &recipient); err != nil {
		return nil, err
	}
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	administrator, err := handle_registrar(t, fn)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if !networks_development {
		return sl_error(fn, "networks are not available on this server")
	}
	user := handle_recipient(recipient)
	h, reason, err := handle_give(administrator, user, domain, name)
	if err != nil {
		return sl_error(fn, "cannot give handle: %v", err)
	}
	if reason != "" {
		return sl_encode(map[string]any{
			"given":  false,
			"reason": reason,
			"domain": strings.ToLower(strings.TrimSpace(domain)),
			"name":   handle_normalise(name),
		}), nil
	}
	audit_handle_given(administrator.Username, user.Username, h.Domain, h.Name)
	answer := handle_present(*h)
	answer["given"], answer["reason"], answer["user"], answer["username"] = true, "", user.UID, user.Username
	return sl_encode(answer), nil
}

// mochi.handle.registry(search="", limit=0, offset=0) -> list: The
// reservations on the server a search matches, with each holder's username
// and name and the hosted accounts on it, for the owner's table of handles:
// by domain, a name under a handle after its handle, then by name. The search
// matches a part of the name or of the holder's username or name; limit and
// offset give a page, and a limit of 0 every match. Administrators only
func api_handle_registry(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var search string
	var limit, offset int
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "search?", &search, "limit?", &limit, "offset?", &offset); err != nil {
		return nil, err
	}
	if _, err := handle_registrar(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	if limit < 0 || offset < 0 {
		return sl_error(fn, "limit and offset must not be negative")
	}
	holder := handle_holders()
	matched := handles_registry(search, holder)
	if offset > len(matched) {
		offset = len(matched)
	}
	matched = matched[offset:]
	if limit > 0 && limit < len(matched) {
		matched = matched[:limit]
	}
	rows := []map[string]any{}
	for _, h := range matched {
		row := handle_present(h)
		row["user"], row["username"], row["holder"] = h.User, "", ""
		accounts := []map[string]any{}
		if o := holder(h.User); o.user != nil {
			row["username"], row["holder"] = o.username, o.name
			// The hosted accounts on the handle, with a Bluesky account's
			// identifier and whether the owner has taken it down.
			for _, account := range accounts_hosted(o.user, "") {
				data, _ := account["data"].(map[string]any)
				if data["domain"] != h.Domain || data["handle"] != h.Name {
					continue
				}
				entry := map[string]any{"id": account["id"], "network": account["type"], "identifier": hosted_identifier(o.user, account)}
				if did, _ := data["did"].(string); did != "" {
					entry["did"] = did
					entry["status"] = data["status"]
				}
				accounts = append(accounts, entry)
			}
		}
		row["accounts"] = accounts
		rows = append(rows, row)
	}
	return sl_encode(rows), nil
}

// mochi.handle.count(search="") -> int: How many reservations on the server a
// search matches, as mochi.handle.registry matches them, for paging the
// owner's table. Administrators only
func api_handle_count(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var search string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "search?", &search); err != nil {
		return nil, err
	}
	if _, err := handle_registrar(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.MakeInt(len(handles_registry(search, handle_holders()))), nil
}

// mochi.handle.reserve(name, domain="", kind="handle") -> dict: Reserve a name
// for the caller. Refused with the reason handle.available would give.
func api_handle_reserve(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !networks_development {
		return sl_error(fn, "networks are not available on this server")
	}
	name, domain, kind, err := handle_arguments(fn, args, kwargs)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	h, err := handle_reserve(user, domain, name, kind)
	if err != nil {
		return sl_error(fn, "handle not available: %v", err)
	}
	audit_handle(user.Username, "reserve", h.Domain, h.Name)
	return sl_encode(handle_present(*h)), nil
}

// mochi.handle.release(name, domain="") -> bool: Release a name the caller
// holds on a domain (an administrator may release any), deleting the hosted
// accounts on it and the names under it, which needs a step-up passed in the
// same request where any is on it (mochi.user.session.reauthenticate). There
// is no default domain: an empty one is refused.
func api_handle_release(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	name, domain, _, err := handle_arguments(fn, args, kwargs)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	// A name that cannot be released is refused as the caller's mistake
	// before the step-up is asked for, so the app is told what is wrong
	// with the request and not that it needs a proof it has spent.
	if _, err := handle_release_check(user, domain, name); err != nil {
		if refusal := handle_release_refusal(domain, name, err); refusal != nil {
			return sl_error(fn, "%v", refusal)
		}
		return sl_error(fn, "cannot release handle: %v", err)
	}
	// The hosted accounts on it go with it, so it needs the step-up removing
	// one does (api_account_remove).
	if !reauthenticated(t) && handle_occupied(domain, name) {
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.reauthentication_required", nil))
	}
	if err := handle_release(user, domain, name); err != nil {
		// Released or given away since the check above.
		if refusal := handle_release_refusal(domain, name, err); refusal != nil {
			return sl_error(fn, "%v", refusal)
		}
		return sl_error(fn, "cannot release handle: %v", err)
	}
	audit_handle(user.Username, "release", domain, handle_normalise(name))
	return sl.True, nil
}
