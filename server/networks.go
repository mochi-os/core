// Mochi server: Other networks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The networks Mochi can host accounts on - the fediverse (ActivityPub, which
// Mastodon and Lemmy speak), Bluesky, XMPP and Matrix - each behind a system
// setting the owner may switch off. A protocol's engine, the Networks page and
// the apps all ask here whether a network is on; with its setting off, nothing
// of that network is offered or answered.

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"mellium.im/xmpp/jid"
)

// network_names are the networks, in the order the settings and the Networks
// page list them: alphabetical by the names people see (ActivityPub, Bluesky,
// Matrix, XMPP). Each is also the name of its system setting.
var network_names = []string{"fediverse", "bluesky", "matrix", "xmpp"}

// network_known reports whether a name is one of the networks.
func network_known(name string) bool {
	for _, n := range network_names {
		if n == name {
			return true
		}
	}
	return false
}

// network_enabled reports whether a network is on: the owner has not switched
// its setting off.
func network_enabled(name string) bool {
	return network_known(name) && setting_effective(name) == "true"
}

// networks_enabled lists the networks that are on, in their standard order.
func networks_enabled() []string {
	var on []string
	for _, n := range network_names {
		if network_enabled(n) {
			on = append(on, n)
		}
	}
	return on
}

// server_public_url is the address people and other servers reach this server
// at, for a link made on a domain: the public URL the owner set where it
// names that domain (server_public_setting), else https on the domain; with
// no domain at hand the public URL the owner set, else empty. No domain is the
// server's own, so a caller passes the one at hand - the host a request came
// by, an account's - or none.
func server_public_url(domain string) string {
	if base := server_public_setting(domain); base != "" {
		return base
	}
	if domain = strings.ToLower(strings.TrimSpace(domain)); domain != "" {
		return "https://" + domain
	}
	return ""
}

// server_public_setting is the public URL the owner set (oauth_public_url),
// without a trailing slash, for a domain it names as its host, or for none
// where no domain is at hand; empty for any other domain. The URL is the one
// host's own address - its scheme, a port or a path a proxy gives it - and
// answering it for every domain linked each of them to that host, which shows
// which domains share a server.
func server_public_setting(domain string) string {
	base := strings.TrimRight(setting_effective("oauth_public_url"), "/")
	if base == "" {
		return ""
	}
	if domain = strings.TrimSpace(domain); domain == "" {
		return base
	}
	address, err := url.Parse(base)
	if err != nil || address.Hostname() == "" || domain_normalise(address.Hostname()) != domain_normalise(domain) {
		return ""
	}
	return base
}

// domain_addresses are the addresses other servers reach a domain at, from
// what this machine's own lookup of it found. A loopback address there comes
// from the hosts file naming the machine itself - Debian and Ubuntu map the
// machine's name to 127.0.1.1 - and stands for the addresses on the machine's
// interfaces. A development instance that reaches private addresses
// ([development] private) talks to servers on the same machine, which reach
// it at the loopback address too.
func domain_addresses(found []string) []string {
	var out []string
	local := false
	for _, address := range found {
		if ip := net.ParseIP(address); ip != nil && ip.IsLoopback() {
			local = true
			if url_allow_private {
				out = append(out, address)
			}
			continue
		}
		out = append(out, address)
	}
	if local {
		out = append(out, domain_interfaces()...)
	}
	return out
}

// domain_interfaces lists the addresses on this machine's interfaces, other
// than loopback and link-local ones. A variable so tests can give their own.
var domain_interfaces = func() []string {
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	var out []string
	for _, a := range addresses {
		network, ok := a.(*net.IPNet)
		if !ok || network.IP.IsLoopback() || network.IP.IsLinkLocalUnicast() {
			continue
		}
		out = append(out, network.IP.String())
	}
	return out
}

// mochi.server.url() -> string: The server's public address, what a link back to a page here is built from: https on the domain the calling request came by where the server serves it, or in a function core calls for an account, a topic or a page on a domain it serves, on that domain, the public URL the owner set standing for the one domain it names; with no domain, the public URL the owner set, else empty
func api_server_url(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.String(server_public_url(thread_served_host(t))), nil
}

// thread_request is the web request a thread's action answers, or nil for one
// that answers none: an event, a schedule, a service call from elsewhere.
func thread_request(t *sl.Thread) *gin.Context {
	if t == nil {
		return nil
	}
	if action, ok := t.Local("action").(*Action); ok && action != nil {
		return action.web
	}
	return nil
}

// thread_served_host is the domain a thread's request came by where the
// server serves it (web_served_host), else, for a call core makes of an app
// for something on a domain - an account, a topic, a page - the domain the
// call carries (app_call_on) where the server serves it, else "".
func thread_served_host(t *sl.Thread) string {
	if host := web_served_host(thread_request(t)); host != "" {
		return host
	}
	if t == nil {
		return ""
	}
	if domain, ok := t.Local("domain").(string); ok {
		if domain = domain_normalise(domain); domain != "" && domain_served(domain) {
			return domain
		}
	}
	return ""
}

// network_address is the address a hosted account has on its network: the
// handle (with a suffix name's separator written as the network wants it) on
// the domain. The fediverse and XMPP write user@domain, Matrix @user:domain,
// and Bluesky makes the handle a host name under the domain.
func network_address(network string, name string, domain string) string {
	switch network {
	case "fediverse":
		// The form every fediverse server writes an address in, and the one
		// its people paste into a search box; WebFinger's acct: drops the
		// leading @ and the engine builds that from the handle itself.
		return "@" + name + "@" + domain
	case "xmpp":
		return name + "@" + domain
	case "matrix":
		return "@" + name + ":" + domain
	case "bluesky":
		return handle_bluesky(name) + "." + domain
	}
	return ""
}

// hosted_address is a hosted account's own address as the handle it is on
// makes it (network_address): what its network acts as, and what is ended
// under it as it goes. The handle is the one its data names, and only while
// the registry has it as the user's own handle: a restored bundle writes the
// data and the identifier column, and either may name another's address.
// Empty for a row on no handle its user holds.
func hosted_address(user *User, row map[string]any) string {
	address, _ := hosted_address_read(user, row)
	return address
}

// hosted_address_read is hosted_address answering a failed read of the
// registry as its error, for a caller that must not take the read for a
// handle gone: an ending that would otherwise end less than it was asked to.
func hosted_address_read(user *User, row map[string]any) (string, error) {
	if user == nil {
		return "", nil
	}
	data := account_data(row)
	name, _ := data["handle"].(string)
	domain, _ := data["domain"].(string)
	if name == "" || domain == "" {
		return "", nil
	}
	h, err := db_open("db/users.db").row("select user, kind, name, domain from handles where domain=? and name=?", strings.ToLower(domain), handle_normalise(name))
	if err != nil {
		warn("Handle %q on %q not read: %v", name, domain, err)
		return "", err
	}
	if h == nil || row_string(h, "user") != user.UID || row_string(h, "kind") != "handle" {
		return "", nil
	}
	return network_address(row_string(row, "type"), row_string(h, "name"), row_string(h, "domain")), nil
}

// hosted_identifier is the address a user's account is shown and known by:
// for a hosted Matrix or XMPP account the one its handle makes
// (hosted_address), empty on no handle its user holds, and for any other its
// identifier column.
func hosted_identifier(user *User, row map[string]any) string {
	if network := row_string(row, "type"); (network == "matrix" || network == "xmpp") && account_hosted_flag(row) {
		return hosted_address(user, row)
	}
	return row_string(row, "identifier")
}

// network_state is an enabled network's state for the owner: unavailable with
// the reason "domain" while the server has no domain, since a hosted account
// needs a public address; otherwise working. Each engine adds its own checks
// here as it is built.
func network_state(name string) (string, string) {
	if len(domain_list()) == 0 {
		return "unavailable", "domain"
	}
	if name == "xmpp" {
		if reason := xmpp_unavailable(); reason != "" {
			return "unavailable", reason
		}
	}
	return "working", ""
}

// mochi.server.networks() -> dict: Each network's state for the owner's Status
// page: "working", "unavailable" with a reason, or "disabled" (the setting
// off); for Bluesky the most certificates the authority counted this week
// under one registered domain, against its allowance, and how much of
// the relay's hourly and daily budget of events, which is each host's, the
// busiest host has used in each, and each host's standing with the relay
// (relays, and relay where there is one host); for Matrix each domain's signing key; for
// XMPP each domain's room service, as {host, state, reason}, unavailable
// ("dns") where its name does not lead to this server.
func api_server_networks(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "server/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	networks := map[string]any{}
	for _, n := range network_names {
		state := map[string]any{"state": "disabled", "reason": ""}
		if network_enabled(n) {
			state["state"], state["reason"] = network_state(n)
		}
		if n == "bluesky" {
			state["certificates"] = map[string]any{"issued": certificates_recent(), "limit": certificates_limit}
			hour, day := atproto_budget_busiest()
			state["budget"] = map[string]any{
				"hour": map[string]any{"used": hour, "limit": atproto_budget_hour},
				"day":  map[string]any{"used": day, "limit": atproto_budget_day},
			}
			// The standing with the relay of each host with Bluesky
			// accounts: whether it follows the host, and how many accounts
			// it admits. relay is the one entry where there is exactly one,
			// as a Status page from before relays reads it.
			if network_enabled(n) {
				relays := atproto_relays(thread_context(t))
				state["relays"] = relays
				if len(relays) == 1 {
					state["relay"] = relays[0]
				}
			}
		}
		// Each Matrix domain's signing key, which the owner may replace.
		if n == "matrix" {
			keys := []any{}
			for _, domain := range federation_domains() {
				if id := federation_identity_of(domain); id != nil {
					keys = append(keys, map[string]any{"domain": string(domain), "key": string(id.key)})
				}
			}
			state["keys"] = keys
		}
		// Each XMPP domain's room service, unavailable where its name does not
		// lead to this server.
		if n == "xmpp" && network_enabled(n) {
			state["rooms"] = xmpp_rooms_state(thread_context(t))
		}
		networks[n] = state
	}
	return sl_encode(map[string]any{"networks": networks}), nil
}

// === Certificates ===
//
// Each Bluesky handle under the server's domain is a host name with its own
// certificate, and the authority issues a limited number of new certificates
// for one registered domain in a week (letsencrypt.org/docs/rate-limits, read
// 2026-10-04: 50, refilling one every 202 minutes). One for a host it issued
// a certificate for within certificates_renewal is a renewal, exempt. The
// certificate cache (domains_cache) records every certificate issued, so the
// allowance is counted as the authority counts it and the owner's Status page
// can show the week's count. The count is this server's alone: the authority
// also counts what other servers had issued under the same registered domain,
// which this server cannot see. It is kept only for the default authority
// (domains_capped): another keeps limits of its own.

const certificates_limit = 50
const certificates_window = 7 * 24 * time.Hour

// certificates_renewal is how far back the authority looks, as it issues a
// certificate, for one it issued for the same names: one found makes it a
// renewal, which spends none of the allowance, whatever its key (Boulder's
// issueCertificateOuter, read 2026-12-19).
const certificates_renewal = 120 * 24 * time.Hour

// certificates_kept is how long a record of a certificate issued can still
// say anything: what the allowance holds reads a fortnight back, and whether
// one of those was a renewal certificates_renewal before that.
const certificates_kept = 2*certificates_window + certificates_renewal

// certificates_record notes a certificate issued for a host name now.
func certificates_record(host string) {
	certificates_note(host, now())
}

// certificates_note notes a certificate issued for a host name at a time, and
// forgets those too old to say anything (certificates_kept). A write that
// fails is logged, not raised: the cache's Put reaches here on the manager's
// renewal goroutine, where nothing recovers.
func certificates_note(host string, issued int64) {
	db := networks_database()
	certificates_known.Lock()
	defer certificates_known.Unlock()
	certificates_known.database = nil
	if db == nil {
		warn("Certificate issued for %s not recorded: no networks database", host)
		return
	}
	if err := db.exec_e("insert into certificates (host, issued) values (?, ?)", host, issued); err != nil {
		warn("Certificate issued for %s not recorded: %v", host, err)
	}
	if err := db.exec_e("delete from certificates where issued<?", now()-int64(certificates_kept/time.Second)); err != nil {
		warn("Certificates issued long ago not forgotten: %v", err)
	}
}

// certificates_known is what the record of certificates issued says, read
// once and again after each certificate noted (certificates_read): each
// certificate the authority counted against its registered domain's
// allowance, oldest first, and when the latest for each host was issued.
var certificates_known struct {
	sync.Mutex
	database *DB
	counted  []certificate_counted
	latest   map[string]int64
}

type certificate_counted struct {
	site   string
	issued int64
}

// certificates_read reads the record into certificates_known where it is not
// read already: a certificate counted against the allowance is one for a host
// with none issued for it in the certificates_renewal before. Answers false
// where the table cannot be read. The caller holds certificates_known.
func certificates_read() bool {
	db := networks_database()
	if db == nil {
		return false
	}
	if certificates_known.database == db {
		return true
	}
	rows, err := db.rows("select host, issued from certificates where issued>? order by issued", now()-int64(certificates_kept/time.Second))
	if err != nil {
		return false
	}
	renewal := int64(certificates_renewal / time.Second)
	counted := []certificate_counted{}
	latest := map[string]int64{}
	for _, row := range rows {
		host, issued := row_string(row, "host"), row_int(row, "issued")
		if before, found := latest[host]; !found || issued-before >= renewal {
			counted = append(counted, certificate_counted{site: domains_automatic_site(host), issued: issued})
		}
		latest[host] = issued
	}
	certificates_known.database, certificates_known.counted, certificates_known.latest = db, counted, latest
	return true
}

// certificates_renewing says whether a certificate issued for host now would
// be a renewal, the record holding one issued for it within
// certificates_renewal.
func certificates_renewing(host string) bool {
	certificates_known.Lock()
	defer certificates_known.Unlock()
	if !certificates_read() {
		return false
	}
	latest, found := certificates_known.latest[host]
	return found && latest > now()-int64(certificates_renewal/time.Second)
}

// certificates_recent is the most certificates counted under one registered
// domain in the last week, the figure the authority's weekly limit is set
// against.
func certificates_recent() int {
	certificates_known.Lock()
	defer certificates_known.Unlock()
	if !certificates_read() {
		return 0
	}
	start := now() - int64(certificates_window/time.Second)
	sites := map[string]int{}
	most := 0
	for _, c := range certificates_known.counted {
		if c.issued > start {
			sites[c.site]++
			most = max(most, sites[c.site])
		}
	}
	return most
}

// certificates_demand is how much of a registered domain's weekly allowance
// names asked for on demand may spend: those certified through a row not their
// own (domains_demanded) - a wildcard row's match, or a handle's or the room
// service's host under its base row - which anyone creating a handle or naming
// a host asks for, each a new certificate. The rest is kept for the names
// registered by hand as rows of their own; automatic HTTPS takes no name
// sharing a row's registered domain (domains_automatic_shared).
const certificates_demand = 40

// certificates_interval is how long the authority takes to give back one
// certificate of a registered domain's allowance.
const certificates_interval = certificates_window / certificates_limit

// certificates_spent is how much of the allowance of the registered domain
// site (domains_automatic_site) the authority holds spent: each certificate it
// counted under it takes one, and one comes back every certificates_interval,
// a part counting whole. The week's are taken in the order issued, from the
// most the week before can have left spent: its count, up to the limit. A
// record that cannot be read counts the allowance spent.
func certificates_spent(site string) int {
	certificates_known.Lock()
	defer certificates_known.Unlock()
	if !certificates_read() {
		return certificates_limit
	}
	current := now()
	week := int64(certificates_window / time.Second)
	interval := int64(certificates_interval / time.Second)
	start := current - week
	before := int64(0)
	// When the allowance is whole again, as the authority keeps it.
	refilled := start
	for _, c := range certificates_known.counted {
		if c.site != site || c.issued <= current-2*week {
			continue
		}
		if c.issued <= start {
			before = min(before+1, certificates_limit)
			refilled = start + before*interval
			continue
		}
		refilled = max(refilled, c.issued) + interval
	}
	if refilled <= current {
		return 0
	}
	return int((refilled - current + interval - 1) / interval)
}

// mochi.account.networks() -> list: The networks a user may host accounts on,
// in their standard order: those the owner has on. Empty when the owner has
// switched every network off.
func api_account_networks(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if principal_caller(t) == nil {
		return sl_error(fn, "no user")
	}
	on := networks_enabled()
	sort.SliceStable(on, func(i, j int) bool { return network_index(on[i]) < network_index(on[j]) })
	return sl_encode(on), nil
}

// network_index is a network's place in the standard order.
func network_index(name string) int {
	for i, n := range network_names {
		if n == name {
			return i
		}
	}
	return len(network_names)
}

// === Hosted accounts ===
//
// A hosted account is a row of the user's accounts table (accounts.go) whose
// type is a network and whose data carries hosted, handle and domain. Its id
// is its permanent identifier; its identifier column is its address.

// account_hosted returns a user's hosted account on a network for a handle, or
// nil.
func account_hosted(user *User, network string, domain string, name string) map[string]any {
	for _, row := range accounts_hosted(user, network) {
		data, _ := row["data"].(map[string]any)
		if data["domain"] == domain && data["handle"] == name {
			return row
		}
	}
	return nil
}

// accounts_hosted lists a user's hosted accounts, on one network or on every
// network when network is empty, each with its data decoded.
func accounts_hosted(user *User, network string) []map[string]any {
	var hosted []map[string]any
	for _, row := range accounts_network(user) {
		ptype, _ := row["type"].(string)
		if !account_hosted_flag(row) || (network != "" && ptype != network) {
			continue
		}
		hosted = append(hosted, row)
	}
	return hosted
}

// friends_hosted is the user's friends' accounts on a network hosted on this
// server, by address in lower case with the friend's name. The friends
// service's app (People), whose friends list core also builds the XMPP roster
// from, names the friends.
func friends_hosted(user *User, network string) map[string]string {
	out := map[string]string{}
	if user == nil {
		return out
	}
	identity := user.identity()
	if identity == nil {
		return out
	}
	app := app_for_function(user, "xmpp/friends")
	if app == nil {
		return out
	}
	result, err := activitypub_call(user, app, "xmpp/friends", Map{"identity": identity.ID})
	if err != nil {
		info("Friends of %s: %s: %v", user.UID, app.id, err)
		return out
	}
	list, _ := result.([]any)
	for _, entry := range list {
		friend, _ := entry.(map[string]any)
		person, _ := friend["person"].(string)
		name, _ := friend["name"].(string)
		local := user_by_identity(person)
		if person == "" || local == nil || local.UID == user.UID {
			continue
		}
		for _, row := range accounts_hosted(local, network) {
			if address := strings.ToLower(hosted_identifier(local, row)); address != "" {
				out[address] = name
			}
		}
	}
	return out
}

// invitations_mark marks each invitation among a hosted account's events
// that one of the user's friends sent, by the addresses friends gives, so
// chat takes it as from someone the user knows whatever their policy. The
// friends are asked for only where there is an invitation.
func invitations_mark(events []map[string]any, friends func() map[string]string) {
	var known map[string]string
	for _, event := range events {
		from, _ := event["from"].(string)
		if event["kind"] != "invite" || from == "" {
			continue
		}
		if known == nil {
			known = friends()
		}
		if _, found := known[strings.ToLower(strings.TrimPrefix(from, "xmpp:"))]; found {
			event["friend"] = true
		}
	}
}

// account_network_get returns a user's account on a network by its id, hosted
// or linked, with its data decoded, or nil.
func account_network_get(user *User, id string) map[string]any {
	for _, row := range accounts_network(user) {
		if row["id"] == id {
			return row
		}
	}
	return nil
}

// accounts_hosted_remove deletes a user's hosted accounts on a handle, on
// every network: the handle is being released or freed. Each is removed as
// account_hosted_end removes it, once whatever else removes it meanwhile,
// and only while it is still on the handle. The error is an account whose
// network could not be told it is gone (account_hosted_gone), or that another
// removal is removing now (errors.account_removing), which stays, with those
// after it.
func accounts_hosted_remove(user *User, domain string, name string) error {
	on := func(row map[string]any) bool {
		data := account_data(row)
		return data["domain"] == domain && data["handle"] == name
	}
	for _, row := range accounts_hosted(user, "") {
		if !on(row) {
			continue
		}
		if _, err := account_hosted_end(user, row_string(row, "id"), on); err != nil {
			return err
		}
	}
	return nil
}

// account_removals are the hosted accounts being removed now, each by user
// and account (account_hosted_claim), under account_removals_lock.
var (
	account_removals      = map[string]bool{}
	account_removals_lock sync.Mutex
)

// account_hosted_claim claims a hosted account's removal for the caller,
// answering the claim's release, or false where another removal holds it
// now. The caller never waits for another's claim: removing an account may
// call an app that removes accounts in turn, on the same goroutine
// (account_removed).
func account_hosted_claim(user *User, id string) (func(), bool) {
	key := user.UID + "/" + id
	account_removals_lock.Lock()
	defer account_removals_lock.Unlock()
	if account_removals[key] {
		return nil, false
	}
	account_removals[key] = true
	return func() {
		account_removals_lock.Lock()
		delete(account_removals, key)
		account_removals_lock.Unlock()
	}, true
}

// account_hosted_claiming runs between a removal's listing of a hosted account
// and its claim (account_hosted_end, user_account_gone); tests end or move
// the account there.
var account_hosted_claiming = func(user *User, id string) {}

// account_hosted_end removes a user's hosted account by its id: its network
// is told it is gone (account_hosted_gone), its encryption device, keys and
// row go, and the notifications app is told (account_removed). It is
// removed once, whatever else removes it meanwhile - a release of its name,
// another beside it, a purge, mochi.account.remove: the removal claims it
// (account_hosted_claim) and reads it again under the claim, and one that
// finds it claimed leaves it to the removal under way, refused as being
// removed (errors.account_removing), and one that finds it gone, or no longer
// as on says it must be, leaves it alone. Answers whether it removed the
// account; the error is one whose network could not be told, or that could
// not be read, which is left as it was. The claim goes as the removal ends,
// whatever ends it, before the notifications app is told.
func account_hosted_end(user *User, id string, on func(map[string]any) bool) (bool, error) {
	account_hosted_claiming(user, id)
	removed, err := func() (bool, error) {
		release, claimed := account_hosted_claim(user, id)
		if !claimed {
			return false, refuse(http.StatusConflict, "errors.account_removing", nil)
		}
		defer release()
		row, err := account_hosted_read(user, id)
		if err != nil || row == nil || (on != nil && !on(row)) {
			return false, err
		}
		if err := account_hosted_gone(user, row); err != nil {
			return false, err
		}
		if ptype := row_string(row, "type"); ptype == "matrix" || ptype == "xmpp" {
			encryption_forget(user, row)
		}
		db := db_user(user, "user")
		defer db.close()
		keypairs_delete(db, id)
		db.row_remove(reg_accounts, map[string]any{"id": id})
		return true, nil
	}()
	if removed {
		account_removed(user, id)
	}
	return removed, err
}

// account_unremoved is why a hosted account could not be removed, as its user
// is told it: a refusal as it was given, and anything else - its keys or its
// followers not read, or a key not kept for its tombstone - in the user's
// language, the error itself logged rather than shown.
func account_unremoved(user *User, id string, err error) error {
	var refusal *Refusal
	if errors.As(err, &refusal) {
		return refusal
	}
	warn("Account %s of user %s not removed: %v", id, user.UID, err)
	return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
}

// account_hosted_going runs as a hosted account's network is about to be told
// it is gone (account_hosted_gone); tests count and hold the tellings there.
var account_hosted_going = func(user *User, id string) {}

// account_hosted_gone tells a hosted account's network it is gone, which
// cannot be taken back: the fediverse by a Delete of the actor to its
// followers' servers, Bluesky by tombstoning its identity, Matrix by its
// leaving every room it is in, XMPP by its contacts' being told and its
// leaving its rooms; what Matrix kept of it here goes with it
// (clients_forget), and what XMPP kept (xmpp_account_gone). Its minted
// passwords and the sign-ins of the apps signed in to it end, and the XMPP
// clients its passwords signed in are closed (tokens.go). What is ended is
// the account's own address (hosted_address). Removing the account,
// releasing its handle and deleting its user each come here.
func account_hosted_gone(user *User, row map[string]any) error {
	id := row_string(row, "id")
	account_hosted_going(user, id)
	// What can fail goes first, so a failure leaves the account whole. Only a
	// fediverse account is an actor of the fediverse's to end.
	if row_string(row, "type") == "fediverse" {
		if err := activitypub_account_remove(user, id); err != nil {
			return err
		}
	}
	// So is ending a Bluesky identity, whose tombstone may need keeping.
	if row_string(row, "type") == "bluesky" {
		if err := atproto_account_remove(user, id); err != nil {
			return err
		}
	}
	token_delete_account(user, id)
	switch row_string(row, "type") {
	case "matrix":
		address := hosted_address(user, row)
		if address == "" {
			break
		}
		for _, room := range signals_rooms(address) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := rooms_leave(ctx, address, room); err != nil {
				info("Matrix %s leaving %s on going: %v", address, room, err)
			}
			cancel()
		}
		clients_forget(user, id, address)
	case "xmpp":
		xmpp_account_gone(user, row)
	}
	return nil
}

// xmpp_account_gone takes what a hosted XMPP account held with it as it
// goes, since its address is its handle, which someone else may take next:
// the changes to subscriptions still waiting to go are dropped, and each
// contact is told the subscriptions between them are over; Mochi's own
// sessions leave the rooms they are in; each room on another server it is
// known to be in is asked to drop its affiliation, and it is no longer of
// any room here (conferences_gone); the files its clients uploaded go; its
// rows in the user's networks.db go, and the ends of rooms it is owed
// (xmpp_room_owe); its actor is marked gone; and last, what was kept of its
// presence goes (xmpp_presence_forget), even for an account on no handle its
// user holds.
func xmpp_account_gone(user *User, row map[string]any) {
	defer xmpp_presence_forget(row_string(row, "id"))
	a := xmpp_hosted_of(user, row)
	if a == nil {
		return
	}
	elsewhere := xmpp_rooms_elsewhere(a)
	networks_database().exec("delete from deliveries where network='xmpp' and account=?", a.id)
	for _, item := range xmpp_roster(a) {
		contact, err := jid.Parse(item.address)
		if err != nil || contact.Localpart() == "" {
			continue
		}
		if item.subscription == "to" || item.subscription == "both" || item.ask {
			xmpp_subscription_send(a, "unsubscribe", contact)
		}
		if item.subscription == "from" || item.subscription == "both" || item.pending {
			xmpp_subscription_send(a, "unsubscribed", contact)
			xmpp_presence_withdraw(a, contact)
		}
	}
	xmpp_rooms_gone(a)
	for _, room := range elsewhere {
		xmpp_room_unregister(a, room)
	}
	conferences_gone(a.address.String())
	xmpp_uploads_gone(user, a.id)
	db := db_user(user, "networks")
	defer db.close()
	db.exec("delete from roster where account=?", a.id)
	db.exec("delete from offline where account=?", a.id)
	db.exec("delete from pushes where account=?", a.id)
	db.exec("delete from nodes where account=?", a.id)
	db.exec("delete from items where account=?", a.id)
	owed := db_user(user, "user")
	defer owed.close()
	prefix := xmpp_owed_prefix(a)
	owed.exec("delete from settings where substr(key, 1, length(?))=?", prefix, prefix)
	// An XMPP account has no key for its tombstone to keep.
	actor_tombstone(user, a.id, "")
}

// account_hosted_get returns a user's hosted account by its id, or nil.
func account_hosted_get(user *User, id string) map[string]any {
	for _, row := range accounts_hosted(user, "") {
		if row["id"] == id {
			return row
		}
	}
	return nil
}

// account_hosted_read is account_hosted_get telling a read that failed from an
// account that is not there: the hosted account with its data decoded, nil
// for none, or the error that kept it from being read.
func account_hosted_read(user *User, id string) (map[string]any, error) {
	db := db_user(user, "user")
	defer db.close()
	if db == nil {
		return nil, fmt.Errorf("the user's database could not be opened")
	}
	row, err := db.row("select id, type, label, identifier, data, created, verified, enabled from accounts where id=?", id)
	if err != nil {
		// An accounts table missing or short of a column, as a restored
		// bundle may bring, holds no account, as accounts_network_read
		// reads it: a caller asked to come back would come back forever.
		if lacking, problem := db.lacks("accounts", "id", "type", "label", "identifier", "data", "created", "verified", "enabled"); problem == nil && lacking {
			info("User %s: accounts table not usable, read as holding none: %v", user.UID, err)
			return nil, nil
		}
		return nil, err
	}
	if row == nil || !provider_network(row_string(row, "type")) || !account_hosted_flag(row) {
		return nil, nil
	}
	row["data"] = account_data(row)
	return row, nil
}

// account_url is a hosted account's permanent id on the fediverse,
// https://<domain>/~<id> (decision 40): the id, never the handle, so a released
// and reused handle never collides with the old account.
func account_url(domain string, id string) string {
	return "https://" + strings.ToLower(domain) + "/~" + id
}

// account_actor is a hosted account's id on its network, by the account's id,
// or empty when the user has no such account.
func account_actor(user *User, id string) string {
	actor, _ := account_actor_read(user, id)
	return actor
}

// account_actor_read is account_actor telling a read that failed from an
// account that is not there (account_hosted_read): the account's id on its
// network, "" for none, or the error that kept the account from being read.
func account_actor_read(user *User, id string) (string, error) {
	row, err := account_hosted_read(user, id)
	if row == nil {
		return "", err
	}
	domain, _ := account_data(row)["domain"].(string)
	if domain == "" {
		return "", nil
	}
	return account_url(domain, id), nil
}

// account_live is the address a user's hosted fediverse account creates and
// sends objects as: the one the account names (account_actor), while its
// actor is live here as the user's at that address; or "" for one whose
// actor is not. An account a restore brought and did not carry over, which
// the giving up of its settling may keep (restore_abandon), names the address
// it had on another server, whose key that server may still serve: what is
// sent as that address is that server's to send. The error is an account or
// an actor that could not be read, which may be live.
func account_live(user *User, id string) (string, error) {
	actor, err := account_actor_read(user, id)
	if actor == "" {
		return "", err
	}
	row, err := networks_database().row("select domain from actors where id=? and user=? and network='fediverse' and deleted=0", id, user.UID)
	if err != nil {
		return "", err
	}
	if row == nil || account_url(row_string(row, "domain"), id) != actor {
		return "", nil
	}
	return actor, nil
}

// === Hosts ===
//
// What takes the place of per-host consent for a hosted account is a block
// list, since that is how these networks work: the owner blocks a host for the
// whole server, a user blocks one for themselves, and the owner's protocol
// setting turns a network off. Every request a network makes passes
// host_allowed and the limiter per destination host, and in the dialer the
// private-address check; a delivery past the limiter waits for the next window.

// rate_limit_host bounds the requests to one remote host from every account and
// app together: 60 a minute, the budget Mastodon gives one address. A variable
// so tests can lower it.
var rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 60, window: 60}

// rate_limit_provoked bounds, apart, the requests to one remote host that
// anyone can make this server send (network_provoking): 20 a minute, so a
// stranger asking without end never spends the budget the server's own
// deliveries and its users' lookups draw on. A variable so tests can lower
// it.
var rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 20, window: 60}

// network_share is how many of rate_limit_provoked's requests to one host a
// minute a visitor at one address can make this server send: 5, so a
// stranger at one address cannot spend what the host's genuine server needs
// for its first delivery's key. An IPv6 address counts by its /64. Kept in
// rate_limit_provoked's own entries, under the host's key and the address. A
// variable so tests can lower it.
//
// A sender - an inbox POST or a signed GET, whose requests are checked
// against what they fetch - is held to it by what did not verify instead
// (network_unverified): the host's own server, delivering a burst of new
// people from its own address, has every lookup verify and is held only by
// the host's budget, while a stranger whose keys are not there or whose
// signatures do not verify stops at the same share.
var network_share = 5

// network_unverified counts, per host and sending address, the requests to
// the host a sender's requests made that have not verified as the host's
// own, with network_share their limit: each takes its unit before it is
// made, so senders asking at once take no more than the share between them,
// and a request that verifies gives back what it took of its host
// (network_reservation). A variable so tests can lower it.
var network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: network_share, window: 60}

// network_pending counts, per host and sending address, the units of
// network_unverified held by sender's requests still under way, neither
// verified, which gives them back, nor ended without, which leaves them
// spent; and the requests waiting for one of them to end, woken by changed.
var network_pending = struct {
	lock    sync.Mutex
	held    map[string]int
	waiting map[string]int
	changed map[string]chan struct{}
}{held: map[string]int{}, waiting: map[string]int{}, changed: map[string]chan struct{}{}}

// network_share_wait is how long a sender's request waits for one under way
// from its address to end, where the share is held rather than spent: the
// host's own server delivering a burst has every request verify as soon as
// its key is read, and a key read is bounded by signature_key_timeout. A
// variable so tests can lower it.
var network_share_wait = signature_key_timeout

// network_share_waiting is how many requests from one address may wait so
// for one host at once; past it a request is refused at once, so a stranger
// whose key reads hang holds no more of this server's requests behind them.
// A variable so tests can lower it.
var network_share_waiting = 4 * network_share

// network_pending_take takes a unit of key's share for a request under way.
// Where the share refuses while requests under way hold some of it, and wait
// allows, it answers a channel closed when one of them ends, with the caller
// counted among the waiting until it calls network_pending_waited.
func network_pending_take(key string, wait bool) (bool, <-chan struct{}) {
	network_pending.lock.Lock()
	defer network_pending.lock.Unlock()
	if network_unverified.allow(key) {
		network_pending.held[key]++
		return true, nil
	}
	if !wait || network_pending.held[key] == 0 || network_pending.waiting[key] >= network_share_waiting {
		return false, nil
	}
	network_pending.waiting[key]++
	changed := network_pending.changed[key]
	if changed == nil {
		changed = make(chan struct{})
		network_pending.changed[key] = changed
	}
	return false, changed
}

// network_pending_waited ends a wait network_pending_take began.
func network_pending_waited(key string) {
	network_pending.lock.Lock()
	defer network_pending.lock.Unlock()
	if network_pending.waiting[key]--; network_pending.waiting[key] <= 0 {
		delete(network_pending.waiting, key)
	}
}

// network_pending_end ends n units of key held by a request under way:
// given back to the share for one that verified or was never made, left
// spent for one that ended without. Those waiting are woken either way.
func network_pending_end(key string, n int, give bool) {
	if n <= 0 {
		return
	}
	network_pending.lock.Lock()
	defer network_pending.lock.Unlock()
	if give {
		for range n {
			network_unverified.refund(key)
		}
	}
	if network_pending.held[key] -= n; network_pending.held[key] <= 0 {
		delete(network_pending.held, key)
	}
	if changed := network_pending.changed[key]; changed != nil {
		close(changed)
		delete(network_pending.changed, key)
	}
}

// network_pending_hold takes a unit of key's share for a request under way
// whether or not the share has room, held as any other is.
func network_pending_hold(key string) {
	network_pending.lock.Lock()
	defer network_pending.lock.Unlock()
	network_unverified.spend(key, 1)
	network_pending.held[key]++
}

// network_disowns counts, per host and sending address, the requests whose
// signature verified with a key the host serves that was not the actor's it
// was offered as (disown), with network_share their limit: past it, the
// requests from the address that verify as the host's own are refused the
// requests they would make for free, since what the host serves is not all
// its own server's doing. Kept apart from network_unverified, so a server
// spending its share on what does not verify, as a burst of Deletes for
// accounts nobody here knew does, still has its verified requests' fetches
// made. A variable so tests can lower it.
var network_disowns = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: network_share, window: 60}

// network_pending_room takes a unit of key's share for a request under way
// that holds own units of it already, where the units the others count leave
// room for it; it says whether one was taken.
func network_pending_room(key string, own int) bool {
	network_pending.lock.Lock()
	defer network_pending.lock.Unlock()
	network_unverified.lock.Lock()
	count := 0
	if entry := network_unverified.entries[key]; entry != nil && now() < entry.reset {
		count = entry.count
	}
	network_unverified.lock.Unlock()
	if count-own >= network_unverified.limit {
		return false
	}
	network_unverified.spend(key, 1)
	network_pending.held[key]++
	return true
}

// network_pending_retry is the Retry-After for a request key's share refused:
// a wait for those under way where some hold it, else the share's window.
func network_pending_retry(key string) int {
	network_pending.lock.Lock()
	held := network_pending.held[key]
	network_pending.lock.Unlock()
	if held > 0 {
		return int((network_share_wait + time.Second - 1) / time.Second)
	}
	return network_unverified.retry(key)
}

// network_pending_refusal is the refusal of a sender's request to host past
// the address's share.
func network_pending_refusal(host string, address string) error {
	return &RateLimitError{Retry: network_pending_retry(host + "|" + address), detail: strconv.Itoa(network_unverified.limit) + " unverified requests per minute from " + address + " to " + host}
}

// network_hop_allowance is how many redirects on its own host one fetch of a
// sender's follows whether or not the share has room: the one a genuine
// server's key or actor address takes it on, to a canonical path, so a burst
// of its requests that each redirect once is never refused for its own
// redirects. Past it a redirect takes a unit only where the others' units
// leave room (network_pending_room), so lookups made at once redirect no
// more than the allowance each once the share is full. A variable so tests
// can change it.
var network_hop_allowance = 1

type network_stall_key struct{}

// network_stalling returns a context whose sender's requests call stall when
// they begin to wait for their share (network_reservation.take), so those
// waiting on what such a request fetches for another can go their own way.
func network_stalling(ctx context.Context, stall func()) context.Context {
	return context.WithValue(ctx, network_stall_key{}, stall)
}

// network_stalled calls the stall a context carries, if any.
func network_stalled(ctx context.Context) {
	if stall, _ := ctx.Value(network_stall_key{}).(func()); stall != nil {
		stall()
	}
}

// A network_reservation is what one sender's request has taken of its
// address's share of each host's stranger budget (network_unverified): a
// unit for each request to the host, redirects on it included, given back
// once the request verifies as the host's own server, after which its
// requests to that host take nothing, and left spent when the request ends
// without (settle). A signature that verifies with a key the host serves
// gives back what was taken to read the key (signed), but what is read
// after it to tell whose the key is takes its units as before, given back
// once the key is the actor's and left spent where it is not.
type network_reservation struct {
	address  string
	lock     sync.Mutex
	taken    map[string]int
	charged  map[string][]string
	verified map[string]bool
	settled  bool
}

// charge records a request to host charged to the strangers' budget for it
// (rate_limit_provoked) under key, to be given back if the request verifies
// as the host's own (verify).
func (r *network_reservation) charge(host string, key string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.settled && !r.verified[host] {
		r.charged[host] = append(r.charged[host], key)
	}
}

// take takes a unit for a request to host, saying whether one was taken, or
// refuses it with a *RateLimitError where the share is spent. None is taken
// for a host the request has verified as, though the request is refused while
// keys that verified but were nobody's have spent the address's disowns for
// the host (network_disowns). A request holding no unit waits, up to
// network_share_wait and its context, for one under way from its address to
// end where those hold the share, telling its context it waits
// (network_stalled); one holding units never waits, or two could wait on
// each other's. After the request has ended nothing verifies what it takes,
// so a unit taken then is spent at once.
func (r *network_reservation) take(ctx context.Context, host string) (bool, error) {
	key := host + "|" + r.address
	// The wait is one span from the first refusal, however often the request
	// is woken, and its timer is stopped once, when take returns.
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		r.lock.Lock()
		if r.verified[host] {
			r.lock.Unlock()
			if network_disowns.exhausted(key) {
				return false, rate_limit_refuse(network_disowns, key, "keys per minute from "+r.address+" that "+host+" serves and that were not their actors'")
			}
			return false, nil
		}
		if r.settled {
			allowed := network_unverified.allow(key)
			r.lock.Unlock()
			if !allowed {
				return false, network_pending_refusal(host, r.address)
			}
			return true, nil
		}
		holding := false
		for _, n := range r.taken {
			holding = holding || n > 0
		}
		taken, changed := network_pending_take(key, !holding)
		if taken {
			r.taken[host]++
		}
		r.lock.Unlock()
		if taken {
			return true, nil
		}
		if changed == nil {
			return false, network_pending_refusal(host, r.address)
		}
		if timer == nil {
			timer = time.NewTimer(network_share_wait)
			network_stalled(ctx)
		}
		woken := false
		select {
		case <-changed:
			woken = true
		case <-timer.C:
		case <-ctx.Done():
		}
		network_pending_waited(key)
		if !woken {
			return false, network_pending_refusal(host, r.address)
		}
	}
}

// give gives back a unit taken for a request that was never made.
func (r *network_reservation) give(host string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	key := host + "|" + r.address
	if r.taken[host] > 0 {
		r.taken[host]--
		network_pending_end(key, 1, true)
	} else if r.settled {
		network_unverified.refund(key)
	}
}

// signed gives back n of the units the request took for host, those reading
// the key its signature verified with took; what it took for other keys, and
// what it takes next, is held as before, until the key is known to be the
// actor's (verify).
func (r *network_reservation) signed(host string, n int) {
	r.lock.Lock()
	defer r.lock.Unlock()
	n = min(n, r.taken[host])
	network_pending_end(host+"|"+r.address, n, true)
	if r.taken[host] -= n; r.taken[host] <= 0 {
		delete(r.taken, host)
	}
}

// holding is how many units the request holds for host.
func (r *network_reservation) holding(host string) int {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.taken[host]
}

// verify gives back what the request took for host, now that it has
// verified as the host's own: its units of the address's share, and what it
// spent of the strangers' budget for the host, charged instead to the
// server's own budget for it (rate_limit_host), as its later requests there
// are (network_admit). So strangers at any number of addresses exhaust only
// the strangers' budget, never what the host's own server needs.
func (r *network_reservation) verify(host string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	network_pending_end(host+"|"+r.address, r.taken[host], true)
	delete(r.taken, host)
	for _, key := range r.charged[host] {
		rate_limit_provoked.refund(key)
		rate_limit_host.spend(strings.TrimSuffix(key, "|provoked"), 1)
	}
	delete(r.charged, host)
	r.verified[host] = true
}

// hop takes a unit for a redirect followed on a host the request was admitted
// to, saying whether one was taken: whether or not the share has room where
// allowed (network_hop_allowance), and otherwise where the units the other
// requests count leave room, refused at once where they do not, since a
// request holding units never waits. Held at once, so the other requests from
// the address see it; given back with the request's units where it verifies,
// spent with them where it ends without, and spent at once after it has
// ended, on the same terms: where allowed, or where the share has room, its
// own units being spent already. Nothing for a host it has verified as.
func (r *network_reservation) hop(host string, allowed bool) (bool, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	key := host + "|" + r.address
	switch {
	case r.verified[host]:
		return false, nil
	case r.settled:
		if !allowed && network_unverified.exhausted(key) {
			return false, network_pending_refusal(host, r.address)
		}
		network_unverified.spend(key, 1)
		return true, nil
	case allowed:
		network_pending_hold(key)
	case !network_pending_room(key, r.taken[host]):
		return false, network_pending_refusal(host, r.address)
	}
	r.taken[host]++
	return true, nil
}

// disown counts a request whose signature verified with a key host serves,
// but whose key is not the actor's it was offered as (network_disowns); what
// it took to tell stays held, to be spent when it ends, and its later
// requests to the host take their units as before.
func (r *network_reservation) disown(host string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	delete(r.verified, host)
	network_disowns.spend(host+"|"+r.address, 1)
}

// settle ends the request: what it took and did not verify stays spent, as
// it is counted already, and the requests waiting on it are woken.
func (r *network_reservation) settle() {
	r.lock.Lock()
	defer r.lock.Unlock()
	for host, n := range r.taken {
		network_pending_end(host+"|"+r.address, n, false)
	}
	r.taken = map[string]int{}
	r.charged = map[string][]string{}
	r.settled = true
}

// network_signed says a sender's request's signature has verified with a key
// host serves: the n units of the address's share for the host that reading
// that key took (network_holding) are given back, while what reading other
// keys took stays held and what it reads next to tell whose the key is takes
// its units as any request does, until network_verified or network_disowned.
// Nothing for a context that is no sender's.
func network_signed(ctx context.Context, host string, n int) {
	if provoker, _ := network_provoker_of(ctx); provoker.reservation != nil && url_host(host) != "" {
		provoker.reservation.signed(url_host(host), n)
	}
}

// network_holding is how many units of the address's share for host a
// sender's request holds, so a caller can tell what one fetch took; none for
// a context that is no sender's.
func network_holding(ctx context.Context, host string) int {
	if provoker, _ := network_provoker_of(ctx); provoker.reservation != nil && url_host(host) != "" {
		return provoker.reservation.holding(url_host(host))
	}
	return 0
}

// network_verified says a sender's request has verified as host's own server:
// what it took of the address's share for the host is given back, and its
// later requests to the host take nothing. Nothing for a context that is no
// sender's.
func network_verified(ctx context.Context, host string) {
	if provoker, _ := network_provoker_of(ctx); provoker.reservation != nil && url_host(host) != "" {
		provoker.reservation.verify(url_host(host))
	}
}

// network_disowned says a sender's request verified with a key host serves,
// but the key is not the actor's it was offered as (disown): what it read to
// tell stays spent, and the address's disowns for the host are counted.
// Nothing for a context that is no sender's.
func network_disowned(ctx context.Context, host string) {
	if provoker, _ := network_provoker_of(ctx); provoker.reservation != nil && url_host(host) != "" {
		provoker.reservation.disown(url_host(host))
	}
}

// network_settled ends a sender's request (network_sender), deferred by its
// handler: what it took of its address's share and did not verify stays
// spent, and the requests waiting on it are woken. Nothing for a context that
// is no sender's.
func network_settled(ctx context.Context) {
	if provoker, _ := network_provoker_of(ctx); provoker.reservation != nil {
		provoker.reservation.settle()
	}
}

type network_provoked_key struct{}

// network_provoking returns a context whose requests a stranger caused: an
// unauthenticated request to this server, as an inbox POST naming a key to
// fetch, or a lookup by a public action with no user signed in. Such requests
// draw on rate_limit_provoked.
func network_provoking(ctx context.Context) context.Context {
	return network_stranger(ctx, "")
}

// network_stranger is network_provoking for a stranger at an address, the
// request's own (rate_limit_client_ip): the requests draw on the address's
// share of the host's budget as well (network_share). Empty is a stranger of
// no known address, charged to the host's budget alone.
func network_stranger(ctx context.Context, address string) context.Context {
	return network_provoker_context(ctx, address, false)
}

// network_sender is network_stranger for one request of a sender, checked
// against what it fetches, an inbox POST or a signed GET: their share is
// spent by what does not verify, not by every lookup (network_unverified).
func network_sender(ctx context.Context, address string) context.Context {
	return network_provoker_context(ctx, address, true)
}

func network_provoker_context(ctx context.Context, address string, sender bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if ip := net.ParseIP(address); ip != nil && ip.To4() == nil {
		address = ip.Mask(net.CIDRMask(64, 128)).String() + "/64"
	}
	provoker := network_provoker{address: address}
	if sender && address != "" {
		provoker.reservation = &network_reservation{address: address, taken: map[string]int{}, charged: map[string][]string{}, verified: map[string]bool{}}
	}
	return context.WithValue(ctx, network_provoked_key{}, provoker)
}

// A network_provoker is who caused a context's requests: a stranger, at an
// address where it is known, and for a sender's request what it has taken of
// the address's share.
type network_provoker struct {
	address     string
	reservation *network_reservation
}

// network_provoker_of is who caused a context's requests, and whether a
// stranger did.
func network_provoker_of(ctx context.Context) (network_provoker, bool) {
	if ctx == nil {
		return network_provoker{}, false
	}
	provoker, provoked := ctx.Value(network_provoked_key{}).(network_provoker)
	return provoker, provoked
}

// network_provoked says whether a context's requests are a stranger's doing.
func network_provoked(ctx context.Context) bool {
	_, provoked := network_provoked_by(ctx)
	return provoked
}

// network_provoked_by is the address of the stranger whose doing a context's
// requests are, empty where it is not known, and whether they are a
// stranger's at all.
func network_provoked_by(ctx context.Context) (string, bool) {
	provoker, provoked := network_provoker_of(ctx)
	return provoker.address, provoked
}

// network_timeout bounds one request to another server.
const network_timeout = 30 * time.Second

// block_domain_re is the shape of a blocked domain: lowercase labels, two or
// more.
var block_domain_re = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)

// networks_database opens the server-wide networks database: what every
// network keeps that is looked up across users, the queues, and the server's
// own state, which networks_create lays with federation_create's tables and
// xmpp_tables'. What belongs to one user is in their own networks.db,
// db_user(user, "networks"), which networks_upgrade_1 lays.
func networks_database() *DB {
	return db_open("db/networks.db")
}

// networks_create lays the server-wide networks database, for db_create and
// db_upgrade_18: the delivery queue (whose rows carry, in address, the actor
// they are for where its inbox was not known when queued, and on XMPP the
// contact a subscription change is for, xmpp_subscription_send), the hosts it has
// learned about, the owner's domain blocks, Mochi's registrations as a client
// on other servers, the server's own keys as a client, and the clients
// registered to sign users in with their own tokens. A change here is also a
// new db_upgrade_N step; db_upgrade_18 lays its own copy of this as it was
// then (db_upgrade_18_networks).
func networks_create(db *DB) {
	db.exec("create table if not exists deliveries (id text not null primary key, user text not null, account text not null, network text not null, inbox text not null, host text not null, body text not null, attempts integer not null default 0, next integer not null, claimed integer not null default 0, created integer not null, address text not null default '')")
	db.exec("create index if not exists deliveries_next on deliveries(next)")
	db.exec("create index if not exists deliveries_host on deliveries(host)")
	db.exec("create table if not exists hosts (host text not null primary key, failures integer not null default 0, success integer not null default 0, failure integer not null default 0, next integer not null default 0, error text not null default '')")
	db.exec("create table if not exists blocks (domain text not null primary key, created integer not null)")
	// One registration a redirect: each domain the server serves has its own
	// on a server (mastodon_client), and the least recently used go past the
	// bound (mastodon_clients_trim).
	db.exec("create table if not exists clients (host text not null, network text not null, id text not null, secret text not null, redirect text not null default '', created integer not null, used integer not null default 0, primary key (host, network, redirect))")
	// The registration that issued each linked account's token, which the
	// trim keeps while an account cites it, so the token can still be revoked
	// at unlink (mastodon_issued, mastodon_unlink).
	db.exec("create table if not exists linked (user text not null, account text not null, host text not null, network text not null, client text not null, primary key (user, account))")
	db.exec("create index if not exists linked_client on linked(host, network, client)")
	db.exec("create table if not exists keys (name text not null primary key, algorithm text not null, public text not null, private text not null, created integer not null)")
	// The clients registered to sign users in, and the tokens of their own
	// (signin.go).
	db.exec("create table if not exists applications (id text not null primary key, secret text not null default '', name text not null default '', website text not null default '', redirects text not null default '[]', scopes text not null default '', network text not null, created integer not null)")
	db.exec("create table if not exists tokens (hash text not null primary key, client text not null, scopes text not null default '', created integer not null)")
	// The certificates issued for new host names, for the week's count.
	db.exec("create table if not exists certificates (host text not null, issued integer not null)")
	db.exec("create index if not exists certificates_issued on certificates(issued)")
	// The hosted accounts by permanent id, for a request that arrives with
	// no user; and what the inbox queues
	// for the apps (activitypub.go).
	db.exec("create table if not exists actors (id text not null primary key, user text not null, domain text not null, handle text not null, network text not null, created integer not null, deleted integer not null default 0, key text not null default '')")
	db.exec("create index if not exists actors_user on actors(user)")
	// By domain and handle, for the lookups of an account by its address
	// (federation_local, federation_user, xmpp_served, reports).
	db.exec("create index if not exists actors_domain on actors(domain, handle)")
	db.exec("create table if not exists inbound (id text not null primary key, user text not null, account text not null, actor text not null, type text not null, body text not null, created integer not null)")
	db.exec("create index if not exists inbound_account on inbound(account, created)")
	// The objects the inbox took for an account from someone it does not
	// follow, whose Delete names only the public (activitypub.go).
	db.exec("create table if not exists copies (object text not null, account text not null, actor text not null, created integer not null, primary key (object, account, actor))")
	db.exec("create index if not exists copies_account on copies(account)")
	db.exec("create index if not exists copies_created on copies(created)")
	// The Bluesky identities by did and the update stream (atproto.go), and
	// the identity operations waiting for the directory (plc.go).
	atproto_tables(db)
	plc_tables(db)
	// Subscriptions to web feeds and to this server's, and the mentions
	// waiting (websub.go, webmention.go).
	websub_tables(db)
	webmention_tables(db)
	// The reports for the administrators and the people the owner blocks
	// (reports.go).
	report_tables(db)
	// The image store's uploads (lemmy_server.go).
	lemmy_tables(db)
	// Who follows whom across users, for the shared inbox (activitypub.go).
	follows_tables(db)
}

var networks_keys_lock sync.Mutex

// networks_key is one of the server's own keys by name, made on first use with
// the algorithm given and kept in networks.db: the private half, PEM.
func networks_key(name string, algorithm string) string {
	networks_keys_lock.Lock()
	defer networks_keys_lock.Unlock()
	db := db_open("db/networks.db")
	if row, _ := db.row("select private from keys where name=?", name); row != nil {
		return row_string(row, "private")
	}
	public, private, err := key_generate(algorithm)
	if err != nil {
		warn("Cannot make the %s key: %v", name, err)
		return ""
	}
	db.exec("insert into keys (name, algorithm, public, private, created) values (?, ?, ?, ?, ?)", name, algorithm, public, private, now())
	return private
}

// A host_refusal is why the host policy refused a host: the network is off, or
// the owner or the user blocks the host.
type host_refusal struct {
	Host   string
	Reason string
	Off    bool
}

func (e *host_refusal) Error() string {
	return e.Reason
}

// host_allowed says whether this server may contact host on a network for a
// user: the network is on, and neither the owner nor the user blocks the host
// or a domain above it. The network is empty for a lookup any network makes, the
// user nil for a request on the server's own behalf.
func host_allowed(user *User, network string, host string) error {
	host = url_host(host)
	if host == "" {
		return &host_refusal{Host: host, Reason: "no host"}
	}
	if network != "" && !network_enabled(network) {
		return &host_refusal{Host: host, Reason: network + " is off", Off: true}
	}
	if blocked_by(db_open("db/networks.db"), host) {
		return &host_refusal{Host: host, Reason: host + " is blocked on this server"}
	}
	if user != nil && blocked_by(db_user_brief(user, "user"), host) {
		return &host_refusal{Host: host, Reason: host + " is blocked"}
	}
	return nil
}

// blocked_by says whether a blocks table names host or a domain above it.
func blocked_by(db *DB, host string) bool {
	for h := host; h != ""; {
		if found, _ := db.exists("select 1 from blocks where domain=?", h); found {
			return true
		}
		i := strings.IndexByte(h, '.')
		if i < 0 {
			return false
		}
		h = h[i+1:]
	}
	return false
}

// network_base is the address a host is reached at: https, or http for a
// loopback host where the development switch admits private addresses, so a
// server on this machine can stand in for a remote one under test.
func network_base(host string) string {
	if url_allow_private {
		name := host
		if h, _, err := net.SplitHostPort(host); err == nil {
			name = h
		}
		if name == "127.0.0.1" || name == "localhost" || name == "::1" {
			return "http://" + host
		}
	}
	return network_scheme + host
}

// network_target checks one URL against the host policy: HTTPS, not the cloud
// metadata service, and host_allowed.
func network_target(user *User, network string, u *url.URL) error {
	if url_is_cloud_metadata(u.String()) {
		return &host_refusal{Host: u.Hostname(), Reason: "blocked outbound request to the cloud metadata service"}
	}
	if u.Scheme != "https" && !url_allow_private {
		return &host_refusal{Host: u.Hostname(), Reason: u.String() + " is not https"}
	}
	return host_allowed(user, network, u.Hostname())
}

// network_request sends a request to another server for a user under the host
// policy: network_target on the request and on each redirect, up to redirects
// of them, the limiter per host, and the private-address check in the dialer on
// every hop. The user may be nil; a *host_refusal or a *RateLimitError says why
// a request was not made.
func network_request(ctx context.Context, user *User, network string, r *http.Request, redirects int) (*http.Response, error) {
	return network_send(ctx, user, network, url_host(r.URL.Hostname()), r, redirects)
}

// network_send is network_request with the limiter's key given: a linked
// account's requests count against a budget of their own on its server, which
// is how that server limits them, rather than the host's; and requests a
// stranger caused (network_provoked) against a smaller one of their own. Each
// redirect followed is a request too, charged as one: to the same key on the
// same host, though a sender's share is not taken again for the fetch it
// admitted (network_admit), and to another host's own budget there. A context
// with a deadline bounds the request instead of network_timeout.
func network_send(ctx context.Context, user *User, network string, key string, r *http.Request, redirects int) (*http.Response, error) {
	if err := network_target(user, network, r.URL); err != nil {
		return nil, err
	}
	host := url_host(r.URL.Hostname())
	if err := network_admit(ctx, host, key, 0); err != nil {
		return nil, err
	}
	if r.Header.Get("User-Agent") == "" {
		r.Header.Set("User-Agent", "Mochi/"+build_version)
	}
	client := &http.Client{Timeout: network_timeout, Transport: url_transport}
	if _, bounded := ctx.Deadline(); bounded {
		client.Timeout = 0
	}
	hops := 0
	client.CheckRedirect = func(request *http.Request, via []*http.Request) error {
		if len(via) >= redirects {
			return fmt.Errorf("too many redirects")
		}
		// A signature names its host and who made it: one host's never goes
		// on to another, which would learn whose request it was.
		if request.URL.Host != via[0].URL.Host {
			request.Header.Del("Signature")
			request.Header.Del("Signature-Input")
		}
		if err := network_target(user, network, request.URL); err != nil {
			return err
		}
		hop := url_host(request.URL.Hostname())
		if hop == host {
			hops++
			return network_admit(ctx, hop, key, hops)
		}
		return network_admit(ctx, hop, hop, 0)
	}
	return client.Do(r)
}

// network_admit charges one request to host under the limiter's key, or
// refuses it with a *RateLimitError. The limiter spares other servers; a
// verified domain of this server's own is none, and a community and its
// members here talk through it. A stranger at a known address spends their
// own share first, so one refused there leaves the host's budget as it was;
// a sender's request takes a unit of it, given back where the host's budget
// refuses the request after all, or the request verifies as the host's own;
// one verified as the host's own is charged to the server's own budget for
// the host, and what it spent of the strangers' before it verified moves
// there too (network_reservation.verify).
// A redirect on the host a fetch was admitted to, the fetch's hop-th there
// (zero for the fetch's own request), takes its unit of a sender's share as
// network_reservation.hop does, and is charged to the host's budget as any
// request is.
func network_admit(ctx context.Context, host string, key string, hop int) error {
	if domain_served(host) {
		return nil
	}
	own, owned := rate_limit_host, "requests per minute to "+host
	limiter, base, what := own, key, owned
	provoker, provoked := network_provoker_of(ctx)
	address := provoker.address
	if provoked {
		limiter, key, what = rate_limit_provoked, key+"|provoked", "requests per minute others caused to "+host
	}
	held, verified := false, false
	var err error
	switch share := key + "|" + address; {
	case !provoked || address == "":
	case provoker.reservation != nil && hop > 0:
		if held, err = provoker.reservation.hop(host, hop <= network_hop_allowance); err != nil {
			return err
		}
		verified = !held
	case provoker.reservation != nil:
		if held, err = provoker.reservation.take(ctx, host); err != nil {
			return err
		}
		verified = !held
	case !limiter.admit(share, network_share):
		return &RateLimitError{Retry: limiter.retry(share), detail: strconv.Itoa(network_share) + " requests per minute " + address + " caused to " + host}
	}
	// A sender's request verified as the host's own server is charged to
	// the server's own budget for the host, not the strangers': what
	// strangers spend never holds back the host's own deliveries.
	if verified {
		limiter, key, what = own, base, owned
	}
	if !limiter.allow(key) {
		if held {
			provoker.reservation.give(host)
		}
		return rate_limit_refuse(limiter, key, what)
	}
	if held {
		provoker.reservation.charge(host, key)
	}
	return nil
}

// === Domain blocks ===

var api_account_block = sls.FromStringDict(sl.String("mochi.account.block"), sl.StringDict{
	"add":    sl.NewBuiltin("mochi.account.block.add", api_account_block_add),
	"list":   sl.NewBuiltin("mochi.account.block.list", api_account_block_list),
	"remove": sl.NewBuiltin("mochi.account.block.remove", api_account_block_remove),
})

var api_server_block = sls.FromStringDict(sl.String("mochi.server.block"), sl.StringDict{
	"add":    sl.NewBuiltin("mochi.server.block.add", api_server_block_add),
	"check":  sl.NewBuiltin("mochi.server.block.check", api_server_block_check),
	"list":   sl.NewBuiltin("mochi.server.block.list", api_server_block_list),
	"remove": sl.NewBuiltin("mochi.server.block.remove", api_server_block_remove),
})

// blocks_list reads a blocks table, oldest first.
func blocks_list(db *DB) []map[string]any {
	rows, _ := db.rows("select domain, created from blocks order by created")
	if rows == nil {
		rows = []map[string]any{}
	}
	return rows
}

// block_add adds a domain to a blocks table. What is neither a domain nor a
// person's address is refused in the user's words, since they typed it.
func block_add(db *DB, domain string) error {
	domain = strings.ToLower(strings.TrimSpace(domain))
	if !block_domain_re.MatchString(domain) {
		return refuse(http.StatusBadRequest, "errors.block_invalid", nil)
	}
	db.exec("insert or ignore into blocks (domain, created) values (?, ?)", domain, now())
	return nil
}

// block_remove removes a domain from a blocks table.
func block_remove(db *DB, domain string) {
	db.exec("delete from blocks where domain=?", strings.ToLower(strings.TrimSpace(domain)))
}

// block_call checks a block API's permission and returns the caller.
func block_call(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, permission string, syntax string) (*User, string, error) {
	domain := ""
	if syntax == "" {
		if len(args) != 0 {
			return nil, "", fmt.Errorf("syntax: no arguments")
		}
	} else {
		if len(args) != 1 {
			return nil, "", fmt.Errorf("syntax: %s", syntax)
		}
		ok := false
		if domain, ok = sl.AsString(args[0]); !ok || domain == "" {
			return nil, "", fmt.Errorf("invalid domain")
		}
	}
	if err := require_permission(t, fn, permission); err != nil {
		return nil, "", err
	}
	user := principal_caller(t)
	if user == nil {
		return nil, "", fmt.Errorf("no user")
	}
	return user, domain, nil
}

// mochi.account.block.list() -> list: What the user has blocked: domains, each
// with the domain and when, then people, each with the person's id and when.
// No account of the user sends to, follows on or fetches from a blocked domain
// or one under it, whatever an app is granted; a blocked person's activities
// are taken and dropped, and they are no longer a follower.
func api_account_block_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, _, err := block_call(t, fn, args, "accounts/read", "")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	db := db_user(user, "user")
	defer db.close()
	return sl_encode(append(blocks_list(db), actor_list(db, "blocked")...)), nil
}

// mochi.account.block.add(target) -> None: Block a domain, or a person by their
// id on their network, for the user.
func api_account_block_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, target, err := block_call(t, fn, args, "accounts/write", "<target: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if actor, ok := actor_target(target); ok {
		blocked_add(user, actor)
		return sl.None, nil
	}
	if err := block_add(db_user_brief(user, "user"), target); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// mochi.account.block.remove(target) -> None: Unblock a domain or a person for
// the user.
func api_account_block_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, target, err := block_call(t, fn, args, "accounts/write", "<target: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	db := db_user(user, "user")
	defer db.close()
	if actor, ok := actor_target(target); ok {
		blocked_remove(user, actor)
		return sl.None, nil
	}
	// A block of a person kept in a form actor_target refuses, as one a
	// client interface made may be, is removed as given; the target may
	// still be a domain.
	blocked_remove(user, strings.TrimSpace(target))
	block_remove(db, target)
	return sl.None, nil
}

// mochi.server.block.list() -> list: What the owner has blocked for the whole
// server: domains, each with the domain and when, then people, each with the
// person's id and when. No account on this server sends to, follows on or
// fetches from a blocked domain or one under it; a blocked person's
// activities, events and stanzas are taken and dropped, and they are no longer
// anyone's follower.
func api_server_block_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if _, _, err := block_call(t, fn, args, "server/read", ""); err != nil {
		return sl_error(fn, "%v", err)
	}
	db := networks_database()
	people, _ := db.rows("select actor, created, name, address from blocked order by created")
	if people == nil {
		people = []map[string]any{}
	}
	return sl_encode(append(blocks_list(db), people...)), nil
}

// mochi.server.key.replace(domain) -> string: Replace the Matrix signing key of one of the server's domains and return the new key's id. The old key is published among the domain's old keys, so what it signed stays verifiable. Requires settings/write
func api_server_key_replace(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	_, domain, err := block_call(t, fn, args, "settings/write", "<domain: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	key, err := federation_key_replace(domain)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.String(key), nil
}

// mochi.server.block.check(target) -> string: Whether the owner can block a target: "" if so, "invalid" for neither a domain nor a person on a network, "local" for a person or a domain of this server's own. Requires server/read
func api_server_block_check(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	_, target, err := block_call(t, fn, args, "server/read", "<target: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.String(block_refusal(target)), nil
}

// mochi.server.block.add(target, name="", address="") -> None: Block a domain for the whole server,
// or a person by their id on their network: a fediverse id, a Bluesky did, a
// Matrix user id or an XMPP address as xmpp:name@host. A person of this
// server's own is suspended instead. A person's name and address, as the
// caller knows them (a report names both), are kept with the block and listed
// with it by mochi.server.block.list, so the block need not be shown by its id.
func api_server_block_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var name, address string
	for _, kv := range kwargs {
		key, _ := sl.AsString(kv[0])
		value, ok := sl.AsString(kv[1])
		if !ok || (value != "" && !valid(value, "line")) {
			return sl_error(fn, "invalid %s", key)
		}
		switch key {
		case "name":
			name = value
		case "address":
			address = value
		default:
			return sl_error(fn, "unknown parameter %q", key)
		}
	}
	_, target, err := block_call(t, fn, args, "settings/write", "<target: string>, [name: string], [address: string]")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if actor, ok := block_target(target); ok {
		if err := server_blocked_add(actor, name, address); err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl.None, nil
	}
	if block_refusal(target) == "local" {
		return sl_error(fn, "a domain of this server's own is not blocked")
	}
	if err := block_add(networks_database(), target); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// mochi.server.block.remove(target) -> None: Unblock a domain or a person for
// the whole server.
func api_server_block_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	_, target, err := block_call(t, fn, args, "settings/write", "<target: string>")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	db := networks_database()
	if actor, ok := block_target(target); ok {
		db.exec("delete from blocked where actor=?", actor)
		return sl.None, nil
	}
	block_remove(db, target)
	return sl.None, nil
}
