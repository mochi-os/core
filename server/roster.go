// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP rosters
//
// A hosted XMPP account's roster is its contacts on XMPP, each with the state
// of the presence subscriptions between them (RFC 6121): whether the account
// sees the contact's presence (to), the contact the account's (from), both or
// neither, and the requests waiting either way. Requests and answers come
// from the account's clients, from other servers, and from people, where an
// XMPP contact is invited and accepted as a friend is; people is told of each
// change through xmpp/roster, so a request shows among its invitations.
//
// The user's Mochi friends who have an XMPP address - an account on this
// server, or one on their contact card - are on the roster too, both ways,
// for as long as they are friends.

package main

import (
	"fmt"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"mellium.im/xmpp/jid"
)

// An xmpp_item is one of an account's contacts on XMPP.
type xmpp_item struct {
	address      string
	name         string
	subscription string
	ask          bool
	pending      bool
	listed       bool
	friend       bool
}

// xmpp_rows reads an account's stored contacts.
func xmpp_rows(a *xmpp_account) map[string]*xmpp_item {
	rows, _ := db_user_brief(a.user, "networks").rows("select * from roster where account=?", a.id)
	out := map[string]*xmpp_item{}
	for _, row := range rows {
		out[row_string(row, "address")] = xmpp_item_of(row)
	}
	return out
}

// xmpp_row reads one of an account's stored contacts by address, or nil.
func xmpp_row(a *xmpp_account, address string) *xmpp_item {
	row, _ := db_user_brief(a.user, "networks").row("select * from roster where account=? and address=?", a.id, address)
	if row == nil {
		return nil
	}
	return xmpp_item_of(row)
}

// xmpp_item_of is a stored contact as its row holds it.
func xmpp_item_of(row map[string]any) *xmpp_item {
	return &xmpp_item{
		address:      row_string(row, "address"),
		name:         row_string(row, "name"),
		subscription: row_string(row, "subscription"),
		ask:          row_int(row, "ask") == 1,
		pending:      row_int(row, "pending") == 1,
		listed:       row_int(row, "listed") == 1,
	}
}

// xmpp_roster lists an account's contacts: those stored, and its user's
// friends with an XMPP address, who see each other's presence.
func xmpp_roster(a *xmpp_account) []*xmpp_item {
	items := xmpp_rows(a)
	for address, name := range xmpp_friends(a) {
		item := items[address]
		if item == nil {
			item = &xmpp_item{address: address, name: name}
			items[address] = item
		}
		if item.name == "" {
			item.name = name
		}
		item.subscription, item.friend, item.listed = "both", true, true
	}
	out := make([]*xmpp_item, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out
}

// xmpp_roster_item is one contact of an account's by address, or nil.
func xmpp_roster_item(a *xmpp_account, address string) *xmpp_item {
	address = strings.ToLower(address)
	item := xmpp_row(a, address)
	if name, friend := xmpp_friends(a)[address]; friend {
		if item == nil {
			item = &xmpp_item{address: address, name: name}
		}
		item.subscription, item.friend, item.listed = "both", true, true
	}
	return item
}

// xmpp_roster_save stores a contact, or forgets it once nothing is left
// between them and it is not on the roster.
func xmpp_roster_save(a *xmpp_account, item *xmpp_item) {
	db := db_user(a.user, "networks")
	defer db.close()
	if item.subscription == "none" && !item.ask && !item.pending && !item.listed {
		db.exec("delete from roster where account=? and address=?", a.id, item.address)
		return
	}
	db.exec("insert into roster (account, address, name, subscription, ask, pending, listed, created, updated) values (?, ?, ?, ?, ?, ?, ?, ?, ?) on conflict(account, address) do update set name=excluded.name, subscription=excluded.subscription, ask=excluded.ask, pending=excluded.pending, listed=excluded.listed, updated=excluded.updated",
		a.id, item.address, item.name, item.subscription, xmpp_flag(item.ask), xmpp_flag(item.pending), xmpp_flag(item.listed), now(), now())
}

func xmpp_flag(on bool) int {
	if on {
		return 1
	}
	return 0
}

// xmpp_item_text writes a contact as a roster item.
func xmpp_item_text(item *xmpp_item) string {
	text := `<item jid="` + xmpp_escape(item.address) + `" subscription="` + item.subscription + `"`
	if item.name != "" {
		text += ` name="` + xmpp_escape(item.name) + `"`
	}
	if item.ask {
		text += ` ask="subscribe"`
	}
	return text + `/>`
}

// xmpp_item_shown reports whether a contact is on the roster a client sees: one
// added, a friend, or one with a subscription either way or asked for.
func xmpp_item_shown(item *xmpp_item) bool {
	return item.listed || item.friend || item.subscription != "none" || item.ask
}

// xmpp_roster_push tells each of an account's clients of a contact changed,
// or removed where it is no longer on the roster.
func xmpp_roster_push(a *xmpp_account, address string) {
	item := xmpp_roster_item(a, address)
	text := `<item jid="` + xmpp_escape(address) + `" subscription="remove"/>`
	if item != nil && xmpp_item_shown(item) {
		text = xmpp_item_text(item)
	}
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.send(xmpp_make("iq", `<query xmlns="`+xmpp_ns_roster+`">`+text+`</query>`, "type", "set", "id", "push-"+uid(), "to", r.full.String()).text(xmpp_ns_client))
	}
}

// xmpp_roster_iq answers a client asking for the roster, or adding, renaming
// or removing a contact.
func xmpp_roster_iq(a *xmpp_account, r *xmpp_resource, s *xmpp_stanza) *xmpp_stanza {
	switch s.get("type") {
	case "get":
		var items strings.Builder
		for _, item := range xmpp_roster(a) {
			if xmpp_item_shown(item) {
				items.WriteString(xmpp_item_text(item))
			}
		}
		return xmpp_result(s, `<query xmlns="`+xmpp_ns_roster+`">`+items.String()+`</query>`)
	case "set":
		var request struct {
			Items []struct {
				JID          string `xml:"jid,attr"`
				Name         string `xml:"name,attr"`
				Subscription string `xml:"subscription,attr"`
			} `xml:"query>item"`
		}
		if s.decode(&request) != nil || len(request.Items) != 1 {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		entry := request.Items[0]
		address, err := jid.Parse(entry.JID)
		if err != nil || address.Localpart() == "" || address.Resourcepart() != "" {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		if address.Bare().Equal(a.address) {
			return xmpp_failure(s, "not-allowed", "cancel", "")
		}
		bare := strings.ToLower(address.String())
		item := xmpp_roster_item(a, bare)
		if entry.Subscription == "remove" {
			if item != nil && item.friend {
				return xmpp_failure(s, "not-allowed", "cancel", "")
			}
			xmpp_roster_remove(a, address)
			return xmpp_result(s, "")
		}
		if item == nil {
			item = &xmpp_item{address: bare, subscription: "none"}
		}
		item.name, item.listed = text_cut(strings.TrimSpace(entry.Name), 200), true
		xmpp_roster_save(a, item)
		xmpp_roster_push(a, bare)
		return xmpp_result(s, "")
	}
	return xmpp_failure(s, "bad-request", "modify", "")
}

// xmpp_roster_remove ends everything between an account and a contact: the
// subscriptions either way, or the requests, and takes it off the roster.
func xmpp_roster_remove(a *xmpp_account, contact jid.JID) {
	contact = contact.Bare()
	address := strings.ToLower(contact.String())
	item := xmpp_rows(a)[address]
	if item == nil {
		return
	}
	if item.subscription == "to" || item.subscription == "both" || item.ask {
		xmpp_subscription_send(a, "unsubscribe", contact)
	}
	if item.subscription == "from" || item.subscription == "both" || item.pending {
		xmpp_subscription_send(a, "unsubscribed", contact)
		xmpp_presence_withdraw(a, contact)
	}
	db_user_brief(a.user, "networks").exec("delete from roster where account=? and address=?", a.id, address)
	xmpp_roster_push(a, address)
	xmpp_people(a, address, "remove")
}

// xmpp_subscription_send tells a contact of a change to the subscription
// between them. A contact here is told at once. One on another server is told
// through the delivery queue, which sends the change, pings that server over
// the same link, and keeps the change until the ping is answered: a link that
// is down, or one that drops what was written to it, loses it otherwise for
// good, and the two servers go on disagreeing. A later change to the same side
// of the subscription replaces one still waiting; the row's inbox names the
// contact and the side, "#to" for the account's view of the contact and
// "#from" for the contact's view of the account. Its host is the contact's
// domain under "xmpp:", so a server failing on XMPP is not counted against
// the same domain's fediverse deliveries, or the other way round.
func xmpp_subscription_send(a *xmpp_account, kind string, contact jid.JID) {
	contact = contact.Bare()
	if xmpp_local(contact.Domainpart()) {
		xmpp_route(xmpp_make("presence", "", "type", kind), a.address, contact)
		return
	}
	side := "to"
	if kind == "subscribed" || kind == "unsubscribed" {
		side = "from"
	}
	address := strings.ToLower(contact.String())
	inbox := "xmpp:" + address + "#" + side
	host := "xmpp:" + strings.ToLower(contact.Domainpart())
	body := xmpp_make("presence", "", "type", kind, "from", a.address.String(), "to", address).text(xmpp_ns_server)
	db := networks_database()
	db.exec("delete from deliveries where network='xmpp' and account=? and inbox=?", a.id, inbox)
	db.exec("insert into deliveries (id, user, account, network, inbox, host, body, next, created, address) values (?, ?, ?, 'xmpp', ?, ?, ?, ?, ?, ?)", uid(), a.user.UID, a.id, inbox, host, body, delivery_held(db, host), now(), address)
	delivery_wake()
}

// xmpp_presence_send sends a contact the account's presence: each client's
// and Mochi's.
func xmpp_presence_send(a *xmpp_account, contact jid.JID) {
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		available, inner := r.available, r.presence
		r.lock.Unlock()
		if available {
			xmpp_route(xmpp_make("presence", inner), r.full, contact)
		}
	}
	if inner, shown := xmpp_mochi_presence(a); shown {
		xmpp_route(xmpp_make("presence", inner), a.mochi(), contact)
	}
}

// xmpp_presence_withdraw tells a contact no longer allowed to see the
// account's presence that each of its resources is unavailable.
func xmpp_presence_withdraw(a *xmpp_account, contact jid.JID) {
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		available := r.available
		r.lock.Unlock()
		if available {
			xmpp_route(xmpp_make("presence", "", "type", "unavailable"), r.full, contact)
		}
	}
	if _, shown := xmpp_mochi_presence(a); shown {
		xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.mochi(), contact)
	}
}

// xmpp_subscription_out takes the account's own subscription request or
// answer to a contact: the roster changed as it makes it, the contact told,
// and on approving, sent the account's presence.
func xmpp_subscription_out(a *xmpp_account, kind string, contact jid.JID) {
	contact = contact.Bare()
	if contact.Localpart() == "" || contact.Equal(a.address) || xmpp_blocked(a.user, contact) {
		return
	}
	address := strings.ToLower(contact.String())
	item := xmpp_rows(a)[address]
	if item == nil {
		item = &xmpp_item{address: address, subscription: "none"}
	}
	_, friend := xmpp_friends(a)[address]
	switch kind {
	case "subscribe":
		if item.subscription != "to" && item.subscription != "both" && !friend {
			item.ask, item.listed = true, true
		}
	case "subscribed":
		if !item.pending {
			return
		}
		item.pending, item.listed = false, true
		item.subscription = map[string]string{"none": "from", "to": "both"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "from"
		}
	case "unsubscribe":
		item.ask = false
		item.subscription = map[string]string{"to": "none", "both": "from"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "none"
		}
	case "unsubscribed":
		item.pending = false
		item.subscription = map[string]string{"from": "none", "both": "to"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "none"
		}
	}
	xmpp_roster_save(a, item)
	xmpp_subscription_send(a, kind, contact)
	switch kind {
	case "subscribed":
		// A contact on another server is sent the presence once the approval
		// has reached it (delivery_xmpp).
		if xmpp_local(contact.Domainpart()) {
			xmpp_presence_send(a, contact)
		}
	case "unsubscribed":
		xmpp_presence_withdraw(a, contact)
	}
	xmpp_roster_push(a, address)
	xmpp_people(a, address, "")
}

// The most subscription requests an account keeps waiting for the user, the
// most of them the people of one domain may hold, how long one waits before
// it goes, how many one sender may ask of the accounts here in a minute, and,
// behind that, how many all of one domain may.
var (
	xmpp_pending_maximum           = 100
	xmpp_pending_share             = 5
	xmpp_pending_age               = int64(30 * 86400)
	rate_limit_subscription_sender = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 10, window: 60}
	rate_limit_subscription_domain = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 60, window: 60}
)

// xmpp_request_taken reports whether a subscription request from someone the
// account has nothing with is kept for the user: not past what the sender
// may ask in a minute, nor all of the sender's domain, nor past the share of
// the account's waiting requests the sender's domain may hold, nor past the
// requests the account keeps. One domain so cannot fill the account's
// requests and keep everyone else's out: where they are full, a sender of a
// domain holding none is taken, the oldest request of a stranger of a domain
// holding more than one giving way.
func xmpp_request_taken(a *xmpp_account, contact jid.JID) bool {
	domain := strings.ToLower(contact.Domainpart())
	if !rate_limit_subscription_sender.allow(strings.ToLower(contact.Bare().String())) || !rate_limit_subscription_domain.allow(domain) {
		debug("XMPP subscription request from %s to %s refused: %s asks too often", contact, a.address, contact)
		return false
	}
	db := db_user(a.user, "networks")
	if db == nil {
		return false
	}
	defer db.close()
	// An address's domain is what follows its @, or the whole of one with
	// none.
	rows, err := db.rows("select substr(address, instr(address, '@') + 1) as domain, count(*) as count from roster where account=? and pending=1 group by 1", a.id)
	if err != nil {
		warn("XMPP subscription request from %s to %s refused: the requests waiting not read: %v", contact, a.address, err)
		return false
	}
	total, held := int64(0), int64(0)
	for _, row := range rows {
		total += row_int(row, "count")
		if row_string(row, "domain") == domain {
			held = row_int(row, "count")
		}
	}
	if held >= int64(xmpp_pending_share) {
		debug("XMPP subscription request from %s to %s refused: as many from %s wait as may", contact, a.address, domain)
		return false
	}
	if total < int64(xmpp_pending_maximum) {
		return true
	}
	if held > 0 {
		debug("XMPP subscription request from %s to %s refused: as many wait as may", contact, a.address)
		return false
	}
	row, err := db.row("select address from roster where account=? and pending=1 and subscription='none' and ask=0 and listed=0 and substr(address, instr(address, '@') + 1) in (select substr(address, instr(address, '@') + 1) from roster where account=? and pending=1 group by 1 having count(*) > 1) order by created, rowid limit 1", a.id, a.id)
	if err != nil || row == nil {
		debug("XMPP subscription request from %s to %s refused: as many wait as may, and none can give way", contact, a.address)
		return false
	}
	address := row_string(row, "address")
	if err := db.exec_e("delete from roster where account=? and address=? and pending=1 and subscription='none' and ask=0 and listed=0", a.id, address); err != nil {
		warn("XMPP subscription request from %s to %s refused: the request from %s not dropped for it: %v", contact, a.address, address, err)
		return false
	}
	debug("XMPP subscription request from %s to %s gives way to one from %s", address, a.address, contact)
	xmpp_people(a, address, "")
	return true
}

// xmpp_subscription_in takes a contact's subscription request or answer: a
// request from someone already allowed is approved at once, else it waits
// for the user in their clients and in people where it is taken, and is
// refused where not; an answer settles the account's own request, and an end
// takes the subscription away.
func xmpp_subscription_in(a *xmpp_account, kind string, contact jid.JID, s *xmpp_stanza) {
	address := strings.ToLower(contact.String())
	item := xmpp_row(a, address)
	_, friend := xmpp_friends(a)[address]
	var request struct {
		Nick string `xml:"http://jabber.org/protocol/nick nick"`
	}
	s.decode(&request)
	text := xmpp_make("presence", s.inner, "type", kind, "from", address, "to", a.address.String()).text(xmpp_ns_client)
	event := ""
	switch kind {
	case "subscribe":
		if friend || (item != nil && (item.subscription == "from" || item.subscription == "both")) {
			xmpp_subscription_send(a, "subscribed", contact)
			if xmpp_local(contact.Domainpart()) {
				xmpp_presence_send(a, contact)
			}
			return
		}
		if item == nil || !item.pending {
			// Refused for now, not denied: the sender may ask again later.
			if !xmpp_request_taken(a, contact) {
				xmpp_route(xmpp_make("presence", `<error type="wait"><resource-constraint xmlns="`+xmpp_ns_stanzas+`"/></error>`, "type", "error"), a.address, contact)
				return
			}
		} else if !rate_limit_subscription_sender.allow(address) {
			// The same request again, faster than a person would ask it.
			return
		}
		if item == nil {
			item = &xmpp_item{address: address, subscription: "none"}
		}
		fresh := !item.pending
		item.pending = true
		if nick := strings.TrimSpace(request.Nick); nick != "" && item.name == "" && len(nick) <= 200 {
			item.name = nick
		}
		xmpp_roster_save(a, item)
		xmpp_resources_deliver(a, a.address, text, false)
		if !fresh {
			return
		}
		event = "invite"
	case "subscribed":
		if item == nil || !item.ask {
			return
		}
		item.ask, item.listed = false, true
		item.subscription = map[string]string{"none": "to", "from": "both"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "to"
		}
		event = "accept"
	case "unsubscribe":
		if item == nil || (item.subscription != "from" && item.subscription != "both" && !item.pending) {
			return
		}
		item.pending = false
		item.subscription = map[string]string{"from": "none", "both": "to"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "none"
		}
		event = "remove"
	case "unsubscribed":
		if item == nil || (item.subscription != "to" && item.subscription != "both" && !item.ask) {
			return
		}
		item.ask = false
		item.subscription = map[string]string{"to": "none", "both": "from"}[item.subscription]
		if item.subscription == "" {
			item.subscription = "none"
		}
		event = "remove"
		xmpp_contact_presence(a, contact, true, "", "")
	}
	xmpp_roster_save(a, item)
	if kind != "subscribe" {
		xmpp_resources_deliver(a, a.address, text, false)
	}
	xmpp_roster_push(a, address)
	xmpp_people(a, address, event)
}

// xmpp_pending_expire drops the subscription requests that have waited
// longer than any is kept, from someone the account has nothing else with,
// telling people of each. A database that cannot be opened, read or written
// is passed over for this pass, with what is not dropped kept.
func xmpp_pending_expire(a *xmpp_account) {
	db := db_user(a.user, "networks")
	defer db.close()
	if db == nil {
		return
	}
	rows, err := db.rows("select address from roster where account=? and pending=1 and subscription='none' and ask=0 and listed=0 and created<?", a.id, now()-xmpp_pending_age)
	if err != nil {
		warn("XMPP %s: expired subscription requests not read: %v", a.address, err)
		return
	}
	for _, row := range rows {
		address := row_string(row, "address")
		if err := db.exec_e("delete from roster where account=? and address=? and pending=1 and subscription='none' and ask=0 and listed=0", a.id, address); err != nil {
			warn("XMPP %s: expired subscription request from %s not dropped: %v", a.address, address, err)
			return
		}
		xmpp_people(a, address, "")
	}
}

// xmpp_people tells the contacts service's app (People), through its
// xmpp/roster, of a contact as it now stands, and what just happened: an
// invitation, an acceptance, a removal, or nothing to tell the user of. It is
// told in order with what the account hears.
func xmpp_people(a *xmpp_account, address string, event string) {
	identity := a.user.identity()
	if identity == nil {
		return
	}
	args := Map{"identity": identity.ID, "account": a.id, "address": address, "name": "", "subscription": "none", "ask": false, "pending": false, "event": event}
	if item := xmpp_roster_item(a, address); item != nil {
		args["name"], args["subscription"], args["ask"], args["pending"] = item.name, item.subscription, item.ask, item.pending
	}
	user := a.user
	xmpp_queue(user, func() {
		app := app_for_function(user, "xmpp/roster")
		if app == nil {
			return
		}
		if _, err := activitypub_call(user, app, "xmpp/roster", args); err != nil {
			info("XMPP roster of %s: %s did not take %s: %v", a.id, app.id, address, err)
		}
	})
}

// === Friends ===

type xmpp_friend_list struct {
	addresses map[string]string
	until     time.Time
}

// Each account's friends with an XMPP address, by address, for five minutes
// or until the user's contacts change.
var (
	xmpp_friend_lists      = map[string]xmpp_friend_list{}
	xmpp_friend_lists_lock sync.Mutex
)

// xmpp_friends is an account's user's friends with an XMPP address, by
// address with their name: an address on the friend's contact card, else the
// friend's hosted XMPP account where they are on this server.
func xmpp_friends(a *xmpp_account) map[string]string {
	xmpp_friend_lists_lock.Lock()
	cached, found := xmpp_friend_lists[a.id]
	xmpp_friend_lists_lock.Unlock()
	if found && time.Now().Before(cached.until) {
		return cached.addresses
	}
	out := map[string]string{}
	// The friends service's app (People) keeps the user's friends.
	var list []any
	if identity := a.user.identity(); identity != nil {
		if app := app_for_function(a.user, "xmpp/friends"); app != nil {
			result, err := activitypub_call(a.user, app, "xmpp/friends", Map{"identity": identity.ID})
			if err != nil {
				info("XMPP friends of %s: %s: %v", a.id, app.id, err)
			} else {
				list, _ = result.([]any)
			}
		}
	}
	for _, entry := range list {
		friend, _ := entry.(map[string]any)
		if friend == nil {
			continue
		}
		name, _ := friend["name"].(string)
		var addresses []string
		for _, value := range object_strings(friend["addresses"]) {
			if address, err := xmpp_address(value); err == nil {
				addresses = append(addresses, strings.ToLower(address.String()))
			}
		}
		if person, _ := friend["person"].(string); len(addresses) == 0 && person != "" {
			if local := user_by_identity(person); local != nil && local.UID != a.user.UID {
				for _, row := range accounts_hosted(local, "xmpp") {
					if hosted := xmpp_hosted_of(local, row); hosted != nil {
						addresses = append(addresses, strings.ToLower(hosted.address.String()))
					}
				}
			}
		}
		for _, address := range addresses {
			if address != strings.ToLower(a.address.String()) {
				out[address] = name
			}
		}
	}
	xmpp_friend_lists_lock.Lock()
	xmpp_friend_lists[a.id] = xmpp_friend_list{addresses: out, until: time.Now().Add(5 * time.Minute)}
	xmpp_friend_lists_lock.Unlock()
	return out
}

// xmpp_friends_changed reads a user's friends again after their contacts
// changed, telling each account's clients of the contacts that came or went.
func xmpp_friends_changed(user *User) {
	if !network_enabled("xmpp") {
		return
	}
	for _, row := range accounts_hosted(user, "xmpp") {
		a := xmpp_hosted_of(user, row)
		if a == nil {
			continue
		}
		xmpp_friend_lists_lock.Lock()
		before := xmpp_friend_lists[a.id].addresses
		delete(xmpp_friend_lists, a.id)
		xmpp_friend_lists_lock.Unlock()
		after := xmpp_friends(a)
		for address := range after {
			if _, was := before[address]; !was {
				xmpp_roster_push(a, address)
			}
		}
		for address := range before {
			if _, is := after[address]; !is {
				xmpp_roster_push(a, address)
			}
		}
	}
}

// === The queue ===

// xmpp_queue runs work for a user after what came before it, on the user's
// queue to the apps. The work is put on the queue under the lock its teller
// ends under, so a teller cannot end with it unread.
func xmpp_queue(user *User, work func()) {
	xmpp_queues_lock.Lock()
	defer xmpp_queues_lock.Unlock()
	queue := xmpp_queues[user.UID]
	if queue == nil {
		queue = make(chan xmpp_batch, 1000)
		xmpp_queues[user.UID] = queue
		go xmpp_teller(user.UID, queue, xmpp_teller_idle)
	}
	xmpp_running.Add(1)
	select {
	case queue <- xmpp_batch{work: work}:
	default:
		xmpp_running.Done()
		info("XMPP queue of %s is full; work dropped", user.UID)
	}
}

// === Functions ===

var api_account_roster = sls.FromStringDict(sl.String("mochi.account.roster"), sl.StringDict{
	"add":    sl.NewBuiltin("mochi.account.roster.add", api_account_roster_add),
	"list":   sl.NewBuiltin("mochi.account.roster.list", api_account_roster_list),
	"remove": sl.NewBuiltin("mochi.account.roster.remove", api_account_roster_remove),
})

// mochi.account.roster.list() -> dict: The user's hosted XMPP accounts and their contacts on XMPP: accounts, each {id, address}, and items, each {account, address, name, subscription, ask, pending} - subscription is none, to (the account sees their presence), from (they see the account's) or both; ask is the account's request waiting, pending theirs. Friends shown on the roster by their address are not listed. Requires roster/read
func api_account_roster_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := sl.UnpackArgs(fn.Name(), args, kwargs); err != nil {
		return nil, err
	}
	if err := require_permission(t, fn, "roster/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	accounts, items := []any{}, []any{}
	if network_enabled("xmpp") {
		for _, row := range accounts_hosted(user, "xmpp") {
			a := xmpp_hosted_of(user, row)
			if a == nil {
				continue
			}
			accounts = append(accounts, map[string]any{"id": a.id, "address": a.address.String()})
			for _, item := range xmpp_rows(a) {
				items = append(items, map[string]any{"account": a.id, "address": item.address, "name": item.name, "subscription": item.subscription, "ask": item.ask, "pending": item.pending})
			}
		}
	}
	return sl_encode(map[string]any{"accounts": accounts, "items": items}), nil
}

// roster_call resolves the account and the person a roster function names.
func roster_call(t *sl.Thread, fn *sl.Builtin, account string, address string) (*xmpp_account, jid.JID, error) {
	if err := require_permission(t, fn, "roster/write"); err != nil {
		return nil, jid.JID{}, err
	}
	user := principal_caller(t)
	if user == nil {
		return nil, jid.JID{}, fmt.Errorf("no user")
	}
	if !network_enabled("xmpp") {
		return nil, jid.JID{}, fmt.Errorf("xmpp is off")
	}
	a := xmpp_hosted_of(user, account_hosted_get(user, account))
	if a == nil {
		return nil, jid.JID{}, fmt.Errorf("no such hosted XMPP account")
	}
	contact, err := xmpp_address(address)
	if err != nil {
		return nil, jid.JID{}, err
	}
	if contact.Equal(a.address) {
		return nil, jid.JID{}, fmt.Errorf("the account itself")
	}
	return a, contact, nil
}

// mochi.account.roster.add(account, address, name="") -> None: Add a person to a hosted XMPP account's contacts by their address (name@host), named as given: their request approved where they asked, and the account's own sent, so that each sees the other's presence. Requires roster/write
func api_account_roster_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, address, name string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "address", &address, "name?", &name); err != nil {
		return nil, err
	}
	a, contact, err := roster_call(t, fn, account, address)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if xmpp_blocked(a.user, contact) {
		return sl_error(fn, "the person is blocked")
	}
	bare := strings.ToLower(contact.String())
	item := xmpp_rows(a)[bare]
	if item == nil {
		item = &xmpp_item{address: bare, subscription: "none"}
	}
	if name = strings.TrimSpace(name); name != "" {
		item.name = text_cut(name, 200)
	}
	item.listed = true
	xmpp_roster_save(a, item)
	if item.pending {
		xmpp_subscription_out(a, "subscribed", contact)
	}
	if current := xmpp_rows(a)[bare]; current == nil || (current.subscription != "to" && current.subscription != "both" && !current.ask) {
		xmpp_subscription_out(a, "subscribe", contact)
	}
	xmpp_roster_push(a, bare)
	return sl.None, nil
}

// mochi.account.roster.remove(account, address) -> None: End what a hosted XMPP account has with a person on XMPP: the subscriptions either way, a request refused or withdrawn, and the person taken off the account's contacts. Requires roster/write
func api_account_roster_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, address string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "address", &address); err != nil {
		return nil, err
	}
	a, contact, err := roster_call(t, fn, account, address)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	xmpp_roster_remove(a, contact)
	return sl.None, nil
}
