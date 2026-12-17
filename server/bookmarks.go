// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: what a hosted XMPP account publishes
//
// A hosted account's own publishing service (XEP-0163, the federation plan,
// phase 26): nodes of items it publishes, kept in the user's networks.db, each
// saying who may read it - the account alone, its contacts, or anyone - and
// how many items it keeps. The account's clients are told of each item published or withdrawn.
// Its bookmarks (XEP-0402) are one such node: the rooms the account keeps,
// which Mochi's own sessions keep too, joining a room its clients bookmark to
// be joined and leaving one whose bookmark they withdraw.

package main

import (
	"slices"
	"strconv"
	"strings"

	"mellium.im/xmpp/jid"
)

const (
	xmpp_ns_pubsub       = "http://jabber.org/protocol/pubsub"
	xmpp_ns_pubsub_owner = "http://jabber.org/protocol/pubsub#owner"
	xmpp_ns_pubsub_event = "http://jabber.org/protocol/pubsub#event"
	xmpp_ns_bookmarks    = "urn:xmpp:bookmarks:1"
)

// The most items a node keeps, and the largest item.
const (
	xmpp_pep_items = 1000
	xmpp_pep_size  = 65536
)

// xmpp_pep_private are the nodes the account alone reads, and that keep as
// many items as any node may, whatever access and number of items they were
// made or set with (xmpp_node_access, xmpp_node_maximum), as their
// specifications have them: its bookmarks, as XEP-0402 keeps them and as
// XEP-0048 keeps them through PEP (XEP-0223), and what it has displayed of
// each conversation (XEP-0490), an item for each room or conversation.
var xmpp_pep_private = []string{xmpp_ns_bookmarks, "storage:bookmarks", "urn:xmpp:mds:displayed:0"}

// An xmpp_node is how a node is set up: who may read it, and how many items
// it keeps.
type xmpp_node_config struct {
	access  string
	maximum int
}

// xmpp_node_of is a node's configuration, or nil where the account has none.
func xmpp_node_of(a *xmpp_account, node string) *xmpp_node_config {
	row, _ := db_user_brief(a.user, "networks").row("select access, maximum from nodes where account=? and node=?", a.id, node)
	if row == nil {
		return nil
	}
	return &xmpp_node_config{access: row_string(row, "access"), maximum: int(row_int(row, "maximum"))}
}

// xmpp_node_access is who may read a node of the account's as its
// configuration has it, or "" where it has none. A node kept private
// (xmpp_pep_private) is read by the account alone whatever its configuration
// says - one made before such nodes were made private by default, or set
// otherwise by a publish or a configuring - as one its contacts read gives
// them its bookmarks, room passwords among them.
func xmpp_node_access(node string, config *xmpp_node_config) string {
	switch {
	case config == nil:
		return ""
	case slices.Contains(xmpp_pep_private, node):
		return "whitelist"
	}
	return config.access
}

// xmpp_node_maximum is how many items a node of the account's keeps as its
// configuration has it. A node kept private (xmpp_pep_private) keeps as many
// as any node may whatever its configuration says - one made before such
// nodes kept that many by default, which keeps one, or set otherwise by a
// publish or a configuring - as one that keeps fewer loses the account's
// other bookmarks with each publish.
func xmpp_node_maximum(node string, config *xmpp_node_config) int {
	if slices.Contains(xmpp_pep_private, node) {
		return xmpp_pep_items
	}
	return config.maximum
}

// xmpp_pep_options reads what a publish asks of its node: who may read it
// and how many items it keeps.
func xmpp_pep_options(fields map[string]string, config *xmpp_node_config) {
	if access := fields["pubsub#access_model"]; access == "open" || access == "presence" || access == "roster" || access == "whitelist" || access == "authorize" {
		config.access = access
	}
	if maximum := fields["pubsub#max_items"]; maximum == "max" {
		config.maximum = xmpp_pep_items
	} else if n, err := strconv.Atoi(maximum); err == nil && n > 0 {
		config.maximum = min(n, xmpp_pep_items)
	}
}

// xmpp_pep_publish keeps an item of a node, made where it is new with the
// options given, and tells the account's clients. A node made with no
// options asked for is read by the account's contacts and keeps one item,
// unless it is one the account alone reads, which keeps as many as any node
// may (xmpp_pep_private). Only the newest items the node keeps stay
// (xmpp_node_maximum).
func xmpp_pep_publish(a *xmpp_account, node string, item string, payload string, fields map[string]string) {
	config := xmpp_node_of(a, node)
	db := db_user(a.user, "networks")
	defer db.close()
	if config == nil {
		config = &xmpp_node_config{access: "presence", maximum: 1}
		if slices.Contains(xmpp_pep_private, node) {
			config = &xmpp_node_config{access: "whitelist", maximum: xmpp_pep_items}
		}
		xmpp_pep_options(fields, config)
		db.exec("insert into nodes (account, node, access, maximum, created) values (?, ?, ?, ?, ?)", a.id, node, config.access, config.maximum, now())
	} else if len(fields) > 0 {
		xmpp_pep_options(fields, config)
		db.exec("update nodes set access=?, maximum=? where account=? and node=?", config.access, config.maximum, a.id, node)
	}
	db.exec("insert into items (account, node, item, payload, updated) values (?, ?, ?, ?, ?) on conflict(account, node, item) do update set payload=excluded.payload, updated=excluded.updated", a.id, node, item, payload, now())
	db.exec("delete from items where account=? and node=? and rowid not in (select rowid from items where account=? and node=? order by updated desc, rowid desc limit ?)", a.id, node, a.id, node, xmpp_node_maximum(node, config))
	inner := `<items node="` + xmpp_escape(node) + `"><item id="` + xmpp_escape(item) + `">` + payload + `</item></items>`
	xmpp_pep_notify(a, inner)
	xmpp_pep_tell(a, node, config, inner)
	if node == xmpp_ns_bookmarks {
		xmpp_bookmark_published(a, item, payload)
	}
}

// xmpp_pep_retract withdraws an item of a node and tells the account's
// clients; a room's bookmark withdrawn is left (xmpp_bookmark_withdrawn).
func xmpp_pep_retract(a *xmpp_account, node string, item string) bool {
	if !xmpp_pep_remove(a, node, item) {
		return false
	}
	if node == xmpp_ns_bookmarks {
		xmpp_bookmark_withdrawn(a, item)
	}
	return true
}

// xmpp_pep_remove withdraws an item of a node and tells the account's clients
// and the contacts who may read it, and nothing more, reporting whether
// there was one.
func xmpp_pep_remove(a *xmpp_account, node string, item string) bool {
	db := db_user(a.user, "networks")
	defer db.close()
	found, _ := db.exists("select 1 from items where account=? and node=? and item=?", a.id, node, item)
	if !found {
		return false
	}
	db.exec("delete from items where account=? and node=? and item=?", a.id, node, item)
	xmpp_pep_removed(a, node, item)
	return true
}

// xmpp_pep_removed tells the account's clients, and the contacts who may
// read the node, that an item of it was withdrawn (xmpp_pep_remove).
func xmpp_pep_removed(a *xmpp_account, node string, item string) {
	inner := `<items node="` + xmpp_escape(node) + `"><retract id="` + xmpp_escape(item) + `"/></items>`
	xmpp_pep_notify(a, inner)
	xmpp_pep_tell(a, node, xmpp_node_of(a, node), inner)
}

// xmpp_pep_notify tells each of the account's clients of a change to a node.
func xmpp_pep_notify(a *xmpp_account, inner string) {
	for _, r := range xmpp_resources_of(a.address.String()) {
		r.lock.Lock()
		available := r.available
		r.lock.Unlock()
		if available {
			r.send(xmpp_make("message", `<event xmlns="`+xmpp_ns_pubsub_event+`">`+inner+`</event>`, "from", a.address.String(), "to", r.full.String(), "type", "headline", "id", uid()).text(xmpp_ns_client))
		}
	}
}

// xmpp_pep_tell tells the account's contacts of a change to a node they may
// read - an OMEMO device list or bundle above all, which their clients
// follow - as the account's own clients are told: each contact who sees the
// account's presence, at their address, which their server gives each of
// their clients. Who may read it is as xmpp_node_access has it.
func xmpp_pep_tell(a *xmpp_account, node string, config *xmpp_node_config, inner string) {
	if access := xmpp_node_access(node, config); access != "open" && access != "presence" && access != "roster" {
		return
	}
	for _, item := range xmpp_roster(a) {
		if item.subscription != "from" && item.subscription != "both" {
			continue
		}
		to, err := jid.Parse(item.address)
		if err != nil || xmpp_blocked(a.user, to) {
			continue
		}
		xmpp_route(xmpp_make("message", `<event xmlns="`+xmpp_ns_pubsub_event+`">`+inner+`</event>`, "type", "headline", "id", uid()), a.address, to)
	}
}

// An xmpp_pep_request is a request to an account's publishing service.
type xmpp_pep_request struct {
	Pubsub *struct {
		Publish *struct {
			Node string `xml:"node,attr"`
			Item *struct {
				ID    string `xml:"id,attr"`
				Inner string `xml:",innerxml"`
			} `xml:"item"`
		} `xml:"publish"`
		Options *struct {
			Fields []struct {
				Var    string   `xml:"var,attr"`
				Values []string `xml:"value"`
			} `xml:"x>field"`
		} `xml:"publish-options"`
		Items *struct {
			Node    string `xml:"node,attr"`
			Maximum string `xml:"max_items,attr"`
			Item    []struct {
				ID string `xml:"id,attr"`
			} `xml:"item"`
		} `xml:"items"`
		Retract *struct {
			Node string `xml:"node,attr"`
			Item []struct {
				ID string `xml:"id,attr"`
			} `xml:"item"`
		} `xml:"retract"`
	} `xml:"http://jabber.org/protocol/pubsub pubsub"`
	Owner *struct {
		Delete *struct {
			Node string `xml:"node,attr"`
		} `xml:"delete"`
		Configure *struct {
			Node   string `xml:"node,attr"`
			Fields []struct {
				Var    string   `xml:"var,attr"`
				Values []string `xml:"value"`
			} `xml:"x>field"`
		} `xml:"configure"`
	} `xml:"http://jabber.org/protocol/pubsub#owner pubsub"`
}

// xmpp_pep_iq answers the account's own clients: publishing, reading,
// withdrawing, configuring and deleting its nodes.
func xmpp_pep_iq(a *xmpp_account, s *xmpp_stanza) *xmpp_stanza {
	var request xmpp_pep_request
	if s.decode(&request) != nil {
		return xmpp_failure(s, "bad-request", "modify", "")
	}
	kind := s.get("type")
	db := db_user(a.user, "networks")
	defer db.close()
	switch {
	case request.Pubsub != nil && request.Pubsub.Publish != nil && kind == "set":
		p := request.Pubsub.Publish
		if p.Node == "" || len(p.Node) > 1024 || p.Item == nil {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		// The item kept to stand on its own, each element at its top naming
		// the namespace it had inside the item.
		payload, err := xmpp_fragment(strings.TrimSpace(p.Item.Inner), xmpp_ns_pubsub)
		if err != nil {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		if len(payload) > xmpp_pep_size {
			return xmpp_failure(s, "not-acceptable", "modify", "")
		}
		if _, err := xmpp_parse(payload); err != nil {
			return xmpp_failure(s, "bad-request", "modify", "")
		}
		item := p.Item.ID
		if item == "" {
			item = uid()
		}
		fields := map[string]string{}
		if o := request.Pubsub.Options; o != nil {
			for _, f := range o.Fields {
				if len(f.Values) > 0 {
					fields[f.Var] = strings.TrimSpace(f.Values[0])
				}
			}
		}
		xmpp_pep_publish(a, p.Node, item, payload, fields)
		return xmpp_result(s, `<pubsub xmlns="`+xmpp_ns_pubsub+`"><publish node="`+xmpp_escape(p.Node)+`"><item id="`+xmpp_escape(item)+`"/></publish></pubsub>`)
	case request.Pubsub != nil && request.Pubsub.Items != nil && kind == "get":
		return xmpp_pep_items_answer(a, s, request.Pubsub.Items.Node, request.Pubsub.Items.Maximum, request.Pubsub.Items.Item)
	case request.Pubsub != nil && request.Pubsub.Retract != nil && kind == "set":
		r := request.Pubsub.Retract
		for _, item := range r.Item {
			xmpp_pep_retract(a, r.Node, item.ID)
		}
		return xmpp_result(s, "")
	case request.Owner != nil && request.Owner.Delete != nil && kind == "set":
		node := request.Owner.Delete.Node
		if xmpp_node_of(a, node) == nil {
			return xmpp_failure(s, "item-not-found", "cancel", "")
		}
		if node == xmpp_ns_bookmarks {
			rows, _ := db.rows("select item from items where account=? and node=?", a.id, node)
			for _, row := range rows {
				xmpp_bookmark_withdrawn(a, row_string(row, "item"))
			}
		}
		db.exec("delete from items where account=? and node=?", a.id, node)
		db.exec("delete from nodes where account=? and node=?", a.id, node)
		xmpp_pep_notify(a, `<delete node="`+xmpp_escape(node)+`"/>`)
		return xmpp_result(s, "")
	case request.Owner != nil && request.Owner.Configure != nil:
		c := request.Owner.Configure
		config := xmpp_node_of(a, c.Node)
		if config == nil {
			return xmpp_failure(s, "item-not-found", "cancel", "")
		}
		if kind == "get" {
			maximum := strconv.Itoa(xmpp_node_maximum(c.Node, config))
			return xmpp_result(s, `<pubsub xmlns="`+xmpp_ns_pubsub_owner+`"><configure node="`+xmpp_escape(c.Node)+`"><x xmlns="`+xmpp_ns_forms+`" type="form"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var="pubsub#access_model" type="list-single"><value>`+xmpp_node_access(c.Node, config)+`</value></field><field var="pubsub#max_items" type="text-single"><value>`+maximum+`</value></field></x></configure></pubsub>`)
		}
		fields := map[string]string{}
		for _, f := range c.Fields {
			if len(f.Values) > 0 {
				fields[f.Var] = strings.TrimSpace(f.Values[0])
			}
		}
		xmpp_pep_options(fields, config)
		db.exec("update nodes set access=?, maximum=? where account=? and node=?", config.access, config.maximum, a.id, c.Node)
		return xmpp_result(s, "")
	}
	return xmpp_failure(s, "feature-not-implemented", "cancel", `<unsupported xmlns="`+xmpp_ns_pubsub+`#errors" feature="subscribe"/>`)
}

// xmpp_pep_items_answer is a node's items: the newest, as many as asked, or
// those named.
func xmpp_pep_items_answer(a *xmpp_account, s *xmpp_stanza, node string, maximum string, named []struct {
	ID string `xml:"id,attr"`
}) *xmpp_stanza {
	if xmpp_node_of(a, node) == nil {
		return xmpp_failure(s, "item-not-found", "cancel", "")
	}
	db := db_user(a.user, "networks")
	defer db.close()
	var rows []map[string]any
	if len(named) > 0 {
		for _, item := range named {
			if row, _ := db.row("select item, payload from items where account=? and node=? and item=?", a.id, node, item.ID); row != nil {
				rows = append(rows, row)
			}
		}
	} else {
		limit := xmpp_pep_items
		if n, err := strconv.Atoi(maximum); err == nil && n > 0 {
			limit = min(n, xmpp_pep_items)
		}
		rows, _ = db.rows("select item, payload from items where account=? and node=? order by updated desc, rowid desc limit ?", a.id, node, limit)
	}
	var text strings.Builder
	for _, row := range rows {
		text.WriteString(`<item id="` + xmpp_escape(row_string(row, "item")) + `">` + row_string(row, "payload") + `</item>`)
	}
	return xmpp_result(s, `<pubsub xmlns="`+xmpp_ns_pubsub+`"><items node="`+xmpp_escape(node)+`">`+text.String()+`</items></pubsub>`)
}

// xmpp_pep_iq_from answers someone else reading one of the account's nodes,
// where its access (xmpp_node_access) lets them: anyone, or a contact who may
// see the account's presence. A node they may not read is not found.
func xmpp_pep_iq_from(a *xmpp_account, s *xmpp_stanza, from jid.JID) *xmpp_stanza {
	if from.Bare().Equal(a.address) {
		return xmpp_pep_iq(a, s)
	}
	var request xmpp_pep_request
	if s.decode(&request) != nil || request.Pubsub == nil || request.Pubsub.Items == nil || s.get("type") != "get" {
		return xmpp_failure(s, "forbidden", "auth", "")
	}
	node := request.Pubsub.Items.Node
	allowed := false
	switch xmpp_node_access(node, xmpp_node_of(a, node)) {
	case "open":
		allowed = true
	case "presence", "roster":
		item := xmpp_roster_item(a, from.Bare().String())
		allowed = item != nil && (item.subscription == "from" || item.subscription == "both")
	}
	if !allowed {
		return xmpp_failure(s, "item-not-found", "cancel", "")
	}
	return xmpp_pep_items_answer(a, s, node, request.Pubsub.Items.Maximum, request.Pubsub.Items.Item)
}

// === Bookmarks ===

// xmpp_bookmark_keep keeps a room Mochi's own sessions joined in the account's
// bookmarks, to be joined by its clients too.
func xmpp_bookmark_keep(a *xmpp_account, room string, name string, nick string) {
	payload := `<conference xmlns="` + xmpp_ns_bookmarks + `" name="` + xmpp_escape(name) + `" autojoin="true"><nick>` + xmpp_escape(nick) + `</nick></conference>`
	xmpp_pep_publish(a, xmpp_ns_bookmarks, room, payload, map[string]string{"pubsub#access_model": "whitelist", "pubsub#max_items": "max"})
}

// xmpp_bookmark_drop withdraws a room from the account's bookmarks, however
// the client that bookmarked it spelt the room (xmpp_bookmarked).
func xmpp_bookmark_drop(a *xmpp_account, room string) {
	for _, item := range xmpp_bookmarked(a, room) {
		xmpp_pep_retract(a, xmpp_ns_bookmarks, item)
	}
}

// xmpp_bookmarked is the items of the account's bookmarks of a room, the
// latest first, each as the client that bookmarked it spelt the room: an
// address is the same in any case, its letters folded as its rules fold them
// (xmpp_folded), beyond ASCII too.
func xmpp_bookmarked(a *xmpp_account, room string) []string {
	var items []string
	for _, b := range xmpp_bookmarks(a, room) {
		items = append(items, b.item)
	}
	return items
}

// An xmpp_published is an item of a node as read, with when it was last
// published, so that it goes only as it was then (xmpp_room_over): one
// published again since stays.
type xmpp_published struct {
	item    string
	updated int64
}

// xmpp_bookmarks is the account's bookmarks of a room as xmpp_bookmarked has
// them, each with when it was last published.
func xmpp_bookmarks(a *xmpp_account, room string) []xmpp_published {
	folded := xmpp_folded(room)
	rows, _ := db_user_brief(a.user, "networks").rows("select item, updated from items where account=? and node=? order by updated desc, rowid desc", a.id, xmpp_ns_bookmarks)
	var bookmarks []xmpp_published
	for _, row := range rows {
		if item := row_string(row, "item"); xmpp_folded(item) == folded {
			bookmarks = append(bookmarks, xmpp_published{item: item, updated: row_int(row, "updated")})
		}
	}
	return bookmarks
}

// xmpp_folded is an address as its rules have it (jid.Parse), its case
// folded, or the text lowercased where it is no address.
func xmpp_folded(address string) string {
	if parsed, err := jid.Parse(address); err == nil {
		return parsed.String()
	}
	return strings.ToLower(address)
}

// xmpp_bookmark_nick is the nickname the account's bookmark of a room asks
// for, or "" where it has none. The bookmark is found however the client
// spelt the room (xmpp_bookmarked), the latest of several.
func xmpp_bookmark_nick(a *xmpp_account, room string) string {
	items := xmpp_bookmarked(a, room)
	if len(items) == 0 {
		return ""
	}
	row, _ := db_user_brief(a.user, "networks").row("select payload from items where account=? and node=? and item=?", a.id, xmpp_ns_bookmarks, items[0])
	s, err := xmpp_parse(row_string(row, "payload"))
	if err != nil || s.space != xmpp_ns_bookmarks || s.name != "conference" {
		return ""
	}
	var b struct {
		Nick string `xml:"nick"`
	}
	if s.decode(&b) != nil {
		return ""
	}
	return strings.TrimSpace(b.Nick)
}

// xmpp_bookmark_published joins a room a client bookmarked to be joined,
// where Mochi's own sessions are not in it yet; the apps hear of it as of any
// room joined.
func xmpp_bookmark_published(a *xmpp_account, item string, payload string) {
	var b struct {
		Name     string `xml:"name,attr"`
		Autojoin string `xml:"autojoin,attr"`
		Nick     string `xml:"nick"`
	}
	s, err := xmpp_parse(payload)
	if err != nil || s.space != xmpp_ns_bookmarks || s.name != "conference" || s.decode(&b) != nil {
		return
	}
	room, err := jid.Parse(item)
	if err != nil || room.Localpart() == "" || (b.Autojoin != "true" && b.Autojoin != "1") {
		return
	}
	room = room.Bare()
	if xmpp_joined_of(a, room.String()) != nil || xmpp_joining_of(a, room.String()) != nil {
		return
	}
	nicks := xmpp_nicks("", a.address.Localpart(), strings.TrimSpace(b.Nick))
	name := strings.TrimSpace(b.Name)
	if name == "" {
		name = room.Localpart()
	}
	xmpp_running.Add(1)
	go func() {
		defer xmpp_running.Done()
		guard("bookmarked room", nil, func() {
			if _, err := xmpp_room_seat(a, room, nicks, name, 0, false); err != nil {
				debug("XMPP account %s: bookmarked room %s not joined: %v", a.address, room, err)
			}
		})
	}()
}

// xmpp_bookmark_withdrawn leaves a room whose bookmark a client withdrew;
// the apps hear of it as of a room left.
func xmpp_bookmark_withdrawn(a *xmpp_account, item string) {
	j := xmpp_joined_of(a, item)
	if j == nil {
		return
	}
	if full, err := jid.Parse(j.room + "/" + j.nick); err == nil {
		xmpp_route(xmpp_make("presence", "", "type", "unavailable"), a.mochi(), full)
	}
	if xmpp_room_drop(a, j.room) {
		xmpp_tell(a, []map[string]any{{"kind": "room", "conversation": "xmpp:" + j.room, "left": true}})
	}
}
