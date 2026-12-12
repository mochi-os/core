// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Notices
//
// Notifications to a user's linked Matrix or XMPP account (the federation
// plan, phases 24 and 25): a message from the server's notices account on the
// domain of the user's hosted account on that network. On Matrix it is @notices, a stand-in standing for no member, which
// speaks for the server and takes no invitations, in a room made with the
// account the first time and kept, from the domain it was made on while the
// user has a hosted Matrix account there; someone who leaves the room, or
// refuses it, is told nothing more there. On XMPP it is notices@, a message to
// the account's address.
//
// What the user's linked sessions hear of the notices is not handed to the
// apps: the notification is already the user's, and a chat message about it
// would be notified in turn.

package main

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/matrix-org/gomatrixserverlib/spec"
	"mellium.im/xmpp/jid"
)

// notices_name is the notices account's name on Matrix.
const notices_name = "Mochi"

// notices_sender is the notices account on a domain, made on first use.
func notices_sender(domain string) string {
	id := "@notices:" + domain
	networks_database().exec("insert or ignore into standins (id, domain, entity, name, user, created) values (?, ?, '', ?, '', ?)", id, domain, notices_name, now())
	return id
}

// notices_send tells a user's linked Matrix account a notification, and
// answers whether it went: in the room kept for the account, from the notices
// account that made it (notices_origin), else in a room made from the
// notices account on the domain of the user's oldest hosted Matrix account
// (bridge_domain), the first time or once the kept room's domain is none of
// theirs or no longer served.
func notices_send(user *User, account string, address string, title string, body string, link string) bool {
	if !strings.HasPrefix(address, "@") {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), federation_timeout)
	defer cancel()
	db := db_user(user, "networks")
	defer db.close()
	room, domain := "", ""
	if row, _ := db.row("select room from notices where account=?", account); row != nil {
		room = row_string(row, "room")
		if domain = notices_origin(user, room); domain == "" {
			// Another server's, as an export restored here names, or made
			// on the domain of an account the user no longer has or of a
			// domain no longer served: made again here, from one they
			// have.
			room = ""
		} else {
			switch rooms_membership(room, address) {
			case spec.Join, spec.Invite:
			default:
				// Left, or refused: nothing more is said there.
				return false
			}
		}
	}
	if room == "" {
		domain = bridge_domain(user)
	}
	if domain == "" {
		return false
	}
	sender := notices_sender(domain)
	if room == "" {
		made, err := rooms_create(ctx, sender, []string{address}, notices_name, true)
		if err != nil {
			info("Matrix notices to %s not sent: %v", address, err)
			return false
		}
		room = made
		db.exec("insert into notices (account, room, created) values (?, ?, ?) on conflict(account) do update set room=excluded.room, created=excluded.created", account, room, now())
	}
	if _, err := rooms_message(ctx, "notices", sender, room, "m.room.message", map[string]any{"msgtype": "m.text", "body": notices_text(user, title, body, link, domain)}, ""); err != nil {
		info("Matrix notices to %s not sent: %v", address, err)
		return false
	}
	return true
}

// notices_origin is the domain a user's notices room was made from, read
// from the notices account that made it, as a room's id names no server from
// version 12; "" where the room is not held here, the domain is no longer
// that of any of the user's hosted Matrix accounts, or the server no longer
// serves it by a row of its own (domain_hosted), as once the domain is
// deleted. Another account added, or one a restore brings with an older
// creation time, moves no room.
func notices_origin(user *User, room string) string {
	create := rooms_event(rooms_current_view(room)[rooms_key(spec.MRoomCreate, "")])
	if create == nil {
		return ""
	}
	domain, found := strings.CutPrefix(string(create.SenderID()), "@notices:")
	if !found {
		return ""
	}
	if hosted, _ := networks_database().exists("select 1 from actors where user=? and network='matrix' and deleted=0 and domain=?", user.UID, domain); !hosted || !domain_hosted(domain) {
		return ""
	}
	return domain
}

// notices_text is a notification as a message to a user: its title, its
// body, and the link to it (notices_link) on the domain the notice comes
// from.
func notices_text(user *User, title string, body string, link string, domain string) string {
	text := title
	if body != "" {
		text += "\n" + body
	}
	if link = notices_link(user, link, domain); link != "" {
		text += "\n" + link
	}
	return text
}

// notices_link is a notification's link as a user is sent it from a domain:
// a path here taken where it leads on the domain (app_link) and made absolute
// there, "" where a route there sends its app's paths elsewhere or no address
// on the domain is known; any other link as it is.
func notices_link(user *User, link string, domain string) string {
	if strings.HasPrefix(link, "/") {
		link = app_link(user, domain, link)
	}
	if strings.HasPrefix(link, "/") {
		base := server_public_url(domain)
		if base == "" {
			return ""
		}
		return base + link
	}
	return link
}

// notices_click is a notification's link as it is sent outside this server,
// for ntfy to open on a click or in a webhook's body, where a path here
// opens nothing: an absolute link as it is, else made absolute on the first
// of the user's domains (notices_homes) where it can be (notices_link); ""
// where it cannot be on any.
func notices_click(user *User, link string) string {
	if notices_absolute(link) {
		return link
	}
	if link == "" || user == nil {
		return ""
	}
	for _, domain := range notices_homes(user) {
		if made := notices_link(user, link, domain); notices_absolute(made) {
			return made
		}
	}
	return ""
}

// notices_absolute reports whether a link opens outside this server as it
// is.
func notices_absolute(link string) bool {
	address, err := url.Parse(link)
	return err == nil && address.IsAbs()
}

// notices_homes are the domains the links in a user's notifications may be
// made on where they go by no account of the user's on a network (ntfy), in
// the order they are tried: those of the user's hosted accounts the server
// still serves by a row of their own (domain_hosted), oldest first, as a
// WebSub callback is placed (websub_base), then that the public URL the owner
// set names.
func notices_homes(user *User) []string {
	var domains []string
	rows, _ := networks_database().rows("select domain from actors where user=? and deleted=0 order by created, rowid", user.UID)
	for _, row := range rows {
		if domain := row_string(row, "domain"); domain_hosted(domain) && !slices.Contains(domains, domain) {
			domains = append(domains, domain)
		}
	}
	if address, err := url.Parse(server_public_setting("")); err == nil {
		if domain := domain_normalise(address.Hostname()); domain != "" && !slices.Contains(domains, domain) {
			domains = append(domains, domain)
		}
	}
	return domains
}

// notices_xmpp tells a user's linked XMPP account a notification, from
// notices@ on the domain of one of the user's hosted XMPP accounts
// (notices_domain), and answers whether it went.
func notices_xmpp(user *User, address string, title string, body string, link string) bool {
	if !network_enabled("xmpp") {
		return false
	}
	to, err := xmpp_address(address)
	if err != nil {
		return false
	}
	domain := notices_domain(user, to)
	if domain == "" {
		return false
	}
	from, err := jid.New(xmpp_notices_name, domain, "")
	if err != nil {
		return false
	}
	s := xmpp_make("message", `<body>`+xmpp_escape(notices_text(user, title, body, link, domain))+`</body><nick xmlns="http://jabber.org/protocol/nick">`+notices_name+`</nick>`, "type", "chat", "id", uid())
	xmpp_route(s, from, to)
	return true
}

// notices_domain is the domain a user's notices to an XMPP address come from:
// that of the oldest of the user's hosted XMPP accounts whose roster holds
// the address with a presence subscription either way, the account that
// knows them, else of the oldest of all; "" where the user has none. Only
// accounts on a domain the server still serves by a row of its own
// (domain_hosted) count: deleting a domain ends none of its accounts.
func notices_domain(user *User, to jid.JID) string {
	rows, _ := networks_database().rows("select id, domain from actors where user=? and network='xmpp' and deleted=0 order by created, rowid", user.UID)
	var accounts []map[string]any
	for _, row := range rows {
		if domain_hosted(row_string(row, "domain")) {
			accounts = append(accounts, row)
		}
	}
	if len(accounts) == 0 {
		return ""
	}
	if len(accounts) > 1 {
		address := strings.ToLower(to.Bare().String())
		roster := db_user(user, "networks")
		defer roster.close()
		for _, account := range accounts {
			if known, _ := roster.exists("select 1 from roster where account=? and address=? and subscription in ('to','from','both')", row_string(account, "id"), address); known {
				return row_string(account, "domain")
			}
		}
	}
	return row_string(accounts[0], "domain")
}

// notices_heard reports whether an event a user's linked session heard is this
// server's own notices: from its notices account on Matrix or XMPP, or in the
// notices room of one of the user's accounts here.
func notices_heard(user *User, event map[string]any) bool {
	from, _ := event["from"].(string)
	conversation, _ := event["conversation"].(string)
	for _, value := range []string{from, conversation} {
		if domain, found := strings.CutPrefix(value, "@notices:"); found && federation_local(spec.ServerName(strings.ToLower(domain))) {
			return true
		}
		if rest, found := strings.CutPrefix(value, "xmpp:"+xmpp_notices_name+"@"); found {
			domain, _, _ := strings.Cut(rest, "/")
			if xmpp_local(domain) {
				return true
			}
		}
	}
	if strings.HasPrefix(conversation, "!") {
		found, _ := db_user_brief(user, "networks").exists("select 1 from notices where room=?", conversation)
		return found
	}
	return false
}
