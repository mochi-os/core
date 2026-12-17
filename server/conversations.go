// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Conversations on linked accounts
//
// A linked XMPP or Matrix account's conversations and rooms, and a linked
// Mastodon account's direct messages, are chat's (the federation plan, phase
// 23). Each account's session reads what arrives in its protocol's own form
// and hands it to the app of the user's chat service, by linked/receive, as
// events of one shape, whatever the network:
//
//	message   conversation, room, from, name, id, archive, body or html,
//	          created, own, encrypted, reply, thread, files ({url, name,
//	          type, size}); a Mastodon message names its people instead of
//	          a conversation, and a hosted XMPP account's encrypted message
//	          carries its content as it came (payload), which the app keeps
//	          for the account's archive; a Matrix message decrypted from a
//	          device the user distrusted, one whose keys are not those it
//	          was sent with, one from no device known as its sender's, or
//	          one decrypted with a key another device forwarded, carries
//	          warning: distrusted, mismatched, unknown or forwarded; an
//	          XMPP message that could not be read says why (unreadable):
//	          before or excluded where it was not encrypted for the
//	          account's device, distrusted or changed where the user's word
//	          on the sending device refused it
//	decrypted a Matrix message that came encrypted before its key did, as
//	          message, now its key has come
//	edit      a new version of a message: conversation, from, id, body or
//	          html, and on Matrix warning as for a message; on XMPP whether
//	          the account's device read it encrypted (encrypted), which a
//	          change to a message that came encrypted must be, a clear one
//	          being anyone's on the way
//	delete    a message withdrawn: conversation, from, id, moderated (a
//	          room's moderation, which alone withdraws another's message:
//	          on XMPP said by the room from its own address, on Matrix every
//	          redaction, the room's rules allowing it first), and on XMPP
//	          encrypted as for an edit
//	sent      the id a room gave a message the account sent: conversation,
//	          id, archive
//	typing    someone typing, or stopped: conversation, from, typing
//	receipt   how far someone has received or read: conversation, from, id,
//	          displayed
//	presence  someone's presence: from, status, message
//	room      what a sync says of a conversation: conversation, room, name,
//	          direct, encrypted, count, heroes, left
//	member    someone joining or leaving a room: conversation, id, name, left,
//	          and on XMPP their role and affiliation there
//	reaction  a reaction to a message, or its withdrawal: conversation, from,
//	          id (the message's), reaction, event (the reaction's own id),
//	          and on XMPP encrypted as for an edit
//	invite    an invitation to a room: conversation, from, name, direct; on
//	          XMPP delivered at once, named by the local part of the room's
//	          address
//	named     the name an XMPP room gave once asked, after its invitation:
//	          conversation, name
//	identity  an XMPP person's device presented an identity other than the
//	          one it had: person, device, version, fingerprint
//	session   the account's session began; the app answers by saying whether
//	          the user's presence is shared
//	verification  a Matrix account's emoji verification changed, with the
//	          fields mochi.account.encryption.verifications lists
//
// A conversation is a Matrix room's id, an XMPP person's or room's address
// (xmpp:name@host), and a person is known as the network knows them
// (@name:host, xmpp:name@host, acct:name@host). The functions below act the
// other way: typing, read markers, the user's presence and rooms; messages go
// through mochi.account.object like any other publishing. A hosted Matrix
// account's rooms are the engine's (rooms.go), which tells the apps of them
// in the same events and takes the same functions.

package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"mellium.im/xmpp/jid"
)

// linked_inbound hands what an account's session heard to the chat service's
// app, through its linked/receive, in one call per batch. Nothing is taken in
// for a user closing their account or being restored (user_quiet), read
// afresh, as a long-running session holds the user as it was when it began. A
// suspended user's is: suspending them ends their sessions, so what comes is
// what was heard before, queued, or waiting for its key (user_quiet_status).
// Answers whether the apps took the events: false for a quiet user and for a
// call the app failed, so a caller that holds the events, as the encrypted
// ones waiting for their keys are held (received) and the changes to a
// device's verifications (announce), keeps them to tell again;
// true where nothing was left to tell or no app keeps conversations. A
// variable so tests can watch it.
var linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
	if user == nil || len(events) == 0 {
		return true
	}
	if user_quiet_status(user.UID) {
		return false
	}
	list := make([]any, 0, len(events))
	for _, event := range events {
		if !notices_heard(user, event) {
			list = append(list, event)
		}
	}
	if len(list) == 0 {
		return true
	}
	// Only the app the user keeps their conversations in hears them.
	a := app_for_function(user, "linked/receive")
	if a == nil {
		return true
	}
	if _, err := activitypub_call(user, a, "linked/receive", Map{"account": account, "network": network, "events": list}); err != nil {
		info("Linked %s account %s: %s did not take %d events: %v", network, account, a.id, len(events), err)
		return false
	}
	return true
}

// === Presence ===

// linked_presence is what a linked chat account shows of the user: their
// status and its text while the app says the user shares it, else offline,
// as it is for a user closing their account, being restored or suspended, of
// whom nothing is published (user_quiet). The status is one of Mochi's:
// online, away, busy, offline.
func linked_presence(l *linked) (string, string) {
	fresh := linked_get(l.user, l.id)
	if fresh == nil || user_quiet_now(l.user.UID) {
		return "offline", ""
	}
	if hidden, _ := fresh.value("hidden").(bool); hidden {
		return "offline", ""
	}
	status, _, connections := presence_user(l.user.UID)
	message := ""
	for _, c := range connections {
		if c.Status == status && c.Message != "" {
			message = c.Message
		}
	}
	return status, message
}

// presence_signals and presence_chat, when a test sets them, stand in for
// what linked_presence_notify tells - signals_presence_notify and
// xmpp_mochi_update - so the test can make one panic.
var (
	presence_signals func(string)
	presence_chat    func(string)
)

// presence_order holds a lock for each user and each network told of their
// presence (presence_ordered).
var presence_order sync.Map

// presence_ordered runs one telling of a user's presence to a network with
// the others for the same user and network held off, so that each reads the
// user's state once it runs and the last to run tells what the state came
// to: two told at once could each read it before the other wrote what it
// read, leaving the older shown.
func presence_ordered(key string, f func()) {
	value, _ := presence_order.LoadOrStore(key, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()
	f()
}

// presence_tell runs a telling of a user's presence to a network, Matrix
// ("signals") or XMPP ("chat"), on a goroutine of its own, ordered with the
// others for the same user and network (presence_ordered). The caller does
// not wait for it: a telling hands the apps what it told, and an app may
// answer with something that tells again, which would wait on the telling
// it is part of. Each reads rooms' snapshots, so each is guarded: nothing
// above them would recover a panic, and one would end the server.
func presence_tell(uid string, network string, f func()) {
	presence_pending.Add(1)
	go func() {
		defer presence_pending.Done()
		presence_ordered(uid+" "+network, func() {
			guard("presence "+network, nil, f)
		})
	}()
}

// linked_presence_notify tells a user's sessions that their presence, or what
// they share of it, may have changed.
func linked_presence_notify(uid string) {
	presence_tell(uid, "signals", func() {
		if presence_signals != nil {
			presence_signals(uid)
			return
		}
		signals_presence_notify(uid)
	})
	presence_tell(uid, "chat", func() {
		if presence_chat != nil {
			presence_chat(uid)
			return
		}
		xmpp_mochi_update(uid)
	})
	linked_lock.Lock()
	defer linked_lock.Unlock()
	prefix := uid + "/"
	for key, s := range linked_sessions {
		if strings.HasPrefix(key, prefix) && s.presence != nil {
			select {
			case s.presence <- struct{}{}:
			default:
			}
		}
	}
}

// === Functions ===

var api_account_room = sls.FromStringDict(sl.String("mochi.account.room"), sl.StringDict{
	"create": sl.NewBuiltin("mochi.account.room.create", api_account_room_create),
	"join":   sl.NewBuiltin("mochi.account.room.join", api_account_room_join),
	"leave":  sl.NewBuiltin("mochi.account.room.leave", api_account_room_leave),
})

// A matrix_hosted is a hosted Matrix account an app holds conversations
// through: its user, its id, and its Matrix id.
type matrix_hosted struct {
	user    *User
	id      string
	address string
}

// matrix_hosted_of is an account row's hosted Matrix account at the address
// its handle makes (hosted_address), or nil, as for one on no handle its user
// holds.
func matrix_hosted_of(user *User, row map[string]any) *matrix_hosted {
	h, _ := matrix_hosted_read(user, row)
	return h
}

// matrix_hosted_read is matrix_hosted_of answering a failed read of the
// account's handle as its error (hosted_address_read), not as no account.
func matrix_hosted_read(user *User, row map[string]any) (*matrix_hosted, error) {
	if row == nil || !account_hosted_flag(row) || row["type"] != "matrix" {
		return nil, nil
	}
	address, err := hosted_address_read(user, row)
	if address == "" {
		return nil, err
	}
	return &matrix_hosted{user: user, id: row_string(row, "id"), address: address}, nil
}

// hosted_failed is a hosted Matrix account's failure as the app sees it: None,
// with the reason in the log, so an app's action carries on as it does for a
// linked account (linked_failed).
func hosted_failed(h *matrix_hosted, fn *sl.Builtin, err error) (sl.Value, error) {
	info("Hosted Matrix account %s: %s: %v", h.id, fn.Name(), err)
	return sl.None, nil
}

// An account an app holds conversations through: a linked XMPP or Matrix
// account, or a hosted Matrix or XMPP account.
type conversant struct {
	l *linked
	h *matrix_hosted
	x *xmpp_account
}

// conversing resolves the account an app holds conversations through: a
// linked account of a kind given, or a hosted Matrix or XMPP account.
func conversing(t *sl.Thread, fn *sl.Builtin, account string, kinds ...string) (*conversant, error) {
	user, row, _, err := account_acting_on(t, fn, account, "fediverse", "bluesky", "matrix", "xmpp")
	if err != nil {
		return nil, err
	}
	if h := matrix_hosted_of(user, row); h != nil && slices.Contains(kinds, "matrix") {
		return &conversant{h: h}, nil
	}
	if x := xmpp_hosted_of(user, row); x != nil && slices.Contains(kinds, "xmpp") {
		return &conversant{x: x}, nil
	}
	l := linked_from(user, row)
	if l == nil || !slices.Contains(kinds, l.kind) {
		return nil, fmt.Errorf("this account has no conversations here")
	}
	return &conversant{l: l}, nil
}

// xmpp_failed is a hosted XMPP account's failure as the app sees it: None,
// with the reason in the log, as for any account.
func xmpp_failed(x *xmpp_account, fn *sl.Builtin, err error) (sl.Value, error) {
	info("Hosted XMPP account %s: %s: %v", x.id, fn.Name(), err)
	return sl.None, nil
}

// xmpp_unjoined answers a join that failed: nothing for an address not known
// to be a room, perhaps a person's, which chat asks next; {refused} for a room
// that would not have the account, so chat says so rather than taking the
// room for a person.
func xmpp_unjoined(fn *sl.Builtin, account string, err error) (sl.Value, error) {
	info("%s: %s: %v", account, fn.Name(), err)
	var unknown xmpp_unknown
	if errors.As(err, &unknown) {
		return sl.None, nil
	}
	return sl_encode(map[string]any{"refused": err.Error()}), nil
}

// linked_client is the running XMPP session of an account.
func linked_client(l *linked) (*xmpp_client, error) {
	linked_lock.Lock()
	s := linked_sessions[linked_session_key(l.user.UID, l.id)]
	linked_lock.Unlock()
	if s != nil {
		if c := s.client.Load(); c != nil {
			return c, nil
		}
	}
	return nil, fmt.Errorf("the account is not connected")
}

// xmpp_create sends a message through an account's session: its text or a
// file by the address its upload answered, in a conversation, perhaps as a
// reply, or a reaction to a message. The app's key is the message's id, so
// the same message is known again.
func xmpp_create(ctx context.Context, l *linked, object map[string]any, key string) (map[string]any, error) {
	c, err := linked_client(l)
	if err != nil {
		return nil, err
	}
	conversation, _ := object["conversation"].(string)
	text, _ := object["content"].(string)
	reply, _ := object["reply"].(string)
	if emoji, found := object["reaction"].(string); found {
		message, _ := object["message"].(string)
		if message == "" {
			return nil, fmt.Errorf("a reaction needs its message")
		}
		if err := c.react(ctx, conversation, message, emoji); err != nil {
			return nil, err
		}
		return map[string]any{"id": xmpp_reaction_prefix + message, "url": "", "data": map[string]any{}}, nil
	}
	file := ""
	if f, _ := object["file"].(map[string]any); f != nil {
		file, _ = f["url"].(string)
	}
	if text == "" && file == "" {
		return nil, fmt.Errorf("a message needs content or a file")
	}
	id := key
	if id == "" {
		id = uid()
	}
	// The user's choice to send it in the clear where the conversation was
	// encrypted and can no longer be (omemo_seal_outgoing).
	clear, _ := object["unencrypted"].(bool)
	unstyled, _ := object["unstyled"].(bool)
	if err := c.message_out(ctx, conversation, id, omemo_outgoing{body: text, file: file, reply: reply, unstyled: unstyled, clear: clear}); err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "url": "", "data": map[string]any{}}, nil
}

// xmpp_update sends a correction of a message the account sent.
func xmpp_update(ctx context.Context, l *linked, id string, object map[string]any) (map[string]any, error) {
	c, err := linked_client(l)
	if err != nil {
		return nil, err
	}
	conversation, _ := object["conversation"].(string)
	text, _ := object["content"].(string)
	if text == "" {
		return nil, fmt.Errorf("a correction needs the new text")
	}
	unstyled, _ := object["unstyled"].(bool)
	if err := c.message_out(ctx, conversation, uid(), omemo_outgoing{body: text, correct: id, unstyled: unstyled}); err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "url": "", "data": map[string]any{}}, nil
}

// mochi.account.typing(account, conversation, typing=True) -> None: Tell a conversation of a linked XMPP or Matrix account that the user is typing, or stopped. The app calls it while the user types, as their switch allows; the other side is told they stopped once the typing ends; a hosted Matrix account's rooms are told it stopped ten seconds after the last call. Requires the account's permission
func api_account_typing(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, conversation string
	typing := true
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "conversation", &conversation, "typing?", &typing); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	if h != nil {
		signals_typing(h, conversation, typing)
		return sl.None, nil
	}
	if c.x != nil {
		if err := xmpp_hosted_typing(c.x, conversation, typing); err != nil {
			return xmpp_failed(c.x, fn, err)
		}
		return sl.None, nil
	}
	switch l.kind {
	case "xmpp":
		c, e := linked_client(l)
		if e == nil {
			e = c.type_state(thread_context(t), conversation, typing)
		}
		err = e
	case "matrix":
		err = matrix_typing(thread_context(t), l, conversation, typing)
	}
	if err != nil {
		return linked_failed(l, fn, err)
	}
	return sl.None, nil
}

// mochi.account.read(account, conversation, id, shared=True) -> None: Say the user has read a conversation of a linked XMPP or Matrix account up to a message, by its id on the network. Shared, the other members are told (a read marker); not shared, a Matrix server alone is told, to keep the unread count of the user's other clients, and XMPP and a hosted Matrix account's rooms are told nothing. Requires the account's permission
func api_account_read(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, conversation, id string
	shared := true
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "conversation", &conversation, "id", &id, "shared?", &shared); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	if h != nil {
		if shared {
			signals_read(h, conversation, "", id)
		}
		return sl.None, nil
	}
	if c.x != nil {
		if shared {
			if err := xmpp_hosted_read(c.x, conversation, id); err != nil {
				return xmpp_failed(c.x, fn, err)
			}
		}
		return sl.None, nil
	}
	switch l.kind {
	case "xmpp":
		if !shared {
			return sl.None, nil
		}
		c, e := linked_client(l)
		if e == nil {
			e = c.display(thread_context(t), conversation, id)
		}
		err = e
	case "matrix":
		err = matrix_read(thread_context(t), l, conversation, id, shared)
	}
	if err != nil {
		return linked_failed(l, fn, err)
	}
	return sl.None, nil
}

// mochi.account.presence(account, shared) -> None: Say whether a linked XMPP or Matrix account shows the user's presence. Shared, it shows their status in Mochi and its text; not shared, Matrix shows them offline and XMPP extended away, since an XMPP session that said it was unavailable would be sent nothing. A hosted Matrix account tells its rooms' servers at once, and again when the user's presence changes. Requires the account's permission
func api_account_presence(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account string
	var shared bool
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "shared", &shared); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	if h != nil {
		signals_share(h, shared)
		return sl.None, nil
	}
	if c.x != nil {
		xmpp_hosted_share(c.x, shared)
		return sl.None, nil
	}
	var hidden any
	if !shared {
		hidden = true
	}
	if err := l.store("hidden", hidden); err != nil {
		return sl_error(fn, "%v", err)
	}
	linked_presence_notify(l.user.UID)
	return sl.None, nil
}

// mochi.account.room.create(account, people, name="") -> dict: Start a conversation on a linked XMPP or Matrix account, or a hosted Matrix or XMPP account, with people by their addresses (@name:host on Matrix, name@host on XMPP), and return {conversation, room, people}: the conversation's id, whether it is a room, and each person as {id, name}. With one person it is a one-to-one conversation (on Matrix a private room marked so); with several, a members-only room named name that each is invited to, for a hosted XMPP account on its domain's room service. An address no one is at fails. Requires the account's permission
func api_account_room_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, name string
	var list *sl.List
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "people", &list, "name?", &name); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	var addresses []string
	for i := 0; i < list.Len(); i++ {
		address, ok := sl.AsString(list.Index(i))
		if !ok || strings.TrimSpace(address) == "" {
			return conversing_failed(c, fn, fmt.Errorf("invalid address"))
		}
		addresses = append(addresses, strings.TrimSpace(address))
	}
	if len(addresses) == 0 {
		return conversing_failed(c, fn, fmt.Errorf("no people"))
	}
	ctx := thread_context(t)
	var people []any
	var conversation string
	// A hosted XMPP account's conversation with one person is had with them;
	// with several, in a room on its domain's room service.
	if c.x != nil {
		var bares []string
		for _, address := range addresses {
			person, err := xmpp_address(address)
			if err != nil {
				return xmpp_failed(c.x, fn, err)
			}
			if !person.Equal(c.x.address) && !slices.Contains(bares, person.String()) {
				bares = append(bares, person.String())
				people = append(people, map[string]any{"id": "xmpp:" + person.String(), "name": person.Localpart()})
			}
		}
		if len(bares) == 0 {
			return xmpp_failed(c.x, fn, fmt.Errorf("no people"))
		}
		if len(bares) == 1 {
			return sl_encode(map[string]any{"conversation": "xmpp:" + bares[0], "room": false, "people": people}), nil
		}
		var invited []jid.JID
		for _, bare := range bares {
			person, _ := jid.Parse(bare)
			invited = append(invited, person)
		}
		room, err := xmpp_room_create(c.x, invited, name)
		if err != nil {
			return xmpp_failed(c.x, fn, err)
		}
		return sl_encode(map[string]any{"conversation": "xmpp:" + room, "room": true, "people": people}), nil
	}
	if h != nil {
		mine, _ := spec.NewUserID(h.address, true)
		var ids []string
		for _, address := range addresses {
			address = matrix_person(address)
			if !resolve_matrix_re.MatchString(address) {
				return hosted_failed(h, fn, fmt.Errorf("invalid address"))
			}
			found, err := rooms_profile(ctx, mine.Domain(), address)
			if err != nil {
				return hosted_failed(h, fn, err)
			}
			if address != h.address && !slices.Contains(ids, address) {
				ids = append(ids, address)
				people = append(people, map[string]any{"id": address, "name": found})
			}
		}
		if len(ids) == 0 {
			return hosted_failed(h, fn, fmt.Errorf("no people"))
		}
		room, err := rooms_create(ctx, h.address, ids, name, len(ids) == 1)
		if err != nil {
			return hosted_failed(h, fn, err)
		}
		signals_presence_told(h, signals_always)
		return sl_encode(map[string]any{"conversation": room, "room": len(people) > 1, "people": people}), nil
	}
	switch l.kind {
	case "xmpp":
		var bares []string
		for _, address := range addresses {
			person, err := xmpp_address(address)
			if err != nil {
				return linked_failed(l, fn, err)
			}
			if !slices.Contains(bares, person.String()) {
				bares = append(bares, person.String())
				people = append(people, map[string]any{"id": "xmpp:" + person.String(), "name": person.Localpart()})
			}
		}
		if len(bares) == 1 {
			conversation = "xmpp:" + bares[0]
			break
		}
		c, err := linked_client(l)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		room, err := c.room_create(ctx, bares, name)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		conversation = "xmpp:" + room
	case "matrix":
		var ids []string
		for _, address := range addresses {
			address = matrix_person(address)
			found, err := matrix_name(ctx, l, address)
			if err != nil {
				return linked_failed(l, fn, err)
			}
			if !slices.Contains(ids, address) {
				ids = append(ids, address)
				people = append(people, map[string]any{"id": address, "name": found})
			}
		}
		room, err := matrix_room_create(ctx, l, ids, name)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		conversation = room
	}
	return sl_encode(map[string]any{"conversation": conversation, "room": len(people) > 1, "people": people}), nil
}

// mochi.account.room.join(account, address, person="") -> dict: Join a room on a linked XMPP or Matrix account, or a hosted Matrix or XMPP account, by its address (#alias:host or !id:host on Matrix, name@rooms.host on XMPP), and return {conversation, name}, or {refused} for an XMPP room that would not have the account. On Matrix it also accepts an invitation, and with person the room is marked in the account's data as the one-to-one conversation with them, as an invitation to one asks. A hosted account's apps are told of the room, who is in it and its recent past before the join returns, and a hosted XMPP account keeps the room in its bookmarks. An address that is not a room fails. Requires the account's permission
func api_account_room_join(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, address, person string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "address", &address, "person?", &person); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	if c.x != nil {
		room, name, err := xmpp_room_join(thread_context(t), c.x, address)
		if err != nil {
			return xmpp_unjoined(fn, "Hosted XMPP account "+c.x.id, err)
		}
		return sl_encode(map[string]any{"conversation": room, "name": name}), nil
	}
	address = strings.TrimSpace(address)
	ctx := thread_context(t)
	if h != nil {
		// Marked one-to-one before the join, which tells the apps of the room.
		target := matrix_room(address)
		direct := resolve_matrix_re.MatchString(person) && strings.HasPrefix(target, "!")
		if direct {
			rooms_direct_add(h.address, target, person)
		}
		room, err := rooms_join(ctx, h.address, target)
		if err != nil {
			if direct {
				rooms_direct_remove(h.address, target)
			}
			return hosted_failed(h, fn, err)
		}
		signals_presence_told(h, signals_always)
		return sl_encode(map[string]any{"conversation": room, "name": ""}), nil
	}
	switch l.kind {
	case "xmpp":
		c, err := linked_client(l)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		room, name, err := c.room_join(ctx, address)
		if err != nil {
			return xmpp_unjoined(fn, "XMPP account "+l.id, err)
		}
		return sl_encode(map[string]any{"conversation": "xmpp:" + room, "name": name}), nil
	default:
		room, err := matrix_room_join(ctx, l, matrix_room(address))
		if err != nil {
			return linked_failed(l, fn, err)
		}
		if resolve_matrix_re.MatchString(person) {
			matrix_direct_add(ctx, l, person, room)
		}
		return sl_encode(map[string]any{"conversation": room, "name": ""}), nil
	}
}

// mochi.account.room.leave(account, conversation) -> None: Leave a room of a linked XMPP or Matrix account, or a hosted Matrix or XMPP account, or decline an invitation to it, and stop keeping it. Requires the account's permission
func api_account_room_leave(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, conversation string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "conversation", &conversation); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	l, h := c.l, c.h
	if h != nil {
		if err := rooms_leave(thread_context(t), h.address, conversation); err != nil {
			return hosted_failed(h, fn, err)
		}
		return sl.None, nil
	}
	if c.x != nil {
		// A one-to-one conversation has nothing to leave.
		if room, err := xmpp_target(conversation); err == nil {
			xmpp_room_leave(c.x, room.Bare().String())
		}
		return sl.None, nil
	}
	switch l.kind {
	case "xmpp":
		c, err := linked_client(l)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		room, err := xmpp_target(conversation)
		if err != nil {
			return linked_failed(l, fn, err)
		}
		c.room_leave(thread_context(t), room.Bare().String())
	case "matrix":
		if err := matrix_room_leave(thread_context(t), l, conversation); err != nil {
			return linked_failed(l, fn, err)
		}
	}
	return sl.None, nil
}

// matrix_directory_timeout bounds one directory search. A search is asked
// again as the person types, so a later answer is for a query already typed
// past; without it a server that never answers holds the search, and the
// app's results behind it, for the whole of its client's timeout.
var matrix_directory_timeout = 5 * time.Second

// mochi.account.directory(account, query) -> list | None: People on the network of a linked or hosted Matrix account whose name or address holds the query, each as {id, name}: a linked account's server's user directory, or for a hosted account the people in its rooms and whoever an address names. Empty for an XMPP account, which has no directory; None where the server would not answer within five seconds. Requires the account's permission
func api_account_directory(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, query string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "query", &query); err != nil {
		return nil, err
	}
	c, err := conversing(t, fn, account, "xmpp", "matrix")
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	ctx, cancel := context.WithTimeout(thread_context(t), matrix_directory_timeout)
	defer cancel()
	people, err := account_search(ctx, c, strings.TrimSpace(query))
	if err != nil {
		return linked_failed(c.l, fn, err)
	}
	return sl_encode(people), nil
}

// account_search is one account's directory search for mochi.account.directory
// and mochi.account.directories: nobody for an XMPP account, which has no
// directory, or for a query that is empty or too long.
func account_search(ctx context.Context, c *conversant, query string) ([]map[string]any, error) {
	switch {
	case query == "" || len(query) > 200 || c.x != nil:
	case c.h != nil:
		return rooms_directory(ctx, c.h, query), nil
	case c.l.kind == "matrix":
		return matrix_directory(ctx, c.l, query)
	}
	return []map[string]any{}, nil
}

// account_directories_maximum is the most accounts one
// mochi.account.directories call searches.
const account_directories_maximum = 32

// mochi.account.directories(accounts, query) -> list: mochi.account.directory for several accounts at once: each account's people, in the order asked, or None where its server would not answer within five seconds, all searched together under one deadline, so a call costs about as long as its slowest account rather than the sum of them. At most 32 accounts. Requires each account's permission
func api_account_directories(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var accounts sl.Indexable
	var query string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "accounts", &accounts, "query", &query); err != nil {
		return nil, err
	}
	if accounts.Len() > account_directories_maximum {
		return sl_error(fn, "at most %d accounts", account_directories_maximum)
	}
	// Each account is found, and its permission checked, on the script's own
	// thread; only the searches run beside one another. An account named
	// twice is searched once.
	conversants := make([]*conversant, accounts.Len())
	first := map[string]int{}
	for i := range conversants {
		account, ok := sl.AsString(accounts.Index(i))
		if !ok {
			return sl_error(fn, "account %d is not a string", i)
		}
		c, err := conversing(t, fn, account, "xmpp", "matrix")
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		conversants[i] = c
		if _, found := first[account]; !found {
			first[account] = i
		}
	}

	query = strings.TrimSpace(query)
	ctx, cancel := context.WithTimeout(thread_context(t), matrix_directory_timeout)
	defer cancel()
	type answer struct {
		people []map[string]any
		err    error
	}
	answers := make([]answer, len(conversants))
	var wait sync.WaitGroup
	for i, c := range conversants {
		account, _ := sl.AsString(accounts.Index(i))
		if first[account] != i {
			continue
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			answers[i].err = fmt.Errorf("the search failed")
			guard("mochi.account.directories", nil, func() {
				answers[i].people, answers[i].err = account_search(ctx, c, query)
			})
		}()
	}
	wait.Wait()

	out := make([]sl.Value, len(conversants))
	for i, c := range conversants {
		account, _ := sl.AsString(accounts.Index(i))
		a := answers[first[account]]
		if a.err != nil {
			out[i] = sl.None
			// Logged once for an account named twice.
			if c.l != nil && first[account] == i {
				linked_failed(c.l, fn, a.err)
			}
			continue
		}
		out[i] = sl_encode(a.people)
	}
	return sl.NewList(out), nil
}

// conversing_failed is a failure of any kind of account as the app sees it.
func conversing_failed(c *conversant, fn *sl.Builtin, err error) (sl.Value, error) {
	switch {
	case c.h != nil:
		return hosted_failed(c.h, fn, err)
	case c.x != nil:
		return xmpp_failed(c.x, fn, err)
	}
	return linked_failed(c.l, fn, err)
}

// matrix_person is a Matrix person's id from an address as typed: @name:host,
// name:host or matrix:u/name:host.
func matrix_person(address string) string {
	address = strings.TrimPrefix(address, "matrix:u/")
	if !strings.HasPrefix(address, "@") {
		address = "@" + address
	}
	return address
}

// matrix_room is a Matrix room's id or alias from an address as typed:
// !id:host, #alias:host, matrix:roomid/id:host or matrix:r/alias:host.
func matrix_room(address string) string {
	if rest, ok := strings.CutPrefix(address, "matrix:r/"); ok {
		return "#" + rest
	}
	if rest, ok := strings.CutPrefix(address, "matrix:roomid/"); ok {
		return "!" + rest
	}
	return address
}
