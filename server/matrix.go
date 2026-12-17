// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Matrix client
//
// A linked Matrix account, signed in with the user's address and password on
// the home server the address's domain names through its client well-known
// document. The sign-in registers Mochi as a device of the account and issues
// the tokens kept on it, renewed with the refresh token when the server says
// the access token has run out. The manager runs a sync loop per linked
// account for as long as it is linked, handing what arrives to the chat
// functions through linked_inbound as conversation events, and the functions
// at the end send the other way. The rooms and messages themselves are
// chat's.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// matrix_sync_timeout is how long a sync waits at the server for an event
// before answering with nothing. A variable so tests can lower it.
var matrix_sync_timeout = 30 * time.Second

// matrix_address reads a user's address, @user:server, into its parts; a
// bare localpart takes the server given.
func matrix_address(username string, server string) (string, string, error) {
	username = strings.TrimSpace(username)
	server = strings.ToLower(strings.TrimSpace(server))
	if strings.HasPrefix(username, "@") {
		if !resolve_matrix_re.MatchString(username) {
			return "", "", fmt.Errorf("invalid address")
		}
		return username, strings.ToLower(username[strings.IndexByte(username, ':')+1:]), nil
	}
	if username == "" || strings.ContainsAny(username, "@: /") {
		return "", "", fmt.Errorf("invalid address")
	}
	if host, err := mastodon_host(server); err != nil {
		return "", "", fmt.Errorf("a server is needed with a bare user name")
	} else {
		server = host
	}
	return "@" + username + ":" + server, server, nil
}

// matrix_discover finds a server's client interface: the base URL its client
// well-known names, else the server itself.
func matrix_discover(ctx context.Context, user *User, server string) string {
	base := network_scheme + server
	status, body, err := bluesky_fetch(ctx, user, base+"/.well-known/matrix/client", "application/json")
	if err != nil || status != 200 {
		return base
	}
	var known struct {
		Homeserver struct {
			URL string `json:"base_url"`
		} `json:"m.homeserver"`
	}
	if json.Unmarshal(body, &known) == nil {
		if u, err := url.Parse(known.Homeserver.URL); err == nil && u.Scheme+"://" == network_scheme && u.Hostname() != "" {
			return strings.TrimSuffix(known.Homeserver.URL, "/")
		}
	}
	return base
}

// matrix_api is the address of a path under the server's /_matrix/.
func matrix_api(l *linked, path string, query map[string]string) string {
	address := l.get("base") + "/_matrix/" + path
	if len(query) > 0 {
		values := url.Values{}
		for key, value := range query {
			values.Set(key, value)
		}
		address += "?" + values.Encode()
	}
	return address
}

// matrix_error_code reads the error code of a failed answer.
func matrix_error_code(body []byte) string {
	var answer struct {
		Code string `json:"errcode"`
	}
	json.Unmarshal(body, &answer)
	return answer.Code
}

// matrix_link signs in with the fields of the form - the address or user
// name, the password and the server where the address does not name it - as
// a new device named for this server, and answers the account and what to
// store.
func matrix_link(ctx context.Context, user *User, fields map[string]string) (*linked_profile, map[string]any, error) {
	address, server, err := matrix_address(fields["username"], fields["server"])
	if err != nil {
		return nil, nil, err
	}
	if err := host_allowed(user, "", server); err != nil {
		return nil, nil, err
	}
	l := &linked{user: user, kind: "matrix", data: map[string]any{"server": server, "base": matrix_discover(ctx, user, server)}}
	var flows struct {
		Flows []struct {
			Type string `json:"type"`
		} `json:"flows"`
	}
	status, body, err := l.json(ctx, "GET", matrix_api(l, "client/v3/login", nil), nil, &flows)
	if err != nil {
		return nil, nil, err
	}
	if status != 200 {
		return nil, nil, fmt.Errorf("the server does not offer a sign-in: %v", linked_failure(status, body))
	}
	offered := false
	for _, flow := range flows.Flows {
		if flow.Type == "m.login.password" {
			offered = true
		}
	}
	if !offered {
		return nil, nil, fmt.Errorf("the server does not sign in with a password")
	}
	device := "Mochi"
	var session struct {
		User    string `json:"user_id"`
		Token   string `json:"access_token"`
		Device  string `json:"device_id"`
		Refresh string `json:"refresh_token"`
		Expires int64  `json:"expires_in_ms"`
	}
	l.set("token", "")
	status, body, err = l.json(ctx, "POST", matrix_api(l, "client/v3/login", nil), map[string]any{
		"type":                        "m.login.password",
		"identifier":                  map[string]any{"type": "m.id.user", "user": address},
		"password":                    fields["password"],
		"initial_device_display_name": device,
		"refresh_token":               true,
	}, &session)
	if err != nil {
		return nil, nil, err
	}
	if status == 403 || status == 401 {
		return nil, nil, fmt.Errorf("the server did not accept the sign-in: %v", linked_failure(status, body))
	}
	if status != 200 || session.Token == "" || session.User == "" {
		return nil, nil, fmt.Errorf("the sign-in failed: %v", linked_failure(status, body))
	}
	l.set("token", session.Token)
	l.set("refresh", session.Refresh)
	l.set("device", session.Device)
	if session.Expires > 0 {
		l.set("expires", now()+session.Expires/1000)
	}
	// The account the server answers is the one asked for: the address typed
	// whole, or, for a user name, that name on whatever server the typed one
	// delegates to. The device made for another is signed out again.
	if !matrix_answered(session.User, address, strings.HasPrefix(strings.TrimSpace(fields["username"]), "@")) {
		matrix_logout(ctx, l)
		return nil, nil, fmt.Errorf("the server signed in an account other than the one asked for")
	}
	profile, err := matrix_profile(ctx, l, session.User)
	if err != nil {
		return nil, nil, err
	}
	return profile, l.data, nil
}

// matrix_answered says whether the user id a server answered a sign-in with
// is a user id, and the account asked for: the same address, case aside,
// where the whole address was typed (whole), else the same user name, the
// server's name being its own and not always the one typed.
func matrix_answered(answered string, asked string, whole bool) bool {
	if !resolve_matrix_re.MatchString(answered) {
		return false
	}
	if whole {
		return strings.EqualFold(answered, asked)
	}
	name := func(address string) string {
		local, _, _ := strings.Cut(strings.TrimPrefix(address, "@"), ":")
		return local
	}
	return strings.EqualFold(name(answered), name(asked))
}

// matrix_profile reads the account's public profile.
func matrix_profile(ctx context.Context, l *linked, address string) (*linked_profile, error) {
	profile := &linked_profile{ID: address, Address: address, Name: address[1:strings.IndexByte(address, ':')], URL: "https://matrix.to/#/" + address, Server: l.get("server")}
	var answer struct {
		Name   string `json:"displayname"`
		Avatar string `json:"avatar_url"`
	}
	status, _, err := l.json(ctx, "GET", matrix_api(l, "client/v3/profile/"+url.PathEscape(address), nil), nil, &answer)
	if err == nil && status == 200 {
		if answer.Name != "" {
			profile.Name = answer.Name
		}
		if path := content_download(answer.Avatar); path != "" {
			profile.Avatar = l.get("base") + path
		}
	}
	return profile, nil
}

// matrix_renewals hold a linked Matrix account's renewal, striped by user and
// account. The account has several copies in memory at once (its session's,
// its encryption device's, each app call's), and a refresh token is spent
// once: two copies renewing in turn would each spend the one they read, and
// the second be refused while the account's sign-in is still good.
var matrix_renewals [16]sync.Mutex

// matrix_renewal_hold takes the hold on a linked account's renewal and answers
// the function that lets it go.
func matrix_renewal_hold(l *linked) func() {
	digest := fnv.New32a()
	digest.Write([]byte(l.user.UID + "\x00" + l.id))
	hold := &matrix_renewals[digest.Sum32()%uint32(len(matrix_renewals))]
	hold.Lock()
	return hold.Unlock
}

// matrix_renewed takes into l the credentials the account's row holds now,
// read under the renewal's hold. It answers true where another copy, or
// another request on this one, renewed since the token was refused: the row's
// access token is not the refused one, so l goes on with it and spends
// nothing. What is taken is not marked changed, the row holding it already.
func matrix_renewed(l *linked, refused string) (bool, error) {
	row, err := db_user_brief(l.user, "user").row("select data from accounts where id=?", l.id)
	if row == nil {
		return false, err
	}
	stored := account_data(row)
	l.lock.Lock()
	defer l.lock.Unlock()
	if refresh, _ := stored["refresh"].(string); refresh != "" {
		l.data["refresh"] = refresh
	}
	token, _ := stored["token"].(string)
	if token == "" || token == refused {
		return false, nil
	}
	l.data["token"] = token
	for _, key := range []string{"refresh", "expires", "error"} {
		if value, found := stored[key]; found {
			l.data[key] = value
		} else {
			delete(l.data, key)
		}
	}
	return true, nil
}

// matrix_settle sets keys of a linked Matrix account's data, and removes those
// given nil, only where its row still holds the credentials they come from:
// the refresh token given, and the access token given or none. It answers
// whether it did. The account linked again meanwhile holds others, and what
// became of the old ones is nothing to it. The check and the write are one
// statement, so linking again (linked_store) need not wait for a renewal's
// hold, nor for the server the renewal waits on.
func matrix_settle(l *linked, token string, refresh string, changes map[string]any) (bool, error) {
	row, err := db_user_brief(l.user, "user").row("update accounts set data=json_patch(data, ?) where id=? and coalesce(json_extract(data, '$.refresh'), '')=? and coalesce(json_extract(data, '$.token'), '') in ('', ?) returning id", json_encode(changes), l.id, refresh, token)
	if err != nil {
		warn("Linked matrix account %s: saving its data failed: %v", l.id, err)
	}
	return row != nil, err
}

// A matrix_renewal keeps a renewal whose write failed, with the credentials
// the row must still hold when the write is tried again.
type matrix_renewal struct {
	token   string
	refresh string
	changes map[string]any
}

// matrix_save_pending tries a renewal's guarded write again. l.lock is held.
// A row with other credentials has moved on and the old write is dropped.
func (l *linked) matrix_save_pending() error {
	pending := l.matrix_pending
	if pending == nil {
		return nil
	}
	_, err := matrix_settle(l, pending.token, pending.refresh, pending.changes)
	if err == nil {
		l.matrix_pending = nil
	}
	return err
}

// matrix_checks_token reports whether a usual Matrix session or verification
// request requires authentication. A public request can succeed on its own.
func matrix_checks_token(path string) bool {
	return strings.HasSuffix(path, "/_matrix/client/v3/sync") || strings.HasSuffix(path, "/_matrix/client/v3/account/whoami")
}

// matrix_confirmed clears the warning after the server accepted the token
// sent in a request. A relinked account has its own warning and keeps it.
func (l *linked) matrix_confirmed(token string) {
	l.lock.Lock()
	defer l.lock.Unlock()
	if pending := l.matrix_pending; pending != nil && pending.changes["token"] == token {
		pending.changes["error"] = nil
		if l.matrix_save_pending() == nil {
			delete(l.data, "error")
		}
		return
	}
	_, err := db_user_brief(l.user, "user").row("update accounts set data=json_remove(data, '$.error') where id=? and json_extract(data, '$.token')=? and json_type(data, '$.error') is not null returning id", l.id, token)
	if err != nil {
		warn("Linked matrix account %s: clearing its sign-in error failed: %v", l.id, err)
	} else if l.data["token"] == token {
		delete(l.data, "error")
	}
}

// matrix_renew renews the access token with the refresh token, one copy of
// the account at a time, taking up instead a renewal another copy made, or
// the tokens of the account linked again. It answers linked_signed_out, with
// the error kept on the account, only where the server refuses the refresh
// token: any other failure may pass, and is answered as it is.
func matrix_renew(ctx context.Context, l *linked, refused string) error {
	release := matrix_renewal_hold(l)
	defer release()
	l.lock.Lock()
	err := l.matrix_save_pending()
	l.lock.Unlock()
	if err != nil {
		return err
	}
	if renewed, err := matrix_renewed(l, refused); err != nil || renewed {
		return err
	}
	refresh := l.get("refresh")
	signed_out := func() error {
		kept, err := matrix_settle(l, refused, refresh, map[string]any{"error": linked_signed_out.Error()})
		if err != nil {
			return err
		}
		if !kept {
			if renewed, err := matrix_renewed(l, refused); err != nil || renewed {
				return err
			}
		}
		return linked_signed_out
	}
	if refresh == "" {
		return signed_out()
	}
	var session struct {
		Token   string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Expires int64  `json:"expires_in_ms"`
	}
	// The refresh goes without the access token, which stays as it is, in
	// memory and in the row, until a new one comes: a refresh refused or
	// failed never leaves the account without the credential it had.
	status, body, err := l.json(context.WithValue(ctx, linked_unsigned{}, true), "POST", matrix_api(l, "client/v3/refresh", nil), map[string]any{"refresh_token": refresh}, &session)
	if err != nil {
		return err
	}
	if status == 401 || status == 403 {
		return signed_out()
	}
	if status != 200 {
		return linked_failure(status, body)
	}
	if session.Token == "" {
		return fmt.Errorf("the token refresh answered no token")
	}
	changes := map[string]any{"token": session.Token}
	if session.Refresh != "" {
		changes["refresh"] = session.Refresh
	}
	if session.Expires > 0 {
		changes["expires"] = now() + session.Expires/1000
	}
	kept, err := matrix_settle(l, refused, refresh, changes)
	if err == nil && !kept {
		if renewed, err := matrix_renewed(l, refused); err != nil || renewed {
			return err
		}
		return fmt.Errorf("the account changed during token renewal")
	}
	l.lock.Lock()
	defer l.lock.Unlock()
	for key, value := range changes {
		l.data[key] = value
	}
	if err != nil {
		l.matrix_pending = &matrix_renewal{token: refused, refresh: refresh, changes: changes}
	}
	return nil
}

// matrix_verify checks the token with the server.
func matrix_verify(ctx context.Context, l *linked) error {
	var answer struct {
		User string `json:"user_id"`
	}
	status, body, err := l.json(ctx, "GET", matrix_api(l, "client/v3/account/whoami", nil), nil, &answer)
	if err != nil {
		return err
	}
	if status == 401 {
		return linked_signed_out
	}
	if status != 200 || answer.User != l.get("id") {
		return linked_failure(status, body)
	}
	return nil
}

// matrix_logout ends the device's session when the account is unlinked, best
// effort.
func matrix_logout(ctx context.Context, l *linked) {
	if l.get("token") == "" {
		return
	}
	l.json(ctx, "POST", matrix_api(l, "client/v3/logout", nil), map[string]any{}, nil)
}

// matrix_request sends an app's own request on the server's interface.
func matrix_request(ctx context.Context, l *linked, method string, path string, query map[string]string, body any) (int, []byte, error) {
	return l.json(ctx, method, matrix_api(l, path, query), body, nil)
}

// === The account's conversations ===
//
// The sync loop reads each sync as conversation events (conversations.go): a
// joined room's messages, edits and redactions, who is typing and how far
// each member has read, its name, members and whether it is encrypted; an
// invitation; a room left; other people's presence. A message this device
// sent is left out, since the app keeps it already. The user's own presence
// is sent as they share it, with every sync and whenever it changes.

// matrix_filter is the sync filter: the latest messages of each room, and a
// room's members as they speak rather than all at once.
const matrix_filter = `{"room":{"timeline":{"limit":20},"state":{"lazy_load_members":true}}}`

// matrix_typing_timeout is how long the server shows the user typing without
// a fresh word.
const matrix_typing_timeout = 10000

// A matrix_event is an event of a sync.
type matrix_event struct {
	Type     string         `json:"type"`
	Sender   string         `json:"sender"`
	ID       string         `json:"event_id"`
	Key      *string        `json:"state_key"`
	Time     int64          `json:"origin_server_ts"`
	Content  map[string]any `json:"content"`
	Redacts  string         `json:"redacts"`
	Unsigned struct {
		Transaction string `json:"transaction_id"`
	} `json:"unsigned"`
	// Warning is what the account's device warns of the device an encrypted
	// event was read from (encryption_warning), never sent or kept.
	Warning string `json:"-"`
}

type matrix_events struct {
	Events []matrix_event `json:"events"`
}

// A matrix_sync is a sync's answer, as far as the loop reads it.
type matrix_sync struct {
	Next  string `json:"next_batch"`
	Rooms struct {
		Join map[string]struct {
			Summary struct {
				Heroes []string `json:"m.heroes"`
				Joined *int     `json:"m.joined_member_count"`
			} `json:"summary"`
			State     matrix_events `json:"state"`
			Timeline  matrix_events `json:"timeline"`
			Ephemeral matrix_events `json:"ephemeral"`
		} `json:"join"`
		Invite map[string]struct {
			State matrix_events `json:"invite_state"`
		} `json:"invite"`
		Leave map[string]json.RawMessage `json:"leave"`
	} `json:"rooms"`
	Presence matrix_events `json:"presence"`
	Data     matrix_events `json:"account_data"`
	Retry    int64         `json:"retry_after_ms"`
}

// A matrix_state is what the loop keeps between syncs: who is typing in each
// room, which rooms are one-to-one, and the names members go by. The engine's
// rooms (rooms.go) read their events with one too, and download is where each
// reads a file from.
type matrix_state struct {
	user     string
	typing   map[string][]string
	direct   map[string]bool
	names    map[string]string
	download func(mxc string) string
	// decrypt reads an encrypted event as the event it carries, nil where
	// the account's device cannot yet, and remember keeps the key of an
	// encrypted file by the address it is fetched at and the event that
	// carried it (encryption.go).
	decrypt  func(ctx context.Context, room string, e *matrix_event) *matrix_event
	remember func(event string, address string, file map[string]any)
	// verify hands the account's device a step of a verification in a room,
	// which is its to answer and never a message.
	verify func(ctx context.Context, room string, e *matrix_event)
}

// matrix_presence is how a Matrix account shows a status of Mochi's.
func matrix_presence(status string) string {
	switch status {
	case "online":
		return "online"
	case "away", "busy":
		return "unavailable"
	}
	return "offline"
}

// matrix_run is the account's sync loop: the app is told the session began,
// then each sync waits at the server for events and hands what arrives to
// linked_inbound, with the position kept on the account so a restart carries
// on. It returns when the connection fails, to be run again, or with
// linked_signed_out when the server no longer accepts the account.
func matrix_run(ctx context.Context, l *linked, s *linked_session) error {
	ctx = linked_session_context(ctx)
	since := l.get("since")
	state := &matrix_state{user: l.get("id"), typing: map[string][]string{}, direct: map[string]bool{}, names: map[string]string{}, download: func(mxc string) string { return matrix_download(l, mxc) }}
	// The account's encryption device (encryption.go), which reads the
	// encrypted events and takes what each sync brings it. One that does not
	// open is tried again as the session goes on (encryption_matrix_retry);
	// meanwhile what the syncs bring it is kept for it in the account's
	// backlog (encryption_miss), a restart between, and its encrypted events
	// wait for it, so they are read once it opens and their keys come.
	// Only this loop reads state and device.
	var device *encryption_matrix
	open := func(d *encryption_matrix) {
		device = d
		state.decrypt, state.remember, state.verify = d.decrypt, d.remember, d.dispatch
		d.missed(ctx, since)
	}
	if d, failure := encryption_matrix_of(l.user, l.id); failure != nil {
		info("Linked Matrix account %s: no encryption device yet: %v", l.id, failure)
		state.decrypt = func(ctx context.Context, room string, e *matrix_event) *matrix_event {
			encryption_wait(l.user, l.id, room, e)
			return nil
		}
	} else {
		open(d)
	}
	linked_inbound(l.user, l.id, "matrix", []map[string]any{{"kind": "session"}})
	shown := matrix_announce(ctx, l, "")
	done := make(chan struct{})
	announced := make(chan struct{})
	// A session ended as its user goes quiet (user_quiet), closing or
	// suspended, shows them offline as it ends, after any telling still
	// going: the ending cancels the session's requests, and what told of the
	// change may not have gone out before it (user_close, user_suspend).
	defer func() {
		close(done)
		if user_quiet_now(l.user.UID) {
			<-announced
			matrix_offline(l)
		}
	}()
	go func() {
		defer close(announced)
		for {
			select {
			case <-s.presence:
				// One that panics is shown again at the next change.
				guard("Matrix presence", nil, func() { shown = matrix_announce(ctx, l, shown) })
			case <-done:
				return
			}
		}
	}()
	for {
		status, _ := linked_presence(l)
		query := map[string]string{"timeout": strconv.FormatInt(matrix_sync_timeout.Milliseconds(), 10), "filter": matrix_filter, "set_presence": matrix_presence(status)}
		if since != "" {
			query["since"] = since
		}
		var sync matrix_sync
		bounded, cancel := context.WithTimeout(ctx, matrix_sync_timeout+linked_timeout)
		code, body, err := l.json(bounded, "GET", matrix_api(l, "client/v3/sync", query), nil, &sync)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		// A sync over the session's budget waits for the next window rather
		// than ending the session.
		var limited *RateLimitError
		if errors.As(err, &limited) {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Duration(max(limited.Retry, 1)) * time.Second):
			}
			continue
		}
		if err != nil {
			return err
		}
		switch {
		case code == 401:
			return linked_signed_out
		case code == 429:
			wait := time.Duration(sync.Retry) * time.Millisecond
			if wait <= 0 {
				wait = 10 * time.Second
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(wait):
			}
			continue
		case code != 200:
			return linked_failure(code, body)
		}
		s.connected.Store(true)
		s.outage.Store(nil)
		if device == nil {
			if d := encryption_matrix_retry(l.user, l.id); d != nil {
				open(d)
			}
		}
		if device != nil {
			device.sync(ctx, body, since)
		} else {
			encryption_miss(l.user, l.id, body)
		}
		if events := state.read(&sync); len(events) > 0 {
			linked_inbound(l.user, l.id, "matrix", events)
		}
		if sync.Next != "" && sync.Next != since {
			since = sync.Next
			l.store("since", since)
		}
	}
}

// read turns a sync into conversation events.
func (state *matrix_state) read(sync *matrix_sync) []map[string]any {
	var events []map[string]any
	// Which rooms are one-to-one, as the account's own data says.
	for _, e := range sync.Data.Events {
		if e.Type != "m.direct" {
			continue
		}
		direct := map[string]bool{}
		for _, rooms := range e.Content {
			list, _ := rooms.([]any)
			for _, room := range list {
				if id, ok := room.(string); ok {
					direct[id] = true
				}
			}
		}
		state.direct = direct
	}
	for room, joined := range sync.Rooms.Join {
		information := map[string]any{"kind": "room", "conversation": room, "room": !state.direct[room], "direct": state.direct[room]}
		if joined.Summary.Joined != nil {
			information["count"] = *joined.Summary.Joined
		}
		var members []map[string]any
		for _, e := range append(append([]matrix_event{}, joined.State.Events...), joined.Timeline.Events...) {
			if e.Key == nil {
				continue
			}
			switch e.Type {
			case "m.room.name":
				if name, _ := e.Content["name"].(string); name != "" {
					information["name"] = name
				}
			case "m.room.encryption":
				information["encrypted"] = true
			case "m.room.member":
				user := *e.Key
				membership, _ := e.Content["membership"].(string)
				name, _ := e.Content["displayname"].(string)
				if name != "" {
					state.names[room+" "+user] = name
				}
				if user == state.user {
					continue
				}
				members = append(members, map[string]any{"kind": "member", "conversation": room, "id": user, "name": name, "left": membership != "join" && membership != "invite"})
			}
		}
		// The members a room without a name is called after, as other clients
		// show it.
		var heroes []any
		for _, hero := range joined.Summary.Heroes {
			heroes = append(heroes, map[string]any{"id": hero, "name": state.names[room+" "+hero]})
		}
		if len(heroes) > 0 {
			information["heroes"] = heroes
		}
		events = append(events, information)
		events = append(events, members...)
		for _, e := range joined.Timeline.Events {
			if event := state.timeline(room, &e); event != nil {
				events = append(events, event)
			}
		}
		for _, e := range joined.Ephemeral.Events {
			events = append(events, state.ephemeral(room, &e)...)
		}
	}
	for room, invited := range sync.Rooms.Invite {
		invite := map[string]any{"kind": "invite", "conversation": room, "name": ""}
		for _, e := range invited.State.Events {
			switch {
			case e.Type == "m.room.name":
				invite["name"], _ = e.Content["name"].(string)
			case e.Type == "m.room.member" && e.Key != nil && *e.Key == state.user:
				invite["from"] = e.Sender
				direct, _ := e.Content["is_direct"].(bool)
				invite["direct"] = direct
			}
		}
		if invite["from"] != nil {
			events = append(events, invite)
		}
	}
	for room := range sync.Rooms.Leave {
		delete(state.typing, room)
		events = append(events, map[string]any{"kind": "room", "conversation": room, "left": true})
	}
	for _, e := range sync.Presence.Events {
		if e.Type != "m.presence" || e.Sender == state.user {
			continue
		}
		presence, _ := e.Content["presence"].(string)
		status := "offline"
		switch presence {
		case "online":
			status = "online"
		case "unavailable":
			status = "away"
		}
		message, _ := e.Content["status_msg"].(string)
		events = append(events, map[string]any{"kind": "presence", "from": e.Sender, "status": status, "message": message})
	}
	return events
}

// timeline reads one event of a room's timeline: a message, an edit, an
// encrypted message, or a redaction.
func (state *matrix_state) timeline(room string, e *matrix_event) map[string]any {
	own := e.Sender == state.user
	// What this device sent carries its transaction id; the app has it.
	if own && e.Unsigned.Transaction != "" {
		return nil
	}
	// An encrypted event is what it carries, still marked encrypted. A
	// redaction is not among what one may carry: the room's rules judge a
	// redaction's sender, and its server applies it, only where it comes as
	// one, which a server cannot read inside an encrypted event, so one that
	// came encrypted is nothing.
	sealed := e.Type == "m.room.encrypted"
	if sealed && state.decrypt != nil {
		if decrypted := state.decrypt(context.Background(), room, e); decrypted != nil {
			if decrypted.Type == "m.room.redaction" {
				return nil
			}
			e = decrypted
		}
	}
	if strings.HasPrefix(e.Type, "m.key.verification.") || (e.Type == "m.room.message" && e.Content["msgtype"] == "m.key.verification.request") {
		if state.verify != nil {
			state.verify(context.Background(), room, e)
		}
		return nil
	}
	switch e.Type {
	case "m.room.redaction":
		redacts := e.Redacts
		if redacts == "" {
			redacts, _ = e.Content["redacts"].(string)
		}
		if redacts == "" {
			return nil
		}
		// The room's rules allowed its sender the redaction before it came
		// here, so it withdraws another's message as a room's moderation
		// does: a homeserver gives its clients only a redaction it applied,
		// and the engine tells a hosted account's apps only one it applied
		// (rooms_redact).
		return map[string]any{"kind": "delete", "conversation": room, "from": e.Sender, "id": redacts, "own": own, "moderated": true}
	case "m.reaction":
		relates, _ := e.Content["m.relates_to"].(map[string]any)
		relation, _ := relates["rel_type"].(string)
		target, _ := relates["event_id"].(string)
		key, _ := relates["key"].(string)
		if relation != "m.annotation" || target == "" || key == "" || e.ID == "" {
			return nil
		}
		return map[string]any{"kind": "reaction", "conversation": room, "from": e.Sender, "id": target, "reaction": key, "event": e.ID, "own": own}
	case "m.room.encrypted":
		// Its key not come: an edit or a reaction comes once it can be read,
		// a message is shown waiting and filled in then.
		relates, _ := e.Content["m.relates_to"].(map[string]any)
		if relation, _ := relates["rel_type"].(string); relation == "m.replace" || relation == "m.annotation" {
			return nil
		}
		return map[string]any{"kind": "message", "conversation": room, "room": !state.direct[room], "from": e.Sender, "name": state.names[room+" "+e.Sender], "id": e.ID, "body": "", "created": e.Time / 1000, "own": own, "encrypted": true}
	case "m.room.message", "m.sticker":
	default:
		return nil
	}
	if e.Key != nil || e.ID == "" {
		return nil
	}
	relates, _ := e.Content["m.relates_to"].(map[string]any)
	relation, _ := relates["rel_type"].(string)
	if relation == "m.replace" {
		replaced, _ := relates["event_id"].(string)
		updated, _ := e.Content["m.new_content"].(map[string]any)
		body, _ := updated["body"].(string)
		if replaced == "" || body == "" {
			return nil
		}
		edit := map[string]any{"kind": "edit", "conversation": room, "from": e.Sender, "id": replaced, "body": body, "own": own}
		if markdown := matrix_content_markdown(updated); markdown != "" {
			edit["markdown"] = markdown
		}
		if e.Warning != "" {
			edit["warning"] = e.Warning
		}
		return edit
	}
	body, _ := e.Content["body"].(string)
	message := map[string]any{"kind": "message", "conversation": room, "room": !state.direct[room], "from": e.Sender, "name": state.names[room+" "+e.Sender], "id": e.ID, "created": e.Time / 1000, "own": own, "encrypted": sealed}
	// Read from a device the user distrusted, or one whose keys are not
	// those it was sent with: shown, with the warning.
	if e.Warning != "" {
		message["warning"] = e.Warning
	}
	if relation == "m.thread" {
		message["thread"], _ = relates["event_id"].(string)
	} else if reply, _ := relates["m.in_reply_to"].(map[string]any); reply != nil {
		message["reply"], _ = reply["event_id"].(string)
		body = matrix_unquote(body)
	}
	// The formatted text, where it came with HTML, as the app's Markdown.
	// A reply's HTML carries its quoted fallback in mx-reply, which goes.
	markdown := matrix_content_markdown(e.Content)
	kind, _ := e.Content["msgtype"].(string)
	if e.Type == "m.sticker" {
		kind = "m.image"
	}
	switch kind {
	case "m.image", "m.file", "m.video", "m.audio":
		mxc, _ := e.Content["url"].(string)
		// An encrypted room's file is encrypted, its key in the message.
		keyed, _ := e.Content["file"].(map[string]any)
		if mxc == "" && keyed != nil {
			mxc, _ = keyed["url"].(string)
		}
		address := state.download(mxc)
		if address == "" {
			return nil
		}
		// The key is kept for this message alone, and only where the
		// message came encrypted: one in the clear is anyone's to write.
		if sealed && keyed != nil && state.remember != nil {
			state.remember(e.ID, address, keyed)
		}
		name, _ := e.Content["filename"].(string)
		if name == "" {
			name = body
		}
		file := map[string]any{"url": address, "name": name}
		if information, _ := e.Content["info"].(map[string]any); information != nil {
			if mime, _ := information["mimetype"].(string); mime != "" {
				file["type"] = mime
			}
			if size, ok := information["size"].(float64); ok {
				file["size"] = int64(size)
			}
		}
		message["files"] = []any{file}
		// A body beside a file name is the file's caption.
		if body == name {
			body = ""
			markdown = ""
		}
	case "m.emote":
		body = "* " + body
		if markdown != "" {
			markdown = "\\* " + markdown
		}
	}
	message["body"] = body
	if markdown != "" {
		message["markdown"] = markdown
	}
	return message
}

// matrix_unquote takes off the quoted message a reply begins with for clients
// that do not read replies.
func matrix_unquote(body string) string {
	if !strings.HasPrefix(body, "> ") {
		return body
	}
	lines := strings.Split(body, "\n")
	i := 0
	for i < len(lines) && strings.HasPrefix(lines[i], ">") {
		i++
	}
	if i < len(lines) && lines[i] == "" {
		i++
	}
	return strings.Join(lines[i:], "\n")
}

// matrix_content_markdown is the Markdown of a message's content where it
// came formatted, as Matrix's HTML (formatted_body), or empty.
func matrix_content_markdown(content map[string]any) string {
	if format, _ := content["format"].(string); format != "org.matrix.custom.html" {
		return ""
	}
	formatted, _ := content["formatted_body"].(string)
	if formatted == "" {
		return ""
	}
	return matrix_markdown(formatted)
}

// matrix_markdown is a message's Matrix HTML as the small Markdown subset
// chat writes and lib/web's text-format.ts reads: bold, italic, struck,
// code, code blocks, quotes, bulleted and numbered lists, and http, https and
// mailto links. Any other element is its text, and a reply's quoted fallback
// (mx-reply) goes. Every character of the text that would read as
// formatting is escaped, so a 2*3*4 or a snake_case comes as it was written.
// It writes as the chat composer's docToMarkdown does
// (apps/chat/web/src/features/chats/editor/markdown.ts), so the two agree:
// italics on part of a word are dropped, and a nested list or a list item's
// further paragraphs flatten, the format having neither. Empty where no text
// is left.
func matrix_markdown(source string) string {
	nodes, err := html.ParseFragment(strings.NewReader(source), &html.Node{Type: html.ElementNode, Data: "div", DataAtom: atom.Div})
	if err != nil {
		return ""
	}
	w := &matrix_writer{}
	for _, n := range nodes {
		w.walk(n, matrix_marks{})
	}
	return strings.Join(w.finish(), "\n")
}

// How deep quotes nest before the rest is left unquoted, as text-format.ts's
// MAX_DEPTH bounds its reading.
const matrix_markdown_depth = 8

// matrix_marks is the formatting a run of text carries.
type matrix_marks struct {
	bold, italic, strike, code bool
	link                       string
}

type matrix_segment struct {
	text  string
	marks matrix_marks
}

// matrix_writer gathers the Markdown lines of a run of HTML: finished blocks,
// and the inline text of the paragraph being read.
type matrix_writer struct {
	lines []string
	run   []matrix_segment
	depth int
}

func (w *matrix_writer) walk(n *html.Node, marks matrix_marks) {
	switch n.Type {
	case html.TextNode:
		w.text(n.Data, marks)
		return
	case html.ElementNode:
	default:
		return
	}
	switch n.Data {
	case "mx-reply", "script", "style", "head", "title", "template", "noscript":
		return
	case "br":
		w.run = append(w.run, matrix_segment{"\n", marks})
		return
	case "img":
		// An inline image, such as a custom emoji, is its description.
		w.text(matrix_attribute(n, "alt"), marks)
		return
	case "strong", "b":
		marks.bold = true
	case "em", "i":
		marks.italic = true
	case "del", "s", "strike":
		marks.strike = true
	case "code":
		marks.code = true
	case "a":
		if href := matrix_href(matrix_attribute(n, "href")); href != "" {
			marks.link = href
		}
	case "pre":
		w.pre(n, marks)
		return
	case "blockquote":
		w.quote(n, marks)
		return
	case "ul", "ol":
		w.list(n, marks)
		return
	case "td", "th":
		w.children(n, marks)
		w.text(" ", marks)
		return
	case "p", "div", "li", "h1", "h2", "h3", "h4", "h5", "h6", "hr", "table", "caption", "thead", "tbody", "tfoot", "tr", "details", "summary", "section", "article", "header", "footer", "aside", "nav", "figure", "figcaption", "address", "dl", "dt", "dd":
		w.flush()
		w.children(n, marks)
		w.flush()
		return
	}
	w.children(n, marks)
}

func (w *matrix_writer) children(n *html.Node, marks matrix_marks) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		w.walk(c, marks)
	}
}

// text adds text to the paragraph, its white space collapsed as HTML shows
// it.
func (w *matrix_writer) text(s string, marks matrix_marks) {
	var b strings.Builder
	space := w.spaced()
	for _, r := range s {
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\f' {
			if !space {
				b.WriteByte(' ')
			}
			space = true
			continue
		}
		b.WriteRune(r)
		space = false
	}
	if b.Len() > 0 {
		w.run = append(w.run, matrix_segment{b.String(), marks})
	}
}

// spaced is whether the paragraph so far ends where a space would show
// nothing: at its start, after a space, or after a line break.
func (w *matrix_writer) spaced() bool {
	if len(w.run) == 0 {
		return true
	}
	last := w.run[len(w.run)-1].text
	return strings.HasSuffix(last, " ") || strings.HasSuffix(last, "\n")
}

// add finishes the paragraph and adds a block's lines after it, a blank line
// between.
func (w *matrix_writer) add(lines []string) {
	w.flush()
	w.append(lines)
}

func (w *matrix_writer) append(lines []string) {
	for len(lines) > 0 && lines[0] == "" {
		lines = lines[1:]
	}
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) == 0 {
		return
	}
	if len(w.lines) > 0 && w.lines[len(w.lines)-1] != "" {
		w.lines = append(w.lines, "")
	}
	w.lines = append(w.lines, lines...)
}

// flush writes the paragraph read so far as lines: one per line break, each
// with its formatting as markers and a backslash before a first character
// that would start a quote, list or code fence.
func (w *matrix_writer) flush() {
	if len(w.run) == 0 {
		return
	}
	var lines []string
	var line []matrix_segment
	end := func() {
		lines = append(lines, matrix_block_escape(strings.TrimRightFunc(matrix_render(line, 0, "", ""), unicode.IsSpace)))
		line = nil
	}
	for _, s := range w.run {
		parts := strings.Split(s.text, "\n")
		for i, part := range parts {
			if i > 0 {
				end()
			}
			if part != "" {
				line = append(line, matrix_segment{part, s.marks})
			}
		}
	}
	end()
	w.run = nil
	w.append(lines)
}

func (w *matrix_writer) finish() []string {
	w.flush()
	return w.lines
}

// pre writes a code block: its text as written, fenced. Code holding a line
// that would close the fence goes as a line of inline code per line instead.
func (w *matrix_writer) pre(n *html.Node, marks matrix_marks) {
	text := strings.TrimSuffix(strings.ReplaceAll(matrix_text(n), "\r\n", "\n"), "\n")
	if strings.TrimSpace(text) == "" {
		return
	}
	lines := strings.Split(text, "\n")
	for _, line := range lines {
		if matrix_fence_close.MatchString(line) {
			w.flush()
			marks.code = true
			for i, line := range lines {
				if i > 0 {
					w.run = append(w.run, matrix_segment{"\n", marks})
				}
				if line != "" {
					w.run = append(w.run, matrix_segment{line, marks})
				}
			}
			w.flush()
			return
		}
	}
	w.add(append(append([]string{"```"}, lines...), "```"))
}

// quote writes a quote, its lines after "> ". Past the depth the reader
// follows, a quote is its text.
func (w *matrix_writer) quote(n *html.Node, marks matrix_marks) {
	inner := &matrix_writer{depth: w.depth + 1}
	inner.children(n, marks)
	lines := inner.finish()
	if w.depth >= matrix_markdown_depth {
		w.add(lines)
		return
	}
	quoted := make([]string, len(lines))
	for i, line := range lines {
		if line == "" {
			quoted[i] = ">"
		} else {
			quoted[i] = "> " + line
		}
	}
	w.add(quoted)
}

// list writes a list, an item a line. A nested list follows its item as
// further items, and an item's text is one line.
func (w *matrix_writer) list(n *html.Node, marks matrix_marks) {
	ordered := n.Data == "ol"
	number := 1
	if start, err := strconv.Atoi(strings.TrimSpace(matrix_attribute(n, "start"))); ordered && err == nil && start >= 0 && start <= 999999999 {
		number = start
	}
	var lines []string
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.TextNode && strings.TrimSpace(c.Data) == "" {
			continue
		}
		item := &matrix_writer{depth: w.depth}
		if c.Type == html.ElementNode && c.Data == "li" {
			item.children(c, marks)
		} else {
			item.walk(c, marks)
		}
		var text, nested []string
		for _, line := range item.finish() {
			if line == "" {
				continue
			}
			if matrix_list_line.MatchString(line) {
				nested = append(nested, line)
			} else {
				text = append(text, strings.TrimSpace(line))
			}
		}
		marker := "- "
		if ordered {
			marker = strconv.Itoa(number) + ". "
			number++
		}
		if len(text) > 0 {
			lines = append(lines, marker+strings.Join(text, " "))
		}
		lines = append(lines, nested...)
	}
	w.add(lines)
}

var (
	matrix_fence_open  = regexp.MustCompile("^ {0,3}```[^`]*$")
	matrix_fence_close = regexp.MustCompile("^ {0,3}```\\s*$")
	matrix_quote_line  = regexp.MustCompile("^ {0,3}>(?: .*|$)")
	matrix_list_line   = regexp.MustCompile(`^ {0,3}(?:[-*+]|\d{1,9}[.)]) +\S`)
	matrix_numbered    = regexp.MustCompile(`^( {0,3}\d{1,9})[.)]`)
)

// matrix_block_escape is a line of text with a backslash before what would
// make it a quote, list or code fence, as text-format.ts's escapeBlockStart.
func matrix_block_escape(line string) string {
	if !matrix_quote_line.MatchString(line) && !matrix_list_line.MatchString(line) && !matrix_fence_open.MatchString(line) {
		return line
	}
	if m := matrix_numbered.FindStringSubmatch(line); m != nil {
		return m[1] + "\\" + line[len(m[1]):]
	}
	indent := len(line) - len(strings.TrimLeft(line, " "))
	return line[:indent] + "\\" + line[indent:]
}

// matrix_render writes a line's segments as Markdown, one kind of mark per
// level, outermost first: link, bold, italic, struck, code. before and after
// are the characters just outside them, which decide whether a marker would
// sit inside a word. As markdown.ts's render, always escaping.
func matrix_render(segments []matrix_segment, level int, before string, after string) string {
	if level == 5 {
		var b strings.Builder
		for _, s := range segments {
			b.WriteString(matrix_escape(s.text))
		}
		return b.String()
	}
	key := func(s matrix_segment) string {
		switch level {
		case 0:
			return s.marks.link
		case 1:
			return matrix_flag(s.marks.bold)
		case 2:
			return matrix_flag(s.marks.italic)
		case 3:
			return matrix_flag(s.marks.strike)
		}
		return matrix_flag(s.marks.code)
	}
	var b strings.Builder
	for index := 0; index < len(segments); {
		group := key(segments[index])
		end := index
		for end < len(segments) && key(segments[end]) == group {
			end++
		}
		outside, inside := before, after
		if index > 0 {
			outside = matrix_last(segments[index-1].text)
		}
		if end < len(segments) {
			inside = matrix_first(segments[end].text)
		}
		part := segments[index:end]
		switch {
		case group == "":
			b.WriteString(matrix_render(part, level+1, outside, inside))
		case level == 4:
			var code strings.Builder
			for _, s := range part {
				code.WriteString(s.text)
			}
			b.WriteString(matrix_code(code.String()))
		default:
			b.WriteString(matrix_wrap(matrix_render(part, level+1, outside, inside), level, group, outside, inside))
		}
		index = end
	}
	return b.String()
}

func matrix_flag(on bool) string {
	if on {
		return "1"
	}
	return ""
}

func matrix_first(s string) string {
	for _, r := range s {
		return string(r)
	}
	return ""
}

func matrix_last(s string) string {
	if s == "" {
		return ""
	}
	r, _ := utf8.DecodeLastRuneInString(s)
	return string(r)
}

// matrix_word is whether a character is part of a word, as text-format.ts's
// WORD: a letter or a number in any script.
func matrix_word(s string) bool {
	for _, r := range s {
		return unicode.IsLetter(r) || unicode.IsNumber(r)
	}
	return false
}

// matrix_wrap puts a mark's markers around its text, which must touch text:
// white space at either end goes outside them. Italics touching a word are
// dropped, a _ inside a word reading as text.
func matrix_wrap(inner string, level int, href string, before string, after string) string {
	core := strings.TrimLeftFunc(inner, unicode.IsSpace)
	lead := inner[:len(inner)-len(core)]
	core = strings.TrimRightFunc(core, unicode.IsSpace)
	trail := inner[len(lead)+len(core):]
	if core == "" {
		return inner
	}
	switch level {
	case 0:
		return lead + "[" + core + "](" + href + ")" + trail
	case 1:
		return lead + "**" + core + "**" + trail
	case 2:
		if (lead == "" && matrix_word(before)) || (trail == "" && matrix_word(after)) {
			return inner
		}
		// A _ closes only after something other than a _, so escaped ones
		// the italics end in go just outside them. A * would read with a
		// bold beside it as one run.
		outside := ""
		for strings.HasSuffix(core, "\\_") {
			core = strings.TrimSuffix(core, "\\_")
			outside = "\\_" + outside
		}
		if stripped := strings.TrimRightFunc(core, unicode.IsSpace); stripped != core {
			outside = core[len(stripped):] + outside
			core = stripped
		}
		if core == "" {
			return inner
		}
		return lead + "_" + core + "_" + outside + trail
	}
	return lead + "~~" + core + "~~" + trail
}

// matrix_escape puts a backslash before each character of text that would
// read as formatting.
func matrix_escape(text string) string {
	var b strings.Builder
	for _, r := range text {
		switch r {
		case '\\', '`', '*', '_', '~', '[', ']':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// matrix_code is inline code: fenced by one backtick more than its longest
// run, padded where it starts or ends with one.
func matrix_code(text string) string {
	longest, run := 0, 0
	for _, r := range text {
		if r == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}
	fence := strings.Repeat("`", longest+1)
	pad := ""
	if strings.HasPrefix(text, "`") || strings.HasSuffix(text, "`") {
		pad = " "
	}
	return fence + pad + text + pad + fence
}

// matrix_href is a link's address where it is one the web links, an
// absolute http, https or mailto address, written so the link's Markdown
// holds it whole; or empty.
func matrix_href(href string) string {
	href = strings.TrimSpace(href)
	u, err := url.Parse(href)
	if err != nil {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		if u.Host == "" {
			return ""
		}
	case "mailto":
		if u.Opaque == "" && u.Path == "" {
			return ""
		}
	default:
		return ""
	}
	// The reader's address ends at any white space or an unbalanced
	// parenthesis, so those are written percent-encoded.
	var b strings.Builder
	for _, r := range href {
		if unicode.IsSpace(r) || strings.ContainsRune("()<>", r) {
			for _, c := range []byte(string(r)) {
				fmt.Fprintf(&b, "%%%02X", c)
			}
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func matrix_attribute(n *html.Node, name string) string {
	for _, a := range n.Attr {
		if a.Namespace == "" && a.Key == name {
			return a.Val
		}
	}
	return ""
}

// matrix_text is an element's text as written, a line break a new line.
func matrix_text(n *html.Node) string {
	var b strings.Builder
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		switch {
		case n.Type == html.TextNode:
			b.WriteString(n.Data)
		case n.Type == html.ElementNode && n.Data == "br":
			b.WriteByte('\n')
		case n.Type == html.ElementNode && n.Data == "mx-reply":
		default:
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				walk(c)
			}
		}
	}
	walk(n)
	return b.String()
}

// ephemeral reads a room's passing events: who is typing, compared with who
// was, and how far each member has read.
func (state *matrix_state) ephemeral(room string, e *matrix_event) []map[string]any {
	var events []map[string]any
	switch e.Type {
	case "m.typing":
		var now []string
		list, _ := e.Content["user_ids"].([]any)
		for _, user := range list {
			if id, ok := user.(string); ok && id != state.user {
				now = append(now, id)
			}
		}
		for _, user := range now {
			events = append(events, map[string]any{"kind": "typing", "conversation": room, "from": user, "typing": true})
		}
		for _, user := range state.typing[room] {
			if !slices.Contains(now, user) {
				events = append(events, map[string]any{"kind": "typing", "conversation": room, "from": user, "typing": false})
			}
		}
		state.typing[room] = now
	case "m.receipt":
		for event, kinds := range e.Content {
			receipts, _ := kinds.(map[string]any)
			readers, _ := receipts["m.read"].(map[string]any)
			for user := range readers {
				if user != state.user {
					events = append(events, map[string]any{"kind": "receipt", "conversation": room, "from": user, "id": event, "displayed": true})
				}
			}
		}
	}
	return events
}

// matrix_download is the address a file's mxc address is fetched from, with
// the account's credential, on its server.
func matrix_download(l *linked, mxc string) string {
	path := content_download(mxc)
	if path == "" {
		return ""
	}
	return l.get("base") + path
}

// matrix_announce sends the user's presence as the account shows it, unless
// it is what was shown before, and answers what it shows.
func matrix_announce(ctx context.Context, l *linked, before string) string {
	status, message := linked_presence(l)
	shown := status + "\n" + message
	user := l.get("id")
	if user == "" || shown == before {
		return shown
	}
	body := map[string]any{"presence": matrix_presence(status)}
	if message != "" && status != "offline" {
		body["status_msg"] = message
	}
	bounded, cancel := context.WithTimeout(ctx, linked_timeout)
	defer cancel()
	l.json(bounded, "PUT", matrix_api(l, "client/v3/presence/"+url.PathEscape(user)+"/status", nil), body, nil)
	return shown
}

// matrix_offline shows the account's user offline, on a context of its own,
// for a session that has ended, while the user is still quiet (user_quiet),
// read as it is sent: a closing cancelled or a suspension lifted since has a
// new session telling their presence, which this would undo.
func matrix_offline(l *linked) {
	user := l.get("id")
	if user == "" || !user_quiet_now(l.user.UID) {
		return
	}
	bounded, cancel := context.WithTimeout(linked_session_context(context.Background()), linked_timeout)
	defer cancel()
	l.json(bounded, "PUT", matrix_api(l, "client/v3/presence/"+url.PathEscape(user)+"/status", nil), map[string]any{"presence": "offline"}, nil)
}

// === Sending ===

// matrix_txn is the transaction id of a send: the app's key where it gave
// one, so a repeat is the same event, else a fresh one.
func matrix_txn(key string) string {
	if key == "" {
		return "mochi" + uid()
	}
	return "mochi" + strings.NewReplacer("|", "-", "/", "-").Replace(key)
}

// matrix_send sends an event of a kind to a room, answering its id.
func matrix_send(ctx context.Context, l *linked, room string, kind string, content map[string]any, key string) (string, error) {
	// An encrypted room's events go encrypted by the account's device.
	var sent func(string)
	if kind != "m.room.encrypted" {
		var err error
		if kind, content, sent, err = encryption_seal(ctx, l.user, l.id, room, kind, content); err != nil {
			return "", err
		}
	}
	var answer struct {
		ID string `json:"event_id"`
	}
	status, body, err := l.json(ctx, "PUT", matrix_api(l, "client/v3/rooms/"+url.PathEscape(room)+"/send/"+url.PathEscape(kind)+"/"+url.PathEscape(matrix_txn(key)), nil), content, &answer)
	if err != nil {
		return "", err
	}
	if status != 200 || answer.ID == "" {
		return "", linked_failure(status, body)
	}
	if sent != nil {
		sent(answer.ID)
	}
	return answer.ID, nil
}

// matrix_type is the event an app's object is sent as: a reaction, or a
// message.
func matrix_type(object map[string]any) string {
	if reaction, _ := object["reaction"].(string); reaction != "" {
		return "m.reaction"
	}
	return "m.room.message"
}

// matrix_content is a message's content from an app's object: its text, or a
// file the account uploaded with the text as its caption, a reply to another
// message or a reply in a thread; or a reaction to a message by its id.
func matrix_content(object map[string]any) (map[string]any, error) {
	if reaction, _ := object["reaction"].(string); reaction != "" {
		target, _ := object["message"].(string)
		if !strings.HasPrefix(target, "$") || len(reaction) > 100 {
			return nil, fmt.Errorf("a reaction needs the message it is to")
		}
		return map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": target, "key": reaction}}, nil
	}
	text, _ := object["content"].(string)
	content := map[string]any{"msgtype": "m.text", "body": text}
	if file, _ := object["file"].(map[string]any); file != nil {
		mxc, _ := file["url"].(string)
		if !strings.HasPrefix(mxc, "mxc://") {
			return nil, fmt.Errorf("a file is sent by the address its upload answered")
		}
		name, _ := file["name"].(string)
		kind, _ := file["type"].(string)
		msgtype := "m.file"
		switch {
		case strings.HasPrefix(kind, "image/"):
			msgtype = "m.image"
		case strings.HasPrefix(kind, "video/"):
			msgtype = "m.video"
		case strings.HasPrefix(kind, "audio/"):
			msgtype = "m.audio"
		}
		information := map[string]any{}
		if kind != "" {
			information["mimetype"] = kind
		}
		if size := as_int64(file["size"]); size > 0 {
			information["size"] = size
		}
		content = map[string]any{"msgtype": msgtype, "body": name, "filename": name, "url": mxc, "info": information}
		if text != "" {
			content["body"] = text
		}
	} else if text == "" {
		return nil, fmt.Errorf("a message needs content or a file")
	}
	if text != "" {
		matrix_formatted(content, object, "")
	}
	thread, _ := object["thread"].(string)
	reply, _ := object["reply"].(string)
	switch {
	case thread != "":
		relation := map[string]any{"rel_type": "m.thread", "event_id": thread, "is_falling_back": true}
		if reply != "" {
			relation["m.in_reply_to"] = map[string]any{"event_id": reply}
		}
		content["m.relates_to"] = relation
	case reply != "":
		content["m.relates_to"] = map[string]any{"m.in_reply_to": map[string]any{"event_id": reply}}
	}
	return content, nil
}

// matrix_create sends a message to the room the object names.
func matrix_create(ctx context.Context, l *linked, object map[string]any, key string) (map[string]any, error) {
	room, _ := object["conversation"].(string)
	if !strings.HasPrefix(room, "!") {
		return nil, fmt.Errorf("a message needs the room it goes to")
	}
	content, err := matrix_content(object)
	if err != nil {
		return nil, err
	}
	id, err := matrix_send(ctx, l, room, matrix_type(object), content, key)
	if err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "url": "https://matrix.to/#/" + room + "/" + id, "data": content}, nil
}

// matrix_update sends a new version of a message the account sent.
func matrix_update(ctx context.Context, l *linked, id string, object map[string]any) (map[string]any, error) {
	room, _ := object["conversation"].(string)
	text, _ := object["content"].(string)
	if !strings.HasPrefix(room, "!") || text == "" {
		return nil, fmt.Errorf("an edit needs the room and the new text")
	}
	edit, err := matrix_send(ctx, l, room, "m.room.message", matrix_edit(id, object), "")
	if err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "url": "https://matrix.to/#/" + room + "/" + id, "data": map[string]any{"edit": edit}}, nil
}

// matrix_edit is the content of a new version of a message from an app's
// object: its text, and its HTML where the app gave one, both in the new
// content and, marked as an edit, for clients that do not read edits.
func matrix_edit(id string, object map[string]any) map[string]any {
	text, _ := object["content"].(string)
	updated := map[string]any{"msgtype": "m.text", "body": text}
	matrix_formatted(updated, object, "")
	content := map[string]any{
		"msgtype":       "m.text",
		"body":          "* " + text,
		"m.new_content": updated,
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": id},
	}
	matrix_formatted(content, object, "* ")
	return content
}

// matrix_formatted adds the HTML an app gave with a message's text (html) to
// its content, as Matrix carries formatting: the text stays the body, for
// clients that show none. Nothing where the app gave none, so a message
// without formatting goes as it always did.
func matrix_formatted(content map[string]any, object map[string]any, prefix string) {
	if formatted, _ := object["html"].(string); formatted != "" {
		content["format"] = "org.matrix.custom.html"
		content["formatted_body"] = prefix + formatted
	}
}

// matrix_delete redacts a message of a room.
func matrix_delete(ctx context.Context, l *linked, id string, room string) error {
	if !strings.HasPrefix(room, "!") {
		return fmt.Errorf("a redaction needs the room")
	}
	status, body, err := l.json(ctx, "PUT", matrix_api(l, "client/v3/rooms/"+url.PathEscape(room)+"/redact/"+url.PathEscape(id)+"/"+url.PathEscape(matrix_txn("")), nil), map[string]any{}, nil)
	if err != nil {
		return err
	}
	if status != 200 && status != 404 {
		return linked_failure(status, body)
	}
	return nil
}

// matrix_typing tells a room the user is typing, or stopped.
func matrix_typing(ctx context.Context, l *linked, room string, typing bool) error {
	body := map[string]any{"typing": typing}
	if typing {
		body["timeout"] = matrix_typing_timeout
	}
	status, answer, err := l.json(ctx, "PUT", matrix_api(l, "client/v3/rooms/"+url.PathEscape(room)+"/typing/"+url.PathEscape(l.get("id")), nil), body, nil)
	if err != nil {
		return err
	}
	if status != 200 {
		return linked_failure(status, answer)
	}
	return nil
}

// matrix_read says how far the user has read a room: to its members where
// they share it, and to the server alone otherwise, which still keeps the
// unread count of the user's other clients right.
func matrix_read(ctx context.Context, l *linked, room string, id string, shared bool) error {
	kind := "m.read.private"
	if shared {
		kind = "m.read"
	}
	status, answer, err := l.json(ctx, "POST", matrix_api(l, "client/v3/rooms/"+url.PathEscape(room)+"/receipt/"+kind+"/"+url.PathEscape(id), nil), map[string]any{}, nil)
	if err != nil {
		return err
	}
	if status != 200 {
		return linked_failure(status, answer)
	}
	return nil
}

// matrix_upload puts a file in the server's media store and answers its mxc
// address for a message to name.
func matrix_upload(ctx context.Context, l *linked, content []byte, kind string, name string) (map[string]any, error) {
	if kind == "" {
		kind = "application/octet-stream"
	}
	status, body, _, err := l.request(ctx, "POST", matrix_api(l, "media/v3/upload", map[string]string{"filename": name}), map[string]string{"Content-Type": kind}, content)
	if err != nil {
		return nil, err
	}
	var answer struct {
		URI string `json:"content_uri"`
	}
	if status != 200 || json.Unmarshal(body, &answer) != nil || answer.URI == "" {
		return nil, linked_failure(status, body)
	}
	return map[string]any{"url": answer.URI, "name": name, "type": kind, "size": len(content)}, nil
}

// matrix_name is the name a person goes by on Matrix, which fails for an
// address the server knows no one at.
func matrix_name(ctx context.Context, l *linked, person string) (string, error) {
	if !resolve_matrix_re.MatchString(person) {
		return "", fmt.Errorf("invalid address")
	}
	var answer struct {
		Name string `json:"displayname"`
	}
	status, body, err := l.json(ctx, "GET", matrix_api(l, "client/v3/profile/"+url.PathEscape(person), nil), nil, &answer)
	if err != nil {
		return "", err
	}
	if status != 200 {
		return "", linked_failure(status, body)
	}
	if answer.Name == "" {
		answer.Name = person[1:strings.IndexByte(person, ':')]
	}
	return answer.Name, nil
}

// matrix_directory searches the user directory of a linked account's server,
// answering at most twenty people as {id, name}.
func matrix_directory(ctx context.Context, l *linked, query string) ([]map[string]any, error) {
	var answer struct {
		Results []struct {
			ID   string `json:"user_id"`
			Name string `json:"display_name"`
		} `json:"results"`
	}
	status, body, err := l.json(ctx, "POST", matrix_api(l, "client/v3/user_directory/search", nil), map[string]any{"search_term": query, "limit": 20}, &answer)
	if err != nil {
		return nil, err
	}
	if status != 200 {
		return nil, linked_failure(status, body)
	}
	people := []map[string]any{}
	for _, result := range answer.Results {
		if result.ID == "" || result.ID == l.get("id") {
			continue
		}
		name := result.Name
		if name == "" {
			name = strings.TrimPrefix(strings.SplitN(result.ID, ":", 2)[0], "@")
		}
		people = append(people, map[string]any{"id": result.ID, "name": name})
	}
	return people, nil
}

// matrix_room_create makes a private room with the people invited: a
// one-to-one conversation, marked so in the account's data, for one person;
// a named group for several.
func matrix_room_create(ctx context.Context, l *linked, people []string, name string) (string, error) {
	invite := []any{}
	for _, person := range people {
		invite = append(invite, person)
	}
	body := map[string]any{"invite": invite, "preset": "private_chat"}
	direct := len(people) == 1
	if direct {
		body["is_direct"] = true
		body["preset"] = "trusted_private_chat"
	} else if name != "" {
		body["name"] = name
	}
	var answer struct {
		Room string `json:"room_id"`
	}
	status, data, err := l.json(ctx, "POST", matrix_api(l, "client/v3/createRoom", nil), body, &answer)
	if err != nil {
		return "", err
	}
	if status != 200 || answer.Room == "" {
		return "", linked_failure(status, data)
	}
	if direct {
		matrix_direct_add(ctx, l, people[0], answer.Room)
	}
	return answer.Room, nil
}

// matrix_direct_add marks a room as the account's one-to-one conversation
// with a person, as other clients read it.
func matrix_direct_add(ctx context.Context, l *linked, person string, room string) {
	address := matrix_api(l, "client/v3/user/"+url.PathEscape(l.get("id"))+"/account_data/m.direct", nil)
	direct := map[string]any{}
	if status, _, err := l.json(ctx, "GET", address, nil, &direct); err != nil || (status != 200 && status != 404) {
		return
	}
	rooms, _ := direct[person].([]any)
	direct[person] = append(rooms, room)
	l.json(ctx, "PUT", address, direct, nil)
}

// matrix_room_join joins a room by its id or an alias, answering its id.
func matrix_room_join(ctx context.Context, l *linked, address string) (string, error) {
	if !strings.HasPrefix(address, "!") && !strings.HasPrefix(address, "#") {
		return "", fmt.Errorf("not a room")
	}
	var answer struct {
		Room string `json:"room_id"`
	}
	status, data, err := l.json(ctx, "POST", matrix_api(l, "client/v3/join/"+url.PathEscape(address), nil), map[string]any{}, &answer)
	if err != nil {
		return "", err
	}
	if status != 200 || answer.Room == "" {
		return "", linked_failure(status, data)
	}
	return answer.Room, nil
}

// matrix_room_leave leaves a room, or declines an invitation to it.
func matrix_room_leave(ctx context.Context, l *linked, room string) error {
	status, data, err := l.json(ctx, "POST", matrix_api(l, "client/v3/rooms/"+url.PathEscape(room)+"/leave", nil), map[string]any{}, nil)
	if err != nil {
		return err
	}
	if status != 200 && status != 404 && status != 403 {
		return linked_failure(status, data)
	}
	return nil
}
