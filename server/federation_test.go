// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/sirupsen/logrus"
	sl "go.starlark.net/starlark"
)

// A matrix_remote is another Matrix server for the engine's tests: its rooms
// built with the same library, its key, and the federation endpoints the
// engine calls, recording what it is sent.
type matrix_remote struct {
	t       *testing.T
	server  *httptest.Server
	name    spec.ServerName
	key     gomatrixserverlib.KeyID
	private ed25519.PrivateKey
	public  ed25519.PublicKey
	version gomatrixserverlib.IRoomVersion
	lock    sync.Mutex
	events  map[string]gomatrixserverlib.PDU
	// The time, in milliseconds, of the last event it built.
	built    atomic.Int64
	before   map[string]map[string]string
	state    map[string]map[string]string
	edge     map[string][]string
	aliases  map[string]string
	received []gomatrixserverlib.PDU
	edus     []gomatrixserverlib.EDU
	media    map[string][]byte
	// A file's name as the remote gives it, and files it serves only at
	// its unauthenticated download, as a server from before federation
	// media does.
	names   map[string]string
	legacy  map[string][]byte
	fetched int
	invited []gomatrixserverlib.PDU
	// The room state each invitation it was sent carried, as sent.
	shown   [][]map[string]any
	asked   []string
	fail    bool
	missing bool
	// The most events it answers /get_missing_events with, where set: the
	// newest of those asked for, short of the gap.
	most int
	// Whether it answers /get_missing_events with every event short of the
	// gap, however few were asked for.
	flood bool
	// Where set, called with each request as it arrives, its method and
	// path.
	heard func(string)
	// Whether the auth chains it answers leave out the room's create event.
	bare bool
	// What the remote answers a key query and a key claim with, as its
	// users' keys (keyring_test.go).
	keys   map[string]any
	claims map[string]any
	// The key queries and claims it was sent.
	queries []json.RawMessage
	// What it answers a route with in place of its usual answer, as a server
	// refusing it would.
	refuse map[string]matrix_refusal
	// What it changes in a membership template it answers (make_leave,
	// make_knock), by route, as a server trying to have another signed would.
	alter func(route string, proto *gomatrixserverlib.ProtoEvent)
	// The room versions each make_join and make_knock it was asked offered.
	offered [][]string
	// Where set, an invitation it is sent waits until stall is closed, as a
	// server answering slowly does, and says so on stalled first.
	stall   chan struct{}
	stalled chan struct{}
}

// A matrix_refusal is a status and the body a remote answers it with.
type matrix_refusal struct {
	status int
	body   map[string]any
}

func create_matrix_remote(t *testing.T, version gomatrixserverlib.RoomVersion) *matrix_remote {
	t.Helper()
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	implementation, err := gomatrixserverlib.GetRoomVersion(version)
	if err != nil {
		t.Fatal(err)
	}
	r := &matrix_remote{t: t, key: "ed25519:remote", private: private, public: public, version: implementation,
		events: map[string]gomatrixserverlib.PDU{}, before: map[string]map[string]string{}, state: map[string]map[string]string{}, edge: map[string][]string{}, aliases: map[string]string{}, media: map[string][]byte{}, names: map[string]string{}, legacy: map[string][]byte{}, refuse: map[string]matrix_refusal{}}
	r.server = httptest.NewServer(http.HandlerFunc(r.serve))
	t.Cleanup(r.server.Close)
	r.name = spec.ServerName(fake_host(r.server))
	return r
}

func (r *matrix_remote) user(name string) string {
	return "@" + name + ":" + string(r.name)
}

// build makes an event of a room on a state, following the events given.
func (r *matrix_remote) build(room string, sender string, kind string, key *string, content any, prevs []string, state map[string]string) gomatrixserverlib.PDU {
	r.t.Helper()
	proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: kind, StateKey: key}
	if err := proto.SetContent(content); err != nil {
		r.t.Fatal(err)
	}
	if kind == spec.MRoomCreate && r.version.DomainlessRoomIDs() {
		proto.RoomID = ""
	}
	depth := int64(0)
	for _, prev := range prevs {
		depth = max(depth, r.events[prev].Depth())
	}
	proto.PrevEvents = append([]string{}, prevs...)
	proto.Depth = depth + 1
	needed, err := gomatrixserverlib.StateNeededForProtoEvent(&proto)
	if err != nil {
		r.t.Fatal(err)
	}
	var auth []gomatrixserverlib.PDU
	for _, tuple := range needed.Tuples() {
		if id := state[rooms_key(tuple.EventType, tuple.StateKey)]; id != "" {
			auth = append(auth, r.events[id])
		}
	}
	provider, _ := gomatrixserverlib.NewAuthEvents(auth)
	builder := r.version.NewEventBuilderFromProtoEvent(&proto)
	if err := builder.AddAuthEvents(provider); err != nil {
		r.t.Fatal(err)
	}
	// Each event a millisecond past the last at least, so two rooms made
	// alike in one millisecond, whose create events would be one event and
	// one room in a version naming a room by its create event, are two.
	when := time.Now().UnixMilli()
	for {
		last := r.built.Load()
		if when <= last {
			when = last + 1
		}
		if r.built.CompareAndSwap(last, when) {
			break
		}
	}
	event, err := builder.Build(time.UnixMilli(when), r.name, r.key, r.private)
	if err != nil {
		r.t.Fatal(err)
	}
	return event
}

// adopt learns a room of the engine's from what a join answered: its state
// and auth chain.
func (r *matrix_remote) adopt(room string, body map[string]any) {
	r.lock.Lock()
	defer r.lock.Unlock()
	state := map[string]string{}
	for _, list := range []string{"auth_chain", "state"} {
		items, _ := body[list].([]any)
		for _, item := range items {
			event, err := r.version.NewEventFromUntrustedJSON(mustjson(item))
			if err != nil {
				r.t.Fatal(err)
			}
			r.events[event.EventID()] = event
			if list == "state" && event.StateKey() != nil {
				state[rooms_key(event.Type(), *event.StateKey())] = event.EventID()
			}
		}
	}
	r.state[room] = state
}

// forge builds an event naming the auth events given, whatever the state
// says.
func (r *matrix_remote) forge(room string, sender string, body string, prevs []string, auth []string) gomatrixserverlib.PDU {
	r.t.Helper()
	proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: "m.room.message"}
	proto.SetContent(map[string]any{"msgtype": "m.text", "body": body})
	depth := int64(0)
	for _, prev := range prevs {
		depth = max(depth, r.events[prev].Depth())
	}
	proto.PrevEvents, proto.AuthEvents, proto.Depth = prevs, auth, depth+1
	event, err := r.version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), r.name, r.key, r.private)
	if err != nil {
		r.t.Fatal(err)
	}
	return event
}

// redaction builds and takes a redaction of an event on a room's current
// state, naming it as the room's version does.
func (r *matrix_remote) redaction(room string, sender string, target string) gomatrixserverlib.PDU {
	r.t.Helper()
	r.lock.Lock()
	defer r.lock.Unlock()
	proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: spec.MRoomRedaction}
	content := map[string]any{"redacts": target}
	if !slices.Contains([]gomatrixserverlib.RoomVersion{"11", "12"}, r.version.Version()) {
		proto.Redacts, content = target, map[string]any{}
	}
	proto.SetContent(content)
	depth := int64(0)
	for _, prev := range r.edge[room] {
		depth = max(depth, r.events[prev].Depth())
	}
	proto.PrevEvents, proto.Depth = slices.Clone(r.edge[room]), depth+1
	needed, _ := gomatrixserverlib.StateNeededForProtoEvent(&proto)
	var auth []gomatrixserverlib.PDU
	for _, tuple := range needed.Tuples() {
		if id := r.state[room][rooms_key(tuple.EventType, tuple.StateKey)]; id != "" {
			auth = append(auth, r.events[id])
		}
	}
	provider, _ := gomatrixserverlib.NewAuthEvents(auth)
	builder := r.version.NewEventBuilderFromProtoEvent(&proto)
	if err := builder.AddAuthEvents(provider); err != nil {
		r.t.Fatal(err)
	}
	event, err := builder.Build(time.Now(), r.name, r.key, r.private)
	if err != nil {
		r.t.Fatal(err)
	}
	r.take(event)
	return event
}

// take makes an event the newest of its room.
func (r *matrix_remote) take(event gomatrixserverlib.PDU) {
	room := event.RoomID().String()
	r.before[event.EventID()] = maps.Clone(r.state[room])
	r.events[event.EventID()] = event
	if r.state[room] == nil {
		r.state[room] = map[string]string{}
	}
	if event.StateKey() != nil {
		r.state[room][rooms_key(event.Type(), *event.StateKey())] = event.EventID()
	}
	r.edge[room] = []string{event.EventID()}
}

// event builds and takes an event on a room's current state.
func (r *matrix_remote) event(room string, sender string, kind string, key *string, content any) gomatrixserverlib.PDU {
	r.lock.Lock()
	defer r.lock.Unlock()
	event := r.build(room, sender, kind, key, content, r.edge[room], r.state[room])
	r.take(event)
	return event
}

// room makes a room as bob, named, which shares its history.
func (r *matrix_remote) room(name string, rule string) string {
	bob := r.user("bob")
	empty := ""
	create := map[string]any{"room_version": string(r.version.Version())}
	if r.version.CreatorInCreateEvent() {
		create["creator"] = bob
	}
	r.lock.Lock()
	room := "!room" + strconv.Itoa(len(r.state)+1) + ":" + string(r.name)
	event := r.build(room, bob, spec.MRoomCreate, &empty, create, nil, map[string]string{})
	room = event.RoomID().String()
	r.take(event)
	r.lock.Unlock()
	users := map[string]any{}
	if !r.version.PrivilegedCreators() {
		users[bob] = 100
	}
	r.event(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join", "displayname": "Bob"})
	r.event(room, bob, spec.MRoomPowerLevels, &empty, map[string]any{"users": users, "invite": 0, "redact": 50, "ban": 50, "kick": 50, "state_default": 50, "events_default": 0, "users_default": 0})
	r.event(room, bob, spec.MRoomJoinRules, &empty, map[string]any{"join_rule": rule})
	r.event(room, bob, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "shared"})
	r.event(room, bob, "m.room.name", &empty, map[string]any{"name": name})
	return room
}

// chain is the auth chain of events.
func (r *matrix_remote) chain(events []gomatrixserverlib.PDU) []gomatrixserverlib.PDU {
	seen := map[string]bool{}
	var out []gomatrixserverlib.PDU
	var queue []string
	for _, event := range events {
		queue = append(queue, event.AuthEventIDs()...)
	}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] || r.events[id] == nil {
			continue
		}
		seen[id] = true
		out = append(out, r.events[id])
		queue = append(queue, r.events[id].AuthEventIDs()...)
	}
	return out
}

func (r *matrix_remote) list(state map[string]string) []gomatrixserverlib.PDU {
	var out []gomatrixserverlib.PDU
	for _, id := range state {
		out = append(out, r.events[id])
	}
	return out
}

// walk goes back from events by their prev events.
func (r *matrix_remote) walk(from []string, stop map[string]bool, limit int) []gomatrixserverlib.PDU {
	seen := map[string]bool{}
	var out []gomatrixserverlib.PDU
	queue := slices.Clone(from)
	for len(queue) > 0 && len(out) < limit {
		id := queue[0]
		queue = queue[1:]
		if seen[id] || stop[id] || r.events[id] == nil {
			continue
		}
		seen[id] = true
		out = append(out, r.events[id])
		queue = append(queue, r.events[id].PrevEventIDs()...)
	}
	sort.Slice(out, func(i int, j int) bool { return out[i].Depth() < out[j].Depth() })
	return out
}

func raw_events(events []gomatrixserverlib.PDU) []json.RawMessage {
	out := []json.RawMessage{}
	for _, event := range events {
		out = append(out, event.JSON())
	}
	return out
}

// template is a membership event for one of the engine's users to fill.
func (r *matrix_remote) template(room string, user string, membership string) gomatrixserverlib.ProtoEvent {
	state := r.state[room]
	proto := gomatrixserverlib.ProtoEvent{SenderID: user, RoomID: room, Type: spec.MRoomMember, StateKey: &user}
	content := map[string]any{"membership": membership}
	// A join of a room that admits the members of others names bob, who
	// may invite, as letting them in, as a resident server does.
	if rules := r.events[state[rooms_key(spec.MRoomJoinRules, "")]]; membership == "join" && rules != nil {
		var rule struct {
			JoinRule string `json:"join_rule"`
		}
		json.Unmarshal(rules.Content(), &rule)
		if rule.JoinRule == spec.Restricted || rule.JoinRule == spec.KnockRestricted {
			content["join_authorised_via_users_server"] = r.user("bob")
		}
	}
	proto.SetContent(content)
	depth := int64(0)
	for _, prev := range r.edge[room] {
		depth = max(depth, r.events[prev].Depth())
	}
	proto.PrevEvents = slices.Clone(r.edge[room])
	proto.Depth = depth + 1
	needed, _ := gomatrixserverlib.StateNeededForProtoEvent(&proto)
	var auth []gomatrixserverlib.PDU
	for _, tuple := range needed.Tuples() {
		if id := state[rooms_key(tuple.EventType, tuple.StateKey)]; id != "" {
			auth = append(auth, r.events[id])
		}
	}
	provider, _ := gomatrixserverlib.NewAuthEvents(auth)
	builder := r.version.NewEventBuilderFromProtoEvent(&proto)
	builder.AddAuthEvents(provider)
	proto.AuthEvents = builder.AuthEvents
	if r.version.Version() == gomatrixserverlib.RoomVersionV1 || r.version.Version() == gomatrixserverlib.RoomVersionV2 {
		// The first two versions name events by reference.
		event, _ := builder.Build(time.Now(), r.name, r.key, r.private)
		var references struct {
			Previous any `json:"prev_events"`
			Auth     any `json:"auth_events"`
		}
		json.Unmarshal(event.JSON(), &references)
		proto.PrevEvents, proto.AuthEvents = references.Previous, references.Auth
	}
	return proto
}

func (r *matrix_remote) answer(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

// serve answers the engine's requests, each checked against the engine's
// signature.
func (r *matrix_remote) serve(w http.ResponseWriter, req *http.Request) {
	// Where a download redirects to, as a server with a separate file store
	// answers.
	if req.URL.Path == "/files/moved" {
		w.Header().Set("Content-Type", "image/gif")
		w.Write([]byte("moved picture"))
		return
	}
	if id, found := strings.CutPrefix(req.URL.Path, "/_matrix/media/v3/download/"+string(r.name)+"/"); found && req.URL.Query().Get("allow_remote") == "false" {
		r.lock.Lock()
		data, held := r.legacy[id]
		name := r.names[id]
		r.lock.Unlock()
		if !held {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		if name != "" {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("inline", map[string]string{"filename": name}))
		}
		w.Header().Set("Content-Type", "text/plain")
		w.Write(data)
		return
	}
	if req.URL.Path == "/_matrix/key/v2/server" {
		document, _ := json.Marshal(map[string]any{"server_name": string(r.name), "valid_until_ts": time.Now().Add(time.Hour).UnixMilli(),
			"verify_keys": map[string]any{string(r.key): map[string]any{"key": base64.RawStdEncoding.EncodeToString(r.public)}}, "old_verify_keys": map[string]any{}})
		signed, _ := gomatrixserverlib.SignJSON(string(r.name), r.key, r.private, document)
		w.Header().Set("Content-Type", "application/json")
		w.Write(signed)
		return
	}
	request, failure := fclient.VerifyHTTPRequest(req, time.Now(), r.name, func(s spec.ServerName) bool { return s == r.name }, federation_keyring())
	if request == nil {
		r.answer(w, failure.Code, failure.JSON)
		return
	}
	if r.stall != nil && strings.HasPrefix(req.URL.Path, "/_matrix/federation/v2/invite/") {
		r.stalled <- struct{}{}
		select {
		case <-r.stall:
		case <-req.Context().Done():
		}
	}
	r.lock.Lock()
	defer r.lock.Unlock()
	r.asked = append(r.asked, req.Method+" "+req.URL.Path)
	if r.heard != nil {
		r.heard(req.Method + " " + req.URL.Path)
	}
	parts := strings.Split(strings.TrimPrefix(req.URL.EscapedPath(), "/_matrix/federation/"), "/")
	for i := range parts {
		parts[i], _ = url.PathUnescape(parts[i])
	}
	route := req.Method + " " + parts[0] + "/" + parts[1]
	if refusal, refused := r.refuse[route]; refused {
		r.answer(w, refusal.status, refusal.body)
		return
	}
	switch {
	case route == "PUT v1/send":
		if r.fail {
			r.answer(w, 500, map[string]any{"errcode": "M_UNKNOWN"})
			return
		}
		var transaction struct {
			PDUs *[]json.RawMessage      `json:"pdus"`
			EDUs []gomatrixserverlib.EDU `json:"edus"`
		}
		json.Unmarshal(request.Content(), &transaction)
		// As Synapse does: a transaction lists its room events, if none.
		if transaction.PDUs == nil {
			r.answer(w, 400, map[string]any{"error": "Invalid transaction"})
			return
		}
		r.edus = append(r.edus, transaction.EDUs...)
		for _, raw := range *transaction.PDUs {
			if event, err := r.version.NewEventFromUntrustedJSON(raw); err == nil {
				r.received = append(r.received, event)
				r.take(event)
			}
		}
		r.answer(w, 200, map[string]any{"pdus": map[string]any{}})
	case route == "GET v1/make_join":
		r.offered = append(r.offered, req.URL.Query()["ver"])
		r.answer(w, 200, map[string]any{"event": r.template(parts[2], parts[3], "join"), "room_version": string(r.version.Version())})
	case route == "GET v1/make_leave":
		proto := r.template(parts[2], parts[3], "leave")
		if r.alter != nil {
			r.alter(route, &proto)
		}
		r.answer(w, 200, map[string]any{"event": proto, "room_version": string(r.version.Version())})
	case route == "GET v1/make_knock":
		// As a server does, a knock from a server that does not speak the
		// room's version is refused.
		r.offered = append(r.offered, req.URL.Query()["ver"])
		if !slices.Contains(req.URL.Query()["ver"], string(r.version.Version())) {
			r.answer(w, 400, map[string]any{"errcode": "M_INCOMPATIBLE_ROOM_VERSION", "error": "Your homeserver does not support the features required to knock on this room"})
			return
		}
		proto := r.template(parts[2], parts[3], "knock")
		if r.alter != nil {
			r.alter(route, &proto)
		}
		r.answer(w, 200, map[string]any{"event": proto, "room_version": string(r.version.Version())})
	case route == "PUT v1/send_knock":
		event, err := r.version.NewEventFromUntrustedJSON(request.Content())
		if err != nil {
			r.answer(w, 400, map[string]any{"errcode": "M_BAD_JSON"})
			return
		}
		r.received = append(r.received, event)
		r.take(event)
		name := r.events[r.state[parts[2]][rooms_key("m.room.name", "")]]
		r.answer(w, 200, map[string]any{"knock_room_state": []gomatrixserverlib.InviteStrippedState{gomatrixserverlib.NewInviteStrippedState(name)}})
	case route == "PUT v2/send_join":
		event, err := r.version.NewEventFromUntrustedJSON(request.Content())
		if err != nil {
			r.answer(w, 400, map[string]any{"errcode": "M_BAD_JSON", "error": err.Error()})
			return
		}
		// Signed here too, as the server of whoever let them in.
		event = event.Sign(string(r.name), r.key, r.private)
		state := r.list(r.state[parts[2]])
		r.take(event)
		r.answer(w, 200, map[string]any{"origin": string(r.name), "state": raw_events(state), "auth_chain": raw_events(r.chain(append(state, event))), "event": json.RawMessage(event.JSON()), "members_omitted": false, "servers_in_room": []string{string(r.name)}})
	case route == "PUT v2/send_leave":
		event, err := r.version.NewEventFromUntrustedJSON(request.Content())
		if err != nil {
			r.answer(w, 400, map[string]any{"errcode": "M_BAD_JSON"})
			return
		}
		r.received = append(r.received, event)
		r.take(event)
		r.answer(w, 200, map[string]any{})
	case route == "PUT v2/invite":
		var invite fclient.InviteV2Request
		if err := json.Unmarshal(request.Content(), &invite); err != nil {
			r.answer(w, 400, map[string]any{"errcode": "M_BAD_JSON"})
			return
		}
		signed := invite.Event().Sign(string(r.name), r.key, r.private)
		r.invited = append(r.invited, signed)
		var carried struct {
			State []map[string]any `json:"invite_room_state"`
		}
		json.Unmarshal(request.Content(), &carried)
		r.shown = append(r.shown, carried.State)
		r.answer(w, 200, map[string]any{"event": json.RawMessage(signed.JSON())})
	case route == "GET v1/event":
		event := r.events[parts[2]]
		if event == nil {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		r.answer(w, 200, map[string]any{"origin": string(r.name), "origin_server_ts": time.Now().UnixMilli(), "pdus": []json.RawMessage{event.JSON()}})
	case route == "GET v1/state":
		state := r.list(r.before[req.URL.Query().Get("event_id")])
		r.answer(w, 200, map[string]any{"pdus": raw_events(state), "auth_chain": raw_events(r.chain(state))})
	case route == "GET v1/state_ids":
		state := r.list(r.before[req.URL.Query().Get("event_id")])
		ids := func(events []gomatrixserverlib.PDU) []string {
			out := []string{}
			for _, event := range events {
				out = append(out, event.EventID())
			}
			return out
		}
		r.answer(w, 200, map[string]any{"pdu_ids": ids(state), "auth_chain_ids": ids(r.chain(state))})
	case route == "GET v1/hierarchy":
		// A room as the remote describes it to a walk of spaces, whoever
		// asks, for the asking server to filter.
		state := r.state[parts[2]]
		if state == nil {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		entry := map[string]any{"room_id": parts[2], "num_joined_members": 1, "world_readable": false, "guest_can_join": false, "children_state": []any{}}
		for kind, field := range map[string]string{spec.MRoomJoinRules: "join_rule", "m.room.name": "name"} {
			if event := r.events[state[rooms_key(kind, "")]]; event != nil {
				var content map[string]any
				json.Unmarshal(event.Content(), &content)
				entry[field] = content[field]
			}
		}
		r.answer(w, 200, map[string]any{"room": entry, "children": []any{}, "inaccessible_children": []any{}})
	case route == "GET v1/event_auth":
		chain := r.chain([]gomatrixserverlib.PDU{r.events[parts[3]]})
		if r.bare {
			chain = slices.DeleteFunc(chain, func(event gomatrixserverlib.PDU) bool { return event.Type() == spec.MRoomCreate })
		}
		r.answer(w, 200, map[string]any{"auth_chain": raw_events(chain)})
	case route == "POST v1/get_missing_events":
		if r.missing {
			r.answer(w, 200, map[string]any{"events": []any{}})
			return
		}
		var missing fclient.MissingEvents
		json.Unmarshal(request.Content(), &missing)
		stop := map[string]bool{}
		for _, id := range missing.EarliestEvents {
			stop[id] = true
		}
		var from []string
		for _, id := range missing.LatestEvents {
			if r.events[id] != nil {
				from = append(from, r.events[id].PrevEventIDs()...)
			}
		}
		limit := missing.Limit
		if r.flood {
			limit = len(r.events)
		}
		found := r.walk(from, stop, limit)
		if r.most > 0 && len(found) > r.most {
			found = found[len(found)-r.most:]
		}
		r.answer(w, 200, map[string]any{"events": raw_events(found)})
	case route == "GET v1/timestamp_to_event":
		when, _ := strconv.ParseInt(req.URL.Query().Get("ts"), 10, 64)
		forward := req.URL.Query().Get("dir") == "f"
		var found gomatrixserverlib.PDU
		for _, event := range r.events {
			ts := int64(event.OriginServerTS())
			if event.RoomID().String() != parts[2] {
				continue
			}
			if (forward && ts >= when && (found == nil || ts < int64(found.OriginServerTS()))) || (!forward && ts <= when && (found == nil || ts > int64(found.OriginServerTS()))) {
				found = event
			}
		}
		if found == nil {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		r.answer(w, 200, map[string]any{"event_id": found.EventID(), "origin_server_ts": int64(found.OriginServerTS())})
	case route == "GET v1/backfill":
		limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
		r.answer(w, 200, map[string]any{"origin": string(r.name), "origin_server_ts": time.Now().UnixMilli(), "pdus": raw_events(r.walk(req.URL.Query()["v"], map[string]bool{}, limit))})
	case route == "GET v1/query" && parts[2] == "profile":
		names := map[string]string{r.user("bob"): "Bob", r.user("carol"): "Carol"}
		name, found := names[req.URL.Query().Get("user_id")]
		if !found {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		r.answer(w, 200, map[string]any{"displayname": name})
	case route == "GET v1/media" && parts[2] == "download":
		data, found := r.media[parts[3]]
		if !found {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		r.fetched++
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		metadata, _ := writer.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json"}})
		metadata.Write([]byte("{}"))
		if string(data) == "moved" {
			writer.CreatePart(textproto.MIMEHeader{"Location": {r.server.URL + "/files/moved"}})
		} else {
			header := textproto.MIMEHeader{"Content-Type": {"image/png"}}
			if name := r.names[parts[3]]; name != "" {
				header.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name}))
			}
			part, _ := writer.CreatePart(header)
			part.Write(data)
		}
		writer.Close()
		w.Header().Set("Content-Type", "multipart/mixed; boundary="+writer.Boundary())
		w.Write(body.Bytes())
	case route == "POST v1/user" && len(parts) == 4 && parts[2] == "keys":
		r.queries = append(r.queries, json.RawMessage(request.Content()))
		answer := r.keys
		if parts[3] == "claim" {
			answer = r.claims
		}
		if answer == nil {
			answer = map[string]any{}
		}
		r.answer(w, 200, answer)
	case route == "GET v1/query" && parts[2] == "directory":
		room := r.aliases[req.URL.Query().Get("room_alias")]
		if room == "" {
			r.answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		r.answer(w, 200, map[string]any{"room_id": room, "servers": []string{string(r.name)}})
	default:
		r.answer(w, 404, map[string]any{"errcode": "M_UNRECOGNIZED"})
	}
}

// call sends a signed request to the engine as this server, for the domain
// given, answering the status and the body.
func (r *matrix_remote) call(t *testing.T, method string, path string, content any) (int, map[string]any) {
	t.Helper()
	return r.call_as(t, method, path, content, "example.com", r.private)
}

func (r *matrix_remote) call_as(t *testing.T, method string, path string, content any, destination spec.ServerName, private ed25519.PrivateKey) (int, map[string]any) {
	t.Helper()
	request := fclient.NewFederationRequest(method, r.name, destination, path)
	if content != nil {
		if err := request.SetContent(content); err != nil {
			t.Fatal(err)
		}
	}
	if err := request.Sign(r.name, r.key, private); err != nil {
		t.Fatal(err)
	}
	built, err := request.HTTPRequest()
	if err != nil {
		t.Fatal(err)
	}
	built.Host = "example.com"
	built.URL.Scheme = "http"
	built.URL.Host = "example.com"
	if built.Body == nil {
		built.Body = http.NoBody
	}
	return matrix_engine_request(t, built)
}

// call_raw sends a request whose target goes on the wire as raw, signed over
// the target signed, as a server whose own escaping differs from Go's does.
// The library builds only targets Go would write, so the request is put
// together by hand.
func (r *matrix_remote) call_raw(t *testing.T, method string, raw string, signed string) (int, map[string]any) {
	t.Helper()
	message, err := json.Marshal(map[string]any{"method": method, "uri": signed, "origin": string(r.name), "destination": "example.com"})
	if err != nil {
		t.Fatal(err)
	}
	message, err = gomatrixserverlib.SignJSON(string(r.name), r.key, r.private, message)
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Signatures map[string]map[string]string `json:"signatures"`
	}
	if err := json.Unmarshal(message, &parsed); err != nil {
		t.Fatal(err)
	}
	signature := parsed.Signatures[string(r.name)][string(r.key)]
	if signature == "" {
		t.Fatalf("no signature in %s", message)
	}
	request := httptest.NewRequest(method, "http://example.com"+raw, nil)
	request.Host = "example.com"
	request.Header.Set("Authorization", fmt.Sprintf(`X-Matrix origin="%s",key="%s",sig="%s",destination="example.com"`, r.name, r.key, signature))
	return matrix_engine_request(t, request)
}

// matrix_engine_request hands a request to the engine and answers its status
// and body.
func matrix_engine_request(t *testing.T, request *http.Request) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = request
	if !federation_route(c) {
		return 0, nil
	}
	var body map[string]any
	data := w.Body.Bytes()
	if len(data) > 0 && data[0] == '[' {
		var pair []any
		json.Unmarshal(data, &pair)
		if len(pair) == 2 {
			body, _ = pair[1].(map[string]any)
		}
	} else {
		json.Unmarshal(data, &body)
	}
	return w.Code, body
}

// push sends events to the engine in a transaction, answering what it said
// of each.
func (r *matrix_remote) push(t *testing.T, id string, events ...gomatrixserverlib.PDU) map[string]any {
	t.Helper()
	status, body := r.call(t, "PUT", "/_matrix/federation/v1/send/"+id, map[string]any{"origin": string(r.name), "origin_server_ts": time.Now().UnixMilli(), "pdus": raw_events(events)})
	if status != 200 {
		t.Fatalf("transaction answered %d %v", status, body)
	}
	results, _ := body["pdus"].(map[string]any)
	return results
}

// edus_of answers the ephemeral events the remote was sent of a type.
func (r *matrix_remote) edus_of(kind string) []gomatrixserverlib.EDU {
	r.lock.Lock()
	defer r.lock.Unlock()
	var out []gomatrixserverlib.EDU
	for _, edu := range r.edus {
		if edu.Type == kind {
			out = append(out, edu)
		}
	}
	return out
}

// received_of answers the events the remote was sent of a type, by whom.
func (r *matrix_remote) received_of(kind string, sender string) []gomatrixserverlib.PDU {
	r.lock.Lock()
	defer r.lock.Unlock()
	var out []gomatrixserverlib.PDU
	for _, event := range r.received {
		if event.Type() == kind && string(event.SenderID()) == sender {
			out = append(out, event)
		}
	}
	return out
}

// create_matrix_test_env is alice with a hosted Matrix account
// @alice:example.com ("m1"), the engine reaching other servers by plain HTTP
// and with its caches empty, and the inbound log installed.
func create_matrix_test_env(t *testing.T) (*User, *inbound_log) {
	t.Helper()
	alice := create_linked_test_env(t)
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', '', '@alice:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.com"}))
	actor_register(alice, "m1", "matrix", "example.com", "alice")
	saved_scheme, saved_identities, saved_targets, saved_limiter, saved_version := federation_scheme, federation_identities, federation_targets, rate_limit_host, rooms_version_default
	federation_scheme = "http"
	federation_identities = map[spec.ServerName]*federation_identity{}
	federation_targets = bounded_create[string, federation_target](4096, 0, nil)
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100000, window: 60}
	t.Cleanup(func() {
		// The linked sessions read these as they run (network_admit charges
		// rate_limit_host), and create_linked_test_env's cleanup, which ends
		// them, runs after this one: they end first.
		linked_test_end()
		federation_scheme, federation_identities, federation_targets, rate_limit_host, rooms_version_default = saved_scheme, saved_identities, saved_targets, saved_limiter, saved_version
	})
	logrus.SetOutput(io.Discard)
	log := &inbound_log{}
	log.install(t)
	t.Cleanup(federation_workers_drain)
	t.Cleanup(signals_timers_stop)
	return alice, log
}

// signals_timers_stop stops the typing timers a test left armed: one fires
// signals_typing_held after the typing it ends, by which time the next test
// is laying a directory of its own.
func signals_timers_stop() {
	signals_timers_lock.Lock()
	defer signals_timers_lock.Unlock()
	for key, timer := range signals_timers {
		timer.Stop()
		delete(signals_timers, key)
	}
}

// federation_workers_drain ends every destination's worker before the test's
// databases go: a worker ends only once its queue is empty, so one backing off
// from a remote the test has closed would otherwise wake in a later test.
func federation_workers_drain() {
	db := networks_database()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		db.exec("delete from outbox")
		db.exec("delete from destinations")
		federation_workers_lock.Lock()
		running := len(federation_workers)
		for _, wake := range federation_workers {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		federation_workers_lock.Unlock()
		if running == 0 {
			return
		}
	}
}

// matrix_join has alice accept an invitation from bob to a room of the
// remote's and join it.
func matrix_join(t *testing.T, r *matrix_remote, alice *User, room string) {
	t.Helper()
	matrix_invite(t, r, room)
	thread := linked_thread(alice)
	joined := decoded(t)(api_account_room_join(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(room)}, nil))
	if joined["conversation"] != room {
		t.Fatalf("join = %v", joined)
	}
}

// matrix_invite has bob invite alice to a remote room, as matrix_join does
// before she joins.
func matrix_invite(t *testing.T, r *matrix_remote, room string) {
	t.Helper()
	invitee := "@alice:example.com"
	invite := r.build(room, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite"}, r.edge[room], r.state[room])
	// The room's create event and name, whole, as Synapse shows a room
	// (MSC4311).
	shown := raw_events([]gomatrixserverlib.PDU{r.events[r.state[room][rooms_key(spec.MRoomCreate, "")]], r.events[r.state[room][rooms_key("m.room.name", "")]]})
	request := map[string]any{"event": json.RawMessage(invite.JSON()), "room_version": string(r.version.Version()), "invite_room_state": shown}
	status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(invite.EventID()), request)
	if status != 200 {
		t.Fatalf("invitation answered %d %v", status, body)
	}
	signed, err := r.version.NewEventFromUntrustedJSON(mustjson(body["event"]))
	if err != nil {
		t.Fatal(err)
	}
	if err := gomatrixserverlib.VerifyEventSignatures(t.Context(), signed, federation_keyring(), federation_sender); err != nil || !strings.Contains(string(signed.JSON()), `"example.com":{`) {
		t.Fatalf("the invitation came back without this server's signature: %v %s", err, signed.JSON())
	}
	r.lock.Lock()
	r.take(signed)
	r.lock.Unlock()
}

func mustjson(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}

// TestMatrixDiscovery: a Matrix domain names itself on 443 and publishes its
// signing key, signed by itself; another domain of the server is not one.
func TestMatrixDiscovery(t *testing.T) {
	create_matrix_test_env(t)
	get := func(host string, path string) (int, []byte, bool) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "http://"+host+path, nil)
		answered := federation_route(c)
		return w.Code, w.Body.Bytes(), answered
	}
	if status, body, _ := get("example.com", "/.well-known/matrix/server"); status != 200 || !strings.Contains(string(body), `"m.server":"example.com:443"`) {
		t.Errorf("well-known = %d %s", status, body)
	}
	if _, _, answered := get("other.example", "/.well-known/matrix/server"); answered {
		t.Error("a domain with no Matrix account answered the well-known document")
	}
	status, body, _ := get("example.com", "/_matrix/key/v2/server")
	var keys gomatrixserverlib.ServerKeys
	if status != 200 || json.Unmarshal(body, &keys) != nil || keys.ServerName != "example.com" || len(keys.VerifyKeys) != 1 {
		t.Fatalf("keys = %d %s", status, body)
	}
	for id, key := range keys.VerifyKeys {
		if err := gomatrixserverlib.VerifyJSON("example.com", id, ed25519.PublicKey(key.Key), body); err != nil {
			t.Errorf("the key document is not signed by its key: %v", err)
		}
		if id != federation_identity_of("example.com").key {
			t.Errorf("key id = %s", id)
		}
	}
	if status, _, _ := get("other.example", "/_matrix/key/v2/server"); status != 404 {
		t.Errorf("keys of a domain with no Matrix account = %d", status)
	}
	if status, body, _ := get("example.com", "/_matrix/federation/v1/version"); status != 200 || !strings.Contains(string(body), "Mochi") {
		t.Errorf("version = %d %s", status, body)
	}
	if status, body, _ := get("example.com", "/_matrix/client/v3/sync"); status != 404 || !strings.Contains(string(body), "M_UNRECOGNIZED") {
		t.Errorf("client interface = %d %s, want it unrecognised", status, body)
	}
}

// TestMatrixKeyType: an ed25519 key is made, its public half as Matrix
// writes it.
func TestMatrixKeyType(t *testing.T) {
	public, private, err := key_generate(key_ed25519)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.RawStdEncoding.DecodeString(public)
	if err != nil || len(decoded) != ed25519.PublicKeySize || !strings.Contains(private, "PRIVATE KEY") {
		t.Errorf("ed25519 key = %q, %q", public, private)
	}
}

// TestMatrixOriginsIndexed: the domains the queue is sent from, which every
// request sent reads, are read by searches of the queue's origin index, each
// once, never by a walk of the queue.
func TestMatrixOriginsIndexed(t *testing.T) {
	test_bare_directory(t)
	db := networks_database()
	federation_create(db)
	for _, origin := range []string{"b.example", "", "a.example", "b.example", "a.example"} {
		db.exec("insert into outbox (destination, origin, kind, body, created) values ('there.example', ?, 'pdu', '{}', ?)", origin, now())
	}
	rows, err := db.rows(federation_origins)
	var origins []string
	for _, row := range rows {
		origins = append(origins, row_string(row, "origin"))
	}
	if err != nil || !slices.Equal(origins, []string{"a.example", "b.example"}) {
		t.Errorf("the queue's origins = %v (%v), want each once", origins, err)
	}
	plan, err := db.rows("explain query plan " + federation_origins)
	if err != nil || len(plan) == 0 {
		t.Fatalf("CONTROL: the plan = %v (%v)", plan, err)
	}
	for _, step := range plan {
		if detail := row_string(step, "detail"); strings.Contains(detail, "outbox") && !strings.HasPrefix(detail, "SEARCH outbox USING COVERING INDEX outbox_origin") {
			t.Errorf("THE POINT: the queue's origins are read by %q", detail)
		}
	}
}

// TestMatrixRequests: a request from another server is taken only with its
// signature, by its own key, for this server; and not from a server blocked
// here.
func TestMatrixRequests(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	path := "/_matrix/federation/v1/query/profile?user_id=" + url.QueryEscape("@alice:example.com")
	if status, body := r.call(t, "GET", path, nil); status != 200 || body["displayname"] != "Alice" {
		t.Errorf("profile = %d %v", status, body)
	}
	// A hosted account's picture, as the client interface and its member
	// events give it.
	data := account_data(account_hosted_get(alice, "m1"))
	data["avatar"] = "mxc://example.com/face"
	db_user_brief(alice, "user").account_set("m1", map[string]any{"data": json_encode(data)})
	if status, body := r.call(t, "GET", path, nil); status != 200 || body["avatar_url"] != "mxc://example.com/face" || body["displayname"] != "Alice" {
		t.Errorf("THE POINT: profile with a picture = %d %v", status, body)
	}
	if status, body := r.call(t, "GET", path+"&field=avatar_url", nil); status != 200 || body["avatar_url"] != "mxc://example.com/face" {
		t.Errorf("THE POINT: the picture alone = %d %v", status, body)
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/query/profile?user_id="+url.QueryEscape("@nobody:example.com"), nil); status != 404 {
		t.Errorf("profile of no one = %d", status)
	}
	unsigned := httptest.NewRequest("GET", "http://example.com"+path, nil)
	if status, _ := matrix_engine_request(t, unsigned); status != 401 {
		t.Errorf("unsigned request = %d, want 401", status)
	}
	_, forger, _ := ed25519.GenerateKey(rand.Reader)
	if status, _ := r.call_as(t, "GET", path, nil, "example.com", forger); status != 401 {
		t.Errorf("request signed by another key = %d, want 401", status)
	}
	if status, _ := r.call_as(t, "GET", path, nil, "other.example", r.private); status == 200 {
		t.Errorf("request for another server = %d", status)
	}
	// An event id of version 3 may hold a slash, sent escaped.
	if status, body := r.call(t, "GET", "/_matrix/federation/v1/event/"+url.PathEscape("$abc/def+ghi"), nil); status != 404 || body["errcode"] != "M_NOT_FOUND" {
		t.Errorf("an escaped slash in an event id = %d %v, want the event looked for", status, body)
	}
	// A server that leaves `|` unescaped sends the path Go would rebuild with
	// `%7C` and the slash unescaped: the signature covers the target as sent,
	// and the path splits as sent.
	raw := "/_matrix/federation/v1/event/$abc|def%2Fghi"
	if status, body := r.call_raw(t, "GET", raw, raw); status != 404 || body["errcode"] != "M_NOT_FOUND" {
		t.Errorf("THE POINT: an event id holding | beside an escaped slash = %d %v, want the event looked for", status, body)
	}
	if status, _ := r.call_raw(t, "GET", raw, "/_matrix/federation/v1/event/$abc%7Cdef/ghi"); status != 401 {
		t.Errorf("THE POINT: a signature over Go's re-escaping of the target = %d, want 401", status)
	}
	// A user id naming no valid server is a bad request.
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/query/profile?user_id="+url.QueryEscape("@user1:localhost:http")+"&field=displayname", nil); status != 400 {
		t.Errorf("THE POINT: a profile of a user on a malformed server = %d, want 400", status)
	}
	// Paths with no route are unknown, signed or not, and a route asked with
	// another method is told so, as Synapse answers them.
	for _, c := range []struct {
		method string
		path   string
		status int
	}{
		{"GET", "/_matrix/federation/unknown", 404},
		{"GET", "/_matrix/federation/v1/unknown", 404},
		{"PUT", "/_matrix/federation/v1/version", 405},
		{"POST", "/_matrix/federation/v1/send/x", 405},
	} {
		if status, body := matrix_engine_request(t, httptest.NewRequest(c.method, "http://example.com"+c.path, nil)); status != c.status || body["errcode"] != "M_UNRECOGNIZED" {
			t.Errorf("THE POINT: %s %s = %d %v, want %d", c.method, c.path, status, body, c.status)
		}
	}
	// A domain this server only still sends as, its last events queued,
	// answers what a server sent them asks after.
	if networks_key("matrix gone.example", key_ed25519) == "" {
		t.Fatal("CONTROL: no key for the domain still sent as")
	}
	networks_database().exec("insert into outbox (destination, origin, kind, body, created) values ('unreached.example', 'gone.example', 'pdu', '{}', ?)", now())
	asked := fclient.NewFederationRequest("GET", r.name, "gone.example", "/_matrix/federation/v1/event/"+url.PathEscape("$missing"))
	if err := asked.Sign(r.name, r.key, r.private); err != nil {
		t.Fatal(err)
	}
	built, err := asked.HTTPRequest()
	if err != nil {
		t.Fatal(err)
	}
	built.Host, built.URL.Scheme, built.URL.Host, built.Body = "gone.example", "http", "gone.example", http.NoBody
	if status, body := matrix_engine_request(t, built); status != 404 || body["errcode"] != "M_NOT_FOUND" {
		t.Errorf("THE POINT: a request to a domain still sent as = %d %v, want the event looked for", status, body)
	}
	networks_database().exec("insert into blocks (domain, created) values ('127.0.0.1', 1)")
	if status, _ := r.call(t, "GET", path, nil); status != 403 {
		t.Errorf("request from a blocked server = %d, want 403", status)
	}
}

// TestMatrixJoin: across every room version, an invitation from another
// server is countersigned and told to the user's apps; accepting it joins
// the room through that server, telling the apps of the room, its members
// and its history in order; the room's messages arrive in transactions; and
// what the user sends reaches the other server signed by this one.
func TestMatrixJoin(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	for _, version := range []gomatrixserverlib.RoomVersion{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"} {
		t.Run("v"+string(version), func(t *testing.T) {
			r := create_matrix_remote(t, version)
			room := r.room("Remote room "+string(version), "invite")
			bob := r.user("bob")
			first := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "one " + string(version)})
			r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "two " + string(version)})
			matrix_join(t, r, alice, room)
			invite := log.find(t, "invite", func(e map[string]any) bool { return e["conversation"] == room })
			if invite["from"] != bob || invite["name"] != "Remote room "+string(version) {
				t.Errorf("invite = %v", invite)
			}
			summary := log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == room })
			if summary["name"] != "Remote room "+string(version) || summary["count"] != 2 {
				t.Errorf("room = %v", summary)
			}
			if member := log.find(t, "member", func(e map[string]any) bool { return e["conversation"] == room }); member["id"] != bob || member["name"] != "Bob" {
				t.Errorf("member = %v", member)
			}
			history := log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["conversation"] == room })
			if len(history) != 2 || history[0]["body"] != "one "+string(version) || history[1]["body"] != "two "+string(version) || history[0]["id"] != first.EventID() {
				t.Errorf("history = %v", history)
			}
			if membership := rooms_membership(room, "@alice:example.com"); membership != spec.Join {
				t.Errorf("membership = %q", membership)
			}
			// A message in a transaction.
			three := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "three"})
			if results := r.push(t, "t1"+string(version), three); results[three.EventID()] == nil || len(results[three.EventID()].(map[string]any)) != 0 {
				t.Errorf("transaction results = %v", results)
			}
			if message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == three.EventID() }); message["body"] != "three" || message["from"] != bob || message["name"] != "Bob" || message["room"] != true {
				t.Errorf("message = %v", message)
			}
			// What the user sends.
			thread := linked_thread(alice)
			object := sl.NewDict(2)
			object.SetKey(sl.String("conversation"), sl.String(room))
			object.SetKey(sl.String("content"), sl.String("hello bob"))
			sent := decoded(t)(api_account_object_create(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), object}, []sl.Tuple{{sl.String("key"), sl.String("chat|" + string(version))}}))
			wait(t, "the message at the other server", func() bool { return len(r.received_of("m.room.message", "@alice:example.com")) == 1 })
			got := r.received_of("m.room.message", "@alice:example.com")[0]
			if got.EventID() != sent["id"] || !strings.Contains(string(got.Content()), "hello bob") || !slices.Contains(got.PrevEventIDs(), three.EventID()) {
				t.Errorf("sent %v, the other server has %s", sent, got.JSON())
			}
			again := decoded(t)(api_account_object_create(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), object}, []sl.Tuple{{sl.String("key"), sl.String("chat|" + string(version))}}))
			if again["id"] != sent["id"] {
				t.Errorf("the same key sent again: %v", again)
			}
			if own := log.matching(func(e map[string]any) bool { return e["id"] == sent["id"] }); len(own) > 0 {
				t.Errorf("the user's own message was told back: %v", own)
			}
			// Messages share the state before them.
			count := func() int64 {
				row, _ := networks_database().row("select count(*) as n from snapshots where room=?", room)
				return row_int(row, "n")
			}
			snapshots := count()
			for i := range 3 {
				event := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprintf("more %d", i)})
				r.push(t, fmt.Sprintf("more%s-%d", version, i), event)
			}
			object.SetKey(sl.String("content"), sl.String("and more"))
			decoded(t)(api_account_object_create(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), object}, nil))
			if after := count(); after != snapshots {
				t.Errorf("snapshots went from %d to %d over four messages", snapshots, after)
			}
		})
	}
}

// TestMatrixTransactions: what another server sends is checked: a
// transaction is taken once; an event its auth events do not allow is
// rejected and not shown; events missing before one are asked for, and
// where they cannot be had the state at them is; branches are resolved by
// the room version's algorithm; and an event the room has moved past is
// kept but not shown or built on.
// A matrix_faulty client panics when asked for missing events, as a fault in
// taking an event would.
type matrix_faulty struct {
	fclient.FederationClient
}

func (matrix_faulty) LookupMissingEvents(context.Context, spec.ServerName, spec.ServerName, string, fclient.MissingEvents, gomatrixserverlib.RoomVersion) (fclient.RespMissingEvents, error) {
	panic("a fault in taking the event")
}

// TestMatrixFault: a fault in taking one event of a transaction is that
// event's failure alone. The transaction is answered, the rest of it taken,
// and the room let go for the events that follow.
func TestMatrixFault(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	faulty, other := r.room("Faulty", "invite"), r.room("Other", "invite")
	bob := r.user("bob")
	matrix_join(t, r, alice, faulty)
	matrix_join(t, r, alice, other)
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	// An event whose prev event is missing has the engine ask for it.
	r.event(faulty, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "missed"})
	broken := r.event(faulty, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after a fault"})
	fine := r.event(other, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "beside a fault"})
	saved := federation_client
	// The federation workers read the client as they send what the joins
	// queued (the joined user's presence among it): drained before the
	// client changes, and again before it is put back.
	federation_workers_drain()
	t.Cleanup(func() {
		federation_workers_drain()
		federation_client = saved
	})
	federation_client = func() fclient.FederationClient { return matrix_faulty{saved()} }
	results := r.push(t, "fault", broken, fine)
	if result, _ := results[broken.EventID()].(map[string]any); result == nil || result["error"] == nil {
		t.Errorf("THE POINT: the event a fault stopped = %v", results)
	}
	if !shown("beside a fault") {
		t.Error("THE POINT: the rest of the transaction was not taken")
	}
	value, _ := rooms_locks.Load(faulty)
	if lock, ok := value.(*sync.Mutex); !ok || !lock.TryLock() {
		t.Error("THE POINT: the room was left held")
	} else {
		lock.Unlock()
	}
}

// A matrix_slow client answers a request for missing events only once let
// go, as a server answering as slowly as it likes does, or when the request
// is given up.
type matrix_slow struct {
	fclient.FederationClient
	asked   chan struct{}
	release chan struct{}
}

func (s matrix_slow) LookupMissingEvents(ctx context.Context, origin spec.ServerName, server spec.ServerName, room string, missing fclient.MissingEvents, version gomatrixserverlib.RoomVersion) (fclient.RespMissingEvents, error) {
	select {
	case s.asked <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return fclient.RespMissingEvents{}, ctx.Err()
	}
	return s.FederationClient.LookupMissingEvents(ctx, origin, server, room, missing, version)
}

// TestMatrixSlowServer: what an event lacks is fetched from the server that
// sent it with its room not held, so a server answering slowly holds up only
// its own transaction, never what anyone else does in the room; and the
// fetching for a transaction ends at its deadline.
func TestMatrixSlowServer(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Slow", "invite")
	matrix_join(t, r, alice, room)
	bob := r.user("bob")
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	saved := federation_client
	// The federation workers read the client as they send what the joins
	// queued (the joined user's presence among it): drained before the
	// client changes, and again before it is put back.
	federation_workers_drain()
	t.Cleanup(func() {
		federation_workers_drain()
		federation_client = saved
	})
	slow := func(asked chan struct{}, release chan struct{}) {
		federation_client = func() fclient.FederationClient { return matrix_slow{saved(), asked, release} }
	}
	asked, release := make(chan struct{}, 1), make(chan struct{})
	slow(asked, release)
	pushed := func(id string, event gomatrixserverlib.PDU) chan map[string]any {
		answered := make(chan map[string]any, 1)
		go func() {
			_, body := r.call(t, "PUT", "/_matrix/federation/v1/send/"+id, map[string]any{"origin": string(r.name), "origin_server_ts": time.Now().UnixMilli(), "pdus": raw_events([]gomatrixserverlib.PDU{event})})
			answered <- body
		}()
		return answered
	}

	// A gap whose events the server is slow to give: alice still speaks.
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "slowly missed"})
	answered := pushed("slow", r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "slowly after"}))
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the missing events were never asked for")
	}
	spoken := make(chan error, 1)
	go func() {
		_, err := rooms_message(context.Background(), "m1", "@alice:example.com", room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "meanwhile"}, "")
		spoken <- err
	}()
	select {
	case err := <-spoken:
		if err != nil {
			t.Errorf("alice's message = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("THE POINT: alice could not speak in the room while another server was slow to answer")
		defer func() { <-spoken }()
	}
	close(release)
	select {
	case <-answered:
	case <-time.After(10 * time.Second):
		t.Fatal("the transaction was never answered")
	}
	if !shown("slowly missed") || !shown("slowly after") {
		t.Error("CONTROL: the events after the slow server answered were not taken")
	}

	// A server that never answers: the transaction is answered at its
	// deadline, the event refused.
	previous := federation_transaction_deadline
	federation_transaction_deadline = 300 * time.Millisecond
	t.Cleanup(func() { federation_transaction_deadline = previous })
	never := make(chan struct{})
	defer close(never)
	slow(make(chan struct{}, 1), never)
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "never sent"})
	stuck := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "never taken"})
	select {
	case body := <-pushed("never", stuck):
		results, _ := body["pdus"].(map[string]any)
		if result, _ := results[stuck.EventID()].(map[string]any); result == nil || result["error"] == nil || shown("never taken") {
			t.Errorf("THE POINT: an event whose server never answers = %v", body)
		}
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: a transaction whose events' server never answers was not answered at its deadline")
	}
}

// TestMatrixInviteSlowServer: inviting someone elsewhere holds the room only
// to build the invitation and to take it, not while their server is asked:
// the room goes on meanwhile, and the invitation countersigned is taken as
// the room has come to be, refused where the inviter may no longer invite.
func TestMatrixInviteSlowServer(t *testing.T) {
	create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	alice := "@alice:example.com"
	room, err := clients_make(t.Context(), alice, clients_creation{Preset: "private_chat", Name: "Waiting"}, "")
	if err != nil {
		t.Fatal(err)
	}
	version := rooms_version(room)
	invite := func(person string, meanwhile func()) error {
		t.Helper()
		r.stall, r.stalled = make(chan struct{}), make(chan struct{}, 1)
		invited := make(chan error, 1)
		go func() {
			var out rooms_outbox
			err := rooms_invite(context.Background(), version, room, alice, person, false, &out)
			out.flush()
			invited <- err
		}()
		select {
		case <-r.stalled:
		case <-time.After(5 * time.Second):
			t.Fatal("CONTROL: the invitation never reached the other server")
		}
		meanwhile()
		close(r.stall)
		select {
		case err := <-invited:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("the invitation never ended")
		}
		return nil
	}

	// Alice speaks while the invitee's server is slow.
	carol := r.user("carol")
	err = invite(carol, func() {
		spoken := make(chan error, 1)
		go func() {
			_, err := rooms_message(context.Background(), "m1", alice, room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "meanwhile"}, "")
			spoken <- err
		}()
		select {
		case err := <-spoken:
			if err != nil {
				t.Errorf("alice's message = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("THE POINT: the room was held while the invitee's server was asked")
		}
	})
	if err != nil || rooms_membership(room, carol) != spec.Invite {
		t.Errorf("the invitation = %v, membership %q", err, rooms_membership(room, carol))
	}

	// Alice gives up her power meanwhile: the invitation is refused.
	dave := r.user("dave")
	err = invite(dave, func() {
		levels := clients_state_content(room, spec.MRoomPowerLevels, "")
		levels["invite"], levels["users"] = 50, map[string]any{alice: 0}
		empty := ""
		if _, err := rooms_send(context.Background(), room, alice, spec.MRoomPowerLevels, &empty, levels); err != nil {
			t.Errorf("CONTROL: alice giving up her power = %v", err)
		}
	})
	if err == nil || rooms_membership(room, dave) == spec.Invite {
		t.Errorf("THE POINT: an invitation from someone who may no longer invite = %v, membership %q", err, rooms_membership(room, dave))
	}
}

func TestMatrixTransactions(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Checks", "invite")
	bob, carol := r.user("bob"), r.user("carol")
	matrix_join(t, r, alice, room)
	message := func(sender string, body string, prevs []string, state map[string]string) gomatrixserverlib.PDU {
		r.lock.Lock()
		defer r.lock.Unlock()
		return r.build(room, sender, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": body}, prevs, state)
	}
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}

	// A transaction taken once: what a repeat carries is not looked at.
	once := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "once"})
	r.push(t, "same", once)
	later := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "repeat"})
	if results := r.push(t, "same", later); len(results) != 0 || shown("repeat") {
		t.Errorf("a repeated transaction was taken: %v", results)
	}
	r.push(t, "after", later)
	if !shown("repeat") {
		t.Error("the event was not taken in a new transaction")
	}

	// Rejected: carol is not in the room.
	r.lock.Lock()
	edge, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	r.lock.Unlock()
	intruder := message(carol, "let me in", edge, state)
	results := r.push(t, "intruder", intruder)
	// Each is answered as handled, as Synapse answers an event it rejects.
	if result, _ := results[intruder.EventID()].(map[string]any); result == nil || result["error"] != nil || shown("let me in") || !rooms_rejected(intruder.EventID()) {
		t.Errorf("THE POINT: an event from someone not in the room: %v", results)
	}

	// Rejected by its own auth events, which leave out bob's membership,
	// though the room's state allows him.
	r.lock.Lock()
	edge, state = slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	unauthorised := r.forge(room, bob, "no membership named", edge, []string{state[rooms_key(spec.MRoomCreate, "")], state[rooms_key(spec.MRoomPowerLevels, "")]})
	r.lock.Unlock()
	results = r.push(t, "unauthorised", unauthorised)
	if result, _ := results[unauthorised.EventID()].(map[string]any); result == nil || result["error"] != nil || shown("no membership named") || !rooms_rejected(unauthorised.EventID()) {
		t.Errorf("THE POINT: an event its auth events do not allow: %v", results)
	}

	// Missing events asked for.
	gap1 := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "missed"})
	gap2 := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the missed"})
	r.push(t, "gap", gap2)
	if !shown("missed") || !shown("after the missed") {
		t.Error("the missing event was not fetched")
	}
	if rooms_point(gap1.EventID()) == false {
		t.Error("the fetched event has no state")
	}

	// What the server asked the remote for since a point.
	asked := func(since int, prefix string) []string {
		r.lock.Lock()
		defer r.lock.Unlock()
		var out []string
		for _, request := range r.asked[since:] {
			if strings.HasPrefix(request, prefix) {
				out = append(out, request)
			}
		}
		return out
	}
	mark := func() int {
		r.lock.Lock()
		defer r.lock.Unlock()
		return len(r.asked)
	}

	// Where they cannot be had, the event is refused, as Synapse refuses it,
	// and the state at them is not asked for.
	since := mark()
	r.missing = true
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "never sent"})
	beyond := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "beyond the hole"})
	results = r.push(t, "hole", beyond)
	r.missing = false
	if result, _ := results[beyond.EventID()].(map[string]any); !strings.Contains(fmt.Sprint(result["error"]), "isn't divulging") || shown("beyond the hole") || shown("never sent") || rooms_known(beyond.EventID()) {
		t.Errorf("THE POINT: an event whose prev events its server will not give = %v", results)
	}
	if found := append(asked(since, "GET /_matrix/federation/v1/state/"), asked(since, "GET /_matrix/federation/v1/state_ids/")...); len(found) != 0 {
		t.Errorf("THE POINT: the state at a hole was asked for: %v", found)
	}

	// An event fetched for it whose own prev events are not given: the state
	// at them is asked for by its events' ids, all held here.
	since = mark()
	r.most = 1
	unseen := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "unseen"})
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "past the gap"})
	after := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the gap"})
	r.push(t, "partial", after)
	r.most = 0
	if !shown("past the gap") || !shown("after the gap") || shown("unseen") || !rooms_point(unseen.EventID()) {
		t.Error("THE POINT: the events after a gap in those fetched were not taken")
	}
	if len(asked(since, "GET /_matrix/federation/v1/state_ids/")) != 1 || len(asked(since, "GET /_matrix/federation/v1/state/")) != 0 {
		t.Errorf("THE POINT: the state at a gap, all held, was not asked for by its ids alone: %v", asked(since, "GET"))
	}

	// An answer holding more missing events than were asked for is read
	// only for as many, those nearest the event, and the state at the gap
	// before them asked for.
	r.flood = true
	var flooded []string
	for i := range rooms_fill_limit + 5 {
		flooded = append(flooded, fmt.Sprintf("flood %d", i))
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": flooded[i]})
	}
	r.push(t, "flood", r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the flood"}))
	r.flood = false
	taken := 0
	for _, body := range flooded {
		if shown(body) {
			taken++
		}
	}
	if !shown("after the flood") || taken != rooms_fill_limit || shown(flooded[0]) {
		t.Errorf("THE POINT: of %d missing events answered for %d asked, %d were taken; the event after them shown %v", len(flooded), rooms_fill_limit, taken, shown("after the flood"))
	}

	// The state's events not held are fetched one by one where few, and the
	// whole state is asked for where most are missing.
	key := func(n int) *string {
		k := fmt.Sprint(n)
		return &k
	}
	var held []gomatrixserverlib.PDU
	for n := range 10 {
		held = append(held, r.event(room, bob, "m.test", key(n), map[string]any{"n": n}))
	}
	r.push(t, "held", held...)
	gap := func(name string, unsent int) int {
		t.Helper()
		since := mark()
		r.most = 1
		for n := range unsent {
			r.event(room, bob, "m.test", key(100*len(name)+n), map[string]any{"unsent": n})
		}
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": name + " unseen"})
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": name + " past"})
		r.push(t, name, r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": name + " after"}))
		r.most = 0
		if !shown(name + " after") {
			t.Errorf("the events after the %s gap were not taken", name)
		}
		return since
	}
	since = gap("few", 1)
	if len(asked(since, "GET /_matrix/federation/v1/event/")) != 2 || len(asked(since, "GET /_matrix/federation/v1/state/")) != 0 {
		t.Errorf("THE POINT: a state event missing among many held was not fetched alone: %v", asked(since, "GET"))
	}
	since = gap("most", 30)
	if len(asked(since, "GET /_matrix/federation/v1/state/")) != 1 {
		t.Errorf("THE POINT: a state mostly missing was not asked for whole: %v", asked(since, "GET"))
	}

	// An auth event the events after a gap name, which the state at the gap
	// brings in, is taken from that state, not asked for again.
	since = mark()
	r.event(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join", "displayname": "Robert"})
	r.most = 1
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "renamed unseen"})
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "renamed past"})
	r.push(t, "renamed", r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "renamed after"}))
	r.most = 0
	if !shown("renamed after") || len(asked(since, "GET /_matrix/federation/v1/event_auth/")) != 0 {
		t.Errorf("THE POINT: an auth event the state at a gap brings in was asked for: %v", asked(since, "GET"))
	}

	// A run of missed events each authorised by the one before it, a member
	// renaming themselves over and over, is taken by the events fetched with
	// it, each taken before the next: no auth chain is asked for, as a
	// server that serves none would refuse it.
	since = mark()
	r.lock.Lock()
	r.refuse["GET v1/event_auth"] = matrix_refusal{404, map[string]any{"errcode": "M_NOT_FOUND", "error": "Unknown event"}}
	r.lock.Unlock()
	for n := range 5 {
		r.event(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join", "displayname": fmt.Sprint("Robert ", n)})
	}
	results = r.push(t, "renaming", r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "renamed again"}))
	r.lock.Lock()
	delete(r.refuse, "GET v1/event_auth")
	r.lock.Unlock()
	if !shown("renamed again") || len(asked(since, "GET /_matrix/federation/v1/event_auth/")) != 0 {
		t.Errorf("THE POINT: a run of missed events each authorised by the one before = %v, asked %v", results, asked(since, "GET"))
	}

	// Why an event was refused reads as the remote's refusal, not its bytes.
	r.lock.Lock()
	r.refuse["GET v1/event_auth"] = matrix_refusal{404, map[string]any{"errcode": "M_NOT_FOUND", "error": "Unknown event"}}
	edge, state = slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	orphan := r.forge(room, bob, "orphan", edge, []string{state[rooms_key(spec.MRoomCreate, "")], state[rooms_key(spec.MRoomPowerLevels, "")], state[rooms_key(spec.MRoomMember, bob)], "$nowhere"})
	r.lock.Unlock()
	results = r.push(t, "orphan", orphan)
	if result, _ := results[orphan.EventID()].(map[string]any); result["error"] != "auth events: M_NOT_FOUND: Unknown event" {
		t.Errorf("THE POINT: the reason an event was refused = %v", result)
	}

	// Branches: two names set on parallel branches, the later winning.
	r.lock.Lock()
	edge, state = slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	empty := ""
	alpha := r.build(room, bob, "m.room.name", &empty, map[string]any{"name": "Alpha"}, edge, state)
	time.Sleep(5 * time.Millisecond)
	beta := r.build(room, bob, "m.room.name", &empty, map[string]any{"name": "Beta"}, edge, state)
	r.events[alpha.EventID()], r.events[beta.EventID()] = alpha, beta
	r.before[alpha.EventID()], r.before[beta.EventID()] = state, state
	r.lock.Unlock()
	r.push(t, "beta", beta)
	r.push(t, "alpha", alpha)
	current, _ := rooms_current(room)
	if current[rooms_key("m.room.name", "")] != beta.EventID() {
		t.Errorf("resolved name = %s, want the later branch's %s", current[rooms_key("m.room.name", "")], beta.EventID())
	}
	for _, branch := range []string{alpha.EventID(), beta.EventID()} {
		if found, _ := networks_database().exists("select 1 from extremities where room=? and event=?", room, branch); !found {
			t.Errorf("branch %s is not at the room's edge", branch)
		}
	}

	// Soft-failed: carol joins and is banned, and a message she sent from
	// before the ban arrives after it.
	r.lock.Lock()
	r.edge[room] = []string{alpha.EventID(), beta.EventID()}
	r.state[room][rooms_key("m.room.name", "")] = beta.EventID()
	r.lock.Unlock()
	invite := r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "invite"})
	join := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	r.push(t, "carol", invite, join)
	r.lock.Lock()
	edge, state = slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	r.lock.Unlock()
	ban := r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "ban"})
	r.push(t, "ban", ban)
	// Rejected by the state before it: carol names her join among its auth
	// events, but follows her ban.
	r.lock.Lock()
	banned := r.forge(room, carol, "after the ban", []string{ban.EventID()}, []string{r.state[room][rooms_key(spec.MRoomCreate, "")], r.state[room][rooms_key(spec.MRoomPowerLevels, "")], join.EventID()})
	r.lock.Unlock()
	results = r.push(t, "banned", banned)
	if result, _ := results[banned.EventID()].(map[string]any); result == nil || result["error"] != nil || shown("after the ban") || !rooms_rejected(banned.EventID()) {
		t.Errorf("THE POINT: an event the state before it does not allow: %v", results)
	}
	late := message(carol, "from before the ban", edge, state)
	r.push(t, "late", late)
	if shown("from before the ban") || rooms_known(late.EventID()) || rooms_rejected(late.EventID()) {
		t.Error("a message the room has moved past was shown or taken into the timeline")
	}
	if found, _ := networks_database().exists("select 1 from extremities where event=?", late.EventID()); found {
		t.Error("a soft-failed event is built on")
	}
	if rooms_event(late.EventID()) == nil {
		t.Error("a soft-failed event is not kept")
	}
}

// TestMatrixGapHeld: a prev event no one sent, fetched to fill a gap, is
// stored with its room held, as every event the room takes is, so it cannot
// be stored as a point while the room takes the same event into its
// timeline; one the room made a point of while the gap waited keeps its
// state, and the gap keeps none for it.
func TestMatrixGapHeld(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Gaps", "invite")
	matrix_join(t, r, alice, room)
	unsent := r.event(room, r.user("bob"), "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "unsent"})
	stored := func() bool {
		found, _ := networks_database().exists("select 1 from events where id=?", unsent.EventID())
		return found
	}
	fetched := func() bool {
		r.lock.Lock()
		defer r.lock.Unlock()
		return slices.Contains(r.asked, "GET /_matrix/federation/v1/event/"+unsent.EventID())
	}
	release := rooms_lock(room)
	done := make(chan error, 1)
	go func() {
		done <- rooms_gap(t.Context(), "example.com", r.name, r.version, room, unsent.EventID())
	}()
	wait(t, "the gap's event fetched", fetched)
	// Held, the gap cannot end, as it ends once it has stored its event:
	// it is given time enough to, whatever the load.
	var err error
	ended := false
	select {
	case err = <-done:
		ended = true
	case <-time.After(2 * time.Second):
	}
	if ended || stored() {
		t.Error("THE POINT: the gap's event was stored while its room was held")
	}
	release()
	if !ended {
		err = <-done
	}
	if err != nil {
		t.Fatal(err)
	}
	if !rooms_point(unsent.EventID()) || rooms_known(unsent.EventID()) {
		t.Error("CONTROL: the gap's event was not stored as a point once the room was let go")
	}

	// One the room makes a point of while the gap waits keeps the state it
	// has, and the gap keeps none for it.
	later := r.event(room, r.user("bob"), "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "later"})
	snapshots := func() int {
		return networks_database().integer("select count(*) from snapshots where room=?", room)
	}
	release = rooms_lock(room)
	go func() {
		done <- rooms_gap(t.Context(), "example.com", r.name, r.version, room, later.EventID())
	}()
	wait(t, "the second gap's event fetched", func() bool {
		r.lock.Lock()
		defer r.lock.Unlock()
		return slices.Contains(r.asked, "GET /_matrix/federation/v1/event/"+later.EventID())
	})
	point := rooms_current_id(room)
	rooms_keep(later, point, false, true, nil)
	before := snapshots()
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if kept := snapshots(); kept != before {
		t.Errorf("THE POINT: the gap kept %d states for an event the room had made a point of meanwhile", kept-before)
	}
	if row, _ := networks_database().row("select before from events where id=?", later.EventID()); row_int(row, "before") != point {
		t.Errorf("CONTROL: the event made a point meanwhile has state %d, want %d", row_int(row, "before"), point)
	}
}

// TestMatrixGapKeepsHeldVerdict: a prev event held already as an outlier
// keeps the verdict its auth events gave it when a gap fills it in, whatever
// the state its origin answers there: the room's power levels, held as an
// outlier since the join, filled in with a state of the create event alone,
// which would not allow them, are not rejected, so the events citing them
// are still taken.
func TestMatrixGapKeepsHeldVerdict(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Held", "invite")
	matrix_join(t, r, alice, room)
	r.lock.Lock()
	power := r.state[room][rooms_key(spec.MRoomPowerLevels, "")]
	create := r.state[room][rooms_key(spec.MRoomCreate, "")]
	// The origin answers the state at the power levels with the create
	// event alone.
	r.before[power] = map[string]string{rooms_key(spec.MRoomCreate, ""): create}
	r.lock.Unlock()
	if rooms_event(power) == nil || rooms_rejected(power) || rooms_point(power) {
		t.Fatal("CONTROL: the power levels are not held as an outlier their auth events allow")
	}

	if err := rooms_gap(t.Context(), "example.com", r.name, r.version, room, power); err != nil {
		t.Fatal(err)
	}
	if !rooms_point(power) {
		t.Fatal("CONTROL: the gap did not give the power levels a state")
	}
	if rooms_rejected(power) {
		t.Error("THE POINT: the room's power levels, held since the join, were rejected on the state their origin answered at them")
	}
	bob := r.user("bob")
	later := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after"})
	auth, err := rooms_auth(t.Context(), "example.com", r.name, r.version, later)
	if err != nil {
		t.Fatal(err)
	}
	if err := rooms_authorised(later, auth); err != nil {
		t.Errorf("THE POINT: an event citing the power levels is refused: %v", err)
	}
}

// TestMatrixAcceptKeepsHeldVerdict: an event held already as an outlier,
// fetched to be taken before another, is soft-failed where the state before
// it does not allow it, not rejected: the room's power levels, held as an
// outlier since the join and set after a message that is no point here, are
// answered to get_missing_events for an event following them, with the state
// at that message answered as the create event alone, and stay good, outside
// the timeline, so the events citing them are still taken.
func TestMatrixAcceptKeepsHeldVerdict(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Accepted", "invite")
	bob := r.user("bob")
	empty := ""
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	unseen := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "before the levels"})
	power := r.event(room, bob, spec.MRoomPowerLevels, &empty, map[string]any{"users": map[string]any{bob: 100}, "invite": 0, "redact": 50, "ban": 50, "kick": 50, "state_default": 50, "events_default": 0, "users_default": 0, "events": map[string]any{"m.room.topic": 50}})
	matrix_join(t, r, alice, room)
	if !rooms_outlier(power.EventID()) || rooms_point(unseen.EventID()) {
		t.Fatal("CONTROL: the power levels are not held as an outlier their auth events allow, following a message that is no point here")
	}

	// The origin sends an event following the power levels, answers
	// get_missing_events with them alone, and the state at the message
	// they follow with the create event alone.
	r.lock.Lock()
	create := r.state[room][rooms_key(spec.MRoomCreate, "")]
	r.before[unseen.EventID()] = map[string]string{rooms_key(spec.MRoomCreate, ""): create}
	hostile := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the levels"}, []string{power.EventID()}, r.state[room])
	r.events[hostile.EventID()] = hostile
	r.most = 1
	r.lock.Unlock()
	r.push(t, "hostile", hostile)
	r.lock.Lock()
	r.most = 0
	r.lock.Unlock()
	row, _ := networks_database().row("select before from events where id=?", unseen.EventID())
	if row_int(row, "before") <= 0 || len(rooms_snapshot(row_int(row, "before"))) != 1 {
		t.Fatal("CONTROL: the message the power levels follow was not made a point of the create event alone")
	}
	if !rooms_point(power.EventID()) {
		t.Fatal("CONTROL: the power levels were not taken from the state before them")
	}
	if rooms_rejected(power.EventID()) {
		t.Error("THE POINT: the room's power levels, held since the join, were rejected on a state their origin answered before them")
	}
	if rooms_known(power.EventID()) {
		t.Error("THE POINT: the power levels, not allowed by the state before them, were taken into the timeline")
	}

	later := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "citing the levels"})
	r.push(t, "later", later)
	if taken, rejected := rooms_standing(later.EventID()); !taken || rejected || !shown("citing the levels") {
		t.Errorf("THE POINT: an event citing the power levels was not taken: taken %v rejected %v", taken, rejected)
	}
}

// TestMatrixSoftFailedHeldIsAPoint: an event held already as an outlier that
// the room's current state does not allow is soft-failed as a point to follow
// from, as one not held is: carol's join, held since the join as an auth
// event of her ban, is answered to get_missing_events for a message of bob's
// following it, and the message is taken.
func TestMatrixSoftFailedHeldIsAPoint(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Banned", "public")
	bob, carol := r.user("bob"), r.user("carol")
	join := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	r.lock.Lock()
	joined := maps.Clone(r.state[room])
	r.lock.Unlock()
	r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "ban"})
	matrix_join(t, r, alice, room)
	if !rooms_outlier(join.EventID()) || rooms_point(join.EventID()) {
		t.Fatal("CONTROL: carol's join is not held as an outlier that is no point")
	}

	r.lock.Lock()
	branch := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "beside the ban"}, []string{join.EventID()}, joined)
	r.events[branch.EventID()] = branch
	r.most = 1
	r.lock.Unlock()
	results := r.push(t, "branch", branch)
	r.lock.Lock()
	r.most = 0
	r.lock.Unlock()
	if rooms_rejected(join.EventID()) || rooms_known(join.EventID()) {
		t.Fatal("CONTROL: carol's join was not soft-failed by the current state")
	}
	if !rooms_point(join.EventID()) {
		t.Error("THE POINT: carol's join, soft-failed, is no point to follow from")
	}
	if taken, rejected := rooms_standing(branch.EventID()); !taken || rejected {
		t.Errorf("THE POINT: bob's message following carol's soft-failed join = %v: taken %v rejected %v", results, taken, rejected)
	}
}

// TestMatrixGapJudgedByAuthEvents: a prev event not held, fetched at a gap,
// is judged by its auth events alone, whatever the state its origin answers
// at it: carol's join, which the server here missed, filled in with a state
// of the create event alone, which would not allow it, is not rejected, so
// her messages citing it are still allowed.
func TestMatrixGapJudgedByAuthEvents(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Fresh", "public")
	matrix_join(t, r, alice, room)
	carol := r.user("carol")
	join := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	r.lock.Lock()
	create := r.state[room][rooms_key(spec.MRoomCreate, "")]
	r.before[join.EventID()] = map[string]string{rooms_key(spec.MRoomCreate, ""): create}
	r.lock.Unlock()
	if rooms_event(join.EventID()) != nil {
		t.Fatal("CONTROL: carol's join was held before the gap")
	}
	before := rooms_state{rooms_key(spec.MRoomCreate, ""): create}
	if rooms_allowed(join, before) == nil {
		t.Fatal("CONTROL: the state answered at carol's join allows it")
	}

	if err := rooms_gap(t.Context(), "example.com", r.name, r.version, room, join.EventID()); err != nil {
		t.Fatal(err)
	}
	if !rooms_point(join.EventID()) || rooms_known(join.EventID()) {
		t.Fatal("CONTROL: the gap did not keep carol's join outside the timeline with a state")
	}
	if rooms_rejected(join.EventID()) {
		t.Error("THE POINT: carol's join, fetched at a gap, was rejected on the state its origin answered at it")
	}
	message := r.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after joining"})
	auth, err := rooms_auth(t.Context(), "example.com", r.name, r.version, message)
	if err != nil {
		t.Fatal(err)
	}
	if err := rooms_authorised(message, auth); err != nil {
		t.Errorf("THE POINT: a message citing carol's join is refused: %v", err)
	}
}

// TestMatrixOutliersLackingAuthNotJudged: an event fetched to check others
// by whose auth events the answer left out, and this server does not hold,
// is not stored, rejected or otherwise: carol's rename, answered without her
// join, which this server missed, is left out, and once both are answered
// it is held good and her messages citing it are allowed. One stored
// rejected that way before is judged again once its auth events are held,
// and one its auth events do not allow stays rejected.
func TestMatrixOutliersLackingAuthNotJudged(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Outliers", "public")
	matrix_join(t, r, alice, room)
	carol, dave := r.user("carol"), r.user("dave")
	join := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	rename := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join", "displayname": "Carol"})
	if rooms_event(join.EventID()) != nil || !slices.Contains(rename.AuthEventIDs(), join.EventID()) {
		t.Fatal("CONTROL: carol's join is held, or her rename does not cite it")
	}

	rooms_outliers(t.Context(), r.version, []gomatrixserverlib.PDU{rename})
	if rooms_event(rename.EventID()) != nil {
		t.Errorf("THE POINT: carol's rename, answered without her join, was stored (rejected %v)", rooms_rejected(rename.EventID()))
	}
	rooms_outliers(t.Context(), r.version, []gomatrixserverlib.PDU{join, rename})
	if rooms_event(rename.EventID()) == nil || rooms_rejected(rename.EventID()) {
		t.Fatal("CONTROL: carol's rename, answered with her join, is not held good")
	}
	message := r.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "renamed"})
	auth, err := rooms_auth_held(r.version, message)
	if err != nil {
		t.Fatal(err)
	}
	if err := rooms_authorised(message, auth); err != nil {
		t.Errorf("THE POINT: a message citing carol's rename is refused: %v", err)
	}

	// Dave's rename, stored rejected for want of his join before this was
	// so, is judged again once his join comes with it.
	arrived := r.event(room, dave, spec.MRoomMember, &dave, map[string]any{"membership": "join"})
	renamed := r.event(room, dave, spec.MRoomMember, &dave, map[string]any{"membership": "join", "displayname": "Dave"})
	rooms_keep(renamed, 0, true, true, nil)
	rooms_outliers(t.Context(), r.version, []gomatrixserverlib.PDU{renamed})
	if !rooms_rejected(renamed.EventID()) {
		t.Fatal("CONTROL: dave's rename, still lacking his join, lost its verdict")
	}
	rooms_outliers(t.Context(), r.version, []gomatrixserverlib.PDU{arrived, renamed})
	if rooms_rejected(renamed.EventID()) {
		t.Error("THE POINT: dave's rename, stored rejected for want of his join, stays rejected once his join is held")
	}
	// Dave may not name the room, and his naming it stays rejected.
	empty := ""
	r.lock.Lock()
	naming := r.build(room, dave, "m.room.name", &empty, map[string]any{"name": "Dave's"}, r.edge[room], r.state[room])
	r.events[naming.EventID()] = naming
	r.lock.Unlock()
	rooms_keep(naming, 0, true, true, nil)
	rooms_outliers(t.Context(), r.version, []gomatrixserverlib.PDU{naming})
	if !rooms_rejected(naming.EventID()) {
		t.Error("THE POINT: dave's naming of the room, which his power does not allow, was taken when judged again")
	}
}

// TestMatrixGatheredNotTaken: an event fetched to be taken before others
// that then fails to be taken leaves those after it that relied on it to
// fetch what it would have given, as though it had not been fetched: one
// naming it among its auth events has its auth chain asked for, and is
// taken. The event sent, which follows it, is refused rather than made to
// follow state its server would choose, as one whose prev events its server
// did not give is.
func TestMatrixGatheredNotTaken(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Gathered", "invite")
	bob := r.user("bob")
	matrix_join(t, r, alice, room)
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	text := func(body string) map[string]any {
		return map[string]any{"msgtype": "m.text", "body": body}
	}

	// Bob sends a message and renames himself after it; on a branch beside
	// them he sends two messages, the second built on the rename, which it
	// names among its auth events. The event sent follows the rename and the
	// second message, the newest two, which alone are given of those missed:
	// each is fetched to be taken before it, the rename first, and the state
	// at each message they follow is asked for.
	r.lock.Lock()
	edge, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	unseen := r.build(room, bob, "m.room.message", nil, text("unseen"), edge, state)
	r.take(unseen)
	rename := r.build(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join", "displayname": "Robert"}, []string{unseen.EventID()}, r.state[room])
	r.take(rename)
	renamed := maps.Clone(r.state[room])
	beside := r.build(room, bob, "m.room.message", nil, text("beside"), edge, state)
	r.events[beside.EventID()], r.before[beside.EventID()] = beside, state
	for time.Now().UnixMilli() <= int64(rename.OriginServerTS()) {
		time.Sleep(time.Millisecond)
	}
	branch := r.build(room, bob, "m.room.message", nil, text("on the branch"), []string{beside.EventID()}, renamed)
	r.events[branch.EventID()], r.before[branch.EventID()] = branch, state
	sent := r.build(room, bob, "m.room.message", nil, text("after both"), []string{rename.EventID(), branch.EventID()}, renamed)
	r.take(sent)
	r.most = 2
	since := len(r.asked)
	r.lock.Unlock()
	// The message the rename follows is lost as it is kept, so the rename
	// fails to be taken: the state at its prev event is not held.
	networks_database().exec("create trigger unseen_lost before insert on events when new.id='" + unseen.EventID() + "' begin select raise(ignore); end")
	results := r.push(t, "gathered", sent)
	r.lock.Lock()
	r.most = 0
	asked := slices.Clone(r.asked[since:])
	r.lock.Unlock()
	if rooms_event(unseen.EventID()) != nil || rooms_known(rename.EventID()) {
		t.Fatalf("CONTROL: the rename was taken: asked %v", asked)
	}
	// The event sent follows the rename, which was not taken: it is refused
	// rather than made to follow state its server would choose.
	if result, _ := results[sent.EventID()].(map[string]any); result == nil || result["error"] == nil || shown("after both") {
		t.Errorf("THE POINT: the event sent, following a rename fetched with it that was not taken = %v, asked %v", results, asked)
	}
	if taken, rejected := rooms_standing(branch.EventID()); !taken || rejected || !shown("on the branch") || !slices.ContainsFunc(asked, func(request string) bool {
		return strings.HasPrefix(request, "GET /_matrix/federation/v1/event_auth/") && strings.HasSuffix(request, "/"+branch.EventID())
	}) {
		t.Errorf("THE POINT: a message naming that rename among its auth events was not taken by its auth chain: taken %v rejected %v, asked %v", taken, rejected, asked)
	}
}

// TestMatrixGatheredToldFirst: where an event fetched to be taken before
// others is gathered for again, what the room took before it is told to the
// apps before the fetches for it, not after them.
func TestMatrixGatheredToldFirst(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Told", "invite")
	bob := r.user("bob")
	matrix_join(t, r, alice, room)
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	text := func(body string) map[string]any {
		return map[string]any{"msgtype": "m.text", "body": body}
	}

	// As in TestMatrixGatheredNotTaken, the rename fails to be taken and the
	// message on the branch that names it among its auth events is gathered
	// for again. The branch is a message longer, so the newest three given
	// are the rename, the message on the branch and the one before it, which
	// is taken first.
	r.lock.Lock()
	edge, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	unseen := r.build(room, bob, "m.room.message", nil, text("unseen"), edge, state)
	r.take(unseen)
	rename := r.build(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join", "displayname": "Robert"}, []string{unseen.EventID()}, r.state[room])
	r.take(rename)
	renamed := maps.Clone(r.state[room])
	first := r.build(room, bob, "m.room.message", nil, text("first"), edge, state)
	r.events[first.EventID()], r.before[first.EventID()] = first, state
	beside := r.build(room, bob, "m.room.message", nil, text("beside"), []string{first.EventID()}, state)
	r.events[beside.EventID()], r.before[beside.EventID()] = beside, state
	for time.Now().UnixMilli() <= int64(rename.OriginServerTS()) {
		time.Sleep(time.Millisecond)
	}
	branch := r.build(room, bob, "m.room.message", nil, text("on the branch"), []string{beside.EventID()}, renamed)
	r.events[branch.EventID()], r.before[branch.EventID()] = branch, state
	sent := r.build(room, bob, "m.room.message", nil, text("after both"), []string{rename.EventID(), branch.EventID()}, renamed)
	r.take(sent)
	r.most = 3
	told, asked := false, false
	r.heard = func(request string) {
		if strings.HasPrefix(request, "GET /_matrix/federation/v1/event_auth/") && strings.HasSuffix(request, "/"+branch.EventID()) {
			told, asked = shown("beside"), true
		}
	}
	r.lock.Unlock()
	networks_database().exec("create trigger unseen_lost before insert on events when new.id='" + unseen.EventID() + "' begin select raise(ignore); end")
	r.push(t, "told", sent)
	r.lock.Lock()
	r.heard, r.most = nil, 0
	r.lock.Unlock()
	if !asked || !shown("beside") || !shown("on the branch") {
		t.Fatalf("CONTROL: the branch was not gathered for again and taken: asked %v, beside shown %v, branch shown %v", asked, shown("beside"), shown("on the branch"))
	}
	if !told {
		t.Error("THE POINT: the message taken before the one gathered for again was told only after the fetches for it")
	}
}

// TestMatrixAuthEvents: an event is checked against its own auth events as
// the auth rules consider them, wherever it arrives - in a transaction, in
// the auth chain fetched to check one, in the history fetched on joining and
// at a gap - and is rejected where one of them was itself rejected, where two
// name the same member, or where one is not among those its auth needs.
func TestMatrixAuthEvents(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Auth", "invite")
	bob, dave := r.user("bob"), r.user("dave")
	empty := ""
	invite := r.event(room, bob, spec.MRoomMember, &dave, map[string]any{"membership": "invite"})
	join := r.event(room, dave, spec.MRoomMember, &dave, map[string]any{"membership": "join"})
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}

	// Dave, with no power, sets the power levels: the room rejects it, and
	// the remote serves it as an auth event of the events after.
	r.lock.Lock()
	create, levels, rules := r.state[room][rooms_key(spec.MRoomCreate, "")], r.state[room][rooms_key(spec.MRoomPowerLevels, "")], r.state[room][rooms_key(spec.MRoomJoinRules, "")]
	seized := r.build(room, dave, spec.MRoomPowerLevels, &empty, map[string]any{"users": map[string]any{dave: 100}}, r.edge[room], r.state[room])
	r.events[seized.EventID()] = seized
	history := r.forge(room, dave, "history on seized power", r.edge[room], []string{create, seized.EventID(), join.EventID()})
	r.take(history)
	r.lock.Unlock()
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "history after it"})

	// History on joining: the message authorised by the rejected power
	// levels is not shown, the one after it is.
	matrix_join(t, r, alice, room)
	if !shown("history after it") {
		t.Fatal("CONTROL: the history was not fetched")
	}
	if !rooms_rejected(seized.EventID()) {
		t.Fatal("CONTROL: the power levels dave had no power to set were not rejected")
	}
	if shown("history on seized power") || !rooms_rejected(history.EventID()) {
		t.Error("THE POINT: history authorised by rejected power levels was shown")
	}

	refused := func(name string, event gomatrixserverlib.PDU, body string, why string) {
		t.Helper()
		results := r.push(t, name, event)
		if result, _ := results[event.EventID()].(map[string]any); result == nil || result["error"] != nil || shown(body) || !rooms_rejected(event.EventID()) {
			t.Errorf("THE POINT: %s: %v", why, results)
		}
	}
	r.lock.Lock()
	edge, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	// In a transaction: a message naming the rejected power levels.
	direct := r.forge(room, dave, "on seized power", edge, []string{create, seized.EventID(), join.EventID()})
	// Fetched to check another: dave's membership on the rejected power
	// levels, which a message names in place of his join.
	seizing := maps.Clone(state)
	seizing[rooms_key(spec.MRoomPowerLevels, "")] = seized.EventID()
	rejoin := r.build(room, dave, spec.MRoomMember, &dave, map[string]any{"membership": "join", "displayname": "Dave"}, edge, seizing)
	r.events[rejoin.EventID()] = rejoin
	outlier := r.forge(room, dave, "on a rejected membership", edge, []string{create, levels, rejoin.EventID()})
	// Two memberships of dave's, the join last.
	twice := r.forge(room, dave, "two memberships", edge, []string{create, levels, invite.EventID(), join.EventID()})
	// The join rules, which a message's auth does not need.
	extra := r.forge(room, bob, "join rules named", edge, []string{create, levels, rules, state[rooms_key(spec.MRoomMember, bob)]})
	for _, event := range []gomatrixserverlib.PDU{direct, outlier, twice, extra} {
		r.events[event.EventID()] = event
	}
	r.lock.Unlock()
	refused("direct", direct, "on seized power", "a message naming rejected power levels was taken")
	refused("outlier", outlier, "on a rejected membership", "a message naming a membership authorised by rejected power levels was taken")
	if !rooms_rejected(rejoin.EventID()) {
		t.Error("THE POINT: a membership fetched to check another, authorised by rejected power levels, was kept as good")
	}
	refused("twice", twice, "two memberships", "a message naming two of dave's memberships was taken")
	refused("extra", extra, "join rules named", "a message naming the join rules was taken")
	if !shown("history after it") || rooms_rejected(join.EventID()) {
		t.Error("CONTROL: the room's own events stand")
	}

	// The room moves past a rejected event, which leaves the state as it
	// found it: an event following it is taken.
	r.lock.Lock()
	follower := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the rejected"}, []string{direct.EventID()}, state)
	r.lock.Unlock()
	r.push(t, "follower", follower)
	if !shown("after the rejected") || !rooms_point(direct.EventID()) {
		t.Error("THE POINT: an event following a rejected one was not taken")
	}

	// At a gap: the event the state at it is asked for names the rejected
	// power levels, and is kept rejected though that state allows it.
	r.lock.Lock()
	hole := r.forge(room, dave, "in the hole", r.edge[room], []string{create, seized.EventID(), join.EventID()})
	r.take(hole)
	r.lock.Unlock()
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "past the hole"})
	beyond := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "beyond the hole"})
	r.most = 1
	r.push(t, "hole", beyond)
	r.most = 0
	if !shown("beyond the hole") || !rooms_point(hole.EventID()) {
		t.Fatal("CONTROL: the event after the hole was not taken from the state at it")
	}
	if !rooms_rejected(hole.EventID()) {
		t.Error("THE POINT: the event at a gap, authorised by rejected power levels, was kept as good")
	}

	// A gap whose state, as the remote has it, names the rejected power
	// levels: the state kept for it leaves them out.
	r.lock.Lock()
	r.state[room][rooms_key(spec.MRoomPowerLevels, "")] = seized.EventID()
	r.lock.Unlock()
	unseen := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "on seized state"})
	r.lock.Lock()
	r.state[room][rooms_key(spec.MRoomPowerLevels, "")] = levels
	r.lock.Unlock()
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "past the seized state"})
	r.most = 1
	r.push(t, "seized-state", r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "beyond the seized state"}))
	r.most = 0
	row, _ := networks_database().row("select before from events where id=?", unseen.EventID())
	if row == nil || row_int(row, "before") <= 0 {
		t.Fatal("CONTROL: the gap was not kept with the state at it")
	}
	if rooms_snapshot(row_int(row, "before"))[rooms_key(spec.MRoomPowerLevels, "")] == seized.EventID() {
		t.Error("THE POINT: the state kept at a gap names power levels this server rejected")
	}

}

// TestMatrixHistory: the history fetched on joining a room is checked by the
// state before each event as well as by its own auth events, so a message a
// banned member's server sends after the ban, naming the join from before it,
// is not shown; the state is worked out from the history itself, the server
// asked only for the state before it where the history does not reach the
// room's beginning; and what the member said before the ban stays.
func TestMatrixHistory(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	bob, carol := r.user("bob"), r.user("carol")
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	lookups := func() int {
		r.lock.Lock()
		defer r.lock.Unlock()
		n := 0
		for _, asked := range r.asked {
			if strings.HasPrefix(asked, "GET /_matrix/federation/v1/state/") || strings.HasPrefix(asked, "GET /_matrix/federation/v1/state_ids/") {
				n++
			}
		}
		return n
	}
	// banned has carol join a room, say something, be banned, and then her
	// server send a message after the ban naming her old join.
	banned := func(room string, before string, filler int, after string) (gomatrixserverlib.PDU, gomatrixserverlib.PDU) {
		r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "invite"})
		join := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
		r.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": before})
		r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "ban"})
		for i := range filler {
			r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprintf("filler %d", i)})
		}
		r.lock.Lock()
		state := r.state[room]
		forged := r.forge(room, carol, after, r.edge[room], []string{state[rooms_key(spec.MRoomCreate, "")], state[rooms_key(spec.MRoomPowerLevels, "")], join.EventID()})
		r.take(forged)
		r.lock.Unlock()
		return join, forged
	}

	// The whole history fetched, back to the room's beginning.
	room := r.room("History", "invite")
	join, forged := banned(room, "before my ban", 0, "after my ban")
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the ban"})
	// Carol's server joins her again, which the ban refuses, and sends a
	// message after it naming her old join: the state after a rejected
	// event is the state before it, the ban.
	r.lock.Lock()
	rejoin := r.build(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"}, r.edge[room], r.state[room])
	r.events[rejoin.EventID()], r.before[rejoin.EventID()], r.edge[room] = rejoin, maps.Clone(r.state[room]), []string{rejoin.EventID()}
	state := r.state[room]
	rejoined := r.forge(room, carol, "after my rejoin", r.edge[room], []string{state[rooms_key(spec.MRoomCreate, "")], state[rooms_key(spec.MRoomPowerLevels, "")], join.EventID()})
	r.take(rejoined)
	r.lock.Unlock()
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after the rejoin"})
	asked := lookups()
	matrix_join(t, r, alice, room)
	if !shown("before my ban") || !shown("after the ban") || !shown("after the rejoin") {
		t.Fatal("CONTROL: the history was not shown")
	}
	if shown("after my ban") || !rooms_rejected(forged.EventID()) {
		t.Error("THE POINT: a banned member's message from after the ban was shown in the history")
	}
	if !rooms_rejected(rejoin.EventID()) {
		t.Fatal("CONTROL: the join the ban refuses was not rejected")
	}
	if shown("after my rejoin") || !rooms_rejected(rejoined.EventID()) {
		t.Error("THE POINT: a message after a rejected join was judged by that join")
	}
	if lookups() != asked {
		t.Error("THE POINT: the server was asked for state a history reaching the room's beginning holds")
	}

	// A longer history than is fetched, the ban before what is.
	long := r.room("Long history", "invite")
	_, forged = banned(long, "before my ban, long ago", rooms_history+5, "long after my ban")
	r.event(long, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "the latest"})
	asked = lookups()
	matrix_join(t, r, alice, long)
	if !shown("the latest") || lookups() == asked {
		t.Fatal("CONTROL: the history was not taken from the state before it")
	}
	if shown("long after my ban") || !rooms_rejected(forged.EventID()) {
		t.Error("THE POINT: a banned member's message was shown in a history beginning after the ban")
	}
}

// TestMatrixHistoryRedactions: a redaction in the history fetched on joining
// a room is applied as one of the timeline is, where its sender may redact
// the event it names in the state before it, and told and given to clients
// only then: the message it redacts is told to no one, and one naming an
// event not held is told to no app and given to no client.
func TestMatrixHistoryRedactions(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	bob, carol := r.user("bob"), r.user("carol")
	room := r.room("History redactions", "invite")
	r.event(room, bob, spec.MRoomMember, &carol, map[string]any{"membership": "invite"})
	r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	// A message older than the history fetched on joining, which bob, who
	// may redact anyone's, redacts within it.
	hidden := r.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hidden"})
	for i := range rooms_history {
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprintf("between %d", i)})
	}
	moderated := r.redaction(room, bob, hidden.EventID())
	gone := r.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "soon gone"})
	applied := r.redaction(room, bob, gone.EventID())
	nowhere := "$nowhere:" + string(r.name)
	waiting := r.redaction(room, carol, nowhere)
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "after"})
	matrix_join(t, r, alice, room)
	log.find(t, "message", func(e map[string]any) bool { return e["body"] == "after" })
	told := func(kind string, id string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == kind && e["id"] == id })) > 0
	}
	if !rooms_known(applied.EventID()) && !rooms_outlier(applied.EventID()) {
		t.Fatal("CONTROL: the history's redactions were not kept")
	}
	if stored := rooms_event(gone.EventID()); stored == nil || !stored.Redacted() || told("message", gone.EventID()) {
		t.Errorf("THE POINT: the message a redaction of the history redacts is held redacted %v, told %v", stored != nil && stored.Redacted(), told("message", gone.EventID()))
	}
	if !told("delete", gone.EventID()) || clients_visible(room, "@alice:example.com", applied.EventID()) == nil {
		t.Error("THE POINT: a redaction of the history applied is not told, or not given to clients")
	}
	if told("delete", nowhere) || clients_visible(room, "@alice:example.com", waiting.EventID()) != nil {
		t.Error("THE POINT: a redaction of the history naming an event not held is told, or given to clients")
	}
	// The message the redaction names comes later, as an older page of the
	// history brings it: the redaction is applied to it then, judged by the
	// state the history had at the redaction, in which bob may redact it.
	if rooms_event(hidden.EventID()) != nil || !rooms_outlier(moderated.EventID()) {
		t.Fatalf("CONTROL: the message held %v before its page, its redaction kept from the history %v", rooms_event(hidden.EventID()) != nil, rooms_outlier(moderated.EventID()))
	}
	rooms_keep(hidden, 0, false, true, nil)
	if stored := rooms_event(hidden.EventID()); stored == nil || !stored.Redacted() || clients_visible(room, "@alice:example.com", moderated.EventID()) == nil {
		t.Errorf("THE POINT: a message a redaction of the history names, come later, is held redacted %v, the redaction given to clients %v", stored != nil && stored.Redacted(), clients_visible(room, "@alice:example.com", moderated.EventID()) != nil)
	}
}

// TestMatrixHistoryVisibility: the history fetched on joining a room is told
// the joining user's apps only where its visibility at each message lets
// them read it, as their clients are shown it: a message shared with members
// is, one for those joined at it is not, and one world readable is.
func TestMatrixHistoryVisibility(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	bob := r.user("bob")
	empty := ""
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	room := r.room("Visibility", "invite")
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "shared with members"})
	r.event(room, bob, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "joined"})
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "for those joined"})
	r.event(room, bob, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "world_readable"})
	r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "for anyone"})
	matrix_join(t, r, alice, room)
	if !shown("shared with members") || !shown("for anyone") {
		t.Fatal("CONTROL: the history was not shown")
	}
	if shown("for those joined") {
		t.Error("THE POINT: a message for those joined at it was told a user joining after it")
	}
}

// TestMatrixACL: a room's server access list is applied to the server it
// denies: its events are refused, its typing and read receipts dropped, and
// the endpoints of the room's events answer it 403; under a list that does
// not name it, it takes part as before.
func TestMatrixACL(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Access", "invite")
	matrix_join(t, r, alice, room)
	bob := r.user("bob")
	empty := ""
	count := func(kind string) int {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == kind }))
	}
	shown := func(body string) bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
	}
	signals := func(name string, event gomatrixserverlib.PDU) {
		r.signal(t, name,
			matrix_edu("m.typing", map[string]any{"room_id": room, "user_id": bob, "typing": true}),
			matrix_edu("m.receipt", map[string]any{room: map[string]any{"m.read": map[string]any{bob: map[string]any{"event_ids": []string{event.EventID()}, "data": map[string]any{"ts": 1}}}}}))
	}

	// A list denying another server: this one's events and signals are taken.
	r.push(t, "allowing", r.event(room, bob, "m.room.server_acl", &empty, map[string]any{"allow": []string{"*"}, "deny": []string{"other.example"}}))
	allowed := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "under a list that allows"})
	r.push(t, "allowed", allowed)
	signals("allowed-signals", allowed)
	if !shown("under a list that allows") || count("typing") != 1 || count("receipt") != 1 {
		t.Fatalf("CONTROL: a server the list does not deny was refused: typing %d, receipts %d", count("typing"), count("receipt"))
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(allowed.EventID())+"&limit=5", nil); status != 200 {
		t.Fatalf("CONTROL: backfill for a server the list allows = %d", status)
	}

	// A list denying this server, sent while it was allowed.
	r.push(t, "denying", r.event(room, bob, "m.room.server_acl", &empty, map[string]any{"allow": []string{"*"}, "deny": []string{"127.0.0.1"}}))
	denied := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "from a denied server"})
	results := r.push(t, "denied", denied)
	if result, _ := results[denied.EventID()].(map[string]any); !strings.Contains(fmt.Sprint(result["error"]), "access list") || shown("from a denied server") {
		t.Errorf("THE POINT: an event from a server the room's list denies was taken: %v", results)
	}
	signals("denied-signals", denied)
	if count("typing") != 1 || count("receipt") != 1 {
		t.Errorf("THE POINT: typing or a receipt from a denied server was taken: typing %d, receipts %d", count("typing"), count("receipt"))
	}
	for _, request := range []struct{ method, path string }{
		{"GET", "/_matrix/federation/v1/backfill/" + url.PathEscape(room) + "?v=" + url.QueryEscape(allowed.EventID()) + "&limit=5"},
		{"GET", "/_matrix/federation/v1/state_ids/" + url.PathEscape(room) + "?event_id=" + url.QueryEscape(allowed.EventID())},
		{"GET", "/_matrix/federation/v1/make_leave/" + url.PathEscape(room) + "/" + url.PathEscape(bob)},
	} {
		if status, body := r.call(t, request.method, request.path, nil); status != 403 || body["errcode"] != "M_FORBIDDEN" {
			t.Errorf("THE POINT: %s %s for a denied server = %d %v", request.method, request.path, status, body)
		}
	}
}

// TestSyncTyping: a room given whole lists typing only where someone types
// in it, so a room no one has typed in shows no ephemeral events on a first
// sync; a room whose typing changed since the last sync lists it, the empty
// list too when the last one stopped.
func TestSyncTyping(t *testing.T) {
	create_matrix_test_env(t)
	room, alice, bob := "!typing:example.com", "@alice:example.com", "@bob:remote.example"
	typing := func(events []map[string]any) []string {
		for _, event := range events {
			if event["type"] == "m.typing" {
				users, _ := event["content"].(map[string]any)["user_ids"].([]string)
				return append([]string{}, users...)
			}
		}
		return nil
	}
	if users := typing(sync_ephemeral(room, alice, sync_position{}, true)); users != nil {
		t.Errorf("THE POINT: a room no one types in, given whole, listed typing: %v", users)
	}
	typing_set(room, bob, true, time.Minute)
	if users := typing(sync_ephemeral(room, alice, sync_position{}, true)); len(users) != 1 || users[0] != bob {
		t.Errorf("CONTROL: a room given whole while bob types = %v", users)
	}
	typing_lock.Lock()
	before := typing_count
	typing_lock.Unlock()
	typing_set(room, bob, false, 0)
	if users := typing(sync_ephemeral(room, alice, sync_position{typing: before}, false)); users == nil || len(users) != 0 {
		t.Errorf("CONTROL: typing stopped since the last sync = %v, want the empty list", users)
	}
}

// TestMatrixACLList: an access list matches a server by its name without its
// port and without regard to case, * and ? its wildcards; a denied pattern
// beats an allowed one; IP addresses are refused only where allow_ip_literals
// is false; and a list with no allow, or an allow that is not a list, lets
// no one.
func TestMatrixACLList(t *testing.T) {
	for _, c := range []struct {
		content map[string]any
		server  string
		want    bool
	}{
		{map[string]any{"allow": []any{"*"}}, "matrix.example", true},
		{map[string]any{"allow": []any{"*.example"}}, "matrix.example", true},
		{map[string]any{"allow": []any{"*.example"}}, "example", false},
		{map[string]any{"allow": []any{"matri?.example"}}, "matrix.example", true},
		{map[string]any{"allow": []any{"matri?.example"}}, "matrixx.example", false},
		{map[string]any{"allow": []any{"*"}, "deny": []any{"evil.example"}}, "evil.example:8448", false},
		{map[string]any{"allow": []any{"*"}, "deny": []any{"evil.example"}}, "EVIL.Example", false},
		{map[string]any{"allow": []any{"*"}, "deny": []any{"evil.example"}}, "good.example", true},
		{map[string]any{"allow": []any{"evil.example"}, "deny": []any{"evil.example"}}, "evil.example", false},
		{map[string]any{"allow": []any{"*"}}, "192.0.2.1:8448", true},
		{map[string]any{"allow": []any{"*"}, "allow_ip_literals": false}, "192.0.2.1:8448", false},
		{map[string]any{"allow": []any{"*"}, "allow_ip_literals": false}, "[2001:db8::1]:8448", false},
		{map[string]any{"allow": []any{"*"}, "allow_ip_literals": false}, "matrix.example", true},
		{map[string]any{}, "matrix.example", false},
		{map[string]any{"allow": "*"}, "matrix.example", false},
		{map[string]any{"allow": []any{7, "matrix.example"}}, "matrix.example", true},
		{map[string]any{"allow": []any{"*"}}, "", false},
	} {
		if got := rooms_acl_read(c.content).allows(spec.ServerName(c.server)); got != c.want {
			t.Errorf("THE POINT: %v allows %q = %v, want %v", c.content, c.server, got, c.want)
		}
	}
}

// TestMatrixJoinKeepsVersion: a join through a server that answers, for a
// room held here, a version other than the one held is refused, and the
// room's version stays: every event it holds is read by it.
func TestMatrixJoinKeepsVersion(t *testing.T) {
	create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV9)
	room := r.room("Held", "public")
	networks_database().exec("insert into rooms (id, version, state, created) values (?, '10', 0, ?)", room, now())
	if _, err := rooms_join(context.Background(), "@alice:example.com", room, r.name); err == nil {
		t.Error("THE POINT: a join answered in another version than the room's here was made")
	}
	if held := rooms_version(room); held == nil || held.Version() != gomatrixserverlib.RoomVersionV10 {
		t.Errorf("THE POINT: the room held in version 10 is now of %v", held)
	}
	other := r.room("Unheld", "public")
	if _, err := rooms_join(context.Background(), "@alice:example.com", other, r.name); err != nil {
		t.Errorf("CONTROL: a join of a room not held here = %v", err)
	}
}

// TestMatrixRoomVersions: in every room version, a room joined on another
// server is served back to a server in it and to no other, branches setting
// the room's name resolve as the version's algorithm has it, and an event
// whose signature does not verify is refused and never shown.
func TestMatrixRoomVersions(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	for _, version := range []gomatrixserverlib.RoomVersion{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"} {
		t.Run("v"+string(version), func(t *testing.T) {
			r := create_matrix_remote(t, version)
			stranger := create_matrix_remote(t, version)
			room := r.room("Versions "+string(version), "invite")
			bob := r.user("bob")
			empty := ""
			past := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "past " + string(version)})
			matrix_join(t, r, alice, room)
			shown := func(body string) bool {
				return len(log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["body"] == body })) > 0
			}

			// Backfill served: a server in the room reads its past, another
			// reads nothing.
			latest := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "latest " + string(version)})
			r.push(t, "latest"+string(version), latest)
			status, body := r.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(latest.EventID())+"&limit=50", nil)
			served := map[string]bool{}
			pdus, _ := body["pdus"].([]any)
			for _, item := range pdus {
				if event, err := r.version.NewEventFromUntrustedJSON(mustjson(item)); err == nil {
					served[event.EventID()] = true
				}
			}
			if status != 200 || !served[past.EventID()] || !served[latest.EventID()] {
				t.Errorf("backfill = %d, %d events, past %v, latest %v", status, len(pdus), served[past.EventID()], served[latest.EventID()])
			}
			if status, body := stranger.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(latest.EventID())+"&limit=50", nil); status != 403 || body["error"] != "Host not in room." {
				t.Errorf("backfill for a server not in the room = %d %v", status, body)
			}

			// A state conflict: two names set on parallel branches, the second
			// both deeper and later, which the first version's algorithm
			// prefers by depth and the later ones by time.
			r.lock.Lock()
			edge, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
			alpha := r.build(room, bob, "m.room.name", &empty, map[string]any{"name": "Alpha " + string(version)}, edge, state)
			r.events[alpha.EventID()], r.before[alpha.EventID()] = alpha, state
			r.lock.Unlock()
			time.Sleep(5 * time.Millisecond)
			r.lock.Lock()
			step := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "step " + string(version)}, edge, state)
			r.events[step.EventID()], r.before[step.EventID()] = step, state
			beta := r.build(room, bob, "m.room.name", &empty, map[string]any{"name": "Beta " + string(version)}, []string{step.EventID()}, state)
			r.events[beta.EventID()], r.before[beta.EventID()] = beta, state
			r.lock.Unlock()
			r.push(t, "beta"+string(version), beta)
			r.push(t, "alpha"+string(version), alpha)
			current, _ := rooms_current(room)
			if current[rooms_key("m.room.name", "")] != beta.EventID() {
				t.Errorf("resolved name = %s, want the deeper, later branch's %s", current[rooms_key("m.room.name", "")], beta.EventID())
			}
			for _, branch := range []string{alpha.EventID(), beta.EventID()} {
				if found, _ := networks_database().exists("select 1 from extremities where room=? and event=?", room, branch); !found {
					t.Errorf("branch %s is not at the room's edge", branch)
				}
			}

			// A conflict over a control event: carol, then bob, set the join
			// rule on parallel branches. Power orders them, the more powerful
			// first and the other applied over it. Before version 12 they are
			// equal and the earlier goes first, so bob's rule stands; from it
			// bob, the creator, outranks carol though her level is above any
			// other, so hers does, as Synapse resolves it.
			powers := r.room("Powers "+string(version), "public")
			matrix_join(t, r, alice, powers)
			carol := r.user("carol")
			joined := r.event(powers, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
			levels := map[string]any{carol: 9493420}
			if !r.version.PrivilegedCreators() {
				levels = map[string]any{bob: 100, carol: 100}
			}
			raised := r.event(powers, bob, spec.MRoomPowerLevels, &empty, map[string]any{"users": levels, "invite": 0, "redact": 50, "ban": 50, "kick": 50, "state_default": 50, "events_default": 0, "users_default": 0})
			r.push(t, "raised"+string(version), joined, raised)
			r.lock.Lock()
			edge, state = slices.Clone(r.edge[powers]), maps.Clone(r.state[powers])
			knocked := r.build(powers, carol, spec.MRoomJoinRules, &empty, map[string]any{"join_rule": "knock"}, edge, state)
			time.Sleep(5 * time.Millisecond)
			closed := r.build(powers, bob, spec.MRoomJoinRules, &empty, map[string]any{"join_rule": "invite"}, edge, state)
			for _, event := range []gomatrixserverlib.PDU{closed, knocked} {
				r.events[event.EventID()], r.before[event.EventID()] = event, state
			}
			r.lock.Unlock()
			taken := r.push(t, "rules"+string(version), closed, knocked)
			for _, event := range []gomatrixserverlib.PDU{closed, knocked} {
				if result, _ := taken[event.EventID()].(map[string]any); result == nil || result["error"] != nil || !rooms_known(event.EventID()) {
					t.Errorf("THE POINT: a join rule on a branch = %v, taken %v", taken[event.EventID()], rooms_known(event.EventID()))
				}
			}
			current, _ = rooms_current(powers)
			want := map[gomatrixserverlib.RoomVersion]string{"12": knocked.EventID()}[version]
			if version != "1" && version != "12" {
				want = closed.EventID()
			}
			if got := current[rooms_key(spec.MRoomJoinRules, "")]; want != "" && got != want {
				t.Errorf("THE POINT: resolved join rule = %s, want %s", got, want)
			}

			// An auth event the engine lacks, fetched with a chain that leaves
			// out the create event, as from version 12 no event's JSON names
			// it.
			r.lock.Lock()
			tips := []string{closed.EventID(), knocked.EventID()}
			changed := r.build(powers, bob, spec.MRoomPowerLevels, &empty, map[string]any{"users": levels, "invite": 0, "redact": 60, "ban": 50, "kick": 50, "state_default": 50, "events_default": 0, "users_default": 0}, tips, state)
			r.events[changed.EventID()], r.before[changed.EventID()] = changed, state
			after := maps.Clone(state)
			after[rooms_key(spec.MRoomPowerLevels, "")] = changed.EventID()
			told := r.build(powers, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "told " + string(version)}, tips, after)
			r.events[told.EventID()], r.before[told.EventID()] = told, after
			r.lock.Unlock()
			r.lock.Lock()
			r.bare = true
			r.lock.Unlock()
			taken = r.push(t, "told"+string(version), told)
			r.lock.Lock()
			r.bare = false
			r.lock.Unlock()
			if result, _ := taken[told.EventID()].(map[string]any); result == nil || result["error"] != nil || !rooms_known(told.EventID()) || rooms_event(changed.EventID()) == nil {
				t.Errorf("THE POINT: an event whose auth event was fetched = %v, auth event held %v", taken[told.EventID()], rooms_event(changed.EventID()) != nil)
			}
			r.lock.Lock()
			fetched := slices.ContainsFunc(r.asked, func(path string) bool {
				return strings.HasPrefix(path, "GET /_matrix/federation/v1/event_auth/") && strings.HasSuffix(path, told.EventID())
			})
			r.lock.Unlock()
			if !fetched {
				t.Errorf("the chain of %s was never asked for: %v", told.EventID(), r.asked)
			}

			// A bad signature: an event signed with a key that is not the
			// sending server's.
			_, other, _ := ed25519.GenerateKey(rand.Reader)
			r.lock.Lock()
			own := r.private
			r.private = other
			forged := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "forged " + string(version)}, []string{beta.EventID()}, r.state[room])
			r.private = own
			r.lock.Unlock()
			results := r.push(t, "forged"+string(version), forged)
			if result, _ := results[forged.EventID()].(map[string]any); result["error"] == nil || shown("forged "+string(version)) || rooms_known(forged.EventID()) {
				t.Errorf("an event with a bad signature: %v", results)
			}
		})
	}
}

// TestMatrixOutbound: what the user does reaches the other server, which a
// server that fails waits out with a backoff before it is sent again; edits
// and redactions follow; and leaving is a leave event.
func TestMatrixOutbound(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Outbound", "invite")
	matrix_join(t, r, alice, room)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("content"), sl.String("first"))
	sent := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	wait(t, "the first message", func() bool { return len(r.received_of("m.room.message", "@alice:example.com")) == 1 })

	edit := sl.NewDict(2)
	edit.SetKey(sl.String("conversation"), sl.String(room))
	edit.SetKey(sl.String("content"), sl.String("first, edited"))
	decoded(t)(api_account_object_update(thread, fn, sl.Tuple{sl.String("m1"), sl.String(sent["id"].(string)), edit}, nil))
	wait(t, "the edit", func() bool { return len(r.received_of("m.room.message", "@alice:example.com")) == 2 })
	if replaced := r.received_of("m.room.message", "@alice:example.com")[1]; !strings.Contains(string(replaced.Content()), "m.replace") || !strings.Contains(string(replaced.Content()), sent["id"].(string)) {
		t.Errorf("edit = %s", replaced.JSON())
	}
	if answer, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("m1"), sl.String(sent["id"].(string))}, []sl.Tuple{{sl.String("conversation"), sl.String(room)}}); err != nil || answer != sl.True {
		t.Fatalf("delete = %v %v", answer, err)
	}
	wait(t, "the redaction", func() bool { return len(r.received_of(spec.MRoomRedaction, "@alice:example.com")) == 1 })
	if redaction := r.received_of(spec.MRoomRedaction, "@alice:example.com")[0]; redaction.Redacts() != sent["id"] {
		t.Errorf("version 10 redaction names %q beside its content: %s", redaction.Redacts(), redaction.JSON())
	}
	if !rooms_event(sent["id"].(string)).Redacted() {
		t.Error("the redacted message is kept whole")
	}

	// A failing server waits.
	r.lock.Lock()
	r.fail = true
	r.lock.Unlock()
	object.SetKey(sl.String("content"), sl.String("while down"))
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	db := networks_database()
	wait(t, "the backoff", func() bool {
		row, _ := db.row("select failures, retry from destinations where name=?", string(r.name))
		return row != nil && row_int(row, "failures") == 1 && row_int(row, "retry") > now()
	})
	if count, _ := db.row("select count(*) as n from outbox where destination=?", string(r.name)); row_int(count, "n") != 1 {
		t.Errorf("queued = %v, want the message kept", count)
	}
	r.lock.Lock()
	r.fail = false
	r.lock.Unlock()
	db.exec("update destinations set retry=0 where name=?", string(r.name))
	object.SetKey(sl.String("content"), sl.String("back up"))
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	wait(t, "the queue sent", func() bool {
		count, _ := db.row("select count(*) as n from outbox where destination=?", string(r.name))
		return row_int(count, "n") == 0 && len(r.received_of("m.room.message", "@alice:example.com")) == 4
	})
	if row, _ := db.row("select 1 from destinations where name=?", string(r.name)); row != nil {
		t.Error("the backoff outlived a success")
	}

	if _, err := api_account_room_leave(thread, fn, sl.Tuple{sl.String("m1"), sl.String(room)}, nil); err != nil {
		t.Fatal(err)
	}
	wait(t, "the leave", func() bool { return len(r.received_of(spec.MRoomMember, "@alice:example.com")) == 1 })
	if membership, _ := r.received_of(spec.MRoomMember, "@alice:example.com")[0].Membership(); membership != spec.Leave {
		t.Errorf("leave = %s", membership)
	}
}

// TestMatrixRooms: across room versions, a room this server makes invites
// someone elsewhere through their server; they join through the engine,
// which answers the room's state, history, missing events and single events
// to a server in the room and none of them to one that is not; and they
// leave through it.
func TestMatrixRooms(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	for _, version := range []gomatrixserverlib.RoomVersion{"10", "11", "12"} {
		t.Run("v"+string(version), func(t *testing.T) {
			rooms_version_default = version
			r := create_matrix_remote(t, version)
			stranger := create_matrix_remote(t, version)
			bob := r.user("bob")
			thread := linked_thread(alice)
			fn := sl.NewBuiltin("test", nil)
			people := sl.NewList([]sl.Value{sl.String(bob)})
			made := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), people}, nil))
			room, _ := made["conversation"].(string)
			if room == "" || made["room"] != false || fmt.Sprint(made["people"]) != fmt.Sprint([]any{map[string]any{"id": bob, "name": "Bob"}}) {
				t.Fatalf("create = %v", made)
			}
			if version == "12" && strings.Contains(room, ":") {
				t.Errorf("a version 12 room id names a server: %s", room)
			}
			r.lock.Lock()
			invited := len(r.invited)
			r.lock.Unlock()
			if invited != 1 {
				t.Fatalf("invitations sent = %d", invited)
			}
			if !rooms_direct("@alice:example.com", room) {
				t.Error("the one-to-one room is not marked so")
			}
			object := sl.NewDict(2)
			object.SetKey(sl.String("conversation"), sl.String(room))
			object.SetKey(sl.String("content"), sl.String("before you came"))
			before := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))

			// Bob joins through the engine.
			status, body := r.call(t, "GET", "/_matrix/federation/v1/make_join/"+url.PathEscape(room)+"/"+url.PathEscape(bob)+"?ver="+string(version), nil)
			if status != 200 {
				t.Fatalf("make_join = %d %v", status, body)
			}
			var template gomatrixserverlib.ProtoEvent
			json.Unmarshal(mustjson(body["event"]), &template)
			template.SetContent(map[string]any{"membership": "join", "displayname": "Bob"})
			join, err := r.version.NewEventBuilderFromProtoEvent(&template).Build(time.Now(), r.name, r.key, r.private)
			if err != nil {
				t.Fatal(err)
			}
			status, body = r.call(t, "PUT", "/_matrix/federation/v2/send_join/"+url.PathEscape(room)+"/"+url.PathEscape(join.EventID()), json.RawMessage(join.JSON()))
			if status != 200 {
				t.Fatalf("send_join = %d %v", status, body)
			}
			body_join := body
			state, _ := body["state"].([]any)
			if len(state) < 5 || len(body["auth_chain"].([]any)) == 0 {
				t.Errorf("send_join state = %d events", len(state))
			}
			if membership := rooms_membership(room, bob); membership != spec.Join {
				t.Errorf("bob's membership = %q", membership)
			}
			if member := log.find(t, "member", func(e map[string]any) bool { return e["conversation"] == room && e["id"] == bob }); member["left"] != false {
				t.Errorf("member = %v", member)
			}

			// What a server in the room may read.
			status, body = r.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(join.EventID())+"&limit=20", nil)
			if status != 200 || !strings.Contains(string(mustjson(body["pdus"])), "before you came") {
				t.Errorf("backfill = %d %v", status, body)
			}
			status, body = r.call(t, "GET", "/_matrix/federation/v1/event/"+url.PathEscape(before["id"].(string)), nil)
			if status != 200 || len(body["pdus"].([]any)) != 1 {
				t.Errorf("event = %d %v", status, body)
			}
			status, body = r.call(t, "GET", "/_matrix/federation/v1/state_ids/"+url.PathEscape(room)+"?event_id="+url.QueryEscape(join.EventID()), nil)
			if status != 200 || len(body["pdu_ids"].([]any)) < 5 {
				t.Errorf("state_ids = %d %v", status, body)
			}
			var create string
			current, _ := rooms_current(room)
			create = current[rooms_key(spec.MRoomCreate, "")]
			status, body = r.call(t, "POST", "/_matrix/federation/v1/get_missing_events/"+url.PathEscape(room), map[string]any{"earliest_events": []string{create}, "latest_events": []string{join.EventID()}, "limit": 50})
			if status != 200 || !strings.Contains(string(mustjson(body["events"])), "before you came") {
				t.Errorf("missing events = %d %v", status, body)
			}
			status, body = r.call(t, "GET", "/_matrix/federation/v1/event_auth/"+url.PathEscape(room)+"/"+url.PathEscape(join.EventID()), nil)
			if status != 200 || len(body["auth_chain"].([]any)) == 0 {
				t.Errorf("event_auth = %d %v", status, body)
			}
			// And one not in it may not.
			// And one not in it is refused, as Synapse refuses it.
			if status, _ := stranger.call(t, "GET", "/_matrix/federation/v1/event/"+url.PathEscape(before["id"].(string)), nil); status != 403 {
				t.Errorf("THE POINT: event for a server not in the room = %d", status)
			}
			if status, body := stranger.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(join.EventID())+"&limit=20", nil); status != 403 {
				t.Errorf("THE POINT: backfill for a server not in the room = %d %v", status, body)
			}
			for _, path := range []string{"state_ids/" + url.PathEscape(room) + "?event_id=" + url.QueryEscape(join.EventID()), "event_auth/" + url.PathEscape(room) + "/" + url.PathEscape(join.EventID())} {
				if status, _ := stranger.call(t, "GET", "/_matrix/federation/v1/"+path, nil); status != 403 {
					t.Errorf("THE POINT: %s for a server not in the room = %d", path, status)
				}
			}
			if status, _ := stranger.call(t, "POST", "/_matrix/federation/v1/get_missing_events/"+url.PathEscape(room), map[string]any{"earliest_events": []string{}, "latest_events": []string{join.EventID()}, "limit": 10}); status != 403 {
				t.Errorf("THE POINT: missing events for a server not in the room = %d", status)
			}
			if status, _ := stranger.call(t, "GET", "/_matrix/federation/v1/make_join/"+url.PathEscape(room)+"/"+url.PathEscape(stranger.user("eve"))+"?ver="+string(version), nil); status != 403 {
				t.Errorf("make_join uninvited = %d, want 403", status)
			}
			if status, _ := stranger.call(t, "GET", "/_matrix/federation/v1/make_join/"+url.PathEscape(room)+"/"+url.PathEscape(bob)+"?ver="+string(version), nil); status != 403 {
				t.Errorf("make_join for another server's user = %d, want 403", status)
			}

			// Bob's message, and his leaving.
			r.adopt(room, body_join)
			r.lock.Lock()
			r.take(join)
			r.lock.Unlock()
			hello := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hello alice " + string(version)})
			r.push(t, "hello"+string(version), hello)
			if message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == hello.EventID() }); message["from"] != bob || message["room"] != false {
				t.Errorf("message in the one-to-one room = %v", message)
			}
			status, body = r.call(t, "GET", "/_matrix/federation/v1/make_leave/"+url.PathEscape(room)+"/"+url.PathEscape(bob), nil)
			if status != 200 {
				t.Fatalf("make_leave = %d %v", status, body)
			}
			json.Unmarshal(mustjson(body["event"]), &template)
			template.SetContent(map[string]any{"membership": "leave"})
			leave, _ := r.version.NewEventBuilderFromProtoEvent(&template).Build(time.Now(), r.name, r.key, r.private)
			if status, body := r.call(t, "PUT", "/_matrix/federation/v2/send_leave/"+url.PathEscape(room)+"/"+url.PathEscape(leave.EventID()), json.RawMessage(leave.JSON())); status != 200 {
				t.Fatalf("send_leave = %d %v", status, body)
			}
			if member := log.find(t, "member", func(e map[string]any) bool { return e["conversation"] == room && e["id"] == bob && e["left"] == true }); member == nil {
				t.Error("the leave was not told")
			}
		})
	}
}

// TestMatrixGroup: a room for several people is named and invites each; an
// address no one is at fails, making nothing.
func TestMatrixGroup(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	people := sl.NewList([]sl.Value{sl.String(r.user("bob")), sl.String("matrix:u/bob:" + string(r.name))})
	made := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), people}, []sl.Tuple{{sl.String("name"), sl.String("Group")}}))
	if made["room"] != false || len(made["people"].([]any)) != 1 {
		t.Errorf("the same person twice = %v", made)
	}
	people = sl.NewList([]sl.Value{sl.String(r.user("bob")), sl.String(r.user("nobody"))})
	if answer, err := api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), people}, []sl.Tuple{{sl.String("name"), sl.String("Group")}}); err != nil || answer != sl.None {
		t.Errorf("an address no one is at = %v %v, want None", answer, err)
	}
	rows, _ := networks_database().rows("select id from rooms")
	if len(rows) != 1 {
		t.Errorf("rooms = %d, want only the first", len(rows))
	}
	room := row_string(rows[0], "id")
	current, _ := rooms_current(room)
	if current[rooms_key("m.room.name", "")] != "" {
		t.Error("a one-to-one room was named")
	}
	people = sl.NewList([]sl.Value{sl.String(r.user("bob")), sl.String("@alice:example.com")})
	made = decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), people}, []sl.Tuple{{sl.String("name"), sl.String("Group")}}))
	group := made["conversation"].(string)
	current, _ = rooms_current(group)
	name := rooms_event(current[rooms_key("m.room.name", "")])
	if made["room"] != false || name != nil {
		t.Errorf("the user among the people = %v (named %v)", made, name)
	}
	r.lock.Lock()
	invited, shown := len(r.invited), slices.Clone(r.shown)
	r.lock.Unlock()
	if invited != 2 {
		t.Errorf("invitations = %d", invited)
	}
	// What each invitation carries of the room is whole events, the create
	// event among them, as spec v1.18 has it and Synapse sends it.
	for _, state := range shown {
		whole := len(state) > 0
		created := false
		for _, event := range state {
			whole = whole && event["origin_server_ts"] != nil && event["signatures"] != nil
			created = created || event["type"] == spec.MRoomCreate
		}
		if !whole || !created {
			t.Errorf("THE POINT: an invitation's room state = %v", state)
		}
	}
}

// TestMatrixInvitationShowsItsRoom: from version 12 an invitation whose room
// state leaves out the room's create event is refused (MSC4311), and so is
// one showing a create event that is not the room's own, whose id the room's
// is made from: one made up, one shown in part, one of another room; and one
// showing the room's own twice. Earlier
// versions take one without it (TestMatrixDecline).
func TestMatrixInvitationShowsItsRoom(t *testing.T) {
	create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV12)
	room := r.room("Shown", "invite")
	other := r.room("Other", "invite")
	invitee := "@alice:example.com"
	r.lock.Lock()
	name := json.RawMessage(r.events[r.state[room][rooms_key("m.room.name", "")]].JSON())
	own := r.events[r.state[room][rooms_key(spec.MRoomCreate, "")]]
	create := json.RawMessage(own.JSON())
	elsewhere := json.RawMessage(r.events[r.state[other][rooms_key(spec.MRoomCreate, "")]].JSON())
	r.lock.Unlock()
	invite := func(shown ...any) (int, map[string]any) {
		t.Helper()
		networks_database().exec("delete from invites where room=?", room)
		event := r.event(room, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
		request := map[string]any{"event": json.RawMessage(event.JSON()), "room_version": string(r.version.Version()), "invite_room_state": shown}
		return r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(event.EventID()), request)
	}
	kept := func() bool {
		found, _ := networks_database().exists("select 1 from invites where room=?", room)
		return found
	}
	if status, body := invite(name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: a version 12 invitation showing no create event = %d %v", status, body)
	}
	keyed := map[string]any{"type": spec.MRoomCreate, "state_key": "other", "sender": r.user("bob"), "content": map[string]any{}}
	if status, body := invite(keyed, name); status != 400 || kept() {
		t.Errorf("THE POINT: one showing a create event under another state key = %d %v", status, body)
	}
	// Made up to show the room as a space.
	made := map[string]any{"type": spec.MRoomCreate, "state_key": "", "sender": r.user("bob"), "content": map[string]any{"room_version": "12", "type": "m.space"}}
	if status, body := invite(made, name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: one showing a made-up create event = %d %v", status, body)
	}
	if status, body := invite(gomatrixserverlib.NewInviteStrippedState(own), name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: one showing the room's create event in part = %d %v", status, body)
	}
	if status, body := invite(elsewhere, name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: one showing another room's create event = %d %v", status, body)
	}
	if status, body := invite(create, made, name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: one showing a made-up create event beside the room's own = %d %v", status, body)
	}
	if status, body := invite(create, create, name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
		t.Errorf("THE POINT: one showing the room's own create event twice = %d %v", status, body)
	}
	// The room's own create event with a key added in another case: its hash
	// fails, and redacted it may still name the room (a sender added does),
	// while what would be shown is what was added.
	for _, added := range []string{`"Sender":"@mallory:evil.example"`, `"Content":{"room_version":"12","type":"m.space"}`} {
		forged := json.RawMessage(strings.TrimSuffix(string(create), "}") + "," + added + "}")
		if status, body := invite(forged, name); status != 400 || body["errcode"] != "M_MISSING_PARAM" || kept() {
			t.Errorf("THE POINT: one showing the room's own create event with %s added = %d %v", added, status, body)
		}
	}
	if status, body := invite(create, name); status != 200 || !kept() {
		t.Errorf("control: one showing the room's own = %d %v", status, body)
	}
}

// TestMatrixDecline: declining an invitation to a room this server is not in
// is a leave sent through the server it came from.
func TestMatrixDecline(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Unwanted", "invite")
	invitee := "@alice:example.com"
	invite := r.event(room, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite", "is_direct": true})
	request, _ := fclient.NewInviteV2Request(invite, nil)
	if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(invite.EventID()), request); status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	if told := log.find(t, "invite", nil); told["direct"] != true {
		t.Errorf("invite = %v", told)
	}
	if _, err := api_account_room_leave(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(room)}, nil); err != nil {
		t.Fatal(err)
	}
	leaves := r.received_of(spec.MRoomMember, invitee)
	if len(leaves) != 1 {
		t.Fatalf("leaves = %d", len(leaves))
	}
	if membership, _ := leaves[0].Membership(); membership != spec.Leave {
		t.Errorf("membership = %s", membership)
	}
	if found, _ := networks_database().exists("select 1 from invites where room=?", room); found {
		t.Error("the declined invitation is kept")
	}
	// An invitation from a server the user blocks is refused.
	db_user(alice, "user").exec("insert into blocks (domain, created) values ('127.0.0.1', 1)")
	blocked := r.event(room, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
	request, _ = fclient.NewInviteV2Request(blocked, nil)
	if status, _ := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(blocked.EventID()), request); status != 403 {
		t.Errorf("invitation from a server the user blocks = %d, want 403", status)
	}
	db_user(alice, "user").exec("delete from blocks")
	// An invitation for someone not here is refused.
	other := "@nobody:example.com"
	stray := r.event(room, r.user("bob"), spec.MRoomMember, &other, map[string]any{"membership": "invite"})
	request, _ = fclient.NewInviteV2Request(stray, nil)
	if status, _ := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(stray.EventID()), request); status != 404 {
		t.Errorf("invitation of no one = %d, want 404", status)
	}

	// The inviting server answers the leave's template for a room alice is
	// in: nothing is signed or sent, and the invitation is declined here.
	joined := r.room("Joined", "invite")
	matrix_join(t, r, alice, joined)
	declined := func(name string, alter func(proto *gomatrixserverlib.ProtoEvent)) []gomatrixserverlib.PDU {
		t.Helper()
		asked := r.room(name, "invite")
		invite := r.event(asked, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
		request, _ := fclient.NewInviteV2Request(invite, nil)
		if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(asked)+"/"+url.PathEscape(invite.EventID()), request); status != 200 {
			t.Fatalf("invite = %d %v", status, body)
		}
		before := len(r.received_of(spec.MRoomMember, invitee))
		r.lock.Lock()
		r.alter = func(route string, proto *gomatrixserverlib.ProtoEvent) { alter(proto) }
		r.lock.Unlock()
		defer func() {
			r.lock.Lock()
			r.alter = nil
			r.lock.Unlock()
		}()
		if _, err := api_account_room_leave(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(asked)}, nil); err != nil {
			t.Fatal(err)
		}
		if found, _ := networks_database().exists("select 1 from invites where room=?", asked); found {
			t.Errorf("the declined invitation to %s is kept", name)
		}
		return r.received_of(spec.MRoomMember, invitee)[before:]
	}
	if sent := declined("Another room's template", func(proto *gomatrixserverlib.ProtoEvent) { *proto = r.template(joined, invitee, "leave") }); len(sent) != 0 {
		t.Errorf("THE POINT: a leave built on another room's template was signed and sent: %s", sent[0].JSON())
	}
	if rooms_membership(joined, invitee) != spec.Join {
		t.Errorf("THE POINT: alice is no longer in the room another template named")
	}
	// A template naming another sender, state key and type, and an event to
	// redact: what is signed is alice's own leave of the room declined.
	root := "@root:example.com"
	sent := declined("Another sender's template", func(proto *gomatrixserverlib.ProtoEvent) {
		proto.SenderID, proto.StateKey, proto.Type, proto.Redacts = root, &root, spec.MRoomRedaction, "$elsewhere"
	})
	if len(sent) != 1 || sent[0].Type() != spec.MRoomMember || !sent[0].StateKeyEquals(invitee) || sent[0].Redacts() != "" {
		t.Errorf("THE POINT: the leave signed on another sender's template = %v", sent)
	}
	if signed := r.received_of(spec.MRoomRedaction, root); len(signed) != 0 {
		t.Errorf("THE POINT: an event of another user here was signed: %s", signed[0].JSON())
	}
}

// TestMatrixMembershipSentAgain: a join, knock or leave another server sends
// is answered, and passed on, only as its user's membership in the room now:
// one rejected is refused however often it is sent, the second time answered
// the room's state, or passed on, no more than the first; one the room has
// moved past is refused or kept to itself though the state before it allows
// it; and a user joined already is answered their join the room holds, with
// the state before it.
func TestMatrixMembershipSentAgain(t *testing.T) {
	user, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	watcher := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	alice := "@alice:example.com"
	room, err := clients_make(t.Context(), alice, clients_creation{Preset: "public_chat", Name: "Open"}, "")
	if err != nil {
		t.Fatal(err)
	}
	version := rooms_version(room)
	membership := func(user string, membership string, prevs []string, auth []string) gomatrixserverlib.PDU {
		t.Helper()
		depth := int64(0)
		for _, prev := range prevs {
			if e := rooms_event(prev); e != nil {
				depth = max(depth, e.Depth())
			}
		}
		proto := gomatrixserverlib.ProtoEvent{SenderID: user, RoomID: room, Type: spec.MRoomMember, StateKey: &user, PrevEvents: prevs, AuthEvents: auth, Depth: depth + 1}
		proto.SetContent(map[string]any{"membership": membership})
		event, err := r.version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), r.name, r.key, r.private)
		if err != nil {
			t.Fatal(err)
		}
		return event
	}
	send := func(route string, event gomatrixserverlib.PDU) (int, map[string]any) {
		t.Helper()
		return r.call(t, "PUT", "/_matrix/federation/"+route+"/"+url.PathEscape(room)+"/"+url.PathEscape(event.EventID()), json.RawMessage(event.JSON()))
	}
	key := func(kind string, key string) string {
		return rooms_current_view(room)[rooms_key(kind, key)]
	}
	edge, _ := rooms_edge(version, room)
	open := []string{key(spec.MRoomCreate, ""), key(spec.MRoomJoinRules, ""), key(spec.MRoomPowerLevels, "")}

	// Rejected, naming no auth events: refused the second time as the first.
	join := membership(r.user("eve"), "join", edge, []string{})
	for attempt := range 2 {
		if status, body := send("v2/send_join", join); status != 403 || body["state"] != nil {
			t.Errorf("THE POINT: a rejected join sent %d times = %d %v", attempt+1, status, body)
		}
	}
	knock := membership(r.user("kim"), "knock", []string{}, []string{})
	for attempt := range 2 {
		if status, body := send("v1/send_knock", knock); status != 403 || body["knock_room_state"] != nil {
			t.Errorf("THE POINT: a rejected knock sent %d times = %d %v", attempt+1, status, body)
		}
	}
	var again error
	rooms_hold(room, func() { again = rooms_accept(version, join, nil) })
	if rejection := (rooms_rejection{}); !errors.As(again, &rejection) {
		t.Errorf("THE POINT: a rejected event taken again = %v, want it rejected again", again)
	}

	// Joined already: answered the join the room holds.
	bob := r.user("bob")
	matrix_remote_join(t, r, room, bob)
	first := key(spec.MRoomMember, bob)
	second := membership(bob, "join", []string{first}, []string{key(spec.MRoomCreate, ""), key(spec.MRoomJoinRules, ""), key(spec.MRoomPowerLevels, ""), first})
	status, body := send("v2/send_join", second)
	held, _ := r.version.NewEventFromUntrustedJSON(mustjson(body["event"]))
	if listed, _ := body["state"].([]any); status != 200 || held == nil || held.EventID() != first || len(listed) < 5 {
		t.Errorf("THE POINT: a join of someone joined already = %d, event %v, %d state events", status, held, len(listed))
	}
	// Joined already by a join held outside the room's timeline, one in the
	// state this server joined the room with: answered the room's state
	// without the user's membership, there being none kept before the join.
	elsewhere := r.room("Elsewhere", "public")
	matrix_join(t, r, user, elsewhere)
	kept := rooms_current_view(elsewhere)[rooms_key(spec.MRoomMember, bob)]
	if row, _ := networks_database().row("select before from events where id=?", kept); kept == "" || row_int(row, "before") != 0 {
		t.Fatalf("CONTROL: bob's join in the state the room was joined with = %q %v", kept, row)
	}
	r.lock.Lock()
	rejoin := r.build(elsewhere, bob, spec.MRoomMember, &bob, map[string]any{"membership": "join"}, r.edge[elsewhere], r.state[elsewhere])
	r.lock.Unlock()
	status, body = r.call(t, "PUT", "/_matrix/federation/v2/send_join/"+url.PathEscape(elsewhere)+"/"+url.PathEscape(rejoin.EventID()), json.RawMessage(rejoin.JSON()))
	listed, _ := body["state"].([]any)
	member := false
	for _, item := range listed {
		if e, _ := item.(map[string]any); e["type"] == spec.MRoomMember && e["state_key"] == bob {
			member = true
		}
	}
	if status != 200 || len(listed) < 4 || member {
		t.Errorf("THE POINT: a join of someone joined by the state the room was joined with = %d, %d state events, their own membership among them %v", status, len(listed), member)
	}

	// What is passed on is watched from another server in the room.
	matrix_remote_join(t, watcher, room, watcher.user("sam"))
	gone := membership(r.user("eve"), "leave", []string{key(spec.MRoomMember, watcher.user("sam"))}, []string{})
	for attempt := range 2 {
		if status, _ := send("v2/send_leave", gone); status != 403 {
			t.Errorf("THE POINT: a rejected leave sent %d times = %d", attempt+1, status)
		}
	}
	// Moved past: a leave from before its sender was banned.
	lee := r.user("lee")
	matrix_remote_join(t, r, room, lee)
	joined := key(spec.MRoomMember, lee)
	if _, err := rooms_send(t.Context(), room, alice, spec.MRoomMember, &lee, map[string]any{"membership": spec.Ban}); err != nil {
		t.Fatal(err)
	}
	left := membership(lee, "leave", []string{joined}, []string{key(spec.MRoomCreate, ""), key(spec.MRoomPowerLevels, ""), joined})
	if status, _ := send("v2/send_leave", left); status != 200 || rooms_event(left.EventID()) == nil {
		t.Fatalf("CONTROL: a leave the room has moved past = %d, kept %v", status, rooms_event(left.EventID()) != nil)
	}
	// Moved past: a join and a knock on the room as it was when anyone could
	// join it, and then knock on it.
	empty := ""
	if _, err := rooms_send(t.Context(), room, alice, spec.MRoomJoinRules, &empty, map[string]any{"join_rule": spec.Knock}); err != nil {
		t.Fatal(err)
	}
	knocking, _ := rooms_edge(version, room)
	rules := []string{key(spec.MRoomCreate, ""), key(spec.MRoomJoinRules, ""), key(spec.MRoomPowerLevels, "")}
	if _, err := rooms_send(t.Context(), room, alice, spec.MRoomJoinRules, &empty, map[string]any{"join_rule": spec.Invite}); err != nil {
		t.Fatal(err)
	}
	late := membership(r.user("lou"), "join", edge, open)
	if status, body := send("v2/send_join", late); status != 403 || body["state"] != nil || rooms_event(late.EventID()) == nil {
		t.Errorf("THE POINT: a join the room has moved past = %d %v", status, body)
	}
	tardy := membership(r.user("tim"), "knock", knocking, rules)
	if status, body := send("v1/send_knock", tardy); status != 403 || body["knock_room_state"] != nil || rooms_event(tardy.EventID()) == nil {
		t.Errorf("THE POINT: a knock the room has moved past = %d %v", status, body)
	}

	// Nothing refused or moved past was passed on: what alice says after it
	// reaches the other server, and none of it.
	if _, err := rooms_message(t.Context(), "m1", alice, room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "after it all"}, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "alice's message at the other server", func() bool { return len(watcher.received_of("m.room.message", alice)) == 1 })
	for _, event := range []gomatrixserverlib.PDU{gone, left, late, tardy} {
		watcher.lock.Lock()
		passed := slices.ContainsFunc(watcher.received, func(e gomatrixserverlib.PDU) bool { return e.EventID() == event.EventID() })
		watcher.lock.Unlock()
		if passed {
			t.Errorf("THE POINT: %s was passed on: %s", event.EventID(), event.JSON())
		}
	}
}

// TestMatrixJudgeReadsTheVisibilityAnEventSets: a history visibility event is
// read against the visibility it sets, and another state event against the
// state before it.
func TestMatrixJudgeReadsTheVisibilityAnEventSets(t *testing.T) {
	create_matrix_test_env(t)
	ctx := t.Context()
	alice, empty := "@alice:example.com", ""
	room, err := clients_make(ctx, alice, clients_creation{Preset: "private_chat", Name: "Judged"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rooms_send(ctx, room, alice, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "joined"}); err != nil {
		t.Fatal(err)
	}
	topic, err := rooms_send(ctx, room, alice, "m.room.topic", &empty, map[string]any{"topic": "for the joined"})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := rooms_send(ctx, room, alice, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "world_readable"})
	if err != nil {
		t.Fatal(err)
	}
	judge := clients_judging(room, "@stranger:elsewhere.org")
	position := func(id string) int64 {
		row, _ := networks_database().row("select position from stream where event=?", id)
		return row_int(row, "position")
	}
	if judge.allows(position(topic.EventID()), topic.EventID()) {
		t.Error("THE POINT: a stranger reads a state event of a room for the joined")
	}
	if !judge.allows(position(opened.EventID()), opened.EventID()) {
		t.Error("THE POINT: a stranger cannot read the event making the room world readable")
	}
}

// TestMatrixRejectedReceivedAgain: an event another server sends that the
// room rejected is answered rejected when it is sent again, not taken.
func TestMatrixRejectedReceivedAgain(t *testing.T) {
	create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room, err := clients_make(t.Context(), "@alice:example.com", clients_creation{Preset: "public_chat", Name: "Open"}, "")
	if err != nil {
		t.Fatal(err)
	}
	version := rooms_version(room)
	edge, _ := rooms_edge(version, room)
	current := rooms_current_view(room)
	depth := int64(0)
	for _, prev := range edge {
		if e := rooms_event(prev); e != nil {
			depth = max(depth, e.Depth())
		}
	}
	// A message of someone never in the room.
	proto := gomatrixserverlib.ProtoEvent{SenderID: r.user("eve"), RoomID: room, Type: "m.room.message", PrevEvents: edge, AuthEvents: []string{current[rooms_key(spec.MRoomCreate, "")], current[rooms_key(spec.MRoomPowerLevels, "")]}, Depth: depth + 1}
	proto.SetContent(map[string]any{"msgtype": "m.text", "body": "not a member"})
	event, err := r.version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), r.name, r.key, r.private)
	if err != nil {
		t.Fatal(err)
	}
	for attempt := range 2 {
		id, err := rooms_receive(t.Context(), r.name, event.JSON())
		if rejection := (rooms_rejection{}); id != event.EventID() || !errors.As(err, &rejection) {
			t.Errorf("THE POINT: a rejected event received %d times = %s %v, want it rejected", attempt+1, id, err)
		}
		if taken, rejected := rooms_standing(event.EventID()); !taken || !rejected {
			t.Fatalf("CONTROL: the event was not kept rejected: taken %v, rejected %v", taken, rejected)
		}
	}
}

// TestMatrixDepth: an event of another server at the deepest a room's events
// may be leaves the room's next event at that depth, not past it: in a room
// whose JSON is canonical, 2^53-1, which a deeper event could not be built
// at; before, the largest integer, which a deeper event would wrap round to
// negative. A leave built here after an invitation that deep is built too.
func TestMatrixDepth(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	for _, c := range []struct {
		version gomatrixserverlib.RoomVersion
		deepest int64
	}{{gomatrixserverlib.RoomVersionV10, 1<<53 - 1}, {gomatrixserverlib.RoomVersionV5, math.MaxInt64}} {
		t.Run("v"+string(c.version), func(t *testing.T) {
			r := create_matrix_remote(t, c.version)
			bob, invitee := r.user("bob"), "@alice:example.com"
			deep := func(room string, kind string, key *string, content map[string]any) gomatrixserverlib.PDU {
				t.Helper()
				r.lock.Lock()
				defer r.lock.Unlock()
				proto := gomatrixserverlib.ProtoEvent{SenderID: bob, RoomID: room, Type: kind, StateKey: key, PrevEvents: slices.Clone(r.edge[room]), Depth: c.deepest}
				proto.SetContent(content)
				needed, _ := gomatrixserverlib.StateNeededForProtoEvent(&proto)
				var auth []gomatrixserverlib.PDU
				for _, tuple := range needed.Tuples() {
					if id := r.state[room][rooms_key(tuple.EventType, tuple.StateKey)]; id != "" {
						auth = append(auth, r.events[id])
					}
				}
				provider, _ := gomatrixserverlib.NewAuthEvents(auth)
				builder := r.version.NewEventBuilderFromProtoEvent(&proto)
				builder.AddAuthEvents(provider)
				event, err := builder.Build(time.Now(), r.name, r.key, r.private)
				if err != nil {
					t.Fatal(err)
				}
				r.take(event)
				return event
			}
			room := r.room("Deep", "invite")
			matrix_join(t, r, alice, room)
			pushed := deep(room, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "deep"})
			if result, _ := r.push(t, "deep"+string(c.version), pushed)[pushed.EventID()].(map[string]any); result == nil || result["error"] != nil || !rooms_known(pushed.EventID()) {
				t.Fatalf("CONTROL: the deep event = %v", result)
			}
			id, err := rooms_message(t.Context(), "m1", invitee, room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "after it"}, "")
			if event := rooms_event(id); err != nil || event == nil || event.Depth() != c.deepest {
				t.Errorf("THE POINT: the message after the deepest event = %v, %v", err, event)
			}

			// A leave built here after an invitation as deep, its server gone.
			lost := r.room("Lost", "invite")
			invite := deep(lost, spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
			request, _ := fclient.NewInviteV2Request(invite, nil)
			if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(lost)+"/"+url.PathEscape(invite.EventID()), request); status != 200 {
				t.Fatalf("invite = %d %v", status, body)
			}
			r.lock.Lock()
			r.refuse["GET v1/make_leave"] = matrix_refusal{404, map[string]any{"errcode": "M_NOT_FOUND"}}
			r.lock.Unlock()
			if err := rooms_leave(t.Context(), invitee, lost); err != nil {
				t.Fatal(err)
			}
			db := clients_database(invitee)
			row, _ := db.row("select state from pending where room=? and user=? and kind='leave'", lost, invitee)
			db.close()
			if row_string(row, "state") == "" {
				t.Errorf("THE POINT: no leave was built after an invitation at the deepest depth: %v", row)
			}
		})
	}
}

// TestMatrixAlias: a room is joined by an alias its server answers for.
func TestMatrixAlias(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Public", "public")
	r.lock.Lock()
	r.aliases["#hall:"+string(r.name)] = room
	r.lock.Unlock()
	joined := decoded(t)(api_account_room_join(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String("matrix:r/hall:" + string(r.name))}, nil))
	if joined["conversation"] != room || rooms_membership(room, "@alice:example.com") != spec.Join {
		t.Errorf("join by alias = %v", joined)
	}
	if answer, err := api_account_room_join(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String("#nowhere:" + string(r.name))}, nil); err != nil || answer != sl.None {
		t.Errorf("an alias no room has = %v %v", answer, err)
	}
}

// TestMatrixRedactionVersions: a redaction names its event beside its content
// before version 11 and in it from then.
func TestMatrixRedactionVersions(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV11)
	rooms_version_default = gomatrixserverlib.RoomVersionV11
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	made := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String(r.user("bob"))})}, nil))
	room := made["conversation"].(string)
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("content"), sl.String("soon gone"))
	sent := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	api_account_object_delete(thread, fn, sl.Tuple{sl.String("m1"), sl.String(sent["id"].(string))}, []sl.Tuple{{sl.String("conversation"), sl.String(room)}})
	rows, _ := networks_database().rows("select body from events where room=? and type='m.room.redaction'", room)
	if len(rows) != 1 {
		t.Fatalf("redactions = %d", len(rows))
	}
	var redaction struct {
		Redacts *string        `json:"redacts"`
		Content map[string]any `json:"content"`
	}
	json.Unmarshal([]byte(row_string(rows[0], "body")), &redaction)
	if redaction.Redacts != nil || redaction.Content["redacts"] != sent["id"] {
		t.Errorf("version 11 redaction = %s", row_string(rows[0], "body"))
	}
}

// TestMatrixResolve: a server name with a port or an address is reached as
// it is, one without at its SRV record (the current service before the old
// one), else on 8448, its certificate and Host its own name throughout.
func TestMatrixResolve(t *testing.T) {
	create_matrix_test_env(t)
	saved := federation_lookup
	defer func() { federation_lookup = saved }()
	var asked []string
	federation_lookup = func(_ context.Context, service string, name string) ([]*net.SRV, error) {
		asked = append(asked, service+" "+name)
		if name == "srv.invalid" && service == "matrix-fed" {
			return []*net.SRV{{Target: "host.srv.invalid.", Port: 8443}}, nil
		}
		if name == "old.invalid" && service == "matrix" {
			return []*net.SRV{{Target: "host.old.invalid.", Port: 9000}}, nil
		}
		return nil, fmt.Errorf("none")
	}
	for name, want := range map[string]federation_target{
		"example.invalid:1234": {address: "example.invalid:1234", tls: "example.invalid", host: "example.invalid:1234"},
		"192.0.2.1":            {address: "192.0.2.1:8448", tls: "192.0.2.1", host: "192.0.2.1"},
		"srv.invalid":          {address: "host.srv.invalid:8443", tls: "srv.invalid", host: "srv.invalid"},
		"old.invalid":          {address: "host.old.invalid:9000", tls: "old.invalid", host: "old.invalid"},
		"plain.invalid":        {address: "plain.invalid:8448", tls: "plain.invalid", host: "plain.invalid"},
	} {
		got, err := federation_resolve_fresh(t.Context(), name)
		if err != nil || got.address != want.address || got.tls != want.tls || got.host != want.host {
			t.Errorf("%s = %+v %v, want %+v", name, got, err, want)
		}
	}
	if !slices.Contains(asked, "matrix-fed old.invalid") || slices.Index(asked, "matrix-fed old.invalid") > slices.Index(asked, "matrix old.invalid") {
		t.Errorf("services asked = %v, want the current one first", asked)
	}
}

// TestMatrixResolveKept: what a name resolves to is kept to a number of names,
// the least recently used going first, each for its time - an hour where its
// well-known document gave nothing, as for a name that does not exist, a day
// where it named itself - and a transport going has its idle connections
// closed.
func TestMatrixResolveKept(t *testing.T) {
	create_matrix_test_env(t)
	saved := federation_lookup
	t.Cleanup(func() { federation_lookup = saved })
	federation_lookup = func(context.Context, string, string) ([]*net.SRV, error) { return nil, fmt.Errorf("none") }
	for name, want := range map[string]time.Duration{"nowhere.invalid": time.Hour, "nowhere.invalid:8448": 24 * time.Hour, "192.0.2.1": 24 * time.Hour} {
		if got, _ := federation_resolve_fresh(t.Context(), name); got.lifetime != want {
			t.Errorf("THE POINT: %s kept for %s, want %s", name, got.lifetime, want)
		}
	}
	federation_targets = bounded_create[string, federation_target](2, 0, nil)
	for _, name := range []string{"one.invalid", "two.invalid", "three.invalid"} {
		federation_resolve(t.Context(), name)
	}
	if _, kept := federation_targets.get("one.invalid"); kept || federation_targets.length() != 2 {
		t.Errorf("THE POINT: %d names kept, the first among them %v", federation_targets.length(), kept)
	}

	// The map itself: past its size, the least recently used goes; an entry
	// whose time is up goes when asked for; a sliding one's time starts again
	// when asked for; each going is handed on.
	var gone []string
	kept := bounded_create[string, string](2, 0, func(value string) { gone = append(gone, value) })
	kept.put("a", "first", time.Hour)
	kept.put("b", "second", time.Hour)
	kept.get("a")
	kept.put("c", "third", time.Hour)
	if _, found := kept.get("b"); found || !slices.Equal(gone, []string{"second"}) {
		t.Errorf("THE POINT: past its size the map dropped %v", gone)
	}
	kept.put("d", "brief", -time.Second)
	if _, found := kept.get("d"); found || !slices.Contains(gone, "brief") {
		t.Errorf("THE POINT: an entry past its time was given, or not handed on: %v", gone)
	}
	sliding := bounded_create[string, string](2, time.Hour, nil)
	sliding.put("e", "renewed", time.Millisecond)
	sliding.get("e")
	time.Sleep(5 * time.Millisecond)
	if _, found := sliding.get("e"); !found {
		t.Error("THE POINT: an entry asked for within its time was not kept longer")
	}

	// A transport going has its idle connections closed.
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closed := make(chan struct{})
	var once sync.Once
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			once.Do(func() { close(closed) })
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	transport := federation_transports("first.invalid")
	response, err := (&http.Client{Transport: transport}).Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	for n := range federation_transports_maximum {
		federation_transports(fmt.Sprintf("later%d.invalid", n))
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: a transport that went kept its idle connection open")
	}
}

// TestMatrixTransportBoundsResponseHeaders: a server another names answers
// with headers read only as far as url_transport reads a stranger's, not Go's
// default of 10 MiB.
func TestMatrixTransportBoundsResponseHeaders(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size, _ := strconv.Atoi(r.URL.Query().Get("size"))
		w.Header().Set("X-Padding", strings.Repeat("n", size))
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	// The transport as made, dialling the test's own server, which its guard
	// on where it dials would refuse.
	transport := federation_transports("headers.invalid").Clone()
	transport.DialContext = (&net.Dialer{}).DialContext
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	fetch := func(size int) error {
		response, err := client.Get(server.URL + "/?size=" + strconv.Itoa(size))
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	if err := fetch(url_header_maximum / 2); err != nil {
		t.Fatalf("CONTROL: headers within the bound were refused: %v", err)
	}
	if err := fetch(url_header_maximum * 2); err == nil {
		t.Error("THE POINT: headers past the bound were read")
	}
}

// TestMatrixAnswerBounded: what another server answers is read only to a
// size by the path asked - 1 MiB for most, more for a room's state, as
// Synapse takes it, and for devices' keys - counted as decompressed, so an
// answer made small to send is cut off too; and an error answer is kept once,
// and only its start.
func TestMatrixAnswerBounded(t *testing.T) {
	create_matrix_test_env(t)
	large := strings.Repeat("a", 2<<20)
	var bomb bytes.Buffer
	writer := gzip.NewWriter(&bomb)
	writer.Write([]byte(`{"displayname":"`))
	for range 8 {
		writer.Write([]byte(large[:1<<20]))
	}
	writer.Write([]byte(`"}`))
	writer.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(req.URL.Path, "/_matrix/federation/v1/state/"):
			// A room of tens of thousands of members' state.
			w.Write([]byte(`{"pdus":[],"auth_chain":[],"padding":"` + strings.Repeat(large, 10) + `"}`))
		case strings.HasPrefix(req.URL.Path, "/_matrix/federation/v1/user/keys/query"):
			w.Write([]byte(`{"device_keys":{},"padding":"` + large + `"}`))
		case req.URL.Query().Get("user_id") == "@large:oversized.example":
			w.Write([]byte(`{"displayname":"` + large + `"}`))
		case req.URL.Query().Get("user_id") == "@bomb:oversized.example":
			w.Header().Set("Content-Encoding", "gzip")
			w.Write(bomb.Bytes())
		default:
			w.WriteHeader(http.StatusBadGateway)
			w.Write([]byte(large))
		}
	}))
	t.Cleanup(server.Close)
	if bomb.Len() >= 1<<20 {
		t.Fatalf("CONTROL: the compressed answer is %d bytes, not under the bound", bomb.Len())
	}
	federation_targets.put("oversized.example", federation_target{address: fake_host(server), tls: "oversized.example", host: "oversized.example"}, time.Hour)
	ask := func(path string) error {
		var answer map[string]any
		return federation_get(t.Context(), "example.com", "oversized.example", path, &answer)
	}
	for _, who := range []string{"@large:oversized.example", "@bomb:oversized.example"} {
		if err := ask("/_matrix/federation/v1/query/profile?user_id=" + url.QueryEscape(who)); err == nil || !strings.Contains(err.Error(), "larger than") {
			t.Errorf("THE POINT: a profile answer past its bound, %s = %v", who, err)
		}
	}
	if err := ask("/_matrix/federation/v1/state/" + url.PathEscape("!room:oversized.example") + "?event_id=" + url.QueryEscape("$event")); err != nil {
		t.Errorf("THE POINT: a large room's state under its bound = %v", err)
	}
	if err := ask("/_matrix/federation/v1/user/keys/query"); err != nil {
		t.Errorf("THE POINT: devices' keys under their bound = %v", err)
	}
	for path, want := range map[string]int64{
		"/_matrix/federation/v2/send_join/!r:x/$e":   500 << 20,
		"/_matrix/federation/v1/state_ids/!r:x":      100 << 20,
		"/_matrix/federation/v1/event_auth/!r:x/$e":  100 << 20,
		"/_matrix/federation/v1/backfill/!r:x":       16 << 20,
		"/_matrix/federation/v1/user/keys/claim":     32 << 20,
		"/_matrix/federation/v1/user/devices/@u:x":   32 << 20,
		"/_matrix/federation/v1/query/profile":       1 << 20,
		"/_matrix/federation/v1/make_join/!r:x/@u:x": 1 << 20,
	} {
		if got := federation_answer_maximum(path); got != want {
			t.Errorf("THE POINT: the bound on %s = %d, want %d", path, got, want)
		}
	}
	var remote gomatrix.HTTPError
	if err := ask("/_matrix/federation/v1/query/profile?user_id=" + url.QueryEscape("@other:oversized.example")); !errors.As(err, &remote) || len(remote.Contents) > 64<<10 || strings.Contains(remote.Message, "aaaa") {
		t.Errorf("THE POINT: an error answer kept = %d bytes, its message %d bytes", len(remote.Contents), len(remote.Message))
	}
}

// TestMatrixBackoff: a failing server waits thirty seconds, doubling to a
// day.
func TestMatrixBackoff(t *testing.T) {
	for failures, want := range map[int64]int64{1: 30, 2: 60, 3: 120, 6: 960, 20: 86400, 100: 86400} {
		if got := federation_backoff(failures); got != want {
			t.Errorf("backoff after %d = %d, want %d", failures, got, want)
		}
	}
}

// TestMatrixHostedFunctions: what a hosted account does not do yet answers
// None without failing the app; a hosted fediverse account has no
// conversations.
func TestMatrixHostedFunctions(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	for name, call := range map[string]func() (sl.Value, error){
		"typing": func() (sl.Value, error) {
			return api_account_typing(thread, fn, sl.Tuple{sl.String("m1"), sl.String("!r:x")}, nil)
		},
		"read": func() (sl.Value, error) {
			return api_account_read(thread, fn, sl.Tuple{sl.String("m1"), sl.String("!r:x"), sl.String("$e")}, nil)
		},
		"presence": func() (sl.Value, error) {
			return api_account_presence(thread, fn, sl.Tuple{sl.String("m1"), sl.False}, nil)
		},
		"message to a room not joined": func() (sl.Value, error) {
			object := sl.NewDict(2)
			object.SetKey(sl.String("conversation"), sl.String("!r:x"))
			object.SetKey(sl.String("content"), sl.String("hi"))
			return api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil)
		},
	} {
		if answer, err := call(); err != nil || answer != sl.None {
			t.Errorf("%s = %v %v, want None", name, answer, err)
		}
	}
	if _, err := api_account_room_create(thread, fn, sl.Tuple{sl.String("f1"), sl.NewList([]sl.Value{sl.String("@bob:x")})}, nil); err == nil || !strings.Contains(err.Error(), "no conversations") {
		t.Errorf("room on a hosted fediverse account = %v", err)
	}
}

// TestMatrixLocal: two accounts here share a room the engine keeps: the
// invitation reaches the other's apps, joining is the room's own event and
// brings its history from what this server keeps, and each message reaches
// the other.
func TestMatrixLocal(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	root := user_by_uid("u-root")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "example.com"}))
	actor_register(root, "m2", "matrix", "example.com", "root")
	fn := sl.NewBuiltin("test", nil)
	thread := linked_thread(alice)
	made := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@root:example.com")})}, nil))
	room := made["conversation"].(string)
	if fmt.Sprint(made["people"]) != fmt.Sprint([]any{map[string]any{"id": "@root:example.com", "name": "Root"}}) {
		t.Errorf("people = %v", made["people"])
	}
	invite := log.find(t, "invite", func(e map[string]any) bool { return e["account"] == "m2" })
	if invite["conversation"] != room || invite["from"] != "@alice:example.com" || invite["direct"] != true {
		t.Errorf("invite = %v", invite)
	}
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("content"), sl.String("before root came"))
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	rooted := linked_thread(root)
	joined := decoded(t)(api_account_room_join(rooted, fn, sl.Tuple{sl.String("m2"), sl.String(room)}, nil))
	if joined["conversation"] != room || rooms_membership(room, "@root:example.com") != spec.Join {
		t.Fatalf("join = %v", joined)
	}
	if summary := log.find(t, "room", func(e map[string]any) bool { return e["account"] == "m2" }); summary["direct"] != true || summary["room"] != false {
		t.Errorf("room = %v", summary)
	}
	if history := log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" }); history["body"] != "before root came" || history["from"] != "@alice:example.com" || history["name"] != "Alice" {
		t.Errorf("history = %v", history)
	}
	if member := log.find(t, "member", func(e map[string]any) bool { return e["account"] == "m1" && e["id"] == "@root:example.com" }); member["left"] != false || member["name"] != "Root" {
		t.Errorf("alice told of root = %v", member)
	}
	object.SetKey(sl.String("content"), sl.String("hello alice"))
	reply := decoded(t)(api_account_object_create(rooted, fn, sl.Tuple{sl.String("m2"), object}, nil))
	if message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == reply["id"] }); message["account"] != "m1" || message["from"] != "@root:example.com" {
		t.Errorf("message = %v", message)
	}
}

// matrix_signal sends ephemeral events to the engine as the remote.
func (r *matrix_remote) signal(t *testing.T, id string, edus ...map[string]any) {
	t.Helper()
	status, body := r.call(t, "PUT", "/_matrix/federation/v1/send/"+id, map[string]any{"origin": string(r.name), "origin_server_ts": time.Now().UnixMilli(), "pdus": []any{}, "edus": edus})
	if status != 200 {
		t.Fatalf("transaction answered %d %v", status, body)
	}
}

func matrix_edu(kind string, content any) map[string]any {
	return map[string]any{"edu_type": kind, "content": content}
}

// TestMatrixSignals: typing, read receipts and presence go both ways. What
// another server says of its own users reaches the apps of the accounts in a
// room with them, and what it says of someone else's is ignored; what the
// account does goes to the room's servers in transactions of ephemeral events
// alone, typing told it stopped once no fresh word comes, a read kept back
// where the user does not share it, and presence offline where they do not
// share that.
func TestMatrixSignals(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	saved, connections := signals_typing_held, presence_connections
	signals_typing_held = 200 * time.Millisecond
	presence_connections = map[string]map[string]*presence_connection{}
	defer func() { signals_typing_held, presence_connections = saved, connections }()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Signals", "invite")
	matrix_join(t, r, alice, room)
	bob := r.user("bob")
	first := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hi"})
	r.push(t, "first", first)

	other := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	other.signal(t, "forged",
		matrix_edu("m.typing", map[string]any{"room_id": room, "user_id": bob, "typing": true}),
		matrix_edu("m.presence", map[string]any{"push": []any{map[string]any{"user_id": bob, "presence": "online"}}}))
	if forged := log.matching(func(e map[string]any) bool { return e["kind"] == "typing" || e["kind"] == "presence" }); len(forged) > 0 {
		t.Errorf("another server spoke for bob: %v", forged)
	}

	r.signal(t, "signals",
		matrix_edu("m.typing", map[string]any{"room_id": room, "user_id": bob, "typing": true}),
		matrix_edu("m.typing", map[string]any{"room_id": room, "user_id": r.user("mallory"), "typing": true}),
		matrix_edu("m.receipt", map[string]any{room: map[string]any{"m.read": map[string]any{bob: map[string]any{"event_ids": []string{first.EventID()}, "data": map[string]any{"ts": 1}}}}}),
		matrix_edu("m.presence", map[string]any{"push": []any{map[string]any{"user_id": bob, "presence": "unavailable", "status_msg": "Lunch"}}}))
	if typing := log.find(t, "typing", nil); typing["from"] != bob || typing["typing"] != true || typing["conversation"] != room {
		t.Errorf("typing = %v", typing)
	}
	if strangers := log.matching(func(e map[string]any) bool { return e["from"] == r.user("mallory") }); len(strangers) > 0 {
		t.Errorf("typing from someone not in the room was taken: %v", strangers)
	}
	if receipt := log.find(t, "receipt", nil); receipt["from"] != bob || receipt["id"] != first.EventID() || receipt["displayed"] != true {
		t.Errorf("receipt = %v", receipt)
	}
	if presence := log.find(t, "presence", nil); presence["from"] != bob || presence["status"] != "away" || presence["message"] != "Lunch" {
		t.Errorf("presence = %v", presence)
	}

	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	if answer, err := api_account_typing(thread, fn, sl.Tuple{sl.String("m1"), sl.String(room)}, nil); err != nil || answer != sl.None {
		t.Fatalf("typing = %v %v", answer, err)
	}
	wait(t, "typing and its end", func() bool { return len(r.edus_of("m.typing")) >= 2 })
	typing := r.edus_of("m.typing")
	if !strings.Contains(string(typing[0].Content), `"typing":true`) || !strings.Contains(string(typing[0].Content), "@alice:example.com") || !strings.Contains(string(typing[1].Content), `"typing":false`) {
		t.Errorf("typing sent = %s then %s", typing[0].Content, typing[1].Content)
	}
	if typing[0].Origin != "example.com" {
		t.Errorf("typing from %q", typing[0].Origin)
	}
	api_account_read(thread, fn, sl.Tuple{sl.String("m1"), sl.String(room), sl.String(first.EventID())}, []sl.Tuple{{sl.String("shared"), sl.False}})
	api_account_read(thread, fn, sl.Tuple{sl.String("m1"), sl.String(room), sl.String(first.EventID())}, nil)
	wait(t, "the read receipt", func() bool { return len(r.edus_of("m.receipt")) >= 1 })
	time.Sleep(100 * time.Millisecond)
	if receipts := r.edus_of("m.receipt"); len(receipts) != 1 || !strings.Contains(string(receipts[0].Content), first.EventID()) {
		t.Errorf("receipts sent = %v, want the shared one alone", receipts)
	}

	presence_connect("u-alice", "c1", "s1", "web", "")
	wait(t, "presence online", func() bool {
		for _, edu := range r.edus_of("m.presence") {
			if strings.Contains(string(edu.Content), `"presence":"online"`) {
				return true
			}
		}
		return false
	})
	api_account_presence(thread, fn, sl.Tuple{sl.String("m1"), sl.False}, nil)
	wait(t, "presence offline", func() bool {
		edus := r.edus_of("m.presence")
		return len(edus) > 0 && strings.Contains(string(edus[len(edus)-1].Content), `"presence":"offline"`)
	})
}

// TestMatrixReactions: a reaction from another server is read as one, and an
// object naming a reaction is sent as an annotation.
func TestMatrixReactions(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Reactions", "invite")
	matrix_join(t, r, alice, room)
	bob := r.user("bob")
	first := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "react to me"})
	like := r.event(room, bob, "m.reaction", nil, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": first.EventID(), "key": "👍"}})
	r.push(t, "reactions", first, like)
	if reaction := log.find(t, "reaction", nil); reaction["id"] != first.EventID() || reaction["reaction"] != "👍" || reaction["event"] != like.EventID() || reaction["from"] != bob {
		t.Errorf("reaction = %v", reaction)
	}
	thread := linked_thread(alice)
	object := sl.NewDict(3)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("reaction"), sl.String("😍"))
	object.SetKey(sl.String("message"), sl.String(first.EventID()))
	sent := decoded(t)(api_account_object_create(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), object}, nil))
	wait(t, "the reaction", func() bool { return len(r.received_of("m.reaction", "@alice:example.com")) == 1 })
	got := r.received_of("m.reaction", "@alice:example.com")[0]
	if got.EventID() != sent["id"] || !strings.Contains(string(got.Content()), "m.annotation") || !strings.Contains(string(got.Content()), first.EventID()) {
		t.Errorf("reaction sent = %s", got.JSON())
	}
}

// TestMatrixMedia: a file the account sends is kept and served to another
// server, signed, as the specification's multipart answer, and to no one for
// another domain; a file another server's user sends is fetched signed and
// kept in the evictable cache, so a second read does not fetch it again.
func TestMatrixMedia(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	saved := cache_dir
	cache_dir = t.TempDir()
	defer func() { cache_dir = saved }()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String("m1"), sl.Bytes("picture bytes"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("cat.png")}}))
	address, _ := uploaded["url"].(string)
	id, found := strings.CutPrefix(address, "mxc://example.com/")
	if !found || uploaded["size"] != int64(13) {
		t.Fatalf("upload = %v", uploaded)
	}
	request := fclient.NewFederationRequest("GET", r.name, "example.com", "/_matrix/federation/v1/media/download/"+id)
	request.Sign(r.name, r.key, r.private)
	built, _ := request.HTTPRequest()
	built.Host, built.URL.Scheme, built.URL.Host, built.Body = "example.com", "http", "example.com", http.NoBody
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = built
	federation_route(c)
	if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "multipart/mixed") || !strings.Contains(w.Body.String(), "picture bytes") || !strings.Contains(w.Body.String(), "image/png") {
		t.Errorf("served = %d %s %q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
	// The answer is byte for byte the multipart body the specification's form
	// gives, with its length.
	var want bytes.Buffer
	form := multipart.NewWriter(&want)
	form.SetBoundary(strings.TrimPrefix(w.Header().Get("Content-Type"), "multipart/mixed; boundary="))
	metadata, _ := form.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json"}})
	metadata.Write([]byte("{}"))
	part, _ := form.CreatePart(textproto.MIMEHeader{"Content-Type": {"image/png"}, "Content-Disposition": {mime.FormatMediaType("attachment", map[string]string{"filename": "cat.png"})}})
	part.Write([]byte("picture bytes"))
	form.Close()
	if !bytes.Equal(w.Body.Bytes(), want.Bytes()) || w.Header().Get("Content-Length") != strconv.Itoa(want.Len()) {
		t.Errorf("THE POINT: the answer = %q, length %q; want %q, %d", w.Body.String(), w.Header().Get("Content-Length"), want.String(), want.Len())
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/media/download/nothing", nil); status != 404 {
		t.Errorf("no such file = %d", status)
	}
	networks_database().exec("update media set domain='other.example' where id=?", id)
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/media/download/"+id, nil); status != 404 {
		t.Errorf("a file another domain sent, asked of this one = %d", status)
	}
	networks_database().exec("update media set domain='example.com' where id=?", id)

	r.lock.Lock()
	r.media["remote1"] = []byte("their picture")
	r.lock.Unlock()
	link := content_address("mxc://" + string(r.name) + "/remote1")
	for i := range 2 {
		fetched := decoded(t)(api_account_media(thread, fn, sl.Tuple{sl.String("m1"), sl.String(link)}, nil))
		if fetched["status"] != int64(200) || fmt.Sprintf("%s", fetched["data"]) != "their picture" || fetched["type"] != "image/png" {
			t.Errorf("fetch %d = %v", i, fetched)
		}
	}
	r.lock.Lock()
	fetches := r.fetched
	r.lock.Unlock()
	if fetches != 1 {
		t.Errorf("fetched %d times, want once and then from the cache", fetches)
	}
	if _, err := os.Stat(content_cached(alice, string(r.name), "remote1")); err != nil {
		t.Errorf("the fetched file is not in the cache: %v", err)
	}
	r.lock.Lock()
	r.media["remote2"] = []byte("moved")
	r.lock.Unlock()
	moved := decoded(t)(api_account_media(thread, fn, sl.Tuple{sl.String("m1"), sl.String(content_address("mxc://" + string(r.name) + "/remote2"))}, nil))
	if fmt.Sprintf("%s", moved["data"]) != "moved picture" || moved["type"] != "image/gif" {
		t.Errorf("a redirected file = %v", moved)
	}

	// In a room: the file the account sends goes as the message it is, and a
	// file another server's user sends comes with the address it is fetched at.
	room := r.room("Files", "invite")
	matrix_join(t, r, alice, room)
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("file"), sl_encode(uploaded))
	sent := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil))
	wait(t, "the file at the other server", func() bool { return len(r.received_of("m.room.message", "@alice:example.com")) == 1 })
	if got := r.received_of("m.room.message", "@alice:example.com")[0]; got.EventID() != sent["id"] || !strings.Contains(string(got.Content()), `"msgtype":"m.image"`) || !strings.Contains(string(got.Content()), address) || !strings.Contains(string(got.Content()), "cat.png") {
		t.Errorf("file sent = %s", got.Content())
	}
	picture := r.event(room, r.user("bob"), "m.room.message", nil, map[string]any{"msgtype": "m.image", "body": "their.png", "url": "mxc://" + string(r.name) + "/remote1", "info": map[string]any{"mimetype": "image/png", "size": 13}})
	r.push(t, "picture", picture)
	message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == picture.EventID() })
	files, _ := message["files"].([]any)
	if len(files) != 1 || fmt.Sprint(files[0]) != fmt.Sprint(map[string]any{"name": "their.png", "size": int64(13), "type": "image/png", "url": link}) {
		t.Errorf("file received = %v", message)
	}
}

// TestMatrixForget: once the last account here leaves a room, its stored
// history goes, but for the leave until it is sent.
func TestMatrixForget(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Forget", "invite")
	matrix_join(t, r, alice, room)
	rooms_direct_add("@alice:example.com", room, r.user("bob"))
	db := networks_database()
	db.exec("insert into receipts (room, user, type, event, ts) values (?, '@alice:example.com', 'm.read', '$e', 1)", room)
	db.exec("insert into aliases (alias, room, creator, created) values ('#forget:example.com', ?, '@alice:example.com', 1)", room)
	db.exec("insert into published (room, created) values (?, 1)", room)
	if row, _ := db.row("select count(*) as n from stream where room=?", room); row_int(row, "n") == 0 {
		t.Fatal("CONTROL: the room has no place in the order syncs count in")
	}
	if _, err := api_account_room_leave(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(room)}, nil); err != nil {
		t.Fatal(err)
	}
	wait(t, "the leave sent and the history gone", func() bool {
		row, _ := db.row("select count(*) as n from events where room=?", room)
		return row_int(row, "n") == 0 && len(r.received_of(spec.MRoomMember, "@alice:example.com")) == 1
	})
	if row, _ := db.row("select state from rooms where id=?", room); row_int(row, "state") != -1 {
		t.Errorf("room state = %v, want it marked forgotten", row)
	}
	if db_user_brief(alice, "networks").integer("select count(*) from directs where room=?", room) != 0 {
		t.Error("THE POINT: the room's mark as alice's one-to-one conversation, which her networks.db keeps, outlived the room")
	}
	if row, _ := db.row("select count(*) as n from snapshots where room=?", room); row_int(row, "n") != 0 {
		t.Errorf("states kept = %v", row)
	}
	for _, table := range []string{"stream", "receipts", "aliases", "published"} {
		if row, _ := db.row("select count(*) as n from "+table+" where room=?", room); row_int(row, "n") != 0 {
			t.Errorf("THE POINT: %d of the forgotten room's %s rows kept", row_int(row, "n"), table)
		}
	}

	// Put out by someone else, the same.
	kicked := r.room("Kicked", "invite")
	matrix_join(t, r, alice, kicked)
	invitee := "@alice:example.com"
	r.push(t, "kick", r.event(kicked, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "leave"}))
	if row, _ := db.row("select count(*) as n from events where room=?", kicked); row_int(row, "n") != 0 {
		t.Errorf("events kept of a room the account was put out of = %v", row)
	}
}

// TestMatrixForgetWhileTheLeaveIsSent: the leave's transaction ending while
// the room is being forgotten - the worker's clean-up run between the
// forgetting's steps - leaves none of the room's events behind. The leave is
// kept while it waits to be sent, and the clean-up after the send takes it
// only from a room already marked forgotten.
func TestMatrixForgetWhileTheLeaveIsSent(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Forget", "invite")
	matrix_join(t, r, alice, room)
	db := networks_database()
	// The worker waits out a backoff, so the send ends only where the trigger
	// puts it: inside the forgetting, at the first of the room's events it
	// deletes.
	db.exec("insert into destinations (name, failures, retry) values (?, 1, ?) on conflict(name) do update set retry=excluded.retry", string(r.name), now()+3600)
	db.exec("create trigger sent after delete on events when old.room='" + strings.ReplaceAll(room, "'", "''") + "' begin delete from outbox where kind='pdu'; " + federation_forgotten + "; end")
	if _, err := api_account_room_leave(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(room)}, nil); err != nil {
		t.Fatal(err)
	}
	if row, _ := db.row("select count(*) as n from events where room=?", room); row_int(row, "n") != 0 {
		t.Errorf("THE POINT: %d of the room's events outlived its forgetting and the leave's send", row_int(row, "n"))
	}
	if row, _ := db.row("select state from rooms where id=?", room); row_int(row, "state") != -1 {
		t.Errorf("room state = %v, want it marked forgotten", row)
	}
}

// TestMatrixAccountGoneForgetsItsAddress: a hosted Matrix account that goes
// takes with it everything kept here by its address, its id or its user's -
// pushers, account data, push rules, notifications, filters, directs, knocks,
// presence, sent transactions, its notices room, its devices and their keys,
// its cross-signing keys and key backup - so an account made later at the
// same address, once its released handle is taken by someone else, starts
// with none of it. Another address's rows stay, as do the receipts it left in
// rooms, and its devices' going is told on the device list's stream.
func TestMatrixAccountGoneForgetsItsAddress(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db := networks_database()
	own := db_user_brief(alice, "networks")
	// What the client interface keeps of an account is its owner's; the
	// server keeps its pushers' keys, its presence and the key store.
	seeds := map[string]struct {
		file  *DB
		query string
	}{
		"settings":      {own, "insert into settings (user, type, content) values (?, 'm.direct', '{}')"},
		"rules":         {own, "insert into rules (user, kind, id, body) values (?, 'override', 'mine', '{}')"},
		"own pushers":   {own, "insert into pushers (user, app, key, kind, body, created) values (?, 'org.example', 'phone', 'http', '{}', 1)"},
		"notifications": {own, "insert into notifications (user, room, event, position, actions, created) values (?, '!r:example.com', '$e', 1, '[]', 1)"},
		"sieves":        {own, "insert into sieves (user, body) values (?, '{}')"},
		"directs":       {own, "insert into directs (user, room, person) values (?, '!r:example.com', '@carol:remote.example')"},
		"pending":       {own, "insert into pending (room, user, kind, created) values ('!r:example.com', ?, 'knock', 1)"},
		"pushers":       {db, "insert into pushers (app, key, user) values ('org.example', 'phone', ?)"},
		"presences":     {db, "insert into presences (user, presence, updated) values (?, 'online', 1)"},
		"devices":       {db, "insert into devices (user, device, created) values (?, 'PHONE', 1)"},
		"onetime":       {db, "insert into onetime (user, device, id, key) values (?, 'PHONE', 'k1', 'x')"},
		"fallbacks":     {db, "insert into fallbacks (user, device, algorithm, id, key) values (?, 'PHONE', 'signed_curve25519', 'f1', 'x')"},
		"messages":      {db, "insert into messages (user, device, sender, type, content, created) values (?, 'PHONE', '@carol:remote.example', 'm.room_key', '{}', 1)"},
		"signing":       {db, "insert into signing (user, purpose, key) values (?, 'master', '{}')"},
		"signatures":    {db, "insert into signatures (user, target, signer, id, value) values (?, 'PHONE', '@alice:example.com', 'ed25519:PHONE', 'x')"},
		"backups":       {db, "insert into backups (user, version, algorithm, auth) values (?, 1, 'm.megolm_backup.v1.curve25519-aes-sha2', '{}')"},
		"sessions":      {db, "insert into sessions (user, version, room, session, data) values (?, 1, '!r:example.com', 's1', '{}')"},
		"receipts":      {db, "insert into receipts (room, user, type, event, ts) values ('!r:example.com', ?, 'm.read', '$e', 1)"},
	}
	for _, address := range []string{"@alice:example.com", "@bob:example.com"} {
		for name, seed := range seeds {
			if _, err := seed.file.internal.Exec(seed.query, address); err != nil {
				t.Fatalf("seed %s: %v", name, err)
			}
		}
	}
	for _, account := range []string{"m1", "@alice:example.com", "m2", "@bob:example.com"} {
		own.exec("insert into sent (account, key, event, created) values (?, 'client|PHONE|t1', '$s', 1)", account)
	}
	db.exec("insert into presence (account, hidden) values ('m1', 1), ('m2', 1)")
	own.exec("insert into notices (account, room, created) values ('m1', '!n:example.com', 1), ('m2', '!o:example.com', 1)")
	before, _ := db.row("select count(*) as n from changes where user='@alice:example.com'")

	account_hosted_gone(alice, account_hosted_get(alice, "m1"))

	count := func(file *DB, query string, args ...any) int64 {
		row, _ := file.row(query, args...)
		return row_int(row, "n")
	}
	for name, seed := range seeds {
		table := strings.TrimPrefix(name, "own ")
		left := count(seed.file, "select count(*) as n from "+table+" where user='@alice:example.com'")
		if table == "receipts" {
			if left != 1 {
				t.Errorf("the account's receipt in its room went with it: %d left", left)
			}
			continue
		}
		if left != 0 {
			t.Errorf("THE POINT: %d of the gone account's %s rows were kept, for a later account at its address to take over", left, name)
		}
		if count(seed.file, "select count(*) as n from "+table+" where user='@bob:example.com'") != 1 {
			t.Errorf("another address's %s row went too", name)
		}
	}
	if n := count(own, "select count(*) as n from sent where account in ('m1', '@alice:example.com')"); n != 0 {
		t.Errorf("THE POINT: %d of the gone account's sent rows were kept", n)
	}
	if n := count(own, "select count(*) as n from sent where account in ('m2', '@bob:example.com')"); n != 2 {
		t.Errorf("another account's sent rows went too: %d left of 2", n)
	}
	if count(db, "select count(*) as n from presence where account='m1'") != 0 || count(db, "select count(*) as n from presence where account='m2'") != 1 {
		t.Error("THE POINT: the gone account's presence setting was kept, or another's went")
	}
	if count(own, "select count(*) as n from notices where account='m1'") != 0 || count(own, "select count(*) as n from notices where account='m2'") != 1 {
		t.Error("THE POINT: the gone account's notices room was kept, or another account's went")
	}
	if after := count(db, "select count(*) as n from changes where user='@alice:example.com'"); after <= row_int(before, "n") {
		t.Error("its device's going was not told on the device list's stream")
	}
}

// TestMatrixDirectory: the people a hosted account knows of are found by
// name or address, and an address names someone through their server.
func TestMatrixDirectory(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Directory", "invite")
	matrix_join(t, r, alice, room)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	found := sl_decode(must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String("bo")}, nil)))
	if fmt.Sprint(found) != fmt.Sprint([]any{map[string]any{"id": r.user("bob"), "name": "Bob"}}) {
		t.Errorf("by name = %v", found)
	}
	found = sl_decode(must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String("nobody here")}, nil)))
	if list, _ := found.([]any); len(list) != 0 {
		t.Errorf("no one = %v", found)
	}
	// Someone in no room with the account, found by address through their
	// server.
	networks_database().exec("delete from snapshots")
	rooms_kept_forget("")
	networks_database().exec("delete from events")
	found = sl_decode(must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String(r.user("bob"))}, nil)))
	if fmt.Sprint(found) != fmt.Sprint([]any{map[string]any{"id": r.user("bob"), "name": "Bob"}}) {
		t.Errorf("by address = %v", found)
	}

	// An address whose server never answers ends at the search's deadline,
	// with the people found without it.
	release := make(chan struct{})
	silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); silent.Close() })
	saved := matrix_directory_timeout
	matrix_directory_timeout = 300 * time.Millisecond
	t.Cleanup(func() { matrix_directory_timeout = saved })
	start := time.Now()
	found = sl_decode(must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@bob:" + fake_host(silent))}, nil)))
	if list, _ := found.([]any); len(list) != 0 || time.Since(start) > 3*time.Second {
		t.Errorf("THE POINT: an address whose server never answers = %v after %s", found, time.Since(start))
	}
}

func must_value(t *testing.T) func(sl.Value, error) sl.Value {
	return func(value sl.Value, err error) sl.Value {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
}

// matrix_remote_join has one of the remote's users join a room this server
// holds, as Synapse does: make_join, then send_join, its state then the
// remote's.
func matrix_remote_join(t *testing.T, r *matrix_remote, room string, user string) {
	t.Helper()
	status, body := r.call(t, "GET", "/_matrix/federation/v1/make_join/"+url.PathEscape(room)+"/"+url.PathEscape(user)+"?ver=10", nil)
	if status != 200 {
		t.Fatalf("make_join = %d %v", status, body)
	}
	var template gomatrixserverlib.ProtoEvent
	json.Unmarshal(mustjson(body["event"]), &template)
	template.SetContent(map[string]any{"membership": "join"})
	join, _ := r.version.NewEventBuilderFromProtoEvent(&template).Build(time.Now(), r.name, r.key, r.private)
	status, body = r.call(t, "PUT", "/_matrix/federation/v2/send_join/"+url.PathEscape(room)+"/"+url.PathEscape(join.EventID()), json.RawMessage(join.JSON()))
	if status != 200 {
		t.Fatalf("send_join = %d %v", status, body)
	}
	r.adopt(room, body)
	r.lock.Lock()
	r.take(join)
	r.lock.Unlock()
}

// matrix_bridge_env grants the test app the bridge/write permission and records
// what the engine hands the relaying user.
func matrix_bridge_env(t *testing.T, alice *User) (*sl.Thread, *inbound_log) {
	t.Helper()
	thread := linked_thread(alice)
	app, _ := thread.Local("app").(*App)
	permission_grant(alice, app.id, "bridge/write")
	saved_inbound, saved_avatar := bridge_inbound, bridge_avatar
	log := &inbound_log{}
	bridge_inbound = func(user *User, room string, events []map[string]any) {
		log.lock.Lock()
		for _, event := range events {
			event["room"] = room
			log.events = append(log.events, event)
		}
		log.lock.Unlock()
	}
	bridge_avatar = func(user *User, entity string) ([]byte, string) { return []byte("face"), "image/png" }
	t.Cleanup(func() { bridge_inbound, bridge_avatar = saved_inbound, saved_avatar })
	return thread, log
}

// TestMatrixBridge: a group's room is made on the server's domain for a
// person elsewhere, its members seated as stand-ins under their names and
// avatars; what a member says goes out as their stand-in, and what the
// person says comes to the relaying user; an invitation to a stand-in is
// handed on for the member it stands for, and taken, the stand-in joining;
// and the room closed, every stand-in leaves.
func TestMatrixBridge(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, log := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	bob := r.user("bob")
	elsewhere := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	carol := elsewhere.user("carol")
	root := "1RootEntityForTheBridgeTestXXXXXXXXXXXXXXXXXXXXXXX"
	member := map[string]any{"entity": root, "name": "Root"}
	people := sl.NewList([]sl.Value{sl.String(bob), sl.String(carol)})
	made := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat1"), sl.String("Group"), people}, []sl.Tuple{{sl.String("members"), sl_encode([]any{member})}}))
	room, _ := made["room"].(string)
	if room == "" || !strings.Contains(fmt.Sprint(made["people"]), "id:"+bob+" name:Bob") {
		t.Fatalf("create = %v", made)
	}
	standin := bridge_standin_of("@mochi-" + fmt.Sprintf("%x", fingerprint(root)) + ":example.com")
	if standin == nil || rooms_membership(room, row_string(standin, "id")) != spec.Join {
		t.Fatalf("the member's stand-in = %v", standin)
	}
	content := rooms_member_content(row_string(standin, "id"), spec.Join)
	if content["displayname"] != "Root" || !strings.HasPrefix(fmt.Sprint(content["avatar_url"]), "mxc://example.com/") {
		t.Errorf("the stand-in's member content = %v", content)
	}
	r.lock.Lock()
	invited := len(r.invited)
	r.lock.Unlock()
	if invited != 1 {
		t.Errorf("invitations = %d", invited)
	}
	elsewhere.lock.Lock()
	invited = len(elsewhere.invited)
	elsewhere.lock.Unlock()
	if invited != 1 {
		t.Errorf("invitations elsewhere = %d", invited)
	}
	if !federation_local("example.com") {
		t.Error("the stand-ins' domain is not one of this server's")
	}

	// Bob and carol join. Carol's join, taken here, is passed on to bob's
	// server from this one's domain, but not back to hers; a row left in the
	// queue from a domain this server does not speak for holds it up not at
	// all. Then bob writes, and a member writes back.
	matrix_remote_join(t, r, room, bob)
	networks_database().exec("insert into outbox (destination, origin, kind, body, created) values (?, 'stale.example', 'edu', '{}', ?)", string(r.name), now())
	matrix_remote_join(t, elsewhere, room, carol)
	wait(t, "carol's join passed on to bob's server", func() bool { return len(r.received_of(spec.MRoomMember, carol)) == 1 })
	hello := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hello group"})
	r.push(t, "hello", hello)
	if message := log.find(t, "message", nil); message["room"] != room || message["from"] != bob || message["body"] != "hello group" {
		t.Errorf("relayed message = %v", message)
	}
	saved_cache := cache_dir
	cache_dir = t.TempDir()
	defer func() { cache_dir = saved_cache }()
	r.lock.Lock()
	r.media["group1"] = []byte("group picture")
	r.lock.Unlock()
	fetched, _ := api_bridge_media(thread, fn, sl.Tuple{sl.String(room), sl.String(content_address("mxc://" + string(r.name) + "/group1"))}, nil)
	if dict, _ := fetched.(*sl.Dict); dict == nil {
		t.Errorf("media = %v", fetched)
	} else if data, _, _ := dict.Get(sl.String("data")); data == nil || string(data.(sl.Bytes)) != "group picture" {
		t.Errorf("media data = %v", data)
	}
	object := sl.NewDict(1)
	object.SetKey(sl.String("content"), sl.String("hello bob"))
	sent := decoded(t)(api_bridge_send(thread, fn, sl.Tuple{sl.String(room), sl.String(root), object}, []sl.Tuple{{sl.String("key"), sl.String("m1")}}))
	wait(t, "the member's message", func() bool { return len(r.received_of("m.room.message", row_string(standin, "id"))) == 1 })
	if got := r.received_of("m.room.message", row_string(standin, "id"))[0]; got.EventID() != sent["id"] || !strings.Contains(string(got.Content()), "hello bob") {
		t.Errorf("sent as the stand-in = %s", got.JSON())
	}
	if echoed := log.matching(func(e map[string]any) bool { return e["from"] == row_string(standin, "id") }); len(echoed) > 0 {
		t.Errorf("a stand-in's own message came back to the relaying user: %v", echoed)
	}
	if returned := elsewhere.received_of(spec.MRoomMember, carol); len(returned) > 0 {
		t.Errorf("carol's server was sent her own join back")
	}
	if answer, err := api_bridge_send(thread, fn, sl.Tuple{sl.String(room), sl.String("1StrangerEntityForTheBridgeTestXXXXXXXXXXXXXXXXXXX"), object}, nil); err != nil || answer != sl.None {
		t.Errorf("someone with no stand-in = %v %v", answer, err)
	}
	unseated := "1UnseatedEntityForTheBridgeTestXXXXXXXXXXXXXXXXXXX"
	bridge_standin(alice, "example.com", unseated, "Unseated")
	if answer, err := api_bridge_send(thread, fn, sl.Tuple{sl.String(room), sl.String(unseated), object}, nil); err != nil || answer != sl.None {
		t.Errorf("a stand-in not in the room = %v %v", answer, err)
	}
	administrator := user_by_uid("u-root")
	other := linked_thread(administrator)
	if app, _ := other.Local("app").(*App); app != nil {
		permission_grant(administrator, app.id, "bridge/write")
	}
	if _, err := api_bridge_send(other, fn, sl.Tuple{sl.String(room), sl.String(root), object}, nil); err == nil {
		t.Error("another user relayed through a room not theirs")
	}

	// Bob invites the stand-in to a conversation of his own.
	private := r.room("Private", "invite")
	invitee := row_string(standin, "id")
	r.lock.Lock()
	invite := r.build(private, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "invite", "is_direct": true}, r.edge[private], r.state[private])
	r.lock.Unlock()
	request, _ := fclient.NewInviteV2Request(invite, nil)
	status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(private)+"/"+url.PathEscape(invite.EventID()), request)
	if status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	countersigned, err := r.version.NewEventFromUntrustedJSON(mustjson(body["event"]))
	if err != nil {
		t.Fatal(err)
	}
	if told := log.find(t, "invite", nil); told["room"] != private || told["to"] != root || told["from"] != bob || told["direct"] != true {
		t.Errorf("invitation handed on = %v", told)
	}
	r.lock.Lock()
	r.take(countersigned)
	r.lock.Unlock()
	joined := decoded(t)(api_bridge_join(thread, fn, sl.Tuple{sl.String(private), sl.String(root)}, []sl.Tuple{{sl.String("chat"), sl.String("chat2")}}))
	if joined["room"] != private || rooms_membership(private, invitee) != spec.Join {
		t.Errorf("join = %v", joined)
	}
	if b := bridge_of(private); b == nil || b.standin != invitee || b.chat != "chat2" {
		t.Errorf("bridge = %v", b)
	}

	// An invitation to a stand-in that bob withdraws before it is taken: the
	// withdrawal is handed on as the invitation was.
	withdrawn := r.room("Withdrawn", "invite")
	r.lock.Lock()
	asked := r.build(withdrawn, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "invite"}, r.edge[withdrawn], r.state[withdrawn])
	r.lock.Unlock()
	request, _ = fclient.NewInviteV2Request(asked, nil)
	if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(withdrawn)+"/"+url.PathEscape(asked.EventID()), request); status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	} else if countersigned, err := r.version.NewEventFromUntrustedJSON(mustjson(body["event"])); err == nil {
		r.lock.Lock()
		r.take(countersigned)
		r.lock.Unlock()
	}
	rescinded := r.event(withdrawn, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "leave"})
	if result, _ := r.push(t, "rescinded", rescinded)[rescinded.EventID()].(map[string]any); result == nil || result["error"] != nil {
		t.Errorf("the withdrawal = %v", result)
	}
	if told := log.matching(func(e map[string]any) bool {
		return e["kind"] == "invite" && e["room"] == withdrawn && e["left"] == true
	}); len(told) != 1 || told[0]["to"] != root || told[0]["from"] != bob {
		t.Errorf("THE POINT: the withdrawal handed on = %v", told)
	}

	// Closed: every stand-in leaves the room.
	if _, err := api_bridge_close(thread, fn, sl.Tuple{sl.String(room)}, nil); err != nil {
		t.Fatal(err)
	}
	if rooms_membership(room, invitee) != "" && rooms_membership(room, invitee) != spec.Leave {
		t.Errorf("the stand-in is still in the closed room")
	}
	if bridge_of(room) != nil {
		t.Error("the closed room is still relayed")
	}
}

// TestMatrixBridgeRelays: a room relays to one user. Another user's stand-in
// invited to it too joins it for no one, the relay staying the first user's,
// and a join that fails leaves no relay behind. People whose addresses begin
// alike are each invited to a group's room.
func TestMatrixBridgeRelays(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, _ := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	administrator := user_by_uid("u-root")
	other := linked_thread(administrator)
	if app, _ := other.Local("app").(*App); app != nil {
		permission_grant(administrator, app.id, "bridge/write")
	}
	mine, theirs := "1MineEntityForTheRelaysTestXXXXXXXXXXXXXXXXXXXXXXXX", "1TheirsEntityForTheRelaysTestXXXXXXXXXXXXXXXXXXXXXX"
	standins := []string{bridge_standin(alice, "example.com", mine, "Mine"), bridge_standin(administrator, "example.com", theirs, "Theirs")}
	bob := r.user("bob")
	invited := func(name string) string {
		t.Helper()
		room := r.room(name, "invite")
		for _, standin := range standins {
			r.lock.Lock()
			invite := r.build(room, bob, spec.MRoomMember, &standin, map[string]any{"membership": "invite"}, r.edge[room], r.state[room])
			r.lock.Unlock()
			request, _ := fclient.NewInviteV2Request(invite, nil)
			status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(invite.EventID()), request)
			if status != 200 {
				t.Fatalf("invite = %d %v", status, body)
			}
			countersigned, err := r.version.NewEventFromUntrustedJSON(mustjson(body["event"]))
			if err != nil {
				t.Fatal(err)
			}
			r.lock.Lock()
			r.take(countersigned)
			r.lock.Unlock()
		}
		return room
	}
	shared := invited("Shared")
	if joined := decoded(t)(api_bridge_join(thread, fn, sl.Tuple{sl.String(shared), sl.String(mine)}, nil)); joined["room"] != shared {
		t.Fatalf("alice's join = %v", joined)
	}
	if answer, err := api_bridge_join(other, fn, sl.Tuple{sl.String(shared), sl.String(theirs)}, nil); err != nil || answer != sl.None {
		t.Errorf("THE POINT: another user's relay of a room relayed = %v %v", answer, err)
	}
	if b := bridge_of(shared); b == nil || b.user != alice.UID || b.standin != standins[0] || rooms_membership(shared, standins[1]) == spec.Join {
		t.Errorf("THE POINT: the relay after another user's join = %+v, their stand-in %q", b, rooms_membership(shared, standins[1]))
	}

	// A join that fails leaves no relay behind.
	refused := invited("Refused")
	r.lock.Lock()
	r.refuse["GET v1/make_join"] = matrix_refusal{403, map[string]any{"errcode": "M_FORBIDDEN", "error": "Closed"}}
	r.lock.Unlock()
	if answer, err := api_bridge_join(other, fn, sl.Tuple{sl.String(refused), sl.String(theirs)}, nil); err != nil || answer != sl.None || bridge_of(refused) != nil {
		t.Errorf("THE POINT: a failed join = %v %v, relay %+v", answer, err, bridge_of(refused))
	}
	r.lock.Lock()
	delete(r.refuse, "GET v1/make_join")
	r.lock.Unlock()

	// People whose addresses begin alike, the one after the other.
	long, short := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10), create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	long.name, short.name = "example.org.uk", "example.org"
	for _, remote := range []*matrix_remote{long, short} {
		federation_targets.put(string(remote.name), federation_target{address: fake_host(remote.server), tls: string(remote.name), host: string(remote.name)}, time.Hour)
	}
	people := sl.NewList([]sl.Value{sl.String(long.user("bob")), sl.String(short.user("bob"))})
	made := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat3"), sl.String("Alike"), people}, nil))
	if listed, _ := made["people"].([]any); len(listed) != 2 {
		t.Errorf("THE POINT: people whose addresses begin alike = %v", made["people"])
	}
	for _, remote := range []*matrix_remote{long, short} {
		remote.lock.Lock()
		count := len(remote.invited)
		remote.lock.Unlock()
		if count != 1 {
			t.Errorf("THE POINT: %s was sent %d invitations", remote.name, count)
		}
	}
}

// TestMatrixKeyReplace: the owner replaces a domain's signing key. What the
// domain signs from then on carries the new key, other servers checking it
// are answered with it, and the old key is published as expired, so what it
// signed - this server's own events among them - stays verifiable. A domain
// that is not one of the server's Matrix domains is refused.
func TestMatrixKeyReplace(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Keys", "invite")
	matrix_join(t, r, alice, room)
	state, _ := rooms_current(room)
	joined := rooms_event(state[rooms_key(spec.MRoomMember, "@alice:example.com")])
	if joined == nil {
		t.Fatal("no join kept here")
	}
	old := federation_identity_of("example.com").key
	// Nothing in flight: a request signed with the old key and checked once
	// it has expired is refused, and waits out a backoff before it goes again.
	// The join tells the room's servers alice's presence on its own goroutine,
	// so that is waited for before the queue it fills.
	presence_settle()
	wait(t, "the queue empty", func() bool {
		row, _ := networks_database().row("select count(*) as n from outbox")
		return row_int(row, "n") == 0
	})

	thread := linked_thread(alice)
	administrator := user_by_uid("u-root")
	owner := linked_thread(administrator)
	app, _ := owner.Local("app").(*App)
	permission_grant(administrator, app.id, "settings/write")
	fn := sl.NewBuiltin("test", nil)
	if _, err := api_server_key_replace(thread, fn, sl.Tuple{sl.String("example.com")}, nil); err == nil {
		t.Error("a user who is not the owner replaced the key")
	}
	answer, err := api_server_key_replace(owner, fn, sl.Tuple{sl.String("example.com")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	replaced, _ := sl.AsString(answer)
	if replaced == "" || replaced == string(old) || string(federation_identity_of("example.com").key) != replaced {
		t.Fatalf("new key = %q, old %q", replaced, old)
	}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/_matrix/key/v2/server", nil)
	federation_route(c)
	var document struct {
		Verify map[string]any            `json:"verify_keys"`
		Old    map[string]map[string]any `json:"old_verify_keys"`
	}
	json.Unmarshal(w.Body.Bytes(), &document)
	if _, found := document.Verify[replaced]; !found || len(document.Verify) != 1 {
		t.Errorf("verify_keys = %v", document.Verify)
	}
	if expired, _ := document.Old[string(old)]["expired_ts"].(float64); expired <= 0 {
		t.Errorf("old_verify_keys = %v", document.Old)
	}
	if !strings.Contains(w.Body.String(), `"ed25519:`+strings.TrimPrefix(replaced, "ed25519:")+`"`) || !strings.Contains(w.Body.String(), `"signatures":{"example.com":{"`+replaced+`"`) {
		t.Errorf("the document is not signed with the new key: %s", w.Body.String())
	}

	// This server's own event, signed with the old key, still verifies.
	if err := gomatrixserverlib.VerifyEventSignatures(t.Context(), joined, federation_keyring(), federation_sender); err != nil {
		t.Errorf("an event signed with the old key no longer verifies: %v", err)
	}

	// What it sends now is signed with the new key, and taken.
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(room))
	object.SetKey(sl.String("content"), sl.String("after the key"))
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object}, nil); err != nil {
		t.Fatal(err)
	}
	wait(t, "the message at the other server", func() bool { return len(r.received_of("m.room.message", "@alice:example.com")) == 1 })
	if got := r.received_of("m.room.message", "@alice:example.com")[0]; !strings.Contains(string(got.JSON()), replaced) {
		t.Errorf("sent after the replacement but not signed with the new key: %s", got.JSON())
	}

	if _, err := api_server_key_replace(owner, fn, sl.Tuple{sl.String("other.example")}, nil); err == nil {
		t.Error("a domain that is not one of the server's Matrix domains was given a key")
	}
}

// TestMatrixKeyReplaceRetires: a key whose retirement is recorded is never
// handed to a signer again, since what it signed from that moment is refused
// by every server checking it; and of two replacements at once, each retires
// the key before it, so no key the domain signed with goes unpublished.
func TestMatrixKeyReplaceRetires(t *testing.T) {
	create_matrix_test_env(t)
	db := networks_database()
	for range 20 {
		old := federation_identity_of("example.com").key
		done := make(chan struct{})
		var stale atomic.Int64
		var signer sync.WaitGroup
		signer.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				retired, _ := db.exists("select 1 from retired where domain='example.com' and key=?", string(old))
				if retired && federation_identity_of("example.com").key == old {
					stale.Add(1)
				}
			}
		})
		_, err := federation_key_replace("example.com")
		close(done)
		signer.Wait()
		if err != nil {
			t.Fatal(err)
		}
		if n := stale.Load(); n > 0 {
			t.Fatalf("THE POINT: the key %s was handed to a signer %d times after its retirement was recorded", old, n)
		}
	}

	for range 20 {
		before := federation_identity_of("example.com").key
		var made [2]gomatrixserverlib.KeyID
		var replacing sync.WaitGroup
		for i := range made {
			replacing.Go(func() {
				made[i], _ = federation_key_replace("example.com")
			})
		}
		replacing.Wait()
		current := federation_identity_of("example.com").key
		if current != made[0] && current != made[1] {
			t.Fatalf("the key is %s, made neither by %s nor %s", current, made[0], made[1])
		}
		for _, key := range []gomatrixserverlib.KeyID{before, made[0], made[1]} {
			if key == current {
				continue
			}
			if retired, _ := db.exists("select 1 from retired where domain='example.com' and key=?", string(key)); !retired {
				t.Fatalf("THE POINT: %s was the domain's key and is neither its key now nor retired", key)
			}
		}
	}
}

// TestMatrixNotices: a linked Matrix account is told a notification by the
// server's notices account, on the domain of the user's hosted Matrix account,
// in a room made the first time and kept; a hosted account is no destination,
// a network's accounts are told nothing when no account is named, and someone
// who left the room is told nothing more there, nor invited again.
func TestMatrixNotices(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	// A delivery that fails is queued for another attempt.
	db_open("db/queue.db").exec("create table if not exists pushes (id text primary key, user text not null, account text not null, app text not null default '', category text not null default '', object text not null default '', title text not null default '', body text not null default '', link text not null default '', event text not null default '', attempts integer not null default 0, next_retry integer not null, created integer not null)")
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	bob := r.user("bob")
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', '', ?, '{}', 1, 1, 1)", bob)
	thread := linked_thread(alice)
	app, _ := thread.Local("app").(*App)
	permission_grant(alice, app.id, "accounts/notify")
	fn := sl.NewBuiltin("test", nil)
	notify := func(account string, title string) int64 {
		t.Helper()
		kwargs := linked_kwargs("app", "chat", "category", "message", "object", "c1", "title", title, "body", "A message", "link", "/chat/c1")
		if account != "" {
			kwargs = append(kwargs, sl.Tuple{sl.String("account"), sl.String(account)})
		}
		answer := decoded(t)(api_account_notify(thread, fn, nil, kwargs))
		sent, _ := answer["sent"].(int64)
		return sent
	}
	invitations := func() int {
		r.lock.Lock()
		defer r.lock.Unlock()
		return len(r.invited)
	}

	row, _ := db_user(alice, "user").row("select * from accounts where id='l1'")
	hosted, _ := db_user(alice, "user").row("select * from accounts where id='m1'")
	if !slices.Contains(account_capabilities(row), "notify") || slices.Contains(account_capabilities(hosted), "notify") {
		t.Errorf("notify on the linked account %v, on the hosted one %v", account_capabilities(row), account_capabilities(hosted))
	}

	if sent := notify("l1", "First"); sent != 1 {
		t.Fatalf("sent = %d", sent)
	}
	wait(t, "the invitation from the notices account", func() bool { return invitations() == 1 })
	r.lock.Lock()
	invite := r.invited[0]
	r.lock.Unlock()
	if string(invite.SenderID()) != "@notices:example.com" || *invite.StateKey() != bob {
		t.Errorf("invitation = %s", invite.JSON())
	}
	room := invite.RoomID().String()
	if standin := bridge_standin_of("@notices:example.com"); standin == nil || row_string(standin, "name") != "Mochi" {
		t.Errorf("notices account = %v", standin)
	}

	// Bob takes it; the next notification reaches him in the same room.
	r.lock.Lock()
	r.take(invite)
	r.lock.Unlock()
	matrix_remote_join(t, r, room, bob)
	if sent := notify("l1", "Second"); sent != 1 {
		t.Fatalf("second sent = %d", sent)
	}
	wait(t, "the notification in the room", func() bool { return len(r.received_of("m.room.message", "@notices:example.com")) == 1 })
	got := r.received_of("m.room.message", "@notices:example.com")[0]
	if got.RoomID().String() != room || !strings.Contains(string(got.Content()), `Second\nA message`) || !strings.Contains(string(got.Content()), `"msgtype":"m.text"`) {
		t.Errorf("notification = %s", got.Content())
	}
	if invitations() != 1 {
		t.Errorf("invited again: %d", invitations())
	}

	// No account named: a network's accounts are not among those told.
	if sent := notify("", "Everyone"); sent != 0 {
		t.Errorf("told with no account named = %d", sent)
	}
	if sent := notify("m1", "Hosted"); sent != 0 {
		t.Errorf("told the hosted account = %d", sent)
	}

	// Bob leaves: nothing more, and no new room.
	r.push(t, "leave", r.event(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "leave"}))
	if sent := notify("l1", "After"); sent != 0 {
		t.Errorf("told after leaving = %d", sent)
	}
	if invitations() != 1 {
		t.Errorf("invited again after leaving: %d", invitations())
	}

	// A room this server does not hold, as an export from another names, is
	// made again here.
	db_user_brief(alice, "networks").exec("update notices set room='!elsewhere:other.example' where account='l1'")
	if sent := notify("l1", "Restored"); sent != 1 {
		t.Errorf("THE POINT: told in a room of another server's = %d", sent)
	}
	if invitations() != 2 {
		t.Errorf("not invited to a room made again here: %d", invitations())
	}
}

// TestMatrixNoticesKeepTheirRoom: a user's notices go on in the room made for
// the linked account, from the notices account that made it, once another
// hosted Matrix account comes first, as one a restore brings keeps its older
// creation time, in every room version, the room's id naming no server from
// version 12; and once the user no longer has the account the room was made
// from, a room is made from the one they have.
func TestMatrixNoticesKeepTheirRoom(t *testing.T) {
	for _, version := range []gomatrixserverlib.RoomVersion{"10", "12"} {
		t.Run("v"+string(version), func(t *testing.T) {
			alice, _ := create_matrix_test_env(t)
			rooms_version_default = version
			r := create_matrix_remote(t, version)
			bob := r.user("bob")
			db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', '', ?, '{}', 1, 1, 1)", bob)
			db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
			db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
			db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', '', '@alice:example.net', ?, 2, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.net"}))
			if err := actor_register(alice, "m3", "matrix", "example.net", "alice"); err != nil {
				t.Fatal(err)
			}
			networks_database().exec("update actors set created=created+1 where id='m3'")
			send := func(title string) bool {
				return notices_send(alice, "l1", bob, title, "Hello", "")
			}
			kept := func() string {
				row, _ := db_user_brief(alice, "networks").row("select room from notices where account='l1'")
				return row_string(row, "room")
			}
			senders := func(room string) []string {
				rows, _ := networks_database().rows("select sender from events where room=? and type='m.room.message' order by depth", room)
				var out []string
				for _, row := range rows {
					out = append(out, row_string(row, "sender"))
				}
				return out
			}
			invitation := func(n int) gomatrixserverlib.PDU {
				t.Helper()
				wait(t, "the invitation", func() bool {
					r.lock.Lock()
					defer r.lock.Unlock()
					return len(r.invited) >= n
				})
				r.lock.Lock()
				defer r.lock.Unlock()
				return r.invited[n-1]
			}

			if !send("First") {
				t.Fatal("CONTROL: the first notice did not go")
			}
			room := kept()
			if invite := invitation(1); string(invite.SenderID()) != "@notices:example.com" || invite.RoomID().String() != room || *invite.StateKey() != bob {
				t.Fatalf("CONTROL: the first invitation = %s, want one from @notices:example.com to the kept room %s", invite.JSON(), room)
			}
			if version == "12" && strings.Contains(room, ":") {
				t.Errorf("CONTROL: a version 12 room id names a server: %s", room)
			}

			networks_database().exec("update actors set created=0 where id='m3'")
			if domain := bridge_domain(alice); domain != "example.net" {
				t.Fatalf("CONTROL: the account first now is on %q, not example.net", domain)
			}
			if !send("Second") {
				t.Error("THE POINT: the notice after an older account came did not go")
			}
			if got := kept(); got != room {
				t.Errorf("THE POINT: the notices room after an older account came = %s, want the one kept, %s", got, room)
			}
			if got := senders(room); !slices.Equal(got, []string{"@notices:example.com", "@notices:example.com"}) {
				t.Errorf("THE POINT: the notices in the kept room came from %v, want both from @notices:example.com", got)
			}

			actor_tombstone(alice, "m1", "")
			if !send("Third") {
				t.Fatal("THE POINT: the notice once the account its room was made from went did not go")
			}
			fresh := kept()
			if fresh == room || fresh == "" {
				t.Fatalf("THE POINT: the notices room once the account it was made from went = %q, want a new one", fresh)
			}
			if got := senders(fresh); !slices.Equal(got, []string{"@notices:example.net"}) {
				t.Errorf("THE POINT: the notices in the new room came from %v, want @notices:example.net", got)
			}
			if invite := invitation(2); string(invite.SenderID()) != "@notices:example.net" || invite.RoomID().String() != fresh || *invite.StateKey() != bob {
				t.Errorf("THE POINT: the second invitation = %s, want one from @notices:example.net to %s", invite.JSON(), fresh)
			}
		})
	}
}

// TestMatrixNoticesFromServedDomains: once the domain a user's notices room
// was made from is deleted, the next notice goes in a room made from the
// notices account on the domain of the user's next hosted Matrix account, and
// once no domain of theirs is served, nothing goes; deleting a domain ends
// none of the accounts on it.
func TestMatrixNoticesFromServedDomains(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	bob := r.user("bob")
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', '', ?, '{}', 1, 1, 1)", bob)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', '', '@alice:example.net', ?, 2, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.net"}))
	if err := actor_register(alice, "m3", "matrix", "example.net", "alice"); err != nil {
		t.Fatal(err)
	}
	networks_database().exec("update actors set created=created+1 where id='m3'")
	send := func(title string) bool {
		return notices_send(alice, "l1", bob, title, "Hello", "")
	}
	kept := func() string {
		row, _ := db_user_brief(alice, "networks").row("select room from notices where account='l1'")
		return row_string(row, "room")
	}
	senders := func(room string) []string {
		rows, _ := networks_database().rows("select sender from events where room=? and type='m.room.message' order by depth", room)
		var out []string
		for _, row := range rows {
			out = append(out, row_string(row, "sender"))
		}
		return out
	}
	invitations := func() []gomatrixserverlib.PDU {
		r.lock.Lock()
		defer r.lock.Unlock()
		return slices.Clone(r.invited)
	}
	live := func(id string) bool {
		found, _ := networks_database().exists("select 1 from actors where id=? and deleted=0", id)
		return found
	}

	if !send("First") {
		t.Fatal("CONTROL: the first notice did not go")
	}
	room := kept()
	wait(t, "the first invitation", func() bool { return len(invitations()) == 1 })
	if invite := invitations()[0]; string(invite.SenderID()) != "@notices:example.com" || invite.RoomID().String() != room {
		t.Fatalf("CONTROL: the first invitation = %s, want one from @notices:example.com to %s", invite.JSON(), room)
	}
	if domain := bridge_domain(alice); domain != "example.com" {
		t.Fatalf("CONTROL: bridge_domain = %q, want example.com", domain)
	}

	if err := domain_delete("example.com"); err != nil {
		t.Fatal(err)
	}
	if !live("m1") {
		t.Error("THE POINT: deleting the domain ended the account on it")
	}
	if domain := bridge_domain(alice); domain != "example.net" {
		t.Errorf("THE POINT: bridge_domain once example.com is deleted = %q, want example.net", domain)
	}
	if !send("Second") {
		t.Fatal("THE POINT: the notice once the room's domain was deleted did not go")
	}
	fresh := kept()
	if fresh == room || fresh == "" {
		t.Fatalf("THE POINT: the notices room once its domain was deleted = %q, want a new one", fresh)
	}
	if got := senders(room); !slices.Equal(got, []string{"@notices:example.com"}) {
		t.Errorf("THE POINT: the deleted domain's room was told %v, want only the first notice", got)
	}
	if got := senders(fresh); !slices.Equal(got, []string{"@notices:example.net"}) {
		t.Errorf("THE POINT: the notices in the new room came from %v, want @notices:example.net", got)
	}
	wait(t, "the second invitation", func() bool { return len(invitations()) == 2 })
	if invite := invitations()[1]; string(invite.SenderID()) != "@notices:example.net" || invite.RoomID().String() != fresh {
		t.Errorf("THE POINT: the second invitation = %s, want one from @notices:example.net to %s", invite.JSON(), fresh)
	}

	if err := domain_delete("example.net"); err != nil {
		t.Fatal(err)
	}
	if !live("m1") || !live("m3") {
		t.Error("THE POINT: deleting the domains ended the accounts on them")
	}
	if domain := bridge_domain(alice); domain != "" {
		t.Errorf("THE POINT: bridge_domain with no domain served = %q, want none", domain)
	}
	if send("Third") {
		t.Error("THE POINT: a notice went with no domain of the user's served")
	}
	if got := senders(fresh); !slices.Equal(got, []string{"@notices:example.net"}) {
		t.Errorf("THE POINT: the deleted domain's room was told %v, want only the second notice", got)
	}
	if n := len(invitations()); n != 2 {
		t.Errorf("THE POINT: %d invitations with no domain served, want 2", n)
	}
}

// TestMatrixMediaServedFromTheFile: another server fetching one of this
// server's files is sent it from the descriptor, not from a copy of the whole
// file in memory, twice over as the multipart answer once held it.
func TestMatrixMediaServedFromTheFile(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	saved := cache_dir
	cache_dir = t.TempDir()
	defer func() { cache_dir = saved }()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	video := bytes.Repeat([]byte("abcdefgh"), media_maximum/8-1)
	uploaded := decoded(t)(api_account_upload(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.Bytes(video), sl.String("video/mp4")}, nil))
	address, _ := uploaded["url"].(string)
	id := strings.TrimPrefix(address, "mxc://example.com/")
	request := fclient.NewFederationRequest("GET", r.name, "example.com", "/_matrix/federation/v1/media/download/"+id)
	request.Sign(r.name, r.key, r.private)
	serve := func() {
		built, _ := request.HTTPRequest()
		built.Host, built.URL.Scheme, built.URL.Host, built.Body = "example.com", "http", "example.com", http.NoBody
		d := &discard{header: http.Header{}}
		c, _ := gin.CreateTestContext(d)
		c.Request = built
		federation_route(c)
		if d.code != http.StatusOK || d.size <= int64(len(video)) || d.header.Get("Content-Length") != strconv.FormatInt(d.size, 10) {
			t.Fatalf("a fetch = %d, %d bytes, length %q", d.code, d.size, d.header.Get("Content-Length"))
		}
	}
	serve()
	if allocated := media_allocated(3, serve); allocated > 3<<20 {
		t.Errorf("THE POINT: three fetches of a %d byte file allocated %d bytes", len(video), allocated)
	}
}

// TestMatrixSignalsBounded: another server's read receipt is kept only for an
// event of the room, in its main timeline or a thread that is an event of
// it; its presence only of people sharing a joined room with an account
// here, the text bounded and the people one event is read for too; and a
// presence kept goes once its person shares no joined room with anyone here.
func TestMatrixSignalsBounded(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Bounded", "public")
	matrix_join(t, r, alice, room)
	bob, carol := r.user("bob"), r.user("carol")
	first := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hi"})
	joined := r.event(room, carol, spec.MRoomMember, &carol, map[string]any{"membership": "join"})
	r.push(t, "first", first, joined)

	receipts := func() int {
		row, _ := networks_database().row("select count(*) as count from receipts where room=? and user=?", room, bob)
		return int(row_int(row, "count"))
	}
	read := func(event string, thread string) map[string]any {
		data := map[string]any{"ts": 1}
		if thread != "" {
			data["thread_id"] = thread
		}
		return matrix_edu("m.receipt", map[string]any{room: map[string]any{"m.read": map[string]any{bob: map[string]any{"event_ids": []string{event}, "data": data}}}})
	}
	r.signal(t, "receipts", read("$nothing:"+string(r.name), ""), read(first.EventID(), "$nothing:"+string(r.name)), read(first.EventID(), strings.Repeat("$", 300)))
	if n := receipts(); n != 0 {
		t.Errorf("THE POINT: receipts naming no event of the room, or a thread that is none, kept: %d", n)
	}
	r.signal(t, "kept", read(first.EventID(), "main"), read(first.EventID(), first.EventID()))
	if n := receipts(); n != 2 {
		t.Errorf("CONTROL: receipts in the main timeline and a thread kept = %d, want 2", n)
	}

	presence := func(user string, message string) map[string]any {
		return map[string]any{"user_id": user, "presence": "online", "status_msg": message}
	}
	held := func(user string) map[string]any {
		row, _ := networks_database().row("select message from presences where user=?", user)
		return row
	}
	stranger := r.user("stranger")
	r.signal(t, "presence", matrix_edu("m.presence", map[string]any{"push": []any{presence(bob, strings.Repeat("é", 150)), presence(stranger, "Hello")}}))
	if row := held(stranger); row != nil {
		t.Errorf("THE POINT: the presence of someone sharing no room with anyone here was kept: %v", row)
	}
	if row := held(bob); row == nil || len(row_string(row, "message")) != signals_message_maximum || !utf8.ValidString(row_string(row, "message")) {
		t.Errorf("THE POINT: bob's status text kept as %v, want %d bytes of whole characters", row, signals_message_maximum)
	}
	var crowd []any
	for i := range signals_pushes {
		crowd = append(crowd, presence(r.user(fmt.Sprint("crowd", i)), ""))
	}
	r.signal(t, "crowd", matrix_edu("m.presence", map[string]any{"push": append(crowd, presence(carol, "Late"))}))
	if row := held(carol); row != nil {
		t.Errorf("THE POINT: a presence past the people one event is read for was kept: %v", row)
	}
	r.signal(t, "carol", matrix_edu("m.presence", map[string]any{"push": []any{presence(carol, "Here")}}))
	if row := held(carol); row == nil {
		t.Fatal("CONTROL: carol's presence alone was not kept")
	}

	// Bob leaves: his presence goes. Alice, the last here, leaves: carol's.
	r.push(t, "departure", r.event(room, bob, spec.MRoomMember, &bob, map[string]any{"membership": "leave"}))
	if row := held(bob); row != nil {
		t.Errorf("THE POINT: bob's presence was kept once he shared no room with anyone here: %v", row)
	}
	if row := held(carol); row == nil {
		t.Error("CONTROL: carol's presence went with bob")
	}
	if err := rooms_leave(t.Context(), "@alice:example.com", room); err != nil {
		t.Fatal(err)
	}
	if row := held(carol); row != nil {
		t.Errorf("THE POINT: carol's presence was kept once the last account here left her room: %v", row)
	}
}

// A matrix_stalled client answers a request for the state at an event only
// once let go, as a server answering as slowly as it likes does, or when the
// request is given up.
type matrix_stalled struct {
	fclient.FederationClient
	asked   chan struct{}
	release chan struct{}
}

func (s matrix_stalled) LookupStateIDs(ctx context.Context, origin spec.ServerName, server spec.ServerName, room string, event string) (fclient.RespStateIDs, error) {
	select {
	case s.asked <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return fclient.RespStateIDs{}, ctx.Err()
	}
	return s.FederationClient.LookupStateIDs(ctx, origin, server, room, event)
}

// TestMatrixHistorySlowServer: a room's earlier history is fetched, and what
// checking it needs, with the room not held, so a server answering slowly
// holds up only the history, never what anyone does in the room; and the
// fetching ends at its deadline.
func TestMatrixHistorySlowServer(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Long past", "invite")
	bob := r.user("bob")
	for i := range 3*rooms_history + 10 {
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprint("past ", i)})
	}
	matrix_join(t, r, alice, room)
	saved := federation_client
	// The federation workers read the client as they send what the joins
	// queued (the joined user's presence among it): drained before the
	// client changes, and again before it is put back.
	federation_workers_drain()
	t.Cleanup(func() {
		federation_workers_drain()
		federation_client = saved
	})
	stall := func(asked chan struct{}, release chan struct{}) {
		federation_client = func() fclient.FederationClient { return matrix_stalled{saved(), asked, release} }
	}
	asked, release := make(chan struct{}, 1), make(chan struct{})
	stall(asked, release)
	paged := make(chan bool, 1)
	go func() { paged <- rooms_earlier(context.Background(), room, "@alice:example.com") }()
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the state before the history was never asked for")
	}
	spoken := make(chan error, 1)
	go func() {
		_, err := rooms_message(context.Background(), "m1", "@alice:example.com", room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "meanwhile"}, "")
		spoken <- err
	}()
	select {
	case err := <-spoken:
		if err != nil {
			t.Errorf("alice's message = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("THE POINT: alice could not speak in the room while its history was fetched from a slow server")
		defer func() { <-spoken }()
	}
	close(release)
	select {
	case fetched := <-paged:
		if !fetched {
			t.Error("CONTROL: the history was not fetched once the server answered")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the history was never fetched")
	}

	// A server that never answers: the fetching ends at its deadline.
	saved_deadline := rooms_history_deadline
	rooms_history_deadline = 300 * time.Millisecond
	t.Cleanup(func() { rooms_history_deadline = saved_deadline })
	never := make(chan struct{})
	defer close(never)
	stall(make(chan struct{}, 1), never)
	ended := make(chan bool, 1)
	go func() { ended <- rooms_earlier(context.Background(), room, "@alice:example.com") }()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: fetching history from a server that never answers did not end at its deadline")
	}
}

// TestMatrixRedactionFirst: a redaction that arrives before the event it
// names is applied once the event arrives, which is kept redacted and told
// to no one's app.
func TestMatrixRedactionFirst(t *testing.T) {
	alice, log := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV11)
	room := r.room("Late", "invite")
	matrix_join(t, r, alice, room)
	bob := r.user("bob")
	r.lock.Lock()
	prevs, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	target := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "soon gone"}, prevs, state)
	redaction := r.build(room, bob, spec.MRoomRedaction, nil, map[string]any{"redacts": target.EventID()}, prevs, state)
	r.events[target.EventID()], r.events[redaction.EventID()] = target, redaction
	r.lock.Unlock()
	if result, _ := r.push(t, "redaction", redaction)[redaction.EventID()].(map[string]any); result["error"] != nil || !rooms_known(redaction.EventID()) || rooms_event(target.EventID()) != nil {
		t.Fatalf("CONTROL: the redaction sent first = %v, target held %v", result, rooms_event(target.EventID()) != nil)
	}
	if result, _ := r.push(t, "target", target)[target.EventID()].(map[string]any); result["error"] != nil || !rooms_known(target.EventID()) {
		t.Fatalf("CONTROL: the target sent later = %v", result)
	}
	if stored := rooms_event(target.EventID()); stored == nil || !stored.Redacted() || strings.Contains(string(stored.JSON()), "soon gone") {
		t.Errorf("THE POINT: the event a redaction named before it came is held as %v", stored)
	}
	time.Sleep(100 * time.Millisecond)
	if told := log.matching(func(e map[string]any) bool {
		return e["kind"] != "delete" && (e["body"] == "soon gone" || e["id"] == target.EventID())
	}); len(told) > 0 {
		t.Errorf("THE POINT: the app was told what a redaction named before it came: %v", told)
	}
}
