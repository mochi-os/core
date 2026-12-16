// Mochi server: Bluesky's index
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Reading a followed account needs no central service, but notifications,
// reply threads, custom feeds, lists and search need an index of the whole
// network, and Mochi forwards those requests to Bluesky's (decision 22 of the
// federation plan) rather than indexing the network itself. A hosted account
// speaks to the index as itself: each request carries a short-lived token
// signed with the account's key, naming the index and the method, as the
// protocol has a data server mint for its clients. The labellers named on the
// request - Bluesky's own moderation service, the owner's and the user's -
// have their labels come back on the posts and people read.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// bluesky_appview is the index requests are forwarded to, and its identifier,
// which the token names; a development setting points them at one on this
// machine.
var bluesky_appview = "https://api.bsky.app"
var bluesky_appview_did = "did:web:api.bsky.app"

// bluesky_labelers are the labellers every request names: Bluesky's own
// moderation service, whose labels its own app applies.
var bluesky_labelers = []string{"did:plc:ar7c4by46qjdydhdevvrndac"}

// appview_token_lifetime bounds a token: one request's worth.
const appview_token_lifetime = 60

// atproto_token mints the token a hosted account presents to another service:
// a JWT signed with the account's signing key, naming the account, the service
// and the method, good until expires. A token for no method names none. An
// account taken down speaks to no service, so none is minted for it, however
// the request came: through its clients (xrpc.go) or an app's.
func atproto_token(user *User, row map[string]any, audience string, method string, expires int64) (string, error) {
	if atproto_down(row) {
		return "", atproto_takendown
	}
	id, _ := row["id"].(string)
	did := atproto_did(row)
	key := keypair_get(user, id, key_signing)
	if did == "" || key == nil {
		return "", fmt.Errorf("account has no identity")
	}
	encode := func(v map[string]any) string {
		return base64.RawURLEncoding.EncodeToString([]byte(json_encode(v)))
	}
	claims := map[string]any{"iss": did, "aud": audience, "exp": expires, "iat": now(), "jti": uid()}
	if method != "" {
		claims["lxm"] = method
	}
	data := encode(map[string]any{"typ": "JWT", "alg": "ES256"}) + "." + encode(claims)
	signature, err := key_sign_p256(key.Private, []byte(data))
	if err != nil {
		return "", err
	}
	return data + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

// appview_labelers is the header naming the labellers whose labels a request
// wants: Bluesky's own, the owner's setting and the account's own list.
func appview_labelers(row map[string]any) string {
	seen := map[string]bool{}
	var out []string
	add := func(did string) {
		did = strings.TrimSpace(did)
		if did != "" && strings.HasPrefix(did, "did:") && !seen[did] {
			seen[did] = true
			out = append(out, did)
		}
	}
	for _, did := range bluesky_labelers {
		add(did)
	}
	for _, did := range strings.Split(setting_effective("labelers"), ",") {
		add(did)
	}
	for _, did := range object_strings(account_data(row)["labelers"]) {
		add(did)
	}
	return strings.Join(out, ", ")
}

// appview_request sends one request to the index as a hosted account: a
// query by GET with its parameters, a procedure by POST with a JSON body. The
// index is reached as any other host is, under the bluesky setting, the host
// policy and the limiter.
func appview_request(ctx context.Context, user *User, row map[string]any, method string, nsid string, query map[string]string, body any) (int, []byte, error) {
	token, err := atproto_token(user, row, bluesky_appview_did, nsid, now()+appview_token_lifetime)
	if err != nil {
		return 0, nil, err
	}
	address := strings.TrimSuffix(bluesky_appview, "/") + "/xrpc/" + nsid
	if len(query) > 0 {
		values := url.Values{}
		for key, value := range query {
			values.Set(key, value)
		}
		address += "?" + values.Encode()
	}
	var reader *bytes.Reader
	if body != nil {
		reader = bytes.NewReader([]byte(json_encode(body)))
	} else {
		reader = bytes.NewReader(nil)
	}
	ctx, cancel := context.WithTimeout(ctx, network_timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, address, reader)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Atproto-Accept-Labelers", appview_labelers(row))
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	id, _ := row["id"].(string)
	response, err := network_send(ctx, user, "bluesky", strings.ToLower(request.URL.Hostname())+"|"+id, request, 3)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	data, err := read_limited(response.Body, linked_body_maximum)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, data, nil
}

// appview_page reads one page of a feed query from the index: the items under
// field and the cursor.
func appview_page(ctx context.Context, user *User, row map[string]any, nsid string, query map[string]string, field string, cursor string, limit int) (*linked_page, error) {
	if limit > 100 {
		limit = 100
	}
	query["limit"] = strconv.Itoa(limit)
	if cursor != "" {
		query["cursor"] = cursor
	}
	status, body, err := appview_request(ctx, user, row, "GET", nsid, query, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	var answer map[string]any
	if err := json_decode(body, &answer); err != nil {
		return nil, err
	}
	items, _ := answer[field].([]any)
	page := &linked_page{Items: items}
	if len(items) > 0 {
		page.Cursor, _ = answer["cursor"].(string)
	}
	return page, nil
}

// appview_forward sends an app's own request through a hosted account: the
// index's methods go to the index; the account's own repository is this
// server's, which the app reads through mochi.account.posts and the engine.
func appview_forward(ctx context.Context, user *User, row map[string]any, method string, nsid string, query map[string]string, body any) (map[string]any, error) {
	if strings.Contains(nsid, "/") {
		return nil, fmt.Errorf("the path is an XRPC method name")
	}
	if !strings.HasPrefix(nsid, "app.bsky.") && !strings.HasPrefix(nsid, "chat.bsky.") {
		return nil, fmt.Errorf("%s is not forwarded to the index", nsid)
	}
	status, data, err := appview_request(ctx, user, row, method, nsid, query, body)
	if err != nil {
		return nil, err
	}
	return map[string]any{"status": status, "data": linked_decode(data)}, nil
}

// atproto_mute mutes or unmutes a person for a hosted account at the index,
// which keeps mutes for the account: they are private, not records.
func atproto_mute(ctx context.Context, user *User, row map[string]any, did string, on bool) error {
	method := "app.bsky.graph.muteActor"
	if !on {
		method = "app.bsky.graph.unmuteActor"
	}
	status, body, err := appview_request(ctx, user, row, "POST", method, nil, map[string]any{"actor": did})
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return linked_failure(status, body)
	}
	return nil
}

// An atproto_relay_answer is the relay's answer and when it was read, never
// changed once kept.
type atproto_relay_answer struct {
	when   time.Time
	answer map[string]any
}

// atproto_relay_cache keeps the relay's last answer for each host for a few
// minutes, for any number of requests reading it at once.
var atproto_relay_cache sync.Map

// atproto_relays is this server's standing with the relay for each host it
// keeps Bluesky repositories on, for the owner's Status page: one entry for
// each domain with an active account (atproto_active), as the relay knows
// it (atproto_host), in the order of their hosts.
func atproto_relays(ctx context.Context) []map[string]any {
	seen := map[string]bool{}
	var hosts []string
	for _, a := range atproto_active() {
		if host := atproto_host(a.domain); host != "" && !seen[host] {
			seen[host] = true
			hosts = append(hosts, host)
		}
	}
	slices.Sort(hosts)
	return atproto_relay_statuses(ctx, hosts)
}

// atproto_relay_timeout bounds a look at the relay's standing: one host's, and
// the Status page's for every host together.
const atproto_relay_timeout = 10 * time.Second

// atproto_relay_workers is how many hosts the Status page asks the relay about
// at once, so a server with many hosted domains does not open a request for
// each together.
const atproto_relay_workers = 8

// atproto_relay_slow is why a look at the relay ends when the relay takes
// longer than atproto_relay_timeout: an answer of its own, kept as unknown. A
// look ended because its caller went says nothing of the relay, and is not
// kept.
var atproto_relay_slow = errors.New("the relay did not answer in time")

// atproto_relay_statuses is each host's standing with the relay, in the hosts'
// order: a slow relay costs the page atproto_relay_timeout once, not once a
// host, as the hosts it has no answer kept for are asked at once, a few at a
// time, under one deadline.
func atproto_relay_statuses(ctx context.Context, hosts []string) []map[string]any {
	ctx, cancel := context.WithTimeoutCause(ctx, atproto_relay_timeout, atproto_relay_slow)
	defer cancel()
	answers := make([]map[string]any, len(hosts))
	slots := make(chan struct{}, atproto_relay_workers)
	var wait sync.WaitGroup
	for i, host := range hosts {
		wait.Add(1)
		go func() {
			defer wait.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			guard("Bluesky relay standing", nil, func() {
				answers[i] = atproto_relay_status(ctx, host)
			})
		}()
	}
	wait.Wait()
	out := []map[string]any{}
	for _, answer := range answers {
		if answer != nil {
			out = append(out, answer)
		}
	}
	return out
}

// atproto_relay_status is a host's standing with the relay: whether the
// relay follows it, how many accounts it admits and how many it counts, read
// at most every few minutes. Each caller has its own copy of the answer. A
// look whose caller went before the relay answered is not kept, so the next
// one asks again rather than show unknown for five minutes.
func atproto_relay_status(ctx context.Context, host string) map[string]any {
	if value, found := atproto_relay_cache.Load(host); found {
		if held := value.(*atproto_relay_answer); time.Since(held.when) < 5*time.Minute {
			return maps.Clone(held.answer)
		}
	}
	ctx, cancel := context.WithTimeoutCause(ctx, atproto_relay_timeout, atproto_relay_slow)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, "GET", strings.TrimSuffix(bluesky_relay, "/")+"/xrpc/com.atproto.sync.getHostStatus?hostname="+url.QueryEscape(host), nil)
	if err != nil {
		return nil
	}
	request.Header.Set("Accept", "application/json")
	answer := map[string]any{"host": host, "status": "unknown"}
	if response, err := network_request(ctx, nil, "", request, 0); err == nil {
		defer response.Body.Close()
		var status struct {
			Status       string `json:"status"`
			AccountCount int64  `json:"accountCount"`
			AccountLimit int64  `json:"accountLimit"`
			Seq          int64  `json:"seq"`
			Error        string `json:"error"`
		}
		if data, err := read_limited(response.Body, 64<<10); err == nil && json.Unmarshal(data, &status) == nil {
			switch {
			case response.StatusCode == 200 && status.Status != "":
				answer["status"] = status.Status
				answer["accounts"] = status.AccountCount
				answer["limit"] = status.AccountLimit
				answer["sequence"] = status.Seq
			case status.Error != "":
				answer["status"] = status.Error
			}
		}
	}
	if answer["status"] == "unknown" && ctx.Err() != nil && !errors.Is(context.Cause(ctx), atproto_relay_slow) {
		return answer
	}
	atproto_relay_cache.Store(host, &atproto_relay_answer{when: time.Now(), answer: answer})
	return maps.Clone(answer)
}
