// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Mastodon client
//
// A linked Mastodon account. Mochi registers itself as an application on the
// user's server, once per server, and runs that server's OAuth consent; the
// token lands on the account and every request after carries it. The
// functions an app calls map onto the server's REST interface: statuses for
// posting, with the idempotency key the server honours, the home timeline
// and the account's own statuses for reading, notifications, and media for
// uploads. The server's limits are read from its instance document when the
// account is linked and refreshed daily (decision 24). While the account is
// linked the manager holds the server's stream of its direct messages, and
// what it carries reaches chat as conversation events (conversations.go).

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"nhooyr.io/websocket"
)

// mastodon_scopes is what Mochi asks a server for: reading and writing as the
// account.
const mastodon_scopes = "read write"

// mastodon_host_re is the shape of a server name a user types, with a port
// where a test server has one.
var mastodon_host_re = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+(:[0-9]+)?$`)

// mastodon_host reads the server a user named, as a host: with any scheme or
// path they pasted removed, or from the handle of an account on it.
func mastodon_host(server string) (string, error) {
	server = strings.ToLower(strings.TrimSpace(server))
	server = strings.TrimPrefix(strings.TrimPrefix(server, "https://"), "http://")
	if i := strings.IndexAny(server, "/?#"); i >= 0 {
		server = server[:i]
	}
	if i := strings.LastIndex(server, "@"); i >= 0 {
		server = server[i+1:]
	}
	if !mastodon_host_re.MatchString(server) {
		return "", fmt.Errorf("invalid server")
	}
	return server, nil
}

// mastodon_registrations_maximum bounds the registrations kept on one server.
// There is one a redirect (oauth_redirect): the public URL, each domain the
// server serves by a row of its own, and the loopback names a development
// instance is reached by. A server that takes up every name it is reached by
// as a domain ([development] registration) can have more domains than this,
// so past it the least recently used goes (mastodon_clients_trim), and a
// sign-in on the domain it was for registers anew.
const mastodon_registrations_maximum = 64

// mastodon_client is Mochi's registration on a server for a redirect, made on
// first use and kept in networks.db for every user. The server checks the
// redirect against the registration, so each redirect - the public URL and
// each domain the server serves (oauth_redirect) - has its own, and a
// ceremony begun on one domain never replaces the registration a ceremony
// under way on another is to complete with. Each use marks it used, which
// keeps it among the mastodon_registrations_maximum kept on one server.
func mastodon_client(ctx context.Context, user *User, host string, redirect string) (string, string, error) {
	db := db_open("db/networks.db")
	row, err := db.row("select id, secret from clients where host=? and network='mastodon' and redirect=?", host, redirect)
	if err != nil {
		return "", "", &linked_fault{err}
	}
	if row != nil {
		db.exec("update clients set used=? where host=? and network='mastodon' and redirect=?", now(), host, redirect)
		return row_string(row, "id"), row_string(row, "secret"), nil
	}
	l := &linked{user: user, id: "", kind: "", data: map[string]any{}}
	var answer struct {
		ID     string `json:"client_id"`
		Secret string `json:"client_secret"`
	}
	status, body, err := l.form(ctx, network_scheme+host+"/api/v1/apps", url.Values{
		"client_name":   {"Mochi"},
		"redirect_uris": {redirect},
		"scopes":        {mastodon_scopes},
		"website":       {"https://mochi-os.org"},
	}, &answer)
	if err != nil {
		return "", "", err
	}
	if status < 200 || status > 299 || answer.ID == "" || answer.Secret == "" {
		return "", "", fmt.Errorf("the server did not register Mochi: %v", linked_failure(status, body))
	}
	db.exec("insert into clients (host, network, redirect, id, secret, created, used) values (?, 'mastodon', ?, ?, ?, ?, ?) on conflict(host, network, redirect) do update set id=excluded.id, secret=excluded.secret, created=excluded.created, used=excluded.used", host, redirect, answer.ID, answer.Secret, now(), now())
	mastodon_clients_trim(db, host)
	return answer.ID, answer.Secret, nil
}

// mastodon_uncited is the condition of a registration no linked account's
// token was issued by (mastodon_issued), which alone the trim may delete: a
// cited one's secret is what revokes that token at unlink (mastodon_unlink).
const mastodon_uncited = "not exists (select 1 from linked where linked.host=clients.host and linked.network=clients.network and linked.client=clients.id)"

// mastodon_clients_trim keeps no more than mastodon_registrations_maximum
// registrations no linked account cites on a server: those for a redirect
// oauth_redirect no longer builds (oauth_built) go, then the least recently
// used past the bound, so a registration is never refused for the room older
// ones take. A cited one stays until its account is unlinked.
func mastodon_clients_trim(db *DB, host string) {
	rows, err := db.rows("select redirect from clients where host=? and network='mastodon'", host)
	if err != nil {
		warn("Mastodon registrations on %s not read: %v", host, err)
		return
	}
	for _, row := range rows {
		if redirect := row_string(row, "redirect"); !oauth_built("mastodon", redirect) {
			db.exec("delete from clients where host=? and network='mastodon' and redirect=? and "+mastodon_uncited, host, redirect)
		}
	}
	db.exec("delete from clients where host=? and network='mastodon' and "+mastodon_uncited+" and redirect not in (select redirect from clients where host=? and network='mastodon' and "+mastodon_uncited+" order by used desc, created desc limit ?)", host, host, mastodon_registrations_maximum)
}

// mastodon_issued records which registration issued a newly linked account's
// token, so the trim keeps its secret for as long as the account may need it
// to revoke the token (mastodon_unlink).
func mastodon_issued(user *User, account string, data map[string]any) {
	client, _ := data["client"].(string)
	server, _ := data["server"].(string)
	if user == nil || account == "" || client == "" || server == "" {
		return
	}
	db_open("db/networks.db").exec("insert into linked (user, account, host, network, client) values (?, ?, ?, 'mastodon', ?) on conflict(user, account) do update set host=excluded.host, network=excluded.network, client=excluded.client", user.UID, account, server, client)
}

// mastodon_unlink ends a linked account's token on its server with the
// registration that issued it, best effort, and lets the trim have that
// registration again. An account linked before its registration was recorded
// names none, and its token is left to the user to end on the server.
func mastodon_unlink(ctx context.Context, l *linked) {
	mastodon_revoke(ctx, l.user, l.get("server"), l.get("client"), l.get("token"))
	db_open("db/networks.db").exec("delete from linked where user=? and account=?", l.user.UID, l.id)
}

// mastodon_prepare readies a link ceremony: the server is checked against the
// host policy, Mochi is registered on it, and the consent URL is set.
func mastodon_prepare(ctx context.Context, user *User, st *oauth_state, server string) error {
	host, err := mastodon_host(server)
	if err != nil {
		return err
	}
	if err := host_allowed(user, "", host); err != nil {
		return err
	}
	client, _, err := mastodon_client(ctx, user, host, st.Redirect)
	if err != nil {
		return err
	}
	st.Server = host
	st.Client = client
	st.Consent = network_scheme + host + "/oauth/authorize?" + url.Values{
		"response_type":         {"code"},
		"client_id":             {client},
		"redirect_uri":          {st.Redirect},
		"scope":                 {mastodon_scopes},
		"state":                 {st.State},
		"code_challenge":        {oauth_challenge(st.Verifier)},
		"code_challenge_method": {"S256"},
	}.Encode()
	return nil
}

// mastodon_callback completes a link: the code is exchanged for the token,
// the account and its server's limits are read, and what to store is
// answered.
func mastodon_callback(ctx context.Context, user *User, st *oauth_state, code string) (*linked_profile, map[string]any, error) {
	host := st.Server
	row, _ := db_open("db/networks.db").row("select id, secret from clients where host=? and network='mastodon' and redirect=?", host, st.Redirect)
	if row == nil || row_string(row, "id") != st.Client {
		return nil, nil, fmt.Errorf("no registration on %s", host)
	}
	l := &linked{user: user, kind: "mastodon", data: map[string]any{"server": host}}
	var token struct {
		Token string `json:"access_token"`
		Scope string `json:"scope"`
	}
	status, body, err := l.form(ctx, network_scheme+host+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"client_id":     {st.Client},
		"client_secret": {row_string(row, "secret")},
		"redirect_uri":  {st.Redirect},
		"scope":         {mastodon_scopes},
		"code_verifier": {st.Verifier},
	}, &token)
	if err != nil {
		return nil, nil, err
	}
	if status < 200 || status > 299 || token.Token == "" {
		return nil, nil, fmt.Errorf("the token exchange failed: %v", linked_failure(status, body))
	}
	l.data["token"] = token.Token
	l.data["client"] = st.Client
	l.data["scopes"] = strings.Fields(token.Scope)
	profile, err := mastodon_profile(ctx, l)
	if err != nil {
		return nil, nil, err
	}
	l.data["limits"] = mastodon_limits(ctx, l)
	l.data["refreshed"] = now()
	return profile, l.data, nil
}

// mastodon_revoke ends an access token on its server, best effort, with the
// registration it was issued to.
func mastodon_revoke(ctx context.Context, user *User, host string, client string, token string) {
	mastodon_token_revoke(ctx, user, host, client, mastodon_secret(host, client), token)
}

// mastodon_secret is the secret of Mochi's registration on a server, or
// empty where none is held.
func mastodon_secret(host string, client string) string {
	if host == "" {
		return ""
	}
	row, _ := db_open("db/networks.db").row("select secret from clients where host=? and network='mastodon' and id=?", host, client)
	return row_string(row, "secret")
}

// mastodon_token_revoke is mastodon_revoke with the registration's secret
// read beforehand, for a revocation the trim could otherwise overtake
// (linked_supersede). A token not ended is noted for the operator.
func mastodon_token_revoke(ctx context.Context, user *User, host string, client string, secret string, token string) {
	if host == "" || token == "" {
		return
	}
	if secret == "" {
		info("Mastodon token for user %s on %s not revoked: no registration with the server is held", user.UID, host)
		return
	}
	l := &linked{user: user, kind: "mastodon", data: map[string]any{"server": host}}
	status, body, err := l.form(ctx, network_scheme+host+"/oauth/revoke", url.Values{
		"client_id":     {client},
		"client_secret": {secret},
		"token":         {token},
	}, nil)
	if err == nil && (status < 200 || status > 299) {
		err = linked_failure(status, body)
	}
	if err != nil {
		info("Mastodon token for user %s on %s not revoked: %v", user.UID, host, err)
	}
}

// mastodon_address is the account's address, @user@host.
func mastodon_address(acct string, host string) string {
	acct = strings.TrimPrefix(acct, "@")
	if !strings.Contains(acct, "@") {
		acct += "@" + host
	}
	return "@" + acct
}

// linked_owned reports whether an account's address lies on the server, the
// host Mochi reached it at: a server a linked account is on may name only an
// account of its own.
func linked_owned(address string, server string) bool {
	u, err := url.Parse(address)
	return err == nil && server != "" && (u.Scheme == "https" || u.Scheme == "http") && strings.EqualFold(u.Host, server)
}

// mastodon_profile reads the account behind the token.
func mastodon_profile(ctx context.Context, l *linked) (*linked_profile, error) {
	var account struct {
		ID     string `json:"id"`
		Acct   string `json:"acct"`
		Name   string `json:"display_name"`
		URL    string `json:"url"`
		Avatar string `json:"avatar"`
	}
	status, body, err := l.json(ctx, "GET", network_scheme+l.get("server")+"/api/v1/accounts/verify_credentials", nil, &account)
	if err != nil {
		return nil, err
	}
	if status == 401 || status == 403 {
		return nil, linked_signed_out
	}
	if status < 200 || status > 299 || account.URL == "" {
		return nil, fmt.Errorf("the account could not be read: %v", linked_failure(status, body))
	}
	// The account's address is its identity here, the one a sign-in with it is
	// known by, so a server may name only an account of its own: one naming
	// an account elsewhere would sign in as whoever that account belongs to.
	if !linked_owned(account.URL, l.get("server")) {
		return nil, fmt.Errorf("the server named an account on another server: %s", account.URL)
	}
	l.set("account", account.ID)
	if account.Name == "" {
		account.Name = account.Acct
	}
	return &linked_profile{
		ID:      account.URL,
		Address: mastodon_address(account.Acct, l.get("server")),
		Name:    account.Name,
		Avatar:  account.Avatar,
		URL:     account.URL,
		Server:  l.get("server"),
	}, nil
}

// mastodon_limits reads the server's limits for a post: characters,
// attachments and their sizes and types, and the length of alternative text.
// A server that does not answer leaves them unknown, and the app applies
// Mastodon's defaults.
func mastodon_limits(ctx context.Context, l *linked) map[string]any {
	var instance struct {
		Configuration struct {
			Statuses struct {
				Characters  int `json:"max_characters"`
				Attachments int `json:"max_media_attachments"`
			} `json:"statuses"`
			Media struct {
				Types       []string `json:"supported_mime_types"`
				Image       int64    `json:"image_size_limit"`
				Video       int64    `json:"video_size_limit"`
				Description int      `json:"description_limit"`
			} `json:"media_attachments"`
		} `json:"configuration"`
	}
	status, _, err := l.json(ctx, "GET", network_scheme+l.get("server")+"/api/v2/instance", nil, &instance)
	if err != nil || status != 200 {
		return nil
	}
	s, m := instance.Configuration.Statuses, instance.Configuration.Media
	if s.Characters == 0 {
		return nil
	}
	return map[string]any{
		"characters":  s.Characters,
		"attachments": s.Attachments,
		"image":       m.Image,
		"video":       m.Video,
		"types":       m.Types,
		"description": m.Description,
	}
}

// mastodon_api is the address of a path under the server's /api/.
func mastodon_api(l *linked, path string, query map[string]string) string {
	address := network_base(l.get("server")) + "/api/" + path
	if len(query) > 0 {
		values := url.Values{}
		for key, value := range query {
			values.Set(key, value)
		}
		address += "?" + values.Encode()
	}
	return address
}

// mastodon_result shapes a status for an app: its id and page, and the status
// as the server answered it.
func mastodon_result(status map[string]any) map[string]any {
	id, _ := status["id"].(string)
	page, _ := status["url"].(string)
	return map[string]any{"id": id, "url": page, "data": status}
}

// mastodon_create posts a status: the object is the status form (status,
// media_ids, visibility, spoiler_text, language, in_reply_to_id, poll), sent
// with the key as the idempotency key.
func mastodon_create(ctx context.Context, l *linked, object map[string]any, key string) (map[string]any, error) {
	headers := map[string]string{"Content-Type": "application/json"}
	if key != "" {
		headers["Idempotency-Key"] = key
	}
	status, body, _, err := l.request(ctx, "POST", mastodon_api(l, "v1/statuses", nil), headers, []byte(json_encode(object)))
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
	return mastodon_result(answer), nil
}

// mastodon_update edits a status.
func mastodon_update(ctx context.Context, l *linked, id string, object map[string]any) (map[string]any, error) {
	var answer map[string]any
	status, body, err := l.json(ctx, "PUT", mastodon_api(l, "v1/statuses/"+url.PathEscape(id), nil), object, &answer)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	return mastodon_result(answer), nil
}

// mastodon_delete deletes a status. One already gone is deleted.
func mastodon_delete(ctx context.Context, l *linked, id string) error {
	status, body, err := l.json(ctx, "DELETE", mastodon_api(l, "v1/statuses/"+url.PathEscape(id), nil), nil, nil)
	if err != nil {
		return err
	}
	if status == 404 || (status >= 200 && status <= 299) {
		return nil
	}
	return linked_failure(status, body)
}

// mastodon_page reads one page of a list endpoint: the items, and the next
// page's max_id from the Link header, or the last item's id, or nothing.
func mastodon_page(ctx context.Context, l *linked, path string, query map[string]string, cursor string, limit int, maximum int) (*linked_page, error) {
	if limit > maximum {
		limit = maximum
	}
	query["limit"] = strconv.Itoa(limit)
	if cursor != "" {
		query["max_id"] = cursor
	}
	status, body, header, err := l.request(ctx, "GET", mastodon_api(l, path, query), nil, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	var items []any
	if err := json_decode(body, &items); err != nil {
		return nil, err
	}
	page := &linked_page{Items: items}
	if len(items) > 0 {
		for _, link := range strings.Split(header.Get("Link"), ",") {
			if strings.Contains(link, `rel="next"`) {
				if i := strings.Index(link, "max_id="); i >= 0 {
					page.Cursor = strings.TrimRight(link[i+7:], ">; ")
					if j := strings.IndexAny(page.Cursor, "&>"); j >= 0 {
						page.Cursor = page.Cursor[:j]
					}
				}
			}
		}
		if page.Cursor == "" {
			if last, ok := items[len(items)-1].(map[string]any); ok {
				page.Cursor, _ = last["id"].(string)
			}
		}
	}
	return page, nil
}

// mastodon_timeline reads the home timeline.
func mastodon_timeline(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	return mastodon_page(ctx, l, "v1/timelines/home", map[string]string{}, cursor, limit, 40)
}

// mastodon_posts reads the account's own statuses, replies included.
func mastodon_posts(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	account := l.get("account")
	if account == "" {
		if _, err := mastodon_profile(ctx, l); err != nil {
			return nil, err
		}
		account = l.get("account")
		l.save()
	}
	return mastodon_page(ctx, l, "v1/accounts/"+url.PathEscape(account)+"/statuses", map[string]string{"exclude_reblogs": "true"}, cursor, limit, 40)
}

// mastodon_notifications reads the account's notifications.
func mastodon_notifications(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	return mastodon_page(ctx, l, "v1/notifications", map[string]string{}, cursor, limit, 30)
}

// mastodon_upload_wait is how long an upload is given to be processed before
// its reference is answered anyway. A variable so tests can lower it.
var mastodon_upload_wait = 15 * time.Second

// mastodon_upload uploads a file as a media attachment with its alternative
// text, waiting a while for the server to process it, since a status cannot
// carry an attachment still processing.
func mastodon_upload(ctx context.Context, l *linked, content []byte, kind string, name string, description string) (map[string]any, error) {
	var media map[string]any
	status, body, err := l.multipart(ctx, mastodon_api(l, "v2/media", nil), "file", name, kind, content, map[string]string{"description": description}, &media)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	id, _ := media["id"].(string)
	deadline := time.Now().Add(mastodon_upload_wait)
	for (status == 202 || status == 206) && id != "" && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		var processed map[string]any
		status, _, err = l.json(ctx, "GET", mastodon_api(l, "v1/media/"+url.PathEscape(id), nil), nil, &processed)
		if err != nil {
			return nil, err
		}
		if status == 200 {
			media = processed
		}
	}
	page, _ := media["url"].(string)
	return map[string]any{"id": id, "url": page, "data": media}, nil
}

// mastodon_limits_age is how old a linked Mastodon account's record of its
// server's limits may grow before they are read again.
var mastodon_limits_age = 24 * time.Hour

// mastodon_refresh_limits reads the account's server's limits again where
// they are older than mastodon_limits_age.
func mastodon_refresh_limits(ctx context.Context, l *linked) {
	if time.Since(time.Unix(as_int64(l.value("refreshed")), 0)) < mastodon_limits_age {
		return
	}
	limits := mastodon_limits(ctx, l)
	if ctx.Err() != nil {
		// Cut short (the stream ended): nothing was learnt.
		return
	}
	if limits != nil {
		l.set("limits", limits)
	}
	l.set("refreshed", now())
	l.save()
}

// mastodon_limits_kept keeps the account's record of its server's limits
// fresh while its stream is up: read at once where it is old, then again as
// it ages. It is the account's own session that does it, so a server with
// many users reads nothing for an account with no session running, and no
// timer walks every user to find the ones due.
func mastodon_limits_kept(ctx context.Context, l *linked) {
	for {
		read, cancel := context.WithTimeout(ctx, linked_timeout)
		mastodon_refresh_limits(read, l)
		cancel()
		wait := time.Until(time.Unix(as_int64(l.value("refreshed")), 0).Add(mastodon_limits_age))
		select {
		case <-ctx.Done():
			return
		case <-time.After(max(wait, mastodon_limits_age/24)):
		}
	}
}

// === Direct messages ===
//
// A direct message reaches a Mastodon account as a status with direct
// visibility. The session holds the server's stream - the account's own,
// with its notifications and deletions, and the stream of its conversations
// where the server has one - and on each connection first reads the latest
// conversations, so that what came while it was away, and on the first
// connection the conversations the account already has, are not missed. Each
// status reaches chat as a message of the conversation among its people; an
// edit and a deletion follow it.

// mastodon_conversations is how many conversations a connection reads first,
// and mastodon_context how many earlier messages of each.
const (
	mastodon_conversations = 20
	mastodon_context       = 40
)

// mastodon_run is the account's stream. It returns when the stream ends, to
// be run again, or with linked_signed_out when the server refuses the token.
func mastodon_run(ctx context.Context, l *linked, s *linked_session) error {
	ctx = linked_session_context(ctx)
	address, err := mastodon_stream_address(ctx, l)
	if err != nil {
		return err
	}
	target, _ := url.Parse(strings.Replace(strings.Replace(address, "wss://", "https://", 1), "ws://", "http://", 1))
	if err := network_target(l.user, "", target); err != nil {
		return err
	}
	dial, cancel := context.WithTimeout(ctx, linked_timeout)
	conn, response, err := websocket.Dial(dial, address+"/api/v1/streaming?stream=user", &websocket.DialOptions{
		HTTPClient:   &http.Client{Transport: url_transport},
		Subprotocols: []string{l.get("token")},
	})
	cancel()
	if err != nil {
		if response != nil && (response.StatusCode == 401 || response.StatusCode == 403) {
			return linked_signed_out
		}
		if response != nil && response.StatusCode != http.StatusSwitchingProtocols {
			return &linked_answer{status: response.StatusCode, message: err.Error()}
		}
		return fmt.Errorf("the stream could not be opened: %w", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	conn.SetReadLimit(linked_body_maximum)
	// The conversations stream, where the server keeps one; a server that does
	// not still sends direct messages to the account as mentions.
	conn.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"direct"}`))
	s.connected.Store(true)
	s.outage.Store(nil)
	// The limits are kept for as long as this stream is up, and no longer.
	kept, stop := context.WithCancel(ctx)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		mastodon_limits_kept(kept, l)
	}()
	defer func() {
		stop()
		<-finished
	}()
	mastodon_catchup(ctx, l)
	for {
		kind, data, err := conn.Read(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: %v", linked_closed, err)
		}
		if kind != websocket.MessageText {
			continue
		}
		events := mastodon_stream_event(l, data)
		if len(events) == 0 {
			continue
		}
		linked_inbound(l.user, l.id, "mastodon", events)
		if created := as_int64(events[0]["created"]); created > as_int64(l.value("position")) {
			l.store("position", created)
		}
	}
}

// mastodon_stream_address is where the server's stream is: the address its
// instance document gives, else the server itself.
func mastodon_stream_address(ctx context.Context, l *linked) (string, error) {
	var instance struct {
		URLs struct {
			Streaming string `json:"streaming_api"`
		} `json:"urls"`
	}
	status, _, err := l.json(ctx, "GET", mastodon_api(l, "v1/instance", nil), nil, &instance)
	if err != nil {
		return "", err
	}
	base := strings.Replace(strings.Replace(network_scheme, "https", "wss", 1), "http", "ws", 1) + l.get("server")
	if status == 200 && (strings.HasPrefix(instance.URLs.Streaming, "wss://") || (network_scheme == "http://" && strings.HasPrefix(instance.URLs.Streaming, "ws://"))) {
		base = strings.TrimSuffix(instance.URLs.Streaming, "/")
	}
	return base, nil
}

// mastodon_stream_event reads one event of the stream.
func mastodon_stream_event(l *linked, data []byte) []map[string]any {
	var message struct {
		Event   string `json:"event"`
		Payload string `json:"payload"`
	}
	if json.Unmarshal(data, &message) != nil {
		return nil
	}
	switch message.Event {
	case "delete":
		return []map[string]any{{"kind": "delete", "id": message.Payload}}
	case "conversation":
		var conversation map[string]any
		if json.Unmarshal([]byte(message.Payload), &conversation) != nil {
			return nil
		}
		status, _ := conversation["last_status"].(map[string]any)
		accounts, _ := conversation["accounts"].([]any)
		if event := mastodon_message(l, status, accounts); event != nil {
			return []map[string]any{event}
		}
	case "notification":
		var notification map[string]any
		if json.Unmarshal([]byte(message.Payload), &notification) != nil || notification["type"] != "mention" {
			return nil
		}
		status, _ := notification["status"].(map[string]any)
		if event := mastodon_message(l, status, nil); event != nil {
			return []map[string]any{event}
		}
	case "update", "status.update":
		var status map[string]any
		if json.Unmarshal([]byte(message.Payload), &status) != nil {
			return nil
		}
		event := mastodon_message(l, status, nil)
		if event == nil {
			return nil
		}
		if message.Event == "status.update" {
			return []map[string]any{{"kind": "edit", "id": event["id"], "from": event["from"], "html": event["html"], "own": event["own"]}}
		}
		return []map[string]any{event}
	}
	return nil
}

// mastodon_person is how chat knows a person of a status: acct:name@host,
// with the account's own server for a name the server gives bare.
func mastodon_person(l *linked, account map[string]any) string {
	acct, _ := account["acct"].(string)
	acct = strings.TrimPrefix(acct, "@")
	if acct == "" {
		return ""
	}
	if !strings.Contains(acct, "@") {
		acct += "@" + l.get("server")
	}
	return "acct:" + strings.ToLower(acct)
}

// mastodon_message reads a direct status as a message event: who it is
// between besides the account (the conversation's accounts where the stream
// gave them, else the status's author and the people it mentions), its HTML,
// when it was posted, the status it replies to and its files. Anything not
// direct is not a message here.
func mastodon_message(l *linked, status map[string]any, accounts []any) map[string]any {
	if status == nil || status["visibility"] != "direct" {
		return nil
	}
	id, _ := status["id"].(string)
	author, _ := status["account"].(map[string]any)
	from := mastodon_person(l, author)
	if id == "" || from == "" {
		return nil
	}
	self, _ := author["id"].(string)
	own := self != "" && self == l.get("account")
	people := []any{}
	add := func(person string) {
		if person != "" && person != mastodon_self(l) {
			for _, p := range people {
				if p == person {
					return
				}
			}
			people = append(people, person)
		}
	}
	if len(accounts) > 0 {
		for _, a := range accounts {
			if account, ok := a.(map[string]any); ok {
				add(mastodon_person(l, account))
			}
		}
	} else {
		if !own {
			add(from)
		}
		mentions, _ := status["mentions"].([]any)
		for _, m := range mentions {
			if mention, ok := m.(map[string]any); ok {
				add(mastodon_person(l, mention))
			}
		}
	}
	if len(people) == 0 {
		return nil
	}
	name, _ := author["display_name"].(string)
	if name == "" {
		name, _ = author["username"].(string)
	}
	html, _ := status["content"].(string)
	created := now()
	if published, _ := status["created_at"].(string); published != "" {
		if t, err := time.Parse(time.RFC3339, published); err == nil {
			created = t.Unix()
		}
	}
	event := map[string]any{"kind": "message", "people": people, "from": from, "name": name, "id": id, "html": html, "created": created, "own": own, "encrypted": false}
	if own {
		event["from"] = mastodon_self(l)
		event["name"] = ""
	}
	if reply, _ := status["in_reply_to_id"].(string); reply != "" {
		event["reply"] = reply
	}
	var files []any
	attachments, _ := status["media_attachments"].([]any)
	for _, a := range attachments {
		attachment, _ := a.(map[string]any)
		address, _ := attachment["url"].(string)
		if address == "" {
			address, _ = attachment["remote_url"].(string)
		}
		if address == "" {
			continue
		}
		file := map[string]any{"url": address, "name": xmpp_file_name(address)}
		if description, _ := attachment["description"].(string); description != "" {
			file["description"] = description
		}
		files = append(files, file)
	}
	if len(files) > 0 {
		event["files"] = files
	}
	return event
}

// mastodon_self is the account as chat knows a person: acct:name@host.
func mastodon_self(l *linked) string {
	return "acct:" + strings.ToLower(strings.TrimPrefix(l.identifier, "@"))
}

// mastodon_catchup reads the account's latest conversations and hands on the
// messages of each newer than the last the session saw, with the earlier
// messages their latest replies to.
func mastodon_catchup(ctx context.Context, l *linked) {
	position := as_int64(l.value("position"))
	var conversations []map[string]any
	status, _, err := l.json(ctx, "GET", mastodon_api(l, "v1/conversations", map[string]string{"limit": strconv.Itoa(mastodon_conversations)}), nil, &conversations)
	if err != nil || status != 200 {
		debug("Mastodon account %s: conversations not read: %v", l.id, err)
		return
	}
	latest := position
	for _, conversation := range conversations {
		last, _ := conversation["last_status"].(map[string]any)
		accounts, _ := conversation["accounts"].([]any)
		newest := mastodon_message(l, last, accounts)
		if newest == nil || as_int64(newest["created"]) <= position {
			continue
		}
		var events []map[string]any
		var thread struct {
			Ancestors []map[string]any `json:"ancestors"`
		}
		id, _ := last["id"].(string)
		if code, _, err := l.json(ctx, "GET", mastodon_api(l, "v1/statuses/"+url.PathEscape(id)+"/context", nil), nil, &thread); err == nil && code == 200 {
			ancestors := thread.Ancestors
			if len(ancestors) > mastodon_context {
				ancestors = ancestors[len(ancestors)-mastodon_context:]
			}
			for _, ancestor := range ancestors {
				if event := mastodon_message(l, ancestor, accounts); event != nil && as_int64(event["created"]) > position {
					events = append(events, event)
				}
			}
		}
		events = append(events, newest)
		linked_inbound(l.user, l.id, "mastodon", events)
		if created := as_int64(newest["created"]); created > latest {
			latest = created
		}
	}
	if latest > position {
		l.store("position", latest)
	}
}
