// Mochi server: ActivityPub engine
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The fediverse side of a hosted account: discovery (WebFinger, host-meta,
// NodeInfo), the account's document and collections under its permanent id
// https://<domain>/~<id> (decision 40 of the federation plan), /@<handle> as
// the human address, the inbox per account and the shared one, and the queue
// that hands what arrives to the apps. Core carries the transport and the
// identity; an app supplies the meaning through the functions it declares:
// activitypub/object answers for an object the app published,
// activitypub/profile describes the person behind the account, and
// activitypub/receive takes the activities the inbox queues, and
// activitypub/featured names the objects the account pins. Follow and Undo
// of a Follow are the engine's own: a follow is accepted at once and the
// follower recorded for delivery, and the Follow is then handed to the apps
// as well, so one can tell the person. The Accept and Reject of a Follow the
// account sent, and a Move by someone it follows, are the engine's too: the
// following table is kept, the follow of a moved person is sent again to
// where they went, and the apps hear of the Move to follow suit. What a
// followed person posts reaches the shared inbox addressed to their
// followers, and is routed to every account here that follows them.
//
// Every inbound request is checked before anything else sees it: the HTTP
// signature against the actor's key, fetched from the actor's own server,
// listed by the actor's own document, and cached; the actor's host against
// the owner's and the user's domain blocks, and the actor against the people
// the user has blocked or muted (moderation.go); the activity's id against
// the actor's host and those already seen. An object not addressed to the
// public is served only to a signed request from someone it is for. Engine
// routes take no session cookie and no app token: nothing here acts as the
// signed-in user.

package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const activitypub_type = "application/activity+json"
const activitypub_jrd = "application/jrd+json"
const activitypub_nodeinfo = "http://nodeinfo.diaspora.software/ns/schema/2.1"
const activitypub_subscribe = "http://ostatus.org/schema/1.0/subscribe"

// activitypub_context is the @context an actor document and the activities the
// engine makes carry: ActivityStreams, the security vocabulary for the key, and
// the Mastodon terms other servers read.
var activitypub_context = []any{
	activitystreams,
	"https://w3id.org/security/v1",
	map[string]any{
		"manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
		"toot":                      "http://joinmastodon.org/ns#",
		"discoverable":              "toot:discoverable",
		"indexable":                 "toot:indexable",
		"schema":                    "http://schema.org#",
		"PropertyValue":             "schema:PropertyValue",
		"value":                     "schema:value",
	},
}

// activitypub_body_maximum caps an inbox body: an activity is a few kilobytes,
// a long post with its tags under a hundred.
const activitypub_body_maximum = 1 << 20

// activitypub_page is how many items a collection page carries.
const activitypub_page = 20

// inbound_batch is how many queued activities one app call takes, and
// inbound_poll how often the manager looks unprompted. Variables so tests can
// lower them.
var inbound_batch = 20
var inbound_poll = 10 * time.Second

// received_age is how long an activity id is remembered, so a replay is
// dropped.
var received_age int64 = 7 * 86400

// copy_age is how long the inbox remembers which accounts took an object
// from someone they do not follow, for the object's Delete to reach them.
var copy_age int64 = 365 * 86400

// copy_length is the longest object id a copy is kept of.
const copy_length = 512

// tombstone_age is how long a removed account answers gone, and keeps its key
// to sign the notice of its own deletion.
var tombstone_age int64 = 30 * 86400

// activitypub_call runs one of an app's functions as the server. A variable so
// tests substitute an app.
var activitypub_call = app_call_as_server

// activitypub_engine is the engine's registration: discovery under
// /.well-known, NodeInfo, every path under the two sigils. Off with the
// fediverse setting.
func activitypub_engine() *engine {
	return &engine{
		name:     "activitypub",
		prefixes: []string{"/.well-known/webfinger", "/.well-known/nodeinfo", "/nodeinfo/", "/~", "/@"},
		setting:  "fediverse",
		body:     activitypub_body_maximum,
		handler:  activitypub_route,
	}
}

// === Actors ===
//
// Accounts live in each user's own database, and a request for /~<id> arrives
// with no user: the actors table in networks.db maps an account's permanent id
// to its user, domain and handle. A removed account stays as a tombstone with
// its key, so the notice of its deletion can still be signed and its id
// answers gone rather than not found.

// actor is a row of the actors table.
type actor struct {
	ID      string `db:"id"`
	User    string `db:"user"`
	Domain  string `db:"domain"`
	Handle  string `db:"handle"`
	Network string `db:"network"`
	Created int64  `db:"created"`
	Deleted int64  `db:"deleted"`
	Key     string `db:"key"`
}

// actor_register records a hosted account in the actors table.
// An id another user's row holds, live or a tombstone, is left as it is and
// refused: account ids are public in actor addresses, and a restore bundle
// names its own. The error is such an id, or a write that failed.
func actor_register(user *User, id string, network string, domain string, handle string) error {
	db := networks_database()
	if err := db.exec_e("insert into actors (id, user, domain, handle, network, created) values (?, ?, ?, ?, ?, ?) on conflict(id) do update set domain=excluded.domain, handle=excluded.handle, network=excluded.network, deleted=0, key='' where actors.user=excluded.user", id, user.UID, strings.ToLower(domain), handle, network, now()); err != nil {
		return err
	}
	if foreign, err := actor_foreign(user, id); err != nil {
		return err
	} else if foreign {
		return refuse(http.StatusConflict, "errors.identity_taken", nil)
	}
	return nil
}

// actor_foreign says whether another user's actor row, live or a tombstone,
// holds an account id.
func actor_foreign(user *User, id string) (bool, error) {
	return networks_database().exists("select 1 from actors where id=? and user!=?", id, user.UID)
}

// actor_live says whether a user's live actor, not a tombstone, holds an
// account id. The error is an actors table that could not be read, which
// says nothing of whether one does.
func actor_live(user *User, id string) (bool, error) {
	return networks_database().exists("select 1 from actors where id=? and user=? and deleted=0", id, user.UID)
}

// actor_get reads an actor by id, tombstones included, or nil.
func actor_get(id string) *actor {
	var a actor
	if !networks_database().scan(&a, "select * from actors where id=?", id) {
		return nil
	}
	return &a
}

// actor_domain is the domain a user's live hosted account is on, as its actor
// holds it, or "": what a call core makes of an app for the account carries
// (app_call_on).
func actor_domain(user *User, account string) string {
	if a := actor_get(account); a != nil && user != nil && a.User == user.UID && a.Deleted == 0 {
		return a.Domain
	}
	return ""
}

// actor_by_handle finds the fediverse actor of a handle on a domain, or nil.
func actor_by_handle(domain string, name string) *actor {
	h := handle_lookup(domain, name)
	if h == nil {
		return nil
	}
	var a actor
	if !networks_database().scan(&a, "select * from actors where user=? and domain=? and handle=? and network='fediverse' and deleted=0", h.User, h.Domain, h.Name) {
		return nil
	}
	return &a
}

// actor_remove turns an account's actor row into a tombstone: the row stays,
// marked deleted, holding the signing key so the Delete of the actor can go
// out, and is dropped after tombstone_age. A key that could not be read is the
// error, and nothing is marked, for the removal to be tried again: a
// tombstone without it would drop the Delete.
func actor_remove(user *User, id string) error {
	k, err := keypair_read(user, id, key_signing)
	if err != nil {
		return err
	}
	key := ""
	if k != nil {
		key = k.Private
	}
	actor_tombstone(user, id, key)
	return nil
}

// actor_tombstone marks a user's actor deleted, keeping the key its Delete is
// signed with. Another user's row with the id is left as it is.
func actor_tombstone(user *User, id string, key string) {
	networks_database().exec("update actors set deleted=?, key=? where id=? and user=? and deleted=0", now(), key, id, user.UID)
}

// actors_rebuild makes the actors table agree with the handle registry and
// the users' accounts, for a server whose accounts predate the table or whose
// networks database was lost. Tombstones are left as they are, and so are the
// rows of a user suspended or mid-restore, whose accounts are not read: their
// addresses are still theirs when they come back.
func actors_rebuild() {
	db := networks_database()
	users := db_open("db/users.db")
	seen := map[string]bool{}
	kept := map[string]bool{}
	for _, h := range handles_all() {
		user := user_by_uid(h.User)
		if user == nil || user_pending(user) {
			if found, _ := users.exists("select 1 from users where uid=?", h.User); found {
				kept[h.User] = true
			}
			continue
		}
		for _, row := range accounts_hosted(user, "") {
			data, _ := row["data"].(map[string]any)
			if data["domain"] != h.Domain || data["handle"] != h.Name {
				continue
			}
			id, _ := row["id"].(string)
			ptype, _ := row["type"].(string)
			// An account restored here and not moved yet, on Bluesky or
			// the fediverse, is registered nowhere (restore_deactivate,
			// restore_addresses).
			if atproto_restoring(row) {
				continue
			}
			created := row_int(row, "created")
			if created == 0 {
				created = now()
			}
			// Another user's row with the id stays theirs (actor_register).
			db.exec("insert into actors (id, user, domain, handle, network, created) values (?, ?, ?, ?, ?, ?) on conflict(id) do update set domain=excluded.domain, handle=excluded.handle, network=excluded.network where actors.user=excluded.user", id, h.User, h.Domain, h.Name, ptype, created)
			seen[id] = true
			if foreign, err := actor_foreign(user, id); err != nil || foreign {
				continue
			}
			// A Bluesky account's identifier is found by its registry too.
			if did := atproto_did(row); ptype == "bluesky" && did != "" {
				atproto_register(did, id, user)
			}
		}
	}
	rows, _ := db.rows("select id, user from actors where deleted=0")
	for _, row := range rows {
		if id := row_string(row, "id"); !seen[id] && !kept[row_string(row, "user")] {
			db.exec("delete from actors where id=?", id)
		}
	}
	// The index of follows is made again from each live user's rows; a
	// suspended or restoring user's stay as they were, and those of a user
	// no longer here go.
	indexed := map[string]bool{}
	for _, h := range handles_all() {
		if indexed[h.User] || kept[h.User] {
			continue
		}
		indexed[h.User] = true
		if user := user_by_uid(h.User); user == nil {
			follows_user_gone(h.User)
		} else if !user_pending(user) {
			follows_index(user, "", "")
		}
	}
	following, _ := db.rows("select distinct user from follows")
	for _, row := range following {
		if uid := row_string(row, "user"); !indexed[uid] && !kept[uid] {
			follows_user_gone(uid)
		}
	}
}

// actor_account resolves a live fediverse actor to its user and account row,
// or nil for an unknown, deleted or non-fediverse id.
func actor_account(id string) (*User, map[string]any) {
	a := actor_get(id)
	if a == nil || a.Deleted != 0 || a.Network != "fediverse" {
		return nil, nil
	}
	user := user_by_uid(a.User)
	if user == nil || user_quiet(user) {
		return nil, nil
	}
	row := account_hosted_get(user, id)
	if row == nil {
		return nil, nil
	}
	return user, row
}

// tombstone_key is the signing key a removed account of a user kept, with its
// actor id, for the delivery queue; empty when the account is live, long gone
// or another user's.
func tombstone_key(uid string, id string) (string, string) {
	a := actor_get(id)
	if a == nil || a.User != uid || a.Deleted == 0 || a.Key == "" {
		return "", ""
	}
	return account_url(a.Domain, id), a.Key
}

// activitypub_cleanup drops old received ids, old copies and old tombstones.
// Called from the delivery manager's hourly pass. Each user's part is its own
// pass, and every write a background one, so one database failing is logged
// and the rest is cleaned up as ever.
func activitypub_cleanup() {
	db := networks_database()
	users, _ := db.rows("select distinct user from actors where network='fediverse'")
	for _, row := range users {
		if user := user_by_uid(row_string(row, "user")); user != nil {
			guard("ActivityPub cleanup of "+user.UID, nil, func() { activitypub_cleanup_user(user) })
		}
	}
	db.exec_bg("ActivityPub copies cleanup", "delete from copies where created<?", now()-copy_age)
	db.exec_bg("ActivityPub tombstones cleanup", "delete from actors where deleted>0 and deleted<?", now()-tombstone_age)
}

// activitypub_cleanup_user is a user's part of activitypub_cleanup: the ids
// of what they received and the snapshots their Mastodon apps were given,
// past their time.
func activitypub_cleanup_user(user *User) {
	db_user_brief(user, "networks").exec_bg("ActivityPub seen cleanup", "delete from seen where created<?", now()-received_age)
	mastodon_snapshots_prune(user)
}

// === Routing ===

// activitypub_route dispatches one request on the engine's paths.
func activitypub_route(c *gin.Context) bool {
	path, method := c.Request.URL.Path, c.Request.Method
	c.Header("Access-Control-Allow-Origin", "*")
	if method == "OPTIONS" {
		c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Accept, Content-Type, Signature, Digest, Date")
		c.AbortWithStatus(http.StatusNoContent)
		return true
	}
	debug("ActivityPub %s %s from %s (%s)", method, path, c.ClientIP(), c.Request.UserAgent())
	switch {
	case path == "/.well-known/webfinger" && method == "GET":
		activitypub_webfinger(c)
	case path == "/.well-known/nodeinfo" && method == "GET":
		c.JSON(http.StatusOK, map[string]any{"links": []map[string]any{{"rel": activitypub_nodeinfo, "href": activitypub_base(c) + "/nodeinfo/2.1"}}})
	case path == "/nodeinfo/2.1" && method == "GET":
		activitypub_nodeinfo_document(c)
	case strings.HasPrefix(path, "/~"):
		activitypub_actor_route(c)
	case strings.HasPrefix(path, "/@"):
		activitypub_handle_route(c)
	default:
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
	}
	return true
}

// activitypub_host is the host a request arrived on, lowercased and without a
// port: the domain whose accounts it asks about.
func activitypub_host(c *gin.Context) string {
	host := strings.ToLower(c.Request.Host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return host
}

// activitypub_arrived says whether a request arrived on an account's own
// domain, the one its id is on, each compared without a port as the
// transport writes it (url_host).
func activitypub_arrived(c *gin.Context, a *actor) bool {
	domain := a.Domain
	if host, _, err := net.SplitHostPort(domain); err == nil {
		domain = host
	}
	domain = url_host(domain)
	return domain != "" && domain == url_host(activitypub_host(c))
}

// activitypub_base is the https address of the host a request arrived on, as
// the links a document carries are built from it.
func activitypub_base(c *gin.Context) string {
	return "https://" + activitypub_host(c)
}

// activitypub_signing returns a context whose lookups are signed as a hosted
// account, for servers that give their documents to signed requests only, as
// GoToSocial and Mastodon in secure mode do. The context itself when the
// account has no key, or is not live here (account_live): one a restore did
// not carry over names the address it had on another server, which is that
// server's to sign as, and one not read may not be live.
func activitypub_signing(ctx context.Context, user *User, account string) context.Context {
	actor_id, err := account_live(user, account)
	if err != nil {
		info("Lookups as account %s not signed, its actor not read: %v", account, err)
		return ctx
	}
	if actor_id == "" {
		return ctx
	}
	key := keypair_get(user, account, key_signing)
	if key == nil {
		return ctx
	}
	return resolve_signing_as(ctx, actor_id+"#main-key", func(r *http.Request) {
		signature_sign(r, actor_id+"#main-key", key.Private, nil)
	})
}

// activitypub_wants says whether a request asks for ActivityPub JSON rather
// than a page: Accept names activity+json or ld+json, or names no HTML.
func activitypub_wants(c *gin.Context) bool {
	accept := c.GetHeader("Accept")
	if strings.Contains(accept, "activity+json") || strings.Contains(accept, "ld+json") {
		return true
	}
	return accept != "" && !strings.Contains(accept, "text/html") && !strings.Contains(accept, "*/*")
}

// activitypub_json answers an ActivityPub document.
func activitypub_json(c *gin.Context, status int, document any) {
	c.Header("Content-Type", activitypub_type+"; charset=utf-8")
	c.Status(status)
	c.Writer.Write([]byte(json_encode(document)))
}

// activitypub_page_url is the person's public profile in the people app, the
// browser's destination for an actor or a handle, where it leads on the
// domain a request came by (app_link): the people app's own path where no
// route takes it, the app's address under a route to it, and empty under a
// route elsewhere, where the browser is given the document rather than sent
// into another app.
func activitypub_page_url(user *User, domain string) string {
	page := "/people"
	if identity := user.identity(); identity != nil && identity.Fingerprint != "" {
		page += "/" + identity.Fingerprint
	}
	return app_link(user, domain, page)
}

// === Discovery ===

// activitypub_webfinger answers a WebFinger query for an account on a domain
// this server serves: acct:handle@domain, or the actor's id or handle page.
func activitypub_webfinger(c *gin.Context) {
	resource := strings.TrimSpace(c.Query("resource"))
	var a *actor
	switch {
	case strings.HasPrefix(resource, "acct:"):
		name, domain, found := strings.Cut(strings.TrimPrefix(resource, "acct:"), "@")
		if found && strings.EqualFold(name, domain) && domain_ours(domain) {
			activitypub_server_webfinger(c, strings.ToLower(domain))
			return
		}
		if found {
			a = actor_by_handle(domain, name)
		}
	case strings.HasPrefix(resource, "https://"):
		u, err := url.Parse(resource)
		if err == nil {
			switch {
			case u.Path == "/~/actor" && domain_ours(u.Hostname()):
				activitypub_server_webfinger(c, url_host(u.Hostname()))
				return
			case strings.HasPrefix(u.Path, "/~"):
				a = actor_get(strings.TrimPrefix(u.Path, "/~"))
			case strings.HasPrefix(u.Path, "/@"):
				a = actor_by_handle(u.Hostname(), strings.TrimPrefix(u.Path, "/@"))
			}
			if a != nil && (a.Domain != url_host(u.Hostname()) || a.Deleted != 0) {
				a = nil
			}
		}
	}
	if a == nil || a.Network != "fediverse" {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	user, row := actor_account(a.ID)
	if user == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	id := account_url(a.Domain, a.ID)
	page := "https://" + a.Domain + "/@" + a.Handle
	jrd := map[string]any{
		"subject": "acct:" + a.Handle + "@" + a.Domain,
		"aliases": []string{id, page},
		"links": []map[string]any{
			{"rel": "self", "type": activitypub_type, "href": id},
			{"rel": "http://webfinger.net/rel/profile-page", "type": "text/html", "href": page},
			{"rel": activitypub_subscribe, "template": "https://" + a.Domain + "/~/authorize?uri={uri}"},
		},
	}
	// A community tells a server looking a name up what kind of actor it will
	// find, as Lemmy's WebFinger does, so a person and a community of the same
	// name on two domains are told apart.
	if account_group(row) {
		jrd["links"].([]map[string]any)[0]["properties"] = map[string]any{activitystreams + "#type": "Group"}
	}
	c.Header("Content-Type", activitypub_jrd+"; charset=utf-8")
	c.Status(http.StatusOK)
	c.Writer.Write([]byte(json_encode(jrd)))
}

// === The server's own account ===
//
// Each of the server's domains has an account of the server's own at /~/actor:
// an Application, as Mastodon's instance actor is, speaking for the server
// rather than for anyone on it, found by WebFinger as <domain>@<domain>. A
// report forwarded to another server goes out as it, signed with the server's
// key, and the lookups made in forwarding it are signed by it too, so that
// server never learns who made the report.

// activitypub_server_key names the server account's key in networks.db.
const activitypub_server_key = "fediverse/actor"

// activitypub_server_account is how the delivery queue names the server's own
// account on a domain: this prefix and the domain, where a hosted account's
// row has its id.
const activitypub_server_account = "server:"

// activitypub_server_actor is the server's own account on a domain.
func activitypub_server_actor(domain string) string {
	return "https://" + strings.ToLower(domain) + "/~/actor"
}

// activitypub_server_private is the server account's private key, made on
// first use.
func activitypub_server_private() string {
	return networks_key(activitypub_server_key, key_rsa)
}

// activitypub_server_signing returns a context whose lookups are signed as the
// server's own account on a domain.
func activitypub_server_signing(ctx context.Context, domain string) context.Context {
	id, private := activitypub_server_actor(domain), activitypub_server_private()
	if private == "" {
		return ctx
	}
	return resolve_signing_as(ctx, id+"#main-key", func(r *http.Request) {
		signature_sign(r, id+"#main-key", private, nil)
	})
}

// activitypub_server_document answers the server's own account on the domain
// asked.
func activitypub_server_document(c *gin.Context) {
	host := activitypub_host(c)
	id := activitypub_server_actor(host)
	document := map[string]any{
		"@context":                  activitypub_context,
		"id":                        id,
		"type":                      "Application",
		"preferredUsername":         host,
		"name":                      host,
		"url":                       "https://" + host,
		"inbox":                     id + "/inbox",
		"endpoints":                 map[string]any{"sharedInbox": "https://" + host + "/~/inbox"},
		"manuallyApprovesFollowers": true,
		"discoverable":              false,
		"indexable":                 false,
	}
	if public := key_rsa_public_of(activitypub_server_private()); public != "" {
		document["publicKey"] = map[string]any{"id": id + "#main-key", "owner": id, "publicKeyPem": public}
	}
	activitypub_json(c, http.StatusOK, document)
}

// activitypub_server_webfinger answers WebFinger for the server's own account
// on a domain.
func activitypub_server_webfinger(c *gin.Context, domain string) {
	id := activitypub_server_actor(domain)
	jrd := map[string]any{
		"subject": "acct:" + domain + "@" + domain,
		"aliases": []string{id},
		"links":   []map[string]any{{"rel": "self", "type": activitypub_type, "href": id}},
	}
	c.Header("Content-Type", activitypub_jrd+"; charset=utf-8")
	c.Status(http.StatusOK)
	c.Writer.Write([]byte(json_encode(jrd)))
}

// host_meta_engine answers host-meta (RFC 6415) for whichever network needs
// it: where WebFinger is while the fediverse is on, and the host's XMPP web
// transports while XMPP is (XEP-0156), as XML and as JSON, to any origin.
func host_meta_engine() *engine {
	return &engine{
		name:     "hostmeta",
		prefixes: []string{"/.well-known/host-meta", "/.well-known/host-meta.json"},
		handler:  host_meta_route,
	}
}

// host_meta_route answers host-meta where a network that uses it is on.
func host_meta_route(c *gin.Context) bool {
	c.Header("Access-Control-Allow-Origin", "*")
	if c.Request.Method != http.MethodGet || (!network_enabled("fediverse") && !network_enabled("xmpp")) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return true
	}
	host_meta_document(c, network_enabled("fediverse"))
	return true
}

// host_meta_document writes host-meta: the WebFinger template where asked,
// and the XMPP links the host has.
func host_meta_document(c *gin.Context, lrdd bool) {
	template := activitypub_base(c) + "/.well-known/webfinger?resource={uri}"
	links := xmpp_host_links(activitypub_host(c))
	if strings.HasSuffix(c.Request.URL.Path, ".json") {
		list := []map[string]any{}
		if lrdd {
			list = append(list, map[string]any{"rel": "lrdd", "template": template})
		}
		for _, link := range links {
			list = append(list, map[string]any{"rel": link[0], "href": link[1]})
		}
		c.Header("Content-Type", "application/json; charset=utf-8")
		c.Status(http.StatusOK)
		c.Writer.Write([]byte(json_encode(map[string]any{"links": list})))
		return
	}
	text := `<?xml version="1.0" encoding="UTF-8"?>
<XRD xmlns="http://docs.oasis-open.org/ns/xri/xrd-1.0">
`
	if lrdd {
		text += `  <Link rel="lrdd" template="` + html.EscapeString(template) + `"/>
`
	}
	for _, link := range links {
		text += `  <Link rel="` + html.EscapeString(link[0]) + `" href="` + html.EscapeString(link[1]) + `"/>
`
	}
	c.Header("Content-Type", "application/xrd+xml; charset=utf-8")
	c.String(http.StatusOK, text+"</XRD>\n")
}

// activitypub_nodeinfo_document answers NodeInfo 2.1: the software, the
// protocol, whether sign-up is open, how many users, and the operator's name
// and the server's description from the system settings.
func activitypub_nodeinfo_document(c *gin.Context) {
	users := int64(0)
	if row, _ := db_open("db/users.db").row("select count(*) as n from users where status='active' and suspended=0"); row != nil {
		users = row_int(row, "n")
	}
	c.Header("Content-Type", `application/json; profile="`+activitypub_nodeinfo+`#"; charset=utf-8`)
	c.Status(http.StatusOK)
	c.Writer.Write([]byte(json_encode(map[string]any{
		"version":           "2.1",
		"software":          map[string]any{"name": "mochi", "version": build_version, "homepage": "https://mochi-os.org"},
		"protocols":         []string{"activitypub"},
		"services":          map[string]any{"inbound": []string{}, "outbound": []string{}},
		"openRegistrations": setting_signup_enabled(),
		"usage":             map[string]any{"users": map[string]any{"total": users}},
		"metadata": map[string]any{
			"nodeName":        setting_effective("operator_name"),
			"nodeDescription": setting_effective("description"),
		},
	})))
}

// === The handle address ===

// activitypub_handle_route answers /@<handle>: a redirect to the actor's id
// for a server, to the actor's page for a browser (activitypub_browser_url),
// or to the id where it has none on the domain.
func activitypub_handle_route(c *gin.Context) {
	name := strings.TrimPrefix(c.Request.URL.Path, "/@")
	if i := strings.IndexByte(name, '/'); i >= 0 {
		name = name[:i]
	}
	a := actor_by_handle(activitypub_host(c), name)
	if a == nil {
		// /@<handle>.rss is the account's web feed, at the address Mastodon
		// gives one: a reader, or a feed app with no account to follow it
		// by, takes the person's posts from it.
		if handle, rss := strings.CutSuffix(name, ".rss"); rss {
			activitypub_rss(c, handle)
			return
		}
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	user, _ := actor_account(a.ID)
	if user == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	if !activitypub_wants(c) {
		_, row := actor_account(a.ID)
		if page := activitypub_browser_url(user, row, activitypub_host(c)); page != "" {
			c.Redirect(http.StatusFound, page)
			return
		}
	}
	// A server, or a browser with no page to go to on this domain, to the
	// actor's id, which gives the document.
	c.Redirect(http.StatusFound, account_url(a.Domain, a.ID))
}

// An activitypub_feed is an account's posts as an RSS 2.0 document.
type activitypub_feed struct {
	XMLName xml.Name              `xml:"rss"`
	Version string                `xml:"version,attr"`
	Channel activitypub_feed_list `xml:"channel"`
}

type activitypub_feed_list struct {
	Title       string                  `xml:"title"`
	Link        string                  `xml:"link"`
	Description string                  `xml:"description"`
	Items       []activitypub_feed_item `xml:"item"`
}

type activitypub_feed_item struct {
	Guid        string `xml:"guid"`
	Link        string `xml:"link"`
	Published   string `xml:"pubDate"`
	Description string `xml:"description"`
}

// activitypub_rss answers /@<handle>.rss: the account's latest public posts,
// newest first, those its outbox lists save the boosts, each with its page,
// date and content, a content warning ahead of the content as Mastodon's own
// feed gives it.
func activitypub_rss(c *gin.Context, handle string) {
	a := actor_by_handle(activitypub_host(c), handle)
	if a == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	user, row := actor_account(a.ID)
	if user == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	document := activitypub_actor(user, a, row)
	page, _ := document["url"].(string)
	title, _ := document["name"].(string)
	if title == "" {
		title = "@" + a.Handle
	}
	summary, _ := document["summary"].(string)
	feed := activitypub_feed{Version: "2.0", Channel: activitypub_feed_list{Title: title, Link: page, Description: summary}}
	public := "%" + json_encode(activitystreams_public) + "%"
	rows, _ := db_user_brief(user, "user").rows("select id, app, type, addressing, created, updated, deleted from objects where account=? and deleted=0 and type!='Announce' and addressing like ? order by created desc limit ?", a.ID, public, activitypub_page)
	for _, object_row := range rows {
		// An activity the account sent whole is a post only where it made
		// one; any other object is its app's.
		var object map[string]any
		if activity := object_activity(object_row); activity != nil {
			if activity["type"] == "Create" {
				object, _ = activity["object"].(map[string]any)
			}
		} else {
			object = activitypub_object_document(user, a, row, object_row)
		}
		if object == nil {
			continue
		}
		id, _ := object["id"].(string)
		link, _ := object["url"].(string)
		if link == "" {
			link = id
		}
		content, _ := object["content"].(string)
		if warning, _ := object["summary"].(string); warning != "" {
			content = "<p>" + html.EscapeString(warning) + "</p><hr />" + content
		}
		feed.Channel.Items = append(feed.Channel.Items, activitypub_feed_item{
			Guid:        id,
			Link:        link,
			Published:   time.Unix(row_int(object_row, "created"), 0).UTC().Format(time.RFC1123Z),
			Description: content,
		})
	}
	body, err := xml.Marshal(feed)
	if err != nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	c.Data(http.StatusOK, "application/rss+xml; charset=utf-8", append([]byte(xml.Header), body...))
}

// activitypub_browser_url is where a browser is sent for an actor on the
// domain it came by: a group's own page, a person's profile; empty where the
// group names none or the profile is not on the domain. A group never falls
// back to the profile of the person who runs it, which would show who is
// behind a community published under its own name.
func activitypub_browser_url(user *User, row map[string]any, domain string) string {
	if account_group(row) {
		page, _ := account_data(row)["page"].(string)
		return page
	}
	return activitypub_page_url(user, domain)
}

// === The actor and its collections ===

// activitypub_actor_route answers everything under /~: the shared inbox and
// the subscribe landing under /~/, and an actor's document, inbox, outbox,
// collections and objects under /~<id>/, on the account's own domain only,
// its tombstone too; another domain this server serves answers not found.
// The shared inbox answers on a domain this server serves only: on any other
// host nobody here is addressed, and no account could sign the checks the
// inbox would fetch, so a server that gives its documents to signed requests
// only would refuse them and the sender's share would be spent for nothing.
func activitypub_actor_route(c *gin.Context) {
	rest := strings.TrimPrefix(c.Request.URL.Path, "/~")
	id, tail, _ := strings.Cut(rest, "/")
	method := c.Request.Method
	if id == "" {
		switch {
		case tail == "inbox" && method == "POST" && domain_ours(activitypub_host(c)):
			activitypub_inbox(c, nil, nil)
		case tail == "authorize" && method == "GET":
			activitypub_authorize(c)
		case tail == "actor" && method == "GET" && domain_ours(activitypub_host(c)):
			activitypub_server_document(c)
		case tail == "actor/inbox" && method == "POST" && domain_ours(activitypub_host(c)):
			activitypub_inbox(c, nil, nil)
		default:
			respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		}
		return
	}
	a := actor_get(id)
	if a == nil || a.Network != "fediverse" || !activitypub_arrived(c, a) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	if a.Deleted != 0 {
		// Gone, not not-found: the other server stops asking and forgets. The
		// tombstone still carries the key, so the Delete of the actor that
		// went out signed with it can be checked by a server fetching it.
		if tail == "" && activitypub_wants(c) {
			id := account_url(a.Domain, a.ID)
			tombstone := map[string]any{"@context": activitypub_context, "id": id, "type": "Tombstone", "formerType": "Person", "deleted": time.Unix(a.Deleted, 0).UTC().Format(time.RFC3339)}
			if public := key_rsa_public_of(a.Key); public != "" {
				tombstone["publicKey"] = map[string]any{"id": id + "#main-key", "owner": id, "publicKeyPem": public}
			}
			activitypub_json(c, http.StatusGone, tombstone)
			return
		}
		c.AbortWithStatus(http.StatusGone)
		return
	}
	user, row := actor_account(id)
	if user == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	actor_id := account_url(a.Domain, a.ID)
	switch {
	case tail == "" && method == "GET":
		if !activitypub_wants(c) {
			if page := activitypub_browser_url(user, row, activitypub_host(c)); page != "" {
				c.Redirect(http.StatusFound, page)
				return
			}
		}
		activitypub_json(c, http.StatusOK, activitypub_actor(user, a, row))
	case tail == "moderators" && method == "GET":
		// A group's moderators, the collection its document attributes it to.
		if !account_group(row) {
			respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
			return
		}
		moderators := object_strings(account_data(row)["moderators"])
		items := make([]any, 0, len(moderators))
		for _, moderator := range moderators {
			items = append(items, moderator)
		}
		activitypub_json(c, http.StatusOK, map[string]any{"@context": activitystreams, "id": actor_id + "/moderators", "type": "OrderedCollection", "totalItems": len(items), "orderedItems": items})
	case tail == "inbox" && method == "POST":
		activitypub_inbox(c, user, a)
	case tail == "outbox" && method == "GET":
		activitypub_outbox(c, user, a, row)
	case tail == "followers" && method == "GET":
		n, _ := db_user_brief(user, "user").row("select count(*) as n from followers where account=?", a.ID)
		activitypub_json(c, http.StatusOK, map[string]any{"@context": activitystreams, "id": actor_id + "/followers", "type": "OrderedCollection", "totalItems": row_int(n, "n")})
	case tail == "following" && method == "GET":
		n, _ := db_user_brief(user, "user").row("select count(*) as n from following where account=? and accepted>0", a.ID)
		activitypub_json(c, http.StatusOK, map[string]any{"@context": activitystreams, "id": actor_id + "/following", "type": "OrderedCollection", "totalItems": row_int(n, "n")})
	case tail == "featured" && method == "GET":
		activitypub_featured(c, user, a, row)
	case method == "GET" && tail != "" && !strings.Contains(tail, "/"):
		activitypub_object(c, user, a, row, tail)
	case method == "GET" && strings.HasSuffix(tail, "/activity") && strings.Count(tail, "/") == 1:
		// The Create an object went out in, at the id the outbox and a
		// group's Announce give it: a server told of the activity fetches it
		// here before it takes the object.
		activitypub_create(c, user, a, row, strings.TrimSuffix(tail, "/activity"))
	case method == "GET" && strings.HasPrefix(tail, "media/") && strings.Count(tail, "/") == 1:
		// A file one of the account's objects carries (media.go).
		media_serve(c, user, a.ID, strings.TrimPrefix(tail, "media/"))
	default:
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
	}
}

// activitypub_create answers /~<id>/<object>/activity: the Create activity of
// an object the account published, as the outbox lists it; gone with the
// object.
func activitypub_create(c *gin.Context, user *User, a *actor, row map[string]any, id string) {
	db := db_user(user, "user")
	defer db.close()
	object_row, _ := db.row("select id, app, type, addressing, created, updated, deleted from objects where id=? and account=?", id, a.ID)
	if object_row == nil || row_int(object_row, "deleted") != 0 || object_activity(object_row) != nil || row_string(object_row, "type") == "Announce" || !activitypub_visible(c, db, user, a, object_row) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	object := activitypub_object_document(user, a, row, object_row)
	if object == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	remote, _ := object["id"].(string)
	activitypub_json(c, http.StatusOK, map[string]any{
		"@context":  activitypub_context,
		"id":        remote + "/activity",
		"type":      "Create",
		"actor":     account_url(a.Domain, a.ID),
		"published": object["published"],
		"to":        object["to"],
		"cc":        object["cc"],
		"object":    object,
	})
}

// activitypub_authorize is the landing of this server's subscribe template:
// another server sends a Mochi user here with the address of someone to follow,
// and the feeds app's lookup takes it from there, where it leads on the
// domain (app_link); not found where a route there sends feeds' paths
// elsewhere.
func activitypub_authorize(c *gin.Context) {
	uri := strings.TrimSpace(c.Query("uri"))
	if uri == "" || len(uri) > 2048 {
		respond_error(c, http.StatusBadRequest, "invalid", "errors.invalid_request", nil)
		return
	}
	page := app_link(web_auth(c), activitypub_host(c), "/feeds/find?link="+url.QueryEscape(uri))
	if page == "" {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	c.Redirect(http.StatusFound, page)
}

// activitypub_profile asks the app that describes people (the people service's,
// through activitypub/profile) for what the actor document shows beyond the
// account: the summary as HTML, the avatar and banner addresses and the links.
// Empty when no app answers.
func activitypub_profile(user *User, account string) map[string]any {
	person := ""
	if identity := user.identity(); identity != nil {
		person = identity.ID
	}
	a := app_for_function(user, "activitypub/profile")
	if a == nil {
		return map[string]any{}
	}
	result, err := activitypub_call(user, a, "activitypub/profile", app_call_on(actor_domain(user, account), Map{"account": account, "person": person}))
	if err != nil {
		debug("ActivityPub profile from %s: %v", a.id, err)
		return map[string]any{}
	}
	if profile, ok := result.(map[string]any); ok {
		return profile
	}
	return map[string]any{}
}

// activitypub_actor builds an account's document: a person's, or a group's
// for a community (phase 20).
func activitypub_actor(user *User, a *actor, row map[string]any) map[string]any {
	if account_group(row) {
		return activitypub_group(user, a, row)
	}
	id := account_url(a.Domain, a.ID)
	data := account_data(row)
	profile := activitypub_profile(user, a.ID)
	name, _ := row["label"].(string)
	if name == "" {
		name, _ = profile["name"].(string)
	}
	if name == "" {
		if identity := user.identity(); identity != nil {
			name = identity.Name
		}
	}
	kind := "Person"
	if automated, _ := data["automated"].(bool); automated {
		kind = "Service"
	}
	public := true
	if identity := user.identity(); identity != nil && identity.Privacy == "private" {
		public = false
	}
	document := map[string]any{
		"@context":                  activitypub_context,
		"id":                        id,
		"type":                      kind,
		"preferredUsername":         a.Handle,
		"name":                      name,
		"url":                       "https://" + a.Domain + "/@" + a.Handle,
		"inbox":                     id + "/inbox",
		"outbox":                    id + "/outbox",
		"followers":                 id + "/followers",
		"following":                 id + "/following",
		"featured":                  id + "/featured",
		"endpoints":                 map[string]any{"sharedInbox": "https://" + a.Domain + "/~/inbox"},
		"manuallyApprovesFollowers": false,
		"discoverable":              public,
		"indexable":                 public,
		"published":                 time.Unix(a.Created, 0).UTC().Format(time.RFC3339),
	}
	if key := keypair_get(user, a.ID, key_signing); key != nil {
		document["publicKey"] = map[string]any{"id": id + "#main-key", "owner": id, "publicKeyPem": key.Public}
	}
	// The person's other identities, which a Move from one of them to this
	// account must find here; and where this account has moved to.
	if aliases := object_strings(data["aliases"]); len(aliases) > 0 {
		document["alsoKnownAs"] = aliases
	}
	if moved, _ := data["moved"].(string); moved != "" {
		document["movedTo"] = moved
	}
	if summary, _ := profile["summary"].(string); summary != "" {
		document["summary"] = summary
	}
	if avatar, _ := profile["avatar"].(string); avatar != "" {
		document["icon"] = map[string]any{"type": "Image", "url": avatar}
	}
	if banner, _ := profile["banner"].(string); banner != "" {
		document["image"] = map[string]any{"type": "Image", "url": banner}
	}
	links, _ := profile["links"].([]any)
	var attachments []map[string]any
	for _, item := range links {
		link, _ := item.(map[string]any)
		label, _ := link["name"].(string)
		href, _ := link["url"].(string)
		if href == "" || !strings.HasPrefix(href, "https://") {
			continue
		}
		if label == "" {
			label = href
		}
		// The link's text is the whole address, as Mastodon writes its own
		// fields: it verifies a remote account's field only where the text is
		// the href, and hides the scheme with the invisible class.
		attachments = append(attachments, map[string]any{
			"type":  "PropertyValue",
			"name":  label,
			"value": `<a href="` + html.EscapeString(href) + `" rel="me nofollow noopener noreferrer" target="_blank" translate="no"><span class="invisible">https://</span><span class="">` + html.EscapeString(strings.TrimPrefix(href, "https://")) + `</span><span class="invisible"></span></a>`,
		})
	}
	if len(attachments) > 0 {
		document["attachment"] = attachments
	}
	return document
}

// activitypub_app_object asks the app that published an object for it, as it
// stands now, or nil.
func activitypub_app_object(user *User, app_id string, account string, remote string) map[string]any {
	a := app_by_id(app_id)
	if a == nil {
		return nil
	}
	result, err := activitypub_call(user, a, "activitypub/object", app_call_on(actor_domain(user, account), Map{"account": account, "id": remote}))
	if err != nil {
		debug("ActivityPub object %s from %s: %v", remote, app_id, err)
		return nil
	}
	object, _ := result.(map[string]any)
	return object
}

// activitypub_object_document is an object as served: the app's body under its
// id, with what core keeps of it filled in.
func activitypub_object_document(user *User, a *actor, row map[string]any, object_row map[string]any) map[string]any {
	actor_id := account_url(a.Domain, a.ID)
	id := row_string(object_row, "id")
	remote := actor_id + "/" + id
	app_id := row_string(object_row, "app")
	object := activitypub_app_object(user, app_id, a.ID, remote)
	if object == nil {
		return nil
	}
	delete(object, "@context")
	object["id"] = remote
	object["attributedTo"] = actor_id
	if _, set := object["type"]; !set {
		object["type"] = row_string(object_row, "type")
	}
	object["published"] = time.Unix(row_int(object_row, "created"), 0).UTC().Format(time.RFC3339)
	if updated := row_int(object_row, "updated"); updated > 0 {
		object["updated"] = time.Unix(updated, 0).UTC().Format(time.RFC3339)
	}
	to, cc := object_stored_addressing(object_row)
	if _, set := object["to"]; !set && len(to)+len(cc) > 0 {
		object["to"], object["cc"] = to, cc
	}
	return object
}

// activitypub_announce is a boost row as the activity it is, or nil for any
// other row: an activity of the account's own, not an object an app holds,
// so the app is never asked for it.
func activitypub_announce(actor_id string, object_row map[string]any) map[string]any {
	if row_string(object_row, "type") != "Announce" {
		return nil
	}
	to, cc := object_stored_addressing(object_row)
	return map[string]any{
		"id":        actor_id + "/" + row_string(object_row, "id"),
		"type":      "Announce",
		"actor":     actor_id,
		"published": time.Unix(row_int(object_row, "created"), 0).UTC().Format(time.RFC3339),
		"to":        to,
		"cc":        cc,
		"object":    object_announced(object_row),
	}
}

// activitypub_object answers /~<id>/<object>: the object from its app, a
// boost as its Announce, a tombstone where it was deleted, a redirect to its
// page for a browser, or to the person's where it names none, and the object
// where neither is on the domain, or where a group's object names no page of
// its own (activitypub_browser_url); not found for one the request may not
// see (activitypub_visible).
func activitypub_object(c *gin.Context, user *User, a *actor, row map[string]any, id string) {
	db := db_user(user, "user")
	defer db.close()
	object_row, _ := db.row("select id, app, type, addressing, created, updated, deleted from objects where id=? and account=?", id, a.ID)
	if object_row == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	remote := account_url(a.Domain, a.ID) + "/" + id
	if row_int(object_row, "deleted") != 0 {
		activitypub_json(c, http.StatusGone, map[string]any{"@context": activitystreams, "id": remote, "type": "Tombstone", "formerType": row_string(object_row, "type"), "deleted": time.Unix(row_int(object_row, "deleted"), 0).UTC().Format(time.RFC3339)})
		return
	}
	if !activitypub_visible(c, db, user, a, object_row) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	if activity := object_activity(object_row); activity != nil {
		activity["@context"] = activitypub_context
		activitypub_json(c, http.StatusOK, activity)
		return
	}
	if announce := activitypub_announce(account_url(a.Domain, a.ID), object_row); announce != nil {
		announce["@context"] = activitypub_context
		activitypub_json(c, http.StatusOK, announce)
		return
	}
	object := activitypub_object_document(user, a, row, object_row)
	if object == nil {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}
	if !activitypub_wants(c) {
		page, _ := object["url"].(string)
		if page == "" && !account_group(row) {
			page = activitypub_page_url(user, activitypub_host(c))
		}
		if page != "" {
			c.Redirect(http.StatusFound, page)
			return
		}
	}
	object["@context"] = activitypub_context
	activitypub_json(c, http.StatusOK, object)
}

// activitypub_visible says whether an object of the account, by the
// addressing it was published with, may be given to a request: one addressed
// to the public to anyone, as the outbox lists it; any other only to the
// actor who signed the request (activitypub_requester), where it names them,
// or names the account's followers and they follow it. Someone the user has
// blocked since, or whose domain they block, is named by nothing.
func activitypub_visible(c *gin.Context, db *DB, user *User, a *actor, object_row map[string]any) bool {
	to, cc := object_stored_addressing(object_row)
	addresses := append(append([]string{}, to...), cc...)
	if activitypub_public(addresses) {
		return true
	}
	requester := activitypub_requester(c)
	if requester == "" {
		return false
	}
	if actor_blocked(user, requester) || host_allowed(user, "fediverse", activitypub_host_of(requester)) != nil {
		return false
	}
	if slices.Contains(addresses, requester) {
		return true
	}
	if slices.Contains(addresses, account_url(a.Domain, a.ID)+"/followers") {
		follower, _ := db.exists("select 1 from followers where account=? and actor=?", a.ID, requester)
		return follower
	}
	return false
}

// activitypub_requester is the actor who signed a GET, as Mastodon signs one
// for a post that is not public, held to the rules the inbox holds an
// activity's actor to: the signature verifies against the key its keyId
// names, and the key is the actor's both ways (activitypub_key_owner), the
// actor on the key's host. Empty for a request unsigned or not so signed.
// What is fetched to tell is charged as a stranger's doing. The answer is kept
// on the request, so a collection of several objects checks the signature
// once.
func activitypub_requester(c *gin.Context) string {
	if kept, checked := c.Get("activitypub_requester"); checked {
		requester, _ := kept.(string)
		return requester
	}
	requester := activitypub_signer(c)
	c.Set("activitypub_requester", requester)
	return requester
}

// activitypub_signer checks a request's signature for activitypub_requester.
func activitypub_signer(c *gin.Context) string {
	if c.GetHeader("Signature") == "" && len(c.Request.Header.Values("Signature-Input")) == 0 {
		return ""
	}
	ctx := network_sender(c.Request.Context(), rate_limit_client_ip(c))
	defer network_settled(ctx)
	if domain_ours(activitypub_host(c)) {
		ctx = activitypub_server_signing(ctx, activitypub_host(c))
	}
	verified, took := map[string]string{}, map[string]int{}
	fetch := func(ctx context.Context, key_id string, fresh bool) (string, error) {
		before := network_holding(ctx, activitypub_host_of(key_id))
		public, err := signature_key_fetch(ctx, key_id, fresh)
		took[key_id] += network_holding(ctx, activitypub_host_of(key_id)) - before
		if err == nil {
			verified[key_id] = public
		}
		return public, err
	}
	// Each request the check makes takes a unit of the sender's share of the
	// stranger budget for its host (network_unverified). What reading the key
	// the signature verifies with took is given back then (network_signed),
	// while what reading other keys a request's other signatures name took
	// stays spent; what reading its owner takes, once the key is the
	// requester's (network_verified), and a key that is definitely nobody's on
	// its host leaves it spent and is counted (network_disowned).
	key_id, err := signature_verify(ctx, c.Request, nil, fetch)
	if err != nil {
		debug("ActivityPub request for %s not signed as anyone: %v", c.Request.URL.Path, err)
		return ""
	}
	host := activitypub_host_of(key_id)
	network_signed(ctx, host, took[key_id])
	public := verified[key_id]
	owner, claimed, err := signature_key_owner(ctx, key_id, public)
	requester := owner
	if requester == "" {
		requester = claimed
	}
	if err == nil && requester != "" && activitypub_host_of(requester) == host {
		if server_blocked(requester) {
			return ""
		}
		owned := false
		if owned, err = activitypub_key_owner(ctx, key_id, public, requester); owned {
			network_verified(ctx, host)
			return requester
		}
	}
	if activitypub_definite(err) {
		network_disowned(ctx, host)
	}
	return ""
}

// activitypub_definite says whether a check of a key's owner that failed with
// err found the key not to be the actor's: the document was read and does not
// list it, or the host answered that there is no such document (404 or 410).
// Anything else could not tell: a refusal to say, a document not read to its
// end, a key rotated as it was read, the host failing or not answering, the
// request ending, or this server's own limit.
func activitypub_definite(err error) bool {
	var refusal *resolve_refusal
	return err == nil || (errors.As(err, &refusal) && (refusal.Status == http.StatusNotFound || refusal.Status == http.StatusGone))
}

// activitypub_featured answers the account's pinned posts, which servers ask
// for on meeting an account: the objects each app that published for the
// account names through activitypub/featured, in the order the apps give
// them, each only where the request may see it (activitypub_visible), as a
// post for followers may be pinned too.
func activitypub_featured(c *gin.Context, user *User, a *actor, row map[string]any) {
	db := db_user(user, "user")
	defer db.close()
	actor_id := account_url(a.Domain, a.ID)
	items := []any{}
	apps_rows, _ := db.rows("select distinct app from objects where account=? and deleted=0 and app!=''", a.ID)
	for _, app_row := range apps_rows {
		app := app_by_id(row_string(app_row, "app"))
		if app == nil {
			continue
		}
		result, err := activitypub_call(user, app, "activitypub/featured", app_call_on(a.Domain, Map{"account": a.ID}))
		if err != nil {
			debug("ActivityPub featured from %s: %v", app.id, err)
			continue
		}
		for _, remote := range object_strings(result) {
			id, object_row := object_get(db, actor_id, a.ID, remote)
			if id == "" {
				// A group pins its members' posts, which are objects of
				// theirs: named by id for the reader to fetch.
				if account_group(row) && activitypub_remote_ok(remote) {
					items = append(items, remote)
				}
				continue
			}
			if object_row["deleted"].(int64) != 0 || !activitypub_visible(c, db, user, a, object_row) {
				continue
			}
			object_row["app"] = app.id
			if object := activitypub_object_document(user, a, row, object_row); object != nil {
				items = append(items, object)
			}
		}
	}
	activitypub_json(c, http.StatusOK, map[string]any{"@context": activitypub_context, "id": actor_id + "/featured", "type": "OrderedCollection", "totalItems": len(items), "orderedItems": items})
}

// activitypub_outbox answers the account's outbox: the collection with its
// count and first page, and a page of Create activities wrapping the objects
// as the apps give them now, newest first.
func activitypub_outbox(c *gin.Context, user *User, a *actor, row map[string]any) {
	db := db_user(user, "user")
	defer db.close()
	actor_id := account_url(a.Domain, a.ID)
	outbox := actor_id + "/outbox"
	// The outbox shows what the account published for everyone, as
	// Mastodon's does: a direct message or a post for followers alone is not
	// listed, nor counted.
	public := "%" + json_encode(activitystreams_public) + "%"
	if c.Query("page") == "" {
		n, _ := db.row("select count(*) as n from objects where account=? and deleted=0 and addressing like ?", a.ID, public)
		activitypub_json(c, http.StatusOK, map[string]any{"@context": activitystreams, "id": outbox, "type": "OrderedCollection", "totalItems": row_int(n, "n"), "first": outbox + "?page=true"})
		return
	}
	// A page goes on from the last of the one before by its time and id, as
	// many objects can share a second: before=<created>.<id>, or the time
	// alone, which pages from the start of that second.
	cursor := c.Query("before")
	text, after, _ := strings.Cut(cursor, ".")
	before, _ := strconv.ParseInt(text, 10, 64)
	query := "select id, app, type, addressing, created, updated, deleted from objects where account=? and deleted=0 and addressing like ?"
	args := []any{a.ID, public}
	switch {
	case before > 0 && after != "":
		query += " and (created<? or (created=? and id<?))"
		args = append(args, before, before, after)
	case before > 0:
		query += " and created<?"
		args = append(args, before)
	}
	query += " order by created desc, id desc limit ?"
	args = append(args, activitypub_page)
	rows, _ := db.rows(query, args...)
	items := []map[string]any{}
	last, final := int64(0), ""
	for _, object_row := range rows {
		last, final = row_int(object_row, "created"), row_string(object_row, "id")
		if activity := object_activity(object_row); activity != nil {
			// An activity the account sent whole (mochi.account.activity),
			// kept as it went out.
			items = append(items, activity)
			continue
		}
		if announce := activitypub_announce(actor_id, object_row); announce != nil {
			items = append(items, announce)
			continue
		}
		object := activitypub_object_document(user, a, row, object_row)
		if object == nil {
			continue
		}
		remote, _ := object["id"].(string)
		items = append(items, map[string]any{
			"id":        remote + "/activity",
			"type":      "Create",
			"actor":     actor_id,
			"published": object["published"],
			"to":        object["to"],
			"cc":        object["cc"],
			"object":    object,
		})
	}
	page := map[string]any{"@context": activitypub_context, "id": outbox + "?page=true", "type": "OrderedCollectionPage", "partOf": outbox, "orderedItems": items}
	if before > 0 {
		page["id"] = outbox + "?page=true&before=" + url.QueryEscape(cursor)
	}
	if len(rows) == activitypub_page && last > 0 {
		page["next"] = outbox + "?page=true&before=" + strconv.FormatInt(last, 10) + "." + url.QueryEscape(final)
	}
	activitypub_json(c, http.StatusOK, page)
}

// === The inbox ===

// activitypub_actor_of reads an activity's actor: a string, or an object with
// an id.
func activitypub_actor_of(v any) string {
	switch value := v.(type) {
	case string:
		return value
	case map[string]any:
		id, _ := value["id"].(string)
		return id
	}
	return ""
}

// activitypub_remote_ok says whether an identifier is a remote fediverse id:
// an https URL, or an http one on a loopback host under the development
// switch that admits private addresses, so a stand-in server under test can
// act. Its host must be one the transport can dial (url_host), so no two ids
// on hosts IDNA refuses share an empty host in the same-host checks.
func activitypub_remote_ok(id string) bool {
	if activitypub_host_of(id) == "" {
		return false
	}
	if author_network(id) == "fediverse" {
		return true
	}
	if url_allow_private && strings.HasPrefix(id, "http://") {
		u, err := url.Parse(id)
		return err == nil && u.Hostname() != "" && u.User == nil
	}
	return false
}

// activitypub_host_of is the host a remote id or key URL names, as the
// transport dials it (url_host).
func activitypub_host_of(id string) string {
	u, err := url.Parse(id)
	if err != nil {
		return ""
	}
	return url_host(u.Hostname())
}

// activitypub_received records an activity id as seen by an account, and says
// whether that account saw it before. An activity reaches the server once per
// inbox it is sent to - an account's own, and the shared inbox of each domain
// the server's accounts are on - so it is a duplicate only for an account it
// was already given to. An id is its actor's to give, so it is kept with the
// actor (activitypub_seen): one actor's activity never stands for another's
// sent under the same id. The ids are the user's, kept in their networks.db.
func activitypub_received(user *User, remote string, id string, account string) bool {
	db := db_user(user, "networks")
	defer db.close()
	key := activitypub_seen(remote, id)
	if seen, _ := db.exists("select 1 from seen where id=? and account=?", key, account); seen {
		return true
	}
	db.exec("insert or ignore into seen (id, account, created) values (?, ?, ?)", key, account, now())
	return false
}

// activitypub_seen is how an activity is kept in the seen table: its actor and
// its id, apart by a space, which neither holds.
func activitypub_seen(remote string, id string) string {
	return remote + " " + id
}

// activitypub_inbox takes one activity for an account, or for the shared
// inbox (user and a nil), and answers 202 for whatever it takes and drops.
// Order: the body and its shape, the actor's host against the blocks, the
// signature and the key's owner, the activity's id against the actor's host,
// the user's blocks and mutes, the duplicate check, then the dispatch.
func activitypub_inbox(c *gin.Context, user *User, a *actor) {
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, activitypub_body_maximum+1))
	if err != nil || len(body) > activitypub_body_maximum {
		respond_error(c, http.StatusRequestEntityTooLarge, "too_large", "errors.body_too_large", nil)
		return
	}
	var activity map[string]any
	if err := json.Unmarshal(body, &activity); err != nil || activity == nil {
		respond_error(c, http.StatusBadRequest, "invalid", "errors.invalid_request", nil)
		return
	}
	kind, _ := activity["type"].(string)
	id, _ := activity["id"].(string)
	remote := activitypub_actor_of(activity["actor"])
	if kind == "" || !activitypub_remote_ok(remote) {
		respond_error(c, http.StatusBadRequest, "invalid", "errors.invalid_request", nil)
		return
	}
	host := activitypub_host_of(remote)

	// A server tells every server it knows when one of its accounts is
	// deleted. One whose actor no server here follows or is followed by is
	// nobody to us, and its key is gone with it, so the request is taken and
	// dropped without a fetch.
	if kind == "Delete" && activitypub_actor_of(activity["object"]) == remote && !activitypub_known(user, a, remote) {
		c.AbortWithStatus(http.StatusAccepted)
		return
	}

	if err := host_allowed(user, "fediverse", host); err != nil {
		// A blocked host learns nothing: its activity is taken and dropped.
		debug("ActivityPub inbox dropped %s from %s: %v", kind, remote, err)
		c.AbortWithStatus(http.StatusAccepted)
		return
	}
	if server_blocked(remote) {
		debug("ActivityPub inbox dropped %s from %s: blocked on this server", kind, remote)
		c.AbortWithStatus(http.StatusAccepted)
		return
	}

	// The accounts the activity is for: the one whose inbox it is, or for the
	// shared inbox those it addresses and, where it is for the actor's
	// followers, those following the actor. The first of them with a user here
	// signs the fetches the checks below make, since the sender's server may
	// give its documents to signed requests only; with none, the server's own
	// account on the domain signs them. An activity for nobody here is checked
	// all the same, so the answer says nothing of who follows whom. Whatever
	// the inbox fetches, anyone may have asked for: it is charged to a budget
	// of its own for the host, and each sending address has its share of it,
	// each request taking a unit given back once the activity verifies as the
	// host's own (network_sender), so what does not verify spends it. What
	// reading the key took comes back once the signature verifies with it,
	// before the key's owner is read, so a server whose key document is not
	// its actor's has the second read on the same share.
	base := network_sender(c.Request.Context(), rate_limit_client_ip(c))
	defer network_settled(base)
	targets, followers := []*actor{}, []*actor{}
	if a != nil {
		targets = append(targets, a)
	} else {
		targets, followers = activitypub_targets(remote, activity)
	}
	ctx := base
	signer := false
	for _, target := range append(append([]*actor{}, targets...), followers...) {
		if target_user, _ := actor_account(target.ID); target_user != nil {
			if signing := activitypub_signing(base, target_user, target.ID); resolve_signed_by(signing) != nil {
				ctx, signer = signing, true
				break
			}
		}
	}
	if !signer && domain_ours(activitypub_host(c)) {
		ctx = activitypub_server_signing(ctx, activitypub_host(c))
	}

	// A key on another host than the actor's is refused before it is fetched,
	// or anyone could have this server fetch any address, signed as the
	// account following the actor named. The key each keyId gave is kept for
	// the owner's check: the last one given is the one that verified. So is
	// what reading each took of the sender's share, of which only the key that
	// verified has its own given back.
	verified, took := map[string]string{}, map[string]int{}
	fetch := func(ctx context.Context, key_id string, fresh bool) (string, error) {
		if activitypub_host_of(key_id) != host {
			return "", fmt.Errorf("key %s is not on %s: %w", key_id, host, activitypub_key_elsewhere)
		}
		before := network_holding(ctx, host)
		public, err := signature_key_fetch(ctx, key_id, fresh)
		took[key_id] += network_holding(ctx, host) - before
		if err == nil {
			verified[key_id] = public
		}
		return public, err
	}
	// Someone deleted takes their key with them, so their Delete cannot be
	// checked: neither the signature, nor the key's owner where the key was
	// kept and their document is gone. Their server answering that they are
	// gone, asked by the server's own account so the answer is the same for
	// everyone, is proof enough to forget them, though not to hand the apps
	// what they sent. Unchecked, it is taken and dropped either way, as one
	// for an actor nobody here knows is, so the answer says nothing of who
	// follows whom. The asking is the sender's doing, and takes its unit of
	// their share as any of their requests does; one that could not be asked
	// for now is put off, as a key that could not be read is.
	departed := kind == "Delete" && activitypub_actor_of(activity["object"]) == remote
	unchecked := func(err error) {
		if activitypub_deferred(c, err) {
			return
		}
		asking := base
		if domain_ours(activitypub_host(c)) {
			asking = activitypub_server_signing(asking, activitypub_host(c))
		}
		gone, failure := activitypub_gone(asking, remote)
		if failure != nil && activitypub_deferred(c, failure) {
			return
		}
		if gone {
			for _, target := range append(targets, followers...) {
				if target_user, _ := actor_account(target.ID); target_user != nil {
					activitypub_forget(target_user, target.ID, remote)
				}
			}
			debug("ActivityPub inbox took the Delete of %s, gone", remote)
		} else {
			debug("ActivityPub inbox dropped the Delete of %s, not checked: %v", remote, err)
		}
		c.AbortWithStatus(http.StatusAccepted)
	}
	key_id, err := signature_verify(ctx, c.Request, body, fetch)
	if err == nil && activitypub_host_of(key_id) == host {
		network_signed(base, host, took[key_id])
	}
	if err != nil && departed {
		unchecked(err)
		return
	}
	if err != nil && kind == "Delete" && errors.Is(err, activitypub_key_elsewhere) {
		// A Delete signed by another server than its actor's is one that
		// server forwards from a thread it holds (ActivityPub 7.1.2). Whatever
		// of the actor's it could take back came here from the actor's own
		// server, which sends its Delete here too. Refused, it was sent again
		// and again; it is taken and dropped, and nothing is fetched on its
		// word. One also signed by the actor's own key, which could not be
		// read for now, is put off as any other is.
		if activitypub_deferred(c, err) {
			return
		}
		debug("ActivityPub inbox dropped the forwarded Delete of %s by %s", activitypub_actor_of(activity["object"]), remote)
		c.AbortWithStatus(http.StatusAccepted)
		return
	}
	if err != nil {
		debug("ActivityPub inbox refused %s from %s: %v", kind, remote, err)
		if !activitypub_deferred(c, err) {
			respond_error(c, http.StatusUnauthorized, "signature", "errors.signature_invalid", nil)
		}
		return
	}
	// The key must belong to the actor: the same host at least, and the
	// actor's own document must list the key that verified
	// (activitypub_key_owner). An owner that could not be read for now is put
	// off, as a key that could not be. What reading the owner takes of the
	// sender's share is given back once the key is the actor's
	// (network_verified), after which the activity's own fetches from the
	// host take nothing; a key that is definitely not the actor's leaves it
	// spent and is counted (network_disowned).
	owned := false
	if activitypub_host_of(key_id) == host {
		owned, err = activitypub_key_owner(ctx, key_id, verified[key_id], remote)
	}
	switch {
	case owned:
		network_verified(base, host)
	case activitypub_definite(err):
		network_disowned(base, host)
	}
	if !owned && departed {
		if err == nil {
			err = fmt.Errorf("key %s is not %s's", key_id, remote)
		}
		unchecked(err)
		return
	}
	if err != nil && activitypub_deferred(c, err) {
		return
	}
	if !owned {
		debug("ActivityPub inbox refused %s: key %s is not %s's", kind, key_id, remote)
		respond_error(c, http.StatusUnauthorized, "signature", "errors.signature_invalid", nil)
		return
	}

	// An activity's id is its actor's server's to give: one on another host
	// is taken and dropped, before it is kept as seen, so nobody marks as
	// seen an id another server will use.
	if id != "" && activitypub_host_of(id) != host {
		debug("ActivityPub inbox dropped %s from %s: its id %s is on another host", kind, remote, id)
		c.AbortWithStatus(http.StatusAccepted)
		return
	}

	// The actor's followers here are given what is for them.
	if len(followers) > 0 {
		addressed, err := activitypub_for_followers(ctx, remote, kind, activity)
		if err != nil && activitypub_deferred(c, err) {
			return
		}
		if addressed {
			targets = append(targets, followers...)
		}
	}

	var later error
	for _, target := range targets {
		target_user, _ := actor_account(target.ID)
		if target_user == nil {
			continue
		}
		if err := host_allowed(target_user, "fediverse", host); err != nil {
			continue
		}
		// A blocked person is nobody to the user; a muted one may still
		// follow and unfollow, and nothing else of theirs is taken.
		if actor_blocked(target_user, remote) || (actor_muted(target_user, remote) && !activitypub_following(kind, activity)) {
			debug("ActivityPub inbox dropped %s from %s: blocked or muted by %s", kind, remote, target_user.UID)
			continue
		}
		if id != "" && activitypub_received(target_user, remote, id, target.ID) {
			continue
		}
		if err := activitypub_dispatch(activitypub_signing(base, target_user, target.ID), target_user, target, remote, kind, activity, body); err != nil {
			// Not taken for this account for now: forgotten as seen, so
			// the activity sent again is.
			db_user_brief(target_user, "networks").exec("delete from seen where id=? and account=?", activitypub_seen(remote, id), target.ID)
			later = err
		}
	}
	if later != nil && activitypub_deferred(c, later) {
		return
	}
	c.AbortWithStatus(http.StatusAccepted)
}

// activitypub_key_elsewhere is the inbox's refusal of a signature by a key on
// another host than the activity's actor.
var activitypub_key_elsewhere = errors.New("the key is not on the actor's host")

// activitypub_withheld is a follower whose server would not give their
// document even to a signed request, as GoToSocial will not while it is still
// reading the account's own. Their Follow is put off for their server to send
// again, since without the document there is no inbox to accept it at.
var activitypub_withheld = errors.New("the follower's server would not give their document")

// activitypub_deferred answers a request as one to send again later when what
// it needs could not be read for now - this server's own limit on requests to
// the sender's host, which a burst of new people from one large server
// reaches, or that host failing: 429 or 503 with Retry-After, which senders
// retry, where a 401 or a 202 that took nothing loses the activity. Says
// whether it answered.
func activitypub_deferred(c *gin.Context, err error) bool {
	var limited *RateLimitError
	switch {
	case errors.As(err, &limited):
		retry := limited.Retry
		if retry <= 0 {
			retry = int(resolve_cache_transient.Seconds())
		}
		c.Header("Retry-After", strconv.Itoa(retry))
		c.AbortWithStatus(http.StatusTooManyRequests)
	case resolve_transient(err), errors.Is(err, activitypub_withheld):
		c.Header("Retry-After", strconv.Itoa(int(resolve_cache_transient.Seconds())))
		c.AbortWithStatus(http.StatusServiceUnavailable)
	default:
		return false
	}
	return true
}

// activitypub_following says whether an activity is a Follow or the Undo of
// one.
func activitypub_following(kind string, activity map[string]any) bool {
	if kind == "Follow" {
		return true
	}
	if kind == "Undo" {
		object, _ := activity["object"].(map[string]any)
		return object != nil && object["type"] == "Follow"
	}
	return false
}

// activitypub_known says whether a remote actor is anyone to the account, or
// to any account for the shared inbox: a follower, or someone followed.
func activitypub_known(user *User, a *actor, remote string) bool {
	if a != nil && user != nil {
		db := db_user(user, "user")
		defer db.close()
		follower, _ := db.exists("select 1 from followers where account=? and actor=?", a.ID, remote)
		followed, _ := db.exists("select 1 from following where account=? and actor=?", a.ID, remote)
		return follower || followed
	}
	rows, _ := networks_database().rows("select distinct user from follows where actor=?", remote)
	quiet := activitypub_quiet()
	for _, row := range rows {
		uid := row_string(row, "user")
		if !quiet[uid] && activitypub_user_live(uid) != nil {
			return true
		}
	}
	return false
}

// The server's networks.db keeps an index of who follows whom across users,
// follows: a row for each following and followers row of each user's
// user.db, by the remote actor it names, so an activity at the shared inbox
// finds the accounts it concerns by one indexed read rather than a read of
// every user's database. The user's rows are the record; follows_index brings
// the index into line with them after each change, actors_rebuild at each
// start, and a user's rows go with the user.

// follows_tables lays the index for a new install; db_upgrade_40 lays the same.
func follows_tables(db *DB) {
	db.exec("create table if not exists follows (actor text not null, account text not null, user text not null, direction text not null, primary key (actor, account, direction))")
	db.exec("create index if not exists follows_user on follows(user, account)")
}

// follows_index brings the index into line with a user's following and
// followers rows: those of one account and actor, of every account for an
// actor (account empty), of one account (actor empty), or all of them (both
// empty). A row is keyed by its account and actor alone, so whose it is goes
// by the account's actor: rows naming an account id another user's actor
// holds, live or a tombstone, as a restore bundle may name, are not indexed;
// the account's own user's row takes the key from any other user's; and one
// whose account has no actor yet takes it only while it is free.
func follows_index(user *User, account string, actor string) {
	if user == nil {
		return
	}
	where, args := "1=1", []any{}
	if account != "" {
		where += " and account=?"
		args = append(args, account)
	}
	if actor != "" {
		where += " and actor=?"
		args = append(args, actor)
	}
	held := lock("follows " + user.UID)
	held.Lock()
	defer held.Unlock()
	db := db_user(user, "user")
	defer db.close()
	index := networks_database()
	index.exec("delete from follows where user=? and "+where, append([]any{user.UID}, args...)...)
	owners := map[string]string{}
	for _, direction := range []string{"following", "followers"} {
		rows, _ := db.rows("select account, actor from "+direction+" where "+where, args...)
		for _, row := range rows {
			id := row_string(row, "account")
			owner, known := owners[id]
			if !known {
				if a := actor_get(id); a != nil {
					owner = a.User
				}
				owners[id] = owner
			}
			switch owner {
			case user.UID:
				index.exec("insert into follows (actor, account, user, direction) values (?, ?, ?, ?) on conflict (actor, account, direction) do update set user=excluded.user", row_string(row, "actor"), id, user.UID, direction)
			case "":
				index.exec("insert or ignore into follows (actor, account, user, direction) values (?, ?, ?, ?)", row_string(row, "actor"), id, user.UID, direction)
			}
		}
	}
}

// follows_user_gone drops a user's rows from the index, with the user.
func follows_user_gone(uid string) {
	networks_database().exec("delete from follows where user=?", uid)
}

// activitypub_quiet is the quiet users (user_quiet), whom the lookups across
// users pass over before loading them.
func activitypub_quiet() map[string]bool {
	quiet := map[string]bool{}
	marks := strings.TrimSuffix(strings.Repeat("?, ", len(user_quiet_statuses)), ", ")
	statuses := make([]any, len(user_quiet_statuses))
	for i, status := range user_quiet_statuses {
		statuses[i] = status
	}
	rows, _ := db_open("db/users.db").rows("select uid from users where status in ("+marks+")", statuses...)
	for _, row := range rows {
		quiet[row_string(row, "uid")] = true
	}
	return quiet
}

// activitypub_user_live loads a user the loops across users found related to
// a remote actor, or nil for one gone, suspended or quiet.
func activitypub_user_live(uid string) *User {
	u := user_by_uid(uid)
	if u == nil || user_quiet(u) {
		return nil
	}
	return u
}

// activitypub_key_owner checks that a key that verified a signature, public,
// is the actor's, both ways: the document the key was read from names the
// actor as its owner, and the actor's own document, served at its id, lists
// the key by its keyId. Where the key was read from that document itself, as
// Mastodon and Lemmy publish keys under the actor's id, it is confirmed as it
// is read; a key with a document of its own, as GoToSocial publishes one, is
// confirmed by fetching the actor's. Only an owner so confirmed is kept with
// the key. The error is why the owner could not be read, for the caller to
// tell a failure that may pass from a refusal.
func activitypub_key_owner(ctx context.Context, key_id string, public string, remote string) (bool, error) {
	owner, claimed, err := signature_key_owner(ctx, key_id, public)
	if err != nil {
		return false, err
	}
	if owner != "" {
		return owner == remote, nil
	}
	if claimed != remote {
		return false, nil
	}
	listed, err := signature_key_listed(ctx, remote, key_id, public)
	if err != nil || !listed {
		return false, err
	}
	signature_key_confirm(key_id, public, remote)
	return true, nil
}

// activitypub_objects reads the ids an activity's object names: one object or
// a list of them, each an id or an object with one.
func activitypub_objects(v any) []string {
	var ids []string
	for _, item := range object_list_any(v) {
		if id := activitypub_actor_of(item); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// activitypub_public says whether addresses name the public collection, in
// any of the forms ActivityStreams allows.
func activitypub_public(addresses []string) bool {
	for _, address := range addresses {
		if address == activitystreams_public || address == "as:Public" || address == "Public" {
			return true
		}
	}
	return false
}

// activitypub_addresses lists whom an activity and the object it carries are
// addressed to: to, cc and audience of each.
func activitypub_addresses(activity map[string]any) []string {
	var addresses []string
	for _, key := range []string{"to", "cc", "audience"} {
		addresses = append(addresses, object_strings(activity[key])...)
	}
	if object, ok := activity["object"].(map[string]any); ok {
		for _, key := range []string{"to", "cc", "audience"} {
			addresses = append(addresses, object_strings(object[key])...)
		}
	}
	return addresses
}

// activitypub_for_followers says whether a shared-inbox activity is for its
// actor's followers: addressed to the public or to the actor's followers
// collection, the one its document names or, before that is read, the
// /followers under its id; or of a kind that is for them by nature, carrying
// no addressing of its own - a Delete, a Move, an Update of the actor. An
// activity addressed only to people is for them alone. The actor's document
// is read only where an address on its host could be its collection. The
// error is why it could not be read.
func activitypub_for_followers(ctx context.Context, remote string, kind string, activity map[string]any) (bool, error) {
	switch kind {
	case "Delete", "Move":
		return true, nil
	case "Update":
		if activitypub_actor_of(activity["object"]) == remote {
			return true, nil
		}
	}
	addresses := activitypub_addresses(activity)
	if activitypub_public(addresses) || slices.Contains(addresses, remote+"/followers") {
		return true, nil
	}
	host := activitypub_host_of(remote)
	unknown := false
	for _, address := range addresses {
		if address != remote && activitypub_host_of(address) == host {
			unknown = true
		}
	}
	if !unknown {
		return false, nil
	}
	r, err := author_resolve(ctx, remote)
	if err != nil {
		return false, err
	}
	return r.Followers != "" && slices.Contains(addresses, r.Followers), nil
}

// activitypub_targets finds the accounts a shared-inbox activity is for: those
// named by its object (a Follow, or the people and posts a Flag names), to, cc
// or audience, directly or as their followers collection; and, apart, those
// following its actor, to whom a post addressed to the actor's followers is
// delivered this way (activitypub_for_followers). A Delete names only the
// public, so it is also for the accounts holding a copy of its object, or for
// an actor deleting themselves, those they follow.
func activitypub_targets(remote string, activity map[string]any) ([]*actor, []*actor) {
	seen := map[string]bool{}
	var targets []*actor
	add := func(a *actor) {
		if !seen[a.ID] {
			seen[a.ID] = true
			targets = append(targets, a)
		}
	}
	if kind, _ := activity["type"].(string); kind == "Delete" {
		object := activitypub_actor_of(activity["object"])
		if object == remote {
			for _, a := range activitypub_followed_by(remote) {
				add(a)
			}
		} else if object != "" {
			rows, _ := networks_database().rows("select account from copies where object=? and actor=?", object, remote)
			for _, row := range rows {
				if a := actor_get(row_string(row, "account")); a != nil && a.Deleted == 0 && a.Network == "fediverse" {
					add(a)
				}
			}
		}
	}
	consider := func(address string) {
		u, err := url.Parse(address)
		if err != nil || !strings.HasPrefix(u.Path, "/~") {
			return
		}
		id := strings.TrimPrefix(u.Path, "/~")
		id, _, _ = strings.Cut(id, "/")
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		if a := actor_get(id); a != nil && a.Deleted == 0 && a.Network == "fediverse" && a.Domain == url_host(u.Hostname()) {
			targets = append(targets, a)
		}
	}
	for _, object := range activitypub_objects(activity["object"]) {
		consider(object)
	}
	for _, key := range []string{"to", "cc", "audience"} {
		for _, address := range object_strings(activity[key]) {
			consider(address)
		}
	}
	if object, ok := activity["object"].(map[string]any); ok {
		for _, key := range []string{"to", "cc", "audience", "object"} {
			for _, address := range object_strings(object[key]) {
				consider(address)
			}
		}
		// A public reply is for the account whose post or comment it
		// answers, mentioned or not: Mastodon sends a public reply to that
		// account's inbox addressed to no one but the public and the
		// replier's followers. A reply addressed only to people or to the
		// replier's followers is for those it names.
		if activitypub_public(activitypub_addresses(activity)) {
			consider(activitypub_actor_of(object["inReplyTo"]))
		}
	}
	taken := map[string]bool{}
	for _, a := range targets {
		taken[a.ID] = true
	}
	var followers []*actor
	for _, a := range activitypub_followers_of(remote) {
		if !taken[a.ID] {
			taken[a.ID] = true
			followers = append(followers, a)
		}
	}
	return targets, followers
}

// activitypub_followers_of lists the live accounts here that follow a remote
// actor, across users.
func activitypub_followers_of(remote string) []*actor {
	return activitypub_related(remote, "following")
}

// activitypub_followed_by lists the live accounts here that a remote actor
// follows, across users.
func activitypub_followed_by(remote string) []*actor {
	return activitypub_related(remote, "followers")
}

// activitypub_related lists the live fediverse accounts across users whose
// rows in one direction name a remote actor, from the index (follows).
func activitypub_related(remote string, direction string) []*actor {
	var found []*actor
	rows, _ := networks_database().rows("select account, user from follows where actor=? and direction=?", remote, direction)
	quiet := activitypub_quiet()
	live := map[string]bool{}
	for _, row := range rows {
		uid := row_string(row, "user")
		if quiet[uid] {
			continue
		}
		if _, known := live[uid]; !known {
			live[uid] = activitypub_user_live(uid) != nil
		}
		if !live[uid] {
			continue
		}
		if a := actor_get(row_string(row, "account")); a != nil && a.Deleted == 0 && a.Network == "fediverse" && a.User == uid {
			found = append(found, a)
		}
	}
	return found
}

// activitypub_dispatch acts on one verified activity for one account: a
// Follow is accepted, an Undo of a Follow forgets the follower, an Accept or
// Reject settles a follow the account sent, a Move by someone followed sends
// the follow on to where they went, a Flag about a person is a report for the
// administrators, and anything else is queued for the apps. A post from
// someone the account does not follow is remembered as a copy, and someone
// deleting themselves is followed and followed by no more.
// An error is a failure that may pass, for the sender to send again.
func activitypub_dispatch(ctx context.Context, user *User, a *actor, remote string, kind string, activity map[string]any, body []byte) error {
	actor_id := account_url(a.Domain, a.ID)
	db := db_user(user, "user")
	defer db.close()
	switch kind {
	case "Follow":
		if activitypub_actor_of(activity["object"]) != actor_id {
			return nil
		}
		r, err := author_resolve(ctx, remote)
		if err == nil && resolve_partial(r) && resolve_signed_by(ctx) != nil {
			err = activitypub_withheld
		}
		if err != nil || r.Inbox == "" {
			debug("ActivityPub follow from %s not resolved: %v", remote, err)
			if resolve_transient(err) || errors.Is(err, activitypub_withheld) {
				return err
			}
			return nil
		}
		db.exec("insert into followers (account, actor, inbox, shared, created) values (?, ?, ?, ?, ?) on conflict(account, actor) do update set inbox=excluded.inbox, shared=excluded.shared", a.ID, remote, r.Inbox, r.Shared, now())
		follows_index(user, a.ID, remote)
		mastodon_keep(user, a, r)
		follow := map[string]any{"id": activity["id"], "type": "Follow", "actor": remote, "object": actor_id}
		accept := map[string]any{
			"@context": activitystreams,
			"id":       actor_id + "#accepts/follows/" + uid(),
			"type":     "Accept",
			"actor":    actor_id,
			"to":       []string{remote},
			"object":   follow,
		}
		deliver(user, a.ID, "fediverse", []string{r.Inbox}, []byte(json_encode(accept)))
		// The apps hear of the follow too, to tell the person.
		inbound_add(user, a.ID, remote, kind, body)
	case "Undo":
		object, _ := activity["object"].(map[string]any)
		if object == nil {
			return nil
		}
		if object["type"] == "Follow" && activitypub_actor_of(object["actor"]) == remote && activitypub_actor_of(object["object"]) == actor_id {
			db.exec("delete from followers where account=? and actor=?", a.ID, remote)
			follows_index(user, a.ID, remote)
			mastodon_forget(user, remote)
			return nil
		}
		inbound_add(user, a.ID, remote, kind, body)
	case "Accept":
		object, _ := activity["object"].(map[string]any)
		if object != nil && object["type"] == "Follow" && activitypub_actor_of(object["actor"]) == actor_id {
			db.exec("update following set accepted=? where account=? and actor=?", now(), a.ID, remote)
			return nil
		}
		inbound_add(user, a.ID, remote, kind, body)
	case "Reject":
		object, _ := activity["object"].(map[string]any)
		if object != nil && object["type"] == "Follow" && activitypub_actor_of(object["actor"]) == actor_id {
			db.exec("delete from following where account=? and actor=?", a.ID, remote)
			follows_index(user, a.ID, remote)
			return nil
		}
		inbound_add(user, a.ID, remote, kind, body)
	case "Move":
		// A person the account follows has moved: the follow goes to where
		// they went, once their new identity names the old one as its own,
		// and the apps hear of it to follow suit. One whose new identity
		// could not be read for now is put off, as their server sends it
		// once.
		target := activitypub_actor_of(activity["target"])
		if activitypub_actor_of(activity["object"]) != remote || target == "" || target == remote {
			return nil
		}
		moved, err := following_move(ctx, user, a.ID, remote, target)
		if err != nil {
			return err
		}
		if moved {
			inbound_add(user, a.ID, remote, kind, body)
		}
	case "Flag":
		// A report to a community is its moderators', in the app that keeps
		// it, and theirs alone: the author of what it names, a target only
		// because the object is theirs, is not reported to the administrators
		// as well. One about a person goes to the administrators, never to
		// the person's own apps.
		if account_group(account_hosted_get(user, a.ID)) {
			inbound_add(user, a.ID, remote, kind, body)
			return nil
		}
		if activitypub_community_flagged(activity) {
			return nil
		}
		// A report is about the account only where it names the account or
		// one of its objects.
		named := false
		for _, object := range activitypub_objects(activity["object"]) {
			if object == actor_id || strings.HasPrefix(object, actor_id+"/") {
				named = true
				break
			}
		}
		if !named {
			return nil
		}
		activitypub_report(ctx, user, a, actor_id, remote, activity)
	case "Create":
		// Its Delete will name only the public, and reach the account then
		// through this copy, or through the account following its author. An
		// object is its author's server's to name: one on another host, or
		// with an id longer than any server gives, is kept no copy.
		if object := activitypub_actor_of(activity["object"]); object != "" && len(object) <= copy_length && activitypub_host_of(object) == activitypub_host_of(remote) {
			if followed, _ := db.exists("select 1 from following where account=? and actor=?", a.ID, remote); !followed {
				networks_database().exec("insert or ignore into copies (object, account, actor, created) values (?, ?, ?, ?)", object, a.ID, remote, now())
			}
		}
		inbound_add(user, a.ID, remote, kind, body)
	case "Delete":
		if object := activitypub_actor_of(activity["object"]); object == remote {
			activitypub_forget(user, a.ID, remote)
		} else {
			networks_database().exec("delete from copies where object=? and account=? and actor=?", object, a.ID, remote)
		}
		inbound_add(user, a.ID, remote, kind, body)
	default:
		inbound_add(user, a.ID, remote, kind, body)
	}
	return nil
}

// activitypub_forget drops someone deleted from an account: as a follower, as
// someone followed, and the copies of what they sent it.
func activitypub_forget(user *User, account string, remote string) {
	db := db_user(user, "user")
	defer db.close()
	db.exec("delete from followers where account=? and actor=?", account, remote)
	db.exec("delete from following where account=? and actor=?", account, remote)
	follows_index(user, account, remote)
	networks_database().exec("delete from copies where account=? and actor=?", account, remote)
	mastodon_forget(user, remote)
}

// activitypub_gone says whether a remote actor's server answers that the
// actor is gone (410). A 404 is not taken for it: a live server answers one
// in passing, behind a restart or a moved host. The error is why the server
// could not be asked, or answer, for now.
func activitypub_gone(ctx context.Context, remote string) (bool, error) {
	_, err := resolve_fetch(ctx, remote, "application/activity+json, application/ld+json")
	var refusal *resolve_refusal
	if errors.As(err, &refusal) && refusal.Status == http.StatusGone {
		return true, nil
	}
	if err != nil && resolve_transient(err) {
		return false, err
	}
	return false, nil
}

// activitypub_community_flagged says whether a Flag is addressed to a
// community hosted here, as Lemmy addresses a report to the community it was
// made in.
func activitypub_community_flagged(activity map[string]any) bool {
	for _, key := range []string{"to", "cc", "audience"} {
		for _, address := range object_strings(activity[key]) {
			u, err := url.Parse(address)
			if err != nil || !strings.HasPrefix(u.Path, "/~") {
				continue
			}
			id, _, _ := strings.Cut(strings.TrimPrefix(u.Path, "/~"), "/")
			a := actor_get(id)
			if a == nil || a.Deleted != 0 || a.Network != "fediverse" || a.Domain != url_host(u.Hostname()) {
				continue
			}
			if owner := user_by_uid(a.User); owner != nil && account_group(account_hosted_get(owner, a.ID)) {
				return true
			}
		}
	}
	return false
}

// activitypub_report keeps a Flag about a hosted account as a report: the
// objects it names other than the account, and the reporter's words. The
// reporter is shown by the address their server publishes, or its host,
// since a server reports as a representative of its own.
func activitypub_report(ctx context.Context, user *User, a *actor, actor_id string, remote string, activity map[string]any) {
	var objects []string
	list, single := activity["object"].([]any)
	if !single {
		list = []any{activity["object"]}
	}
	for _, item := range list {
		if id := activitypub_actor_of(item); id != "" && id != actor_id {
			objects = append(objects, id)
		}
	}
	comment, _ := activity["content"].(string)
	host := activitypub_host_of(remote)
	if report_full(host, remote) {
		debug("Report from %s dropped: %d waiting", remote, report_open_maximum)
		return
	}
	name := host
	if r, err := author_resolve(ctx, remote); err == nil && r.Address != "" && r.Type == "person" {
		name = r.Address
	}
	report_add(report{
		Network:  "fediverse",
		Reporter: remote,
		Person:   actor_id,
		User:     user.UID,
		Objects:  objects,
		Comment:  html_text(comment),
		Content:  activitypub_report_text(user, a, actor_id, objects),
		Names:    map[string]string{remote: name, actor_id: "@" + a.Handle + "@" + a.Domain},
		Host:     host,
	})
}

// activitypub_report_text is the text of the reported objects that are the
// account's own posts, as their apps hold them now, so the administrator reads
// what was complained of; a post since deleted, a boost or another activity
// of the account's, and anything elsewhere add nothing. Each post is asked
// for once, and no more once the text is as long as a report keeps.
func activitypub_report_text(user *User, a *actor, actor_id string, objects []string) string {
	db := db_user(user, "user")
	defer db.close()
	var texts []string
	seen := map[string]bool{}
	length := 0
	for i, object := range objects {
		if i >= report_objects_maximum || length >= report_content_maximum {
			break
		}
		id, found := strings.CutPrefix(object, actor_id+"/")
		if !found || id == "" || strings.ContainsAny(id, "/?#") || seen[id] {
			continue
		}
		seen[id] = true
		object_row, _ := db.row("select id, app, type, addressing, created, updated, deleted from objects where id=? and account=?", id, a.ID)
		if object_row == nil || row_int(object_row, "deleted") != 0 || object_activity(object_row) != nil || activitypub_announce(actor_id, object_row) != nil {
			continue
		}
		document := activitypub_object_document(user, a, nil, object_row)
		if document == nil {
			continue
		}
		text, _ := document["content"].(string)
		if text = html_text(text); text == "" {
			text, _ = document["name"].(string)
		}
		if text = strings.TrimSpace(text); text != "" {
			texts = append(texts, text)
			length += len(text) + 2
		}
	}
	return strings.Join(texts, "\n\n")
}

// === The inbound queue ===
//
// What the inbox takes beyond follows is queued per account and handed to the
// apps of the user's feeds, forums and chat services in batches, one account
// at a time in turn, so one account's flood never starves another's.

var inbound_wake_ch = make(chan struct{}, 1)

// inbound_add queues an activity for an account's apps.
func inbound_add(user *User, account string, remote string, kind string, body []byte) {
	networks_database().exec("insert into inbound (id, user, account, actor, type, body, created) values (?, ?, ?, ?, ?, ?, ?)", uid(), user.UID, account, remote, kind, string(body), now())
	select {
	case inbound_wake_ch <- struct{}{}:
	default:
	}
}

// inbound_manager hands queued activities to the apps, woken by the inbox or
// every inbound_poll.
func inbound_manager() {
	for {
		handled := 0
		guard("ActivityPub inbound", nil, func() { handled = inbound_process() })
		if handled > 0 {
			continue
		}
		select {
		case <-time.After(inbound_poll):
		case <-inbound_wake_ch:
		}
	}
}

var inbound_lock sync.Mutex

// inbound_process takes one batch for each account with rows waiting, oldest
// account first, and returns how many rows it handled. A batch is taken from
// the queue before it is offered to the apps, in one transaction, so a batch
// the queue refuses to give up is offered to no app and ends the pass as one
// that handled nothing: the manager waits its poll before trying it again,
// and no app hears the same rows over and over while deletes fail. A stop
// between the taking and the offering loses that batch, as a stop part way
// through offering it did. An app's error is logged and does not hold the
// queue.
func inbound_process() int {
	inbound_lock.Lock()
	defer inbound_lock.Unlock()
	db := networks_database()
	accounts, _ := db.rows("select account, user, min(created) as oldest from inbound group by account order by oldest limit 100")
	handled := 0
	for _, row := range accounts {
		account, user_id := row_string(row, "account"), row_string(row, "user")
		rows, err := inbound_take(db, account)
		if err != nil {
			warn("ActivityPub inbound for account %s not taken from the queue: %v", account, err)
			return 0
		}
		if len(rows) == 0 {
			continue
		}
		activities := make([]any, 0, len(rows))
		for _, r := range rows {
			var activity any
			if err := json.Unmarshal([]byte(row_string(r, "body")), &activity); err == nil {
				activities = append(activities, map[string]any{"actor": row_string(r, "actor"), "type": row_string(r, "type"), "activity": activity})
			}
		}
		user := user_by_uid(user_id)
		if user != nil && !user_quiet(user) && len(activities) > 0 {
			// An account's activities are posts, community traffic and
			// direct messages, so the feeds, forums and chat services' apps
			// each hear them all and keep what is their own; an app bound to
			// two of them hears them once.
			for _, a := range apps_for_function(user, "activitypub/receive") {
				if _, err := activitypub_call(user, a, "activitypub/receive", app_call_on(actor_domain(user, account), Map{"account": account, "activities": activities})); err != nil {
					info("ActivityPub receive in %s for account %s: %v", a.id, account, err)
				}
			}
		}
		handled += len(rows)
	}
	return handled
}

// inbound_take reads an account's next batch of inbound rows, oldest first,
// and deletes them, in one transaction: the batch is answered only once the
// queue has given it up, and on an error none of it is.
func inbound_take(db *DB, account string) ([]map[string]any, error) {
	tx, err := db.internal.Beginx()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var rows []map[string]any
	found, err := tx.Queryx("select id, actor, type, body from inbound where account=? order by created limit ?", account, inbound_batch)
	if err != nil {
		return nil, err
	}
	for found.Next() {
		row := map[string]any{}
		if err := found.MapScan(row); err != nil {
			found.Close()
			return nil, err
		}
		// Text the driver hands back as bytes is read as text, as rows does.
		for column, value := range row {
			if bytes, ok := value.([]byte); ok {
				row[column] = string(bytes)
			}
		}
		rows = append(rows, row)
	}
	err = found.Err()
	found.Close()
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if _, err := tx.Exec("delete from inbound where id=?", row_string(row, "id")); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return rows, nil
}

// === Removal ===

// activitypub_follower_inboxes lists where an account's followers are reached:
// a server's shared inbox once for all its followers, else each one's own.
func activitypub_follower_inboxes(user *User, account string) []string {
	inboxes := []string{}
	seen := map[string]bool{}
	rows, _ := db_user_brief(user, "user").rows("select inbox, shared from followers where account=?", account)
	for _, row := range rows {
		inbox := row_string(row, "shared")
		if inbox == "" {
			inbox = row_string(row, "inbox")
		}
		if inbox != "" && !seen[inbox] {
			seen[inbox] = true
			inboxes = append(inboxes, inbox)
		}
	}
	return inboxes
}

// activitypub_update_send sends a hosted account's document as it stands to
// its followers' servers as an Update, so the copy each keeps - its name,
// avatar, summary, links, key and aliases - follows the account. Returns how
// many deliveries it queued.
func activitypub_update_send(user *User, account string) int {
	a := actor_get(account)
	if a == nil || a.Network != "fediverse" || a.Deleted != 0 {
		return 0
	}
	row := account_hosted_get(user, account)
	if row == nil {
		return 0
	}
	inboxes := activitypub_follower_inboxes(user, account)
	if len(inboxes) == 0 {
		return 0
	}
	actor_id := account_url(a.Domain, a.ID)
	document := activitypub_actor(user, a, row)
	delete(document, "@context")
	activity := map[string]any{
		"@context": activitystreams,
		"id":       actor_id + "#updates/" + strconv.FormatInt(now(), 10),
		"type":     "Update",
		"actor":    actor_id,
		"to":       []string{activitystreams_public},
		"object":   document,
	}
	return deliver(user, account, "fediverse", inboxes, []byte(json_encode(activity)))
}

// activitypub_account_remove is the fediverse side of removing a hosted
// account: a Delete of the actor goes to every follower's server and to each
// person it follows, whose server then drops the follow, signed with the key
// the tombstone keeps, and the id answers gone from now on. The account's own
// rows go with the account. Only the user's own live fediverse actor is ended:
// an id another user's actor holds, as a restore bundle may name, is theirs,
// and nothing of theirs is sent, marked or removed. The error is a signing
// key, or the followers and follows to tell, that could not be read, before
// anything is sent or removed: the rows would go untold. A followers or
// following table that cannot hold them, absent or lacking a column they are
// read from, as a crafted restore bundle may bring, holds none (DB.lacks).
func activitypub_account_remove(user *User, id string) error {
	a := actor_get(id)
	if a == nil || a.User != user.UID || a.Network != "fediverse" || a.Deleted != 0 {
		return nil
	}
	actor_id := account_url(a.Domain, a.ID)
	db := db_user(user, "user")
	defer db.close()
	inboxes := []string{}
	seen := map[string]bool{}
	rows, err := follows_read(db, user, "followers", "select inbox, shared from followers where account=?", a.ID, "account", "inbox", "shared")
	if err != nil {
		return err
	}
	for _, row := range rows {
		inbox := row_string(row, "shared")
		if inbox == "" {
			inbox = row_string(row, "inbox")
		}
		if inbox != "" && !seen[inbox] {
			seen[inbox] = true
			inboxes = append(inboxes, inbox)
		}
	}
	followed, err := follows_read(db, user, "following", "select inbox from following where account=?", a.ID, "account", "inbox")
	if err != nil {
		return err
	}
	for _, row := range followed {
		if inbox := row_string(row, "inbox"); inbox != "" && !seen[inbox] {
			seen[inbox] = true
			inboxes = append(inboxes, inbox)
		}
	}
	if err := actor_remove(user, id); err != nil {
		return err
	}
	if len(inboxes) > 0 {
		activity := map[string]any{
			"@context": activitystreams,
			"id":       actor_id + "#delete",
			"type":     "Delete",
			"actor":    actor_id,
			"to":       []string{activitystreams_public},
			"object":   actor_id,
		}
		deliver(user, id, "fediverse", inboxes, []byte(json_encode(activity)))
	}
	// The actor is ended: a table that cannot hold the rows leaves the rest
	// to go all the same.
	for _, table := range []string{"followers", "following", "objects"} {
		if err := db.exec_e("delete from "+table+" where account=?", a.ID); err != nil {
			warn("Fediverse account %s of user %s: its %s not removed: %v", a.ID, user.UID, table, err)
		}
	}
	follows_index(user, a.ID, "")
	media_remove(user, a.ID)
	lemmy_pictrs_account_gone(user, a.ID)
	networks_database().exec("delete from inbound where user=? and account=?", user.UID, a.ID)
	networks_database().exec("delete from copies where account=?", a.ID)
	return nil
}

// follows_read reads one account's rows of a user's followers or following
// table, by query: a table absent, or lacking one of the columns the query
// reads, as a crafted restore bundle may bring, holds none to use (DB.lacks),
// and the read finds none. Any other failure is the read's own.
func follows_read(db *DB, user *User, table string, query string, account string, columns ...string) ([]map[string]any, error) {
	rows, err := db.rows(query, account)
	if err == nil {
		return rows, nil
	}
	if lacking, problem := db.lacks(table, columns...); problem == nil && lacking {
		info("User %s: %s table not usable, read as holding none: %v", user.UID, table, err)
		return nil, nil
	}
	return nil, err
}
