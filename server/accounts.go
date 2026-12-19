// Mochi server: Connected accounts
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.
//
// Connected accounts allow users to link external services (email, push notifications,
// AI providers, MCP servers) to their Mochi account. Apps access accounts via the
// mochi.account.* Starlark API. Secrets (API keys, tokens) are never exposed to apps;
// core handles all provider interactions internally.

package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Provider defines an account provider type
type Provider struct {
	Type         string          `json:"type"`
	Capabilities []string        `json:"capabilities"`
	Flow         string          `json:"flow"` // "form", "browser", "oauth"
	Fields       []ProviderField `json:"fields"`
	Verify       bool            `json:"verify"`
	// Link is set on a network provider whose existing accounts can be
	// linked (linked.go); provider_link reads it, since Bluesky's depends on
	// the request coming over HTTPS by a domain the server serves.
	Link *ProviderLink `json:"link,omitempty"`
}

// ProviderField defines a field in a provider's form
type ProviderField struct {
	Name string `json:"name"`
	// A core label KEY, not text. api_account_providers resolves it against the
	// caller's language before returning, the same way an app's theme labels are
	// resolved at their serialisation boundary. It was English text, which every
	// consumer then showed verbatim: lib/web's account-add form renders it as the
	// field's label, and settings/notifications interpolate it into the
	// translated errors.field_required sentence, so a Japanese user read
	// "API keyは必須です".
	Label    string `json:"label"`
	Type     string `json:"type"` // "email", "text", "password", "url"
	Required bool   `json:"required"`
	// Placeholder is normally a literal example value - a sample URL, key prefix
	// or address - which reads the same in every language and is returned as
	// written. Prose is the exception: the model fields' hint is a core label
	// key, marked by the "accounts." prefix and resolved with the label.
	Placeholder string `json:"placeholder"`
}

// A ProviderLink is how an existing account on a network provider is linked,
// beside the hosted account its handle flow creates: by a form of the fields
// given, or by the remote server's OAuth consent after the fields name the
// server or the handle (mochi.account.link).
type ProviderLink struct {
	Flow   string          `json:"flow"` // "form", "oauth"
	Fields []ProviderField `json:"fields"`
}

// providers defines all available account providers (sorted alphabetically by type).
//
// An OAuth provider's account is the identity a sign-in link names, and it
// holds the grants that link gathers beyond signing in: a Google account
// linked for sign-in and granted calendar access is one entry. Its flow is
// oauth, so it is connected by the OAuth link ceremony rather than a form,
// and mochi.account.grant asks for a further capability on it.
var providers = []Provider{
	{
		Type:         "apple",
		Capabilities: []string{"calendar"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "username", Label: "accounts.field.apple", Type: "email", Required: true, Placeholder: "you@icloud.com"},
			{Name: "password", Label: "accounts.field.password", Type: "password", Required: true, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	// A network provider is a hosted account on that network, created from a
	// handle the user holds (handles.go): the Networks page does it, so the
	// flow is "handle" and the generic account form offers none of them. The
	// same types carry linked accounts on those networks, told apart by
	// data.hosted, connected as Link says (linked.go); mastodon and lemmy are
	// linked only, since a hosted account on the fediverse is one account for
	// both, and their flow is "link".
	{
		Type:         "bluesky",
		Capabilities: []string{"network", "social"},
		Flow:         "handle",
		Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice"},
			{Name: "domain", Label: "accounts.field.domain", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
		Link: &ProviderLink{Flow: "oauth", Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice.bsky.social"},
		}},
	},
	{
		Type:         "browser",
		Capabilities: []string{"notify"},
		Flow:         "browser",
		Fields:       nil, // handled by JavaScript
		Verify:       false,
	},
	{
		Type:         "caldav",
		Capabilities: []string{"calendar"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "url", Label: "accounts.field.server", Type: "url", Required: true, Placeholder: "https://calendar.example.com"},
			{Name: "username", Label: "accounts.field.username", Type: "text", Required: true, Placeholder: ""},
			{Name: "password", Label: "accounts.field.password", Type: "password", Required: true, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "claude",
		Capabilities: []string{"ai"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "api_key", Label: "accounts.field.key", Type: "password", Required: true, Placeholder: "sk-ant-"},
			{Name: "model", Label: "accounts.field.model", Type: "text", Required: false, Placeholder: "accounts.placeholder.default"},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "email",
		Capabilities: []string{"notify"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "address", Label: "accounts.field.address", Type: "email", Required: true, Placeholder: "you@example.com"},
		},
		Verify: true,
	},
	{
		Type:         "facebook",
		Capabilities: []string{"login"},
		Flow:         "oauth",
	},
	{
		Type:         "fediverse",
		Capabilities: []string{"network"},
		Flow:         "handle",
		Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice"},
			{Name: "domain", Label: "accounts.field.domain", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "github",
		Capabilities: []string{"login"},
		Flow:         "oauth",
	},
	{
		Type:         "google",
		Capabilities: []string{"login", "calendar"},
		Flow:         "oauth",
	},
	{
		Type:         "lemmy",
		Capabilities: []string{"social"},
		Flow:         "link",
		Link: &ProviderLink{Flow: "form", Fields: []ProviderField{
			{Name: "server", Label: "accounts.field.server", Type: "text", Required: true, Placeholder: "lemmy.world"},
			{Name: "username", Label: "accounts.field.username", Type: "text", Required: true, Placeholder: ""},
			{Name: "password", Label: "accounts.field.password", Type: "password", Required: true, Placeholder: ""},
			{Name: "code", Label: "accounts.field.code", Type: "text", Required: false, Placeholder: ""},
		}},
	},
	{
		Type:         "mastodon",
		Capabilities: []string{"social"},
		Flow:         "link",
		Link: &ProviderLink{Flow: "oauth", Fields: []ProviderField{
			{Name: "server", Label: "accounts.field.server", Type: "text", Required: true, Placeholder: "mastodon.social"},
		}},
	},
	{
		Type: "matrix",
		// A linked account is also a notification destination, told by the
		// server's notices account (notices.go).
		Capabilities: []string{"network", "chat", "notify"},
		Flow:         "handle",
		Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice"},
			{Name: "domain", Label: "accounts.field.domain", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
		Link: &ProviderLink{Flow: "form", Fields: []ProviderField{
			{Name: "username", Label: "accounts.field.username", Type: "text", Required: true, Placeholder: "@alice:matrix.org"},
			{Name: "password", Label: "accounts.field.password", Type: "password", Required: true, Placeholder: ""},
			{Name: "server", Label: "accounts.field.server", Type: "text", Required: false, Placeholder: ""},
		}},
	},
	{
		Type:         "mcp",
		Capabilities: []string{"mcp"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "url", Label: "accounts.field.server", Type: "url", Required: true, Placeholder: "https://mcp.example.com"},
			{Name: "token", Label: "accounts.field.token", Type: "password", Required: false, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "microsoft",
		Capabilities: []string{"login"},
		Flow:         "oauth",
	},
	{
		Type:         "ntfy",
		Capabilities: []string{"notify"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "topic", Label: "accounts.field.topic", Type: "text", Required: true, Placeholder: "my-notifications"},
			{Name: "server", Label: "accounts.field.server", Type: "url", Required: false, Placeholder: "https://ntfy.sh"},
			{Name: "token", Label: "accounts.field.token", Type: "password", Required: false, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "openai",
		Capabilities: []string{"ai"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "api_key", Label: "accounts.field.key", Type: "password", Required: true, Placeholder: "sk-"},
			{Name: "model", Label: "accounts.field.model", Type: "text", Required: false, Placeholder: "accounts.placeholder.default"},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "pushbullet",
		Capabilities: []string{"notify"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "token", Label: "accounts.field.token", Type: "password", Required: true, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "unifiedpush",
		Capabilities: []string{"notify"},
		Flow:         "browser",
		Fields:       nil,
		Verify:       false,
	},
	{
		Type:         "fcm",
		Capabilities: []string{"notify"},
		Flow:         "browser",
		Fields:       nil,
		Verify:       false,
	},
	{
		Type:         "url",
		Capabilities: []string{"notify"},
		Flow:         "form",
		Fields: []ProviderField{
			{Name: "url", Label: "accounts.field.url", Type: "url", Required: true, Placeholder: ""},
			{Name: "secret", Label: "accounts.field.secret", Type: "password", Required: false, Placeholder: ""},
			{Name: "label", Label: "accounts.field.name", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
	},
	{
		Type:         "x",
		Capabilities: []string{"login"},
		Flow:         "oauth",
	},
	{
		Type:         "xmpp",
		Capabilities: []string{"network", "chat", "notify"},
		Flow:         "handle",
		Fields: []ProviderField{
			{Name: "handle", Label: "accounts.field.handle", Type: "text", Required: true, Placeholder: "alice"},
			{Name: "domain", Label: "accounts.field.domain", Type: "text", Required: false, Placeholder: ""},
		},
		Verify: false,
		Link: &ProviderLink{Flow: "form", Fields: []ProviderField{
			{Name: "address", Label: "accounts.field.identifier", Type: "text", Required: true, Placeholder: "alice@example.org"},
			{Name: "password", Label: "accounts.field.password", Type: "password", Required: true, Placeholder: ""},
		}},
	},
}

// Starlark API module
var api_account = sls.FromStringDict(sl.String("mochi.account"), sl.StringDict{
	"activity":      sl.NewBuiltin("mochi.account.activity", api_account_activity),
	"add":           sl.NewBuiltin("mochi.account.add", api_account_add),
	"announce":      sl.NewBuiltin("mochi.account.announce", api_account_announce),
	"block":         api_account_block,
	"featured":      sl.NewBuiltin("mochi.account.featured", api_account_featured),
	"follow":        sl.NewBuiltin("mochi.account.follow", api_account_follow),
	"follower":      api_account_follower,
	"followers":     sl.NewBuiltin("mochi.account.followers", api_account_followers),
	"directory":     sl.NewBuiltin("mochi.account.directory", api_account_directory),
	"directories":   sl.NewBuiltin("mochi.account.directories", api_account_directories),
	"encryption":    api_account_encryption,
	"following":     sl.NewBuiltin("mochi.account.following", api_account_following),
	"get":           sl.NewBuiltin("mochi.account.get", api_account_get),
	"grant":         sl.NewBuiltin("mochi.account.grant", api_account_grant),
	"key":           api_account_key,
	"known":         sl.NewBuiltin("mochi.account.known", api_account_known),
	"link":          sl.NewBuiltin("mochi.account.link", api_account_link),
	"list":          sl.NewBuiltin("mochi.account.list", api_account_list),
	"download":      sl.NewBuiltin("mochi.account.download", api_account_download),
	"media":         sl.NewBuiltin("mochi.account.media", api_account_media),
	"move":          sl.NewBuiltin("mochi.account.move", api_account_move),
	"mute":          api_account_mute,
	"networks":      sl.NewBuiltin("mochi.account.networks", api_account_networks),
	"roster":        api_account_roster,
	"notifications": sl.NewBuiltin("mochi.account.notifications", api_account_notifications),
	"notify":        sl.NewBuiltin("mochi.account.notify", api_account_notify),
	"object":        api_account_object,
	"password":      sl.NewBuiltin("mochi.account.password", api_account_password),
	"picture":       sl.NewBuiltin("mochi.account.picture", api_account_picture),
	"posts":         sl.NewBuiltin("mochi.account.posts", api_account_posts),
	"presence":      sl.NewBuiltin("mochi.account.presence", api_account_presence),
	"profile":       sl.NewBuiltin("mochi.account.profile", api_account_profile),
	"providers":     sl.NewBuiltin("mochi.account.providers", api_account_providers),
	"read":          sl.NewBuiltin("mochi.account.read", api_account_read),
	"refresh":       sl.NewBuiltin("mochi.account.refresh", api_account_refresh),
	"remove":        sl.NewBuiltin("mochi.account.remove", api_account_remove),
	"report":        sl.NewBuiltin("mochi.account.report", api_account_report),
	"request":       sl.NewBuiltin("mochi.account.request", api_account_request),
	"resolve":       sl.NewBuiltin("mochi.account.resolve", api_account_resolve),
	"room":          api_account_room,
	"sync":          sl.NewBuiltin("mochi.account.sync", api_account_sync),
	"test":          sl.NewBuiltin("mochi.account.test", api_account_test),
	"throttled":     sl.NewBuiltin("mochi.account.throttled", api_account_throttled),
	"timeline":      sl.NewBuiltin("mochi.account.timeline", api_account_timeline),
	"typing":        sl.NewBuiltin("mochi.account.typing", api_account_typing),
	"unfollow":      sl.NewBuiltin("mochi.account.unfollow", api_account_unfollow),
	"update":        sl.NewBuiltin("mochi.account.update", api_account_update),
	"upload":        sl.NewBuiltin("mochi.account.upload", api_account_upload),
	"verify":        sl.NewBuiltin("mochi.account.verify", api_account_verify),
})

// provider_get returns a provider by type, or nil if not found
func provider_get(ptype string) *Provider {
	for i := range providers {
		if providers[i].Type == ptype {
			return &providers[i]
		}
	}
	return nil
}

// providers_by_capability returns all providers with a given capability
func providers_by_capability(capability string) []Provider {
	var result []Provider
	for _, p := range providers {
		for _, c := range p.Capabilities {
			if c == capability {
				result = append(result, p)
				break
			}
		}
	}
	return result
}

// provider_has_capability checks if a provider has a given capability
func provider_has_capability(ptype, capability string) bool {
	p := provider_get(ptype)
	if p == nil {
		return false
	}
	for _, c := range p.Capabilities {
		if c == capability {
			return true
		}
	}
	return false
}

// account_generate_code generates a random verification code. Delegates rather
// than drawing its own bytes: modulo over a 54-character alphabet biases the
// result, and random_unambiguous fails loudly on a dead entropy source.
func account_generate_code(length int) string {
	return random_unambiguous(length)
}

// account_redact returns an account map with secrets removed
func account_redact(row map[string]any) map[string]any {
	return map[string]any{
		"id":         row["id"],
		"type":       row["type"],
		"label":      row["label"],
		"identifier": row["identifier"],
		"created":    row["created"],
		"verified":   row["verified"],
		"enabled":    row["enabled"],
		"default":    row["default"],
		"device":     row["device"],
	}
}

// account_capabilities names the capabilities an account may be listed under:
// its provider's, except that on a network provider a hosted account is the
// network's and a linked account holds the rest (social, chat).
func account_capabilities(row map[string]any) []string {
	ptype, _ := row["type"].(string)
	provider := provider_get(ptype)
	if provider == nil {
		return []string{}
	}
	if !provider_network(ptype) {
		return append([]string{}, provider.Capabilities...)
	}
	hosted := account_hosted_flag(row)
	// A group is listed under "group" alone: it is an app's community, not
	// one of the person's own accounts, so the Networks page and the publish
	// lists never see it.
	if account_group(row) {
		return []string{"group"}
	}
	out := []string{}
	for _, capability := range provider.Capabilities {
		if (capability == "network") == hosted {
			out = append(out, capability)
		}
	}
	return out
}

// account_granted names the capabilities the account holds now. A form or
// browser account holds all its provider offers; an OAuth account holds the
// sign-in when its identity is linked to the user, and each further
// capability whose scopes its grants cover. The row carries its data column.
func account_granted(user *User, row map[string]any) []string {
	ptype, _ := row["type"].(string)
	provider := provider_get(ptype)
	if provider == nil {
		return []string{}
	}
	if provider.Flow != "oauth" {
		return account_capabilities(row)
	}
	out := []string{}
	subject, _ := row["identifier"].(string)
	for _, capability := range provider.Capabilities {
		if capability == "login" {
			if linked, _ := db_open("db/users.db").exists("select 1 from oauth where user=? and provider=? and subject=?", user.UID, ptype, subject); linked {
				out = append(out, capability)
			}
		} else if oauth_account_granted(user, row, capability) {
			out = append(out, capability)
		}
	}
	return out
}

// accounts_matrix_split says whether a linked Matrix account's encryption
// acts as another device than the one its session signs in as, as an account
// linked again before a link kept its device does: messages encrypted for it
// cannot be read until it is linked again (matrix_link signs in as the
// encryption's device). An account whose encryption has never opened holds
// no device, and its encryption.db is not made here to find that.
func accounts_matrix_split(user *User, row map[string]any, data map[string]any) bool {
	device, _ := data["device"].(string)
	id, _ := row["id"].(string)
	if device == "" || id == "" || !file_exists(filepath.Join(data_dir, "users", user.UID, "encryption.db")) {
		return false
	}
	acting := encryption_device_of(user, id)
	return acting != "" && acting != device
}

// account_homed says whether an account has a home feed: a hosted fediverse
// or Bluesky account of a person, which apps sign in to and post from.
func account_homed(row map[string]any) bool {
	ptype, _ := row["type"].(string)
	return account_hosted_flag(row) && !account_group(row) && (ptype == "fediverse" || ptype == "bluesky")
}

// account_present returns the redacted row with the capabilities it holds,
// and for an account on a network whether it is hosted or linked, its
// server, page, name and avatar, a Mastodon server's limits, for a chat
// account whether its session is connected, and for a linked one why it is
// not working.
func account_present(user *User, row map[string]any) map[string]any {
	out := account_redact(row)
	out["granted"] = account_granted(user, row)
	ptype, _ := row["type"].(string)
	if !provider_network(ptype) {
		return out
	}
	data := account_data(row)
	hosted := account_hosted_flag(row)
	out["hosted"] = hosted
	for _, key := range []string{"server", "domain", "url", "name", "avatar", "limits", "error"} {
		if value, set := data[key]; set {
			out[key] = value
		}
	}
	out["profile"], _ = data["profile"].(bool)
	// A Bluesky account's identifier, hosted or linked: its repository and
	// records are named by it.
	if ptype == "bluesky" {
		if did, _ := data["did"].(string); did != "" {
			out["did"] = did
		}
	}
	if hosted {
		out["automated"], _ = data["automated"].(bool)
		// The feed posts made from other apps land in (decision 42).
		if account_homed(row) {
			out["home"], _ = data["home"].(string)
		}
		// A group's own fields (phase 20): what its document shows and who
		// moderates it.
		if account_group(row) {
			out["kind"] = "group"
			out["summary"], _ = data["summary"].(string)
			out["page"], _ = data["page"].(string)
			out["moderators"] = object_strings(data["moderators"])
			out["restricted"], _ = data["restricted"].(bool)
			out["sensitive"], _ = data["sensitive"].(bool)
		}
		// A fediverse account's permanent id is its page for other servers;
		// its aliases are the person's other identities, and moved where it
		// has moved to.
		if ptype == "fediverse" {
			if id, _ := row["id"].(string); id != "" {
				out["url"] = account_actor(user, id)
			}
			out["aliases"] = object_strings(data["aliases"])
			out["moved"], _ = data["moved"].(string)
			// A restored account whose handle stayed with its old server,
			// kept inactive: the name it would take, and no domain, as a
			// Bluesky account waiting for none reads, for the user to move
			// it with mochi.account.update(id, handle=..., domain=...)
			// onto the domain they choose.
			if restoring, _ := data["restoring"].(map[string]any); restoring != nil {
				name, _ := restoring["name"].(string)
				out["restoring"] = map[string]any{"name": name, "domain": ""}
			}
		}
		// A hosted Bluesky account's page on Bluesky, and whether the user
		// has kept a recovery key for it.
		if ptype == "bluesky" {
			if did, _ := data["did"].(string); did != "" {
				out["url"] = "https://bsky.app/profile/" + did
			}
			if id, _ := row["id"].(string); id != "" {
				out["recovery"] = keypair_get(user, id, key_recovery) != nil
			}
			// The labellers whose labels the account reads, beside the
			// owner's (phase 19).
			out["labelers"] = object_strings(data["labelers"])
			// A restored account not moved here yet, kept inactive: the
			// name it would take and the domain it moves onto
			// (restore_target) - its own, where its handle there is held
			// again here, else one a move begun there left it waiting for,
			// else empty - for the user to move it with
			// mochi.account.update(id, handle=..., domain=...), which
			// refuses a move onto any other, and where none is takes the
			// domain given.
			if restoring, _ := data["restoring"].(map[string]any); restoring != nil {
				name, _ := restoring["name"].(string)
				out["restoring"] = map[string]any{"name": name, "domain": restore_target(user, row)}
			}
		}
	}
	// Why a linked account is not working, for the page to say in the
	// user's language: a sign-in its server no longer accepts, which is kept
	// on the account, or why its session is down and when it tries again.
	// error keeps the text for clients that print it.
	if failed, _ := data["error"].(string); failed != "" {
		out["failure"] = map[string]any{"reason": "signed_out"}
	} else if ptype == "matrix" && !hosted && accounts_matrix_split(user, row, data) {
		out["failure"] = map[string]any{"reason": "encryption"}
	}
	if !hosted && linked_held(ptype) {
		id, _ := row["id"].(string)
		connected, outage := linked_connected(user.UID, id)
		out["connected"] = connected
		if outage != nil {
			if outage.err != nil {
				out["error"] = outage.err.Error()
			}
			if out["failure"] == nil {
				out["failure"] = outage.shape()
			}
		}
	}
	return out
}

// account_oauth_linked keeps the account an OAuth identity is, once the
// identity is linked to the user for sign-in: the row the grants land on,
// created here so the connected accounts list shows the link at once. A
// signup has no identity yet, and its row is made all the same.
func account_oauth_linked(user_id string, provider string, p *oauth_profile) {
	user := user_entering(user_id)
	if user == nil || provider_get(provider) == nil {
		return
	}
	db := db_user(user, "user")
	defer db.close()
	label := p.Email
	if label == "" {
		label = p.Name
	}
	if existing, _ := db.row("select id, label from accounts where type=? and identifier=?", provider, p.Subject); existing != nil {
		if current, _ := existing["label"].(string); current == "" && label != "" {
			db.account_set(row_string(existing, "id"), map[string]any{"label": label})
		}
		return
	}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, ?, ?, '{}', ?, ?)",
		uid(), provider, label, p.Subject, now(), now())
}

// account_oauth_unlinked drops the accounts the unlinked identities were, the
// rows account_oauth_linked keyed by each identity's subject, unless a grant
// still lives on one: the calendar access stays until it is revoked on the
// connected accounts page. A network account is keyed by its address, never
// its subject, so unlinking the sign-in it gave leaves the account linked.
func account_oauth_unlinked(user *User, provider string, subjects []string) {
	db := db_user(user, "user")
	defer db.close()
	for _, subject := range subjects {
		if subject == "" {
			continue
		}
		row, _ := db.row("select id, data from accounts where type=? and identifier=?", provider, subject)
		if row == nil {
			continue
		}
		var data struct {
			Refresh string `json:"refresh"`
		}
		if raw, _ := row["data"].(string); raw != "" {
			json.Unmarshal([]byte(raw), &data)
		}
		if data.Refresh == "" {
			db.row_remove(reg_accounts, map[string]any{"id": row["id"]})
			account_removed(user, row_string(row, "id"))
		}
	}
}

// reg_accounts is the user.db accounts upsert. The key is a string id
// (mochi.uid() for new accounts; the legacy integer rendered as a string for
// migrated ones); last_delivered (the per-device delivery cursor) is deliberately
// not in the payload so account edits never clobber it.
var reg_accounts = upsert_def{"accounts", []string{"id"}, []string{"type", "label", "identifier", "data", "created", "verified", "enabled", "default"}}

// accounts_migrate rebuilds a legacy integer-id accounts table into text ids,
// keeping each row's identity as str(old id) so stored references keep matching.
// New accounts get a mochi.uid(). No-op once migrated.
func (db *DB) accounts_migrate() {
	if kind, _ := db.exists("select 1 from pragma_table_info('accounts') where name='id' and type='text' collate nocase"); kind {
		return
	}
	db.exec("create table accounts_new (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0)")
	rows, _ := db.rows("select id, type, label, identifier, data, created, verified, enabled, \"default\", last_delivered from accounts")
	for _, r := range rows {
		db.exec("insert into accounts_new (id, type, label, identifier, data, created, verified, enabled, \"default\", last_delivered) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			fmt.Sprint(r["id"]), r["type"], r["label"], r["identifier"], r["data"], r["created"], r["verified"], r["enabled"], r["default"], r["last_delivered"])
	}
	db.exec("drop table accounts")
	db.exec("alter table accounts_new rename to accounts")
	db.exec("create index if not exists accounts_type on accounts(type)")
}

// account_id_arg coerces a Starlark account-id argument to a string id, accepting
// either a string uid or a legacy integer (apps that still call int(id) keep
// working against migrated accounts during the transition).
func account_id_arg(v sl.Value) (string, bool) {
	switch x := v.(type) {
	case sl.String:
		return string(x), true
	case sl.Int:
		return x.String(), true
	}
	return "", false
}

// account_device reports whether an account type is per-device: each browser /
// phone registers its own push-endpoint row, edited in place rather than through
// the whole-row upsert.
func account_device(ptype string) bool {
	return ptype == "browser" || ptype == "unifiedpush" || ptype == "fcm"
}

// account_set changes the columns of one account that updates names, in place,
// and no other: a change of one column leaves what another writer changes
// meanwhile in another as that writer left it. A column the accounts table
// does not keep is ignored. No-op if the account is absent. The data column is
// written whole; a change of some of its keys goes through account_data_set.
func (db *DB) account_set(id string, updates map[string]any) {
	var set []string
	var values []any
	for _, column := range slices.Sorted(maps.Keys(updates)) {
		if !slices.Contains(reg_accounts.payload, column) {
			continue
		}
		set = append(set, q(column)+"=?")
		values = append(values, updates[column])
	}
	if len(set) == 0 {
		return
	}
	db.exec("update accounts set "+strings.Join(set, ", ")+" where id=?", append(values, id)...)
}

// account_data_set sets keys of one account's data, and removes those given
// nil, in one statement on the row as it stands: every other key keeps what
// the row holds, so writers changing different keys at once each keep the
// other's change, which data read earlier and written back whole would not.
// A row with no data takes the keys alone.
func (db *DB) account_data_set(id string, changes map[string]any) error {
	expression, values := account_data_expression(changes)
	if expression == "" {
		return nil
	}
	return db.exec_e("update accounts set data="+expression+" where id=?", append(values, id)...)
}

// account_data_swap is account_data_set only where the account's data still
// holds the value given at a key, a missing key holding the empty string: the
// check and the write are one statement. It answers whether it wrote, not
// where the key holds another value by now or the row is gone.
func (db *DB) account_data_swap(id string, key string, held string, changes map[string]any) (bool, error) {
	expression, values := account_data_expression(changes)
	if expression == "" {
		return false, nil
	}
	row, err := db.row("update accounts set data="+expression+" where id=? and coalesce(json_extract(coalesce(nullif(data, ''), '{}'), ?), '')=? returning id", append(values, id, "$."+key, held)...)
	return row != nil, err
}

// account_data_expression is the expression an account's data takes with
// keys set, and those given nil removed, with its values; empty for no
// changes.
func account_data_expression(changes map[string]any) (string, []any) {
	var removed, set []any
	for _, key := range slices.Sorted(maps.Keys(changes)) {
		if value := changes[key]; value == nil {
			removed = append(removed, "$."+key)
		} else {
			set = append(set, "$."+key, json_encode(value))
		}
	}
	if len(removed) == 0 && len(set) == 0 {
		return "", nil
	}
	expression := "coalesce(nullif(data, ''), '{}')"
	if len(removed) > 0 {
		expression = "json_remove(" + expression + strings.Repeat(", ?", len(removed)) + ")"
	}
	if len(set) > 0 {
		expression = "json_set(" + expression + strings.Repeat(", ?, json(?)", len(set)/2) + ")"
	}
	return expression, append(removed, set...)
}

// provider_placeholder returns a field's placeholder in the caller's language.
// Only the "accounts."-prefixed values are label keys; the example URLs, key
// prefixes and sample address are returned as written, so they are not looked
// up and do not log a miss on every request.
func provider_placeholder(language, placeholder string) string {
	if strings.HasPrefix(placeholder, "accounts.") {
		return resolve_core_label(language, placeholder, nil)
	}
	return placeholder
}

// mochi.account.providers(capability?) -> list: Get available providers
func api_account_providers(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var capability string
	if len(args) > 0 && args[0] != sl.None {
		cap, ok := sl.AsString(args[0])
		if !ok {
			return sl_error(fn, "invalid capability")
		}
		capability = cap
	}

	// Field labels are keys; resolve them here so every consumer - lib/web's
	// account-add form and the settings / notifications required-field errors -
	// gets text in the caller's language without each having to know the keys.
	// Language priority mirrors api_app_label: the user's preference (with its
	// last_language fallback for "auto"), then the request handler's
	// thread-local for an anonymous caller, then English.
	language := "en"
	if user := principal_caller(t); user != nil {
		language = user_language(user)
	} else if l, ok := t.Local("language").(string); ok && l != "" {
		language = l
	}

	result := []map[string]any{}
	var list []Provider

	if capability != "" {
		list = providers_by_capability(capability)
	} else {
		list = providers
	}

	for _, p := range list {
		// A sign-in provider needs its client configured.
		if p.Flow == "oauth" && !oauth_enabled(p.Type) {
			continue
		}
		pm := map[string]any{
			"type":         p.Type,
			"capabilities": p.Capabilities,
			"flow":         p.Flow,
			"verify":       p.Verify,
		}
		if link := provider_link(&p, thread_request(t)); link != nil {
			fields := make([]map[string]any, len(link.Fields))
			for i, f := range link.Fields {
				fields[i] = map[string]any{
					"name":        f.Name,
					"label":       resolve_core_label(language, f.Label, nil),
					"type":        f.Type,
					"required":    f.Required,
					"placeholder": provider_placeholder(language, f.Placeholder),
				}
			}
			pm["link"] = map[string]any{"flow": link.Flow, "fields": fields}
		}

		if len(p.Fields) > 0 {
			fields := make([]map[string]any, len(p.Fields))
			for i, f := range p.Fields {
				fields[i] = map[string]any{
					"name":        f.Name,
					"label":       resolve_core_label(language, f.Label, nil),
					"type":        f.Type,
					"required":    f.Required,
					"placeholder": provider_placeholder(language, f.Placeholder),
				}
			}
			pm["fields"] = fields
		} else {
			pm["fields"] = []map[string]any{}
		}

		result = append(result, pm)
	}

	return sl_encode(result), nil
}

// mochi.account.list(capability?) -> list: List user's accounts
func api_account_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "accounts/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user, _ := principal_storage(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	// principal_storage answers with the route owner for a site action on a
	// context route even when a different user is signed in, so there this
	// would hand the owner's connected accounts - ntfy topics, webhook URLs,
	// email addresses - to any logged-in visitor. Every other account API resolves with
	// principal_caller; this one keeps the acting form for the anonymous case
	// and refuses the cross-user one outright.
	if caller := principal_caller(t); caller != nil && caller.UID != user.UID {
		return sl_error(fn, "no user")
	}

	db := db_user(user, "user")
	defer db.close()

	var capability string
	if len(args) > 0 && args[0] != sl.None {
		cap, ok := sl.AsString(args[0])
		if !ok {
			return sl_error(fn, "invalid capability")
		}
		capability = cap
	}

	rows, err := db.rows("select id, type, label, identifier, data, created, verified, enabled, \"default\", device from accounts order by created desc")
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	result := []map[string]any{}
	for _, row := range rows {
		// Filter by capability if specified
		if capability != "" && !slices.Contains(account_capabilities(row), capability) {
			continue
		}
		result = append(result, account_present(user, row))
	}

	return sl_encode(result), nil
}

// mochi.account.get(id) -> dict | None: Get a single account
func api_account_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: integer>")
	}

	if err := require_permission(t, fn, "accounts/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	id, ok := account_id_arg(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	db := db_user(user, "user")
	defer db.close()
	row, err := db.row("select id, type, label, identifier, data, created, verified, enabled, \"default\", device from accounts where id=?", id)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	if row == nil {
		return sl.None, nil
	}

	return sl_encode(account_present(user, row)), nil
}

// mochi.account.add(type, label=..., address=..., token=..., api_key=..., url=..., endpoint=..., auth=..., p256dh=..., secret=..., topic=..., server=..., arriving=...) -> dict: Add an account; a hosted Bluesky account with arriving="true" waits for one moving here from another server
func api_account_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <type: string>, [label=...], [address=...], [token=...], [api_key=...], [url=...], [endpoint=...], [auth=...], [p256dh=...], [secret=...], [topic=...], [server=...]")
	}

	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	ptype, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid type")
	}

	provider := provider_get(ptype)
	if provider == nil {
		return sl_error(fn, "unknown provider type %q", ptype)
	}
	if provider.Flow == "oauth" {
		return sl_error(fn, "an OAuth account is connected by linking it for sign-in or by mochi.account.grant")
	}
	// An account on Mastodon or Lemmy is linked with its sign-in; added here
	// it would be a row with no credentials, which no call could use.
	if provider.Flow == "link" {
		return sl_error(fn, "a %s account is connected by mochi.account.link", ptype)
	}

	// Extract fields from kwargs
	fields := make(map[string]any)
	for _, kv := range kwargs {
		key := string(kv[0].(sl.String))
		val, _ := sl.AsString(kv[1])
		fields[key] = val
	}

	// Validate required fields
	for _, f := range provider.Fields {
		if f.Required {
			val, ok := fields[f.Name]
			if !ok || val == nil || val == "" {
				return sl_error(fn, "required field %q is missing", f.Name)
			}
		}
	}

	db := db_user(user, "user")
	defer db.close()
	now := time.Now().Unix()

	// A per-device account may name the device it belongs to (devices.go). The
	// device must already be registered - an unknown id is a caller bug, not a
	// device to invent - and any other live push account on it is superseded
	// by this one, so a phone stays one push target whichever transport
	// carries it.
	device, _ := fields["device"].(string)
	if device != "" {
		if !account_device(ptype) {
			return sl_error(fn, "device applies to per-device account types only")
		}
		if device_get(db, device) == nil {
			return sl_error(fn, "unknown device %q", device)
		}
	}

	// Extract standard fields
	label, _ := fields["label"].(string)
	identifier := ""
	data := make(map[string]any)

	// A browser's push subscription belongs to the sign-in that made it: it
	// goes when that session ends (account_login_live), or the browser goes on
	// showing the user's notifications to whoever is at it after them.
	login := ""
	if ptype == "browser" {
		login, _ = t.Local("login").(string)
	}

	// A Web Push subscription is tied to the domain it was made on, where the
	// server serves it, as the contact its pushes are signed with names
	// (webpush_signer).
	if ptype == "browser" || ptype == "unifiedpush" {
		if host := thread_served_host(t); host != "" {
			data["host"] = host
		}
	}

	switch ptype {
	case "email":
		address, _ := fields["address"].(string)
		if !email_valid(address) {
			return sl_error(fn, "invalid email address")
		}
		identifier = address

		if err := account_verification_allowed(address, user.UID); err != nil {
			return nil, err
		}

		// Generate verification code
		code := account_generate_code(10)
		expires := now + 3600 // 1 hour
		data["code"] = code
		data["expires"] = expires

		// Send verification email
		account_send_verification_email(address, code, user_language(user))

	case "apple", "caldav":
		// A calendar server the account signs in to with a password: iCloud
		// at Apple's fixed address, or any CalDAV server by its own.
		username, _ := fields["username"].(string)
		password, _ := fields["password"].(string)
		address := dav_client_apple_root
		if ptype == "caldav" {
			address, _ = fields["url"].(string)
			address = strings.TrimSpace(address)
			// What the user typed, refused in their language: the add form's
			// address is a plain text field.
			if (!strings.HasPrefix(address, "https://") && !strings.HasPrefix(address, "http://")) || !valid(address, "url") {
				return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.server_url_invalid", nil))
			}
			identifier = address
		} else {
			if !email_valid(username) {
				return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.invalid_email", nil))
			}
			identifier = username
		}
		if username == "" || password == "" {
			return sl_error(fn, "username and password are required")
		}
		data["url"] = address
		data["username"] = username
		data["password"] = password

	case "browser":
		// Browser push - extract endpoint for uniqueness check
		endpoint, _ := fields["endpoint"].(string)
		if endpoint == "" {
			return sl_error(fn, "endpoint is required for browser push")
		}

		// Check for existing subscription with same endpoint
		existing, _ := db.row("select id from accounts where type='browser' and identifier=?", endpoint)
		if existing != nil {
			// Update existing instead of creating duplicate, bound now to the
			// sign-in registering it (login).
			auth, _ := fields["auth"].(string)
			p256dh, _ := fields["p256dh"].(string)
			data["endpoint"] = endpoint
			data["auth"] = auth
			data["p256dh"] = p256dh
			data_json, _ := json.Marshal(data)

			db.exec("update accounts set data=?, created=?, login=? where id=?", string(data_json), now, login, existing["id"])
			superseded := account_device_bind(db, row_string(existing, "id"), device)
			row, _ := db.row("select id, type, label, identifier, created, verified, enabled, \"default\", device from accounts where id=?", existing["id"])
			return sl_encode(account_superseded(account_redact(row), superseded)), nil
		}

		identifier = endpoint
		auth, _ := fields["auth"].(string)
		p256dh, _ := fields["p256dh"].(string)
		data["endpoint"] = endpoint
		data["auth"] = auth
		data["p256dh"] = p256dh

	case "pushbullet":
		token, _ := fields["token"].(string)
		data["token"] = token

	case "claude", "openai":
		api_key, _ := fields["api_key"].(string)
		data["api_key"] = api_key
		if model, _ := fields["model"].(string); model != "" {
			identifier = model
			data["model"] = model
		} else {
			identifier = "default"
		}

	case "mcp":
		url, _ := fields["url"].(string)
		token, _ := fields["token"].(string)
		url = strings.TrimSpace(url)
		if !account_address_valid(url) {
			return sl_error(fn, "invalid URL")
		}
		identifier = url
		data["token"] = token

	case "ntfy":
		topic, _ := fields["topic"].(string)
		server, _ := fields["server"].(string)
		token, _ := fields["token"].(string)
		server = strings.TrimSpace(server)
		if server == "" {
			server = "https://ntfy.sh"
		}
		if topic == "" || !account_address_valid(server+"/"+topic) {
			return sl_error(fn, "invalid server URL or topic")
		}
		identifier = server + "/" + topic
		data["topic"] = topic
		data["server"] = server
		if token != "" {
			data["token"] = token
		}

	case "url":
		url, _ := fields["url"].(string)
		secret, _ := fields["secret"].(string)
		url = strings.TrimSpace(url)
		if !account_address_valid(url) {
			return sl_error(fn, "invalid URL")
		}
		identifier = url
		if secret != "" {
			data["secret"] = secret
		}

	case "unifiedpush":
		// UnifiedPush endpoint: either an absolute URL (third-party distributor, used
		// verbatim as RFC 8030 Web Push) or a path-only string synthesised by
		// function_push_register for the local distributor. Stored verbatim either
		// way.
		endpoint, _ := fields["endpoint"].(string)
		auth, _ := fields["auth"].(string)
		p256dh, _ := fields["p256dh"].(string)

		// Re-registration is idempotent: the Android client registers at every
		// launch, so update the existing row rather than accumulating duplicates.
		if endpoint != "" {
			existing, _ := db.row("select id from accounts where type='unifiedpush' and identifier=?", endpoint)
			if existing != nil {
				data["endpoint"] = endpoint
				data["auth"] = auth
				data["p256dh"] = p256dh
				data_json, _ := json.Marshal(data)
				db.exec("update accounts set label=?, data=? where id=?", label, string(data_json), existing["id"])
				superseded := account_device_bind(db, row_string(existing, "id"), device)
				row, _ := db.row("select id, type, label, identifier, created, verified, enabled, \"default\", device from accounts where id=?", existing["id"])
				return sl_encode(account_superseded(account_redact(row), superseded)), nil
			}
		}

		identifier = endpoint
		data["endpoint"] = endpoint
		data["auth"] = auth
		data["p256dh"] = p256dh

	case "fcm":
		// FCM device token, keyed on the Firebase Installations ID: a token refresh
		// updates the existing row, while a second device gets its own.
		token, _ := fields["token"].(string)
		install_id, _ := fields["install_id"].(string)
		if token == "" {
			return sl_error(fn, "required field %q is missing", "token")
		}
		if install_id == "" {
			return sl_error(fn, "required field %q is missing", "install_id")
		}
		data["token"] = token
		// auth and p256dh are the device's Web Push keys, which every message
		// is sealed to so that Google relays ciphertext (fcm_message). An app
		// that sends none, as builds before them do, is sent plain fields; a
		// registration replaces the row's data whole, so an app downgraded to
		// such a build stops being sent what it cannot read. Keys no message
		// can be sealed to are refused rather than stored.
		auth, _ := fields["auth"].(string)
		p256dh, _ := fields["p256dh"].(string)
		if auth != "" || p256dh != "" {
			if _, err := webpush_encrypt(nil, auth, p256dh); err != nil {
				return sl_error(fn, "invalid push keys: %v", err)
			}
			data["auth"] = auth
			data["p256dh"] = p256dh
		}
		existing, _ := db.row("select id from accounts where type='fcm' and identifier=?", install_id)
		if existing != nil {
			data_json, _ := json.Marshal(data)
			db.exec("update accounts set label=?, data=? where id=?", label, string(data_json), existing["id"])
			superseded := account_device_bind(db, row_string(existing, "id"), device)
			row, _ := db.row("select id, type, label, identifier, created, verified, enabled, \"default\", device from accounts where id=?", existing["id"])
			return sl_encode(account_superseded(account_redact(row), superseded)), nil
		}
		identifier = install_id

	case "fediverse", "bluesky", "xmpp", "matrix":
		// A hosted account on another network, on a handle the user holds. The
		// id generated below is the account's permanent identifier on the
		// fediverse (/~<id>), so it never carries the handle.
		// Each refusal is the user's or the owner's to act on, so it reaches
		// them in their language with its own status (labels.go).
		if !network_enabled(ptype) {
			return sl_error(fn, "%v", refuse(http.StatusForbidden, "errors.network_unavailable", nil).named("network", "account.display."+ptype))
		}
		name, _ := fields["handle"].(string)
		domain, _ := fields["domain"].(string)
		// No domain is the default: an account names the one its handle is on,
		// and one naming none holds no handle.
		domain = strings.ToLower(strings.TrimSpace(domain))
		// The check and the making of the account - its row, keys, actor
		// and, for Bluesky, its identity - are one step per user: two
		// requests for one handle that overlap, a double submit, both
		// passed the check and made two accounts on one address. They are
		// one step with the handle's release too (handle_hold, taken after
		// the user's lock as a reservation takes it): a release between the
		// check that the user holds the handle and the making left an
		// account on a name no longer held.
		hosted := account_hosted_lock(user)
		hosted.Lock()
		defer hosted.Unlock()
		release := handle_hold(domain, handle_normalise(name))
		defer release()
		// A name being freed, or under a handle being freed, takes no
		// account until it has gone (handle_releasing).
		h := handle_lookup(domain, name)
		if h == nil || h.User != user.UID || handle_releasing(h.Domain, h.Name) {
			return sl_error(fn, "%v", refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain}))
		}
		// A group (a forum's community, phase 20) is a fediverse account on a
		// community name; a person's account is on a handle.
		kind, _ := fields["kind"].(string)
		switch {
		case kind == "group" && ptype == "fediverse":
			if h.Kind != "community" {
				return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.handle_not_community", map[string]any{"handle": name}))
			}
		case kind == "":
			if h.Kind != "handle" {
				return sl_error(fn, "%v", refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain}))
			}
		default:
			return sl_error(fn, "invalid kind %q", kind)
		}
		if account_hosted(user, ptype, h.Domain, h.Name) != nil {
			return sl_error(fn, "%v", refuse(http.StatusConflict, "errors.account_exists", nil).named("network", "account.display."+ptype))
		}
		account_hosted_checked()
		identifier = network_address(ptype, h.Name, h.Domain)
		data["hosted"] = true
		data["handle"] = h.Name
		data["domain"] = h.Domain
		if kind != "" {
			data["kind"] = kind
		}
		// A Bluesky account may wait for one moving here from another
		// server (xrpc.go): it takes that account's identity on arriving,
		// and stays deactivated until its identity names this server.
		if arriving, _ := fields["arriving"].(string); arriving == "true" {
			if ptype != "bluesky" {
				return sl_error(fn, "only a Bluesky account arrives from another server")
			}
			data["arriving"] = true
			data["deactivated"] = true
		}
	}

	// Serialize data to JSON
	data_json := ""
	if len(data) > 0 {
		b, _ := json.Marshal(data)
		data_json = string(b)
	}

	verified := int64(0)
	if !provider.Verify {
		verified = now
	}

	// Insert account. The id is a mochi.uid() generated here, NOT an
	// autoincrement integer: destinations.target references it, and externally
	// referenced rows get text uids (stable across export/restore).
	id := uid()
	_, err := db.internal.Exec(
		"insert into accounts (id, type, label, identifier, data, created, verified, device, login) values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		id, ptype, label, identifier, data_json, now, verified, device, login,
	)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	superseded := account_device_bind(db, id, device)

	// A hosted account signs as itself from the start (keys.go), and is
	// findable by its permanent id with no user signed in (activitypub.go).
	if data["hosted"] == true {
		if err := keypairs_create(user, id, ptype); err != nil {
			db.row_remove(reg_accounts, map[string]any{"id": id})
			return sl_error(fn, "cannot make the account's keys: %v", err)
		}
		domain, _ := data["domain"].(string)
		handle, _ := data["handle"].(string)
		if err := actor_register(user, id, ptype, domain, handle); err != nil {
			keypairs_delete(db, id)
			db.row_remove(reg_accounts, map[string]any{"id": id})
			// A refusal as it was given; anything else in the user's
			// language, the error itself logged rather than shown.
			var refusal *Refusal
			if !errors.As(err, &refusal) {
				warn("Account %s of user %s not recorded: %v", id, user.UID, err)
				refusal = refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
			}
			return sl_error(fn, "%v", refusal)
		}
		// A hosted XMPP account's OMEMO device is published from the start,
		// so others' clients encrypt to it (omemo.go).
		if ptype == "xmpp" {
			omemo_start(user, id)
		}
		// A Bluesky account needs its identity in the directory and its
		// repository before it exists at all (atproto.go); when that fails,
		// nothing of the account is left behind.
		if ptype == "bluesky" && data["arriving"] != true {
			if err := atproto_account_create(thread_context(t), user, id); err != nil {
				if failed := atproto_account_remove(user, id); failed != nil {
					warn("Bluesky account %s not made, its identity not ended: %v", id, failed)
				}
				networks_database().exec("delete from actors where id=?", id)
				keypairs_delete(db, id)
				db.row_remove(reg_accounts, map[string]any{"id": id})
				return sl_error(fn, "cannot create the Bluesky account: %v", err)
			}
			if row := account_hosted_get(user, id); row != nil {
				identifier = row_string(row, "identifier")
			}
		}
	}

	return sl_encode(map[string]any{
		"id":         id,
		"type":       ptype,
		"label":      label,
		"identifier": identifier,
		"created":    now,
		"verified":   verified,
		"device":     device,
		"superseded": superseded,
		"existing":   false,
	}), nil
}

// account_login_live reports whether the session a browser push account was
// registered from (its stored hash) is still signed in. A session ends by
// sign-out, by revocation from the sessions list, by expiry, or by a purge of
// the sessions; each is seen here, where a push is about to go.
func account_login_live(login string) bool {
	live, err := db_open("db/sessions.db").exists("select 1 from sessions where code=? and expires>=?", login, now())
	// A read that failed says nothing of the session: the push goes, and the
	// next one asks again.
	return live || err != nil
}

// account_login_end removes a user's browser push accounts bound to a session
// that has just ended, at sign-out, before any push looks, and tells the app
// each is gone (account_removed), as every other removal does. It never
// fails the sign-out: an account whose read or removal fails is left for its
// next push, which finds the session ended and retires it the same way.
func account_login_end(user *User, login string) {
	if user == nil || login == "" {
		return
	}
	db := db_user(user, "user")
	if db == nil {
		return
	}
	defer db.close()
	if db.absent || db_quarantined(db.path) {
		return
	}
	failed := func(what string, err error) {
		if db_error_is_corruption(err) {
			db_quarantine(db.path, "sign-out", err)
			return
		}
		warn("Sign-out of user %s: %s: %v", user.UID, what, err)
	}
	rows, err := db.rows("select id from accounts where type='browser' and login=?", login)
	if err != nil {
		failed("browser push accounts not read", err)
		return
	}
	for _, row := range rows {
		id := row_string(row, "id")
		if err := db.exec_e("delete from accounts where id=?", id); err != nil {
			failed("browser push account "+id+" not removed", err)
			continue
		}
		account_removed(user, id)
	}
}

// account_hosted_lock is held while a user's hosted account is checked for and
// made, so one handle gets one account on each network.
func account_hosted_lock(user *User) *sync.Mutex {
	return lock("accounts hosted " + user.UID)
}

// account_hosted_checked runs between the check for a hosted account and its
// making; tests hold overlapping adds there.
var account_hosted_checked = func() {}

// account_hosted_add makes a hosted account on a handle the user holds, with
// its keys and its actor, as mochi.account.add makes one, for a caller in
// core: a registration in development (clients.go). Not for Bluesky, whose
// identity the directory must hold first. The handle is read again under its
// lock (handle_hold), as mochi.account.add reads it, so none is made on a
// name released since the caller read it, or on one being freed
// (handle_releasing). Answers the account's id.
func account_hosted_add(user *User, ptype string, h *handle) (string, error) {
	hosted := account_hosted_lock(user)
	hosted.Lock()
	defer hosted.Unlock()
	release := handle_hold(h.Domain, h.Name)
	defer release()
	if held := handle_get(h.Domain, h.Name); held == nil || held.User != user.UID || handle_releasing(h.Domain, h.Name) {
		return "", fmt.Errorf("the handle is not held")
	}
	if account_hosted(user, ptype, h.Domain, h.Name) != nil {
		return "", fmt.Errorf("the handle already has an account on %s", ptype)
	}
	account_hosted_checked()
	db := db_user(user, "user")
	defer db.close()
	id := uid()
	data := json_encode(map[string]any{"hosted": true, "handle": h.Name, "domain": h.Domain})
	if _, err := db.internal.Exec("insert into accounts (id, type, label, identifier, data, created, verified, device) values (?, ?, '', ?, ?, ?, ?, '')",
		id, ptype, network_address(ptype, h.Name, h.Domain), data, now(), now()); err != nil {
		return "", err
	}
	if err := keypairs_create(user, id, ptype); err != nil {
		db.row_remove(reg_accounts, map[string]any{"id": id})
		return "", err
	}
	if err := actor_register(user, id, ptype, h.Domain, h.Name); err != nil {
		keypairs_delete(db, id)
		db.row_remove(reg_accounts, map[string]any{"id": id})
		return "", err
	}
	return id, nil
}

// mochi.account.profile() -> list: The accounts on other networks the user shows
// on their profile page, as the page links them: type, identifier, name and url.
// Shown by the user's choice, so no permission; a profile is read by anyone
func api_account_profile(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user, _ := principal_storage(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	rows, _ := db_user_brief(user, "user").rows("select id, type, label, identifier, data from accounts where enabled=1 order by created")
	shown := []any{}
	for _, row := range rows {
		ptype := row_string(row, "type")
		if !provider_network(ptype) {
			continue
		}
		data := account_data(row)
		if on, _ := data["profile"].(bool); !on {
			continue
		}
		name, _ := data["name"].(string)
		if name == "" {
			name = row_string(row, "label")
		}
		// A hosted XMPP or Matrix account is known by the address its handle
		// makes, and one on no handle its user holds is none to show.
		identifier := hosted_identifier(user, row)
		if identifier == "" && account_hosted_flag(row) && (ptype == "xmpp" || ptype == "matrix") {
			continue
		}
		address, _ := data["url"].(string)
		// A hosted account's page: a fediverse account's permanent id, which
		// answers a browser with the person's profile, and the address an
		// XMPP or Matrix client opens a chat with.
		if address == "" && account_hosted_flag(row) {
			switch ptype {
			case "fediverse":
				address = account_actor(user, row_string(row, "id"))
			case "xmpp":
				address = "xmpp:" + identifier
			case "matrix":
				address = "https://matrix.to/#/" + identifier
			}
		}
		shown = append(shown, map[string]any{"type": ptype, "identifier": identifier, "name": name, "url": address})
	}
	return sl_encode(shown), nil
}

// mochi.account.update(id, label=..., enabled=..., profile=..., automated=..., aliases=[...], home=..., handle=..., domain=...) -> bool: Update an account; profile is whether it is shown on the user's profile page, automated whether a hosted account is marked as fed by sources, aliases the person's accounts elsewhere (handles or ids) that may move to this one, which its fediverse document names as its own, home the feed a hosted fediverse or Bluesky account's posts from other apps land in, or empty for none, and handle moves a hosted Bluesky or fediverse account restored here and not moved yet (its restoring field) here onto that name - one of the user's own handles or a free one reserved for them - on the domain its restoring field names where it names one (a Bluesky account's own domain, its handle there held again here, or one a move begun there that the directory may yet take left it waiting for), else on domain, the user's choice; a Bluesky account moves if the identity directory lists a rotation key it holds and no other account here holds its identity, a fediverse one while its old server still serves it with the key it holds; where the restoring field names a domain, domain given with handle is the one the user was shown, and the move is refused as changed (errors.account_target_changed) whenever the account now moves onto another; where it names none and domain is not given, the move is refused (errors.invalid_request); otherwise nothing changes and the call fails saying why
func api_account_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: integer>, [label=...], [enabled=...]")
	}

	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	id, ok := account_id_arg(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	db := db_user(user, "user")
	defer db.close()

	// Check account exists
	exists, _ := db.exists("select 1 from accounts where id=?", id)
	if !exists {
		return sl.False, nil
	}

	// changed: the account's own document differs; shown: the accounts the
	// person shows on their profile differ, which every hosted fediverse
	// account's document links.
	changed, shown := false, false

	// The domain the user was shown a move onto, read before the move it
	// goes with whatever order the keywords come in.
	target := ""
	for _, kv := range kwargs {
		if string(kv[0].(sl.String)) == "domain" {
			target, _ = sl.AsString(kv[1])
		}
	}

	// Process kwargs
	for _, kv := range kwargs {
		key := string(kv[0].(sl.String))
		switch key {
		case "handle":
			// A hosted Bluesky or fediverse account restored here and not
			// moved yet moves onto this name on the domain it moves onto,
			// as its user was shown it, or on the one they chose
			// (restore_ask).
			handle, _ := sl.AsString(kv[1])
			if err := restore_ask(user, id, handle, target); err != nil {
				return sl_error(fn, "%v", err)
			}

		case "label":
			label, _ := sl.AsString(kv[1])
			db.account_set(id, map[string]any{"label": label})
			changed = true
			// A hosted Bluesky account's profile record carries the name.
			if row := account_hosted_get(user, id); row != nil && row["type"] == "bluesky" {
				if err := atproto_profile_write(thread_context(t), user, id); err != nil {
					debug("Bluesky profile of %s not updated: %v", id, err)
				}
			}

		case "labelers":
			// The labellers a hosted Bluesky account subscribes to, by
			// identifier, whose labels come back on what it reads.
			row := account_hosted_get(user, id)
			if row == nil || row["type"] != "bluesky" {
				return sl_error(fn, "only a hosted Bluesky account has labellers")
			}
			var labelers []any
			for _, value := range object_strings(sl_decode(kv[1])) {
				value = strings.TrimSpace(value)
				if !resolve_did_re.MatchString(value) {
					return sl_error(fn, "%q is not an identifier", value)
				}
				labelers = append(labelers, value)
			}
			if len(labelers) > 20 {
				return sl_error(fn, "too many labellers")
			}
			var value any
			if len(labelers) > 0 {
				value = labelers
			}
			if err := db.account_data_set(id, map[string]any{"labelers": value}); err != nil {
				return sl_error(fn, "%v", err)
			}

		case "home":
			// The feed a hosted account's posts from other apps land in, or
			// none (decision 42).
			row := account_hosted_get(user, id)
			if row == nil || !account_homed(row) {
				return sl_error(fn, "only a hosted fediverse or Bluesky account has a home feed")
			}
			feed, _ := sl.AsString(kv[1])
			if feed != "" && !valid(feed, "entity") {
				return sl_error(fn, "invalid feed")
			}
			var value any
			if feed != "" {
				value = feed
			}
			if err := db.account_data_set(id, map[string]any{"home": value}); err != nil {
				return sl_error(fn, "%v", err)
			}

		case "enabled":
			var val int
			switch v := kv[1].(type) {
			case sl.Bool:
				if v {
					val = 1
				}
			case sl.Int:
				i, _ := v.Int64()
				val = int(i)
			}
			db.account_set(id, map[string]any{"enabled": val})
			// A linked chat account's session follows the switch.
			linked_refresh(user, id)
			// Only an enabled account is shown on the profile.
			if account_profile_flag(db, id) {
				shown = true
			}

		case "default":
			val, _ := sl.AsString(kv[1])
			if val != "" {
				// Clear the flag on any other account currently holding this default.
				rows, _ := db.rows("select id from accounts where \"default\"=?", val)
				for _, r := range rows {
					if other, ok := r["id"].(string); ok {
						db.account_set(other, map[string]any{"default": ""})
					}
				}
			}
			db.account_set(id, map[string]any{"default": val})

		case "model":
			// The model an AI account asks for, or its provider's default.
			// Only its own key of the data is written, so a writer of
			// another key meanwhile is not undone; the identifier names the
			// model, as it does when the account is added.
			model, _ := sl.AsString(kv[1])
			row, err := db.row("select type from accounts where id=?", id)
			if err != nil || row == nil || !provider_has_capability(row_string(row, "type"), "ai") {
				return sl_error(fn, "only an AI account has a model")
			}
			var value any
			identifier := "default"
			if model != "" {
				value, identifier = model, model
			}
			if err := db.account_data_set(id, map[string]any{"model": value}); err != nil {
				return sl_error(fn, "%v", err)
			}
			db.account_set(id, map[string]any{"identifier": identifier})

		case "profile", "automated":
			// profile: whether the user shows the account on their profile
			// page, which links it with rel="me" for the network to verify.
			// automated: whether a hosted account is marked as fed by sources
			// rather than by the person, which the fediverse shows as a
			// Service (decision 30).
			on := false
			switch v := kv[1].(type) {
			case sl.Bool:
				on = bool(v)
			case sl.Int:
				i, _ := v.Int64()
				on = i != 0
			}
			var value any
			if on {
				value = true
			}
			if err := db.account_data_set(id, map[string]any{key: value}); err != nil {
				return sl_error(fn, "%v", err)
			}
			if key == "profile" {
				shown = true
			} else {
				changed = true
			}

		case "summary", "page", "moderators", "restricted", "sensitive":
			// A group's document (phase 20): its description, its page for a
			// browser, the accounts that moderate it (its attributedTo
			// collection), whether only they may post, and whether it is
			// marked sensitive.
			row := account_hosted_get(user, id)
			if row == nil || !account_group(row) {
				return sl_error(fn, "only a group has %s", key)
			}
			var set any
			switch key {
			case "summary", "page":
				value, _ := sl.AsString(kv[1])
				value = strings.TrimSpace(value)
				if len(value) > 5000 || (key == "page" && value != "" && !valid(value, "url")) {
					return sl_error(fn, "invalid %s", key)
				}
				if value != "" {
					set = value
				}
			case "moderators":
				list, _ := kv[1].(*sl.List)
				moderators := []string{}
				if list != nil {
					for i := 0; i < list.Len(); i++ {
						moderator, _ := sl.AsString(list.Index(i))
						moderator = strings.TrimSpace(moderator)
						if !activitypub_remote_ok(moderator) {
							return sl_error(fn, "moderators must be ids on the fediverse")
						}
						moderators = append(moderators, moderator)
					}
				}
				if len(moderators) > 100 {
					return sl_error(fn, "at most 100 moderators")
				}
				if len(moderators) > 0 {
					set = moderators
				}
			default:
				on := false
				switch v := kv[1].(type) {
				case sl.Bool:
					on = bool(v)
				case sl.Int:
					i, _ := v.Int64()
					on = i != 0
				}
				if on {
					set = true
				}
			}
			if err := db.account_data_set(id, map[string]any{key: set}); err != nil {
				return sl_error(fn, "%v", err)
			}
			changed = true

		case "aliases":
			// The person's other identities, resolved to their ids: a Move
			// from one of them to this account is accepted by the other
			// server only when this account's document names it.
			list, _ := kv[1].(*sl.List)
			aliases := []string{}
			if list != nil {
				ctx := activitypub_signing(thread_context(t), user, id)
				for i := 0; i < list.Len(); i++ {
					address, _ := sl.AsString(list.Index(i))
					r, err := author_resolve(ctx, strings.TrimSpace(address))
					if err != nil || r.Network != "fediverse" || r.ID == "" {
						return sl_error(fn, "cannot resolve %s", address)
					}
					aliases = append(aliases, r.ID)
				}
			}
			var value any
			if len(aliases) > 0 {
				value = aliases
			}
			if err := db.account_data_set(id, map[string]any{"aliases": value}); err != nil {
				return sl_error(fn, "%v", err)
			}
			changed = true

		case "endpoint":
			// Used by function_push_register's local-distributor branch
			// to write back the canonical path-only endpoint that
			// embeds the just-allocated account id.
			endpoint, _ := sl.AsString(kv[1])
			if err := db.account_data_set(id, map[string]any{"endpoint": endpoint}); err != nil {
				return sl_error(fn, "%v", err)
			}
			db.account_set(id, map[string]any{"identifier": endpoint})
		}
	}

	// The servers that keep a copy of a changed document are sent it. A Bluesky
	// account's name was written to its profile record above.
	if changed {
		if row := account_hosted_get(user, id); row != nil && row["type"] == "fediverse" {
			account_changed(user, id)
		}
	}
	if shown {
		accounts_shown_changed(user)
	}

	return sl.True, nil
}

// account_profile_flag is whether the user has chosen to show an account on
// their profile, enabled or not.
func account_profile_flag(db *DB, id string) bool {
	row, _ := db.row("select data from accounts where id=?", id)
	if row == nil {
		return false
	}
	on, _ := account_data(row)["profile"].(bool)
	return on
}

// accounts_shown_changed follows a change to the accounts the user shows on
// their profile: every hosted fediverse account's document links them, and
// the app that keeps the user's friends (the friends service's: People, which
// gives friends' servers the XMPP and Matrix addresses among them) is asked to
// tell them, after the change and apart from the caller.
func accounts_shown_changed(user *User) {
	for _, row := range accounts_hosted(user, "fediverse") {
		if !account_group(row) {
			account_changed(user, row_string(row, "id"))
		}
	}
	identity := user.identity()
	if identity == nil {
		return
	}
	app := app_for_function(user, "profile/accounts")
	if app == nil {
		return
	}
	go func() {
		// One call at a time, so a later call reads what the profile shows
		// later: the app versions what it sends as it reads, and a friend
		// keeps the newest.
		accounts_shown_lock.Lock()
		defer accounts_shown_lock.Unlock()
		if _, err := activitypub_call(user, app, "profile/accounts", Map{"identity": identity.ID}); err != nil {
			info("Profile accounts of %s: %s: %v", user.UID, app.id, err)
		}
	}()
}

// accounts_shown_lock holds the apps' profile/accounts calls to one at a time.
var accounts_shown_lock sync.Mutex

// account_changing are the hosted accounts whose copy on other networks is
// out of date, each sent once its changes have paused (account_change_delay),
// so a run of edits goes out as one.
var (
	account_changing      = map[string]*time.Timer{}
	account_changing_lock sync.Mutex
	account_change_delay  = 10 * time.Second
)

// account_changed notes that what other networks hold of a hosted account has
// changed - its name, the person's profile, its links, its key, its aliases -
// for it to be sent to them: a fediverse account's document as an Update to
// its followers' servers, a Bluesky account's profile record rewritten.
func account_changed(user *User, account string) {
	key := user.UID + " " + account
	account_changing_lock.Lock()
	defer account_changing_lock.Unlock()
	if timer, found := account_changing[key]; found {
		timer.Reset(account_change_delay)
		return
	}
	account_changing[key] = time.AfterFunc(account_change_delay, func() {
		account_changing_lock.Lock()
		delete(account_changing, key)
		account_changing_lock.Unlock()
		guard("account change", nil, func() { account_change_send(user, account) })
	})
}

// account_change_send sends a hosted account as it stands to the network it
// is on.
func account_change_send(user *User, account string) {
	row := account_hosted_get(user, account)
	if row == nil {
		return
	}
	switch row["type"] {
	case "fediverse":
		activitypub_update_send(user, account)
	case "bluesky":
		if err := atproto_profile_write(context.Background(), user, account); err != nil {
			debug("Bluesky profile of %s not updated: %v", account, err)
		}
	}
}

// account_profile_changed notes that the person's own profile - their name,
// avatar, banner, summary or the accounts they show on it - has changed, which
// each of their hosted fediverse and Bluesky accounts carries.
func account_profile_changed(user *User) {
	for _, network := range []string{"fediverse", "bluesky"} {
		for _, row := range accounts_hosted(user, network) {
			if account_group(row) {
				continue
			}
			account_changed(user, row_string(row, "id"))
		}
	}
}

// mochi.account.refresh() -> None: Tell the networks the user's profile has
// changed - their name, avatar, banner or summary - so each hosted account's
// copy there follows: a fediverse account's followers' servers are sent its
// document, a Bluesky account's profile record is rewritten. Sent once the
// changes pause. It sends only what the user's own accounts already publish,
// so it needs no permission.
func api_account_refresh(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	account_profile_changed(user)
	return sl.None, nil
}

// mochi.account.featured(account) -> None: Tell the account's network that the
// posts it pins have changed. A hosted Bluesky account's profile record is
// written again, once the changes pause, pinning the newest of the posts the
// apps name through atproto/featured. A hosted fediverse account's followers
// learn of a pin from the Add or Remove the app sends, and a linked account's
// profile is the app's to write, so for those it does nothing. Behind the
// account permission
func api_account_featured(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account); err != nil {
		return nil, err
	}
	user, row, _, err := account_acting(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if row["type"] == "bluesky" {
		account_changed(user, account)
	}
	return sl.None, nil
}

// mochi.account.remove(id) -> bool: Remove an account; a hosted one only in a
// request that has passed a step-up (mochi.user.session.reauthenticate)
func api_account_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: integer>")
	}

	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	id, ok := account_id_arg(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	db := db_user(user, "user")
	defer db.close()

	// Check the account exists; the caller distinguishes "no such account" from
	// "removed" by the return value.
	row, _ := db.row("select id, type, identifier, data, enabled from accounts where id=?", id)
	if row == nil {
		return sl.False, nil
	}
	// A hosted account goes with what it published and its followers, which
	// signing in again does not bring back, so its removal needs a step-up
	// passed in this request, whichever app or action asks
	// (reauthentication_mark).
	if ptype, _ := row["type"].(string); provider_network(ptype) && account_hosted_flag(row) && !reauthenticated(t) {
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.reauthentication_required", nil))
	}
	// An account shown on the profile leaves it either way below.
	if on, _ := account_data(row)["profile"].(bool); on && row_int(row, "enabled") == 1 {
		defer accounts_shown_changed(user)
	}
	// An OAuth account is also the identity the user signs in with. Removing
	// it here revokes the grants it holds; the sign-in link is unlinked on
	// the login page, with the last-method guard that has, and the row goes
	// with whichever of the two is removed last.
	if ptype, _ := row["type"].(string); provider_get(ptype) != nil && provider_get(ptype).Flow == "oauth" {
		oauth_account_revoke(row)
		oauth_sources_forget(id)
		subject, _ := row["identifier"].(string)
		if linked, _ := db_open("db/users.db").exists("select 1 from oauth where user=? and provider=? and subject=?", user.UID, ptype, subject); linked {
			db.account_set(id, map[string]any{"data": "{}"})
			return sl.True, nil
		}
	}
	// A linked account's session ends and its server is told, best effort;
	// the sign-in a Mastodon or Bluesky link gave goes with it, unless it is
	// the user's last way in.
	if l := linked_from(user, row); l != nil {
		ctx, cancel := context.WithTimeout(thread_context(t), 10*time.Second)
		defer cancel()
		linked_forget(ctx, l)
		defer linked_removed(user.UID, l.id)
		linked_signin_end(l)
	}
	// A hosted account's followers are told it is gone, and its id answers
	// gone from now on (activitypub.go); a Bluesky account's identity is
	// tombstoned and its repository dropped (atproto.go). It is removed once,
	// though a release of its name removes it meanwhile (account_hosted_end):
	// one being removed by another is refused as being removed, and one gone
	// by the time it is claimed answers as no such account. A row flagged
	// hosted of a type no network has, as a restored bundle may carry, has
	// nothing to end there and goes as any other.
	if ptype, _ := row["type"].(string); provider_network(ptype) && account_hosted_flag(row) {
		removed, err := account_hosted_end(user, id, nil)
		if err != nil {
			return sl_error(fn, "%v", account_unremoved(user, id, err))
		}
		return sl.Bool(removed), nil
	}
	// Its encryption device goes with it (encryption.go).
	if ptype := row_string(row, "type"); ptype == "matrix" || ptype == "xmpp" {
		encryption_forget(user, row)
	}
	keypairs_delete(db, id)
	db.row_remove(reg_accounts, map[string]any{"id": id})
	account_removed(user, id)
	return sl.True, nil
}

// account_removal_function is the function of the notifications app that
// core calls once an account is gone (account_removed).
const account_removal_function = "accounts/removed"

// account_removed tells the notifications app, which keeps its destinations
// and queued pushes by account, that one of a user's accounts is gone, from
// every path that removes one: the user removing it, a handle released by
// the user or the administrator, an identity unlinked, a device forgotten, a
// push destination its service retired. So no caller has to remember, and
// none leaves orphan rows. Called once the account's row is gone, as the
// server, with id=<the account's id>, the way core calls an app's service
// function elsewhere (service_call_as_server): the app's own removal ends in
// mochi.account.remove and is told too, so its function only forgets what it
// keeps and removes no account. An app that declares no such function is left
// as it is, and a failure is logged: the removal has happened either way.
func account_removed(user *User, id string) {
	if user == nil || id == "" {
		return
	}
	guard("account removed", nil, func() {
		a := app_for_service(user, "notifications")
		if a == nil {
			return
		}
		av := a.active(user)
		if av == nil {
			return
		}
		apps_lock.Lock()
		_, declared := av.Functions[account_removal_function]
		apps_lock.Unlock()
		if !declared || user_pending(user) {
			return
		}
		if _, err := account_removed_call(user, a, account_removal_function, Map{"id": id}); err != nil {
			info("Account %s of user %s: the notifications app was not told it is gone: %v", id, user.UID, err)
		}
	})
}

// account_removed_call is how account_removed calls the app: app_call_as_server,
// a var so a test can see the calls.
var account_removed_call = app_call_as_server

// mochi.account.grant(provider, capability, target, account="", scheme="", challenge="") -> dict: Start the OAuth consent that grants a capability to an account of the provider, answering {url} for the browser to visit; it returns to target with granted=<capability> and the account's id. With a native app's scheme and PKCE challenge the consent runs in the system browser, answers {url, nonce}, returns on the app's deep link, and the grant lands at the exchange
func api_account_grant(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	action, _ := t.Local("action").(*Action)
	if action == nil || action.web == nil {
		return sl_error(fn, "no request context")
	}
	var name, capability, target, account, scheme, challenge string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "provider", &name, "capability", &capability, "target", &target, "account?", &account, "scheme?", &scheme, "challenge?", &challenge); err != nil {
		return sl_error(fn, "%v", err)
	}
	// A native app's consent runs in the system browser, which holds no
	// session: the ceremony is bound by the app's PKCE verifier at the
	// exchange instead, as a mobile sign-in link is.
	mode := "grant"
	if scheme != "" || challenge != "" {
		if !oauth_valid_mobile_scheme(scheme) {
			return sl_error(fn, "invalid scheme")
		}
		if len(challenge) < 32 || len(challenge) > 128 {
			return sl_error(fn, "invalid challenge")
		}
		mode = "mobile"
	}
	provider, ok := oauth_providers()[name]
	if !ok || !oauth_enabled(name) {
		return sl_error(fn, "unknown provider")
	}
	if len(oauth_grants[name][capability]) == 0 {
		return sl_error(fn, "unknown capability")
	}
	if redirect_local(target) == "" {
		return sl_error(fn, "invalid target")
	}
	hint := ""
	if account != "" {
		row, _ := db_user_brief(user, "user").row("select id, type, identifier from accounts where id=?", account)
		if row == nil || row_string(row, "type") != name {
			return sl_error(fn, "unknown account")
		}
		hint = row_string(row, "identifier")
	}
	url, returned, err := oauth_begin_ceremony(action.web, provider, name, user.UID, target, mode, scheme, challenge, "", &oauth_grant{capability: capability, hint: hint})
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if mode == "mobile" {
		return sl_encode(map[string]any{"url": url, "nonce": returned}), nil
	}
	return sl_encode(map[string]any{"url": url}), nil
}

// mochi.account.throttled() -> bool: Report whether the caller's next
// verification attempt would be refused by the guessing gate. An app checks
// this first and answers 429 itself: mochi.account.verify cannot report the
// refusal in its return, because its answer is a bare boolean that deployed
// clients parse by shape.
func api_account_throttled(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	return sl.Bool(stepup_gate_refused(user.UID)), nil
}

// mochi.account.verify(id, code?) -> bool: Verify an account or resend code
func api_account_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <id: integer>, [code: string]")
	}

	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	id, ok := account_id_arg(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	var code string
	if len(args) > 1 && args[1] != sl.None {
		c, ok := sl.AsString(args[1])
		if !ok {
			return sl_error(fn, "invalid code")
		}
		code = c
	}

	db := db_user(user, "user")
	defer db.close()

	// Get account with data
	row, err := db.row("select id, type, identifier, data, verified from accounts where id=?", id)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	if row == nil {
		return sl_error(fn, "account not found")
	}

	// Check if already verified
	verified, _ := row["verified"].(int64)
	if verified > 0 {
		return sl.True, nil
	}

	ptype, _ := row["type"].(string)
	provider := provider_get(ptype)
	if provider == nil || !provider.Verify {
		// Account type doesn't require verification
		return sl.True, nil
	}

	identifier, _ := row["identifier"].(string)
	raw, _ := row["data"].(string)

	var data map[string]any
	if raw != "" {
		json.Unmarshal([]byte(raw), &data)
	}
	if data == nil {
		data = make(map[string]any)
	}

	now := time.Now().Unix()

	if code == "" {
		if err := account_verification_allowed(identifier, user.UID); err != nil {
			return nil, err
		}

		// Resend verification code
		existing_code, _ := data["code"].(string)
		expires, _ := data["expires"].(float64)

		language := user_language(user)
		if existing_code != "" && int64(expires) > now {
			// Reuse existing code, extend expiration
			data["expires"] = now + 3600
			data_json, _ := json.Marshal(data)
			db.account_set(id, map[string]any{"data": string(data_json)})
			account_send_verification_email(identifier, existing_code, language)
		} else {
			// Generate new code
			new_code := account_generate_code(10)
			data["code"] = new_code
			data["expires"] = now + 3600

			data_json, _ := json.Marshal(data)
			db.account_set(id, map[string]any{"data": string(data_json)})

			account_send_verification_email(identifier, new_code, language)
		}
		return sl.True, nil
	}

	// Verify the code
	stored_code, _ := data["code"].(string)
	expires, _ := data["expires"].(float64)

	// Constant time, and behind the same gate as every other guessable secret on
	// this surface. The code carries ~58 bits, so neither closes a reachable
	// hole; the point is that this path stops being the one exception.
	if !stepup_gate_reserve(user.UID) {
		return sl_error(fn, "too many attempts")
	}
	matched := false
	defer func() { stepup_gate_done(user.UID, matched) }()
	if stored_code == "" || subtle.ConstantTimeCompare([]byte(code), []byte(stored_code)) != 1 {
		return sl.False, nil
	}
	matched = true

	if int64(expires) < now {
		// Expired is a failed verification, not a fault here. Raising aborted
		// the calling handler, which core reports as a 500 and mails to the
		// operator for what is ordinary user behaviour.
		return sl.False, nil
	}

	// Code matches - mark as verified and clear code data
	delete(data, "code")
	delete(data, "expires")

	data_json, _ := json.Marshal(data)
	db.account_set(id, map[string]any{"verified": now, "data": string(data_json)})

	return sl.True, nil
}

// account_verification_allowed charges both verification buckets for one send.
// The choke point is here rather than at the call sites so a later caller
// cannot reach the mailer without paying.
func account_verification_allowed(to string, sender string) error {
	recipient := email_address(to)
	if recipient == "" {
		return nil
	}
	if !rate_limit_verification.allow(recipient) {
		return rate_limit_refuse(rate_limit_verification, recipient,
			"verification emails per address per 15 minutes")
	}
	if sender != "" && !rate_limit_verification_sender.allow(sender) {
		return rate_limit_refuse(rate_limit_verification_sender, sender,
			"verification emails per sender per 15 minutes")
	}
	return nil
}

// account_send_verification_email sends a styled HTML email with a verification
// code, localised to the given language (BCP 47 tag) via the core label
// resolver's fallback chain.
func account_send_verification_email(to string, code string, language string) {
	subject := resolve_core_label(language, "email.verification.subject", nil)
	heading := resolve_core_label(language, "email.verification.heading", nil)
	tagline := resolve_core_label(language, "email.verification.tagline", nil)
	expiry := resolve_core_label(language, "email.verification.expiry", nil)
	ignore := resolve_core_label(language, "email.verification.ignore", nil)
	html_body := `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin: 0; padding: 0; background-color: #f4f4f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="min-height: 100vh;">
    <tr>
      <td align="center" style="padding: 40px 20px;">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width: 440px; background-color: #ffffff; border-radius: 12px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);">
          <tr>
            <td style="padding: 40px 40px 32px 40px; text-align: center;">
              <h1 style="margin: 0 0 8px 0; font-size: 24px; font-weight: 600; color: #18181b;">` + html.EscapeString(heading) + `</h1>
              <p style="margin: 0; font-size: 15px; color: #71717a;">` + html.EscapeString(tagline) + `</p>
            </td>
          </tr>
          <tr>
            <td style="padding: 0 40px;">
              <div style="background-color: #f4f4f5; border-radius: 8px; padding: 24px; text-align: center;">
                <span style="font-family: 'SF Mono', Monaco, 'Cascadia Code', monospace; font-size: 32px; font-weight: 600; letter-spacing: 4px; color: #18181b;">` + html.EscapeString(code) + `</span>
              </div>
            </td>
          </tr>
          <tr>
            <td style="padding: 32px 40px 40px 40px; text-align: center;">
              <p style="margin: 0; font-size: 14px; color: #a1a1aa;">` + html.EscapeString(expiry+". "+ignore) + `</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`
	email_send_html(to, subject, html_body)
}

// AccountTestResult represents the result of testing an account
type AccountTestResult struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

// account_client is the HTTP client for every provider whose address the user
// supplies: url_transport checks the resolved address on each hop, which a URL
// string test cannot. Fixed-vendor providers have no such address and skip it.
func account_client(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: url_transport}
}

// account_failure logs the transport error and returns the plain user-facing
// message without it: the detail is a network oracle on a user-supplied
// address. key is the plain label; the _detail form is for fixed-vendor
// providers only.
func account_failure(language string, key string, provider string, err error) AccountTestResult {
	info("Account test failed for %s provider: %v", provider, err)
	return AccountTestResult{Success: false, Message: resolve_core_label(language, key, nil)}
}

// account_display_label returns a friendly name for a connected account, for
// use in test-notification bodies.
func account_display_label(row map[string]any, language string) string {
	if label, _ := row["label"].(string); label != "" {
		return label
	}
	ptype, _ := row["type"].(string)
	identifier, _ := row["identifier"].(string)
	if ptype == "email" && identifier != "" {
		return identifier
	}
	key := "account.display." + ptype
	resolved := resolve_core_label(language, key, nil)
	if resolved != key {
		return resolved
	}
	return ptype
}

// mochi.account.test(id) -> dict: Test an account connection
func api_account_test(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: integer>")
	}

	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	id, ok := account_id_arg(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	db := db_user(user, "user")
	defer db.close()

	// Get account with data
	row, err := db.row("select id, type, identifier, label, data from accounts where id=?", id)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	if row == nil {
		return sl_error(fn, "account not found")
	}

	ptype, _ := row["type"].(string)
	identifier, _ := row["identifier"].(string)
	raw, _ := row["data"].(string)

	var data map[string]any
	if raw != "" {
		json.Unmarshal([]byte(raw), &data)
	}

	var result AccountTestResult

	language := user_language(user)
	label := account_display_label(row, language)
	switch ptype {
	case "email":
		result = account_test_email(identifier, language, label)

	case "browser", "unifiedpush":
		result = account_test_webpush(ptype, data, language, label)

	case "fcm":
		var retire bool
		result, retire = account_test_fcm(data, language, label)
		if !result.Success && retire {
			// Permanent FCM failure (UNREGISTERED / INVALID_ARGUMENT) —
			// drop the row here too so the next FcmRegistrar.connect from
			// the phone replaces it cleanly. Without this, every Test
			// click re-hits Google with the same dead token forever.
			db.exec("delete from accounts where id=?", id)
			account_removed(user, id)
		}

	case "pushbullet":
		token, _ := data["token"].(string)
		result = account_test_pushbullet(token, language, label)

	case "claude":
		api_key, _ := data["api_key"].(string)
		result = account_test_claude(api_key, language)

	case "openai":
		api_key, _ := data["api_key"].(string)
		result = account_test_openai(api_key, language)

	case "mcp":
		url := identifier
		token, _ := data["token"].(string)
		result = account_test_mcp(url, token, language)

	case "ntfy":
		server, _ := data["server"].(string)
		topic, _ := data["topic"].(string)
		token, _ := data["token"].(string)
		result = account_test_ntfy(server, topic, token, language, label)

	case "url":
		url := identifier
		secret, _ := data["secret"].(string)
		result = account_test_url(url, secret, language)

	case "apple", "caldav", "google":
		result = caldav_test(user, row, language)

	case "fediverse", "bluesky", "xmpp", "matrix", "mastodon", "lemmy":
		// A hosted account has nothing to test; a linked one is checked with
		// its server.
		l := linked_from(user, row)
		if l == nil {
			result = AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.server_connected", nil)}
			break
		}
		ctx, cancel := context.WithTimeout(thread_context(t), linked_timeout)
		err = linked_verify(ctx, l)
		cancel()
		switch {
		case err == nil:
			result = AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.server_connected", nil)}
		case errors.Is(err, linked_signed_out):
			result = account_failure(language, "accounts.test.authentication_failed", ptype, err)
		default:
			result = account_failure(language, "accounts.test.connection_failed", ptype, err)
		}

	default:
		result = AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.unknown_type", nil)}
	}

	return sl_encode(map[string]any{
		"success": result.Success,
		"message": result.Message,
	}), nil
}

// account_test_email sends a test email, localised to the recipient user's
// language preference via the core label resolver.
func account_test_email(address string, language string, account_label string) AccountTestResult {
	subject := resolve_core_label(language, "email.test.subject", nil)
	heading := resolve_core_label(language, "email.test.heading", nil)
	body := resolve_core_label(language, "email.test.body", map[string]any{"account": account_label})
	html_body := `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin: 0; padding: 0; background-color: #f4f4f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
    <tr>
      <td align="center" style="padding: 20px;">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width: 440px; background-color: #ffffff; border-radius: 12px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);">
          <tr>
            <td style="padding: 40px; text-align: center;">
              <h1 style="margin: 0 0 12px 0; font-size: 24px; font-weight: 600; color: #18181b;">` + html.EscapeString(heading) + `</h1>
              <p style="margin: 0; font-size: 15px; color: #52525b;">` + html.EscapeString(body) + `</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`
	email_send_html(address, subject, html_body)
	return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.email_sent", nil)}
}

// account_test_webpush sends a test push, localised to the recipient user's
// language preference, to a Web Push subscription: a browser's, or the
// endpoint a UnifiedPush distributor allocated (opaque, ours or a third
// party's). provider names which in a failure's log line.
func account_test_webpush(provider string, data map[string]any, language string, account_label string) AccountTestResult {
	webpush_ensure()
	if webpush_public == "" || webpush_private == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.push_not_configured", nil)}
	}

	endpoint, _ := data["endpoint"].(string)
	auth, _ := data["auth"].(string)
	p256dh, _ := data["p256dh"].(string)

	if endpoint == "" || auth == "" || p256dh == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.subscription_invalid", nil)}
	}

	payload, _ := json.Marshal(map[string]string{
		"title": resolve_core_label(language, "push.test.title", nil),
		"body":  resolve_core_label(language, "push.test.body", map[string]any{"account": account_label}),
	})

	host, _ := data["host"].(string)
	status, err := webpush_send(endpoint, auth, p256dh, host, payload, 60)
	if err != nil {
		return account_failure(language, "accounts.test.push_failed", provider, err)
	}
	if status == http.StatusCreated {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.notification_sent", nil)}
	} else if webpush_gone(status) {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.subscription_expired", nil)}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.push_failed", nil)}
}

// account_test_fcm sends a test notification through the production delivery
// path. The bool is retire: the token is permanently dead (UNREGISTERED /
// INVALID_ARGUMENT) and the caller should drop the row.
func account_test_fcm(data map[string]any, language string, account_label string) (AccountTestResult, bool) {
	if setting_effective("fcm.service_account") == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.fcm_not_configured", nil)}, false
	}
	title := resolve_core_label(language, "push.test.title", nil)
	body := resolve_core_label(language, "push.test.body", map[string]any{"account": account_label})
	success, retire, _, detail := account_deliver_fcm(data, title, body, "", "notifications-test-", "notifications", "")
	if success {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.notification_sent", nil)}, false
	}
	message := detail
	if message == "" {
		message = resolve_core_label(language, "accounts.test.push_failed", nil)
	}
	return AccountTestResult{Success: false, Message: message}, retire
}

// account_test_pushbullet sends a test notification via Pushbullet
func account_test_pushbullet(token string, language string, account_label string) AccountTestResult {
	if token == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_token", nil)}
	}

	payload, _ := json.Marshal(map[string]string{
		"type":  "note",
		"title": resolve_core_label(language, "push.test.title", nil),
		"body":  resolve_core_label(language, "push.test.body", map[string]any{"account": account_label}),
	})

	req, _ := http.NewRequest("POST", "https://api.pushbullet.com/v2/pushes", bytes.NewReader(payload))
	req.Header.Set("Access-Token", token)
	req.Header.Set("Content-Type", "application/json")

	client := vendor_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.connection_failed_detail", map[string]any{"detail": err.Error()})}
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.push_sent", nil)}
	}

	body, _ := io.ReadAll(resp.Body)
	var data map[string]any
	json.Unmarshal(body, &data)
	if error_map, ok := data["error"].(map[string]any); ok {
		if message, ok := error_map["message"].(string); ok {
			return AccountTestResult{Success: false, Message: message}
		}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.pushbullet_error", nil)}
}

// account_test_claude verifies a Claude API key
func account_test_claude(api_key, language string) AccountTestResult {
	if api_key == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_key", nil)}
	}

	// Listing models proves the key without naming a model: a message to a
	// fixed model fails once that model retires, whatever the key, and costs
	// tokens while it lasts.
	req, _ := http.NewRequest("GET", "https://api.anthropic.com/v1/models", nil)
	req.Header.Set("x-api-key", api_key)
	req.Header.Set("anthropic-version", "2023-06-01")

	client := vendor_client(30 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.connection_failed_detail", map[string]any{"detail": err.Error()})}
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.key_verified", nil)}
	}
	if resp.StatusCode == 401 {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.key_invalid", nil)}
	}

	body, _ := io.ReadAll(resp.Body)
	var data map[string]any
	json.Unmarshal(body, &data)
	if error_map, ok := data["error"].(map[string]any); ok {
		if message, ok := error_map["message"].(string); ok {
			return AccountTestResult{Success: false, Message: message}
		}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.key_failed", nil)}
}

// account_test_openai verifies an OpenAI API key
func account_test_openai(api_key, language string) AccountTestResult {
	if api_key == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_key", nil)}
	}

	req, _ := http.NewRequest("GET", "https://api.openai.com/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+api_key)

	client := vendor_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.connection_failed_detail", map[string]any{"detail": err.Error()})}
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.key_verified", nil)}
	}
	if resp.StatusCode == 401 {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.key_invalid", nil)}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.key_failed", nil)}
}

// account_test_mcp tests connection to an MCP server
func account_test_mcp(url, token, language string) AccountTestResult {
	if url == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_server", nil)}
	}
	if url_is_cloud_metadata(url) {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}

	// Send MCP initialize request
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities":    map[string]any{},
			"clientInfo": map[string]string{
				"name":    "mochi",
				"version": "1.0",
			},
		},
	})

	req, err := http.NewRequest("POST", url, bytes.NewReader(payload))
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := account_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return account_failure(language, "accounts.test.connection_failed", "mcp", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		body, _ := io.ReadAll(resp.Body)
		var result map[string]any
		if json.Unmarshal(body, &result) == nil {
			if _, ok := result["result"]; ok {
				return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.server_connected", nil)}
			}
			if error_map, ok := result["error"].(map[string]any); ok {
				if message, ok := error_map["message"].(string); ok {
					return AccountTestResult{Success: false, Message: message}
				}
			}
		}
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.server_connected", nil)}
	}
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.authentication_failed", nil)}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.connection_failed", nil)}
}

// account_test_ntfy sends a test notification via ntfy
func account_test_ntfy(server, topic, token string, language string, account_label string) AccountTestResult {
	if topic == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_topic", nil)}
	}
	if server == "" {
		server = "https://ntfy.sh"
	}

	url := server + "/" + topic
	if url_is_cloud_metadata(url) {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}
	title := resolve_core_label(language, "push.test.title", nil)
	body := resolve_core_label(language, "push.test.body", map[string]any{"account": account_label})
	req, err := http.NewRequest("POST", url, bytes.NewReader([]byte(body)))
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}
	req.Header.Set("Title", title)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := account_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return account_failure(language, "accounts.test.connection_failed", "ntfy", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.notification_sent", nil)}
	}
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.authentication_failed", nil)}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.ntfy_status", map[string]any{"status": itoa(resp.StatusCode)})}
}

// account_test_url tests an external URL
func account_test_url(url, secret, language string) AccountTestResult {
	if url == "" {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.no_url", nil)}
	}
	if url_is_cloud_metadata(url) {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}

	// Send a test notification
	payload := []byte(`{"test":true}`)
	req, err := http.NewRequest("POST", url, bytes.NewReader(payload))
	if err != nil {
		return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_not_allowed", nil)}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Mochi-Event", "test")

	if secret != "" {
		timestamp := time.Now().Unix()
		signature := account_url_signature(timestamp, payload, secret)
		req.Header.Set("X-Mochi-Timestamp", itoa(int(timestamp)))
		req.Header.Set("X-Mochi-Signature", signature)
	}

	client := account_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return account_failure(language, "accounts.test.connection_failed", "url", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return AccountTestResult{Success: true, Message: resolve_core_label(language, "accounts.test.url_sent", nil)}
	}

	return AccountTestResult{Success: false, Message: resolve_core_label(language, "accounts.test.url_status", map[string]any{"status": itoa(resp.StatusCode)})}
}

// mochi.account.notify(app, category, object, title, body, link?, urgency?, account?, id?, queue?) -> dict:
// Notify the user across one or all verified notification accounts, dispatching
// via the matching provider driver. Returns {sent, failed}. With queue=True the
// caller does not wait for any destination: each push is sent from the push
// queue, and the call returns {queued}. id echoes the notifications row id
// into push payloads so a tap can clear it. For policy-aware routing call
// mochi.service.call("notifications", "send", ...) instead.
func api_account_notify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "accounts/notify"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	var app, category, object, title, body, link, urgency, id, account string
	var queue bool
	if err := sl.UnpackArgs(fn.Name(), args, kwargs,
		"app", &app,
		"category", &category,
		"object", &object,
		"title", &title,
		"body", &body,
		"link?", &link,
		"urgency?", &urgency,
		"account?", &account,
		"id?", &id,
		"queue?", &queue,
	); err != nil {
		return nil, err
	}

	db := db_user(user, "user")
	defer db.close()

	// Opportunistic TTL: drop unifiedpush rows undelivered for 366 days (a year
	// plus leap drift, so a once-a-year push never trips it). last_delivered > 0
	// spares freshly-registered subscriptions.
	stale, _ := db.rows("select id from accounts where type='unifiedpush' and last_delivered > 0 and last_delivered < ?", time.Now().Unix()-366*86400)
	for _, row := range stale {
		db.exec("delete from accounts where id=?", row["id"])
		account_removed(user, row_string(row, "id"))
	}

	// Get verified accounts with notify capability (optionally filtered by account ID)
	var rows []map[string]any
	var err error
	// enabled is the account's "Notify by default" switch, and the settings app
	// also holds it off while it wires a new account into the categories.
	if account != "" {
		rows, err = db.rows("select id, type, identifier, data, login from accounts where verified>0 and enabled>0 and id=?", account)
	} else {
		rows, err = db.rows("select id, type, identifier, data, login from accounts where verified>0 and enabled>0")
	}
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	sent := 0
	failed := 0
	queued := 0
	chosen := account != ""

	for _, row := range rows {
		account, _ := row["id"].(string)
		ptype, _ := row["type"].(string)

		// The account must notify: a linked account on a network does, its
		// hosted one does not, and neither is told without being named, since
		// its "enabled" means it is switched on, not that it notifies.
		if !slices.Contains(account_capabilities(row), "notify") || (!chosen && provider_network(ptype)) {
			continue
		}

		// Deliver based on type
		identifier, _ := row["identifier"].(string)
		raw, _ := row["data"].(string)
		var data map[string]any
		if raw != "" {
			json.Unmarshal([]byte(raw), &data)
		}

		p := &Push{
			User: user, Account: account, Type: ptype, Identifier: identifier, Data: data,
			App: app, Category: category, Object: object,
			Title: title, Body: body, Link: link, Event: id, Login: row_string(row, "login"),
		}
		p.bound()

		// Queued, the caller goes on at once: the push is a row, sent from
		// here by another goroutine, and retried like any other.
		if queue {
			if push_deliverers[ptype] == nil || !push_configured(ptype) {
				continue
			}
			push_dispatch(p)
			queued++
			continue
		}

		success, retire, handled := account_deliver(p)
		if !handled {
			continue
		}
		if success {
			sent++
		} else {
			failed++
		}
		// The same outcome rules as a queued push: a delivery updates
		// last_delivered for the TTL sweep; a destination that is permanently
		// dead (FCM's UNREGISTERED or INVALID_ARGUMENT, a push service's
		// answer that the subscription is gone) is deleted, so the phone's
		// next registration creates a fresh row rather than the upsert
		// resurrecting the dead one; any other failure is queued as
		// transient, the attempt cap and expiry bounding the cost of a guess.
		push_settle("", 0, p, success, retire, handled)
	}

	if queue {
		return sl_encode(map[string]any{"queued": queued}), nil
	}
	return sl_encode(map[string]any{
		"sent":   sent,
		"failed": failed,
	}), nil
}

// account_deliver_browser sends a push notification to a browser. path is the
// path the sending app is served at, from which the service worker takes the
// notification's icons; "" for none.
func account_deliver_browser(data map[string]any, title, body, link, tag, path string) (success, retire, refused bool) {
	fields := map[string]string{
		"title": title,
		"body":  body,
		"link":  link,
		"tag":   tag,
	}
	if path != "" {
		fields["path"] = path
	}
	return webpush_deliver(data, fields)
}

// webpush_deliver sends fields as JSON to a Web Push subscription held in an
// account's data, a browser's or a UnifiedPush distributor's, in delivery's
// terms (webpush_outcome). A subscription stored without what a push needs, or
// with keys no push can be encrypted to, can never deliver.
func webpush_deliver(data map[string]any, fields map[string]string) (success, retire, refused bool) {
	webpush_ensure()
	if webpush_public == "" || webpush_private == "" {
		return false, false, false
	}
	endpoint, _ := data["endpoint"].(string)
	auth, _ := data["auth"].(string)
	p256dh, _ := data["p256dh"].(string)
	if endpoint == "" || auth == "" || p256dh == "" || !webpush_keys_usable(auth, p256dh) {
		return false, true, false
	}
	payload, _ := json.Marshal(fields)
	host, _ := data["host"].(string)
	return webpush_outcome(webpush_send(endpoint, auth, p256dh, host, payload, 86400))
}

// webpush_keys_usable reports whether a subscription's keys decode as a push
// is encrypted to them: auth as base64, padded or not, standard or URL, and
// p256dh as an uncompressed point on P-256.
func webpush_keys_usable(auth, p256dh string) bool {
	if _, ok := webpush_key(auth); !ok {
		return false
	}
	point, ok := webpush_key(p256dh)
	if !ok {
		return false
	}
	_, err := ecdh.P256().NewPublicKey(point)
	return err == nil
}

// webpush_key decodes a subscription key as the Web Push library does.
func webpush_key(key string) ([]byte, bool) {
	if rest := len(key) % 4; rest != 0 {
		key += strings.Repeat("=", 4-rest)
	}
	if decoded, err := base64.StdEncoding.DecodeString(key); err == nil {
		return decoded, true
	}
	decoded, err := base64.URLEncoding.DecodeString(key)
	return decoded, err == nil
}

// webpush_gone reports whether a push service's answer means the subscription
// no longer exists (RFC 8030: 404 for an expired one, 410 for one removed), so
// it will never deliver again and its account is retired rather than retried.
func webpush_gone(status int) bool {
	return status == http.StatusNotFound || status == http.StatusGone
}

// account_deliver_unifiedpush sends to the distributor the user picked. A
// path-only endpoint is our own: forward the cleartext payload over the user's
// WebSocket. An absolute URL is a third-party distributor: RFC 8030 Web Push.
func account_deliver_unifiedpush(user *User, account string, data map[string]any, title, body, link, tag, app, id string) (success, retire, refused bool) {
	return unifiedpush_send(user, account, data, map[string]string{
		"title": title,
		"body":  body,
		"link":  link,
		"tag":   tag,
		"app":   app,
		"id":    id,
	})
}

// unifiedpush_send delivers one payload, a notification's fields or a sync
// signal, to a UnifiedPush account. A third-party distributor is reached by
// Web Push, in its terms (webpush_deliver).
func unifiedpush_send(user *User, account string, data map[string]any, fields map[string]string) (success, retire, refused bool) {
	endpoint, _ := data["endpoint"].(string)
	if endpoint == "" {
		return false, false, false
	}

	payload, _ := json.Marshal(fields)

	// Local fast-path. The envelope carries `account` so the on-device distributor
	// can ack the matching push_pending row; without it rows stick until the TTL
	// sweep. It goes only to the connections the notifications app's token opened,
	// as the Android client opens its push channel: any app's page can open a
	// socket on the key, and the frames carry every app's notification text. With
	// no such connection open, the notifications app's queue keeps the push for
	// the client's next drain. The app is the one the notifications service
	// names, as /_/token resolves a token asked for by service: by name, so a
	// domain whose route covers /notifications, which mints a token for the
	// route's app when one is asked for by path, does not separate the two.
	if strings.HasPrefix(endpoint, "/") {
		sub_id := endpoint
		if i := strings.LastIndex(endpoint, "/"); i >= 0 {
			sub_id = endpoint[i+1:]
		}
		if a := app_for_service(user, "notifications"); a != nil {
			websockets_send(user, a.id, "unifiedpush", map[string]any{
				"sub_id":  sub_id,
				"payload": string(payload),
				"account": account,
			})
		}
		return true, false, false
	}

	return webpush_deliver(data, fields)
}

// account_deliver_email sends a notification via email
func account_deliver_email(address, title, body, link string) bool {
	text := title + "\n\n" + body
	escaped_title := html.EscapeString(title)
	escaped_body := html.EscapeString(body)
	markup := `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin: 0; padding: 0; background-color: #f4f4f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
    <tr>
      <td align="center" style="padding: 20px;">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width: 440px; background-color: #ffffff; border-radius: 12px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);">
          <tr>
            <td style="padding: 32px 40px;">
              <h1 style="margin: 0 0 16px 0; font-size: 18px; font-weight: 600; color: #18181b;">` + escaped_title + `</h1>
              <p style="margin: 0; font-size: 15px; color: #3f3f46; line-height: 1.5;">` + escaped_body + `</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`
	email_send_multipart(address, title, text, markup)
	return true
}

// account_deliver_pushbullet sends a notification via Pushbullet
func account_deliver_pushbullet(token, title, body, link string) bool {
	if token == "" {
		return false
	}

	payload, _ := json.Marshal(map[string]string{
		"type":  "note",
		"title": title,
		"body":  body,
	})

	req, _ := http.NewRequest("POST", "https://api.pushbullet.com/v2/pushes", bytes.NewReader(payload))
	req.Header.Set("Access-Token", token)
	req.Header.Set("Content-Type", "application/json")

	client := vendor_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode == 200
}

// account_deliver_ntfy sends a notification via ntfy, with its link made
// absolute for ntfy to open on a click (notices_click), and none where it
// cannot be. retire is an address that cannot even make a request, which no
// retry changes.
func account_deliver_ntfy(user *User, server, topic, token, title, body, link string) (success, retire bool) {
	if topic == "" {
		return false, false
	}
	if server == "" {
		server = "https://ntfy.sh"
	}

	url := server + "/" + topic
	if url_is_cloud_metadata(url) {
		return false, false
	}
	req, err := http.NewRequest("POST", url, bytes.NewReader([]byte(body)))
	if err != nil {
		return false, true
	}
	req.Header.Set("Title", title)
	if click := notices_click(user, link); click != "" {
		req.Header.Set("Click", click)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	client := account_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()

	return resp.StatusCode == 200, false
}

// account_deliver_url sends a notification to an external URL, its link made
// absolute (notices_click), as it was given where it cannot be. retire is an
// address that cannot even make a request, which no retry changes.
func account_deliver_url(user *User, url, secret, app, category, object, title, body, link string) (success, retire bool) {
	if url == "" || url_is_cloud_metadata(url) {
		return false, false
	}

	if click := notices_click(user, link); click != "" {
		link = click
	}
	payload, _ := json.Marshal(map[string]any{
		"app":      app,
		"category": category,
		"object":   object,
		"title":    title,
		"body":     body,
		"link":     link,
		"created":  time.Now().Unix(),
	})

	req, err := http.NewRequest("POST", url, bytes.NewReader(payload))
	if err != nil {
		return false, true
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Mochi-Event", "notification")

	if secret != "" {
		timestamp := time.Now().Unix()
		signature := account_url_signature(timestamp, payload, secret)
		req.Header.Set("X-Mochi-Timestamp", itoa(int(timestamp)))
		req.Header.Set("X-Mochi-Signature", signature)
	}

	client := account_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()

	return resp.StatusCode >= 200 && resp.StatusCode < 300, false
}

// account_address_valid reports whether an address a user typed for a
// destination can make a request: http or https, the shape valid(..., "url")
// admits, and one http.NewRequest parses (a stray "%" passes the shape and
// fails the parse). Refused when the account is added, so a sender never
// holds an address no request can be made from.
func account_address_valid(address string) bool {
	if (!strings.HasPrefix(address, "https://") && !strings.HasPrefix(address, "http://")) || !valid(address, "url") {
		return false
	}
	_, err := http.NewRequest("POST", address, nil)
	return err == nil
}

// account_url_signature generates HMAC-SHA256 signature for external URL requests
func account_url_signature(timestamp int64, payload []byte, secret string) string {
	message := itoa(int(timestamp)) + "." + string(payload)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(message))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
