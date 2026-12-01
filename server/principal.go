// Mochi server: who a Starlark call is for. Four separate questions, one
// accessor each:
//
//   - CALLER  - who made this request. nil is a valid answer (anonymous).
// Authorize against this.
//   - STORAGE - whose databases, files and cache this call operates on.
//   - OWNER   - who owns the entity the request addressed.
//   - APP     - which app the call runs as; half of every permission grant.
//
// Conflating caller and storage is the ambient-ownership bug class: "anonymous"
// must not be expressed as "the caller is the owner". Read through these
// accessors rather than the locals, or the decisions drift.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"

	sl "go.starlark.net/starlark"
)

// storage_absent is the storage principal's answer to a call with no account
// to operate on: an anonymous request that addressed no entity and arrived by
// no domain route naming an owner. It is a refusal of the caller, not a fault
// of the server, so web_action_error answers it with 401 rather than 500 and
// does not warn. The text is internal and never reaches the client.
var storage_absent = errors.New("no storage account for an anonymous request")

// principal_caller returns the authenticated requester, or nil when nobody
// authenticated. Callers that treat nil as a refusal should say so explicitly;
// callers that legitimately answer an anonymous request should not be reading
// the caller at all, they should be reading the storage account.
func principal_caller(t *sl.Thread) *User {
	user, _ := t.Local("user").(*User)
	return user
}

// principal_interactive returns the caller when the call serves a request the
// caller made: an action a signed-in user called, which the action runner
// binds with its caller, or a service call made from one, which carries the
// answer ("interactive") since the nested thread has no action of its own.
// nil for an anonymous request, and for an event handler, a schedule and every
// other call the server makes for a user: a handler runs as its recipient on
// what a sender chose, and a schedule on what was stored, often from remote
// input. nil too for an action that serves bytes a page embeds
// (AppAction.Asset): the browser makes that request for what the page shows,
// a stranger's avatar beside a comment, and not at the caller's asking. Work
// charged to a user's own share is done for this caller alone, so no stranger
// can spend the share.
func principal_interactive(t *sl.Thread) *User {
	user := principal_caller(t)
	if user == nil {
		return nil
	}
	if interactive, _ := t.Local("interactive").(bool); interactive {
		return user
	}
	if action, _ := t.Local("action").(*Action); action != nil && (action.definition == nil || !action.definition.Asset) {
		return user
	}
	return nil
}

// principal_owner returns the owner of the addressed entity, or nil where the
// request addressed no entity.
func principal_owner(t *sl.Thread) *User {
	owner, _ := t.Local("owner").(*User)
	return owner
}

// principal_app returns the app the call runs as, or nil when the thread has
// none. Use it rather than a bare t.Local("app").(*App): an unset local is a
// nil interface and does not assert to a concrete type, so that form panics -
// and the locals are unset for the whole of module load.
func principal_app(t *sl.Thread) *App {
	app, _ := t.Local("app").(*App)
	return app
}

// principal_storage returns the account whose data this call operates on. A
// dispatcher that knows the answer sets the storage local (OpenGraph does,
// since it renders one account's entity for any viewer); otherwise the fallback
// below decides.
//
// A signed-in caller keeps their own storage on every route, a hosted domain's
// included, unless the action declares "site": true and the route carries a
// context. A site action publishes the owner's website, so it reads the
// owner's storage whoever asks. Any other action writes the caller's own state
// (a subscription, a vote, a sort order), and on the owner's storage it would
// land in the owner's rows.
func principal_storage(t *sl.Thread) (*User, error) {
	if storage, ok := t.Local("storage").(*User); ok && storage != nil {
		return storage, nil
	}

	owner, _ := t.Local("owner").(*User)
	user, _ := t.Local("user").(*User)

	var site bool
	if action, ok := t.Local("action").(*Action); ok && action != nil && action.definition != nil && action.definition.Site && action.domain != nil && action.domain.route != nil {
		site = action.domain.route.context != ""
	}

	if user == nil {
		if owner == nil {
			return nil, storage_absent
		}
		return owner, nil
	}
	if site {
		if owner == nil {
			return nil, fmt.Errorf("no owner context for domain routing")
		}
		return owner, nil
	}
	return user, nil
}
