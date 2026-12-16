// Mochi server: Claims held for a Starlark call
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// A claim holds a name for the Starlark call that took it, and core releases
// it when that call ends, however it ends: returned, raised, out of steps, or
// timed out and then finished. An app marks work under way with one, such as
// a create under an id its client chose, and a call that dies frees the name
// at once, where a marker it wrote itself would stay until a clock ran out.
//
// Claims are scoped as mochi.cache entries are, by app and storage account
// (cache_holder), and live in memory: a restart ends every call, so it ends
// every claim too.

package main

import (
	"fmt"
	"sync"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// lock_name_maximum bounds a claim's name, in bytes.
const lock_name_maximum = 255

// lock_claims_maximum bounds how many names one call may hold, so a loop
// cannot grow the table without end for as long as the call runs.
const lock_claims_maximum = 1000

var api_lock = sls.FromStringDict(sl.String("mochi.lock"), sl.StringDict{
	"claim": sl.NewBuiltin("mochi.lock.claim", api_lock_claim),
	"held":  sl.NewBuiltin("mochi.lock.held", api_lock_held),
})

// claimed maps each claimed key (lock_key) to the thread of the call holding
// it. Each call's thread lists the keys it holds as its "claims" local.
var claimed = struct {
	sync.Mutex
	held map[string]*sl.Thread
}{held: map[string]*sl.Thread{}}

// lock_key resolves a claim's name to its key: the storage account, the app
// and the name, so two apps, or two users of one app, never meet.
func lock_key(t *sl.Thread, value sl.Value) (string, error) {
	name, ok := sl.AsString(value)
	if !ok || name == "" || len(name) > lock_name_maximum {
		return "", fmt.Errorf("invalid name")
	}
	holder, app, err := cache_holder(t)
	if err != nil {
		return "", err
	}
	return holder + "\x00" + app.id + "\x00" + name, nil
}

// mochi.lock.claim(name) -> bool: Hold a name for the rest of this call
// True when this call now holds the name, or already did; False when another
// call holds it. It never waits. Core releases the claim when the call that
// took it ends, however it ends.
func api_lock_claim(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: <name: string>")
	}
	key, err := lock_key(t, args[0])
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	claimed.Lock()
	defer claimed.Unlock()
	if holder, held := claimed.held[key]; held {
		return sl.Bool(holder == t), nil
	}
	claims, _ := t.Local("claims").([]string)
	if len(claims) >= lock_claims_maximum {
		return sl_error(fn, "a call may hold at most %d names", lock_claims_maximum)
	}
	claimed.held[key] = t
	t.SetLocal("claims", append(claims, key))
	return sl.True, nil
}

// mochi.lock.held(name) -> bool: Whether a running call, this one included, holds a name
func api_lock_held(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: <name: string>")
	}
	key, err := lock_key(t, args[0])
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	claimed.Lock()
	defer claimed.Unlock()
	_, held := claimed.held[key]
	return sl.Bool(held), nil
}

// lock_release ends every claim the call on thread t holds. Starlark.call runs
// it as the call's goroutine ends, beside the call's other clean-up, so a
// claim outlives its call in no way it can end.
func lock_release(t *sl.Thread) {
	claims, _ := t.Local("claims").([]string)
	if len(claims) == 0 {
		return
	}
	claimed.Lock()
	for _, key := range claims {
		if claimed.held[key] == t {
			delete(claimed.held, key)
		}
	}
	claimed.Unlock()
	t.SetLocal("claims", nil)
}
