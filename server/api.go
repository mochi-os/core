// Mochi server: Starlark API
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	gotime "time"

	cbor "github.com/fxamacker/cbor/v2"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	sl "go.starlark.net/starlark"
	"go.starlark.net/starlarkjson"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/net/html"
)

const url_response_size_maximum = 100 * 1024 * 1024 // 100 MB

// api_globals is the Starlark global table every app script is evaluated
// against. It MUST stay a plain variable with no initializer, and starlark()
// must read it rather than call a builder: any form that calls api_table from
// starlark() puts the table in the package initialization graph, which has a
// cycle (api_app -> ... -> starlark -> api_table -> api_app) and will not
// compile.
var api_globals sl.StringDict

// api_init builds the Starlark global API table. Called once from main_serve
// before anything can evaluate an app script, and from TestMain so the test
// binary has the same surface without depending on init() ordering.
func api_init() {
	api_globals = api_table()
}

// api_table constructs the Starlark global API table.
func api_table() sl.StringDict {
	return sl.StringDict{
		"json": starlarkjson.Module,
		"mochi": sls.FromStringDict(sl.String("mochi"), sl.StringDict{
			"access":    api_access,
			"account":   api_account,
			"ai":        api_ai,
			"app":       api_app,
			"bridge":    api_bridge,
			"broadcast": api_broadcast,
			"archive":   api_archive,
			"cache":     api_cache,
			"device":    api_device,
			"presence":  api_presence,
			"handle":    api_handle,
			"crypto": sls.FromStringDict(sl.String("mochi.crypto"), sl.StringDict{
				"equal": sl.NewBuiltin("mochi.crypto.equal", api_crypto_equal),
				"hash": sls.FromStringDict(sl.String("mochi.crypto.hash"), sl.StringDict{
					"sha256": sl.NewBuiltin("mochi.crypto.hash.sha256", api_crypto_hash_sha256),
				}),
				"hmac": sls.FromStringDict(sl.String("mochi.crypto.hmac"), sl.StringDict{
					"sha256": sl.NewBuiltin("mochi.crypto.hmac.sha256", api_crypto_hmac_sha256),
				}),
			}),
			"db":         api_db,
			"decode":     api_decode,
			"directory":  api_directory,
			"world":      api_world,
			"image":      api_image,
			"document":   api_document,
			"domain":     api_domain,
			"encode":     api_encode,
			"entity":     api_entity,
			"file":       api_file,
			"git":        api_git,
			"group":      api_group,
			"interests":  api_interests,
			"log":        api_log,
			"message":    api_message,
			"permission": api_permission,
			"qid":        api_qid,
			"remote":     api_remote,
			"rss": sls.FromStringDict(sl.String("mochi.rss"), sl.StringDict{
				"fetch": sl.NewBuiltin("mochi.rss.fetch", api_rss_fetch),
			}),
			"schedule":   api_schedule,
			"webmention": api_webmention,
			"websub":     api_websub,
			"random": sls.FromStringDict(sl.String("mochi.random"), sl.StringDict{
				"alphanumeric": sl.NewBuiltin("mochi.random.alphanumeric", api_random_alphanumeric),
				"bytes":        sl.NewBuiltin("mochi.random.bytes", api_random_bytes),
				"choice":       sl.NewBuiltin("mochi.random.choice", api_random_choice),
				"integer":      sl.NewBuiltin("mochi.random.integer", api_random_integer),
				"unambiguous":  sl.NewBuiltin("mochi.random.unambiguous", api_random_unambiguous),
			}),
			"development": api_development,
			"server": sls.FromStringDict(sl.String("mochi.server"), sl.StringDict{
				"id":          sl.NewBuiltin("mochi.server.id", api_server_id),
				"fingerprint": sl.NewBuiltin("mochi.server.fingerprint", api_server_fingerprint),
				"counts":      sl.NewBuiltin("mochi.server.counts", api_server_counts),
				"network":     sl.NewBuiltin("mochi.server.network", api_server_network),
				"account":     api_server_account,
				"block":       api_server_block,
				"hosts":       sl.NewBuiltin("mochi.server.hosts", api_server_hosts),
				"report":      api_server_report,
				"key": sls.FromStringDict(sl.String("mochi.server.key"), sl.StringDict{
					"replace": sl.NewBuiltin("mochi.server.key.replace", api_server_key_replace),
				}),
				"networks": sl.NewBuiltin("mochi.server.networks", api_server_networks),
				"peers":    sl.NewBuiltin("mochi.server.peers", api_server_peers),
				"started":  sl.NewBuiltin("mochi.server.started", api_server_started),
				"uptime":   sl.NewBuiltin("mochi.server.uptime", api_server_uptime),
				"url":      sl.NewBuiltin("mochi.server.url", api_server_url),
				"version":  sl.NewBuiltin("mochi.server.version", api_server_version),
				"update": sls.FromStringDict(sl.String("mochi.server.update"), sl.StringDict{
					"info":    sl.NewBuiltin("mochi.server.update.info", api_server_update_info),
					"install": sl.NewBuiltin("mochi.server.update.install", api_server_update_install),
				}),
			}),
			"service": sls.FromStringDict(sl.String("mochi.service"), sl.StringDict{
				"call":   sl.NewBuiltin("mochi.service.call", api_service_call),
				"exists": sl.NewBuiltin("mochi.service.exists", api_service_exists),
			}),
			"setting": api_setting,
			"stream":  &stream_module{},
			"text":    api_text,
			"token":   api_token,
			"oauth":   api_oauth,
			"user":    api_user,
			"time": sls.FromStringDict(sl.String("mochi.time"), sl.StringDict{
				"local": sl.NewBuiltin("mochi.time.local", api_time_local),
				"now":   sl.NewBuiltin("mochi.time.now", api_time_now),
				"parse": sl.NewBuiltin("mochi.time.parse", api_time_parse),
			}),
			"caldav": api_caldav,
			"ical":   api_ical,
			"vcard":  api_vcard,
			"uid":    sl.NewBuiltin("mochi.uid", api_uid),
			"url": sls.FromStringDict(sl.String("mochi.url"), sl.StringDict{
				"delete":  sl.NewBuiltin("mochi.url.delete", api_url_request),
				"get":     sl.NewBuiltin("mochi.url.get", api_url_request),
				"patch":   sl.NewBuiltin("mochi.url.patch", api_url_request),
				"post":    sl.NewBuiltin("mochi.url.post", api_url_request),
				"card":    sl.NewBuiltin("mochi.url.card", api_url_card),
				"picture": sl.NewBuiltin("mochi.url.picture", api_url_picture),
				"preview": sl.NewBuiltin("mochi.url.preview", api_url_preview),
				"quote":   sl.NewBuiltin("mochi.url.quote", api_url_quote),
				"put":     sl.NewBuiltin("mochi.url.put", api_url_request),
			}),
			"webpush":   api_webpush,
			"websocket": api_websocket,
		}),
	}
}

// mochi.crypto.hash.sha256(data) -> string: Hex-encoded SHA-256 digest of data.
// Accepts either a string or bytes — useful for hashing both text content
// (JSON, headers, ETag inputs) and binary data (file contents, random bytes
// from mochi.random.bytes).
func api_crypto_hash_sha256(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <data: string|bytes>")
	}
	var data []byte
	switch v := args[0].(type) {
	case sl.String:
		data = []byte(string(v))
	case sl.Bytes:
		data = []byte(v)
	default:
		return sl_error(fn, "data must be a string or bytes")
	}
	sum := sha256.Sum256(data)
	return sl.String(hex.EncodeToString(sum[:])), nil
}

// mochi.crypto.hmac.sha256(key, message) -> string: Hex-encoded HMAC-SHA256 digest
func api_crypto_hmac_sha256(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <key: string>, <message: string>")
	}
	key, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "key must be a string")
	}
	message, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "message must be a string")
	}
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(message))
	return sl.String(hex.EncodeToString(mac.Sum(nil))), nil
}

// mochi.crypto.equal(a, b) -> bool: Constant-time string equality, suitable for
// comparing HMAC digests, tokens, and other secret-derived values without leaking
// timing information byte by byte.
func api_crypto_equal(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <a: string>, <b: string>")
	}
	a, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "a must be a string")
	}
	b, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "b must be a string")
	}
	if subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 {
		return sl.True, nil
	}
	return sl.False, nil
}

// mochi.random.alphanumeric(length) -> string: Generate a cryptographically
// random string of `length` characters drawn from [0-9A-Za-z]. Length must be
// in 1..1000.
func api_random_alphanumeric(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <length: integer>")
	}

	length, err := sl.AsInt32(args[0])
	if err != nil || length < 1 || length > 1000 {
		return sl_error(fn, "invalid length")
	}

	return sl_encode(random_alphanumeric(length)), nil
}

// mochi.random.bytes(length) -> bytes: Generate `length` cryptographically
// random bytes. Suitable for nonces, signing keys, salts. Length must be in
// 1..1024.
func api_random_bytes(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <length: integer>")
	}

	length, err := sl.AsInt32(args[0])
	if err != nil || length < 1 || length > 1024 {
		return sl_error(fn, "invalid length")
	}

	out := make([]byte, length)
	if _, err := rand.Read(out); err != nil {
		return sl_error(fn, "random read failed: %v", err)
	}
	return sl.Bytes(out), nil
}

// mochi.random.choice(list) -> any: Pick a uniformly random element from a
// non-empty list or tuple.
func api_random_choice(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <list: list|tuple>")
	}

	indexable, ok := args[0].(sl.Indexable)
	if !ok {
		return sl_error(fn, "argument must be a list or tuple")
	}
	n := indexable.Len()
	if n < 1 {
		return sl_error(fn, "list is empty")
	}

	idx, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		return sl_error(fn, "random read failed: %v", err)
	}
	return indexable.Index(int(idx.Int64())), nil
}

// mochi.random.integer(minimum, maximum) -> integer: Random integer in [minimum, maximum]
// inclusive. Errors if minimum > maximum.
func api_random_integer(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <min: integer>, <max: integer>")
	}

	mn, err := sl.AsInt32(args[0])
	if err != nil {
		return sl_error(fn, "invalid min")
	}
	mx, err := sl.AsInt32(args[1])
	if err != nil {
		return sl_error(fn, "invalid max")
	}
	if mn > mx {
		return sl_error(fn, "min (%d) must be <= max (%d)", mn, mx)
	}
	if mn == mx {
		return sl.MakeInt(mn), nil
	}

	span := big.NewInt(int64(mx - mn + 1))
	offset, err := rand.Int(rand.Reader, span)
	if err != nil {
		return sl_error(fn, "random read failed: %v", err)
	}
	return sl.MakeInt64(int64(mn) + offset.Int64()), nil
}

// mochi.random.unambiguous(length) -> string: Generate a cryptographically random
// string of `length` characters from a 54-character alphabet excluding
// confusable characters (0/1/O/I/l/i), for codes humans transcribe. Length must
// be 1..1000.
func api_random_unambiguous(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <length: integer>")
	}

	length, err := sl.AsInt32(args[0])
	if err != nil || length < 1 || length > 1000 {
		return sl_error(fn, "invalid length")
	}

	return sl_encode(random_unambiguous(length)), nil
}

// mochi.service.exists(service) -> bool: Report whether any installed app handles the named service for the current user
func api_service_exists(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <service: string>")
	}
	service, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid service")
	}
	user := principal_caller(t)
	return sl.Bool(app_for_service(user, service) != nil), nil
}

// service_contract names one function of a service.
type service_contract struct {
	service  string
	function string
}

// service_released holds the functions the last released providers
// (notifications 3.94, chat 3.1, forums 9.2) offered other apps while
// declaring neither permission nor open, from before a call needed one. They
// stay callable by other apps for one release, so a server still running
// those versions keeps working. Remove the list in the release after
// notifications, chat and forums ship their explicit marks.
var service_released = map[service_contract]bool{
	{"notifications", "send"}:          true,
	{"notifications", "clear/app"}:     true,
	{"notifications", "clear/object"}:  true,
	{"notifications", "delete/object"}: true,
	{"notifications", "topics"}:        true,
	{"notifications", "topic/remove"}:  true,
	{"chat", "directory"}:              true,
	{"chat", "reachable"}:              true,
	{"forums", "history"}:              true,
}

// service_released_logged records each calling app, service and function
// already logged as relying on service_released.
var service_released_logged sync.Map

// service_released_allow reports whether an undeclared function is one of the
// released contracts, logging the first call from each app to each, so the
// operator sees which apps still rely on the allowance. It writes the line
// directly: the throttle info() keys on its format would hide some of them.
func service_released_allow(caller string, service string, function string) bool {
	if !service_released[service_contract{service, function}] {
		return false
	}
	if _, logged := service_released_logged.LoadOrStore(caller+"\n"+service+"\n"+function, true); !logged {
		log.Printf("Service %s/%s declares neither permission nor open; app %q calls it under the one-release allowance\n", service, function, caller)
	}
	return true
}

// mochi.service.call(service, function, params...) -> any: Call a function in
// another app, which must declare a permission the calling app holds or be open
func api_service_call(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 2 {
		return sl_error(fn, "syntax: <service: string>, <function: string>, [parameters: variadic any]")
	}

	service, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid service")
	}

	function, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid function")
	}

	// Check for deep recursion, on the counter commit hooks share.
	depth := 1
	if v, ok := t.Local("depth").(int); ok && v > 0 {
		depth = v
	}
	if depth > starlark_depth_maximum {
		return sl_error(fn, "reached maximum service recursion depth")
	}

	// The calling app, captured before switching context. Only an app's own
	// module-level code runs with none, while its files load, and that is no
	// app the call could be attributed to.
	caller := principal_app(t)
	if caller == nil {
		return sl_error(fn, "no calling app")
	}
	caller_id := caller.id

	// Look for matching app function, using user preferences
	user := principal_caller(t)
	a := app_for_service(user, service)
	if a == nil {
		// Return None for missing service (allows graceful degradation during bootstrap)
		return sl.None, nil
	}
	// A development provider's code is read from disk on every call, so its
	// manifest is read again here too, as a request, an event or a scheduled
	// run reads it: otherwise new code reached only through service calls
	// meets the schema its old manifest named.
	if dev_reload && a.latest != nil {
		a.latest.reload()
	}
	av := a.active(user)
	if av == nil {
		return sl.None, nil
	}
	f, found := av.Functions[function]
	if !found {
		f, found = av.Functions[""]
	}
	if !found {
		return sl_error(fn, "unknown function %q for service %q", function, service)
	}

	// The function works on the account its caller works on: the caller's
	// storage local where a dispatcher set one, else what principal_storage
	// decides from the caller's action, which the nested thread does not have.
	storage, err := principal_storage(t)
	if err != nil && !errors.Is(err, storage_absent) {
		return sl_error(fn, "%v", err)
	}

	// Another app calls a function only as the manifest allows: holding the
	// permission the function declares, or any app where it is open. One that
	// declares neither answers its own app and core's engines
	// (app_call_as_server) alone, so a function left undeclared fails closed,
	// bar the released contracts in service_released.
	if caller_id != a.id {
		if f.Permission != "" {
			if !permission_granted(user, caller_id, f.Permission) {
				return sl_error(fn, "permission %q required to call %s/%s", f.Permission, service, function)
			}
			// A site action or an OpenGraph render works on the owner's
			// storage, so the function reads the owner's data: the grant that
			// stands for consent to that is the owner's.
			if storage != nil && user != nil && storage.UID != user.UID && !permission_granted(storage, caller_id, f.Permission) {
				return sl_error(fn, "permission %q required to call %s/%s, and the account the call works on has not granted it", f.Permission, service, function)
			}
		} else if !f.Open && !service_released_allow(caller_id, service, function) {
			return sl_error(fn, "%s/%s is not open to other apps", service, function)
		}
	}

	// Refuse service calls into an account whose per-user replication
	// backfill hasn't finished — its DBs are mid-transfer. Parallels
	// the web_action gate; honours "don't let users use Mochi apps
	// until replication is up to date".
	if user_pending(user) {
		return sl_error(fn, "account %q is still being set up", user.UID)
	}

	// Run first-time setup for target service app (grants default permissions)
	app_user_setup(user, a.id)

	// Call function
	s := av.starlark()
	s.set("app", a)
	s.set("user", principal_caller(t))
	s.set("owner", principal_owner(t))
	if storage != nil {
		s.set("storage", storage)
	}
	// Who the function's remote calls are charged to: the nested thread has no
	// action to find an anonymous visitor's address in, nor the event whose
	// sender provoked the call.
	s.set("payer", remote_caller(t))
	// Made for a web request as its caller was, so an anonymous visitor's call
	// keeps the app's anonymous cache folder (cache_request).
	if cache_request(t) {
		s.set("request", true)
	}
	// The request's language, which a label resolves in for an anonymous caller.
	if language, ok := t.Local("language").(string); ok && language != "" {
		s.set("language", language)
	}
	s.set("depth", depth+1)
	// A credential that travelled in a URL may not mint or revoke tokens
	// (token_carried), and a service call must not shed that limit.
	if token_carried(t) {
		s.set("carried", true)
	}
	// Carried across the call so an app reached from inside a require.function
	// still knows it is in one, and the app listings refuse rather than recurse.
	if visibility_checking(t) {
		s.set("visibility", true)
	}
	// Carried so a function a signed-in user's own action reaches still works
	// for them as the action would (principal_interactive), and binds a
	// browser push account it adds to the user's sign-in (login).
	if principal_interactive(t) != nil {
		s.set("interactive", true)
		if login, ok := t.Local("login").(string); ok && login != "" {
			s.set("login", login)
		}
	}

	// Build call args based on target app's architecture version
	var call_args sl.Tuple
	if av.Architecture.Version >= 3 {
		// v3+: prepend context dict with caller app ID
		context := sl.NewDict(1)
		context.SetKey(sl.String("app"), sl.String(caller_id))
		if len(args) > 2 {
			call_args = make(sl.Tuple, 0, len(args)-1)
			call_args = append(call_args, context)
			call_args = append(call_args, args[2:]...)
		} else {
			call_args = sl.Tuple{context}
		}
	} else {
		// v2: original behavior
		if len(args) > 2 {
			call_args = args[2:]
		}
	}

	result, err := s.call(f.Function, call_args, kwargs)
	if err != nil {
		info("mochi.service.call() error: %v", err)
		// The service's call was abandoned, not the caller's: the nested
		// thread holds no request, so the caller fails as for any other
		// error rather than having its own response aborted.
		if errors.Is(err, starlark_abandoned) {
			err = fmt.Errorf("mochi.service.call: %s: %v", f.Function, err)
		}
	}

	return result, err
}

// service_call_as_server invokes a service function as the server rather than
// an app: the handler sees app="" in its context dict. target_user is the user
// whose app context it runs in; suspended users and users without an identity
// are skipped silently. args is passed as kwargs.
func service_call_as_server(target_user_uid string, service string, function string, args Map) error {
	user := user_by_uid(target_user_uid)
	if user == nil {
		return nil
	}
	// Skip silently while the target's per-user replication backfill is
	// in progress — same treatment as suspended users. A server-side
	// call (e.g. a notification row) would open a DB that's mid-swap.
	if user_pending(user) {
		return nil
	}
	a := app_for_service(user, service)
	if a == nil {
		return fmt.Errorf("no app for service %q", service)
	}
	_, err := app_call_as_server(user, a, function, args)
	return err
}

// app_call_as_server invokes one of an app's functions as the server, in the
// user's own app context, and returns the decoded result. No permission is
// checked: the server is not an app asking for the user's data, it is the
// user's own request arriving by another protocol, as the DAV routes are.
func app_call_as_server(user *User, a *App, function string, args Map) (any, error) {
	av := a.active(user)
	if av == nil {
		return nil, fmt.Errorf("app %q has no active version", a.id)
	}
	f, found := av.Functions[function]
	if !found {
		f, found = av.Functions[""]
	}
	if !found {
		return nil, fmt.Errorf("unknown function %q for app %q", function, a.id)
	}

	app_user_setup(user, a.id)

	s := av.starlark()
	s.set("app", a)
	s.set("user", user)
	s.set("owner", user)
	s.set("depth", 1)

	var call_args sl.Tuple
	if av.Architecture.Version >= 3 {
		ctx := sl.NewDict(2)
		ctx.SetKey(sl.String("app"), sl.String(""))
		ctx.SetKey(sl.String("_server"), sl.Bool(true))
		call_args = sl.Tuple{ctx}
	}

	kwargs := make([]sl.Tuple, 0, len(args))
	for k, v := range args {
		kwargs = append(kwargs, sl.Tuple{sl.String(k), sl_encode(v)})
	}

	result, err := s.call(f.Function, call_args, kwargs)
	if err != nil {
		return nil, err
	}
	return sl_decode(result), nil
}

// mochi.server.id() -> string: Get the local libp2p peer ID for this server
func api_server_id(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.String(net_id), nil
}

// mochi.server.fingerprint() -> string: Get the 9-character fingerprint
// of this server's libp2p peer ID
func api_server_fingerprint(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.String(fingerprint(net_id)), nil
}

// mochi.server.peers() -> list: Known peers with connection and outbound-queue state.
// One entry per peer in the registry or with queued messages:
//
//	peer         string — libp2p peer id
//	name         string — claimed display name ("" when none): the first
//	                      verified claim, else the claimed machine
//	                      hostname; dotted claims never show unverified
//	verified     bool   — whether name passed DNS verification
//	fingerprint  string — 9-character fingerprint of the peer id
//	connected    bool   — currently connected at the libp2p level
//	unreachable  bool   — in the silent-failure cache (repeated connect failures)
//	address      string — the address of the live connection, or the most
//	                      recently seen known address ("" when none)
//	seen         int    — Unix timestamp the peer was last seen (now for a
//	                      connected peer; 0 when never)
//	addresses    int    — dialable addresses known for the peer (0 = undeliverable)
//	queued       int    — messages in the outbound queue targeting the peer
//	oldest       int    — Unix timestamp of the oldest queued message (0 when none)
//
// A peer with queued messages but no registry entry still appears —
// that's the undeliverable case the status page exists to surface.
// Unsorted; the consumer sorts.
func api_server_peers(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "server/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	type entry struct {
		connected bool
		address   string
		seen      int64
		addresses int
		queued    int64
		oldest    int64
	}

	rollup := map[string]*entry{}
	peers_lock.Lock()
	for id, p := range peers {
		e := &entry{connected: p.state == peer_state_connected, addresses: len(p.addresses)}
		for _, a := range p.addresses {
			if a.Updated > e.seen {
				e.seen = a.Updated
				e.address = a.Address
			}
		}
		rollup[id] = e
	}
	peers_lock.Unlock()

	// A live connection beats the registry: report its remote address
	// and now() as last-seen.
	if net_me != nil {
		for id, e := range rollup {
			if !e.connected {
				continue
			}
			pid, err := p2p_peer.Decode(id)
			if err != nil {
				continue
			}
			if conns := net_me.Network().ConnsToPeer(pid); len(conns) > 0 {
				e.address = conns[0].RemoteMultiaddr().String()
				e.seen = now()
			}
		}
	}

	if file_exists(filepath.Join(data_dir, "db", "queue.db")) {
		qdb := db_open("db/queue.db")
		rows, _ := qdb.rows("select target, count(*) as queued, min(created) as oldest from queue where target != '' group by target")
		for _, r := range rows {
			target, _ := r["target"].(string)
			if target == "" {
				continue
			}
			e := rollup[target]
			if e == nil {
				e = &entry{}
				rollup[target] = e
			}
			e.queued = row_int(r, "queued")
			e.oldest = row_int(r, "oldest")
		}
	}

	out := make([]map[string]any, 0, len(rollup))
	for id, e := range rollup {
		out = append(out, map[string]any{
			"peer":        id,
			"name":        peer_name(id),
			"fingerprint": fingerprint(id),
			"connected":   e.connected,
			"unreachable": peer_is_silent(id),
			"address":     strings.TrimSuffix(e.address, "/p2p/"+id),
			"seen":        e.seen,
			"addresses":   e.addresses,
			"queued":      e.queued,
			"oldest":      e.oldest,
		})
	}
	return sl_encode(out), nil
}

// mochi.server.network() -> dict: This server's network health.
//
//	reachability  string — AutoNAT verdict: "public", "private", or "unknown"
//	relay         bool   — currently holds relay circuit addresses (dialable via relay)
//	mesh          int    — servers in the /mochi/2 GossipSub mesh, including
//	                       this one (1 = isolated; 0 = pubsub not running)
//	last          int    — Unix timestamp of the last broadcast received (0 if none)
//	queued        int    — broadcasts waiting in the outbound queue. These rows
//	                       have no target peer so they never appear in the
//	                       peers() rollup — they accumulate exactly when the
//	                       server is isolated from the mesh.
//	unresolved    int    — direct messages queued to a recipient entity whose
//	                       host server is not yet known locally (empty target).
//	                       Like broadcasts they have no target peer, so they
//	                       never appear in the peers() rollup; the queue retry
//	                       loop keeps re-resolving which server hosts them.
//	holepunch     dict   — NAT-to-NAT hole-punch (DCUtR) outcomes since
//	                       startup: {success, failure}. Both 0 on a server
//	                       that has never needed to punch (public, or only
//	                       directly-reachable peers).
//	relaying      dict   — this server's own circuit-relay service load,
//	                       for when it runs one (publicly reachable + the
//	                       relay setting on): {active, reservations {held,
//	                       maximum}, circuits, rejected}. held approaching
//	                       maximum, or rejected climbing, means the relay is
//	                       full and turning NAT'd peers away — they show
//	                       Unreachable elsewhere with no other signal.
func api_server_network(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "server/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	mesh := pubsub_topic_peers(net_pubsub)
	if net_pubsub != nil {
		mesh++
	}
	queued := int64(0)
	unresolved := int64(0)
	if file_exists(filepath.Join(data_dir, "db", "queue.db")) {
		qdb := db_open("db/queue.db")
		if row, _ := qdb.row("select count(*) as c from queue where type='broadcast'"); row != nil {
			queued = row_int(row, "c")
		}
		if row, _ := qdb.row("select count(*) as c from queue where type='direct' and target=''"); row != nil {
			unresolved = row_int(row, "c")
		}
	}
	return sl_encode(map[string]any{
		"reachability": net_reachable(),
		"relay":        net_relay(),
		"mesh":         mesh,
		"last":         pubsub_last.Load(),
		"queued":       queued,
		"unresolved":   unresolved,
		"holepunch": map[string]any{
			"success": holepunch_success.Load(),
			"failure": holepunch_failure.Load(),
		},
		"relaying": relay_utilization(),
	}), nil
}

// mochi.server.counts() -> dict: Account totals on this server.
//
//	users     int — accounts in users.db
//	entities  int — entities across all accounts
func api_server_counts(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "server/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	users := int64(0)
	entities := int64(0)
	if file_exists(filepath.Join(data_dir, "db", "users.db")) {
		udb := db_open("db/users.db")
		if row, _ := udb.row("select count(*) as c from users"); row != nil {
			users = row_int(row, "c")
		}
		if row, _ := udb.row("select count(*) as c from entities"); row != nil {
			entities = row_int(row, "c")
		}
	}
	return sl_encode(map[string]any{"users": users, "entities": entities}), nil
}

// mochi.server.started() -> int: Unix timestamp (seconds) when this server process started
func api_server_started(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.MakeInt64(server_started_at.Unix()), nil
}

// mochi.server.uptime() -> int: Seconds since this server process started
func api_server_uptime(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.MakeInt64(int64(gotime.Since(server_started_at).Seconds())), nil
}

// mochi.server.version() -> string: Get the server version
func api_server_version(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl.String(build_version), nil
}

// mochi.server.update.info() -> dict: Information about available server upgrades.
// Returns {available, current, latest, platform, track, checked, pending}:
//
//	available  bool   — true if a newer version is available on the configured track
//	current    string — running version
//	latest     string — latest version observed in the daily check ("" if never run)
//	platform   string — packaging tag: "linux-deb", "linux-rpm", "macos-arm64",
//	                    "macos-amd64", "windows", "docker", or "" (dev / unknown)
//	track      string — currently always "production"
//	checked    int    — Unix timestamp of the last successful check (0 if never)
//	pending    string — version currently being installed ("" if none)
func api_server_update_info(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	latest := setting_get("update_notified", "")
	checked, _ := strconv.ParseInt(setting_get("update_checked", "0"), 10, 64)
	pending := setting_get("update_pending", "")
	platform := update_platform_full()
	available := latest != "" && version_greater(latest, build_version)
	return sl_encode(map[string]any{
		"available": available,
		"current":   build_version,
		"latest":    latest,
		"platform":  platform,
		"track":     update_track(),
		"checked":   checked,
		"pending":   pending,
	}), nil
}

// mochi.server.update.install([version]) -> dict: Trigger an unattended
// self-install of the latest known upgrade (or the given version). Returns
// {pending: <version>}; errors on platforms without self-install (Windows
// only). Requires the restricted, administrator-only server/update permission.
func api_server_update_install(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "server/update"); err != nil {
		return nil, err
	}
	var version string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "version?", &version); err != nil {
		return nil, err
	}
	if version == "" {
		version = setting_get("update_notified", "")
	}
	if err := update_install_start(version); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(map[string]any{"pending": version}), nil
}

// stream_module is a callable module that also has a .peer method
// Usage: mochi.stream(headers, content) or mochi.stream.peer(peer, headers, content)
type stream_module struct{}

func (m *stream_module) String() string        { return "mochi.stream" }
func (m *stream_module) Type() string          { return "module" }
func (m *stream_module) Freeze()               {}
func (m *stream_module) Truth() sl.Bool        { return sl.True }
func (m *stream_module) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: module") }

func (m *stream_module) AttrNames() []string { return []string{"peer"} }

func (m *stream_module) Attr(name string) (sl.Value, error) {
	if name == "peer" {
		return sl.NewBuiltin("mochi.stream.peer", api_stream_peer), nil
	}
	return nil, nil
}

func (m *stream_module) Name() string { return "mochi.stream" }

func (m *stream_module) CallInternal(thread *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_stream(thread, nil, args, kwargs)
}

// stream_headers_validate resolves the calling user and checks a stream's
// routing headers, returning the sender's app id and service list. Shared by
// mochi.stream and mochi.stream.peer so the from check - what stops an app
// opening a stream as an entity its user does not own - cannot drift between
// them.
func stream_headers_validate(t *sl.Thread, headers map[string]string) (*User, string, []string, error) {
	user := principal_caller(t)
	if user == nil {
		user = principal_owner(t)
	}
	if user == nil {
		return nil, "", nil, errors.New("no user")
	}

	from_valid, err := sender_check(t, user, headers["from"], "stream")
	if err != nil {
		return nil, "", nil, err
	}
	if !from_valid {
		return nil, "", nil, errors.New("invalid from header")
	}

	if !valid(headers["to"], "entity") {
		return nil, "", nil, errors.New("invalid to header")
	}
	if !valid(headers["service"], "constant") {
		return nil, "", nil, errors.New("invalid service header")
	}
	if !valid(headers["event"], "constant") {
		return nil, "", nil, errors.New("invalid event header")
	}

	// from_app and services describe the SENDER to the receiver. Both are
	// routing hints and neither is signed - see the note in events.go on the
	// app.json allowlists; a receiver that needs to restrict its callers
	// authorises on the authenticated sender instead.
	app, _ := t.Local("app").(*App)
	if app == nil {
		return user, "", nil, nil
	}
	return user, app.id, app_services(app, user), nil
}

// mochi.stream(headers, content) -> Stream or None: Create a Net stream to another entity; None if the peer is unreachable
func api_stream(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <headers: dictionary>, <content: dictionary>")
	}

	headers := sl_decode_strings(args[0])
	if headers == nil {
		return sl_error(fn, "headers not specified or invalid")
	}

	// The user is validated inside; only the sender description is needed here.
	_, from_app, services, err := stream_headers_validate(t, headers)
	if err != nil {
		return sl_error(fn, err)
	}

	s, err := stream(remote_quieted(context.WithValue(context.Background(), remote_payer_context{}, remote_caller(t)), t), headers["from"], headers["to"], headers["service"], headers["event"], from_app, services, stream_content(sl_decode(args[1])))
	if err != nil {
		// An unreachable peer is a runtime condition, not a caller mistake, and
		// Starlark cannot catch an error, so the dial reports by value. Validation
		// failures above still raise.
		debug("mochi.stream to %q failed: %v", headers["to"], err)
		return sl.None, nil
	}

	// Register stream for cleanup when script returns
	streams, _ := t.Local("streams").([]*Stream)
	t.SetLocal("streams", append(streams, s))

	return s, nil
}

// mochi.stream.peer(peer, headers, content) -> Stream or None: Create a Net stream to a specific peer; None if it is unreachable
func api_stream_peer(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <peer: string>, <headers: dictionary>, <content: dictionary>")
	}

	peer, ok := sl.AsString(args[0])
	if !ok || peer == "" {
		return sl_error(fn, "peer not specified or invalid")
	}

	headers := sl_decode_strings(args[1])
	if headers == nil {
		return sl_error(fn, "headers not specified or invalid")
	}

	// The user is validated inside; only the sender description is needed here.
	_, from_app, services, err := stream_headers_validate(t, headers)
	if err != nil {
		return sl_error(fn, err)
	}

	s, err := stream_to_peer(context.WithValue(context.Background(), remote_payer_context{}, remote_caller(t)), peer, headers["from"], headers["to"], headers["service"], headers["event"], from_app, services, stream_content(sl_decode(args[2])))
	if err != nil {
		// Same contract as mochi.stream: the dial reports by value, because a
		// raised error is uncatchable in Starlark and an unreachable peer is
		// not a caller mistake.
		debug("mochi.stream.peer to %q failed: %v", peer, err)
		return sl.None, nil
	}

	// Register stream for cleanup when script returns
	streams, _ := t.Local("streams").([]*Stream)
	t.SetLocal("streams", append(streams, s))

	return s, nil
}

// mochi.time.local(timestamp, format?, timezone?) -> string: Convert Unix
// timestamp to local time in the user's zone, or in timezone (an IANA name)
// when given: the zone an event was written in, say. The user's zone is the
// timezone preference, else the zone the user's device last reported. The
// formats "clock" and "day" are the time of day and the date as the user reads
// them, in their language and by their time_format and date_format
// preferences, for text shown to them.
func api_time_local(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <timestamp: int64>, [format: string], [timezone=string]")
	}

	var timestamp int64
	var err error
	v := sl_decode(args[0])

	switch x := v.(type) {
	case int:
		timestamp = int64(x)

	case int64:
		timestamp = x

	case string:
		s, ok := sl.AsString(args[0])
		if !ok {
			return sl_error(fn, "invalid timestamp '%v'", args[0])
		}
		timestamp, err = strconv.ParseInt(s, 10, 64)
		if err != nil {
			return sl_error(fn, "invalid timestamp '%v': %v", args[0], err)
		}

	default:
		return sl_error(fn, "invalid time type %T", x)
	}

	// Named formats
	format := gotime.DateTime
	if len(args) == 2 {
		f, ok := sl.AsString(args[1])
		if !ok {
			return sl_error(fn, "format must be a string")
		}
		switch f {
		case "datetime":
			format = gotime.DateTime
		case "date":
			format = gotime.DateOnly
		case "time":
			format = gotime.TimeOnly
		case "rfc822":
			format = gotime.RFC1123Z
		case "rfc3339":
			format = gotime.RFC3339
		case "ical":
			format = ical_time_format
		case "clock", "day":
			format = f
		default:
			return sl_error(fn, "unknown format %q (valid: datetime, date, time, clock, day, rfc822, rfc3339, ical)", f)
		}
	}

	loc := user_timezone(principal_caller(t))
	for _, pair := range kwargs {
		name, _ := sl.AsString(pair[0])
		if name != "timezone" {
			return sl_error(fn, "unknown keyword %q", name)
		}
		zone, ok := sl.AsString(pair[1])
		if !ok {
			return sl_error(fn, "timezone must be a string")
		}
		// A zone the runtime cannot load, or none, leaves the user's own.
		if l, err := gotime.LoadLocation(zone); err == nil && zone != "" && zone != "Local" {
			loc = l
		}
	}
	if format == ical_time_format {
		// The iCalendar form carries its own Z: it is always UTC.
		loc = gotime.UTC
	}

	moment := gotime.Unix(timestamp, 0).In(loc)
	switch format {
	case "clock":
		user := principal_caller(t)
		return sl.String(time_clock(moment, user_language(user), user_preference_get(user, "time_format", "auto"))), nil
	case "day":
		user := principal_caller(t)
		return sl.String(time_day(moment, user_language(user), user_preference_get(user, "date_format", "auto"))), nil
	}
	return sl.String(moment.Format(format)), nil
}

// mochi.time.now() -> int: Get the current Unix timestamp
func api_time_now(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl_encode(now()), nil
}

// mochi.time.parse(s, format?) -> int | None: Parse a string into a Unix
// timestamp; the inverse of mochi.time.local. Default format is "rfc3339", and
// the named formats are local's but for clock and day, which are for reading
// rather than parsing. Returns None on any parse error. For
// datetime/date/time the user's timezone is assumed, so parse(local(ts))
// round-trips.
func api_time_parse(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <s: string>, [format: string]")
	}

	s, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "s must be a string")
	}
	if s == "" {
		return sl.None, nil
	}

	format := gotime.RFC3339
	carries_tz := true
	if len(args) == 2 {
		f, ok := sl.AsString(args[1])
		if !ok {
			return sl_error(fn, "format must be a string")
		}
		switch f {
		case "datetime":
			format = gotime.DateTime
			carries_tz = false
		case "date":
			format = gotime.DateOnly
			carries_tz = false
		case "time":
			format = gotime.TimeOnly
			carries_tz = false
		case "rfc822":
			format = gotime.RFC1123Z
			carries_tz = true
		case "rfc3339":
			format = gotime.RFC3339
			carries_tz = true
		case "ical":
			// A UTC timestamp (20260918T090000Z) or a date (20260918).
			parsed, err := ical_time(s)
			if err != nil {
				return sl.None, nil
			}
			return sl.MakeInt64(parsed.Unix()), nil
		default:
			return sl_error(fn, "unknown format %q (valid: datetime, date, time, rfc822, rfc3339, ical)", f)
		}
	}

	if carries_tz {
		parsed, err := gotime.Parse(format, s)
		if err != nil {
			return sl.None, nil
		}
		return sl.MakeInt64(parsed.Unix()), nil
	}

	// Naive format: read in the zone local writes it in, the preference or,
	// on "auto", the zone the user's device last reported.
	parsed, err := gotime.ParseInLocation(format, s, user_timezone(principal_caller(t)))
	if err != nil {
		return sl.None, nil
	}
	return sl.MakeInt64(parsed.Unix()), nil
}

// mochi.uid() -> string: Generate a unique ID
func api_uid(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl_encode(uid()), nil
}

// header_to_map converts http.Header to a flat map using the first value per key
func header_to_map(h http.Header) map[string]string {
	m := make(map[string]string, len(h))
	for k, v := range h {
		if len(v) > 0 {
			m[k] = v[0]
		}
	}
	return m
}

// mochi.url.get/post/put/patch/delete(url, options?, headers?, body?, idempotency_key?, maximum?) -> dict:
// Make an HTTP request, answering {status, headers, body}. status is 0 when
// the request could not be made or answered; when that is because it was
// redirected to a host no granted url permission covers, redirect names the
// host as it is dialled, an internationalised name in its ASCII form, for
// mochi.permission.require("url:" + host). maximum caps the body
// read, in bytes, at most 100 MB: a longer body is not read, and the answer
// is {status: 413, headers: {}, body: "", large: True}. Without it a body is
// read up to 100 MB and cut there.
func api_url_request(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 4 {
		return sl_error(fn, "syntax: <url: string>, [options: dictionary], [headers: dictionary], [body: string|dictionary]")
	}

	// Rate limit by app ID
	app, _ := t.Local("app").(*App)
	if !url_admit(t) {
		return sl_encode(map[string]any{"status": 429, "headers": map[string]string{}, "body": ""}), nil
	}

	url, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid URL")
	}

	// Check url permission for external URLs
	if err := require_permission_url(t, fn, url); err != nil {
		return sl_encode(map[string]any{"status": 403, "headers": map[string]string{}, "body": ""}), nil
	}

	// Collect all granted url: domains for redirect validation
	url_domains := permission_url_domains(t, app)

	// None stands for an absent options or headers argument, so a caller can
	// pass a body without either; anything else that is not a dictionary is
	// still refused by sl_decode_strings with its warning.
	var options map[string]string
	if len(args) > 1 && args[1] != sl.None {
		options = sl_decode_strings(args[1])
	}

	var headers map[string]string
	if len(args) > 2 && args[2] != sl.None {
		headers = sl_decode_strings(args[2])
	}

	var body any
	if len(args) > 3 {
		body = sl_decode(args[3])
	}

	// idempotency_key: a caller-supplied stable key so a replayed call does not
	// repeat a side effect at the remote API. Sent as the Idempotency-Key header;
	// for APIs that ignore it, the response cache below suppresses the duplicate.
	var idempotency_key string
	// maximum: the most of the body the caller will take, in bytes.
	limit := int64(url_response_size_maximum)
	bounded := false
	for _, kw := range kwargs {
		k, _ := sl.AsString(kw[0])
		if k == "idempotency_key" {
			if v, ok := sl.AsString(kw[1]); ok && v != "" {
				idempotency_key = v
				if headers == nil {
					headers = map[string]string{}
				}
				headers["Idempotency-Key"] = v
			}
		}
		if k == "maximum" {
			value, ok := kw[1].(sl.Int)
			var size int64
			if ok {
				size, ok = value.Int64()
			}
			if !ok || size < 1 {
				return sl_error(fn, "maximum must be a positive number of bytes")
			}
			limit = min(size, url_response_size_maximum)
			bounded = true
		}
	}
	large := map[string]any{"status": 413, "headers": map[string]string{}, "body": "", "large": true}

	// Response cache for APIs that ignore the Idempotency-Key header: a hit
	// returns the earlier response without issuing another request. It lives
	// in the storage account's app database, the account the grant above was
	// resolved against, so a public action's replay is answered from it too.
	user, _ := principal_storage(t)
	if idempotency_key != "" && app != nil && user != nil {
		if cached := url_idempotency_lookup(user, app, idempotency_key); cached != nil {
			if recorded, _ := cached["headers"].(map[string]string); recorded[url_idempotency_large] != "" {
				return sl_encode(large), nil
			}
			if text, _ := cached["body"].(string); bounded && int64(len(text)) > limit {
				return sl_encode(large), nil
			}
			return sl_encode(cached), nil
		}
	}

	parts := strings.Split(fn.Name(), ".")
	r, err := url_request(starlark_context(t), parts[len(parts)-1], url, options, headers, body, url_domains...)
	if err != nil {
		failed := map[string]any{"status": 0, "headers": map[string]string{}, "body": ""}
		var refused *url_redirect_refused
		if errors.As(err, &refused) && refused.host != "" {
			failed["redirect"] = refused.host
		}
		return sl_encode(failed), nil
	}
	defer r.Body.Close()

	// A bounded caller is told the body was too large rather than handed
	// part of it: one byte past the limit is read to know.
	read := limit
	if bounded {
		read = limit + 1
	}
	data, _ := io.ReadAll(io.LimitReader(r.Body, read))
	oversized := bounded && int64(len(data)) > limit

	// Cache the response for future replays with the same key. Only when
	// the request actually reached the server (StatusCode > 0) — network
	// errors stay un-cached so the caller can retry. A body past the maximum
	// is recorded as the answer it was given, too large, which every replay
	// answers again whatever its maximum: never a 200 holding part of the
	// body, nor a 413 that reads as the remote's own refusal.
	if idempotency_key != "" && app != nil && user != nil && r.StatusCode > 0 {
		if oversized {
			url_idempotency_store(user, app, idempotency_key, http.StatusRequestEntityTooLarge, map[string]string{url_idempotency_large: "true"}, nil)
		} else {
			url_idempotency_store(user, app, idempotency_key, r.StatusCode, header_to_map(r.Header), data)
		}
	}

	if oversized {
		return sl_encode(large), nil
	}
	return sl_encode(map[string]any{"status": r.StatusCode, "headers": header_to_map(r.Header), "body": string(data)}), nil
}

const url_idempotency_ttl int64 = 3600 // 1 hour

// url_idempotency_large is the header an answer refused as too large is
// recorded under in the idempotency cache. No HTTP header name holds a space,
// so no remote answer can carry it.
const url_idempotency_large = " large"

// idempotency_setup lays the per-app `idempotency` cache table in the app
// system DB (app.db), part of system_upgrade_1.
func idempotency_setup(sysdb *DB) {
	sysdb.exec("create table if not exists idempotency (key text primary key, status integer not null, headers blob, body blob, ts integer not null)")
}

// url_idempotency_lookup returns a cached response for the given key, or
// nil when no entry exists or the entry has aged out. Stale rows are
// purged opportunistically.
func url_idempotency_lookup(u *User, a *App, key string) map[string]any {
	sysdb := db_app_system(u, a)
	defer sysdb.close()
	if sysdb == nil {
		return nil
	}
	sysdb.exec("delete from idempotency where ts < ?", now()-url_idempotency_ttl)

	row, _ := sysdb.row("select status, headers, body from idempotency where key=? and ts > ?", key, now()-url_idempotency_ttl)
	if row == nil {
		return nil
	}
	status, _ := row["status"].(int64)
	var headers map[string]string
	if hb, ok := row["headers"].([]byte); ok {
		_ = cbor.Unmarshal(hb, &headers)
	} else if hs, ok := row["headers"].(string); ok {
		_ = cbor.Unmarshal([]byte(hs), &headers)
	}
	if headers == nil {
		headers = map[string]string{}
	}
	var body string
	switch v := row["body"].(type) {
	case []byte:
		body = string(v)
	case string:
		body = v
	}
	return map[string]any{"status": int(status), "headers": headers, "body": body}
}

// url_idempotency_store records (key → response) in the per-app cache.
// Headers are CBOR-encoded for round-trip fidelity (sqlite blob).
func url_idempotency_store(u *User, a *App, key string, status int, headers map[string]string, body []byte) {
	sysdb := db_app_system(u, a)
	defer sysdb.close()
	if sysdb == nil {
		return
	}
	sysdb.exec("insert or replace into idempotency (key, status, headers, body, ts) values (?, ?, ?, ?, ?)",
		key, status, cbor_encode(headers), body, now())
}

// mochi.url.preview(url) -> string: Fetch a web page and return the URL of a
// preview image suitable for link cards. Reads the page's <meta property="og:image">
// (Open Graph) and falls back to <meta name="twitter:image">. Relative URLs in
// the meta tag are resolved against the page URL. Returns "" on any failure.
func api_url_preview(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <url: string>")
	}

	app, _ := t.Local("app").(*App)
	if !url_admit(t) {
		return sl.String(""), nil
	}

	rawurl, ok := sl.AsString(args[0])
	if !ok || rawurl == "" {
		return sl.String(""), nil
	}

	// Fetching a preview is an outbound request like any other, so it needs the
	// same url: grant mochi.url.request and mochi.rss.fetch require. Without it
	// an app with no grant at all reaches arbitrary hosts, and learns from what
	// comes back which ones answer.
	if err := require_permission_url(t, fn, rawurl); err != nil {
		return sl_error(fn, "%v", err)
	}

	// A Mozilla-prefixed, self-identifying UA: sites that gate on browser-ish
	// agents still serve the og:image-bearing HTML, and operators can throttle
	// deliberately.
	r, err := url_request(starlark_context(t), "GET", rawurl,
		map[string]string{"timeout": "10"},
		map[string]string{
			"User-Agent": "Mozilla/5.0 (compatible; MochiBot/1.0; +https://mochi-os.org)",
			"Accept":     "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		}, nil, permission_url_domains(t, app)...)
	if err != nil {
		return sl.String(""), nil
	}
	defer r.Body.Close()

	if r.StatusCode < 200 || r.StatusCode >= 300 {
		return sl.String(""), nil
	}

	// Stream-parsed: the parser stops at <body>, so a normal page costs under 100
	// KB. The 16 MB LimitReader bounds pathological pages and stops a malicious
	// endpoint streaming forever.
	return sl.String(url_extract_card(io.LimitReader(r.Body, 16*1024*1024), rawurl)["image"]), nil
}

// mochi.url.card(url) -> dict | None: Fetch a web page and return what a link
// card shows of it: title, description, image and site, from its Open Graph
// tags, then its Twitter card tags, then the page's own title and description.
// The image is resolved against the page URL. None on any failure, or where
// the page gives none of them. Under the same rate limit and url:<domain>
// permission as mochi.url.preview
func api_url_card(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var rawurl string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "url", &rawurl); err != nil {
		return nil, err
	}
	app, _ := t.Local("app").(*App)
	if !url_admit(t) {
		return sl.None, nil
	}
	if rawurl == "" {
		return sl.None, nil
	}
	if err := require_permission_url(t, fn, rawurl); err != nil {
		return sl_error(fn, "%v", err)
	}
	r, err := url_request(starlark_context(t), "GET", rawurl,
		map[string]string{"timeout": "10"},
		map[string]string{
			"User-Agent": "Mozilla/5.0 (compatible; MochiBot/1.0; +https://mochi-os.org)",
			"Accept":     "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		}, nil, permission_url_domains(t, app)...)
	if err != nil {
		return sl.None, nil
	}
	defer r.Body.Close()
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		return sl.None, nil
	}
	card := url_extract_card(io.LimitReader(r.Body, 16*1024*1024), rawurl)
	if card["title"] == "" && card["description"] == "" && card["image"] == "" {
		return sl.None, nil
	}
	return sl_encode(map[string]any{"title": card["title"], "description": card["description"], "image": card["image"], "site": card["site"]}), nil
}

// url_extract_card reads what a link card shows of an HTML page from its
// head: the Open Graph title, description, image and site name first, the
// Twitter card tags second, the page's own <title> and description last. The
// image is resolved against the page URL. Reads incrementally and stops at
// <body> or </head>, so a normal page costs under 100 KB.
func url_extract_card(body io.Reader, page_url string) map[string]string {
	tokenizer := html.NewTokenizer(body)
	found := map[string]string{}
	in_title := false
	title := ""

	for {
		tt := tokenizer.Next()
		if tt == html.ErrorToken {
			break
		}
		switch tt {
		case html.StartTagToken, html.SelfClosingTagToken:
			tn, has_attribute := tokenizer.TagName()
			tag_name := string(tn)
			if tag_name == "body" {
				break
			}
			if tag_name == "title" {
				in_title = true
				continue
			}
			if tag_name == "meta" && has_attribute {
				var property, name, content string
				for {
					key, val, more := tokenizer.TagAttr()
					switch string(key) {
					case "property":
						property = string(val)
					case "name":
						name = string(val)
					case "content":
						content = string(val)
					}
					if !more {
						break
					}
				}
				if content == "" {
					continue
				}
				if property == "" {
					property = name
				}
				if _, set := found[property]; !set {
					found[property] = content
				}
			}
			continue
		case html.TextToken:
			if in_title {
				title += string(tokenizer.Text())
			}
			continue
		case html.EndTagToken:
			tn, _ := tokenizer.TagName()
			if string(tn) == "title" {
				in_title = false
				continue
			}
			if string(tn) == "head" {
				break
			}
			continue
		default:
			continue
		}
		break
	}

	first := func(keys ...string) string {
		for _, key := range keys {
			if value := strings.TrimSpace(found[key]); value != "" {
				return value
			}
		}
		return ""
	}
	card := map[string]string{
		"title":       first("og:title", "twitter:title"),
		"description": first("og:description", "twitter:description", "description"),
		"image":       first("og:image", "twitter:image"),
		"site":        first("og:site_name"),
	}
	if card["title"] == "" {
		card["title"] = strings.Join(strings.Fields(title), " ")
	}
	if card["image"] != "" {
		// Resolve relative URLs
		if base, err := url.Parse(page_url); err == nil {
			if ref, err := url.Parse(card["image"]); err == nil {
				card["image"] = base.ResolveReference(ref).String()
			}
		}
	}
	return card
}
