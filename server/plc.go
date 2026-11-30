// Mochi server: did:plc identities
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// A hosted Bluesky account's identifier is a did:plc (decision 20), an entry
// in the directory that names its signing key, its handle and the server
// that holds its repository, and moves with the account between servers.
// Each change is an operation signed by a rotation key and chained to the
// last by content id; the directory keeps the log. The server holds a
// rotation key of its own, and the recovery key the user keeps outranks it
// (the "Keys" section of the federation plan): listed first, it can undo
// within three days anything a compromised server does.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
)

// plc_timeout bounds one request to the directory.
const plc_timeout = 20 * time.Second

// plc_operation builds an unsigned operation: the keys that may change the
// identity in order of authority, the signing key, the handle as an
// at:// alias, the server, and the operation it follows (none for the first).
func plc_operation(rotation []string, signing string, handle string, endpoint string, previous string) map[string]any {
	keys := make([]any, 0, len(rotation))
	for _, key := range rotation {
		keys = append(keys, key)
	}
	op := map[string]any{
		"type":                "plc_operation",
		"rotationKeys":        keys,
		"verificationMethods": map[string]any{"atproto": signing},
		"alsoKnownAs":         []any{"at://" + handle},
		"services":            map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": endpoint}},
		"prev":                nil,
	}
	if previous != "" {
		op["prev"] = previous
	}
	return op
}

// plc_sign signs an operation with a rotation key: the signature over the
// operation's DAG-CBOR form without the signature, in the raw low-s form,
// written base64url without padding.
func plc_sign(op map[string]any, private string) error {
	unsigned := map[string]any{}
	for key, value := range op {
		if key != "sig" {
			unsigned[key] = value
		}
	}
	data, err := atdata.MarshalCBOR(unsigned)
	if err != nil {
		return err
	}
	signature, err := key_sign_p256(private, data)
	if err != nil {
		return err
	}
	op["sig"] = base64.RawURLEncoding.EncodeToString(signature)
	return nil
}

// plc_did derives the identifier from a signed first operation: the SHA-256
// of its DAG-CBOR form, base32, the first 24 characters.
func plc_did(op map[string]any) (string, error) {
	data, err := atdata.MarshalCBOR(op)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	encoded := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:]))
	return "did:plc:" + encoded[:24], nil
}

// plc_cid is the content id of a signed operation, which the next names as
// its prev.
func plc_cid(op map[string]any) (string, error) {
	data, err := atdata.MarshalCBOR(op)
	if err != nil {
		return "", err
	}
	return repository_cid(cid_dagcbor, data).String(), nil
}

// plc_request sends one request to the directory and answers the status and
// the body. The directory is reached as any other host is, under the host
// policy and the limiter.
func plc_request(ctx context.Context, method string, path string, body any) (int, []byte, error) {
	var reader *bytes.Reader
	if body != nil {
		reader = bytes.NewReader([]byte(json_encode(body)))
	} else {
		reader = bytes.NewReader(nil)
	}
	ctx, cancel := context.WithTimeout(ctx, plc_timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(bluesky_plc, "/")+path, reader)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := network_request(ctx, nil, "", request, 3)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	data, err := read_limited(response.Body, resolve_document_maximum)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, data, nil
}

// A plc_unsettled is an error of a directory that did not settle an
// operation - it could not be reached or read, was busy or failed - so the
// same operation may go if sent again, and may have gone already. It reads as
// the error it carries; sent says the operation went out, so the directory
// may have taken it, as it has not when the identity could not even be read.
type plc_unsettled struct {
	err  error
	sent bool
}

func (e *plc_unsettled) Error() string { return e.err.Error() }
func (e *plc_unsettled) Unwrap() error { return e.err }

// plc_settled says whether an error of the directory's is its last word on
// an operation: false for one it may answer otherwise if asked again.
func plc_settled(err error) bool {
	var unsettled *plc_unsettled
	return !errors.As(err, &unsettled)
}

// plc_submit sends an operation for an identifier. A directory that could not
// be reached, was busy or failed is answered as unsettled.
func plc_submit(ctx context.Context, did string, op map[string]any) error {
	status, body, err := plc_send(ctx, did, op)
	if err != nil {
		return &plc_unsettled{err: refuse(http.StatusBadGateway, "errors.directory_unreachable", map[string]any{"reason": err.Error()}), sent: true}
	}
	if status < 200 || status > 299 {
		refusal := refuse(http.StatusBadGateway, "errors.directory_refused", map[string]any{"reason": linked_failure(status, body).Error()})
		if plc_transient(status, nil) {
			return &plc_unsettled{err: refusal, sent: true}
		}
		return refusal
	}
	return nil
}

// plc_send posts an operation for an identifier and answers the directory's
// status and body. Every operation this server sends goes through here: the
// cached copy of the identity's last operation is dropped whatever the
// answer, and one the directory takes becomes the identity's head, or ends
// it, for a tombstone.
func plc_send(ctx context.Context, did string, op map[string]any) (int, []byte, error) {
	status, body, err := plc_request(ctx, "POST", "/"+did, op)
	plc_cache_drop(did)
	if err == nil && status >= 200 && status <= 299 {
		if kind, _ := op["type"].(string); kind == "plc_tombstone" {
			plc_head_forget(did)
		} else if id, failed := plc_cid(op); failed == nil {
			networks_database().exec("insert into heads (did, cid, updated) values (?, ?, ?) on conflict(did) do update set cid=excluded.cid, updated=excluded.updated", did, id, now())
		}
	}
	return status, body, err
}

// plc_transient says whether a directory's answer to an operation may change
// if it is sent again: it could not be reached, was busy, or failed.
func plc_transient(status int, err error) bool {
	return err != nil || status == http.StatusTooManyRequests || status >= 500
}

// plc_unread says whether a read of an identity's log that failed, with the
// directory's status (plc_read), may answer otherwise if made again: the
// directory not reached, busy or failing, or a log it answered that could
// not be read, which says no more than one not reached.
func plc_unread(status int) bool {
	return status == 0 || status == http.StatusOK || plc_transient(status, nil)
}

// === The last operation ===
//
// A session's identity document and a service's address are read from an
// identity's last operation, and each read would otherwise cost a request
// from the one budget this server has for the directory. The answer is kept
// for plc_cache_time, by directory and identifier, and dropped for an
// identity whenever this server sends an operation for it (plc_send). What
// must see the directory as it stands - an activation, a change this server
// signs, a token's key - reads it afresh (plc_fresh). Bounded by count as the
// resolve cache is.

const plc_cache_time = 5 * time.Minute

type plc_entry struct {
	body    []byte
	expires time.Time
}

var plc_cache = map[string]plc_entry{}
var plc_lock sync.Mutex

// plc_dropped counts the times an entry was dropped, so a read that began
// before an operation was sent does not keep what it read.
var plc_dropped uint64

// plc_cache_key keys an identity in the cache under the directory it is read
// from.
func plc_cache_key(did string) string {
	return bluesky_plc + "\x00" + did
}

// plc_cache_drop forgets what was read of an identity.
func plc_cache_drop(did string) {
	plc_lock.Lock()
	delete(plc_cache, plc_cache_key(did))
	plc_dropped++
	plc_lock.Unlock()
}

// plc_last reads the last operation of an identifier, with its content id,
// from the cache where it was read within plc_cache_time. Each caller gets an
// operation of its own to change.
func plc_last(ctx context.Context, did string) (map[string]any, string, error) {
	key := plc_cache_key(did)
	plc_lock.Lock()
	entry, found := plc_cache[key]
	dropped := plc_dropped
	plc_lock.Unlock()
	if found && time.Now().Before(entry.expires) {
		return plc_parse(did, entry.body)
	}
	op, id, body, _, err := plc_read(ctx, did)
	if err != nil {
		return nil, "", err
	}
	plc_lock.Lock()
	if plc_dropped == dropped {
		if len(plc_cache) >= resolve_cache_maximum {
			plc_cache = map[string]plc_entry{}
		}
		plc_cache[key] = plc_entry{body: body, expires: time.Now().Add(plc_cache_time)}
	}
	plc_lock.Unlock()
	return op, id, nil
}

// plc_fresh reads the last operation of an identifier from the directory,
// never from the cache.
func plc_fresh(ctx context.Context, did string) (map[string]any, string, error) {
	op, id, _, _, err := plc_read(ctx, did)
	return op, id, err
}

// plc_read reads the last operation of an identifier from the directory: the
// operation, its content id, the body as read and the directory's status,
// zero where it could not be reached.
func plc_read(ctx context.Context, did string) (map[string]any, string, []byte, int, error) {
	status, body, err := plc_request(ctx, "GET", "/"+did+"/log/last", nil)
	if err != nil {
		return nil, "", nil, 0, fmt.Errorf("the identity directory could not be reached: %w", err)
	}
	if status != 200 {
		return nil, "", nil, status, fmt.Errorf("the identity %s could not be read: status %d", did, status)
	}
	op, id, err := plc_parse(did, body)
	return op, id, body, status, err
}

// plc_parse reads an operation as the directory answers it, with its content
// id.
func plc_parse(did string, body []byte) (map[string]any, string, error) {
	var op map[string]any
	if err := json.Unmarshal(body, &op); err != nil {
		return nil, "", fmt.Errorf("the identity %s has no readable log", did)
	}
	id, err := plc_cid(op)
	if err != nil {
		return nil, "", err
	}
	return op, id, nil
}

// plc_keys are the rotation keys an account's operations list: the recovery
// key the user holds first, where one has been made, then the server's own.
func plc_keys(user *User, account string) ([]string, string, error) {
	rotation := keypair_get(user, account, key_rotation)
	if rotation == nil {
		return nil, "", fmt.Errorf("account has no rotation key")
	}
	keys := []string{}
	if recovery := keypair_get(user, account, key_recovery); recovery != nil {
		keys = append(keys, recovery.Public)
	}
	return append(keys, rotation.Public), rotation.Private, nil
}

// plc_create registers a new identity for an account, from its keys, its
// handle and its server, and answers the identifier.
func plc_create(ctx context.Context, user *User, account string, handle string, endpoint string) (string, error) {
	signing := keypair_get(user, account, key_signing)
	if signing == nil {
		return "", fmt.Errorf("account has no signing key")
	}
	keys, private, err := plc_keys(user, account)
	if err != nil {
		return "", err
	}
	op := plc_operation(keys, signing.Public, handle, endpoint, "")
	if err := plc_sign(op, private); err != nil {
		return "", err
	}
	did, err := plc_did(op)
	if err != nil {
		return "", err
	}
	status, body, err := plc_send(ctx, did, op)
	if plc_transient(status, err) {
		// The directory may have taken it all the same, and the account is
		// undone: the identity, if there is one, is ended once it answers.
		genesis, failed := plc_cid(op)
		tombstone := map[string]any{"type": "plc_tombstone", "prev": genesis}
		if rotation := keypair_get(user, account, key_rotation); failed == nil && rotation != nil && plc_sign(tombstone, private) == nil {
			plc_keep(did, tombstone, rotation.Public, endpoint)
		}
	}
	if err != nil {
		return "", refuse(http.StatusBadGateway, "errors.directory_unreachable", map[string]any{"reason": err.Error()})
	}
	if status < 200 || status > 299 {
		return "", refuse(http.StatusBadGateway, "errors.directory_refused", map[string]any{"reason": linked_failure(status, body).Error()})
	}
	return did, nil
}

// plc_hold holds an account's identity for one change made from here at a
// time, from reading the directory to keeping the key the change names, and
// answers its release. Taken before the repository's writer where both are
// held, and never while holding it.
func plc_hold(user *User, account string) func() {
	l := lock("identity " + user.UID + "/" + account)
	l.Lock()
	return l.Unlock
}

// plc_update writes a new operation for an identity this server holds for the
// account: the last one as it stands - every rotation key, verification
// method, alias and service it lists, whoever wrote them - with the change
// applied, chained to it and signed by the server's rotation key. The change
// sees the operation before it is signed and alters only what it means to.
// An identity no longer naming the account's server and the server's key is
// the user's elsewhere, and is not rewritten from here. A directory that
// could not be read or take the operation now is answered as unsettled
// (plc_settled).
func plc_update(ctx context.Context, user *User, account string, did string, change func(op map[string]any)) error {
	last, previous, _, status, err := plc_read(ctx, did)
	if err != nil {
		if plc_unread(status) {
			return &plc_unsettled{err: err}
		}
		return err
	}
	if kind, _ := last["type"].(string); kind == "plc_tombstone" {
		return fmt.Errorf("the identity %s is tombstoned", did)
	}
	rotation := keypair_get(user, account, key_rotation)
	if rotation == nil {
		return fmt.Errorf("account has no rotation key")
	}
	domain, _ := account_data(account_hosted_get(user, account))["domain"].(string)
	if !plc_holds(last, rotation.Public, atproto_endpoint(domain)) {
		return fmt.Errorf("the identity %s no longer names this server", did)
	}
	op := map[string]any{"type": "plc_operation", "prev": previous}
	for _, field := range []string{"rotationKeys", "verificationMethods", "alsoKnownAs", "services"} {
		op[field] = last[field]
	}
	change(op)
	if err := plc_sign(op, rotation.Private); err != nil {
		return err
	}
	return plc_submit(ctx, did, op)
}

// plc_recovery is an identity's rotation keys with a new recovery key in place
// of the one core kept, at its position; with none kept, or the one kept no
// longer listed, the new key goes just above the server's own. Every other
// key stays where it is.
func plc_recovery(keys []string, kept string, recovery string, server string) []any {
	out := make([]any, 0, len(keys)+1)
	placed := false
	for _, key := range keys {
		if key == kept && kept != "" && !placed {
			out = append(out, recovery)
			placed = true
			continue
		}
		out = append(out, key)
	}
	if placed {
		return out
	}
	out = out[:0]
	for _, key := range keys {
		if key == server && !placed {
			out = append(out, recovery)
			placed = true
		}
		out = append(out, key)
	}
	if !placed {
		out = append([]any{recovery}, out...)
	}
	return out
}

// === Tombstones ===
//
// The rotation key is the only thing that can end an identity, and it goes
// with the account. So the tombstone is signed while the key is there and,
// where the directory cannot take it at once, kept in operations and sent by
// plc_resend until it does; it is checked against the identity again before
// each sending, so one that no longer follows the identity's last operation,
// or an identity no longer this server's, is dropped rather than sent. Where
// the directory cannot even be read, the tombstone follows the identity's
// head: the last operation the directory took from this server.

// plc_tables lays the identity operations waiting for the directory and each
// identity's head in the server-wide networks database, part of
// networks_create; db_upgrade_41 lays them for installs before.
func plc_tables(db *DB) {
	db.exec("create table if not exists operations (did text not null primary key, operation text not null, rotation text not null, endpoint text not null, attempts integer not null default 0, next integer not null, created integer not null)")
	db.exec("create index if not exists operations_next on operations(next)")
	db.exec("create table if not exists heads (did text not null primary key, cid text not null, updated integer not null)")
}

// plc_tombstone ends an identity this server still holds for the account, at
// endpoint: a tombstone chained to its last operation, after which nothing can
// be done with it again. An identity moved to another server, or one whose
// keys no longer list this server's, is the user's elsewhere and is left as it
// is, whatever keys its move kept. A tombstone the directory cannot take now
// is kept and sent later; the error is for one it refused, or one that could
// not be signed.
func plc_tombstone(ctx context.Context, user *User, account string, did string, endpoint string) error {
	defer plc_head_forget(did)
	rotation := keypair_get(user, account, key_rotation)
	if rotation == nil {
		return fmt.Errorf("account has no rotation key")
	}
	op := map[string]any{"type": "plc_tombstone"}
	last, previous, _, status, unread := plc_read(ctx, did)
	switch {
	case unread == nil:
		if !plc_holds(last, rotation.Public, endpoint) {
			info("Bluesky identity %s is held elsewhere; left as it is", did)
			return nil
		}
		op["prev"] = previous
	case !plc_unread(status):
		// The directory answered, with no identity to end.
		return nil
	default:
		head := plc_head(did)
		if head == "" {
			// Neither the directory nor this server knows the operation to
			// chain to, so the tombstone is owed until it can be read
			// (plc_owe).
			plc_owe(user, account, did, rotation, endpoint)
			info("Bluesky identity %s: tombstone owed until the directory can be read: %v", did, unread)
			return nil
		}
		op["prev"] = head
	}
	if err := plc_sign(op, rotation.Private); err != nil {
		return err
	}
	if unread != nil {
		plc_keep(did, op, rotation.Public, endpoint)
		info("Bluesky identity %s: tombstone kept for the directory: %v", did, unread)
		return nil
	}
	status, body, sent := plc_send(ctx, did, op)
	if plc_transient(status, sent) {
		plc_keep(did, op, rotation.Public, endpoint)
		info("Bluesky identity %s: tombstone kept for the directory: %v", did, linked_failure(status, body))
		return nil
	}
	if status < 200 || status > 299 {
		return refuse(http.StatusBadGateway, "errors.directory_refused", map[string]any{"reason": linked_failure(status, body).Error()})
	}
	return nil
}

// plc_head is the content id of the last operation the directory took from
// this server for an identity, or empty.
func plc_head(did string) string {
	row, _ := networks_database().row("select cid from heads where did=?", did)
	return row_string(row, "cid")
}

// plc_head_forget drops an identity's head.
func plc_head_forget(did string) {
	networks_database().exec("delete from heads where did=?", did)
}

// plc_owe owes the tombstone of an identity whose account goes while the
// tombstone cannot be chained: the rotation key is kept in the user's
// database under the identity rather than the account, so it outlives the
// account's keys, and plc_resend signs and sends the tombstone once the
// directory can be read (plc_owed). A user removed meanwhile takes the key
// with them, and the tombstone is dropped.
func plc_owe(user *User, account string, did string, rotation *keypair, endpoint string) {
	db := db_user(user, "user")
	defer db.close()
	db.exec("delete from keys where account=? and kind=?", did, key_rotation)
	db.exec("update keys set account=? where account=? and kind=?", did, account, key_rotation)
	plc_keep(did, map[string]any{"type": "plc_tombstone", "user": user.UID}, rotation.Public, endpoint)
}

// plc_owed sends an owed tombstone (plc_owe): chained to the identity's last
// operation and signed with the rotation key kept for it, which goes with the
// tombstone. True once done with: sent, refused, the identity not this
// server's to end, or the key gone; false is a directory to try again.
func plc_owed(ctx context.Context, did string, uid string, rotation string, endpoint string) bool {
	user := user_by_uid(uid)
	var key *keypair
	if user != nil {
		key = keypair_get(user, did, key_rotation)
	}
	if key == nil || key.Public != rotation {
		info("Bluesky identity %s: owed tombstone dropped, its rotation key is gone", did)
		return true
	}
	forget := func() {
		db := db_user(user, "user")
		defer db.close()
		db.exec("delete from keys where account=? and kind=?", did, key_rotation)
	}
	last, previous, _, status, err := plc_read(ctx, did)
	if err != nil {
		if plc_unread(status) {
			return false
		}
		info("Bluesky identity %s: owed tombstone dropped, the identity is not to be read: %v", did, err)
		forget()
		return true
	}
	if !plc_holds(last, rotation, endpoint) {
		info("Bluesky identity %s: owed tombstone dropped, the identity is held elsewhere", did)
		forget()
		return true
	}
	op := map[string]any{"type": "plc_tombstone", "prev": previous}
	if err := plc_sign(op, key.Private); err != nil {
		warn("Bluesky identity %s: owed tombstone not signed: %v", did, err)
		forget()
		return true
	}
	status, body, sent := plc_send(ctx, did, op)
	if plc_transient(status, sent) {
		return false
	}
	if status < 200 || status > 299 {
		info("Bluesky identity %s: owed tombstone refused: %v", did, linked_failure(status, body))
	}
	forget()
	return true
}

// plc_keep keeps a signed operation for plc_resend, with the server's
// rotation key and the endpoint the identity must still name for it to go.
func plc_keep(did string, op map[string]any, rotation string, endpoint string) {
	networks_database().exec("insert into operations (did, operation, rotation, endpoint, attempts, next, created) values (?, ?, ?, ?, 0, ?, ?) on conflict(did) do update set operation=excluded.operation, rotation=excluded.rotation, endpoint=excluded.endpoint, attempts=0, next=excluded.next", did, json_encode(op), rotation, endpoint, now()+plc_backoff(0), now())
}

// plc_backoff is how long a kept operation waits after attempts sendings:
// five minutes, doubling to a day.
func plc_backoff(attempts int64) int64 {
	wait := int64(300)
	for i := int64(0); i < attempts && wait < 86400; i++ {
		wait *= 2
	}
	return min(wait, 86400)
}

// plc_resend sends the kept operations that are due. Each goes only while the
// identity's last operation is the one it follows and the identity still
// names this server's key and endpoint; it is dropped once the directory takes
// it, refuses it, or no longer has the identity, and otherwise waits longer.
// A restored account's move waiting for the directory (restore_wait) is tried
// again the same way, as is a signing key whose naming the directory may have
// taken (atproto_key_resend). Run by atproto_manager.
func plc_resend(ctx context.Context) {
	db := networks_database()
	rows, _ := db.rows("select did, operation, rotation, endpoint, attempts from operations where next<=? order by next limit 100", now())
	for _, row := range rows {
		if ctx.Err() != nil {
			return
		}
		// The row is done with, or tried again later, as it was read: an
		// operation kept for the identity meanwhile - a tombstone as its
		// account goes - takes its place and stays.
		did, text := row_string(row, "did"), row_string(row, "operation")
		var op map[string]any
		if json.Unmarshal([]byte(text), &op) != nil {
			db.exec("delete from operations where did=? and operation=?", did, text)
			continue
		}
		var done bool
		owed, _ := op["user"].(string)
		switch {
		case op["type"] == "plc_restore":
			done = restore_retry(ctx, did, op)
		case op["type"] == "plc_key":
			done = atproto_key_resend(ctx, op)
		case owed != "":
			done = plc_owed(ctx, did, owed, row_string(row, "rotation"), row_string(row, "endpoint"))
		default:
			done = plc_deliver(ctx, did, op, row_string(row, "rotation"), row_string(row, "endpoint"))
		}
		if done {
			db.exec("delete from operations where did=? and operation=?", did, text)
			continue
		}
		attempts := row_int(row, "attempts") + 1
		db.exec("update operations set attempts=?, next=? where did=? and operation=?", attempts, now()+plc_backoff(attempts), did, text)
	}
}

// plc_deliver sends one kept operation, and says whether it is done with: sent,
// refused, or no longer the identity's to have. False is a directory that
// could not be read or reached, to try again.
func plc_deliver(ctx context.Context, did string, op map[string]any, rotation string, endpoint string) bool {
	last, current, _, status, err := plc_read(ctx, did)
	if err != nil {
		if plc_unread(status) {
			return false
		}
		info("Bluesky identity %s: kept operation dropped, the identity is not to be read: %v", did, err)
		return true
	}
	if previous, _ := op["prev"].(string); previous != current || !plc_holds(last, rotation, endpoint) {
		info("Bluesky identity %s: kept operation dropped, the identity has changed since", did)
		return true
	}
	status, body, err := plc_send(ctx, did, op)
	if plc_transient(status, err) {
		return false
	}
	if status < 200 || status > 299 {
		warn("Bluesky identity %s: the directory refused a kept operation: %v", did, linked_failure(status, body))
	}
	return true
}

// plc_holds says whether an identity's last operation leaves it in this
// server's hands: naming endpoint as its data server, with rotation among the
// keys that may change it. A tombstone names no server.
func plc_holds(op map[string]any, rotation string, endpoint string) bool {
	services, _ := op["services"].(map[string]any)
	pds, _ := services["atproto_pds"].(map[string]any)
	current, _ := pds["endpoint"].(string)
	return strings.TrimSuffix(current, "/") == endpoint && slices.Contains(object_strings(op["rotationKeys"]), rotation)
}
