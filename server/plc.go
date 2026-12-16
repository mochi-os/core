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
// it, for a tombstone. One whose answer leaves it unknown whether the
// directory took it leaves the head unknown too, and it is forgotten: a
// tombstone chained to the one before would no longer follow it.
func plc_send(ctx context.Context, did string, op map[string]any) (int, []byte, error) {
	status, body, err := plc_request(ctx, "POST", "/"+did, op)
	plc_cache_drop(did)
	if plc_transient(status, err) {
		plc_head_forget(did)
	}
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

// plc_absent says whether a read of an identity's log that failed, with the
// directory's status (plc_read), is the directory's own answer that it has no
// such identity (404). That is the one failure what waits on an identity is
// settled by - a tombstone dropped, a key forgotten - since any other, a
// refusal such as a cache's 403 included, says nothing of where the identity
// is, and what waits is kept for a later try.
func plc_absent(status int) bool {
	return status == http.StatusNotFound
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

// keypair_read is keypair_get with an error where the key could not be read,
// for whatever would be given up for good for want of a key that may be
// there. A keys table that holds none to use has none (keypairs_unusable).
func keypair_read(user *User, account string, kind string) (*keypair, error) {
	db := db_user(user, "user")
	if db == nil {
		return nil, fmt.Errorf("the user's database is not to be opened")
	}
	defer db.close()
	var keys []keypair
	if err := db.scans(&keys, keypair_select+"account=? and kind=?", account, kind); err != nil {
		if keypairs_unusable(db, user, err) {
			return nil, nil
		}
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	return &keys[0], nil
}

// plc_keys are the rotation keys an account's operations list: the recovery
// key the user holds first, where one has been made, then the server's own.
func plc_keys(user *User, account string) ([]string, string, error) {
	rotation := keypair_get(user, account, key_rotation)
	if rotation == nil {
		return nil, "", fmt.Errorf("account has no rotation key")
	}
	// One not read is not one never made: an identity made without it would
	// leave the user's recovery key out.
	recovery, err := keypair_read(user, account, key_recovery)
	if err != nil {
		return nil, "", err
	}
	keys := []string{}
	if recovery != nil {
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
		if failed == nil && plc_sign(tombstone, private) == nil {
			// The server's own key is the last plc_keys lists.
			if err := plc_keep(user.UID, account, did, tombstone, keys[len(keys)-1], endpoint); err != nil {
				warn("Bluesky identity %s of an account not made: tombstone not kept: %v", did, err)
			}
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
// could not be read or take the operation now, or a rotation key that could
// not be read, is answered as unsettled (plc_settled).
func plc_update(ctx context.Context, user *User, account string, did string, change func(op map[string]any)) error {
	return plc_amend(ctx, user, account, did, change, nil)
}

// plc_amend is plc_update telling note, where given, the content id of the
// operation once it is signed and before it is sent: an error from note is
// answered, and nothing is sent.
func plc_amend(ctx context.Context, user *User, account string, did string, change func(op map[string]any), note func(operation string) error) error {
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
	rotation, err := keypair_read(user, account, key_rotation)
	if err != nil {
		return &plc_unsettled{err: err}
	}
	if rotation == nil {
		return fmt.Errorf("account has no rotation key")
	}
	// A restored account not moved yet is on its old server's domain, but
	// its identity may name this server already, on the domain a move the
	// directory took left it on when the account did not then arrive here:
	// the user's move is made from here all the same (restore_carry).
	row := account_hosted_get(user, account)
	domain, _ := account_data(row)["domain"].(string)
	if !plc_holds(last, rotation.Public, atproto_endpoint(domain)) && !(atproto_restoring(row) && (plc_holds(last, rotation.Public, atproto_endpoint(restore_recorded(row))) || restore_named_here(last, rotation.Public, domain) != "")) {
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
	if note != nil {
		operation, err := plc_cid(op)
		if err != nil {
			return err
		}
		if err := note(operation); err != nil {
			return err
		}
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
// head: the last operation the directory took from this server; with none
// known, it is owed, the key kept for it until it can be signed (plc_owe,
// plc_inherit). Each kept operation names the user and the account it is
// kept for, and one of another user's or account's is never replaced
// (plc_keep).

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
// is kept and sent later, and one whose key could not be read is owed
// (plc_owe). One the directory refused, or that could not be signed, is
// logged, as the account goes all the same; the error is a tombstone that
// could not be kept or owed, for the removal to be refused and tried again.
// Where confirmed is given, the content id of the operation a caller found
// last and this server's, the tombstone follows that alone: an identity whose
// last operation is another by now, as its old server may write one naming
// the same endpoint with the same key, is left as it is, and one not to be
// read is kept following it.
func plc_tombstone(ctx context.Context, user *User, account string, did string, endpoint string, confirmed string) error {
	defer plc_head_forget(did)
	rotation, err := keypair_read(user, account, key_rotation)
	if err != nil {
		info("Bluesky identity %s: tombstone owed until its key can be read: %v", did, err)
		if confirmed != "" {
			return plc_owe(user, account, did, "", "", []string{confirmed})
		}
		return plc_owe(user, account, did, "", endpoint, nil)
	}
	if rotation == nil {
		warn("Bluesky identity %s: not tombstoned, its account has no rotation key", did)
		return nil
	}
	op := map[string]any{"type": "plc_tombstone"}
	last, previous, _, status, unread := plc_read(ctx, did)
	switch {
	case unread == nil:
		if !plc_holds(last, rotation.Public, endpoint) || (confirmed != "" && previous != confirmed) {
			info("Bluesky identity %s is held elsewhere; left as it is", did)
			return nil
		}
		op["prev"] = previous
	case plc_absent(status):
		// The directory answered, with no identity to end.
		return nil
	case confirmed != "":
		op["prev"] = confirmed
	default:
		head := plc_head(did)
		if head == "" {
			// Neither the directory nor this server knows the operation to
			// chain to, so the tombstone is owed until it can be read
			// (plc_owe).
			info("Bluesky identity %s: tombstone owed until the directory can be read: %v", did, unread)
			return plc_owe(user, account, did, rotation.Public, endpoint, nil)
		}
		op["prev"] = head
	}
	if err := plc_sign(op, rotation.Private); err != nil {
		warn("Bluesky identity %s: tombstone not signed: %v", did, err)
		return nil
	}
	if unread != nil {
		info("Bluesky identity %s: tombstone kept for the directory: %v", did, unread)
		return plc_kept(plc_keep(user.UID, account, did, op, rotation.Public, endpoint), did)
	}
	status, body, sent := plc_send(ctx, did, op)
	if plc_transient(status, sent) {
		info("Bluesky identity %s: tombstone kept for the directory: %v", did, linked_failure(status, body))
		return plc_kept(plc_keep(user.UID, account, did, op, rotation.Public, endpoint), did)
	}
	if status < 200 || status > 299 {
		warn("Bluesky identity %s: the directory refused the tombstone: %v", did, linked_failure(status, body))
	}
	return nil
}

// plc_kept is what keeping an identity's operation (plc_keep) leaves a
// removal: nil once kept, and nil where another user's or account's
// operation waits on the identity, which this one would not replace; the
// error is a database that refused, for the removal to be tried again.
func plc_kept(err error, did string) error {
	if errors.Is(err, plc_others) {
		info("Bluesky identity %s: nothing kept for it, another account's operation waits on it", did)
		return nil
	}
	return err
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
// directory can be read (plc_owed). A user deleted meanwhile leaves it to the
// server (plc_inherit). rotation is the key's public half, or empty where it
// could not be read, when whatever key is kept is the one. The tombstone goes
// where the identity names endpoint with the key; after are the content ids
// of operations this server sent for the identity, and the tombstone goes too
// where one of them is still its last, whatever it names - with endpoint
// empty, there alone, for an identity another server may name the same
// endpoint of with the same key. The tombstone is keyed to the user and the
// account, and kept before the key is moved: none is owed where another
// user's or account's operation waits on the identity (plc_keep), and the key
// then goes with the account. The error is a key that could not be moved,
// for the removal to be refused and tried again.
func plc_owe(user *User, account string, did string, rotation string, endpoint string, after []string) error {
	owed := map[string]any{"type": "plc_tombstone"}
	if len(after) > 0 {
		owed["after"] = after
	}
	if err := plc_keep(user.UID, account, did, owed, rotation, endpoint); err != nil {
		return plc_kept(err, did)
	}
	db := db_user(user, "user")
	defer db.close()
	if err := db.exec_e("delete from keys where account=? and kind=?", did, key_rotation); err != nil {
		return err
	}
	return db.exec_e("update keys set account=? where account=? and kind=?", did, account, key_rotation)
}

// plc_inherit takes over the tombstones a user being deleted still owes
// (plc_owe): the rotation key of each, which goes with the user's database, is
// kept in the tombstone's own row of the server's networks database, which
// only the server reads, as it does the server's own keys there. It is kept
// there only from now, the user's own database holding it until then, and goes
// with the row once the tombstone is done with (plc_resend). The error is a
// database that refused, for the deletion to be tried again.
func plc_inherit(uid string) error {
	networks := networks_database()
	var owed []struct {
		Did       string `db:"did"`
		Operation string `db:"operation"`
		Rotation  string `db:"rotation"`
	}
	if err := networks.scans(&owed, "select did, operation, rotation from operations where case when json_valid(operation) then json_extract(operation, '$.user') end=?", uid); err != nil || len(owed) == 0 {
		return err
	}
	db := db_user(&User{UID: uid}, "user")
	defer db.close()
	for _, row := range owed {
		var op map[string]any
		if json.Unmarshal([]byte(row.Operation), &op) != nil || !plc_owing(op) {
			continue
		}
		var keys []keypair
		if err := db.scans(&keys, keypair_select+"account=? and kind=? and (public=? or ?='')", row.Did, key_rotation, row.Rotation, row.Rotation); err != nil && !keypairs_unusable(db, &User{UID: uid}, err) {
			return err
		}
		if len(keys) == 0 {
			continue
		}
		op["private"] = keys[0].Private
		if err := networks.exec_e("update operations set operation=?, rotation=? where did=? and operation=?", json_encode(op), keys[0].Public, row.Did, row.Operation); err != nil {
			return err
		}
	}
	return nil
}

// plc_owed sends an owed tombstone (plc_owe): chained to the identity's last
// operation and signed with the rotation key kept for it - in the user's
// database, or in the tombstone itself once the user is deleted (plc_inherit)
// - which goes with the tombstone. True once done with: sent, refused, the
// identity not this server's to end, or the key gone; false is a directory, or
// a key that could not be read, to try again. The user is taken by uid alone,
// since one suspended still owes what their account left. An identity another
// user or account here holds by now, as one restored here again after its
// tombstone was owed, is theirs, and not ended. The identity is this server's
// to end where it names the endpoint kept with the tombstone with the key, or
// where its last operation is still one of those the tombstone was owed
// after (plc_owe). The identity is judged by the key the private half signs as,
// whatever public half was kept beside it.
func plc_owed(ctx context.Context, did string, owed map[string]any, rotation string, endpoint string) bool {
	uid, _ := owed["user"].(string)
	if uid == "" {
		info("Bluesky identity %s: owed tombstone dropped, it names no user", did)
		return true
	}
	user := &User{UID: uid}
	// forget removes the key kept for the tombstone, and says whether the
	// tombstone is done with: a user deleted has no key to remove, and one
	// whose database refuses the write is tried again later.
	forget := func() bool {
		db := db_user(user, "user")
		if db == nil || db.absent {
			return true
		}
		defer db.close()
		if err := db.exec_e("delete from keys where account=? and kind=?", did, key_rotation); err != nil {
			warn("Bluesky identity %s: the key kept for its owed tombstone not removed: %v", did, err)
			return false
		}
		return true
	}
	account, _ := owed["account"].(string)
	if held, err := networks_database().exists("select 1 from identities where did=? and (user!=? or account!=?)", did, uid, account); err != nil {
		return false
	} else if held {
		info("Bluesky identity %s: owed tombstone dropped, another account here holds the identity", did)
		return forget()
	}
	private, _ := owed["private"].(string)
	if private == "" {
		// A user deleted has no database to read again.
		key, err := keypair_read(user, did, key_rotation)
		if err != nil && !user_absent(uid) {
			return false
		}
		if key == nil || rotation != "" && key.Public != rotation {
			info("Bluesky identity %s: owed tombstone dropped, its rotation key is gone", did)
			return true
		}
		private = key.Private
	}
	rotation = key_p256_did(private)
	last, previous, _, status, err := plc_read(ctx, did)
	if err != nil {
		if !plc_absent(status) {
			return false
		}
		info("Bluesky identity %s: owed tombstone dropped, the identity is not to be read: %v", did, err)
		return forget()
	}
	named := endpoint != "" && plc_holds(last, rotation, endpoint)
	// The list plc_owe keeps, as the operation's JSON reads back.
	after, _ := owed["after"].([]any)
	ours := previous != "" && slices.Contains(after, any(previous)) && slices.Contains(object_strings(last["rotationKeys"]), rotation)
	if !named && !ours {
		info("Bluesky identity %s: owed tombstone dropped, the identity is held elsewhere", did)
		return forget()
	}
	op := map[string]any{"type": "plc_tombstone", "prev": previous}
	if err := plc_sign(op, private); err != nil {
		warn("Bluesky identity %s: owed tombstone not signed: %v", did, err)
		return forget()
	}
	status, body, sent := plc_send(ctx, did, op)
	if plc_transient(status, sent) {
		return false
	}
	if status < 200 || status > 299 {
		info("Bluesky identity %s: owed tombstone refused: %v", did, linked_failure(status, body))
	}
	return forget()
}

// plc_others refuses to keep an operation for an identity that another
// user's or account's kept operation waits on (plc_keep).
var plc_others = errors.New("another account's operation is kept for the identity")

// plc_keep keeps an operation for plc_resend, with the server's rotation key
// and the endpoint the identity must still name for it to go, naming the user
// and the account it is kept for. It replaces the identity's kept operation
// only where that names the same user, and the same account where it names
// one: one of another user's or account's, or one from before operations
// named theirs, is never replaced, and plc_others says so, as an account
// restored with another's identifier would otherwise replace the tombstone
// or key of the account that holds it.
func plc_keep(user string, account string, did string, op map[string]any, rotation string, endpoint string) error {
	kept := map[string]any{}
	for key, value := range op {
		kept[key] = value
	}
	kept["user"], kept["account"] = user, account
	result, err := networks_database().internal.Exec("insert into operations (did, operation, rotation, endpoint, attempts, next, created) values (?, ?, ?, ?, 0, ?, ?) on conflict(did) do update set operation=excluded.operation, rotation=excluded.rotation, endpoint=excluded.endpoint, attempts=0, next=excluded.next where case when json_valid(operations.operation) then coalesce(json_extract(operations.operation, '$.user'), '')=? and coalesce(json_extract(operations.operation, '$.account'), ?)=? else 1 end", did, json_encode(kept), rotation, endpoint, now()+plc_backoff(0), now(), user, account, account)
	if err != nil {
		return err
	}
	if changed, _ := result.RowsAffected(); changed == 0 {
		return plc_others
	}
	return nil
}

// plc_claim drops the operations kept for an identity that name another user,
// or another account of the user's, than the account that now holds it here
// (atproto_register): a tombstone owed by an account that held the identity
// before it was restored here again would end it under its holder, and one
// kept by an account whose bundle named the identity would keep its holder's
// own operations from being kept (plc_keep). The key an owed tombstone keeps
// in its user's database (plc_owe) goes with it. A row naming no user, kept
// before operations named theirs, is left to plc_resend, which checks it
// against the identity before it goes.
func plc_claim(did string, user *User, account string) {
	networks := networks_database()
	var kept []struct {
		Operation string `db:"operation"`
	}
	if err := networks.scans(&kept, "select operation from operations where did=? and json_valid(operation) and coalesce(json_extract(operation, '$.user'), '')!='' and (json_extract(operation, '$.user')!=? or coalesce(json_extract(operation, '$.account'), ?)!=?)", did, user.UID, account, account); err != nil {
		warn("Bluesky identity %s: the operations other accounts keep for it not read: %v", did, err)
		return
	}
	for _, row := range kept {
		var op map[string]any
		if json.Unmarshal([]byte(row.Operation), &op) != nil {
			continue
		}
		if err := networks.exec_e("delete from operations where did=? and operation=?", did, row.Operation); err != nil {
			warn("Bluesky identity %s: another account's kept operation not dropped: %v", did, err)
			continue
		}
		info("Bluesky identity %s: another account's kept operation dropped, the identity held here by an account of user %s", did, user.UID)
		owner, _ := op["user"].(string)
		if private, _ := op["private"].(string); plc_owing(op) && private == "" && !user_absent(owner) {
			if db := db_user(&User{UID: owner}, "user"); db != nil {
				if err := db.exec_e("delete from keys where account=? and kind=?", did, key_rotation); err != nil {
					warn("Bluesky identity %s: the key user %s kept for its tombstone not removed: %v", did, owner, err)
				}
				db.close()
			}
		}
	}
}

// plc_owing says whether a kept operation is an owed tombstone (plc_owe): one
// not signed yet, whose key is kept for it.
func plc_owing(op map[string]any) bool {
	_, signed := op["sig"]
	return op["type"] == "plc_tombstone" && !signed
}

// plc_signed is a kept operation as the directory takes it, without the user
// and the account it was kept for (plc_keep).
func plc_signed(op map[string]any) map[string]any {
	signed := map[string]any{}
	for key, value := range op {
		if key != "user" && key != "account" {
			signed[key] = value
		}
	}
	return signed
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
// A signing key whose naming the directory may have taken is settled the same
// way (atproto_key_resend), and an owed tombstone signed once the identity can
// be read (plc_owed). Run by atproto_manager. Each row is put off before it
// is handled, and handled under a guard of its own, so one whose handling
// fails or panics (a user's database that refuses a write) backs off as one
// not done yet does, rather than staying first and holding back every other
// user's operations.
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
		attempts := row_int(row, "attempts") + 1
		if err := db.exec_e("update operations set attempts=?, next=? where did=? and operation=?", attempts, now()+plc_backoff(attempts), did, text); err != nil {
			warn("Bluesky identity %s: kept operation not put off, the pass ends: %v", did, err)
			return
		}
		var op map[string]any
		if json.Unmarshal([]byte(text), &op) != nil {
			db.exec_bg("identity resend", "delete from operations where did=? and operation=?", did, text)
			continue
		}
		done := false
		guard("Bluesky identity resend of "+did, nil, func() {
			switch {
			case op["type"] == "plc_restore":
				// A restored account's move kept by an earlier version,
				// which tried it again here: moves are the user's to make
				// now (restore_carry), and the account it names stays
				// inactive until they do.
				info("Bluesky identity %s: a restored account's move kept from before is dropped; the account waits for its user to move it", did)
				done = true
			case op["type"] == "plc_key":
				done = atproto_key_resend(ctx, op)
			case plc_owing(op):
				done = plc_owed(ctx, did, op, row_string(row, "rotation"), row_string(row, "endpoint"))
			default:
				done = plc_deliver(ctx, did, plc_signed(op), row_string(row, "rotation"), row_string(row, "endpoint"))
			}
		})
		if done {
			db.exec_bg("identity resend", "delete from operations where did=? and operation=?", did, text)
		}
	}
}

// plc_deliver sends one kept operation, and says whether it is done with: sent,
// refused, or no longer the identity's to have. False is a directory that
// could not be read or reached, to try again.
func plc_deliver(ctx context.Context, did string, op map[string]any, rotation string, endpoint string) bool {
	last, current, _, status, err := plc_read(ctx, did)
	if err != nil {
		if !plc_absent(status) {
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
