// Mochi server: Database
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/jmoiron/sqlx"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/ncruces/go-sqlite3"
	sqlitedrv "github.com/ncruces/go-sqlite3/driver"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// MigrationAbort, raised by mochi.db.abort(), stops a database_upgrade without
// advancing the schema version, so the same step retries on the next request.
// For a migration blocked on something transient, not for a coding error.
type MigrationAbort struct {
	Reason string
}

func (e *MigrationAbort) Error() string { return "migration aborted: " + e.Reason }

// mochi.db.abort(reason) -> never returns: Abort the running database_upgrade
// without advancing the schema version, so the same migration step retries on
// the next request. For a transient precondition, not a coding error.
func api_db_abort(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	reason := ""
	if len(args) > 0 {
		reason, _ = sl.AsString(args[0])
	}
	return nil, &MigrationAbort{Reason: reason}
}

// DB carries two connection pools per SQLite file. internal has no authoriser
// and serves server-trusted queries; starlark carries the authoriser that
// denies ATTACH/DETACH/PRAGMA/triggers/vtables and runs only app-supplied SQL.
type DB struct {
	key      string
	path     string
	internal *sqlx.DB
	starlark *sqlx.DB
	user     *User
	app      *App
	// absent marks a handle on the storage of a uid with no account
	// (db_absent), whose pools refuse every connection and whose writes go
	// nowhere. Set when the handle is made, never changed.
	absent bool
	// versioned is set once this process has brought a file that keeps its own
	// version to its last step (db_upgrade_file): a per-user database,
	// encryption.db, an app's app.db. Gated on this rather than db_open_work's
	// `reused`, so a handle first cached by a raw db_open is still brought up to
	// date. Set under lock(path); read without it on the fast path, so atomic.
	versioned atomic.Bool
	// retry is when a handle whose steps failed may try them again, so a file
	// that cannot be brought up to date is not tried on every open. Guarded by
	// lock(path).
	retry int64
	// ready is set once db_app has finished database_create/upgrade on this
	// handle, and schema is the app schema it brought the file to; the reused
	// fast-path requires both, so a concurrent opener waits rather than querying
	// a schema that does not exist yet (#227), and a development app whose
	// reloaded manifest raised its schema is migrated on its next open rather
	// than at the next restart. Guarded by databases_lock.
	ready  bool
	schema int
	// closed is the unix timestamp when this handle was last marked
	// idle, or 0 while in use. Always read and written under
	// databases_lock - same primitive that guards the cache map this
	// DB lives in, so no new synchronisation primitive is introduced.
	closed int64
	// holders counts the opens of this handle not yet matched by a close().
	// counted marks a per-user file (db_count), which is idle only once
	// holders reaches zero: a caller keeping a user's handle (a linked
	// session, an export) is never closed under, and the WAL and integrity
	// watchdogs, which pass over idle handles, keep watching it. Other
	// handles keep the rule of the last close, since mochi.db's builtins look
	// theirs up per call. Both guarded by databases_lock.
	holders int64
	counted bool

	// statement_cache holds prepared statements for the internal pool, keyed
	// by SQL text, populated lazily by prepared(). Guarded by statement_lock.
	// Closed on eviction (stmts_close). statement_generation counts the times
	// the cache was emptied, so a statement prepared before one is not cached
	// after it.
	statement_lock       sync.Mutex
	statement_cache      map[string]*sqlx.Stmt
	statement_generation uint64
}

const (
	schema_version = 72
)

// peer_records_schema is the current shape of peers.db's records table, shared
// by db_create and the test harness as health_schema is. db_upgrade_71 must not
// use it: it adds its column to the shape earlier installs laid.
const peer_records_schema = "create table if not exists records ( id text not null primary key, record blob not null, sequence integer not null, updated integer not null, expires integer not null default 0 )"

// withdrawals_schema is the current shape of directory.db's withdrawals
// table, shared by db_create and the test harness as health_schema is.
// db_upgrade_46 must not use it: it lays the shape schema 46 shipped.
const withdrawals_schema = "create table if not exists withdrawals ( entity text not null primary key, time integer not null )"

// health_schema is the current shape of queue.db's health table, shared by
// db_create and the test harness so the two cannot drift. db_upgrade_2 must NOT
// use it: it reproduces the shape schema 2 shipped, later columns added by
// later steps.
const health_schema = "create table if not exists health ( recipient text not null primary key, failures integer not null default 0, denials integer not null default 0, success integer not null default 0, since integer not null default 0, suspended integer not null default 0, probed integer not null default 0, evicted integer not null default 0 )"

// delivered_schema and delivered_index are the current shape of queue.db's
// delivered table, shared by db_create and the test harness as health_schema
// is. db_upgrade_23 must not use them: it lays the shape schema 23 shipped.
const (
	delivered_schema = "create table if not exists delivered ( stem text not null, peer text not null, created integer not null, primary key ( stem, peer ) )"
	delivered_index  = "create index if not exists delivered_created on delivered ( created )"
)

// db_connections caps the internal pool of the databases that take bursts of
// concurrent writes. Without a cap every waiting writer opens a connection of
// its own, and thousands of them retrying the write lock starve one another:
// 10,500 concurrent queue.db inserts took 158 s and 86% failed with "database
// is locked" after the 60 s busy timeout, where a handful of connections land
// all of them in under a second. A capped pool queues the waiters in
// database/sql instead, so nothing may hold one of these connections while it
// makes another call on the same pool. Reads share the cap, so it leaves room
// for the queue's own scans beside a burst of writes.
var db_connections = map[string]int{
	"db/queue.db": 8,
}

var (
	databases      = map[string]*DB{}
	databases_lock sync.Mutex

	api_db = sls.FromStringDict(sl.String("mochi.db"), sl.StringDict{
		"abort":       sl.NewBuiltin("mochi.db.abort", api_db_abort),
		"commit":      api_commit,
		"execute":     sl.NewBuiltin("mochi.db.execute", api_db_query),
		"exists":      sl.NewBuiltin("mochi.db.exists", api_db_query),
		"row":         sl.NewBuiltin("mochi.db.row", api_db_query),
		"rows":        sl.NewBuiltin("mochi.db.rows", api_db_query),
		"indexes":     sl.NewBuiltin("mochi.db.indexes", api_db_indexes),
		"table":       sl.NewBuiltin("mochi.db.table", api_db_table),
		"tables":      sl.NewBuiltin("mochi.db.tables", api_db_tables),
		"transaction": sl.NewBuiltin("mochi.db.transaction", api_db_transaction),
	})
)

// db_setup_conn runs the per-connection PRAGMAs that configure WAL,
// foreign keys, and the per-DB size cap. It runs on every fresh
// connection in either pool, before any query.
func db_setup_conn(c *sqlite3.Conn) error {
	// auto_vacuum must be set before journal_mode=WAL and before any table exists,
	// or it silently stays NONE. Fresh databases are then incremental from birth;
	// existing ones convert lazily in DB.vacuum. See claude/plans/vacuum.md.
	//
	// Only on a database with no pages yet. On one already laid the pragma
	// rewrites the header in a write transaction of its own, so every new
	// connection committed a write: it waited for the write lock behind every
	// writer, and a deferred transaction on another connection that had read
	// before it could no longer write ("database is locked").
	empty, err := db_setup_empty(c)
	if err != nil {
		return err
	}
	if empty {
		if err := c.Exec("PRAGMA auto_vacuum=INCREMENTAL"); err != nil {
			return err
		}
	}
	if err := c.Exec("PRAGMA journal_mode=WAL"); err != nil {
		return err
	}
	if err := c.Exec("PRAGMA foreign_keys=ON"); err != nil {
		return err
	}
	return c.Exec(fmt.Sprintf("PRAGMA max_page_count = %d", db_page_count_maximum))
}

// db_setup_empty reports whether a connection's database has no pages yet: a
// file just made, which nothing has laid a table in.
func db_setup_empty(c *sqlite3.Conn) (bool, error) {
	statement, _, err := c.Prepare("PRAGMA page_count")
	if err != nil {
		return false, err
	}
	defer statement.Close()
	if !statement.Step() {
		return false, statement.Err()
	}
	return statement.ColumnInt64(0) == 0, nil
}

// db_setup_conn_starlark wraps db_setup_conn and additionally installs
// the Starlark-pool authoriser, which blocks any operation an
// untrusted app shouldn't perform on its own DB.
func db_setup_conn_starlark(c *sqlite3.Conn) error {
	if err := db_setup_conn(c); err != nil {
		return err
	}
	return c.SetAuthorizer(db_authorise_starlark)
}

// db_authorise_starlark denies what an app must not do on its own database.
// PRAGMA only with an argument - bare reads must pass for the driver's `PRAGMA
// query_only`, and pragma_* vtables carry their target as one. ANALYZE needs
// its own case because the string check misses it; VACUUM attaches, so
// AUTH_ATTACH already covers it.
func db_authorise_starlark(action sqlite3.AuthorizerActionCode, _, name4th, _, _ string) sqlite3.AuthorizerReturnCode {
	switch action {
	case sqlite3.AUTH_ATTACH, sqlite3.AUTH_DETACH,
		sqlite3.AUTH_ANALYZE,
		sqlite3.AUTH_CREATE_TRIGGER, sqlite3.AUTH_CREATE_TEMP_TRIGGER,
		sqlite3.AUTH_DROP_TRIGGER, sqlite3.AUTH_DROP_TEMP_TRIGGER,
		sqlite3.AUTH_CREATE_VTABLE, sqlite3.AUTH_DROP_VTABLE:
		return sqlite3.AUTH_DENY
	case sqlite3.AUTH_PRAGMA:
		// For PRAGMA, name4th is the pragma's argument (empty string
		// when no argument — i.e. a read query). Allow reads, deny
		// writes/calls-with-args. The connector's `PRAGMA query_only`
		// check has no argument and so survives this rule.
		if name4th != "" {
			return sqlite3.AUTH_DENY
		}
	}
	return sqlite3.AUTH_OK
}

// db_setup_conn_lifecycle configures the connection that runs an app's database
// lifecycle functions: the Starlark rules plus `pragma user_version` (the
// server stamps the schema version in the same transaction) and read-only
// table_info / index_list, which must run here to see this transaction's
// uncommitted DDL.
func db_setup_conn_lifecycle(c *sqlite3.Conn) error {
	if err := db_setup_conn(c); err != nil {
		return err
	}
	return c.SetAuthorizer(db_authorise_lifecycle)
}

func db_authorise_lifecycle(action sqlite3.AuthorizerActionCode, name3rd, name4th, schema, inner string) sqlite3.AuthorizerReturnCode {
	if action == sqlite3.AUTH_PRAGMA {
		switch strings.ToLower(name3rd) {
		case "user_version", "table_info", "index_list":
			return sqlite3.AUTH_OK
		}
	}
	return db_authorise_starlark(action, name3rd, name4th, schema, inner)
}

// db_create lays the server-wide databases as a new install has them: all of
// them, or only those named - a transient or rebuilt database found missing at
// startup, laid fresh while the others keep the schema their install reached.
// Laying every database over an older install would meet tables db_create
// knows newer shapes of before db_upgrade had changed them.
func db_create(names ...string) {
	db_migrating.Add(1)
	defer db_migrating.Add(-1)
	lay := func(name string) bool {
		return len(names) == 0 || slices.Contains(names, name)
	}
	if len(names) == 0 {
		info("Creating new database")
	} else {
		info("Laying missing databases: %s", strings.Join(names, ", "))
	}

	if lay("settings") {
		// Settings
		settings := db_open("db/settings.db")
		settings.exec("create table if not exists settings ( name text not null primary key, value text not null )")
		settings.exec("insert or ignore into settings ( name, value ) values ( 'schema', ? )", schema_version)

		// Documents: operator-customisable Markdown for server rules / terms / privacy.
		// Bundled defaults live in core/server/documents/ (embedded); this table
		// holds only operator overrides keyed by (name, language).
		settings.exec("create table if not exists documents ( name text not null, language text not null, body text not null, updated integer not null, primary key ( name, language ) )")
	}

	if lay("users") {
		// Users. `uid` is the globally-stable identifier used everywhere — for
		// replication, cross-host data references, FK joins, and the on-disk
		// `users/<uid>/` data directory. Callers supply the uid via the Go
		// uid() helper at INSERT time; no triggers.
		users := db_open("db/users.db")
		users.exec("create table if not exists users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', restore_source text not null default '', restore_passkeys integer not null default 0, purge integer not null default 0, suspended integer not null default 0)")
		users.exec("create unique index if not exists users_username on users (username)")

		// Services the user must re-link after a server move (restore). Populated
		// at restore time from the bundle's linked.json; rows clear as the user
		// re-links each on the destination. Drives the post-restore banner.
		users.exec("create table if not exists relinks (user text not null references users(uid) on delete cascade, service text not null, identifier text not null default '', linked integer not null default 0, primary key (user, service))")

		// Passkey credential definitions and sign count. Sign count is WebAuthn
		// replay-prevention state and lives here so it survives sessions.db
		// corruption. Only the cosmetic last-used timestamp lives in sessions.db.
		users.exec("create table if not exists credentials (id blob primary key, user text not null references users(uid) on delete cascade, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
		users.exec("create index if not exists credentials_user on credentials(user)")

		// Recovery codes
		users.exec("create table if not exists recovery (id integer primary key, user text not null references users(uid) on delete cascade, hash text not null, created integer not null)")
		users.exec("create index if not exists recovery_user on recovery(user)")

		// TOTP secrets. pending holds a secret from an unproven enrolment, kept
		// separate from secret so starting an enrolment cannot disturb the
		// authenticator the user is currently logging in with.
		users.exec("create table if not exists totp (user text primary key references users(uid) on delete cascade, secret text not null, verified integer not null default 0, pending text not null default '', used integer not null default 0, created integer not null)")

		// OAuth identity definitions (Google, GitHub, Microsoft, Facebook, X).
		// Last-used timestamp lives in sessions.db.verifications so this cold
		// reference store doesn't take a write on every OAuth login.
		users.exec("create table if not exists oauth (id integer primary key, user text not null references users(uid) on delete cascade, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
		users.exec("create index if not exists oauth_user on oauth(user)")

		// API token definitions. Hot per-request "used" timestamp lives in
		// sessions.db.accesses; here we keep just the definition so token loss
		// doesn't follow sessions.db corruption.
		users.exec("create table if not exists tokens (hash text primary key not null, user text not null references users(uid) on delete cascade, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
		users.exec("create index if not exists tokens_refresh on tokens(refresh)")
		users.exec("create index if not exists tokens_user on tokens(user)")
		users.exec("create index if not exists tokens_password on tokens(password)")
		users.exec("create index if not exists tokens_app on tokens(app)")
		users.exec("create index if not exists tokens_expires on tokens(expires)")

		// Handles: the names behind hosted accounts on other networks, one
		// namespace per domain (handles.go). Here beside users and entities because
		// discovery requests resolve them with no user signed in.
		users.exec("create table if not exists handles (domain text not null, name text not null, user text not null references users(uid) on delete cascade, parent text not null default '', kind text not null default 'handle', created integer not null, primary key (domain, name))")
		users.exec("create index if not exists handles_user on handles(user)")

		// Entities
		users.exec("create table if not exists entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
		users.exec("create index if not exists entities_fingerprint on entities(fingerprint)")
		users.exec("create index if not exists entities_user on entities(user)")
		users.exec("create index if not exists entities_parent on entities(parent)")
		users.exec("create index if not exists entities_class on entities(class)")
		users.exec("create index if not exists entities_name on entities(name)")
		users.exec("create index if not exists entities_privacy on entities(privacy)")
		users.exec("create index if not exists entities_published on entities(published)")
	}

	if lay("sessions") {
		// Sessions (login codes and sessions - transient auth data)
		sessions := db_open("db/sessions.db")
		sessions.exec("create table if not exists codes ( code text not null, username text not null, expires integer not null, primary key ( code, username ) )")
		sessions.exec("create index if not exists codes_expires on codes( expires )")
		sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
		sessions.exec("create unique index if not exists sessions_code on sessions(code)")
		sessions.exec("create index if not exists sessions_expires on sessions(expires)")
		sessions.exec("create index if not exists sessions_user on sessions(user)")

		// WebAuthn ceremony sessions (temporary)
		sessions.exec("create table if not exists ceremonies (id text primary key, type text not null, user text not null default '', challenge blob not null, data text not null default '', expires integer not null)")
		sessions.exec("create index if not exists ceremonies_expires on ceremonies(expires)")

		// Partial authentication sessions (for MFA)
		sessions.exec("create table if not exists partial (id text primary key, user text not null, completed text not null default '', remaining text not null, expires integer not null)")
		sessions.exec("create index if not exists partial_expires on partial(expires)")

		// Step-up re-authentication proofs: short-lived single-use tokens
		// earned by re-verifying the user's login factor(s) before a
		// sensitive action. methods is the accrued set of factors verified.
		sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
		sessions.exec("create index if not exists reauthentication_expires on reauthentication(expires)")

		// The run of wrong guesses at each account's guessable factors, from
		// every address together (ratelimit.go).
		sessions.exec("create table if not exists failures (user text primary key, count integer not null default 0, updated integer not null)")
		sessions.exec("create index if not exists failures_updated on failures(updated)")

		// The run of wrong authenticator codes made after another factor, which
		// that factor does not clear, and the lock it trips (ratelimit.go).
		sessions.exec("create table if not exists lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")
		sessions.exec("create index if not exists lockouts_updated on lockouts(updated)")

		// Why a restore failed, kept a few minutes under its upload's session so
		// the waiting page can say after the account is gone (auth_restore.go).
		sessions.exec("create table if not exists restores (session text primary key, reason text not null, expires integer not null)")
		sessions.exec("create index if not exists restores_expires on restores(expires)")

		// Last-login timestamps (kept here, not in users.db, so the cold reference
		// store doesn't take a write on every login)
		sessions.exec("create table if not exists logins (user text primary key, last integer not null)")

		// The moment a user's last connection ended (presence.go).
		sessions.exec("create table if not exists seen (user text primary key, time integer not null)")

		// Per-request token access timestamps. Split out of users.db.tokens so the
		// every-request "used" write doesn't land on the cold reference store, but
		// the token definitions themselves stay in users.db so token loss doesn't
		// follow sessions.db corruption. `user` duplicated here for cascade.
		sessions.exec("create table if not exists accesses (hash text primary key not null, user text not null, used integer not null default 0)")
		sessions.exec("create index if not exists accesses_user on accesses(user)")

		// Cosmetic last-used timestamp per passkey. Sign count (replay-prevention
		// state) stays in users.db.credentials; only the cosmetic stat lives here.
		sessions.exec("create table if not exists passkeys (credential blob primary key, user text not null, last integer not null default 0)")
		sessions.exec("create index if not exists passkeys_user on passkeys(user)")

		// OAuth verification state (last time each linked identity was used to log
		// in). Split from users.db.oauth so per-login writes don't land on the cold
		// reference store. `oauth` references users.db.oauth(id); `user` duplicated
		// here for cascade.
		sessions.exec("create table if not exists verifications (oauth integer primary key, user text not null, last integer not null default 0)")
		sessions.exec("create index if not exists verifications_user on verifications(user)")
	}

	if lay("directory") {
		// Directory. One row per (entity, peer): one host's listing of one entity,
		// asserted by that host alone, and self-verifying - `signature` is the
		// entity's ed25519 signature over the whole row, peer included.
		directory := db_open("db/directory.db")
		directory.exec(entries_schema)
		directory.exec("create index if not exists entries_name on entries( name )")
		directory.exec("create index if not exists entries_class on entries( class )")
		directory.exec("create index if not exists entries_fingerprint on entries( fingerprint )")
		directory.exec("create index if not exists entries_peer on entries( peer )")
		directory.exec("create index if not exists entries_seen on entries( seen )")
		directory.exec("create index if not exists entries_created on entries( created )")
		// A sync answer's order (directory_sync_answer).
		directory.exec("create index if not exists entries_received on entries( received, entity, peer )")
		// This host's withdrawals of its own rows, each kept until it goes out
		// (entry_delete_self).
		directory.exec(withdrawals_schema)
		// The withdrawals received from other hosts (entry_withdrawn).
		directory.exec(tombstones_schema)
		directory.exec("create index if not exists tombstones_time on tombstones( time )")
		directory.exec("create index if not exists tombstones_received on tombstones( received, entity, peer )")
		// A peer's withdrawals counted against its bound (entry_withdrawn).
		directory.exec("create index if not exists tombstones_peer on tombstones( peer )")
		// The withdrawals of rows this node never listed, counted against
		// their bound and given up oldest first (entry_withdrawn).
		directory.exec("create index if not exists tombstones_unlisted on tombstones( received ) where listed=0")
		// How far this node has read each peer's sync answers.
		directory.exec(cursors_schema)
	}

	if lay("peers") {
		// Peers
		peers := db_open("db/peers.db")
		peers.exec("create table if not exists peers ( id text not null, address text not null, updated integer not null, success integer not null default 0, failure integer not null default 0, primary key ( id, address ) )")
		// Claimed display names per peer with their verification verdict
		peers.exec("create table if not exists names ( id text not null, name text not null, updated integer not null, primary key ( id, name ) )")
		// Latest signed peer record per peer: self-certifying addresses
		peers.exec(peer_records_schema)
	}

	if lay("networks") {
		// What every network keeps that is looked up across users, the
		// queues, and the server's own state: delivery to other servers'
		// inboxes, the hosts reached and the owner's domain blocks; the
		// Matrix engine's rooms, keys and queues; the XMPP engine's uploads
		// and rooms. Each user's own is in their networks.db.
		networks := db_open("db/networks.db")
		networks_create(networks)
		federation_create(networks)
		xmpp_tables(networks)
	}

	if lay("world") {
		// The worlds other servers announce (world.go)
		world_create(db_open("db/world.db"))
	}

	if lay("queue") {
		// Message queue with reliability tracking
		queue := db_open("db/queue.db")
		// Outgoing message queue
		queue.exec("create table if not exists queue ( id text primary key, type text not null default 'direct', target text not null, from_entity text not null, to_entity text not null, service text not null, event text not null, from_app text not null default '', from_services text not null default '', content blob not null default '', data blob not null default '', file text not null default '', expires integer not null default 0, status text not null default 'pending', attempts integer not null default 0, next_retry integer not null, last_error text not null default '', created integer not null, priority integer not null default 20, claimed integer not null default 0, sequence integer not null default 0 )")
		// (status, priority, next_retry) covers both queue_select queries. Without the
		// priority column the main query sorts the whole ready set and the bulk query
		// scans it.
		queue.exec("create index if not exists queue_status_priority_retry on queue (status, priority, next_retry)")
		queue.exec("create index if not exists queue_target on queue (target)")
		queue.exec("create index if not exists queue_status_target_priority_retry on queue (status, target, priority desc, next_retry)")
		// The hourly cleanup reads aged rows a page at a time along it.
		queue.exec("create index if not exists queue_created on queue (created)")
		// The rows that can hold the rows of their stream behind them
		// (queue_holds), by stream, target and place: a row waits behind an
		// earlier one along it (queue_earlier). Its condition names
		// queue_order_attempts.
		queue.exec("create index if not exists queue_holders on queue (from_entity, to_entity, service, priority, target, sequence) where type='direct' and status in ('pending', 'sending') and attempts<7")
		// The rows no host is yet known for, by recipient, covering the lookup
		// of those a directory row for the recipient makes due
		// (queue_check_entity).
		queue.exec("create index if not exists queue_unrouted on queue (to_entity, status, next_retry) where target=''")
		// journal_inflight bridges send->ack for the per-peer journal delivery
		// cursor (#28): one row per shipped journal op, resolved when the
		// transport ACK lands so journal_delivery can advance. Co-located with
		// the ack delete so the resolve is a same-DB lookup.
		queue.exec("create table if not exists journal_inflight (id text primary key, user text not null, peer text not null, stream text not null, sequence integer not null, created integer not null)")
		// Per-recipient delivery health: failure memory per recipient entity, rows
		// only where there is a failure history. `evicted` stamps the drop-subscriber
		// dispatch; only a stamped row is residue the cleanup sweep may delete.
		queue.exec(health_schema)
		queue.exec(`create table if not exists pushes ( id text primary key, user text not null,
			account text not null, app text not null default '', category text not null default '',
			object text not null default '', title text not null default '', body text not null default '',
			link text not null default '', event text not null default '', attempts integer not null default 0,
			next_retry integer not null, created integer not null )`)
		queue.exec("create index if not exists pushes_next_retry on pushes(next_retry)")
		// The peers a message spread over several routes was delivered to, by the
		// message's stem, so it is not queued for one of them again
		// (delivered_pairs); reaped by age.
		queue.exec(delivered_schema)
		queue.exec(delivered_index)
	}

	if lay("domains") {
		// Domains
		domains := db_open("db/domains.db")
		domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null, automatic integer not null default 0)")
		// The registrable domains of the domains an administrator deleted,
		// under which automatic HTTPS sets up no name until one is
		// registered by hand.
		domains.exec("create table if not exists refusals (domain text not null primary key, created integer not null)")
		domains.exec("create table if not exists routes (domain text not null, path text not null default '', method text not null default 'app', target text not null, context text not null default '', owner text not null default '', priority integer not null default 0, enabled integer not null default 1, created integer not null, updated integer not null, primary key (domain, path), foreign key (domain) references domains(domain) on delete cascade)")
		domains.exec("create index if not exists routes_domain on routes(domain)")
		domains.exec("create table if not exists delegations (id integer primary key, domain text not null, path text not null, owner text not null, created integer not null, updated integer not null, unique(domain, path, owner), foreign key (domain) references domains(domain) on delete cascade)")
		domains.exec("create index if not exists delegations_domain on delegations(domain)")
		domains.exec("create index if not exists delegations_owner on delegations(owner)")
	}

	if lay("apps") {
		// Apps (for multi-version and user-configurable routing)
		apps_create(db_apps())
	}

	if lay("schedule") {
		// Scheduled events
		schedule := db_open("db/schedule.db")
		schedule.exec("create table if not exists schedule (id integer primary key autoincrement, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0, claimed int not null default 0)")
		schedule.exec("create index if not exists schedule_due on schedule(due)")
		schedule.exec("create index if not exists schedule_app_event on schedule(app, event)")
		schedule.exec("create index if not exists schedule_ready on schedule(max(due, claimed))")
	}

	if lay("external") {
		// External-data caches (Wikidata qid labels + searches)
		external := db_open("db/external.db")
		external.exec("create table if not exists qids (qid text not null, lang text not null, label text not null, fetched integer not null, primary key (qid, lang))")
		external.exec("create table if not exists qid_searches (query text not null, lang text not null, results text not null, fetched integer not null, primary key (query, lang))")
	}
}

// db_apps opens apps.db, whose tables apps_create lays.
func db_apps() *DB {
	return db_open("db/apps.db")
}

// apps_create lays apps.db, for db_create: the system-wide bindings of
// classes, services and paths to apps, the version each app runs and the one
// each track follows, the track each app's publisher names its default with
// that track's version, and when each app was installed.
func apps_create(db *DB) {
	db.exec("create table if not exists classes (class text not null primary key, app text not null)")
	db.exec("create table if not exists services (service text not null primary key, app text not null)")
	db.exec("create table if not exists paths (path text not null primary key, app text not null)")
	db.exec("create table if not exists versions (app text not null primary key, version text, track text)")
	db.exec("create table if not exists tracks (app text not null, track text not null, version text not null, primary key (app, track))")
	db.exec("create table if not exists published (app text not null primary key, track text not null default '', version text not null default '')")
	db.exec("create table if not exists apps (app text not null primary key, installed integer not null)")
	db.exec("create table if not exists entities (app text not null primary key)")
}

// db_user opens a database in the user's directory, brought to its current
// version (db_user_steps).
//
// Each open is matched by a close() when the caller is done, so db_manager
// can close the file a minute after its last holder lets go; a caller that
// keeps the handle beyond its own call marks the open `// handle-ok: <reason>`
// and holds the file open until the process ends, as every caller once did.
// A caller making one call at once uses db_user_brief.
func db_user(u *User, name string) *DB {
	return db_user_file(u, name, db_user_steps[name])
}

// db_user_file is db_user with the file's steps given, for a step of one
// per-user file that opens another, which db_user_steps cannot name without
// referring to itself.
func db_user_file(u *User, name string, steps []func(*DB) error) *DB {
	path := fmt.Sprintf("users/%s/%s.db", u.UID, name)
	db := db_open(path)
	if db == nil {
		return nil
	}
	// Bind under databases_lock via db_bind: these fields live on the shared
	// cached handle, so assigning them directly races any concurrent opener.
	db_bind(db, u, nil)
	db_count(db)
	db_upgrade_file(db, path, steps)
	return db
}

// db_user_brief is db_user for one call made at once, as in
// db_user_brief(u, "user").exec(...): the open is released before the handle
// is returned. A holder elsewhere keeps the file open; with none, db_manager
// closes it no sooner than a minute later, and a query already started when
// it does still finishes.
func db_user_brief(u *User, name string) *DB {
	db := db_user(u, name)
	db.close()
	return db
}

// db_count marks a per-user file's handle as counted, by its caller who has
// just opened it and so holds it: in use, though a close by an opener before
// the mark, under the old rule, set it idle.
func db_count(db *DB) {
	databases_lock.Lock()
	db.counted = true
	db.closed = 0
	databases_lock.Unlock()
}

// db_user_steps are the versioned steps of each per-user database, by name. A
// name with none is a file core keeps no tables in.
var db_user_steps = map[string][]func(*DB) error{
	"user":          {user_upgrade_1, user_upgrade_2, user_upgrade_3, user_upgrade_4, user_upgrade_5, user_upgrade_6, user_upgrade_7, user_upgrade_8, user_upgrade_9, user_upgrade_10},
	"notifications": {notifications_upgrade_1, notifications_upgrade_2},
	"networks":      networks_steps,
}

// networks_steps are the per-user networks.db's, named apart for
// user_upgrade_3, which opens that file.
var networks_steps = []func(*DB) error{networks_upgrade_1, networks_upgrade_2, networks_upgrade_3, networks_upgrade_4, networks_upgrade_5, networks_upgrade_6}

// user_upgrade_1 lays user.db as it was when it gained a version, and makes
// once the changes it used to make on every open: the column additions, the
// accounts table's move to text ids and the hosted fediverse addresses. It and
// the functions it calls are frozen (db_upgrade_file).
func user_upgrade_1(db *DB) error {
	db.exec("create table if not exists preferences (name text primary key, value text not null)")
	db.groups_setup()
	db.permissions_setup()

	// App preferences (for multi-version and user-configurable routing)
	db.exec("create table if not exists classes (class text not null primary key, app text not null)")
	db.exec("create table if not exists services (service text not null primary key, app text not null)")
	db.exec("create table if not exists paths (path text not null primary key, app text not null)")
	db.exec("create table if not exists versions (app text not null primary key, version text not null default '', track text not null default '')")

	// Connected accounts (email, browser push, AI services, MCP)
	db.exec("create table if not exists accounts (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0, device text not null default '')")
	db.exec("create index if not exists accounts_type on accounts(type)")
	if exists, _ := db.exists("select 1 from pragma_table_info('accounts') where name='last_delivered'"); !exists {
		db.exec("alter table accounts add column last_delivered integer not null default 0")
	}
	db.accounts_migrate()
	// The device a per-device account was registered from (devices.go).
	if exists, _ := db.exists("select 1 from pragma_table_info('accounts') where name='device'"); !exists {
		db.exec("alter table accounts add column device text not null default ''")
	}
	db.exec("create index if not exists accounts_device on accounts(device)")

	// Devices the user runs Mochi on; push accounts hang off them.
	db.exec("create table if not exists devices (id text not null primary key, label text not null default '', created integer not null, seen integer not null default 0)")

	// Keys of hosted accounts on other networks (keys.go).
	keys_table(db)
	networks_tables(db)

	// User interest profiles for personalised ranking
	db.exec("create table if not exists interests (qid text not null primary key, weight integer not null default 100, updated integer not null default 0)")

	// Internal key-value settings (Go-only, no Starlark API)
	db.exec("create table if not exists settings (key text not null primary key, text text not null default '', number integer not null default 0)")

	// The user's learned directory: private routing memory (directory_user.go)
	directory_user_table(db)

	// Per-user app state (permission setup tracking)
	db.apps_setup()
	return nil
}

// user_upgrade_2 indexes each hosted account's followers and the people it
// follows by when each follow was recorded, so a page of the Mastodon
// interface's lists of them reads its own rows alone.
func user_upgrade_2(db *DB) error {
	db.exec("create index if not exists followers_created on followers (account, created)")
	db.exec("create index if not exists following_created on following (account, created)")
	return nil
}

// user_upgrade_3 takes the other networks' client tables out of a user.db
// laid by a 2.0.12-2.0.16 core, as a backup exported by one brings them back:
// their rows go to the user's networks.db with their ids and counters, and the
// tables are dropped. A user.db without them is left as it is.
func user_upgrade_3(db *DB) error {
	var held []string
	for _, table := range []string{"snowflakes", "snapshots", "markers", "filters", "subscriptions", "alerts", "numbers"} {
		found, err := db.exists("select 1 from sqlite_master where type='table' and name=?", table)
		if err != nil {
			return err
		}
		if found {
			held = append(held, table)
		}
	}
	if len(held) == 0 {
		return nil
	}
	if db.user == nil {
		return fmt.Errorf("user.db holds the other networks' tables but names no user")
	}
	networks := db_user_file(db.user, "networks", networks_steps)
	if networks == nil {
		return fmt.Errorf("the user's networks.db could not be opened")
	}
	defer networks.close()
	for _, table := range held {
		columns, err := networks.rows("select name from pragma_table_info(?)", table)
		if err != nil {
			return err
		}
		wanted := map[string]bool{}
		for _, column := range columns {
			wanted[row_string(column, "name")] = true
		}
		rows, err := db.rows("select * from " + table)
		if err != nil {
			return err
		}
		for _, row := range rows {
			var names []string
			var values []any
			for name, value := range row {
				if wanted[name] {
					names = append(names, name)
					values = append(values, value)
				}
			}
			if err := networks.exec_e("insert or ignore into "+table+" ("+strings.Join(names, ", ")+") values ("+strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ")+")", values...); err != nil {
				return err
			}
		}
		if kept, _ := db.row("select seq from sqlite_sequence where name=?", table); kept != nil {
			if current, _ := networks.row("select seq from sqlite_sequence where name=?", table); current == nil {
				if err := networks.exec_e("insert into sqlite_sequence (name, seq) values (?, ?)", table, row_int(kept, "seq")); err != nil {
					return err
				}
			} else if row_int(current, "seq") < row_int(kept, "seq") {
				if err := networks.exec_e("update sqlite_sequence set seq=? where name=?", row_int(kept, "seq"), table); err != nil {
					return err
				}
			}
		}
		if moved := networks.integer("select count(*) from " + table); moved < len(rows) {
			return fmt.Errorf("%s: %d rows in user.db, %d in networks.db", table, len(rows), moved)
		}
		if err := db.exec_e("drop table " + table); err != nil {
			return err
		}
	}
	return nil
}

// user_upgrade_4 takes back the grants core gave Calendars, Wikis, Market and
// Publisher by default from October 2026 so they could post through the user's
// accounts on other networks, which none of them does any more (#301): the
// grant to act through every account, and for Wikis, Market and Publisher the
// grant to list them. A grant is held under the app's id, or under its name
// for a development app.
func user_upgrade_4(db *DB) error {
	found, err := db.exists("select 1 from sqlite_master where type='table' and name='permissions'")
	if err != nil || !found {
		return err
	}
	all := []any{"129RSyiQd49veEysf7x3EjB94yGfUU14TvyB2Cw1tSaH81pFYGm", "calendars", "12QcwPkeTpYmxjaYXtA56ff5jMzJYjMZCmV5RpQR1GosFPRXDtf", "wikis", "12Erusc4s59DJjqmDZXwPQ15ny4RKrRKFJg2DfAmi2unDGaghgq", "market", "12nG95Lzt5SbKcmAqweB3vEWcz6oXUd7i9vf3nCXfBxuyqG9wJ3", "publisher"}
	listing := all[2:]
	if err := db.exec_e("delete from permissions where permission='account' and object='*' and app in (?, ?, ?, ?, ?, ?, ?, ?)", all...); err != nil {
		return err
	}
	return db.exec_e("delete from permissions where permission='accounts/read' and object='' and app in (?, ?, ?, ?, ?, ?)", listing...)
}

// user_upgrade_5 keeps with each object a hosted account publishes the key
// the app published it under, held by one live object of the account at a
// time, so a publish asked for again answers the object it made
// (api_account_object_create).
func user_upgrade_5(db *DB) error {
	found, err := db.exists("select 1 from pragma_table_info('objects') where name='key'")
	if err != nil {
		return err
	}
	if !found {
		if err := db.exec_e("alter table objects add column key text not null default ''"); err != nil {
			return err
		}
	}
	return db.exec_e("create unique index if not exists objects_key on objects(account, key) where key!='' and deleted=0")
}

// user_upgrade_6 moves the hosted Bluesky repositories, and the answers kept
// for what each account published under an app's key, out of user.db into the
// user's networks.db (networks_upgrade_4): each table's rows as they are, a
// repository's nodes becoming its blocks there, counted across, and the
// tables dropped. Tables with no rows go with nothing to move, as on a file
// whose first step laid them empty.
func user_upgrade_6(db *DB) error {
	moves := []struct{ from, to string }{{"repositories", "repositories"}, {"nodes", "blocks"}, {"records", "records"}, {"blobs", "blobs"}, {"waiting", "waiting"}, {"requests", "requests"}}
	var held []string
	filled := false
	for _, move := range moves {
		found, err := db.exists("select 1 from sqlite_master where type='table' and name=?", move.from)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		held = append(held, move.from)
		full, err := db.exists("select 1 from " + move.from + " limit 1")
		if err != nil {
			return err
		}
		filled = filled || full
	}
	if len(held) == 0 {
		return nil
	}
	if filled {
		if db.user == nil {
			return fmt.Errorf("user.db holds hosted Bluesky repositories but names no user")
		}
		networks := db_user_file(db.user, "networks", networks_steps)
		if networks == nil {
			return fmt.Errorf("the user's networks.db could not be opened")
		}
		defer networks.close()
		for _, move := range moves {
			if !slices.Contains(held, move.from) {
				continue
			}
			if err := user_upgrade_6_copy(db, networks, move.from, move.to); err != nil {
				return fmt.Errorf("%s: %w", move.from, err)
			}
		}
	}
	for _, table := range held {
		if err := db.exec_e("drop table " + table); err != nil {
			return err
		}
	}
	return nil
}

// user_upgrade_6_copy copies a table's rows from user.db to the user's
// networks.db with their columns' types, a thousand to a transaction, and
// checks the count that arrived.
func user_upgrade_6_copy(db *DB, networks *DB, from string, to string) error {
	wanted := map[string]bool{}
	columns, err := networks.rows("select name from pragma_table_info(?)", to)
	if err != nil {
		return err
	}
	for _, column := range columns {
		wanted[row_string(column, "name")] = true
	}
	held, err := db.rows("select name from pragma_table_info(?)", from)
	if err != nil {
		return err
	}
	var names []string
	for _, column := range held {
		if name := row_string(column, "name"); wanted[name] {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return fmt.Errorf("no columns in common with %s", to)
	}
	count := db.integer("select count(*) from " + from)
	rows, err := db.internal.Query("select " + strings.Join(names, ", ") + " from " + from + " order by rowid")
	if err != nil {
		return err
	}
	defer rows.Close()
	insert := "insert or ignore into " + to + " (" + strings.Join(names, ", ") + ") values (" + strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ") + ")"
	var tx *sql.Tx
	pending := 0
	finish := func() error {
		if tx == nil {
			return nil
		}
		err := tx.Commit()
		tx, pending = nil, 0
		return err
	}
	defer func() {
		if tx != nil {
			tx.Rollback()
		}
	}()
	for rows.Next() {
		values := make([]any, len(names))
		pointers := make([]any, len(names))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return err
		}
		if tx == nil {
			if tx, err = networks.internal.BeginTx(context.Background(), db_transaction_options); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(insert, values...); err != nil {
			return err
		}
		if pending++; pending == 1000 {
			if err := finish(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := finish(); err != nil {
		return err
	}
	if moved := networks.integer("select count(*) from " + to); moved < count {
		return fmt.Errorf("%d rows in user.db, %d in networks.db", count, moved)
	}
	return nil
}

// user_upgrade_7 takes out of a user.db laid by a 0.4.184-0.4.195 core, as a
// backup exported by one brings it back, what those cores kept to version the
// user's own state, as schema 93 took it out of the server's files
// (registers_drop): the rows each table kept as deleted go, since they would
// read as live - an account of no type, a group's member again - and so do
// the columns, the accounts table's being more than a restore takes
// (restore_shape). A user.db without them is left as it is.
//
// Those cores deleted a row by marking it and emptying every other column,
// those of numbers too (register_remove). A later core, restoring the backup,
// read the mark as nothing and wrote over the row without clearing it, so a
// row marked is taken as deleted only while it still holds what the deletion
// left: every column but its key empty, or for an account its type, which no
// core leaves empty. A row the user has written since keeps what they wrote,
// with the mark dropped; a preference set to nothing since cannot be told
// from one deleted, and goes.
func user_upgrade_7(db *DB) error {
	versioned := []string{"deleted", "writer", "revision"}
	return registers_drop(db, "deleted", map[string]register_table{
		"preferences":   {versioned, map[string]any{"value": ""}},
		"classes":       {versioned, map[string]any{"app": ""}},
		"services":      {versioned, map[string]any{"app": ""}},
		"paths":         {versioned, map[string]any{"app": ""}},
		"versions":      {versioned, map[string]any{"version": "", "track": ""}},
		"accounts":      {versioned, map[string]any{"type": ""}},
		"interests":     {versioned, map[string]any{"weight": "", "updated": ""}},
		"groups":        {versioned, map[string]any{"name": "", "description": "", "created": ""}},
		"group_members": {versioned, map[string]any{"type": "", "created": ""}},
		"permissions":   {[]string{"writer", "version"}, nil},
	})
}

// user_upgrade_8 adds accounts.failures, the pushes a destination has lost in
// a row, each after every attempt; any delivery clears it, and at
// push_failures_maximum the account is switched off and its owner told.
func user_upgrade_8(db *DB) error {
	exists, err := db.exists("select 1 from pragma_table_info('accounts') where name='failures'")
	if err != nil {
		return err
	}
	if !exists {
		return db.exec_e("alter table accounts add column failures integer not null default 0")
	}
	return nil
}

// user_upgrade_9 forgets the grants of webpush/send, a permission that went
// with mochi.webpush.send, which no app called: browser pushes go through
// mochi.account.notify.
func user_upgrade_9(db *DB) error {
	return db.exec_e("delete from permissions where permission='webpush/send'")
}

// user_upgrade_10 adds accounts.login, the session (its stored hash) a browser
// push account was registered from. The account goes when the session ends -
// signed out, revoked, expired - so a browser stops showing the user's
// notifications to whoever is at it next. Empty for every other account and
// for a browser account registered before.
func user_upgrade_10(db *DB) error {
	exists, err := db.exists("select 1 from pragma_table_info('accounts') where name='login'")
	if err != nil {
		return err
	}
	if !exists {
		return db.exec_e("alter table accounts add column login text not null default ''")
	}
	return nil
}

// register_table is what registers_drop takes out of one table: the columns
// that versioned it, and the payload a deletion left in the row it marked,
// by column. A row marked that holds another value in any of them has been
// written since, and stays. The empty text a deletion left in a column of
// numbers is stored as text, so it equals "" and no number does.
type register_table struct {
	columns []string
	payload map[string]any
}

// registers_drop takes out of one of a user's files what a 0.4.181-0.4.195
// core kept to version its tables: in each table named, the rows the removal
// column marks as removed, which that core's reads passed over, that still
// hold the payload the removal left (register_table); then each of the
// table's columns named that it holds, from every row; and the operation
// journals. A table or column the file does not hold is passed over, and so
// are the rows of a table lacking a column its payload names. One
// transaction, so a step cut short leaves the file as it was. It is a step's,
// and frozen (db_upgrade_file).
func registers_drop(db *DB, removal string, tables map[string]register_table) error {
	tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range slices.Sorted(maps.Keys(tables)) {
		rows, err := tx.Query("select lower(name) from pragma_table_info(?)", table)
		if err != nil {
			return fmt.Errorf("%s: %w", table, err)
		}
		held := map[string]bool{}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return fmt.Errorf("%s: %w", table, err)
			}
			held[name] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", table, err)
		}
		payload := tables[table].payload
		if held[removal] && len(payload) > 0 {
			condition := []string{q(removal) + "!=0"}
			var values []any
			for _, column := range slices.Sorted(maps.Keys(payload)) {
				if !held[column] {
					condition = nil
					break
				}
				condition = append(condition, q(column)+"=?")
				values = append(values, payload[column])
			}
			if condition != nil {
				if _, err := tx.Exec("delete from "+q(table)+" where "+strings.Join(condition, " and "), values...); err != nil {
					return fmt.Errorf("%s: %w", table, err)
				}
			}
		}
		for _, column := range tables[table].columns {
			if !held[column] {
				continue
			}
			if _, err := tx.Exec("alter table " + q(table) + " drop column " + q(column)); err != nil {
				return fmt.Errorf("%s.%s: %w", table, column, err)
			}
		}
	}
	for _, table := range []string{"journal", "journal_delivery"} {
		if _, err := tx.Exec("drop table if exists " + table); err != nil {
			return fmt.Errorf("%s: %w", table, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// The statements cached on the handle were prepared against the columns
	// dropped.
	db.stmts_close()
	return nil
}

// networks_upgrade_1 lays a user's own networks.db: what is theirs on the
// other networks, written as their accounts and their clients work, so it
// stays out of user.db and the data there that must never be lost; what is
// looked up across users stays in the server's networks.db.
//
// Mastodon's client interface: each item's time-ordered number, the last form
// of each account and status clients were given, the read positions clients
// keep, the filters, the push subscriptions, and the notifications as they
// arrived, each with its number and kind indexed for paging. Lemmy's numbers.
// ActivityPub: the activities each account has taken, so one is taken once.
// XMPP: each hosted account's roster, the messages waiting for its clients,
// their push registrations, what it publishes and the rooms Mochi's own
// sessions are in.
func networks_upgrade_1(db *DB) error {
	db.exec("create table if not exists snowflakes (number integer primary key, kind text not null, key text not null, unique (kind, key))")
	db.exec("create table if not exists snapshots (kind text not null, key text not null, document text not null, created integer not null, updated integer not null, primary key (kind, key))")
	db.exec("create table if not exists markers (account text not null, timeline text not null, position text not null, version integer not null default 0, updated integer not null, primary key (account, timeline))")
	db.exec("create table if not exists filters (id integer primary key autoincrement, account text not null, title text not null, context text not null, action text not null default 'warn', keywords text not null default '[]', expires integer not null default 0, created integer not null)")
	db.exec("create table if not exists subscriptions (token text not null primary key, account text not null, endpoint text not null, auth text not null, key text not null, alerts text not null default '{}', policy text not null default 'all', standard integer not null default 0, created integer not null)")
	db.exec("create table if not exists alerts (id integer primary key autoincrement, account text not null, row text not null, event text not null default '', answer text not null, created integer not null, number integer, type text not null default '', unique (account, row, event))")
	db.exec("create index if not exists alerts_number on alerts (account, number, type)")
	db.exec("create index if not exists alerts_type on alerts (account, type, number)")
	db.exec("create table if not exists numbers (number integer primary key autoincrement, kind text not null, id text not null, created integer not null, unique (kind, id))")
	db.exec("create table if not exists seen (id text not null, account text not null, created integer not null, primary key (id, account))")
	db.exec("create index if not exists seen_created on seen(created)")
	db.exec("create table if not exists roster (account text not null, address text not null, name text not null default '', subscription text not null default 'none', ask integer not null default 0, pending integer not null default 0, listed integer not null default 0, created integer not null, updated integer not null, primary key (account, address))")
	db.exec("create table if not exists offline (id integer primary key autoincrement, account text not null, stanza text not null, created integer not null)")
	db.exec("create index if not exists offline_account on offline(account, id)")
	db.exec("create table if not exists pushes (account text not null, service text not null, node text not null, options text not null default '', created integer not null, primary key (account, service, node))")
	db.exec("create table if not exists nodes (account text not null, node text not null, access text not null default 'presence', maximum integer not null default 1, created integer not null, primary key (account, node))")
	db.exec("create table if not exists items (account text not null, node text not null, item text not null, payload text not null, updated integer not null, primary key (account, node, item))")
	db.exec("create table if not exists joined (account text not null, address text not null, room text not null, nick text not null, name text not null default '', seen integer not null default 0, created integer not null, primary key (account, room))")
	return nil
}

// networks_upgrade_2 keeps on each Mastodon notification whom it is from,
// indexed, so a page of one person's notifications reads that person's alone:
// the key the client interface gives the person its answer names, or null for
// a notification naming no one, whose status says whom it is from.
func networks_upgrade_2(db *DB) error {
	found, err := db.exists("select 1 from pragma_table_info('alerts') where name='person'")
	if err != nil {
		return err
	}
	if !found {
		if err := db.exec_e("alter table alerts add column person text"); err != nil {
			return err
		}
	}
	if err := db.exec_e("update alerts set person=coalesce(nullif(json_extract(answer, '$.person.id'), ''), 'identity:'||coalesce(json_extract(answer, '$.person.identity'), '')) where person is null and json_extract(answer, '$.person') is not null"); err != nil {
		return err
	}
	return db.exec_e("create index if not exists alerts_person on alerts (account, person, number)")
}

// networks_upgrade_3 lays what the Matrix client interface keeps of each of
// the user's hosted accounts, by its address or id: its account data, push
// rules, pushers and the notifications they made, its sync filters (sieves,
// since Mastodon's are filters), the rooms it marks direct, the knocks and
// leaves it has waiting, the transactions its clients sent, and the room its
// notices come in. db_upgrade_25 moves them here from the server's
// networks.db.
func networks_upgrade_3(db *DB) error {
	for _, statement := range []string{
		"create table if not exists settings (position integer primary key autoincrement, user text not null, room text not null default '', type text not null, content text not null, unique (user, room, type))",
		"create table if not exists rules (position integer primary key autoincrement, user text not null, kind text not null, id text not null, priority integer not null default 0, body text not null, enabled integer not null default 1, unique (user, kind, id))",
		"create table if not exists pushers (user text not null, app text not null, key text not null, device text not null default '', kind text not null, body text not null, created integer not null, primary key (app, key, user))",
		"create table if not exists notifications (id integer primary key autoincrement, user text not null, room text not null, event text not null, position integer not null, actions text not null, highlight integer not null default 0, read integer not null default 0, created integer not null, unique (user, event))",
		"create index if not exists notifications_user on notifications(user, room, read)",
		"create table if not exists sieves (id integer primary key autoincrement, user text not null, body text not null)",
		"create table if not exists directs (user text not null, room text not null, person text not null, primary key (user, room))",
		"create table if not exists pending (position integer primary key autoincrement, room text not null, user text not null, kind text not null, server text not null default '', state text not null default '', created integer not null, unique (room, user))",
		"create table if not exists sent (account text not null, key text not null, event text not null, created integer not null, primary key (account, key))",
		"create index if not exists sent_event on sent(event)",
		"create table if not exists notices (account text not null primary key, room text not null, created integer not null)",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	return nil
}

// networks_upgrade_4 lays the user's hosted Bluesky repositories, which
// user_upgrade_6 moves here from user.db (repository.go): each repository's
// row; its blocks - commits, tree nodes and records - by content id; the index
// of its records, with the records each content id is, for the check that a
// block is still named; its blobs, with the accounts naming each; the
// operations waiting for the relay's budget; an import's blocks while they are
// checked; and what each publish under an app's key answered (atproto.go).
func networks_upgrade_4(db *DB) error {
	for _, statement := range []string{
		"create table if not exists repositories (account text not null primary key, did text not null, root text not null default '', head text not null default '', rev text not null default '', created integer not null, updated integer not null default 0)",
		"create table if not exists blocks (account text not null, cid text not null, data blob not null, primary key (account, cid))",
		"create table if not exists records (account text not null, collection text not null, rkey text not null, cid text not null, created integer not null, updated integer not null default 0, primary key (account, collection, rkey))",
		"create index if not exists records_cid on records(account, cid)",
		"create table if not exists blobs (account text not null, cid text not null, type text not null default '', size integer not null default 0, created integer not null, primary key (account, cid))",
		"create index if not exists blobs_cid on blobs(cid)",
		"create table if not exists waiting (id text not null primary key, account text not null, path text not null, cid text not null default '', sourced integer not null default 0, created integer not null)",
		"create index if not exists waiting_account on waiting(account, created)",
		"create table if not exists imports (account text not null, cid text not null, data blob not null, primary key (account, cid))",
		"create table if not exists requests (account text not null, key text not null, result text not null, created integer not null, primary key (account, key))",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	return nil
}

// networks_upgrade_5 lays the blobs each record of the user's hosted Bluesky
// repositories names (citations), by the record's path, which the record's
// writing keeps (repository_index), so that an account's blobs are counted
// and the missing ones paged without reading its records; and marks each
// repository whose citations are whole (cited). It fills them from the
// records held, read one at a time, and marks those repositories; one that
// comes later without them (moved from user.db by user_upgrade_6, which
// brings this file to its last step before it moves them, or restored) is
// filled as it is first asked of (repository_citations).
func networks_upgrade_5(db *DB) error {
	for _, statement := range []string{
		"create table if not exists citations (account text not null, path text not null, blob text not null, primary key (account, path, blob))",
		"create index if not exists citations_blob on citations(account, blob, path)",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	found, err := db.exists("select 1 from pragma_table_info('repositories') where name='cited'")
	if err != nil {
		return err
	}
	if !found {
		if err := db.exec_e("alter table repositories add column cited integer not null default 0"); err != nil {
			return err
		}
	}
	if err := networks_upgrade_5_cite(db); err != nil {
		return err
	}
	return db.exec_e("update repositories set cited=1")
}

// networks_upgrade_5_cite is networks_upgrade_5's own copy of the citation
// reading as the step was released (repository_cite_held, which the runtime
// keeps and may change): it keeps the blobs every record held names, reading
// the records one at a time and committing a thousand rows at a time.
func networks_upgrade_5_cite(db *DB) error {
	rows, err := db.internal.Query("select r.account, r.collection, r.rkey, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid")
	if err != nil {
		return err
	}
	defer rows.Close()
	var tx *sql.Tx
	pending := 0
	defer func() {
		if tx != nil {
			tx.Rollback()
		}
	}()
	for rows.Next() {
		var holder, collection, rkey string
		var data []byte
		if err := rows.Scan(&holder, &collection, &rkey, &data); err != nil {
			return err
		}
		for _, blob := range networks_upgrade_5_cited(data) {
			if tx == nil {
				if tx, err = db.internal.BeginTx(context.Background(), db_transaction_options); err != nil {
					return err
				}
			}
			if _, err := tx.Exec("insert or ignore into citations (account, path, blob) values (?, ?, ?)", holder, collection+"/"+rkey, blob); err != nil {
				return err
			}
			if pending++; pending == 1000 {
				err := tx.Commit()
				tx, pending = nil, 0
				if err != nil {
					return err
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if tx == nil {
		return nil
	}
	err = tx.Commit()
	tx = nil
	return err
}

// networks_upgrade_5_cited are the blobs a record's block names, however
// deep, each once (networks_upgrade_5's copy of repository_cited).
func networks_upgrade_5_cited(data []byte) []string {
	record, err := atdata.UnmarshalCBOR(data)
	if err != nil {
		return nil
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return nil
	}
	var plain map[string]any
	if json.Unmarshal(encoded, &plain) != nil {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	networks_upgrade_5_blobs(plain, func(id string) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	})
	return out
}

// networks_upgrade_5_blobs calls found for each blob a plain record names,
// however deep (networks_upgrade_5's copy of xrpc_blobs_in and
// bluesky_blob_cid).
func networks_upgrade_5_blobs(v any, found func(string)) {
	switch item := v.(type) {
	case map[string]any:
		if item["$type"] == "blob" {
			ref, _ := item["ref"].(map[string]any)
			if id, _ := ref["$link"].(string); id != "" {
				found(id)
			}
			return
		}
		for _, inner := range item {
			networks_upgrade_5_blobs(inner, found)
		}
	case []any:
		for _, inner := range item {
			networks_upgrade_5_blobs(inner, found)
		}
	}
}

// networks_upgrade_6 keeps with each follow and block record of the user's
// hosted Bluesky repositories the person it names (records.subject), which the
// record's writing keeps (repository_index), indexed, so the record naming a
// person is one query and not a read of every record of the collection
// (atproto_graph); and marks each repository whose subjects are whole
// (graphed). It fills them from the records held, each read once, and marks
// those repositories; one that comes later without them (moved from user.db by
// user_upgrade_6) is filled as it is first asked of (repository_graphed).
func networks_upgrade_6(db *DB) error {
	for _, check := range []struct{ table, column, statement string }{
		{"records", "subject", "alter table records add column subject text not null default ''"},
		{"repositories", "graphed", "alter table repositories add column graphed integer not null default 0"},
	} {
		found, err := db.exists("select 1 from pragma_table_info(?) where name=?", check.table, check.column)
		if err != nil {
			return err
		}
		if !found {
			if err := db.exec_e(check.statement); err != nil {
				return err
			}
		}
	}
	if err := db.exec_e("create index if not exists records_subject on records(account, collection, subject)"); err != nil {
		return err
	}
	if err := networks_upgrade_6_subjects(db); err != nil {
		return err
	}
	return db.exec_e("update repositories set graphed=1")
}

// networks_upgrade_6_subjects is repository_subjects and repository_subject as
// step 6 shipped them, for every account in the file: a released step never
// changes, so it keeps its own copy of what the runtime may change later.
func networks_upgrade_6_subjects(db *DB) error {
	type named struct{ account, collection, rkey, subject string }
	var found []named
	rows, err := db.internal.Query("select r.account, r.collection, r.rkey, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid where r.collection in ('app.bsky.graph.follow', 'app.bsky.graph.block')")
	if err != nil {
		return err
	}
	for rows.Next() {
		var n named
		var data []byte
		if err := rows.Scan(&n.account, &n.collection, &n.rkey, &data); err != nil {
			rows.Close()
			return err
		}
		if data == nil {
			continue
		}
		value, err := atdata.UnmarshalCBOR(data)
		if err != nil {
			continue
		}
		if n.subject, _ = value["subject"].(string); n.subject != "" {
			found = append(found, n)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for start := 0; start < len(found); start += 1000 {
		tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
		if err != nil {
			return err
		}
		for _, n := range found[start:min(start+1000, len(found))] {
			if _, err := tx.Exec("update records set subject=? where account=? and collection=? and rkey=?", n.subject, n.account, n.collection, n.rkey); err != nil {
				tx.Rollback()
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

// notifications_upgrade_1 lays the per-user notification-delivery dedup (email
// and web push) as it was when the file gained a version.
func notifications_upgrade_1(db *DB) error {
	db.exec("create table if not exists email_delivered (address text not null, event_id text not null, ts integer not null, primary key (address, event_id))")
	db.exec("create index if not exists email_delivered_ts on email_delivered(ts)")
	db.exec("create table if not exists webpush_delivered (endpoint text not null, event_id text not null, ts integer not null, primary key (endpoint, event_id))")
	db.exec("create index if not exists webpush_delivered_ts on webpush_delivered(ts)")
	return nil
}

// notifications_upgrade_2 drops webpush_delivered, the dedup of
// mochi.webpush.send, which is gone: a browser's pushes are sent by
// mochi.account.notify, whose queue keeps its own state.
func notifications_upgrade_2(db *DB) error {
	if err := db.exec_e("drop index if exists webpush_delivered_ts"); err != nil {
		return err
	}
	return db.exec_e("drop table if exists webpush_delivered")
}

// db_upgrade_file brings a database file that keeps its own version to the
// last of its steps, once per handle: step i takes the file from version i to
// i+1, the version held in the file's pragma user_version. A new file runs
// every step in order: step 1 lays the file as it was when it gained a version,
// each later step one change. Files at every earlier version run them, so a
// released step is never edited - a change to one of these files is always a
// new step - and TestVersionedStepsKeepTheirSchema holds them to that. A file
// at a later version than the steps know, from a newer server, is left as it
// is.
//
// A step that fails or panics - a damaged file, or a crafted one in a restored
// bundle - leaves the version where it was and is tried again on this handle
// after db_upgrade_retry: one bad file must not take the server down, and a
// passing cause (no file descriptor free, a lock held) must not leave the file
// behind for the life of the process.
func db_upgrade_file(db *DB, path string, steps []func(*DB) error) {
	// An absent user's handle has no file to bring up to date (db_absent).
	if db == nil || db.absent || db.versioned.Load() {
		return
	}
	l := lock(path)
	l.Lock()
	defer l.Unlock()
	// Re-checked under the lock: a concurrent opener waits here for the steps
	// rather than reading a file still being laid.
	if db.versioned.Load() || now() < db.retry {
		return
	}
	var version int
	if err := db.internal.QueryRow("pragma user_version").Scan(&version); err != nil {
		db_upgrade_failed(db, path, 0, err)
		return
	}
	for version < len(steps) {
		if err := db_upgrade_step(db, steps[version], version+1); err != nil {
			db_upgrade_failed(db, path, version+1, err)
			return
		}
		version++
	}
	db.versioned.Store(true)
}

// db_upgrade_retry is how long a handle waits before trying failed steps again.
const db_upgrade_retry = 60

// db_upgrade_warned holds the files whose failure has been reported, by path:
// warn mails the administrator, once is enough.
var db_upgrade_warned sync.Map

// db_upgrade_failed records a failed step on the handle and reports it.
func db_upgrade_failed(db *DB, path string, version int, err error) {
	db.retry = now() + db_upgrade_retry
	if _, reported := db_upgrade_warned.LoadOrStore(path, true); reported {
		debug("Database %s: upgrade to version %d failed again: %v", path, version, err)
		return
	}
	warn("Database %s: upgrade to version %d failed: %v", path, version, err)
}

// db_upgrade_step runs one step and records the version it reaches, a panic in
// either returned as its error.
func db_upgrade_step(db *DB, step func(*DB) error, version int) (err error) {
	defer func() {
		if failure := recover(); failure != nil {
			err = fmt.Errorf("%v", failure)
		}
	}()
	if err := step(db); err != nil {
		return err
	}
	return db.exec_e(fmt.Sprintf("pragma user_version=%d", version))
}

// db_discard closes a handle this caller opened and nothing else holds, so a
// walk over many files keeps no descriptors open behind it. A handle that was
// already cached when opened is left open, as is a counted one another opener
// has found since: released, so db_manager closes it once its holders let go.
func db_discard(db *DB, reused bool) {
	// An absent user's handle is not cached, and its pools are shared by every
	// such handle (db_absent).
	if db == nil || db.absent {
		return
	}
	databases_lock.Lock()
	if db.holders > 0 {
		db.holders--
	}
	if db.counted && db.holders == 0 {
		db.closed = now()
	}
	if reused || (db.counted && db.holders > 0) {
		databases_lock.Unlock()
		return
	}
	if databases[db.key] == db {
		delete(databases, db.key)
	}
	databases_lock.Unlock()
	db.internal.Close()
	db.starlark.Close()
}

// Per-database page-count cap applied to every connection by db_setup_conn. At
// the cap SQLite returns SQLITE_FULL, which must() turns into a panic - a
// safety net against runaway growth, sized to clear a legitimately heavy
// per-user DB.
const db_page_count_maximum = 6_553_600

// db_app opens a database file for an app, creating, upgrading, or downgrading it as necessary,
// or answers nil, as for a uid with no account (user_absent).
// App databases are stored in users/{user_id}/{app_id}/db/{file.db}.
// Schema version is tracked using SQLite's user_version pragma.
func db_app(u *User, app *App) *DB {
	av := app.active(u)
	if av == nil {
		warn("Attempt to create database for app with no version loaded")
		return nil
	}

	// The manifest's database block is read once, under the lock reload()
	// writes it under: a development reload landing mid-open could otherwise
	// raise the schema between the create's stamp and the ready mark, and the
	// handle would be marked ready at a schema its file never reached. A raise
	// after this copy leaves the handle at the lower schema, and the next open
	// sees the difference and migrates.
	apps_lock.Lock()
	database := av.Database
	apps_lock.Unlock()

	if database.File == "" {
		warn("App %q asked for database, but no database file specified", app.id)
		return nil
	}

	path, key := db_app_locate(u, app, av)
	db, _, reused := db_open_work(path, key)
	// An absent user's is answered as no database: its create function would
	// lay the file again on a connection of its own (starlark_db).
	if db == nil || db.absent {
		return nil
	}
	db_bind(db, u, app)

	// Fast path: a reused handle whose schema this process has verified. Gated on
	// ready, not reuse alone - a concurrent opener can get the handle mid-creation
	// (#227).
	if reused && db_ready(db, database.Schema) {
		return db
	}

	// Lock everything below here to prevent race conditions when modifying the schema
	l := lock(path)
	l.Lock()
	defer l.Unlock()

	// Re-check under the lock: the creator may have finished (or failed —
	// in which case this opener retries the creation itself) while we waited.
	if db_ready(db, database.Schema) {
		return db
	}

	// The app's create and upgrade functions may read what app.db's steps
	// moved out of it - system_upgrade_2's attachment export, whose absence
	// they take as "no rows" - so that file is brought to its version first.
	system := db_app_system_current(u.UID, app.id)

	// Get schema version from user_version pragma. Either read failing - no
	// connection to be had, a lock outlasting the busy timeout, an I/O error -
	// leaves the state unknown: read as version 0 it re-ran every upgrade step
	// over a current database, and read as no tables it ran the create over
	// one and stamped past migrations still pending. The handle is not marked
	// ready, so the next request reads again, as after a failed create.
	schema, err := db_app_schema_get(db)
	if err != nil {
		warn("App %q database %q schema version unreadable: %v", app.id, path, err)
		return nil
	}

	// Check if app tables exist - if not, call database_create()
	// We always check actual database state rather than relying on file creation status,
	// because multiple goroutines may race to create the same database file.
	has_tables, err := db.exists("select name from sqlite_master where type='table'")
	if err != nil {
		warn("App %q database %q tables unreadable: %v", app.id, path, err)
		return nil
	}

	// A development app's files are read as they are written, and a checkout
	// writes app.json before the Starlark beside it: a step run from code that
	// does not declare it yet does nothing and is consumed for good. Its
	// schema work waits until every file has gone unwritten for
	// starlark_settle, as a kept compile does. It waits rather than returning:
	// a handle handed back without its tables would let an action run halfway.
	if (!has_tables || schema != database.Schema) && dev_reload && av.base != "" {
		av.settle()
	}

	if !has_tables {
		debug("Database app creating %q", path)

		if database.Create.Function != "" {
			// starlark_db stamps user_version inside the same transaction as
			// the app's DDL, so a crash at any point leaves an empty file
			// (rolled back) rather than a partial schema the has_tables
			// check above would mistake for a complete one (#227).
			if err := av.starlark_db(db, u, database.Create.Function, nil, database.Schema); err != nil {
				warn("App %q version %q database create error: %v", av.app.id, av.Version, err)
				return nil
			}
		} else if database.create_function != nil {
			// Go create functions are core-internal and idempotent; they keep
			// the plain pool path.
			database.create_function(db)
			db_app_schema_set(db, database.Schema)
		} else {
			warn("App %q version %q has no way to create database file %q", av.app.id, av.Version, database.File)
			return nil
		}
		schema = database.Schema
	}

	// held records that a step called mochi.db.abort(). The schema stayed where
	// it was, so the handle must not be marked ready below.
	held := false
	upgrading := schema < database.Schema && database.Upgrade.Function != ""
	if upgrading && !system {
		// An app.db step still to be tried again (a failed export) would
		// leave a migration reading its absence as "no rows", and the version
		// that read nothing is consumed for good: the upgrade waits, as one
		// held by mochi.db.abort does, and is tried with the step.
		warn("App %q version %q database upgrade held: app.db for user %q is not yet at its version", av.app.id, av.Version, u.UID)
		held = true
	} else if upgrading {
		for version := schema + 1; version <= database.Schema; version++ {
			debug("Database %q upgrading to schema version %d", path, version)
			if err := av.starlark_db(db, u, database.Upgrade.Function, sl_encode_tuple(version), version); err != nil {
				// A migration that called mochi.db.abort() is blocked on
				// something transient, not broken: leave the version where it
				// was and stop, so the same step retries verbatim next time
				// rather than being consumed and needing a repair version.
				var abort *MigrationAbort
				if errors.As(err, &abort) {
					warn("App %q version %q database upgrade to %d aborted, version held: %s", av.app.id, av.Version, version, abort.Reason)
					held = true
					break
				}
				warn("App %q version %q database upgrade error: %v", av.app.id, av.Version, err)
				// A failed migration still consumes its version number - the repair ships
				// as the next one - but its DDL rolled back with the transaction.
				db_app_schema_set(db, version)
			}
			audit_app_schema_migrated(av.app.id, version-1, version)
		}
	} else if schema > database.Schema && database.Downgrade.Function != "" {
		for version := schema; version > database.Schema; version-- {
			debug("Database %q downgrading from schema version %d", path, version)
			if err := av.starlark_db(db, u, database.Downgrade.Function, sl_encode_tuple(version), version-1); err != nil {
				warn("App %q version %q database downgrade error: %v", av.app.id, av.Version, err)
				db_app_schema_set(db, version-1)
			}
			audit_app_schema_migrated(av.app.id, version, version-1)
		}
	}

	// No infra tables on the data DB: the commit-hook and broadcast tables live on
	// the per-app system DB, and a copy here is app-writable and shadows the real
	// one. Never set on the error returns above, so a failed create is retried
	// (#227).
	//
	// An aborted step is the same case: the schema is still behind the app's
	// code, so this handle is NOT ready. Leaving ready false makes the next
	// db_app retake lock(path) and re-run the step, which is what
	// mochi.db.abort documents. Marking it ready sends every later call down
	// the reused-and-ready fast path instead, and the app's new-version code
	// then runs against the old schema until the process restarts.
	if !held {
		db_ready_set(db, database.Schema)
	}

	return db
}

// db_app_locate is where an app version's data database lives and the key its
// handle is cached under. The version is part of the key so two versions of one
// app never share a handle. Shared with admin_migrate, which needs the same key
// to tell a handle it opened from one that was already open.
func db_app_locate(u *User, app *App, av *AppVersion) (string, string) {
	path := fmt.Sprintf("users/%s/%s/db/%s", u.UID, app.id, av.Database.File)
	return path, fmt.Sprintf("%s|%s", filepath.Join(data_dir, path), av.Version)
}

// db_app_system opens the system database (app.db) for an app, brought to its
// current version (db_system_steps). Always available even if the app has no
// declared database file; nil for a uid with no account (user_absent).
func db_app_system(u *User, app *App) *DB {
	if u == nil || app == nil {
		return nil
	}

	path := fmt.Sprintf("users/%s/%s/app.db", u.UID, app.id)
	db, _, _ := db_open_work(path)
	if db == nil || db.absent {
		return nil
	}
	db_bind(db, u, app)
	db_upgrade_file(db, path, db_system_steps)
	return db
}

// db_system_steps are app.db's versioned steps.
var db_system_steps = []func(*DB) error{system_upgrade_1, system_upgrade_2, system_upgrade_3, system_upgrade_4, system_upgrade_5, system_upgrade_6, system_upgrade_7}

// system_upgrade_4 takes out of an app.db laid by a 0.4.181-0.4.195 core, as
// a backup exported by one brings it back, what those cores kept to version
// its access rules, as schema 93 took it out of the server's files
// (registers_drop): the rules kept as removed go, since each would read as a
// denial, and so do the columns. An app.db without them is left as it is.
// Those cores revoked a rule by marking it a denial granted by no one; a rule
// written since by a later core keeps the mark, so only a rule marked that
// still denies with no granter goes. A denial with no granter written since
// cannot be told from a revocation, and goes too.
func system_upgrade_4(db *DB) error {
	return registers_drop(db, "removed", map[string]register_table{
		"access": {[]string{"removed", "writer", "version"}, map[string]any{"grant": 0, "granter": ""}},
	})
}

// system_upgrade_1 lays app.db as it was when it gained a version: the access
// tables, the broadcast state, the commit-hook log and the idempotency cache,
// with the column changes they used to make on every open or first use. It and
// the functions it calls are frozen (db_upgrade_file).
func system_upgrade_1(db *DB) error {
	db.access_setup()
	broadcast_sequence_table_create(db)
	broadcast_received_table_create(db)
	broadcast_log_table_create(db)
	broadcast_acknowledged_table_create(db)
	broadcast_subscribed_table_create(db)
	broadcast_pending_table_create(db)
	commits_table_create(db)
	idempotency_setup(db)
	return nil
}

// db_app_system_upgrade brings one user's app.db files to their current
// version, returning how many it looked at: a restore, which adds them to a
// running server whose apps may already hold handles on the files it replaced.
func db_app_system_upgrade(uid string) int {
	apps, err := os.ReadDir(filepath.Join(data_dir, "users", uid))
	if err != nil {
		return 0
	}
	count := 0
	for _, a := range apps {
		if !a.IsDir() {
			continue
		}
		path := fmt.Sprintf("users/%s/%s/app.db", uid, a.Name())
		if !file_exists(filepath.Join(data_dir, path)) {
			continue
		}
		// Scoped so the handle is closed on every exit: the account is not
		// yet active, so nothing else holds these, and each one left open
		// would hold its descriptors until evicted.
		func() {
			db, _, reused := db_open_work(path)
			if db == nil {
				return
			}
			defer db_discard(db, reused)
			db_upgrade_file(db, path, db_system_steps)
			count++
		}()
	}
	return count
}

// db_app_system_current brings a user's app.db for an app, when there is one,
// to its current version (db_system_steps), and reports whether it is there:
// true with no file, false while a step that failed is still to be tried
// again. The handle is released, not closed: on a request another opener may
// hold the same one - an event's broadcast state, an access check - and
// closing it under them failed their next query.
//
// Every opener of app.db runs the steps (db_app_system), and db_app runs them
// before an app's own create or upgrade function, the one reader of what a
// step moves elsewhere. A sweep of every app.db before the listener opened
// used to guarantee that order instead, at 0.6-0.7 ms a file on every start
// - seconds on a server of thousands of accounts - for files a release had
// usually already brought up to date.
func db_app_system_current(uid string, app string) bool {
	path := fmt.Sprintf("users/%s/%s/app.db", uid, app)
	if !file_exists(filepath.Join(data_dir, path)) {
		return true
	}
	db, _, _ := db_open_work(path)
	if db == nil {
		return false
	}
	defer db.close()
	db_upgrade_file(db, path, db_system_steps)
	return db.integer("pragma user_version") >= len(db_system_steps)
}

// attachment_export_file is the JSON list at the root of an app's file storage
// holding the attachment rows core's per-app store used to keep, written only
// where rows existed. Each entry adds "file", the own row's stored filename (""
// if remote).
const attachment_export_file = "attachments.json"

// system_upgrade_2 moves app.db's attachments table out of core: its rows go to
// attachment_export_file in the app's file storage, then the table is dropped,
// with the thumbnails and previews core made of them. An export that cannot be
// written keeps the table and fails the step, to be tried again.
func system_upgrade_2(db *DB) error {
	present, _ := db.exists("select 1 from sqlite_master where type='table' and name='attachments'")
	if !present {
		return nil
	}
	files := filepath.Join(filepath.Dir(db.path), "files")
	rows, err := db.rows("select * from attachments order by rowid")
	if err != nil {
		return fmt.Errorf("reading the attachments: %w", err)
	}
	if len(rows) > 0 {
		if err := attachment_export_write(files, rows); err != nil {
			return fmt.Errorf("writing %s: %w", filepath.Join(files, attachment_export_file), err)
		}
		info("Attachment export: %d rows of %s exported", len(rows), db.path)
	}
	if err := db.exec_e("drop table if exists attachments"); err != nil {
		return fmt.Errorf("dropping the attachments table: %w", err)
	}
	os.RemoveAll(filepath.Join(files, "thumbnails"))
	os.RemoveAll(filepath.Join(files, "previews"))
	return nil
}

// attachment_export_write writes the rows of one store as attachment_export_file
// under files, atomically, unless an export is already there. The stored
// filename is the one core used: the id, an underscore, and the base of the
// name ("file" when the name has no base).
func attachment_export_write(files string, rows []map[string]any) error {
	target := filepath.Join(files, attachment_export_file)
	if file_exists(target) {
		return nil
	}
	entries := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		entry := map[string]any{}
		for _, column := range []string{"id", "object", "entity", "name", "size", "content_type", "creator", "caption", "description", "rank", "created"} {
			if value, ok := row[column]; ok && value != nil {
				entry[column] = value
			}
		}
		entry["file"] = ""
		id, _ := row["id"].(string)
		name, _ := row["name"].(string)
		entity, _ := row["entity"].(string)
		if id != "" && entity == "" {
			base := filepath.Base(name)
			if base == "" || base == "." || base == ".." || base == string(filepath.Separator) {
				base = "file"
			}
			entry["file"] = id + "_" + base
		}
		entries = append(entries, entry)
	}
	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(files, 0755); err != nil {
		return err
	}
	temporary := target + ".tmp"
	if err := os.WriteFile(temporary, data, 0644); err != nil {
		return err
	}
	if err := os.Rename(temporary, target); err != nil {
		os.Remove(temporary)
		return err
	}
	return nil
}

// db_app_schema_get reads the app database schema version from user_version
// pragma, with the error of a read that failed: an unreadable version is not
// version 0, which would run every upgrade step again over a current database.
func db_app_schema_get(db *DB) (int, error) {
	var version int
	if err := db.internal.QueryRow("pragma user_version").Scan(&version); err != nil {
		return 0, err
	}
	return version, nil
}

// db_app_schema_set writes the app database schema version to user_version pragma
func db_app_schema_set(db *DB, version int) {
	db.exec(fmt.Sprintf("pragma user_version=%d", version))
}

// A database is vacuumed only when both gates hold: db_vacuum_ratio of its
// pages on the freelist and db_vacuum_minimum reclaimable bytes.
// db_vacuum_period throttles the periodic pass, which the per-minute db_manager
// tick would otherwise run.
const (
	db_vacuum_ratio   = 0.25
	db_vacuum_minimum = 8 * 1024 * 1024
	db_vacuum_period  = 3600
)

// db_vacuum_last is the unix time of the most recent periodic pass. Read
// and written only from the single db_manager goroutine, so no lock.
var db_vacuum_last int64

// db_busy_timeout reads a connection's busy timeout in milliseconds. The
// checkpoint and vacuum paths both lower it for their own work, and the value is
// per connection: the driver sets it once when the connection is created and
// implements no ResetSession, so a value left behind rides back into the pool
// and every later caller on that connection inherits it. They read it here and
// put it back with db_busy_timeout_set before releasing.
func db_busy_timeout(conn *sql.Conn) int64 {
	var milliseconds int64
	if err := conn.QueryRowContext(context.Background(), "pragma busy_timeout").Scan(&milliseconds); err != nil {
		return 0
	}
	return milliseconds
}

// db_busy_timeout_set restores a value db_busy_timeout read. Zero means the read
// failed, and leaving the connection as it is beats stamping a guess on it.
func db_busy_timeout_set(conn *sql.Conn, milliseconds int64) {
	if milliseconds <= 0 {
		return
	}
	_, _ = conn.ExecContext(context.Background(), fmt.Sprintf("pragma busy_timeout=%d", milliseconds))
}

// vacuum reclaims free pages from one database past the churn gate. INCREMENTAL
// databases get PRAGMA incremental_vacuum; an auto_vacuum=NONE one converts
// once. Best-effort: errors log at debug, never warn (which emails the admin)
// and never panic.
func (db *DB) vacuum() int64 {
	pages := db.integer("pragma page_count")
	if pages == 0 {
		return 0
	}
	free := db.integer("pragma freelist_count")
	size := db.integer("pragma page_size")
	if float64(free)/float64(pages) < db_vacuum_ratio || free*size < db_vacuum_minimum {
		return 0
	}

	conn, err := db.internal.Conn(context.Background())
	if err != nil {
		debug("Database vacuum unable to get connection for %q: %v", db.path, err)
		return 0
	}
	defer conn.Close()
	// LIFO: the restore runs before the Close that returns this connection.
	defer db_busy_timeout_set(conn, db_busy_timeout(conn))

	run := func(query string) bool {
		if _, err := conn.ExecContext(context.Background(), query); err != nil {
			debug("Database vacuum %q on %q failed: %v", query, db.path, err)
			return false
		}
		return true
	}
	// Reads go through the held connection too: another call on db.internal
	// would need a second connection, which a capped pool (db_connections) may
	// not have to give while this one is held.
	read := func(query string) int {
		var value int
		if err := conn.QueryRowContext(context.Background(), query).Scan(&value); err != nil {
			return 0
		}
		return value
	}

	run("pragma busy_timeout=30000")
	if read("pragma auto_vacuum") == 2 {
		if !run("pragma incremental_vacuum") {
			return 0
		}
	} else {
		if !run("pragma auto_vacuum=INCREMENTAL") || !run("vacuum") {
			return 0
		}
	}
	run("pragma wal_checkpoint(truncate)")

	reclaimed := int64(pages*size - read("pragma page_count")*size)
	info("Database vacuum reclaimed %d bytes from %q", reclaimed, db.path)
	return reclaimed
}

// db_in_use is every cached handle not marked idle, as the vacuum and the WAL
// and integrity watchdogs see them: a counted handle while anyone holds it.
func db_in_use() []*DB {
	databases_lock.Lock()
	defer databases_lock.Unlock()
	open := make([]*DB, 0, len(databases))
	for _, db := range databases {
		if db.closed == 0 {
			open = append(open, db)
		}
	}
	return open
}

// db_vacuum_all vacuums every currently-open database now, returning the count
// and bytes freed. Snapshots the open set under the lock, then vacuums outside
// it.
func db_vacuum_all() (int, int64) {
	open := db_in_use()

	count := 0
	var total int64
	for _, db := range open {
		if n := db.vacuum(); n > 0 {
			count++
			total += n
		}
	}
	return count, total
}

// db_wal_warn_bytes is the WAL size past which the watchdog force-checkpoints
// and, failing that, warns. A healthy WAL is single-digit MB. var so tests can
// lower it.
var db_wal_warn_bytes int64 = 256 * 1024 * 1024

// db_wal_warn_strikes is how many consecutive over-threshold minutes precede a
// warning, so a transient spike the next checkpoint drains never warns.
const db_wal_warn_strikes = 3

var db_wal_strikes sync.Map // db.path -> consecutive over-threshold checks

// db_wal_watchdog force-checkpoints (TRUNCATE) any open DB whose -wal has grown
// past db_wal_warn_bytes, and warns once it stays oversized across
// db_wal_warn_strikes ticks. Best-effort: a reader can block the truncate,
// which the strikes surface.
func db_wal_watchdog() {
	open := db_in_use()

	for _, db := range open {
		if st, err := os.Stat(db.path + "-wal"); err != nil || st.Size() < db_wal_warn_bytes {
			db_wal_strikes.Delete(db.path)
			continue
		}
		// Force a truncate checkpoint to reclaim it.
		if conn, err := db.internal.Conn(context.Background()); err == nil {
			// Short lock-wait: if a reader is starving the checkpoint, waiting
			// won't help (the strike + warn handle the persistent case); an
			// uncontended checkpoint still completes regardless. Restored
			// before release - db.internal is the pool core's own writes use,
			// and db.exec wraps must(), so a connection left at 1 s turns an
			// ordinary contended write into a panicked request.
			restore := db_busy_timeout(conn)
			_, _ = conn.ExecContext(context.Background(), "PRAGMA busy_timeout=1000")
			_, _ = conn.ExecContext(context.Background(), "PRAGMA wal_checkpoint(TRUNCATE)")
			db_busy_timeout_set(conn, restore)
			_ = conn.Close()
		}
		// A transient spike (e.g. a just-finished bootstrap land) drained above
		// and accrues no strike; only a WAL the checkpoint couldn't reclaim does.
		st, err := os.Stat(db.path + "-wal")
		if err != nil || st.Size() < db_wal_warn_bytes {
			db_wal_strikes.Delete(db.path)
			continue
		}
		n := 1
		if v, ok := db_wal_strikes.Load(db.path); ok {
			n = v.(int) + 1
		}
		db_wal_strikes.Store(db.path, n)
		if n == db_wal_warn_strikes {
			warn("Database WAL runaway: %q -wal is %d MB after %d min, checkpoint starved (a long-lived reader pinning an old frame).", db.path, st.Size()/(1024*1024), n)
		}
	}
}

// db_integrity_period is how often each open DB is re-checked for corruption.
var db_integrity_period int64 = 3600

// db_integrity_per_check_maximum bounds how many DBs the watchdog quick_checks per
// tick, so a host with many large DBs spreads the scan load instead of stalling
// on a thundering herd of full-DB checks. var so tests can lift the cap.
var db_integrity_per_check_maximum = 2

// db_integrity_state maps db.path -> last-ok unix time (int64), or the string
// "corrupt" once a DB has been flagged (so it isn't re-scanned or re-alerted).
// Both the proactive watchdog and a reactive background-write fault write
// the "corrupt" marker here, so they share one quarantine + one alert.
var db_integrity_state sync.Map

// db_quarantined reports whether a DB has been flagged corrupt, by the watchdog
// or by a background write. exec_bg skips such a DB so it cannot crash-loop.
// The flag is in-memory: it clears on restart and when the file's directory is
// purged to be replaced or removed (db_purge_prefix), as a restore does.
func db_quarantined(path string) bool {
	v, ok := db_integrity_state.Load(path)
	return ok && v == "corrupt"
}

// db_quarantine flags a DB corrupt and alerts the admin ONCE (only on the
// transition into corrupt), sharing db_integrity_state with the watchdog so a
// reactive quarantine and the proactive scan never double-alert.
func db_quarantine(path, context string, err error) {
	previous, _ := db_integrity_state.Load(path)
	db_integrity_state.Store(path, "corrupt")
	if previous != "corrupt" {
		warn("Database %q corrupt during %s: %v — quarantined; further operations on it are skipped until it is repaired (recover from backup / reseed).", path, context, err)
	}
}

// db_forget drops what this process recorded of the database files under a
// directory, which are about to be replaced or removed: a corruption
// quarantine, which exec_bg and the watchdog honour, the last clean check, the
// WAL strikes and a reported upgrade failure. The records are keyed by the full
// path (prefix) or, for some upgrade failures, by the path under data_dir
// (relative). Without this a user whose quarantined user.db was restored from
// a backup kept the mark until a restart: their background writes were skipped
// and a new corruption of the file went unreported.
func db_forget(prefix, relative string) {
	for _, record := range []*sync.Map{&db_integrity_state, &db_wal_strikes, &db_upgrade_warned} {
		record.Range(func(key, _ any) bool {
			if path, ok := key.(string); ok && (strings.HasPrefix(path, prefix) || strings.HasPrefix(path, relative)) {
				if record == &db_integrity_state && db_quarantined(path) {
					info("Database %q quarantine cleared: its directory was purged to be replaced or removed", path)
				}
				record.Delete(key)
			}
			return true
		})
	}
}

// db_error_is_corruption matches the sqlite errors that mean the file is
// structurally bad — the same set db_quick_check treats as definitive
// corruption (db_snapshot.go).
func db_error_is_corruption(err error) bool {
	if err == nil {
		return false
	}
	message := err.Error()
	return strings.Contains(message, "malformed") ||
		strings.Contains(message, "not a database") ||
		strings.Contains(message, "disk image is malformed") ||
		strings.Contains(message, "corrupt")
}

// db_error_is_transient reports whether err is a RETRYABLE write failure — lock
// contention or storage pressure — rather than a permanent one (schema drift,
// constraint, malformed SQL). It decides how exec_bg words its warning.
// Parallel-queue delivery applies N ops to one peer concurrently, so a lock
// timeout is a normal transient event under load, not a bug.
func db_error_is_transient(err error) bool {
	if err == nil {
		return false
	}
	message := err.Error()
	return strings.Contains(message, "database is locked") ||
		strings.Contains(message, "database table is locked") ||
		strings.Contains(message, "SQLITE_BUSY") ||
		strings.Contains(message, "SQLITE_LOCKED") ||
		strings.Contains(message, "disk I/O error") ||
		strings.Contains(message, "database or disk is full") ||
		strings.Contains(message, "disk is full")
}

// db_integrity_watchdog quick_checks a few due DBs each tick and warns the
// moment one is corrupt. The check is read-only, and a transient open/lock miss
// (ran=false) is ignored rather than read as corruption.
func db_integrity_watchdog() {
	open := db_in_use()

	checked := 0
	for _, db := range open {
		if checked >= db_integrity_per_check_maximum {
			break
		}
		if v, ok := db_integrity_state.Load(db.path); ok {
			if v == "corrupt" {
				continue // already flagged + alerted
			}
			if t, ok := v.(int64); ok && now()-t < db_integrity_period {
				continue // checked clean recently
			}
		}
		result, ran := db_quick_check(db.path)
		if !ran {
			continue // couldn't run (locked/transient) — retry next cycle, no alert
		}
		checked++
		if result == "ok" {
			db_integrity_state.Store(db.path, now())
			continue
		}
		db_integrity_state.Store(db.path, "corrupt")
		warn("Database integrity: %q is corrupt — quick_check: %s. Recover from backup.", db.path, result)
	}
}

func db_manager() {
	for range time.Tick(time.Minute) {
		now := now()
		db_wal_watchdog()
		db_integrity_watchdog()
		queue_watchdog()
		guard("qid prune", nil, func() { qid_prune_due(now) })
		pass := now-db_vacuum_last >= db_vacuum_period
		live := db_evict(now, pass)

		// 2a (primary): reclaim the still-open databases in place. Core
		// DBs and busy user DBs never go idle, so this periodic pass -
		// not the eviction in db_evict - is what keeps them compact.
		if pass {
			for _, db := range live {
				db.vacuum()
			}
			db_vacuum_last = now
		}
	}
}

// db_evict closes every idle handle (db_idle) and, when pass asks, returns the
// others for the vacuum pass.
func db_evict(now int64, pass bool) []*DB {
	// Collect under the lock, but vacuum and close outside it: both can hold a
	// write lock on the file, and must not block every other db_open while
	// they run.
	var evicting, live []*DB
	databases_lock.Lock()
	for _, db := range databases {
		if db_idle(db, now) {
			evicting = append(evicting, db)
			delete(databases, db.key)
		} else if pass {
			live = append(live, db)
		}
	}
	databases_lock.Unlock()

	// 2b: reclaim each idle database at the zero-contention moment just before
	// its handles close.
	for _, db := range evicting {
		db.vacuum()
		db.stmts_close()
		db.internal.Close()
		db.starlark.Close()
	}
	return live
}

// db_idle reports whether db_manager may close a handle: marked idle over a
// minute ago and, for a counted handle, held by no one. Called under
// databases_lock.
func db_idle(db *DB, now int64) bool {
	return db.closed > 0 && db.closed < now-60 && !(db.counted && db.holders > 0)
}

// db_release marks a handle idle when this caller is the one that opened it, so
// db_manager's 60 s eviction can reclaim it - db_open_work creates every handle
// with closed == 0, which means eviction is opt-in and a sweep that never
// releases pins every database it touched for the life of the process.
//
// A reused handle belongs to whoever opened it first and is left alone:
// eviction closes both pools, so releasing one still in use would pull the
// database out from under another request.
func db_release(db *DB, reused bool) {
	if db != nil && !reused {
		db.close()
	}
}

// db_cached reports whether a handle is already open under key. Callers that
// reach a database through db_app, which does not report reuse, use this to
// tell a handle they opened from one that was already there.
func db_cached(key string) bool {
	databases_lock.Lock()
	defer databases_lock.Unlock()
	_, found := databases[key]
	return found
}

func db_open(file string) *DB {
	db, _, _ := db_open_work(file)
	return db
}

// db_path_contained reports whether an already-joined path is still inside the
// data directory. filepath.Join resolves ".." lexically, so a component
// carrying one escapes; every component is constrained elsewhere, and this is
// the one place every database path passes through. Lexical only - a symlink
// out of the directory resolves.
func db_path_contained(path string) bool {
	// Rel cleans both arguments, so an operator config carrying a trailing
	// slash or an interior ".." needs no separate tidying here.
	relative, err := filepath.Rel(data_dir, path)
	if err != nil {
		return false
	}
	return relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator))
}

func db_open_work(file string, keys ...string) (*DB, bool, bool) {
	path := filepath.Join(data_dir, file)
	if !db_path_contained(path) {
		warn("Database refusing to open %q: outside the data directory", file)
		return nil, false, false
	}
	key := path
	if len(keys) > 0 && keys[0] != "" {
		key = keys[0]
	}

	// A database in the storage of a uid with no account is never opened or
	// made (user_absent). Before the cache: a handle an opener made while a
	// purge ran is not handed out after it.
	owner := storage_user(file)
	if user_absent(owner) {
		return db_absent(key, path), false, false
	}

	databases_lock.Lock()
	db, found := databases[key]
	if found {
		// Touch back to in-use while still under the lock the
		// pruning loop reads `closed` under.
		db.closed = 0
		db.holders++
	}
	databases_lock.Unlock()
	if found {
		//debug("Database reusing already open %q", path)
		return db, false, true
	}

	// Made, opened and cached under the owner's storage lock, and only while
	// they have an account: an opener that passed the check above before a
	// purge forgot the user would otherwise cache its handle after the purge's
	// db_purge_prefix, and the handle's next connection lay -wal and -shm in
	// the directory being removed. A server-wide database holds nothing.
	release := storage_hold(owner)
	defer release()
	if user_absent(owner) {
		return db_absent(key, path), false, false
	}

	created := false
	if !file_exists(path) {
		//debug("Database creating %q", path)
		made, err := db_file_make(owner, path)
		if errors.Is(err, error_user_absent) {
			return db_absent(key, path), false, false
		}
		if err != nil {
			warn("Database unable to create %q: %v", path, err)
			return nil, false, false
		}
		created = made
	}

	//debug("Database opening %q", path)
	internal_db, err := sqlitedrv.Open(db_source(path), db_setup_conn)
	if err != nil {
		warn("Database unable to open %q: %v", path, err)
		return nil, false, false
	}
	if limit, found := db_connections[file]; found {
		internal_db.SetMaxOpenConns(limit)
		internal_db.SetMaxIdleConns(limit)
	}
	starlark_db, err := sqlitedrv.Open(db_source(path), db_setup_conn_starlark)
	if err != nil {
		internal_db.Close()
		warn("Database unable to open Starlark pool for %q: %v", path, err)
		return nil, false, false
	}
	db = &DB{
		key:      key,
		path:     path,
		internal: sqlx.NewDb(internal_db, "sqlite3"),
		starlark: sqlx.NewDb(starlark_db, "sqlite3"),
	}

	databases_lock.Lock()
	if existing, found := databases[key]; found {
		existing.closed = 0
		existing.holders++
		databases_lock.Unlock()
		db.internal.Close()
		db.starlark.Close()
		return existing, false, true
	}
	db.holders = 1
	databases[key] = db
	databases_lock.Unlock()

	return db, created, false
}

// db_source is the name a pool opens path by: read-write without create, so a
// connection opened after the file is gone fails instead of laying an empty
// database where it was. db_open_work makes every file first (db_file_make),
// so nothing else creates one; without this, a pool's lazy first connection
// for a user whose purge was emptying their directory made the file again
// and left the directory behind (user_delete). The characters a URI
// reads as its own are written escaped.
func db_source(path string) string {
	return "file:" + db_escaped(path) + "?mode=rw"
}

// db_source_read is db_source for a read-only open of path, escaped the same
// way: a "?" or "#" in a name otherwise ends the path there, and opens another
// file or none. A caller adds its own "&_pragma=" parameters.
func db_source_read(path string) string {
	return "file:" + db_escaped(path) + "?mode=ro"
}

// db_escaped is path as a "file:" URI names it, the characters a URI reads as
// its own written escaped.
func db_escaped(path string) string {
	return strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(filepath.ToSlash(path))
}

// db_file_make makes a new database's directory and file, answering whether
// this call made the file. One in a user's storage is made under their
// storage lock, which the caller holds (db_open_work), and refused with
// error_user_absent when the uid has no account (storage_hold).
func db_file_make(owner, path string) (bool, error) {
	if user_absent(owner) {
		return false, error_user_absent
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return false, err
	}
	return db_file_create(path)
}

// storage_user answers the uid whose storage holds a database named relative
// to the data directory, or "" for a server-wide one.
func storage_user(file string) string {
	rest, found := strings.CutPrefix(filepath.ToSlash(file), "users/")
	if !found {
		return ""
	}
	uid, _, nested := strings.Cut(rest, "/")
	if !nested {
		return ""
	}
	return uid
}

// db_absent is the handle on a database of a uid with no account
// (user_absent): it is not cached, its pools refuse every connection, so every
// read fails with error_user_absent, and exec drops its write rather than
// panicking on it, as the account it was for is not there. Work that resolved
// a user before their purge, or that names a uid no account holds, meets this
// rather than laying a directory for nobody.
func db_absent(key, path string) *DB {
	return &DB{key: key, path: path, internal: db_refusal, starlark: db_refusal, absent: true}
}

// db_refusal is the pool behind every db_absent handle, one for the process
// and never closed.
var db_refusal = sqlx.NewDb(sql.OpenDB(refusal_connector{}), "sqlite3")

// refusal_connector refuses every connection with error_user_absent.
type refusal_connector struct{}

func (refusal_connector) Connect(context.Context) (driver.Conn, error) {
	return nil, error_user_absent
}

func (refusal_connector) Driver() driver.Driver { return refusal_driver{} }

// refusal_driver is refusal_connector's driver, refusing as it does.
type refusal_driver struct{}

func (refusal_driver) Open(string) (driver.Conn, error) { return nil, error_user_absent }

// db_file_create makes the file for a new database, answering whether this
// call made it. Openers racing to a new database can each find it missing: a
// file another made meanwhile is left as it is, since it may already hold the
// database and emptying it under that opener's connections locks every
// opener after it out.
func db_file_create(path string) (bool, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0644)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, f.Close()
}

// db_transient_dbs are the host-local core DBs whose contents are re-derived
// after loss (queue from journals, sessions by re-auth, peers by re-discovery),
// so a corrupt one is rebuilt fresh. Cold DBs are deliberately absent: those
// need operator restore.
var db_transient_dbs = []string{"queue", "sessions", "peers"}

// db_rebuilt_dbs are the core DBs an operator may delete to have them filled
// again from the network (the directory by republishing and sync, the worlds
// by their next announcements): a missing one is laid again by db_create.
var db_rebuilt_dbs = []string{"directory", "world"}

// db_heal_transient deletes a corrupt transient core DB at startup so it
// rebuilds fresh, and returns the transient and rebuilt DBs now missing, which
// the caller lays fresh with db_create. None on a healthy start.
func db_heal_transient() []string {
	var missing []string
	for _, name := range db_rebuilt_dbs {
		if !file_exists(filepath.Join(data_dir, "db", name+".db")) {
			missing = append(missing, name)
		}
	}
	for _, name := range db_transient_dbs {
		path := filepath.Join(data_dir, "db", name+".db")
		if !file_exists(path) {
			missing = append(missing, name)
			continue
		}
		if result, ran := db_quick_check(path); ran && result != "ok" {
			warn("Transient core DB %q corrupt at startup (%s) — deleting so it rebuilds fresh; its data is re-derived (queue from journals / sessions re-auth / peers re-discovery).", path, result)
			for _, suffix := range []string{"", "-wal", "-shm"} {
				_ = os.Remove(path + suffix)
			}
			missing = append(missing, name)
		}
	}
	return missing
}

func db_start() bool {
	fresh := !file_exists(filepath.Join(data_dir, "db", "users.db"))
	db_prepare(fresh)
	go db_manager()
	return fresh
}

// db_prepare brings the server-wide databases to the current schema at
// startup: a new install's laid whole, an existing install's upgraded.
func db_prepare(fresh bool) {
	// db_create must NOT run over every database on an existing install: it
	// would recreate a missing migrated DB with only its base schema, after
	// which db_upgrade skips its migrations (the version already reads current)
	// and leaves the schema silently incomplete, and it would meet older tables
	// with statements for their newer shapes. Only the DBs found missing are
	// laid, fresh; db_upgrade then brings the rest up, and its steps leave a
	// freshly laid DB as it is.
	missing := db_heal_transient()
	switch {
	case fresh:
		db_create()
	case len(missing) > 0:
		db_create(missing...)
		db_upgrade()
	default:
		db_upgrade()
	}
}

func db_upgrade() {
	db_migrating.Add(1)
	defer db_migrating.Add(-1)
	schema := atoi(setting_get("schema", ""), 1)

	if schema > schema_version {
		panic(fmt.Sprintf("Database schema version %d is newer than this server supports (version %d). Downgrade is not supported.", schema, schema_version))
	}

	for schema < schema_version {
		next := schema + 1
		info("Upgrading database schema from version %d to %d", schema, next)
		switch next {
		// Future migrations: add `case N: db_upgrade_N()`, bump schema_version, and
		// provide the matching db_upgrade_N.
		case 2:
			db_upgrade_2()
		case 3:
			db_upgrade_3()
		case 4:
			db_upgrade_4()
		case 5:
			db_upgrade_5()
		case 6:
			db_upgrade_6()
		case 7:
			db_upgrade_7()
		case 8:
			db_upgrade_8()
		case 9:
			db_upgrade_9()
		case 10:
			db_upgrade_10()
		case 11:
			db_upgrade_11()
		case 12:
			db_upgrade_12()
		case 13:
			db_upgrade_13()
		case 14:
			db_upgrade_14()
		case 15:
			db_upgrade_15()
		case 16:
			db_upgrade_16()
		case 17:
			db_upgrade_17()
		case 18:
			db_upgrade_18()
		case 19:
			db_upgrade_19()
		case 20:
			db_upgrade_20()
		case 21:
			db_upgrade_21()
		case 22:
			db_upgrade_22()
		case 23:
			db_upgrade_23()
		case 24:
			db_upgrade_24()
		case 25:
			db_upgrade_25()
		case 26:
			db_upgrade_26()
		case 27:
			db_upgrade_27()
		case 28:
			db_upgrade_28()
		case 29:
			db_upgrade_29()
		case 30:
			db_upgrade_30()
		case 31:
			db_upgrade_31()
		case 32:
			db_upgrade_32()
		case 33:
			db_upgrade_33()
		case 34:
			db_upgrade_34()
		case 35:
			db_upgrade_35()
		case 36:
			db_upgrade_36()
		case 37:
			db_upgrade_37()
		case 38:
			db_upgrade_38()
		case 39:
			db_upgrade_39()
		case 40:
			db_upgrade_40()
		case 41:
			db_upgrade_41()
		case 42:
			db_upgrade_42()
		case 43:
			db_upgrade_43()
		case 44:
			db_upgrade_44()
		case 45:
			db_upgrade_45()
		case 46:
			db_upgrade_46()
		case 47:
			db_upgrade_47()
		case 48:
			db_upgrade_48()
		case 49:
			db_upgrade_49()
		case 50:
			db_upgrade_50()
		case 51:
			db_upgrade_51()
		case 52:
			db_upgrade_52()
		case 53:
			db_upgrade_53()
		case 54:
			db_upgrade_54()
		case 55:
			db_upgrade_55()
		case 56:
			db_upgrade_56()
		case 57:
			db_upgrade_57()
		case 58:
			db_upgrade_58()
		case 59:
			db_upgrade_59()
		case 60:
			db_upgrade_60()
		case 61:
			db_upgrade_61()
		case 62:
			db_upgrade_62()
		case 63:
			db_upgrade_63()
		case 64:
			db_upgrade_64()
		case 65:
			db_upgrade_65()
		case 66:
			db_upgrade_66()
		case 67:
			db_upgrade_67()
		case 68:
			db_upgrade_68()
		case 69:
			db_upgrade_69()
		case 70:
			db_upgrade_70()
		case 71:
			db_upgrade_71()
		case 72:
			db_upgrade_72()
		default:
			panic(fmt.Sprintf("No upgrade path for schema version %d", next))
		}
		setting_set("schema", fmt.Sprintf("%d", next))
		schema = next
	}
}

// db_upgrade_2 adds the per-recipient delivery health table to queue.db
// on existing installs; db_create carries the same table for fresh ones
// and transient rebuilds.
func db_upgrade_2() {
	queue := db_open("db/queue.db")
	queue.exec("create table if not exists health ( recipient text not null primary key, failures integer not null default 0, denials integer not null default 0, success integer not null default 0, since integer not null default 0, suspended integer not null default 0, probed integer not null default 0 )")
}

// db_upgrade_3 added a directory binding column that db_upgrade_4 drops again.
// The version shipped and ran on production, so it is spent: keep the no-op so
// a server still at schema 2 walks the same path production did.
func db_upgrade_3() {
}

// db_upgrade_4 collapses the directory row's three signatures into one over the
// whole row, peer included. Stored rows keep routing (verified only on
// arrival); rows from hosts that have not upgraded fail the check and age out.
func db_upgrade_4() {
	directory := db_open("db/directory.db")
	for _, column := range []string{"attestation", "binding"} {
		if have, _ := directory.exists("select 1 from pragma_table_info('entries') where name=?", column); have {
			directory.exec("alter table entries drop column " + column)
		}
	}
	// The row now stores the announcement it came from, so it can be
	// re-verified and re-served without a second signature.
	for _, column := range []string{"message", "expires"} {
		if have, _ := directory.exists("select 1 from pragma_table_info('entries') where name=?", column); !have {
			directory.exec("alter table entries add column " + column + " text not null default ''")
		}
	}
}

// db_upgrade_5 binds an API token to one action and entity: the recorded scopes
// were never enforced, so an RSS feed URL was a full-privilege credential for
// its app. Scoped tokens (the RSS family) are revoked and reminted bound on
// next use; unscoped ones are deliberate user-created API tokens and keep
// working.
func db_upgrade_5() {
	users := db_open("db/users.db")
	for _, column := range []string{"action", "entity"} {
		if have, _ := users.exists("select 1 from pragma_table_info('tokens') where name=?", column); !have {
			users.exec("alter table tokens add column " + column + " text not null default ''")
		}
	}

	rows, _ := users.rows("select hash from tokens where scopes not in ('', '[]', 'null')")
	if len(rows) == 0 {
		return
	}
	sessions := db_open("db/sessions.db")
	for _, row := range rows {
		hash, _ := row["hash"].(string)
		if hash == "" {
			continue
		}
		users.exec("delete from tokens where hash = ?", hash)
		sessions.exec("delete from accesses where hash = ?", hash)
	}
	info("Revoked %d scoped API token(s) that predate action binding; feed URLs will be reissued on next use", len(rows))
}

func (db *DB) close() {
	// db_app_system returns nil when the user, the app or the file is missing,
	// and its callers guard for that after taking the defer. Tolerating nil here
	// means the defer is correct wherever it is placed.
	if db == nil {
		return
	}
	databases_lock.Lock()
	if db.holders > 0 {
		db.holders--
	}
	if !db.counted || db.holders == 0 {
		db.closed = now()
	}
	databases_lock.Unlock()
}

// db_ready reports whether db_app has finished schema create/upgrade on this
// handle (#227), bringing it to the given app schema. See the DB.ready field
// comment.
func db_ready(db *DB, schema int) bool {
	databases_lock.Lock()
	r := db.ready && db.schema == schema
	databases_lock.Unlock()
	return r
}

func db_ready_set(db *DB, schema int) {
	databases_lock.Lock()
	db.ready = true
	db.schema = schema
	databases_lock.Unlock()
}

// db_app_unready takes the ready mark off every handle open on a user's
// databases for an app, of any version, so the next db_app of each reads the
// file's version afresh and brings a file wound back since up to the app's
// schema (mochi.development.reread). A handle in use stays open; only the fast
// path is withdrawn. Answers how many handles it marked.
func db_app_unready(u *User, app string) int {
	prefix := filepath.Join(data_dir, "users", u.UID, app, "db") + string(filepath.Separator)
	marked := 0
	databases_lock.Lock()
	for key, db := range databases {
		if db.ready && strings.HasPrefix(key, prefix) {
			db.ready = false
			marked++
		}
	}
	databases_lock.Unlock()
	return marked
}

// db_bind associates a pooled handle with its user/app identity once. The pool
// key embeds both, so the values never change for a handle; binding under
// databases_lock keeps concurrent holders from racing (#227). Also heals an
// unbound cached handle.
func db_bind(db *DB, u *User, app *App) {
	databases_lock.Lock()
	if db.user == nil {
		db.user = u
		db.app = app
	}
	databases_lock.Unlock()
}

// db_purge_prefix closes and evicts every cached DB under the given directory,
// and forgets what was recorded of its files (db_forget). Call it before
// removing or replacing a directory so stale handles cannot be reused for I/O.
func db_purge_prefix(dir string) {
	prefix := filepath.Join(data_dir, dir)
	if !strings.HasSuffix(prefix, string(os.PathSeparator)) {
		prefix += string(os.PathSeparator)
	}
	var closers []*sqlx.DB
	databases_lock.Lock()
	for key, db := range databases {
		if strings.HasPrefix(db.path, prefix) {
			closers = append(closers, db.internal, db.starlark)
			delete(databases, key)
		}
	}
	databases_lock.Unlock()
	for _, h := range closers {
		h.Close()
	}
	db_forget(prefix, filepath.Clean(dir)+string(os.PathSeparator))
}

// db_statement_cache_maximum bounds the per-DB prepared-statement cache. On
// overflow the whole cache is flushed, so dynamically-built SQL can't grow it
// without bound. Closing a statement is safe while one of its uses is in
// flight, but waits for every such use to finish, which on a full pool may be
// a wait for a connection with no deadline: the flushed statements are closed
// off the cache's lock (statements_close). A var so tests can shorten it.
var db_statement_cache_maximum = 512

// prepared returns a cached prepared statement on the internal pool, or nil to
// fall back to the uncached path. These are pool-level and never used inside a
// transaction, so they cannot leak a write out of one. A statement not yet
// cached is prepared within ctx and outside statement_lock: preparing waits for
// a pooled connection, and under the lock a full pool held every caller of the
// database, those whose statements were cached included, past their deadlines.
func (db *DB) prepared(ctx context.Context, query string) *sqlx.Stmt {
	// Never cache while a migration runs, and never cache schema introspection: a
	// cached statement carries a stale schema view on a pooled connection, which
	// made a table_info guard miss a present column and re-run its ALTER (#10).
	if db_migrating.Load() > 0 || sql_is_introspection(query) {
		return nil
	}
	db.statement_lock.Lock()
	st, ok := db.statement_cache[query]
	generation := db.statement_generation
	db.statement_lock.Unlock()
	if ok {
		return st
	}
	st, err := db.internal.PreparexContext(ctx, query)
	if err != nil {
		return nil // fall back to the uncached path
	}
	db.statement_lock.Lock()
	// The cache was emptied while this was prepared - after DDL, or on
	// eviction - so the statement may carry the schema from before it: used
	// once, never kept.
	if db.statement_generation != generation || db_migrating.Load() > 0 {
		db.statement_lock.Unlock()
		st.Close()
		return nil
	}
	// Another caller may have prepared the same statement meanwhile.
	if held, ok := db.statement_cache[query]; ok {
		db.statement_lock.Unlock()
		st.Close()
		return held
	}
	var flushed map[string]*sqlx.Stmt
	if len(db.statement_cache) >= db_statement_cache_maximum {
		flushed = db.statement_cache
		db.statement_cache = nil
		db.statement_generation++
	}
	if db.statement_cache == nil {
		db.statement_cache = make(map[string]*sqlx.Stmt)
	}
	db.statement_cache[query] = st
	db.statement_lock.Unlock()
	if flushed != nil {
		go statements_close(flushed)
	}
	return st
}

// stmts_close closes every cached prepared statement. Called from the
// db_manager eviction path before the pool is closed, and after DDL. The cache
// is emptied under its lock and the statements closed off it, so callers of
// the database are not held while each closing statement waits out its uses.
func (db *DB) stmts_close() {
	db.statement_lock.Lock()
	cached := db.statement_cache
	db.statement_cache = nil
	db.statement_generation++
	db.statement_lock.Unlock()
	statements_close(cached)
}

// statements_close closes statements no longer in a cache.
func statements_close(statements map[string]*sqlx.Stmt) {
	for _, st := range statements {
		st.Close()
	}
}

// statement_closed reports database/sql's "statement is closed" sentinel, which
// a cached statement hits when a concurrent stmts_close beats the caller. The
// helpers retry uncached. The sentinel is unexported, so match on its stable
// message.
func statement_closed(err error) bool {
	return err != nil && strings.Contains(err.Error(), "statement is closed")
}

// db_migrating is >0 while a schema migration runs (db_create/db_upgrade).
// prepared() returns nil during that window so every migration statement
// is prepared fresh, never carrying a stale schema view across the
// migration's DDL (#10). A counter so nested migrations compose.
var db_migrating atomic.Int32

// sql_is_introspection reports whether a query reads schema metadata. Such a
// query must never be cached: a stale schema view breaks migration idempotency
// guards (#10).
func sql_is_introspection(query string) bool {
	q := strings.ToLower(query)
	// Plain "pragma", not "pragma_": mochi.db.table and mochi.db.indexes emit the
	// bare statement form (PRAGMA table_info(x)), which matched none of the
	// vtable spellings and so was cached - the exact stale-schema case below.
	// Over-matching only costs a statement its cache entry.
	return strings.Contains(q, "pragma") ||
		strings.Contains(q, "sqlite_master") ||
		strings.Contains(q, "sqlite_schema")
}

// sql_is_schema reports whether a statement changes the schema (DDL), which
// invalidates the prepared-statement cache: statements compiled against the old
// schema return stale or empty results afterwards, so the cache is flushed.
func sql_is_schema(query string) bool {
	verb, _ := sql_take_word(sql_strip_lead(query))
	switch strings.ToUpper(verb) {
	case "ALTER", "CREATE", "DROP", "REINDEX":
		return true
	}
	return false
}

// exec runs a write and panics (via must) on any sqlite error — the fail-fast
// contract for foreground/request and startup callers. Background goroutines
// must use exec_bg instead so one corrupt user DB can't crash the multi-user
// process.
func (db *DB) exec(query string, values ...any) {
	// An absent user's handle has nowhere to write, and the account the write
	// was for is not there (db_absent).
	if db != nil && db.absent {
		return
	}
	must(db.exec_e(query, values...))
}

// create runs a table or index DDL only when sqlite_master does not already
// carry that object, which is what the defensive creates on the send and
// receive paths need. Two measured reasons, neither of them the write lock - a
// no-op "create ... if not exists" takes none, verified against a held one:
//
// Cost: exec_e sends anything beginning CREATE down its schema branch, which
// closes every prepared statement this handle has cached. The broadcast paths
// call these creates per event, so the cache was being thrown away on each one.
//
// Safety: when the table really IS missing - a fresh app database taking its
// first concurrent writes - the callers race, and SQLite answers all but one
// "database is locked" at once rather than waiting out its busy timeout,
// because a read that has to become a write cannot safely block. The lock
// leaves exactly one caller to do the real create.
//
// Re-checked rather than remembered, so a table something else drops is created
// again. Its own lock rather than lock(db.path): the schema setups hold that one
// while they call these creates, and a mutex is not reentrant.
func (db *DB) create(name string, ddl string) {
	if db.holds(name) {
		return
	}
	l := lock("create " + db.path)
	l.Lock()
	defer l.Unlock()
	if db.holds(name) {
		return
	}
	db.exec(ddl)
}

// holds reports whether this database already carries a table or index of that
// name.
func (db *DB) holds(name string) bool {
	held, _ := db.exists("select 1 from sqlite_master where name=?", name)
	return held
}

// lacks reports whether a table is absent or lacks one of the columns named,
// as one a crafted restore bundle brings may: a read naming them finds
// nothing in it to use. A generated column is among the table's columns, as
// a read may name it. The error is a schema that could not be read.
func (db *DB) lacks(table string, columns ...string) (bool, error) {
	rows, err := db.rows("select name from pragma_table_xinfo(?)", table)
	if err != nil {
		return false, err
	}
	held := map[string]bool{}
	for _, row := range rows {
		held[strings.ToLower(row_string(row, "name"))] = true
	}
	for _, column := range columns {
		if !held[column] {
			return true, nil
		}
	}
	return false, nil
}

// exec_e is exec that RETURNS the sqlite error instead of panicking. Same
// prepared-cache + DDL-flush behaviour; the caller decides how to handle the
// error. Used by exec_bg (and any other path that needs to recover rather than
// die on a DB fault).
func (db *DB) exec_e(query string, values ...any) error {
	return db.exec_context(context.Background(), query, values...)
}

// exec_context is exec_e bounded by ctx: a wait for a pooled connection, and a
// wait out the busy timeout for the write lock, both end when ctx does.
func (db *DB) exec_context(ctx context.Context, query string, values ...any) error {
	// DDL changes the schema, which invalidates cached statements; run it
	// uncached and flush. (Migrations run DDL through db.exec.)
	if sql_is_schema(query) {
		if _, err := db.internal.ExecContext(ctx, query, values...); err != nil {
			return err
		}
		db.stmts_close()
		return nil
	}
	if st := db.prepared(ctx, query); st != nil {
		if _, err := st.ExecContext(ctx, values...); !statement_closed(err) {
			return err
		}
		// cached statement closed by a concurrent cache flush; retry uncached
	}
	_, err := db.internal.ExecContext(ctx, query, values...)
	return err
}

// exec_bg is the background-safe write: it never panics, so a corrupt user DB
// cannot take down the process. A quarantined DB is skipped; a corruption error
// quarantines it and alerts once. `context` names the operation for the alert.
//
// Returns nothing. It used to report a wrote/retryable/skipped tri-state for a
// consumer that decided whether to retry; that consumer went in July 2026, and
// every one of the callers left discards the result. A retryable failure is
// reported in the warning and nowhere else.
func (db *DB) exec_bg(context, query string, values ...any) {
	if db == nil || db.absent || db_quarantined(db.path) {
		return
	}
	if err := db.exec_e(query, values...); err != nil {
		if db_error_is_corruption(err) {
			db_quarantine(db.path, context, err)
			return
		}
		if db_error_is_transient(err) {
			// Retryable: the failure is lock contention or storage pressure, so
			// the same statement could succeed later.
			warn("Background DB write failed (%s, retryable) on %q: %v", context, db.path, err)
			return
		}
		warn("Background DB write failed (%s) on %q: %v", context, db.path, err)
	}
}

func (db *DB) exists(query string, values ...any) (bool, error) {
	var r *sql.Rows
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		r, err = st.Query(values...)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			r, err = db.internal.Query(query, values...)
		}
	} else {
		r, err = db.internal.Query(query, values...)
	}
	if err != nil {
		return false, err
	}
	defer r.Close()
	if r.Next() {
		return true, nil
	}
	// Next reports false for an error met reading the first row as well as for
	// no row: only Err tells them apart, and a failed read is not "absent".
	return false, r.Err()
}

// integer returns the first column as an integer, or 0 on error
func (db *DB) integer(query string, values ...any) int {
	var result int
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		err = st.QueryRow(values...).Scan(&result)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			err = db.internal.QueryRow(query, values...).Scan(&result)
		}
	} else {
		err = db.internal.QueryRow(query, values...).Scan(&result)
	}
	if err != nil {
		return 0
	}
	return result
}

// integer64 reads a single integer column as int64, so a value beyond the
// 32-bit range is not truncated on the 32-bit builds. Returns 0 on
// no-row/error.
//
//lint:ignore U1000 exists to stop a >2.1e9 column being truncated on the 32-bit armhf and armv7hl builds
func (db *DB) integer64(query string, values ...any) int64 {
	var result int64
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		err = st.QueryRow(values...).Scan(&result)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			err = db.internal.QueryRow(query, values...).Scan(&result)
		}
	} else {
		err = db.internal.QueryRow(query, values...).Scan(&result)
	}
	if err != nil {
		return 0
	}
	return result
}

func (db *DB) row(query string, values ...any) (map[string]any, error) {
	var r *sqlx.Rows
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		r, err = st.Queryx(values...)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			r, err = db.internal.Queryx(query, values...)
		}
	} else {
		r, err = db.internal.Queryx(query, values...)
	}
	if err != nil {
		return nil, err
	}
	defer r.Close()

	if !r.Next() {
		// No row, unless reading for one failed.
		return nil, r.Err()
	}

	row := make(map[string]any)
	if err = r.MapScan(row); err != nil {
		return nil, err
	}

	for i, v := range row {
		if bytes, ok := v.([]byte); ok {
			row[i] = string(bytes)
		}
	}
	return row, nil
}

// rows answers every row of a query. A read that fails part way answers the
// rows before the failure with its error, so they are not taken for them all.
func (db *DB) rows(query string, values ...any) ([]map[string]any, error) {
	var results []map[string]any

	var r *sqlx.Rows
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		r, err = st.Queryx(values...)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			r, err = db.internal.Queryx(query, values...)
		}
	} else {
		r, err = db.internal.Queryx(query, values...)
	}
	if err != nil {
		return nil, err
	}
	defer r.Close()

	for r.Next() {
		row := make(map[string]any)
		if err = r.MapScan(row); err != nil {
			return nil, err
		}
		for i, v := range row {
			if bytes, ok := v.([]byte); ok {
				row[i] = string(bytes)
			}
		}
		results = append(results, row)
	}
	return results, r.Err()
}

func (db *DB) scan(out any, query string, values ...any) bool {
	var err error
	if st := db.prepared(context.Background(), query); st != nil {
		err = st.QueryRowx(values...).StructScan(out)
		if statement_closed(err) {
			// cached statement closed by a concurrent cache flush; retry uncached
			err = db.internal.QueryRowx(query, values...).StructScan(out)
		}
	} else {
		err = db.internal.QueryRowx(query, values...).StructScan(out)
	}
	if err != nil {
		if err == sql.ErrNoRows {
			return false
		}
		info("DB scan error: %v", err)
		return false
	}
	return true
}

func (db *DB) scans(out any, query string, values ...any) error {
	if st := db.prepared(context.Background(), query); st != nil {
		if err := st.Select(out, values...); !statement_closed(err) {
			return err
		}
		// cached statement closed by a concurrent cache flush; retry uncached
	}
	return db.internal.Select(out, query, values...)
}

// starlark_db runs one of the app's database lifecycle functions and stamps
// user_version in a single transaction on a dedicated connection, so a crash
// cannot leave a partial schema (#227). The connection is the thread's
// "lifecycle" local, so mochi.db.* calls run on it and never re-enter db_app,
// whose lock this call holds.
func (av *AppVersion) starlark_db(db *DB, u *User, function string, args sl.Tuple, stamp int) error {
	pool, err := sqlitedrv.Open(db_source(db.path), db_setup_conn_lifecycle)
	if err != nil {
		return fmt.Errorf("lifecycle open: %w", err)
	}
	lifecycle := sqlx.NewDb(pool, "sqlite3")
	defer lifecycle.Close()

	ctx := context.Background()
	conn, err := lifecycle.Connx(ctx)
	if err != nil {
		return fmt.Errorf("lifecycle connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "begin immediate"); err != nil {
		return fmt.Errorf("lifecycle begin: %w", err)
	}
	committed := false
	// Roll back on any failure or panic. A no-op error after a successful
	// commit, silently dropped.
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "rollback")
		}
	}()

	s := av.starlark()
	s.set("app", av.app)
	s.set("user", u)
	s.set("owner", u)
	s.set("database", db)
	s.set("lifecycle", conn)
	if _, err := s.call(function, args); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("pragma user_version=%d", stamp)); err != nil {
		return fmt.Errorf("lifecycle stamp: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "commit"); err != nil {
		return fmt.Errorf("lifecycle commit: %w", err)
	}
	committed = true
	return nil
}

// db_lifecycle_conn returns the dedicated lifecycle connection when the
// current Starlark call is a database lifecycle function, else nil. The
// mochi.db builtins prefer it so their statements join the lifecycle
// transaction (and see its uncommitted DDL) instead of running on the pool.
func db_lifecycle_conn(t *sl.Thread) *sqlx.Conn {
	conn, _ := t.Local("lifecycle").(*sqlx.Conn)
	return conn
}

// db_for_thread resolves the correct per-user database for the current Starlark
// thread, applying the same authentication-vs-routing rules used by
// mochi.db.execute and mochi.db.transaction. Returns the DB, or an error
// describing why the lookup failed.
func db_for_thread(t *sl.Thread) (*DB, error) {
	// Inside a database lifecycle function the handle is already resolved —
	// and this goroutine holds lock(path), so re-entering db_app below would
	// self-deadlock. The query builtins check db_lifecycle_conn first and
	// never reach this; the local is insurance for any other resolver caller.
	if db, ok := t.Local("database").(*DB); ok && db != nil {
		return db, nil
	}

	db_user, err := principal_storage(t)
	if err != nil {
		return nil, err
	}

	app, _ := t.Local("app").(*App)
	if app == nil {
		return nil, fmt.Errorf("unknown app")
	}

	db := db_app(db_user, app)
	if db == nil {
		if user_absent(db_user.UID) {
			return nil, error_user_absent
		}
		return nil, fmt.Errorf("app has no database configured")
	}
	return db, nil
}

// mochi.db.execute/exists/query/row/rows(sql, params...) -> int/bool/list/dict/list: Execute database query (execute returns rows affected)
func api_db_query(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 {
		return sl_error(fn, "syntax: <SQL statement: string>, [parameters: variadic strings]")
	}

	query, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid SQL statement %q", query)
	}

	if reason := db_starlark_sql_blocked(query); reason != "" {
		return sl_error(fn, "%s", reason)
	}

	// The read APIs must not smuggle a write: reads and writes have distinct
	// semantics (return values, hooks), so a mutation through row/rows/exists
	// is always a mistake. Reject it — writes go through mochi.db.execute (or
	// mochi.db.transaction).
	switch fn.Name() {
	case "mochi.db.exists", "mochi.db.row", "mochi.db.rows":
		if sql_is_mutating(query) {
			return sl_error(fn, "%s cannot run a mutating statement (INSERT/UPDATE/DELETE/REPLACE); use mochi.db.execute", fn.Name())
		}
	}

	as, err := db_parameters(args[1:])
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// Inside a database lifecycle function, statements run on the dedicated
	// lifecycle connection so they join its transaction (and don't re-enter
	// db_app, whose lock this goroutine holds — #227). Its rollback is owned
	// by starlark_db, not the per-call defensive rollback below.
	conn := db_lifecycle_conn(t)
	lifecycle := conn != nil
	// Migrations keep a background context deliberately: a schema rebuild on a
	// large database can legitimately outrun the call timeout, and interrupting
	// one halfway is far worse than letting it finish. Ordinary queries take
	// the call's context so a timed-out call stops its statement.
	ctx := context.Background()
	if !lifecycle {
		ctx = starlark_context(t)
		db, err := db_for_thread(t)
		if err != nil {
			return sl_error(fn, "%v", err)
		}

		// Check out a dedicated connection so a failed multi-statement query cannot
		// return a half-open transaction to the shared pool; on error a defensive
		// ROLLBACK runs on the same connection before it is released.
		pooled, err := db.starlark.Connx(ctx)
		if err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		// LIFO: settle runs before the Close that returns the connection, so an
		// app-opened transaction cannot ride into the next caller.
		defer pooled.Close()
		defer db_starlark_settle(t, pooled)
		conn = pooled
	}

	switch fn.Name() {
	case "mochi.db.execute":
		res, err := conn.ExecContext(ctx, query, as...)
		if err != nil {
			if !lifecycle {
				db_starlark_rollback(conn)
			}
			return sl_error(fn, "database error: %v", err)
		}
		// Return the number of rows the statement changed (insert/update/
		// delete count), so apps can branch on whether a conditional write
		// took effect.
		affected, _ := res.RowsAffected()
		return sl.MakeInt64(affected), nil

	case "mochi.db.exists":
		r, err := conn.QueryContext(ctx, query, as...)
		if err != nil {
			if !lifecycle {
				db_starlark_rollback(conn)
			}
			return sl_error(fn, "database error: %v", err)
		}
		defer r.Close()
		if r.Next() {
			return sl.True, nil
		}
		// Next is false for a read that failed as well as for no row.
		if err := r.Err(); err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		return sl.False, nil

	case "mochi.db.row":
		r, err := conn.QueryxContext(ctx, query, as...)
		if err != nil {
			if !lifecycle {
				db_starlark_rollback(conn)
			}
			return sl_error(fn, "database error: %v", err)
		}
		defer r.Close()
		if !r.Next() {
			if err := r.Err(); err != nil {
				return sl_error(fn, "database error: %v", err)
			}
			return sl.None, nil
		}
		row := make(map[string]any)
		if err := r.MapScan(row); err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		for k, v := range row {
			if b, ok := v.([]byte); ok {
				row[k] = string(b)
			}
		}
		return sl_encode(row), nil

	case "mochi.db.rows":
		r, err := conn.QueryxContext(ctx, query, as...)
		if err != nil {
			if !lifecycle {
				db_starlark_rollback(conn)
			}
			return sl_error(fn, "database error: %v", err)
		}
		defer r.Close()
		var results []map[string]any
		for r.Next() {
			row := make(map[string]any)
			if err := r.MapScan(row); err != nil {
				return sl_error(fn, "database error: %v", err)
			}
			for k, v := range row {
				if b, ok := v.([]byte); ok {
					row[k] = string(b)
				}
			}
			results = append(results, row)
		}
		// A read that failed part way is not taken for the end of the rows.
		if err := r.Err(); err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		return sl_encode(results), nil
	}

	return sl_error(fn, "invalid database query %q", fn.Name())
}

// db_starlark_rollback clears any half-open transaction left by a
// multi-statement Exec whose middle statement the authoriser denied. On a
// connection with no active transaction the ROLLBACK errors and is dropped,
// which is expected.
func db_starlark_rollback(conn *sqlx.Conn) {
	_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
}

// db_starlark_settle rolls back a transaction an app opened and did not close,
// before the connection returns to the pool.
//
// The authoriser cannot refuse BEGIN. mochi.db.transaction() opens one through
// this same pool and this same authoriser, so denying AUTH_TRANSACTION would
// disable the documented API along with the undocumented route into it. The
// connection is checked instead: the driver implements neither ResetSession nor
// IsValid, so database/sql hands an open transaction straight to the next
// caller, who then reads - and can commit - uncommitted work belonging to
// another request, while every other writer to that file blocks on the held
// write lock.
func db_starlark_settle(t *sl.Thread, conn *sqlx.Conn) {
	open := false
	_ = conn.Raw(func(driver any) error {
		// The pooled connection embeds the driver's *sqlite3.Conn, which is
		// what carries the autocommit flag.
		type autocommit interface{ GetAutocommit() bool }
		if c, ok := driver.(autocommit); ok {
			open = !c.GetAutocommit()
		}
		return nil
	})
	if !open {
		return
	}
	warn("App %q left a transaction open on the Starlark connection; rolling back - use mochi.db.transaction()", starlark_holder_app(t))
	db_starlark_rollback(conn)
}

// db_starlark_sql_blocked returns a message when a query starts with a keyword
// blocked from Starlark. Courtesy only, and deliberately not hardened:
// splitting on ";" would refuse "select 'a; analyze'". The authoriser is what
// actually decides.
func db_starlark_sql_blocked(query string) string {
	trimmed := strings.TrimSpace(query)
	first := trimmed
	if i := strings.IndexAny(trimmed, " \t\r\n;("); i >= 0 {
		first = trimmed[:i]
	}
	switch strings.ToUpper(first) {
	case "PRAGMA":
		return "PRAGMA statements are not allowed"
	case "VACUUM":
		return "VACUUM is not allowed"
	case "ANALYZE":
		return "ANALYZE is not allowed"
	}
	return ""
}

// db_transaction_options begins mochi.db.transaction() immediate: the driver
// begins a serializable transaction as BEGIN IMMEDIATE, which takes the write
// lock at once and waits its turn for it on the busy timeout. A deferred one
// takes the lock at its first write, and one that read before then fails at
// that write with "database is locked" if another connection committed in
// between - SQLite cannot move its read snapshot forward, so the busy timeout
// does not apply. Up to the Starlark call limit run at once, so an app's read
// then write met that whenever two calls touched the same database together.
// Only this transaction changes: the Starlark pool's other statements and the
// internal pool begin as they did.
var db_transaction_options = &sql.TxOptions{Isolation: sql.LevelSerializable}

// TransactionHandle is the value mochi.db.transaction() returns: execute/exists/row/
// rows routed through the SQL transaction, broadcast held until it commits,
// plus commit and rollback. Forgetting commit is safe - starlark.go's cleanup
// hook rolls back any uncommitted handle and drops its broadcasts unsent.
type TransactionHandle struct {
	tx         *sqlx.Tx
	closed     bool
	broadcasts []*broadcast_prepared
}

func (h *TransactionHandle) String() string { return "mochi.db.transaction" }
func (h *TransactionHandle) Type() string   { return "transaction" }
func (h *TransactionHandle) Freeze()        {}
func (h *TransactionHandle) Truth() sl.Bool { return sl.True }
func (h *TransactionHandle) Hash() (uint32, error) {
	return 0, fmt.Errorf("unhashable type: transaction")
}

func (h *TransactionHandle) AttrNames() []string {
	return []string{"broadcast", "commit", "execute", "exists", "rollback", "row", "rows"}
}

func (h *TransactionHandle) Attr(name string) (sl.Value, error) {
	switch name {
	case "broadcast":
		return sl.NewBuiltin("transaction.broadcast", h.sl_broadcast), nil
	case "commit":
		return sl.NewBuiltin("transaction.commit", h.sl_commit), nil
	case "execute":
		return sl.NewBuiltin("transaction.execute", h.sl_execute), nil
	case "exists":
		return sl.NewBuiltin("transaction.exists", h.sl_exists), nil
	case "rollback":
		return sl.NewBuiltin("transaction.rollback", h.sl_rollback), nil
	case "row":
		return sl.NewBuiltin("transaction.row", h.sl_row), nil
	case "rows":
		return sl.NewBuiltin("transaction.rows", h.sl_rows), nil
	}
	return nil, nil
}

// transaction_close rolls back any uncommitted transactions registered on the
// thread. Called from the Starlark execution wrapper at script tear-down so
// callers can't leak open transactions even if they forget to commit or the
// script errors out.
func transaction_close(t *sl.Thread) {
	handles, _ := t.Local("transactions").([]*TransactionHandle)
	for _, h := range handles {
		if !h.closed {
			h.tx.Rollback()
			h.closed = true
			h.broadcasts = nil
		}
	}
	t.SetLocal("transactions", nil)
}

// transaction_args validates the SQL argument shape shared by execute/exists/row/rows.
func transaction_args(fn *sl.Builtin, args sl.Tuple) (string, []any, error) {
	if len(args) < 1 {
		return "", nil, fmt.Errorf("syntax: <SQL statement: string>, [parameters: variadic]")
	}
	query, ok := sl.AsString(args[0])
	if !ok {
		return "", nil, fmt.Errorf("invalid SQL statement %q", query)
	}
	if reason := db_starlark_sql_blocked(query); reason != "" {
		return "", nil, fmt.Errorf("%s", reason)
	}
	parameters, err := db_parameters(args[1:])
	if err != nil {
		return "", nil, err
	}
	return query, parameters, nil
}

// db_parameters turns the values a database call was given after its
// statement into the statement's parameters. A list or tuple given alone is
// the parameter list. Beside other values each value is one parameter, and a
// list or tuple is refused: an array a peer or a client sent arrives as a
// tuple when core decoded it and as a list when the app's json.decode did, and
// spread where the app expected one value it would push every later parameter
// into the next column, which an empty array elsewhere can keep in count, so
// the write lands under another row's key. A caller binding an "in (...)" list
// beside other values builds the one list: [a, b] + values + [c].
func db_parameters(values sl.Tuple) ([]any, error) {
	if len(values) == 1 {
		switch values[0].(type) {
		case *sl.List, sl.Tuple:
			return sl_decode(values[0]).([]any), nil
		}
	}
	parameters := make([]any, 0, len(values))
	for i, value := range values {
		switch value.(type) {
		case *sl.List, sl.Tuple:
			return nil, fmt.Errorf("parameter %d is a %s: pass one value for each placeholder, or every parameter in one list", i+1, value.Type())
		default:
			parameters = append(parameters, sl_decode(value))
		}
	}
	return parameters, nil
}

func (h *TransactionHandle) sl_execute(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	query, params, err := transaction_args(fn, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	res, err := h.tx.ExecContext(starlark_context(t), query, params...)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	// Return rows affected, matching mochi.db.execute, so conditional writes
	// inside a transaction can branch on whether they took effect.
	affected, _ := res.RowsAffected()
	return sl.MakeInt64(affected), nil
}

func (h *TransactionHandle) sl_exists(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	query, params, err := transaction_args(fn, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	r, err := h.tx.QueryContext(starlark_context(t), query, params...)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	defer r.Close()
	if r.Next() {
		return sl.True, nil
	}
	if err := r.Err(); err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl.False, nil
}

func (h *TransactionHandle) sl_row(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	query, params, err := transaction_args(fn, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	r, err := h.tx.QueryxContext(starlark_context(t), query, params...)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	defer r.Close()
	if !r.Next() {
		if err := r.Err(); err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		return sl.None, nil
	}
	row := make(map[string]any)
	if err := r.MapScan(row); err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	for k, v := range row {
		if b, ok := v.([]byte); ok {
			row[k] = string(b)
		}
	}
	return sl_encode(row), nil
}

func (h *TransactionHandle) sl_rows(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	query, params, err := transaction_args(fn, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	r, err := h.tx.QueryxContext(starlark_context(t), query, params...)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	defer r.Close()
	var results []map[string]any
	for r.Next() {
		row := make(map[string]any)
		if err := r.MapScan(row); err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		for k, v := range row {
			if b, ok := v.([]byte); ok {
				row[k] = string(b)
			}
		}
		results = append(results, row)
	}
	if err := r.Err(); err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(results), nil
}

// handle.broadcast(from, key, subscribers, service, event, data, exclude=None) -> None:
// Broadcast as mochi.broadcast.send does, with the same arguments, when the
// transaction commits. The arguments are checked and the broadcast rate limit
// spent when it is called, so a refusal is raised inside the transaction,
// before anything is logged or sent. The budget is not given back, so a
// transaction that then rolls back has spent budget it never uses. A
// rollback, a failed commit, or a call that ends without committing sends
// nothing. At commit, the transaction's broadcasts are logged in the order
// they were called, and a stream's broadcasts in the order their transactions
// committed.
func (h *TransactionHandle) sl_broadcast(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	broadcast, err := broadcast_prepare(t, fn, args, kwargs)
	if err != nil {
		return sl.None, err
	}
	// Checked here as mochi.broadcast.send checks it, so this refusal too is
	// raised before the commit, which can no longer refuse.
	system := db_app_system(broadcast.user, broadcast.app)
	system.close()
	if system == nil {
		return sl_error(fn, "no system database")
	}
	h.broadcasts = append(h.broadcasts, broadcast)
	return sl.None, nil
}

func (h *TransactionHandle) sl_commit(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}

	// The handle's broadcasts are sent only once the commit has succeeded
	// (broadcast_commit).
	broadcasts := h.broadcasts
	h.broadcasts = nil
	if err := broadcast_commit(h.tx.Commit, broadcasts); err != nil {
		h.closed = true
		return sl_error(fn, "commit failed: %v", err)
	}
	h.closed = true
	return sl.None, nil
}

func (h *TransactionHandle) sl_rollback(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if h.closed {
		return sl_error(fn, "transaction is closed")
	}
	h.tx.Rollback()
	h.closed = true
	h.broadcasts = nil
	return sl.None, nil
}

// mochi.db.transaction() -> transaction: Start a SQL transaction on the calling app's
// per-user database. It takes the database's write lock as it begins, waiting
// for any other writer to finish, so what it reads stays current until it
// commits. Call .commit() to persist or .rollback() to discard; a thread that
// tears down without commit rolls back. Nested transactions error - SQLite has
// no real nesting. Broadcast a change the transaction writes with its
// .broadcast(), which sends when it commits and not at all if it does not;
// mochi.broadcast.send sends at once, whatever the transaction then does.
func api_db_transaction(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 {
		return sl_error(fn, "syntax: mochi.db.transaction()")
	}

	// Database lifecycle functions already run inside a transaction on the
	// lifecycle connection; a second one would block on its write lock.
	if db_lifecycle_conn(t) != nil {
		return sl_error(fn, "mochi.db.transaction is not available inside database create, upgrade, or downgrade functions (they already run in a transaction)")
	}

	// Block nested transactions
	existing, _ := t.Local("transactions").([]*TransactionHandle)
	for _, h := range existing {
		if !h.closed {
			return sl_error(fn, "a transaction is already in progress")
		}
	}

	db, err := db_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// Opened under the call's context. thread.Cancel is only seen between
	// interpreter steps, so a statement already inside SQLite runs on holding the
	// write lock; with a context, database/sql rolls the transaction back when the
	// call is cancelled. Begun immediate (db_transaction_options).
	tx, err := db.starlark.BeginTxx(starlark_context(t), db_transaction_options)
	if err != nil {
		return sl_error(fn, "begin failed: %v", err)
	}

	h := &TransactionHandle{tx: tx}
	t.SetLocal("transactions", append(existing, h))
	return h, nil
}

// db_conn_rows runs a read query on one connection, in DB.rows' shape. The
// introspection builtins need it during a lifecycle transaction to see
// uncommitted DDL, and must use the direct PRAGMA forms: pragma_* vtables
// silently return no rows there.
func db_conn_rows(conn *sqlx.Conn, query string, args ...any) ([]map[string]any, error) {
	r, err := conn.QueryxContext(context.Background(), query, args...)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var results []map[string]any
	for r.Next() {
		row := make(map[string]any)
		if err := r.MapScan(row); err != nil {
			return nil, err
		}
		for k, v := range row {
			if b, ok := v.([]byte); ok {
				row[k] = string(b)
			}
		}
		results = append(results, row)
	}
	return results, r.Err()
}

// mochi.db.table(name) -> list: Return column info for a table via PRAGMA table_info
func api_db_table(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: mochi.db.table(name)")
	}
	name, ok := sl.AsString(args[0])
	if !ok || !valid_sql_identifier(name) {
		return sl_error(fn, "invalid table name %q", name)
	}

	if conn := db_lifecycle_conn(t); conn != nil {
		rows, err := db_conn_rows(conn, "PRAGMA table_info("+name+")")
		if err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		return sl_encode(rows), nil
	}

	db, err := db_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	rows, err := db.rows("PRAGMA table_info(" + name + ")")
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(rows), nil
}

// mochi.db.tables() -> list: List user table names in the calling app's database, sorted
func api_db_tables(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 {
		return sl_error(fn, "syntax: mochi.db.tables()")
	}
	const query = "select name from sqlite_schema where type='table' and name not like 'sqlite_%' and name not like '\\_%' escape '\\' order by name"
	var rows []map[string]any
	if conn := db_lifecycle_conn(t); conn != nil {
		var err error
		rows, err = db_conn_rows(conn, query)
		if err != nil {
			return sl_error(fn, "database error: %v", err)
		}
	} else {
		db, err := db_for_thread(t)
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		rows, err = db.rows(query)
		if err != nil {
			return sl_error(fn, "database error: %v", err)
		}
	}
	names := make([]any, 0, len(rows))
	for _, r := range rows {
		if n, ok := r["name"].(string); ok {
			names = append(names, n)
		}
	}
	return sl_encode(names), nil
}

// mochi.db.indexes(table) -> list: Return index info for a table via PRAGMA index_list
func api_db_indexes(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: mochi.db.indexes(table)")
	}
	name, ok := sl.AsString(args[0])
	if !ok || !valid_sql_identifier(name) {
		return sl_error(fn, "invalid table name %q", name)
	}
	if conn := db_lifecycle_conn(t); conn != nil {
		rows, err := db_conn_rows(conn, "PRAGMA index_list("+name+")")
		if err != nil {
			return sl_error(fn, "database error: %v", err)
		}
		return sl_encode(rows), nil
	}
	db, err := db_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	rows, err := db.rows("PRAGMA index_list(" + name + ")")
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(rows), nil
}

// valid_sql_identifier returns true if name is alphanumeric/underscore only — safe to splice into a PRAGMA.
func valid_sql_identifier(name string) bool {
	if len(name) == 0 {
		return false
	}
	for _, c := range name {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

// row_string / row_int unpack scalar SQL row values defensively. The
// nil checks let api_replication_* return an empty list cleanly when
// a row was scanned with an unexpected column type instead of
// panicking the action.
func row_string(r map[string]any, key string) string {
	if v, ok := r[key].(string); ok {
		return v
	}
	return ""
}

// row_int extracts a numeric field from a CBOR-decoded payload or a row scan.
// The cbor library decodes non-negative integers into uint64 when the target is
// any, so a missing uint64 case silently reads every value as zero.
func row_int(r map[string]any, key string) int64 {
	switch v := r[key].(type) {
	case int64:
		return v
	case uint64:
		return int64(v)
	case int:
		return int64(v)
	case uint:
		return int64(v)
	case int32:
		return int64(v)
	case uint32:
		return int64(v)
	}
	return 0
}

// sql_strip_lead skips over leading whitespace and line / block comments.
func sql_strip_lead(s string) string {
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "--") {
			if i := strings.IndexByte(s, '\n'); i >= 0 {
				s = s[i+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			if i := strings.Index(s, "*/"); i >= 0 {
				s = s[i+2:]
				continue
			}
			return ""
		}
		return s
	}
}

// sql_take_word reads the next contiguous run of letters as a single
// keyword. Stops at the first non-letter, returning the word and the
// remainder.
func sql_take_word(s string) (string, string) {
	i := 0
	for i < len(s) {
		c := s[i]
		if (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			break
		}
		i++
	}
	return s[:i], s[i:]
}

// sql_is_mutating reports whether sql changes rows. Mutations are kept out of
// the read-only mochi.db.row/rows/exists APIs, which run the write but do not
// journal it. CTE-prefixed mutations (WITH ... DELETE) are not detected; the CI
// grep gate covers them.
func sql_is_mutating(sql string) bool {
	verb, _ := sql_take_word(sql_strip_lead(sql))
	switch strings.ToUpper(verb) {
	case "INSERT", "REPLACE", "UPDATE", "DELETE":
		return true
	}
	return false
}

// db_upgrade_6 gives the totp table a pending column: an unproven enrolment
// must not overwrite the verified secret the user is currently logging in with.
func db_upgrade_6() {
	users := db_open("db/users.db")
	if have, _ := users.exists("select 1 from pragma_table_info('totp') where name=?", "pending"); !have {
		users.exec("alter table totp add column pending text not null default ''")
	}
}

// db_upgrade_9 canonicalises usernames, since a username is an email address
// and the login paths now key on the parsed form. Two rows reducing to the same
// address are LEFT ALONE - they are two accounts, and merging gives one person
// the other's data.
func db_upgrade_9() {
	users := db_open("db/users.db")
	rows, err := users.rows("select uid, username from users")
	if err != nil {
		return
	}

	changed := 0
	var collisions, unparsed []string
	for _, row := range rows {
		id := row_string(row, "uid")
		username := row_string(row, "username")
		canonical := email_address(username)
		if canonical == "" {
			unparsed = append(unparsed, fmt.Sprintf("%s (%q)", id, username))
			continue
		}
		if canonical == username {
			continue
		}
		if taken, _ := users.exists("select 1 from users where username=? and uid<>?", canonical, id); taken {
			collisions = append(collisions, fmt.Sprintf("%s (%q -> %q)", id, username, canonical))
			continue
		}
		users.exec("update users set username=? where uid=?", canonical, id)
		changed++
	}

	if changed > 0 {
		info("Schema 9: canonicalised %d username(s)", changed)
	}
	// One warning rather than one per row: warn() emails the administrator.
	if len(collisions) > 0 {
		warn("Schema 9: %d account(s) share a mailbox with another account and were left as they are, since merging them would give one person the other's data. Resolve them by hand: %s",
			len(collisions), strings.Join(collisions, ", "))
	}
	if len(unparsed) > 0 {
		warn("Schema 9: %d account(s) have a username that is not a usable email address and cannot be signed in to: %s",
			len(unparsed), strings.Join(unparsed, ", "))
	}
}

// db_upgrade_11 binds a step-up accrual to the browser session that started it,
// and gives TOTP somewhere to record the last time step it accepted.
func db_upgrade_11() {
	sessions := db_open("db/sessions.db")
	if have, _ := sessions.exists("select 1 from pragma_table_info('reauthentication') where name='session'"); !have {
		sessions.exec("alter table reauthentication add column session text not null default ''")
	}
	// Existing rows carry no session, so they can only ever match a caller with
	// no session either. They expire within 300 s regardless.
	users := db_open("db/users.db")
	if have, _ := users.exists("select 1 from pragma_table_info('totp') where name='used'"); !have {
		users.exec("alter table totp add column used integer not null default 0")
	}
}

// db_upgrade_16 adds the moment a user was last seen to sessions.db
// (presence.go).
func db_upgrade_16() {
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
}

// db_upgrade_17 added the record of issued certificates to the networks
// database by opening it, when its opener laid its tables; db_upgrade_18 lays
// them now.
func db_upgrade_17() {
}

// db_upgrade_15 adds the other token kinds to users.db tokens - a sign-in by
// another network's client, a minted password. It added the clients registered
// to sign users in to the networks database by opening it, when its opener laid
// its tables; db_upgrade_18 lays them now.
func db_upgrade_15() {
	users := db_open("db/users.db")
	for _, column := range []string{"kind", "client", "account", "network", "jkt", "refresh", "device", "scram"} {
		if have, _ := users.exists("select 1 from pragma_table_info('tokens') where name=?", column); !have {
			users.exec("alter table tokens add column " + column + " text not null default ''")
		}
	}
	users.exec("create index if not exists tokens_refresh on tokens(refresh)")
}

// db_upgrade_14 added Mochi's registrations as a client on other servers and
// the server's own client keys to the networks database by opening it, when its
// opener laid its tables; db_upgrade_18 lays them now.
func db_upgrade_14() {
}

// db_upgrade_13 added the networks database - the delivery queue, the hosts it
// has learned about and the owner's domain blocks - by opening it, when its
// opener laid its tables; db_upgrade_18 lays them now.
func db_upgrade_13() {
}

// db_upgrade_18 brings the databases that laid their own schema whenever they
// were opened - networks.db, with the Matrix and XMPP engines' tables, and
// world.db - into the version system: their tables as db_create laid them at
// schema 18, and the changes their openers made each time, made once here. It calls db_create's functions
// for those databases while they still lay what they laid then;
// TestVersionedStepsKeepTheirSchema fails the moment one changes, and this step
// then takes its own copy of the function as it was. It also drops the commit-hook log apps' data
// databases kept before it moved to app.db, which the hook dropped as it fired.
func db_upgrade_18() {
	networks := db_open("db/networks.db")
	// The Bluesky update stream from before its sequence was AUTOINCREMENT,
	// moved onto one that is before the table is laid.
	atproto_firehose_rebuild(networks)
	db_upgrade_18_networks(networks)
	// The actor a delivery is for where its inbox was not known when queued.
	if exists, _ := networks.exists("select 1 from pragma_table_info('deliveries') where name='address'"); !exists {
		networks.exec("alter table deliveries add column address text not null default ''")
	}
	// The activity ids seen, server-wide, before they were kept per account.
	networks.exec("drop table if exists received")

	// The Matrix engine's tables.
	db_upgrade_18_federation(networks)
	// The domain each queued row is sent from.
	if found, _ := networks.exists("select 1 from pragma_table_info('outbox') where name='origin'"); !found {
		networks.exec("alter table outbox add column origin text not null default ''")
	}
	// Whether a key change is one the viewer no longer shares a room with.
	if found, _ := networks.exists("select 1 from pragma_table_info('changes') where name='gone'"); !found {
		networks.exec("alter table changes add column gone integer not null default 0")
	}
	// The rooms' timelines and the key store's account data from before the
	// client interface kept them, taken into its order and settings.
	networks.exec("insert or ignore into stream (room, event) select room, id from events where outlier=0 and rejected=0 and not exists (select 1 from stream) order by received, rowid")
	networks.exec("insert or ignore into settings (user, room, type, content) select user, '', type, content from data")

	// The XMPP engine's tables.
	db_upgrade_18_xmpp(networks)
	world_create(db_open("db/world.db"))

	dropped := 0
	files, _ := filepath.Glob(filepath.Join(data_dir, "users", "*", "*", "db", "*.db"))
	for _, file := range files {
		relative, err := filepath.Rel(data_dir, file)
		if err != nil {
			continue
		}
		func() {
			db, _, reused := db_open_work(relative)
			if db == nil {
				return
			}
			defer db_discard(db, reused)
			if orphan, _ := db.exists("select 1 from sqlite_master where type='table' and name='_commit_log'"); orphan {
				db.exec("drop table if exists _commit_log")
				dropped++
			}
		}()
	}
	if dropped > 0 {
		info("Schema 18: dropped the old commit-hook log from %d app databases", dropped)
	}
}

// db_upgrade_18_networks is networks_create as step 18 released it, with the
// tables of atproto.go, websub.go, webmention.go, reports.go and
// lemmy_server.go it called, so later changes to those leave step 18 as it was.
func db_upgrade_18_networks(db *DB) {
	db.exec("create table if not exists deliveries (id text not null primary key, user text not null, account text not null, network text not null, inbox text not null, host text not null, body text not null, attempts integer not null default 0, next integer not null, claimed integer not null default 0, created integer not null, address text not null default '')")
	db.exec("create index if not exists deliveries_next on deliveries(next)")
	db.exec("create index if not exists deliveries_host on deliveries(host)")
	db.exec("create table if not exists hosts (host text not null primary key, failures integer not null default 0, success integer not null default 0, failure integer not null default 0, next integer not null default 0, error text not null default '')")
	db.exec("create table if not exists blocks (domain text not null primary key, created integer not null)")
	db.exec("create table if not exists clients (host text not null, network text not null, id text not null, secret text not null, redirect text not null default '', created integer not null, primary key (host, network))")
	db.exec("create table if not exists keys (name text not null primary key, algorithm text not null, public text not null, private text not null, created integer not null)")
	// The clients registered to sign users in, and the tokens of their own
	// (signin.go).
	db.exec("create table if not exists applications (id text not null primary key, secret text not null default '', name text not null default '', website text not null default '', redirects text not null default '[]', scopes text not null default '', network text not null, created integer not null)")
	db.exec("create table if not exists tokens (hash text not null primary key, client text not null, scopes text not null default '', created integer not null)")
	// The certificates issued for new host names, for the week's count.
	db.exec("create table if not exists certificates (host text not null, issued integer not null)")
	db.exec("create index if not exists certificates_issued on certificates(issued)")
	// The hosted accounts by permanent id, for a request that arrives with
	// no user; and what the inbox queues
	// for the apps (activitypub.go).
	db.exec("create table if not exists actors (id text not null primary key, user text not null, domain text not null, handle text not null, network text not null, created integer not null, deleted integer not null default 0, key text not null default '')")
	db.exec("create index if not exists actors_user on actors(user)")
	db.exec("create table if not exists inbound (id text not null primary key, user text not null, account text not null, actor text not null, type text not null, body text not null, created integer not null)")
	db.exec("create index if not exists inbound_account on inbound(account, created)")
	// The Bluesky identities by did and the update stream (atproto.go).
	db.exec("create table if not exists identities (did text not null primary key, account text not null, user text not null, created integer not null)")
	// A relay resumes from the last sequence it read, so a number is never
	// given twice: AUTOINCREMENT keeps the last one even when the replay
	// window has emptied the table.
	db.exec("create table if not exists firehose (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null)")
	db.exec("create index if not exists firehose_created on firehose(created)")
	// Subscriptions to web feeds and to this server's, and the mentions
	// waiting (websub.go, webmention.go).
	db.exec("create table if not exists websub (id text not null primary key, user text not null, app text not null, source text not null, topic text not null, hub text not null, secret text not null, state text not null, expires integer not null default 0, attempts integer not null default 0, asked integer not null default 0, created integer not null, unique (user, app, source))")
	db.exec("create table if not exists topics (topic text not null primary key, user text not null, app text not null, key text not null, created integer not null)")
	db.exec("create index if not exists topics_key on topics(user, app, key)")
	db.exec("create table if not exists subscribers (topic text not null, callback text not null, secret text not null default '', expires integer not null, created integer not null, primary key (topic, callback))")
	db.exec("create table if not exists webmentions (id integer primary key autoincrement, direction text not null, source text not null, target text not null, user text not null default '', app text not null default '', entity text not null default '', attempts integer not null default 0, next integer not null, created integer not null, unique (direction, source, target))")
	db.exec("create index if not exists webmentions_next on webmentions(next)")
	// The reports for the administrators and the people the owner blocks
	// (reports.go).
	db.exec("create table if not exists reports (id text not null primary key, network text not null, reporter text not null, person text not null default '', user text not null default '', room text not null default '', objects text not null default '[]', category text not null default '', comment text not null default '', content text not null default '', names text not null default '{}', host text not null default '', created integer not null, resolved integer not null default 0, outcome text not null default '')")
	db.exec("create index if not exists reports_resolved on reports(resolved, created)")
	db.exec("create table if not exists blocked (actor text not null primary key, created integer not null)")
	// The image store's uploads (lemmy_server.go).
	db.exec("create table if not exists pictrs (file text not null primary key, user text not null, token text not null, type text not null, created integer not null)")
}

// db_upgrade_19 indexes the hosted accounts by domain and handle, which the
// Matrix engine looks up for every room member on every event, and XMPP for
// every stanza.
func db_upgrade_19() {
	db_open("db/networks.db").exec("create index if not exists actors_domain on actors(domain, handle)")
}

// db_upgrade_20 adds the copies the inbox takes for an account from someone
// it does not follow, by object id, so that the Delete of one reaches the
// account holding it; networks_create carries the same table.
func db_upgrade_20() {
	networks := db_open("db/networks.db")
	networks.exec("create table if not exists copies (object text not null, account text not null, actor text not null, created integer not null, primary key (object, account, actor))")
	networks.exec("create index if not exists copies_account on copies(account)")
	networks.exec("create index if not exists copies_created on copies(created)")
}

// db_upgrade_21 replaces queue.db's (target, priority, next_retry) index with
// one that leads with status: every query that walked it asked for pending rows
// only, and read past the parked and sending ones to find them.
// A queue.db with no queue table is laid at the latest shape by db_create.
func db_upgrade_21() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='queue'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 21: queue table lookup: %v", err))
	}
	if !found {
		return
	}
	queue.exec("create index if not exists queue_status_target_priority_retry on queue (status, target, priority desc, next_retry)")
	queue.exec("drop index if exists queue_target_priority_retry")
}

// db_upgrade_18_xmpp is xmpp_tables as it was at schema 18, for
// db_upgrade_18: the rooms' occupants were kept from schema 26.
func db_upgrade_18_xmpp(db *DB) {
	db.exec("create table if not exists secrets (name text not null primary key, value text not null)")
	db.exec("create table if not exists uploads (id text not null primary key, user text not null, account text not null default '', domain text not null, name text not null, type text not null, size integer not null, token text not null default '', created integer not null, stored integer not null default 0)")
	db.exec("create table if not exists conferences (address text not null primary key, name text not null default '', description text not null default '', subject text not null default '', subjector text not null default '', persistent integer not null default 0, members integer not null default 0, public integer not null default 0, moderated integer not null default 0, open integer not null default 0, invite integer not null default 0, whois text not null default 'moderators', history integer not null default 20, locked integer not null default 0, created integer not null, updated integer not null)")
	db.exec("create table if not exists affiliations (room text not null, address text not null, affiliation text not null, nick text not null default '', primary key (room, address))")
	db.exec("create table if not exists chatlog (id integer primary key autoincrement, room text not null, archive text not null, nick text not null, sender text not null default '', stanza text not null, created integer not null)")
	db.exec("create index if not exists chatlog_room on chatlog(room, id)")
	db.exec("create unique index if not exists chatlog_archive on chatlog(room, archive)")
}

// db_upgrade_18_federation is federation_create as it was at schema 18, for
// db_upgrade_18: the room store has changed since.
func db_upgrade_18_federation(db *DB) {
	db.exec("create table if not exists servers (name text not null, key text not null, public text not null, valid integer not null, expired integer not null default 0, primary key (name, key))")
	db.exec("create table if not exists outbox (id integer primary key autoincrement, destination text not null, origin text not null default '', kind text not null, body text not null, created integer not null)")
	db.exec("create index if not exists outbox_destination on outbox(destination, id)")
	db.exec("create table if not exists destinations (name text not null primary key, failures integer not null default 0, retry integer not null default 0)")
	db.exec("create table if not exists transactions (origin text not null, id text not null, received integer not null, primary key (origin, id))")
	db.exec("create table if not exists retired (domain text not null, key text not null, public text not null, expired integer not null, primary key (domain, key))")
	db.exec("create table if not exists rooms (id text not null primary key, version text not null, state integer not null default 0, created integer not null)")
	db.exec("create table if not exists events (id text not null primary key, room text not null, type text not null, key text, membership text not null default '', sender text not null, depth integer not null, body text not null, rejected integer not null default 0, outlier integer not null default 0, redacted integer not null default 0, before integer not null default 0, received integer not null)")
	db.exec("create index if not exists events_room on events(room, depth)")
	db.exec("create table if not exists snapshots (id integer primary key autoincrement, room text not null, state text not null)")
	db.exec("create table if not exists extremities (room text not null, event text not null, primary key (room, event))")
	db.exec("create table if not exists invites (room text not null, user text not null, version text not null, sender text not null, body text not null, state text not null, created integer not null, primary key (room, user))")
	db.exec("create table if not exists directs (user text not null, room text not null, person text not null, primary key (user, room))")
	db.exec("create table if not exists sent (account text not null, key text not null, event text not null, created integer not null, primary key (account, key))")
	db_upgrade_18_keyring(db)
	db_upgrade_18_clients(db)
	signals_tables(db)
	content_tables(db)
	bridge_tables(db)
	db.exec("create table if not exists notices (user text not null, account text not null, room text not null, created integer not null, primary key (user, account))")
}

// db_upgrade_18_keyring is keyring_tables as it was before schema 29 dropped
// the data table, which db_upgrade_18 reads: account data moved into each
// owner's settings.
func db_upgrade_18_keyring(db *DB) {
	db.exec("create table if not exists devices (user text not null, device text not null, name text not null default '', keys text not null default '', created integer not null, seen integer not null default 0, primary key (user, device))")
	db.exec("create table if not exists onetime (user text not null, device text not null, id text not null, key text not null, primary key (user, device, id))")
	db.exec("create table if not exists fallbacks (user text not null, device text not null, algorithm text not null, id text not null, key text not null, used integer not null default 0, primary key (user, device, algorithm))")
	db.exec("create table if not exists signing (user text not null, purpose text not null, key text not null, primary key (user, purpose))")
	db.exec("create table if not exists signatures (user text not null, target text not null, signer text not null, id text not null, value text not null, primary key (user, target, signer, id))")
	db.exec("create table if not exists messages (id integer primary key autoincrement, user text not null, device text not null, sender text not null, type text not null, content text not null, created integer not null)")
	db.exec("create index if not exists messages_device on messages(user, device, id)")
	db.exec("create table if not exists changes (id integer primary key autoincrement, user text not null, viewer text not null default '', gone integer not null default 0, created integer not null)")
	db.exec("create table if not exists backups (user text not null, version integer not null, algorithm text not null, auth text not null, etag integer not null default 0, deleted integer not null default 0, primary key (user, version))")
	db.exec("create table if not exists sessions (user text not null, version integer not null, room text not null, session text not null, data text not null, primary key (user, version, room, session))")
	db.exec("create table if not exists data (user text not null, type text not null, content text not null, primary key (user, type))")
}

// db_upgrade_18_clients is clients_tables as it was before schema 25 moved the
// client interface's per-account tables into each owner's networks.db, for
// db_upgrade_18.
func db_upgrade_18_clients(db *DB) {
	db.exec("create table if not exists stream (position integer primary key autoincrement, room text not null, event text not null unique)")
	db.exec("create index if not exists stream_room on stream(room, position)")
	db.exec("create table if not exists receipts (position integer primary key autoincrement, room text not null, user text not null, type text not null, thread text not null default '', event text not null, ts integer not null, unique (room, user, type, thread))")
	db.exec("create table if not exists presences (position integer primary key autoincrement, user text not null unique, presence text not null, message text not null default '', active integer not null default 0, updated integer not null)")
	db.exec("create table if not exists settings (position integer primary key autoincrement, user text not null, room text not null default '', type text not null, content text not null, unique (user, room, type))")
	db.exec("create table if not exists filters (id integer primary key autoincrement, user text not null, body text not null)")
	db.exec("create table if not exists rules (position integer primary key autoincrement, user text not null, kind text not null, id text not null, priority integer not null default 0, body text not null, enabled integer not null default 1, unique (user, kind, id))")
	db.exec("create table if not exists pushers (user text not null, app text not null, key text not null, device text not null default '', kind text not null, body text not null, created integer not null, primary key (app, key, user))")
	db.exec("create table if not exists notifications (id integer primary key autoincrement, user text not null, room text not null, event text not null, position integer not null, actions text not null, highlight integer not null default 0, read integer not null default 0, created integer not null, unique (user, event))")
	db.exec("create index if not exists notifications_user on notifications(user, room, read)")
	db.exec("create index if not exists sent_event on sent(event)")
	db.exec("create index if not exists events_member on events(key, type)")
	db.exec("create table if not exists aliases (alias text not null primary key, room text not null, creator text not null, created integer not null)")
	db.exec("create table if not exists published (room text not null primary key, created integer not null)")
	db.exec("create table if not exists pending (position integer primary key autoincrement, room text not null, user text not null, kind text not null, server text not null default '', state text not null default '', created integer not null, unique (room, user))")
}

// db_upgrade_22 keeps with each Matrix state event the state event it
// replaced, filled in here for those already kept from the snapshot of the
// state before each, and lets a snapshot be the changes from an earlier one;
// rooms_tables carries both for new installs.
func db_upgrade_22() {
	matrix := db_open("db/networks.db")
	found, err := matrix.exists("select 1 from sqlite_master where type='table' and name='events'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 22: events table lookup: %v", err))
	}
	if !found {
		return
	}
	if found, _ := matrix.exists("select 1 from pragma_table_info('events') where name='replaces'"); !found {
		matrix.exec("alter table events add column replaces text")
	}
	if found, _ := matrix.exists("select 1 from pragma_table_info('snapshots') where name='base'"); !found {
		matrix.exec("alter table snapshots add column base integer not null default 0")
	}
	if found, _ := matrix.exists("select 1 from pragma_table_info('snapshots') where name='depth'"); !found {
		matrix.exec("alter table snapshots add column depth integer not null default 0")
	}
	// Paged by rowid, so each batch starts where the last ended rather than
	// scanning past the rows already filled.
	last := int64(0)
	var read db_upgrade_22_snapshot
	for {
		rows, err := matrix.rows("select rowid, id, type, key, before from events where rowid>? and replaces is null and key is not null and before>0 order by rowid limit 1000", last)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 22: reading events: %v", err))
		}
		if len(rows) == 0 {
			return
		}
		last = row_int(rows[len(rows)-1], "rowid")
		tx, err := matrix.internal.Begin()
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 22: %v", err))
		}
		for _, row := range rows {
			key, _ := row["key"].(string)
			replaces := db_upgrade_22_state(matrix, row_int(row, "before"), &read)[row_string(row, "type")+"\x00"+key]
			if _, err := tx.Exec("update events set replaces=? where id=?", replaces, row_string(row, "id")); err != nil {
				tx.Rollback()
				panic(fmt.Sprintf("Schema upgrade 22: filling events: %v", err))
			}
		}
		if err := tx.Commit(); err != nil {
			panic(fmt.Sprintf("Schema upgrade 22: %v", err))
		}
	}
}

// db_upgrade_22_state is the state a snapshot holds, as step 22 reads it:
// every snapshot is whole when the step runs, as the columns that make one a
// set of changes arrive with it, and one missing or unreadable reads as empty,
// as it did when the step was released. Step 22's own copy of the read, so a
// later change to how snapshots are kept or decoded leaves the released step
// as it was. The last snapshot read is kept, as events in a row share one
// until the next state change, and only that one: a large room's whole
// snapshots run to megabytes each.
func db_upgrade_22_state(matrix *DB, id int64, last *db_upgrade_22_snapshot) map[string]string {
	if last.state != nil && last.id == id {
		return last.state
	}
	state := map[string]string{}
	if row, _ := matrix.row("select state from snapshots where id=?", id); row != nil {
		if json.Unmarshal([]byte(row_string(row, "state")), &state) != nil || state == nil {
			state = map[string]string{}
		}
	}
	last.id, last.state = id, state
	return state
}

// db_upgrade_22_snapshot is the snapshot step 22 read last.
type db_upgrade_22_snapshot struct {
	id    int64
	state map[string]string
}

// db_upgrade_23 adds queue.db's delivered table: the peers a message spread
// over several routes was delivered to, so that no later spread queues it for
// one of them again. db_create lays the same table for new installs.
func db_upgrade_23() {
	queue := db_open("db/queue.db")
	queue.exec("create table if not exists delivered ( stem text not null, peer text not null, created integer not null, primary key ( stem, peer ) )")
	queue.exec("create index if not exists delivered_created on delivered ( created )")
}

// db_upgrade_24 makes every linked Mastodon and Bluesky account a way to sign
// in, as linking one has been since this version (linked_signin): one linked
// before would otherwise become one only when linked again. A hosted account is
// not a linked one, a Mastodon account whose address is not on the server it
// was linked at is not trusted, and an identity another user signs in with
// stays theirs. The step reads the accounts as they are kept at this version.
func db_upgrade_24() {
	users := db_open("db/users.db")
	// An install with no users table has no accounts to make ways to sign in.
	found, err := users.exists("select 1 from sqlite_master where type='table' and name='users'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 24: users table lookup: %v", err))
	}
	if !found {
		return
	}
	rows, err := users.rows("select uid, username from users")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 24: listing users: %v", err))
	}
	added := 0
	for _, row := range rows {
		user := row_string(row, "uid")
		path := filepath.Join("users", user, "user.db")
		if !file_exists(filepath.Join(data_dir, path)) {
			continue
		}
		var accounts []map[string]any
		func() {
			db, _, reused := db_open_work(path)
			if db == nil {
				return
			}
			defer db_discard(db, reused)
			accounts, _ = db.rows("select type, label, data from accounts where type in ('mastodon', 'bluesky')")
		}()
		for _, account := range accounts {
			var data map[string]any
			json.Unmarshal([]byte(row_string(account, "data")), &data)
			if hosted, _ := data["hosted"].(bool); hosted {
				continue
			}
			subject, _ := data["id"].(string)
			if subject == "" {
				continue
			}
			name, _ := data["name"].(string)
			if name == "" {
				name = row_string(account, "label")
			}
			kind := row_string(account, "type")
			// A Mastodon account is known by its address, which must lie on
			// the server it was linked at: one naming an account elsewhere
			// would sign in as whoever that account belongs to.
			if kind == "mastodon" {
				server, _ := data["server"].(string)
				u, err := url.Parse(subject)
				if err != nil || server == "" || !strings.EqualFold(u.Host, server) {
					continue
				}
			}
			if held, _ := users.exists("select 1 from oauth where provider=? and subject=?", kind, subject); held {
				continue
			}
			users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, ?, ?, ?, 1, ?, ?)",
				user, kind, subject, row_string(row, "username"), name, now())
			added++
		}
	}
	if added > 0 {
		info("Schema 24: made %d linked account(s) a way to sign in", added)
	}
}

// db_upgrade_25 moves what the Matrix client interface keeps of each hosted
// account from the server's networks.db into its owner's (networks_upgrade_3):
// account data, push rules, pushers, notifications, sync filters, rooms marked
// direct, knocks and leaves waiting, the notices room, and the transactions
// its clients sent. Only what is looked up across users stays: each pusher's
// app and key, so a phone's token is taken from any other account, and the
// to-device messages other servers' senders sent, and the chat bridge's, kept
// once. An owner's positions in account data, push rules and invitations go on
// from the server's, so no client's sync token goes back. The rows of an
// account already gone are dropped.
func db_upgrade_25() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='settings'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: settings table lookup: %v", err))
	}
	if !found {
		return
	}
	users := db_open("db/users.db")
	present := func(uid string) bool {
		found, _ := users.exists("select 1 from users where uid=?", uid)
		return found
	}
	type account struct{ user, id string }
	// Every address of an account here, gone or not, so what a gone one sent
	// is not taken for another server's.
	local := map[string]bool{}
	holders := map[string]account{}
	actors, err := networks.rows("select id, user, domain, handle, deleted from actors where network='matrix'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: listing Matrix accounts: %v", err))
	}
	for _, actor := range actors {
		address := "@" + row_string(actor, "handle") + ":" + row_string(actor, "domain")
		local[address] = true
		if row_int(actor, "deleted") == 0 && present(row_string(actor, "user")) {
			holders[address] = account{row_string(actor, "user"), row_string(actor, "id")}
		}
	}
	// Each user's hosted accounts as their own user.db has them, on the
	// handles they hold: each start before this step dropped the actors of a
	// user suspended or mid-restore, whose accounts are theirs still.
	handles, err := users.rows("select domain, name, user from handles")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: listing handles: %v", err))
	}
	names := map[string]map[string]bool{}
	for _, h := range handles {
		uid := row_string(h, "user")
		if names[uid] == nil {
			names[uid] = map[string]bool{}
		}
		names[uid][row_string(h, "name")+"\x00"+row_string(h, "domain")] = true
	}
	for uid, held := range names {
		path := filepath.Join("users", uid, "user.db")
		if !present(uid) || !file_exists(filepath.Join(data_dir, path)) {
			continue
		}
		db, _, reused := db_open_work(path)
		if db == nil {
			continue
		}
		rows, _ := db.rows("select id, data from accounts where type='matrix'")
		db_release(db, reused)
		for _, row := range rows {
			data := map[string]any{}
			json.Unmarshal([]byte(row_string(row, "data")), &data)
			hosted, _ := data["hosted"].(bool)
			domain, _ := data["domain"].(string)
			handle, _ := data["handle"].(string)
			if !hosted || !held[handle+"\x00"+domain] {
				continue
			}
			address := "@" + handle + ":" + domain
			local[address] = true
			holders[address] = account{uid, row_string(row, "id")}
		}
	}
	owners := map[string][]string{}
	for address, holder := range holders {
		owners[holder.user] = append(owners[holder.user], address)
	}
	// The notices rooms are by user, whichever of their accounts they go to:
	// a linked one is no account of this server's.
	noticed, err := networks.rows("select distinct user from notices")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: listing notices: %v", err))
	}
	for _, row := range noticed {
		if uid := row_string(row, "user"); present(uid) {
			if _, found := owners[uid]; !found {
				owners[uid] = nil
			}
		}
	}
	sequences := map[string]int64{}
	positions := false
	for _, table := range []string{"settings", "rules", "pending", "filters", "notifications"} {
		row, _ := networks.row("select seq from sqlite_sequence where name=?", table)
		sequences[table] = row_int(row, "seq")
		positions = positions || sequences[table] > 0
	}
	type copied struct {
		table string
		row   map[string]any
	}
	read := func(table string, where string, args ...any) []map[string]any {
		rows, err := networks.rows("select * from "+table+" where "+where, args...)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 25: reading %s: %v", table, err))
		}
		return rows
	}
	moved := 0
	var keys []map[string]any
	for uid, addresses := range owners {
		var rows []copied
		for _, address := range addresses {
			for _, table := range []string{"settings", "rules", "pushers", "notifications", "directs", "pending"} {
				for _, row := range read(table, "user=?", address) {
					rows = append(rows, copied{table, row})
					if table == "pushers" {
						keys = append(keys, row)
					}
				}
			}
			for _, row := range read("filters", "user=?", address) {
				rows = append(rows, copied{"sieves", row})
			}
			for _, row := range read("sent", "account=? or account=?", holders[address].id, address) {
				rows = append(rows, copied{"sent", row})
			}
		}
		for _, row := range read("notices", "user=?", uid) {
			delete(row, "user")
			rows = append(rows, copied{"notices", row})
		}
		// An owner whose clients may hold a sync token takes the server's
		// positions, though nothing of theirs moves.
		if len(rows) == 0 && (len(addresses) == 0 || !positions) {
			continue
		}
		path := filepath.Join("users", uid, "networks.db")
		refuse := func(err error) {
			panic(fmt.Sprintf("Schema upgrade 25: %s cannot take its owner's Matrix client rows (%v). Repair the file or move it aside, then start the server again: nothing has been dropped, and the step runs again.", path, err))
		}
		func() {
			db, _, reused := db_open_work(path)
			if db == nil {
				refuse(fmt.Errorf("it could not be opened"))
			}
			defer db_release(db, reused)
			db_upgrade_file(db, path, networks_steps)
			tx, err := db.internal.Begin()
			if err != nil {
				refuse(err)
			}
			defer tx.Rollback()
			for _, c := range rows {
				var names []string
				var values []any
				for name, value := range c.row {
					names = append(names, name)
					values = append(values, value)
				}
				if _, err := tx.Exec("insert or ignore into "+c.table+" ("+strings.Join(names, ", ")+") values ("+strings.TrimSuffix(strings.Repeat("?, ", len(names)), ", ")+")", values...); err != nil {
					refuse(err)
				}
			}
			// Each position goes on from the server's, whatever the owner had.
			if len(addresses) > 0 {
				for table, seq := range sequences {
					name := table
					if table == "filters" {
						name = "sieves"
					}
					if _, err := tx.Exec("insert into sqlite_sequence (name, seq) select ?, 0 where not exists (select 1 from sqlite_sequence where name=?)", name, name); err != nil {
						refuse(err)
					}
					if _, err := tx.Exec("update sqlite_sequence set seq=? where name=? and seq<?", seq, name, seq); err != nil {
						refuse(err)
					}
				}
			}
			if err := tx.Commit(); err != nil {
				refuse(err)
			}
			moved += len(rows)
		}()
	}
	// What stays of sent: the chat bridge's, by room, and the to-device
	// messages heard from other servers' senders.
	sent, err := networks.rows("select account, key from sent")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: reading sent: %v", err))
	}
	// The server's tables go at once, so a start cut short here finds them
	// all still there and the step runs again.
	tx, err := networks.internal.Begin()
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: %v", err))
	}
	defer tx.Rollback()
	step := func(query string, args ...any) {
		if _, err := tx.Exec(query, args...); err != nil {
			panic(fmt.Sprintf("Schema upgrade 25: %v", err))
		}
	}
	for _, table := range []string{"settings", "rules", "notifications", "filters", "directs", "pending", "notices"} {
		step("drop table if exists " + table)
	}
	step("drop table pushers")
	step("create table pushers (app text not null, key text not null, user text not null, primary key (app, key, user))")
	for _, key := range keys {
		step("insert or ignore into pushers (app, key, user) values (?, ?, ?)", key["app"], key["key"], key["user"])
	}
	for _, row := range sent {
		account := row_string(row, "account")
		if strings.HasPrefix(account, "!") || (strings.HasPrefix(row_string(row, "key"), "todevice|") && !local[account]) {
			continue
		}
		step("delete from sent where account=? and key=?", account, row_string(row, "key"))
	}
	step("drop index if exists sent_event")
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("Schema upgrade 25: %v", err))
	}
	networks.stmts_close()
	if moved > 0 {
		info("Schema 25: moved %d Matrix client row(s) into their owners' networks.db", moved)
	}
}

// db_upgrade_26 keeps who from other servers is in each XMPP room, so a
// restart does not put them out unseen; links.go's xmpp_tables carries the
// table for new installs.
func db_upgrade_26() {
	networks := db_open("db/networks.db")
	networks.exec("create table if not exists occupants (room text not null, address text not null, nick text not null, bare text not null, role text not null, presence text not null default '', primary key (room, address))")
}

// db_upgrade_27 adds tokens.password to users.db: the minted password a
// sign-in was made with, so revoking the password ends the sign-in.
func db_upgrade_27() {
	users := db_open("db/users.db")
	// An install with no tokens table has no sign-ins to change.
	found, err := users.exists("select 1 from sqlite_master where type='table' and name='tokens'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 27: tokens table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := users.exists("select 1 from pragma_table_info('tokens') where name='password'"); !have {
		users.exec("alter table tokens add column password text not null default ''")
	}
	users.exec("create index if not exists tokens_password on tokens(password)")
}

// db_upgrade_28 indexes queue.db's rows by when they were queued, which the
// hourly cleanup pages its aged rows along instead of reading every row past
// its content. A queue.db with no queue table is laid at the latest shape by
// db_create.
func db_upgrade_28() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='queue'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 28: queue table lookup: %v", err))
	}
	if !found {
		return
	}
	queue.exec("create index if not exists queue_created on queue (created)")
}

// db_upgrade_29 keeps with each Matrix event its time, indexed by room, which
// the event nearest a time is found by; lays the relations between events by
// the event they name - a reply in a thread, an edit, a reaction, the event a
// redaction redacts - which relations, threads and an event's redactions are
// read by; and fills both in from the events already kept, as rooms_keep
// fills them from then. It drops the key store's data table, whose account
// data db_upgrade_18 moved into settings and nothing reads since.
// rooms_tables and keyring_tables lay the same for new installs.
func db_upgrade_29() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='events'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 29: events table lookup: %v", err))
	}
	if found {
		if have, _ := networks.exists("select 1 from pragma_table_info('events') where name='ts'"); !have {
			networks.exec("alter table events add column ts integer not null default 0")
		}
		networks.exec("update events set ts=json_extract(body, '$.origin_server_ts') where ts=0 and json_type(body, '$.origin_server_ts')='integer'")
		networks.exec("create index if not exists events_time on events(room, ts)")
		networks.exec("create table if not exists relations (event text not null, room text not null, target text not null, relation text not null, type text not null, primary key (event, relation))")
		networks.exec("create index if not exists relations_target on relations(target, relation, type)")
		networks.exec("create index if not exists relations_room on relations(room, relation)")
		networks.exec(`insert or ignore into relations (event, room, target, relation, type) select id, room, json_extract(body, '$.content."m.relates_to".event_id'), json_extract(body, '$.content."m.relates_to".rel_type'), type from events where json_type(body, '$.content."m.relates_to".event_id')='text' and json_type(body, '$.content."m.relates_to".rel_type')='text' and json_extract(body, '$.content."m.relates_to".event_id')!='' and json_extract(body, '$.content."m.relates_to".rel_type')!=''`)
		// A redaction names its event beside its content before room version
		// 11, and in it from then.
		networks.exec(`insert or ignore into relations (event, room, target, relation, type) select id, room, coalesce(nullif(iif(json_type(body, '$.redacts')='text', json_extract(body, '$.redacts'), ''), ''), json_extract(body, '$.content.redacts')), '', type from events where type='m.room.redaction' and key is null and ((json_type(body, '$.redacts')='text' and json_extract(body, '$.redacts')!='') or (json_type(body, '$.content.redacts')='text' and json_extract(body, '$.content.redacts')!=''))`)
	}
	networks.exec("drop table if exists data")
}

// db_upgrade_30 keeps each minted password's SCRAM form as the server's
// (RFC 5802 3) rather than the salted password, from which a client's proof
// can be made: for each hash, the stored key, H(HMAC(salted, "Client Key")),
// and the server key, HMAC(salted, "Server Key"), both made from the salted
// password kept until now. It changes no schema, and a form already the
// server's is left as it is.
func db_upgrade_30() {
	users := db_open("db/users.db")
	found, err := users.exists("select 1 from sqlite_master where type='table' and name='tokens'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 30: tokens table lookup: %v", err))
	}
	if !found {
		return
	}
	rows, err := users.rows("select hash, scram from tokens where scram!=''")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 30: tokens read: %v", err))
	}
	keys := func(hasher func() hash.Hash, value any) (map[string]any, bool) {
		text, kept := value.(string)
		if !kept {
			return nil, false
		}
		salted, err := base64.StdEncoding.DecodeString(text)
		if err != nil || len(salted) == 0 {
			return nil, false
		}
		sign := func(key []byte, text string) []byte {
			m := hmac.New(hasher, key)
			m.Write([]byte(text))
			return m.Sum(nil)
		}
		stored := hasher()
		stored.Write(sign(salted, "Client Key"))
		return map[string]any{"stored": base64.StdEncoding.EncodeToString(stored.Sum(nil)), "server": base64.StdEncoding.EncodeToString(sign(salted, "Server Key"))}, true
	}
	for _, row := range rows {
		var scram map[string]any
		if json.Unmarshal([]byte(row_string(row, "scram")), &scram) != nil {
			continue
		}
		changed := false
		for name, hasher := range map[string]func() hash.Hash{"sha1": sha1.New, "sha256": sha256.New} {
			if converted, salted := keys(hasher, scram[name]); salted {
				scram[name] = converted
				changed = true
			}
		}
		if changed {
			users.exec("update tokens set scram=? where hash=?", json_encode(scram), row_string(row, "hash"))
		}
	}
}

// db_upgrade_31 keeps in apps.db the track each app's publisher names its
// default, with that track's version, recorded at each check, which a server
// with no binding of its own runs; apps_create lays the same table for new
// installs.
func db_upgrade_31() {
	apps := db_open("db/apps.db")
	apps.exec("create table if not exists published (app text not null primary key, track text not null default '', version text not null default '')")
}

// db_upgrade_32 keeps in apps.db the apps whose entity core made when it
// installed them from a file (mochi.app.package.create), which removing the
// app deletes; apps_create lays the same table for new installs.
func db_upgrade_32() {
	apps := db_open("db/apps.db")
	apps.exec("create table if not exists entities (app text not null primary key)")
}

// db_upgrade_33 keeps each session in sessions.db as the SHA-256 of its
// cookie, in hex, where the cookie itself was kept; a step-up bound to a
// session names it the same way. The cookies already handed out still sign
// in, since each is hashed before it is looked up. A value already in that
// form is left alone, so the step can run again: a cookie is twenty letters
// and digits, never sixty-four hex characters. Tokens signed under a session
// name it by the old value in their `kid` and stop verifying.
func db_upgrade_33() {
	sessions := db_open("db/sessions.db")
	hashed := func(value string) bool {
		if len(value) != 64 {
			return false
		}
		_, err := hex.DecodeString(value)
		return err == nil && strings.ToLower(value) == value
	}
	digest := func(value string) string {
		sum := sha256.Sum256([]byte(value))
		return hex.EncodeToString(sum[:])
	}
	for _, table := range []struct{ name, column string }{{"sessions", "code"}, {"reauthentication", "session"}} {
		if found, _ := sessions.exists("select 1 from sqlite_master where type='table' and name=?", table.name); !found {
			continue
		}
		rows, err := sessions.rows("select distinct " + table.column + " as value from " + table.name)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 33: %s read: %v", table.name, err))
		}
		for _, row := range rows {
			value := row_string(row, "value")
			if value == "" || hashed(value) {
				continue
			}
			sessions.exec("update "+table.name+" set "+table.column+"=? where "+table.column+"=?", digest(value), value)
		}
	}
}

// db_upgrade_34 keeps an administrator's suspension of an account apart from
// where the account is in its life: users.suspended is 1 while it is
// suspended, and status says only active, closing or pending-restore. An
// account suspended until now is active and suspended.
func db_upgrade_34() {
	users := db_open("db/users.db")
	if found, _ := users.exists("select 1 from sqlite_master where type='table' and name='users'"); !found {
		return
	}
	if found, _ := users.exists("select 1 from pragma_table_info('users') where name='suspended'"); !found {
		users.exec("alter table users add column suspended integer not null default 0")
	}
	// A users table laid without a status column holds no suspension to move.
	if found, _ := users.exists("select 1 from pragma_table_info('users') where name='status'"); found {
		users.exec("update users set status='active', suspended=1 where status='suspended'")
	}
}

// db_upgrade_35 keeps in sessions.db the run of wrong guesses at each
// account's guessable factors (an authenticator code, a recovery code), from
// every address together, and when the last was made.
func db_upgrade_35() {
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists failures (user text primary key, count integer not null default 0, updated integer not null)")
	sessions.exec("create index if not exists failures_updated on failures(updated)")
}

// db_upgrade_36 keeps in sessions.db, for a few minutes, why a restore
// failed, under the session its upload was given, so the waiting page can
// still say after the account is gone.
func db_upgrade_36() {
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists restores (session text primary key, reason text not null, expires integer not null)")
	sessions.exec("create index if not exists restores_expires on restores(expires)")
}

// db_upgrade_37 keeps each minted account password under no app, as sign-in
// tokens are: a password opens no app's routes, so the app that minted it
// says nothing about it. It changes no schema.
func db_upgrade_37() {
	users := db_open("db/users.db")
	if found, _ := users.exists("select 1 from sqlite_master where type='table' and name='tokens'"); !found {
		return
	}
	users.exec("update tokens set app='' where kind='password'")
}

// db_upgrade_38 keeps with each subscriber to a topic of this server's WebSub
// hub its callback's host, which the subscribers one host may hold are
// counted by, and lays the hub's queue: each document a publish sends, kept
// once, and the one waiting for each subscriber, which websub_work sends.
// websub_tables lays the same for new installs.
func db_upgrade_38() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='subscribers'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 38: subscribers table lookup: %v", err))
	}
	if found {
		if have, _ := networks.exists("select 1 from pragma_table_info('subscribers') where name='host'"); !have {
			networks.exec("alter table subscribers add column host text not null default ''")
		}
		rows, err := networks.rows("select topic, callback from subscribers where host=''")
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 38: subscribers read: %v", err))
		}
		for _, row := range rows {
			host := ""
			if u, err := url.Parse(row_string(row, "callback")); err == nil {
				host = strings.ToLower(u.Hostname())
			}
			networks.exec("update subscribers set host=? where topic=? and callback=?", host, row_string(row, "topic"), row_string(row, "callback"))
		}
		networks.exec("create index if not exists subscribers_host on subscribers(topic, host)")
	}
	networks.exec("create table if not exists editions (id text not null primary key, topic text not null, type text not null, content text not null, created integer not null)")
	networks.exec("create index if not exists editions_topic on editions(topic)")
	networks.exec("create table if not exists dispatches (topic text not null, callback text not null, host text not null, edition text not null, attempts integer not null default 0, next integer not null, created integer not null, primary key (topic, callback))")
	networks.exec("create index if not exists dispatches_next on dispatches(next)")
	networks.exec("create index if not exists dispatches_host on dispatches(host, next)")
	networks.exec("create index if not exists dispatches_edition on dispatches(edition)")
}

// db_upgrade_39 keeps the Lemmy image store's files in their uploaders'
// storage: each file moves from <data>/pictrs to the user's media directory,
// where it counts against their quota and goes with them, and each row gains
// the account it was uploaded through, empty for the rows from before. A row
// whose user or file is gone is dropped, and so is a file no row names. Moving
// a file already moved is a no-op, so the step can run again.
func db_upgrade_39() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='pictrs'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 39: pictrs table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := networks.exists("select 1 from pragma_table_info('pictrs') where name='account'"); !have {
		networks.exec("alter table pictrs add column account text not null default ''")
	}
	networks.exec("create index if not exists pictrs_user on pictrs(user)")
	networks.exec("create index if not exists pictrs_account on pictrs(account)")
	source := filepath.Join(data_dir, "pictrs")
	rows, err := networks.rows("select file, user from pictrs")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 39: pictrs read: %v", err))
	}
	for _, row := range rows {
		file := filepath.Base(row_string(row, "file"))
		uid := row_string(row, "user")
		home := filepath.Join(data_dir, "users", uid)
		from := filepath.Join(source, file)
		to := filepath.Join(home, "media", file)
		if uid == "" || file == "." || file == "/" || !file_exists(home) {
			os.Remove(from)
			networks.exec("delete from pictrs where file=?", row_string(row, "file"))
			continue
		}
		if file_exists(to) {
			os.Remove(from)
			continue
		}
		if !file_exists(from) {
			networks.exec("delete from pictrs where file=?", row_string(row, "file"))
			continue
		}
		if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
			panic(fmt.Sprintf("Schema upgrade 39: media directory for %s: %v", uid, err))
		}
		if err := os.Rename(from, to); err != nil {
			panic(fmt.Sprintf("Schema upgrade 39: moving %s: %v", file, err))
		}
	}
	if entries, err := os.ReadDir(source); err == nil {
		for _, entry := range entries {
			os.Remove(filepath.Join(source, entry.Name()))
		}
		os.Remove(source)
	}
}

// db_upgrade_40 lays the server's index of who follows whom across users
// (follows, activitypub.go), for the shared inbox to find the accounts an
// activity concerns without reading every user's database. It is filled from
// the users' own rows by actors_rebuild, which runs at every start after the
// upgrade; follows_tables lays the same for new installs.
func db_upgrade_40() {
	networks := db_open("db/networks.db")
	networks.exec("create table if not exists follows (actor text not null, account text not null, user text not null, direction text not null, primary key (actor, account, direction))")
	networks.exec("create index if not exists follows_user on follows(user, account)")
}

// db_upgrade_41 gives each queue.db row its message's place in its stream,
// queue.sequence, and indexes the streams by it: a row waits behind an
// earlier row of its stream along it (queue_earlier). The rows queued before
// keep 0, which holds none of them behind another, as before; every row
// queued from then waits behind them. A queue.db with no queue table is laid
// at the latest shape by db_create.
func db_upgrade_41() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='queue'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 41: queue table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := queue.exists("select 1 from pragma_table_info('queue') where name='sequence'"); !have {
		queue.exec("alter table queue add column sequence integer not null default 0")
	}
	queue.exec("create index if not exists queue_stream on queue (from_entity, to_entity, service, priority, sequence)")
}

// db_upgrade_42 indexes users.db's tokens by when they expire, for the hourly
// sweep of ended sign-ins (tokens_sweep). db_create lays the same index for
// new installs.
func db_upgrade_42() {
	users := db_open("db/users.db")
	if found, _ := users.exists("select 1 from sqlite_master where type='table' and name='tokens'"); !found {
		return
	}
	users.exec("create index if not exists tokens_expires on tokens(expires)")
}

// db_upgrade_43 lays the Bluesky identity operations signed and waiting for
// the directory, a tombstone above all, which plc_resend sends until the
// directory takes them, and each identity's head, the last operation the
// directory took from this server, which a tombstone follows where the
// directory cannot be read (plc.go). plc_tables lays the same for new
// installs.
func db_upgrade_43() {
	networks := db_open("db/networks.db")
	networks.exec("create table if not exists operations (did text not null primary key, operation text not null, rotation text not null, endpoint text not null, attempts integer not null default 0, next integer not null, created integer not null)")
	networks.exec("create index if not exists operations_next on operations(next)")
	networks.exec("create table if not exists heads (did text not null primary key, cid text not null, updated integer not null)")
}

// db_upgrade_44 replaces queue.db's stream index with one of only the rows that
// can hold the rows of their stream behind them - direct, pending or being
// sent, short of queue_order_attempts failures - keyed by target too: a row's
// check that it waits behind an earlier one read every earlier row of its
// stream, on every target, parked or past the cut, and cost the square of a
// long stream. A queue.db with no queue table is laid at the latest shape by
// db_create.
func db_upgrade_44() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='queue'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 44: queue table lookup: %v", err))
	}
	if !found {
		return
	}
	queue.exec("drop index if exists queue_stream")
	queue.exec("create index if not exists queue_holders on queue (from_entity, to_entity, service, priority, target, sequence) where type='direct' and status in ('pending', 'sending') and attempts<7")
}

// schedule_sequence_floor is where db_upgrade_45 starts the schedule table's
// ids.
const schedule_sequence_floor int64 = 1 << 32

// db_upgrade_45 rebuilds schedule.db's schedule table with AUTOINCREMENT. An
// integer primary key alone hands the highest id out again once its row is
// gone, and a job leaves the table when it fires, so the next job scheduled
// anywhere on the server took the id of the one that had just run: an app
// keeping a job's id to check or cancel it later could reach another job. The
// rows keep their ids, and the sequence starts past every id the old table can
// have handed out, which the surviving rows do not show: each new id was one
// past the highest then present, so none exceeds the jobs ever scheduled, and
// schedule_sequence_floor is more than a server schedules in its life. A
// schedule.db with no schedule table has nothing to rebuild, and one already
// rebuilt is left as it is.
func db_upgrade_45() {
	schedule := db_open("db/schedule.db")
	shape, err := schedule.row("select sql from sqlite_master where type='table' and name='schedule'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 45: schedule table lookup: %v", err))
	}
	if shape == nil || strings.Contains(strings.ToLower(row_string(shape, "sql")), "autoincrement") {
		return
	}
	// One transaction, so a start cut short finds the table as it was and
	// the step runs again.
	tx, err := schedule.internal.Begin()
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 45: %v", err))
	}
	defer tx.Rollback()
	step := func(query string) {
		if _, err := tx.Exec(query); err != nil {
			panic(fmt.Sprintf("Schema upgrade 45: %v", err))
		}
	}
	step("create table rebuilt (id integer primary key autoincrement, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")
	step("insert into rebuilt (id, user, app, due, event, data, interval, created) select id, user, app, due, event, data, interval, created from schedule")
	step("drop table schedule")
	step("alter table rebuilt rename to schedule")
	step(fmt.Sprintf("delete from sqlite_sequence where name='schedule' and seq<%d", schedule_sequence_floor))
	step(fmt.Sprintf("insert into sqlite_sequence (name, seq) select 'schedule', %d where not exists (select 1 from sqlite_sequence where name='schedule')", schedule_sequence_floor))
	step("create index if not exists schedule_due on schedule(due)")
	step("create index if not exists schedule_app_event on schedule(app, event)")
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("Schema upgrade 45: %v", err))
	}
	schedule.stmts_close()
}

// db_upgrade_46 ends every session sessions.db holds, and the step-ups bound
// to them. A token signed before db_upgrade_33 names its session by the cookie
// itself in its readable `kid` header, and that step kept each such cookie
// signing in, so the token, in an image address or a log, hands over a cookie
// good until its session expires. When the step ran is kept nowhere, so the
// sessions made before it cannot be told from those made since: every session
// ends, and each person signs in once more. It runs before the server answers
// any request, so a start cut short and run again ends no session made since.
func db_upgrade_46() {
	sessions := db_open("db/sessions.db")
	for _, table := range []string{"sessions", "reauthentication"} {
		found, err := sessions.exists("select 1 from sqlite_master where type='table' and name=?", table)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 46: %s lookup: %v", table, err))
		}
		if found {
			sessions.exec("delete from " + table)
		}
	}
}

// db_upgrade_47 lays directory.db's withdrawals: this host's withdrawals of
// its own rows, each kept until it goes out, which entry_delete_self records
// and directory_withdrawals_send broadcasts within the directory's pace.
// db_create lays the same table for new installs and a rebuilt directory.db.
func db_upgrade_47() {
	directory := db_open("db/directory.db")
	directory.exec("create table if not exists withdrawals ( entity text not null primary key, time integer not null )")
}

// db_upgrade_48 indexes queue.db's rows with no target by recipient. A
// directory row stored for an entity makes its rows due (queue_check_entity),
// which no index served: each check walked every row no host was known for,
// holding the write lock. A queue.db with no queue table has nothing to index.
func db_upgrade_48() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='queue'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 48: queue table lookup: %v", err))
	}
	if !found {
		return
	}
	queue.exec("create index if not exists queue_unrouted on queue (to_entity, status, next_retry) where target=''")
}

// db_upgrade_49 adds schedule.started, when a row's handler began running (0
// while it waits): a one-shot row is kept through its run and deleted when the
// handler returns, so a running job can be seen, and a started row is neither
// due nor claimed again. db_create lays the same column for new installs. A
// schedule.db with no schedule table has nothing to change.
func db_upgrade_49() {
	schedule := db_open("db/schedule.db")
	found, err := schedule.exists("select 1 from sqlite_master where type='table' and name='schedule'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 49: schedule table lookup: %v", err))
	}
	if !found {
		return
	}
	if exists, err := schedule.exists("select 1 from pragma_table_info('schedule') where name='started'"); err != nil {
		panic(fmt.Sprintf("Schema upgrade 49: schedule column lookup: %v", err))
	} else if !exists {
		schedule.exec("alter table schedule add column started int not null default 0")
	}
}

// db_upgrade_50 takes the destination out of queue.db's pushes: a queued push
// names its account and carries the notification, and the account's type,
// address and credentials are read from the user's own database when it is
// sent (push_queue_process). The copies kept every user's push credentials in
// one database the whole server shares, and a retry sent to a registration
// replaced since. db_create lays the table without them. A queue.db with no
// pushes table has nothing to change.
func db_upgrade_50() {
	queue := db_open("db/queue.db")
	found, err := queue.exists("select 1 from sqlite_master where type='table' and name='pushes'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 50: pushes table lookup: %v", err))
	}
	if !found {
		return
	}
	for _, column := range []string{"type", "identifier", "data"} {
		exists, err := queue.exists("select 1 from pragma_table_info('pushes') where name=?", column)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 50: pushes column lookup: %v", err))
		}
		if exists {
			queue.exec("alter table pushes drop column " + column)
		}
	}
}

// db_upgrade_51 brings directory.db's entries and received withdrawals in:
// entries.first, when this node first stored a row for the entity, which
// orders equal names in place of the publisher's own created (existing rows
// take the earliest created of their entity, no later than now, which is the
// best known); the tombstones table, each withdrawal received kept for the
// retention; and the removal of rows whose peer, message, expires or
// signature entry_store now refuses, or whose data is past its bound. Its
// shape is its own, not db_create's: a released step never changes.
func db_upgrade_51() {
	directory := db_open("db/directory.db")
	found, err := directory.exists("select 1 from sqlite_master where type='table' and name='entries'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 51: entries table lookup: %v", err))
	}
	directory.exec("create table if not exists tombstones ( entity text not null, peer text not null, time integer not null, attestation text not null, primary key ( entity, peer ) )")
	directory.exec("create index if not exists tombstones_time on tombstones( time )")
	if !found {
		return
	}
	if have, _ := directory.exists("select 1 from pragma_table_info('entries') where name='first'"); !have {
		directory.exec("alter table entries add column first integer not null default 0")
	}
	directory.exec("update entries set first=(select min(min(e.created, ?)) from entries e where e.entity=entries.entity) where first=0", now())

	peer := regexp.MustCompile("^[1-9A-HJ-NP-Za-km-z]{44,64}$")
	expires := regexp.MustCompile("^(-)?\\d{1,12}$")
	rows, err := directory.rows("select entity, peer, length(data) as size, message, expires, signature from entries")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 51: entries read: %v", err))
	}
	for _, row := range rows {
		message, signature := row_string(row, "message"), row_string(row, "signature")
		if peer.MatchString(row_string(row, "peer")) && row_int(row, "size") <= 16384 &&
			message != "" && len(message) <= 64 && expires.MatchString(row_string(row, "expires")) && atoi(row_string(row, "expires"), 0) > 0 &&
			signature != "" && len(signature) <= 128 {
			continue
		}
		directory.exec("delete from entries where entity=? and peer=?", row["entity"], row["peer"])
	}
}

// db_upgrade_52 gives networks.db's people the owner blocks the name and the
// address each was known by when blocked (server_blocked_add), so the
// administrator's list shows whom rather than an id. report_tables lays the
// same for new installs. A networks.db with no blocked table has none to
// change.
func db_upgrade_52() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='blocked'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 52: blocked table lookup: %v", err))
	}
	if !found {
		return
	}
	for _, column := range []string{"name", "address"} {
		if have, _ := networks.exists("select 1 from pragma_table_info('blocked') where name=?", column); !have {
			networks.exec("alter table blocked add column " + column + " text not null default ''")
		}
	}
}

// db_upgrade_53 gives directory.db's rows and received withdrawals received,
// when this node wrote each by its own clock, indexed in the order a sync
// answer serves them (directory_sync_answer), and lays cursors, how far this
// node has read each peer's answers. Rows and withdrawals held before take 0:
// a requester's first sync from cursors asks from 0 and is served them first.
// A table missing (a directory.db laid before it) has nothing to change. Its
// shape is its own, not db_create's: a released step never changes.
func db_upgrade_53() {
	directory := db_open("db/directory.db")
	for _, table := range []string{"entries", "tombstones"} {
		found, err := directory.exists("select 1 from sqlite_master where type='table' and name=?", table)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 53: %s table lookup: %v", table, err))
		}
		if !found {
			continue
		}
		have, err := directory.exists("select 1 from pragma_table_info('" + table + "') where name='received'")
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 53: %s column lookup: %v", table, err))
		}
		if !have {
			directory.exec("alter table " + table + " add column received integer not null default 0")
		}
		directory.exec("create index if not exists " + table + "_received on " + table + "( received, entity, peer )")
	}
	directory.exec("create table if not exists cursors ( peer text not null primary key, entries integer not null default 0, tombstones integer not null default 0 )")
}

// db_upgrade_54 gives each event of networks.db's Bluesky update stream the
// host its account is reached at, firehose.host, and indexes the stream by
// it: a subscriber is sent only the events of the accounts reached at the
// host it subscribed through (atproto_subscribe), so that no one learns from
// the stream which domains share the server. The events kept from before are
// given the host their account is reached at now, as stream_append gives it;
// one whose account has left the server, its identity gone, keeps none and
// is sent to no one. A networks.db with no stream has nothing to change;
// db_create lays the same for new installs.
func db_upgrade_54() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='firehose'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 54: firehose table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := networks.exists("select 1 from pragma_table_info('firehose') where name='host'"); !have {
		networks.exec("alter table firehose add column host text not null default ''")
	}
	networks.exec("create index if not exists firehose_host on firehose(host, sequence)")
	// An actor marked deleted still names the domain its account was reached
	// at while its identity is held.
	rows, err := networks.rows("select distinct actors.domain from firehose join identities on identities.did=firehose.did join actors on actors.id=identities.account and actors.user=identities.user and actors.network='bluesky' where firehose.host=''")
	if err != nil {
		warn("Schema upgrade 54: the stream's events kept from before not given their hosts, and sent to no one: %v", err)
		return
	}
	// A statement a domain, not an identity: the stream has no index by
	// identity, and each would read it whole.
	for _, row := range rows {
		domain := row_string(row, "domain")
		networks.exec("update firehose set host=? where host='' and did in (select identities.did from identities join actors on actors.id=identities.account and actors.user=identities.user and actors.network='bluesky' where actors.domain=?)", signin_reached("bluesky", domain), domain)
	}
}

// db_upgrade_55 indexes networks.db's Bluesky update stream by host and time,
// firehose_host_created: the relay's budget counts each host's events of the
// last hour and day (atproto_budget_used) under the budget's lock, which the
// host and sequence index answered only by reading every event of the host
// kept. A networks.db with no stream has nothing to change; db_create lays
// the same for new installs.
func db_upgrade_55() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='firehose'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 55: firehose table lookup: %v", err))
	}
	if !found {
		return
	}
	networks.exec("create index if not exists firehose_host_created on firehose(host, created)")
}

// db_upgrade_56 indexes networks.db's Bluesky update stream by identifier and
// time, firehose_did_created: a client's write is held to its account's share
// of the budget, counting the identifier's events of the last hour and day
// (atproto_budget_spent) and the oldest of them (atproto_budget_check) under
// the budget's lock, which no index answered but by reading the stream's
// events of the window. A networks.db with no stream has nothing to change;
// db_create lays the same for new installs.
func db_upgrade_56() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='firehose'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 56: firehose table lookup: %v", err))
	}
	if !found {
		return
	}
	networks.exec("create index if not exists firehose_did_created on firehose(did, created)")
}

// db_upgrade_57 gives domains.db's domains automatic, whether automatic HTTPS
// set the domain up: such a domain offers no handles until an administrator
// routes it to an owner or opens it to everyone (handle_domains). The rows
// held before take 0. It lays refusals, the registrable domains of the
// domains an administrator deleted, under which automatic HTTPS sets up no
// name until one is registered by hand (domains_automatic_refused). A
// domains.db with no domains table gets only
// refusals; db_create lays the same for new installs.
func db_upgrade_57() {
	domains := db_open("db/domains.db")
	found, err := domains.exists("select 1 from sqlite_master where type='table' and name='domains'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 57: domains table lookup: %v", err))
	}
	if found {
		if have, _ := domains.exists("select 1 from pragma_table_info('domains') where name='automatic'"); !have {
			domains.exec("alter table domains add column automatic integer not null default 0")
		}
	}
	domains.exec("create table if not exists refusals (domain text not null primary key, created integer not null)")
}

// db_upgrade_58 gives sessions.db's sessions host, the host each was issued
// on (login_create), which a whole site beside a host people sign in on
// with no domain of the server's is sandboxed by (site_signin). The sessions
// held before take an empty host, which counts as none. A sessions.db with no
// sessions table has nothing to change; db_create lays the same for new
// installs.
func db_upgrade_58() {
	sessions := db_open("db/sessions.db")
	found, err := sessions.exists("select 1 from sqlite_master where type='table' and name='sessions'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 58: sessions table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := sessions.exists("select 1 from pragma_table_info('sessions') where name='host'"); !have {
		sessions.exec("alter table sessions add column host text not null default ''")
	}
}

// db_upgrade_59 gives networks.db's XMPP rooms maker, the address that made
// each (conference_open, conference_make), whose ownership alone makes a
// room an account's (conference_belongs): an owner's place anyone who runs
// the room can give. The rooms held before take an empty maker, which is no
// one's. A networks.db with no rooms has nothing to change; db_create lays
// the same for new installs.
func db_upgrade_59() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='conferences'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 59: conferences table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := networks.exists("select 1 from pragma_table_info('conferences') where name='maker'"); !have {
		networks.exec("alter table conferences add column maker text not null default ''")
	}
}

// db_upgrade_60 keys networks.db's registrations as a client on other servers
// by their redirect too, primary key (host, network, redirect): a Mastodon
// server checks the redirect against the registration, and with one row a
// server, a ceremony begun on one domain the server serves replaced the
// registration a ceremony under way on another was to complete with
// (mastodon_client). SQLite changes no primary key in place, so the table is
// rebuilt, keeping every row. A networks.db with no clients table has nothing
// to change, and one already keyed so is left as it is; db_create lays the
// same for new installs.
func db_upgrade_60() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='clients'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 60: clients table lookup: %v", err))
	}
	if !found {
		return
	}
	keyed, err := networks.exists("select 1 from pragma_table_info('clients') where name='redirect' and pk>0")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 60: clients key lookup: %v", err))
	}
	if keyed {
		return
	}
	// One transaction, so a start cut short finds the table as it was and
	// the step runs again.
	tx, err := networks.internal.Begin()
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 60: %v", err))
	}
	defer tx.Rollback()
	step := func(query string) {
		if _, err := tx.Exec(query); err != nil {
			panic(fmt.Sprintf("Schema upgrade 60: %v", err))
		}
	}
	step("create table rebuilt (host text not null, network text not null, id text not null, secret text not null, redirect text not null default '', created integer not null, primary key (host, network, redirect))")
	step("insert into rebuilt (host, network, id, secret, redirect, created) select host, network, id, secret, redirect, created from clients")
	step("drop table clients")
	step("alter table rebuilt rename to clients")
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("Schema upgrade 60: %v", err))
	}
	networks.stmts_close()
}

// db_upgrade_61 gives networks.db's Matrix events withheld, the mark of a
// redaction the server would not apply (rooms_redact): one naming an event
// not held, or one whose sender may not redact the event it names, which no
// client is given. It only lays the column: the redactions held before take
// 0, given as they were, until db_upgrade_68 judges them. A networks.db with
// no events has nothing to change; rooms_tables lays the same for new
// installs.
func db_upgrade_61() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='events'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 61: events table lookup: %v", err))
	}
	if !found {
		return
	}
	if have, _ := networks.exists("select 1 from pragma_table_info('events') where name='withheld'"); !have {
		networks.exec("alter table events add column withheld integer not null default 0")
	}
}

// db_upgrade_62 gives networks.db's mentions address, the address a received
// mention's sender sent it from, whose share of the requests strangers cause
// the fetch of its source is charged to (webmention_check); the mentions held
// before take an empty address, charged to the host's budget for strangers
// alone. It indexes directory.db's received withdrawals by peer,
// tombstones_peer, which entry_withdrawn counts against the peer's bound, and
// gives each withdrawal listed, 1 where this node listed the row it removed;
// those held before take 0 and count against the bound on unlisted ones
// (tombstones_unlisted, directory_unlisted_maximum) until they age out. A
// networks.db with no mentions, or a directory.db with no withdrawals, has
// nothing to change there; db_create lays the same for new installs.
func db_upgrade_62() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='webmentions'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 62: webmentions table lookup: %v", err))
	}
	if found {
		if have, _ := networks.exists("select 1 from pragma_table_info('webmentions') where name='address'"); !have {
			networks.exec("alter table webmentions add column address text not null default ''")
		}
	}
	directory := db_open("db/directory.db")
	found, err = directory.exists("select 1 from sqlite_master where type='table' and name='tombstones'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 62: tombstones table lookup: %v", err))
	}
	if found {
		directory.exec("create index if not exists tombstones_peer on tombstones( peer )")
		if have, _ := directory.exists("select 1 from pragma_table_info('tombstones') where name='listed'"); !have {
			directory.exec("alter table tombstones add column listed integer not null default 0")
		}
		directory.exec("create index if not exists tombstones_unlisted on tombstones( received ) where listed=0")
	}
}

// db_upgrade_63 keeps in sessions.db each account's run of wrong
// authenticator codes made after another factor proved the sign-in, which
// that factor does not clear, and the lock the run trips, which doubles with
// each trip.
func db_upgrade_63() {
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")
	sessions.exec("create index if not exists lockouts_updated on lockouts(updated)")
}

// db_upgrade_64 moves directory.db's received stamps from seconds to
// microseconds, the unit entry_received now stamps in, one per write. Rows and
// withdrawals at 0 stay there, served first. A stamp already past the seconds
// range is left, so a step run again changes nothing; a directory.db with
// neither table has nothing to change. A requester's cursor on this node,
// in seconds, reads the whole of it once more.
func db_upgrade_64() {
	directory := db_open("db/directory.db")
	for _, table := range []string{"entries", "tombstones"} {
		found, err := directory.exists("select 1 from sqlite_master where type='table' and name=?", table)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 64: %s table lookup: %v", table, err))
		}
		if found {
			directory.exec("update " + table + " set received=received*1000000 where received>0 and received<100000000000")
		}
	}
}

// db_upgrade_65 indexes networks.db's Matrix queue by the domain each row is
// sent from, outbox_origin, by which every request sent reads the domains
// still sent as (federation_senders), and keys its invitations by their
// sender as well as their room and user, so each server's invitation to a
// room is kept beside another's (rooms_invite_received). SQLite changes no
// primary key in place, so the invitations are rebuilt, keeping every row. A
// networks.db with no queue or no invitations has nothing to change there,
// and invitations keyed so already are left as they are; federation_create
// lays the same for new installs.
func db_upgrade_65() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='outbox'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 65: outbox table lookup: %v", err))
	}
	if found {
		networks.exec("create index if not exists outbox_origin on outbox(origin)")
	}
	found, err = networks.exists("select 1 from sqlite_master where type='table' and name='invites'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 65: invites table lookup: %v", err))
	}
	if !found {
		return
	}
	keyed, err := networks.exists("select 1 from pragma_table_info('invites') where name='sender' and pk>0")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 65: invites key lookup: %v", err))
	}
	if keyed {
		return
	}
	// One transaction, so a start cut short finds the table as it was and
	// the step runs again.
	tx, err := networks.internal.Begin()
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 65: %v", err))
	}
	defer tx.Rollback()
	step := func(query string) {
		if _, err := tx.Exec(query); err != nil {
			panic(fmt.Sprintf("Schema upgrade 65: %v", err))
		}
	}
	step("create table rebuilt (room text not null, user text not null, version text not null, sender text not null, body text not null, state text not null, created integer not null, primary key (room, user, sender))")
	step("insert into rebuilt (room, user, version, sender, body, state, created) select room, user, version, sender, body, state, created from invites")
	step("drop table invites")
	step("alter table rebuilt rename to invites")
	if err := tx.Commit(); err != nil {
		panic(fmt.Sprintf("Schema upgrade 65: %v", err))
	}
	networks.stmts_close()
}

// db_upgrade_66 gives schedule.db's schedule claimed, when a claimed one-shot
// may be claimed again (0 for a row never claimed), and indexes the rows by
// when they are ready, max(due, claimed). A claim held a one-shot by moving its
// due, so an app that keyed its own rows on the due it asked for (calendars'
// reminders) lost them whenever a run was deferred; due now stays as asked.
// Rows a claim held before take 0 and are ready at the due the old claim set.
// A schedule.db with no schedule table has nothing to change; db_create lays
// the same for new installs.
func db_upgrade_66() {
	schedule := db_open("db/schedule.db")
	found, err := schedule.exists("select 1 from sqlite_master where type='table' and name='schedule'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 66: schedule table lookup: %v", err))
	}
	if !found {
		return
	}
	if exists, err := schedule.exists("select 1 from pragma_table_info('schedule') where name='claimed'"); err != nil {
		panic(fmt.Sprintf("Schema upgrade 66: schedule column lookup: %v", err))
	} else if !exists {
		schedule.exec("alter table schedule add column claimed int not null default 0")
	}
	schedule.exec("create index if not exists schedule_ready on schedule(max(due, claimed))")
}

// db_upgrade_67 does again what steps 33, 34, 37 and 42 did, for an install
// where they did not: each read whether its table was there with the lookup's
// error discarded, so a read that failed at that start was taken for a table
// missing and the step passed over its work while the schema version moved
// past it for good. Each lookup here stops the start when it cannot be read,
// and each change is one that leaves what the earlier step did as it is: a
// session or step-up still named by its cookie is named by the cookie's
// SHA-256 (33), users gains suspended and an account suspended by its status
// is active and suspended (34), a minted password is kept under no app (37),
// and tokens are indexed by when they expire (42). db_create lays the same
// for new installs.
func db_upgrade_67() {
	lookup := func(db *DB, what string, query string, values ...any) bool {
		found, err := db.exists(query, values...)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 67: %s lookup: %v", what, err))
		}
		return found
	}

	sessions := db_open("db/sessions.db")
	hashed := func(value string) bool {
		if len(value) != 64 {
			return false
		}
		_, err := hex.DecodeString(value)
		return err == nil && strings.ToLower(value) == value
	}
	digest := func(value string) string {
		sum := sha256.Sum256([]byte(value))
		return hex.EncodeToString(sum[:])
	}
	for _, table := range []struct{ name, column string }{{"sessions", "code"}, {"reauthentication", "session"}} {
		if !lookup(sessions, table.name+" table", "select 1 from sqlite_master where type='table' and name=?", table.name) {
			continue
		}
		rows, err := sessions.rows("select distinct " + table.column + " as value from " + table.name)
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 67: %s read: %v", table.name, err))
		}
		for _, row := range rows {
			value := row_string(row, "value")
			if value == "" || hashed(value) {
				continue
			}
			sessions.exec("update "+table.name+" set "+table.column+"=? where "+table.column+"=?", digest(value), value)
		}
	}

	users := db_open("db/users.db")
	if lookup(users, "users table", "select 1 from sqlite_master where type='table' and name='users'") {
		if !lookup(users, "users suspended column", "select 1 from pragma_table_info('users') where name='suspended'") {
			users.exec("alter table users add column suspended integer not null default 0")
		}
		if lookup(users, "users status column", "select 1 from pragma_table_info('users') where name='status'") {
			users.exec("update users set status='active', suspended=1 where status='suspended'")
		}
	}
	if lookup(users, "tokens table", "select 1 from sqlite_master where type='table' and name='tokens'") {
		users.exec("update tokens set app='' where kind='password' and app!=''")
		users.exec("create index if not exists tokens_expires on tokens(expires)")
	}
}

// db_upgrade_68 judges each Matrix redaction networks.db holds unmarked as
// rooms_redact judges one, and marks withheld each the server would not
// apply: step 61 left those held before it given to every client, and a
// client applies every redaction it is given. A redaction stays given where
// the event it names is held in its room and its sender sent that event, is
// on the same server as whoever did, or may redact it in the state before
// the redaction: by the room's redact power, which from version 12 a creator
// holds whatever the levels say. A rejected redaction, which the server never
// judges, is withheld, as is one of a room whose version is not held. Where
// the state before the redaction is not kept - an outlier, as a page of
// history is held - the power is not asked and the redaction is withheld, as
// one whose sender's power was judged absent would be. A redaction a later
// judgement left given is judged the same again, but for one of the history a
// development build judged since step 61 by its sender's power, which is
// withheld. The step keeps its own copy of each reading, as a released step
// never changes. A networks.db with no events has nothing to change.
func db_upgrade_68() {
	fail := func(what string, err error) {
		panic(fmt.Sprintf("Schema upgrade 68: %s: %v", what, err))
	}
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='events'")
	if err != nil {
		fail("events table lookup", err)
	}
	if !found {
		return
	}
	held, err := networks.exists("select 1 from sqlite_master where type='table' and name='rooms'")
	if err != nil {
		fail("rooms table lookup", err)
	}
	versions := map[string]gomatrixserverlib.IRoomVersion{}
	version := func(room string) gomatrixserverlib.IRoomVersion {
		if !held {
			return nil
		}
		if v, known := versions[room]; known {
			return v
		}
		row, err := networks.row("select version from rooms where id=?", room)
		if err != nil {
			fail("room version read", err)
		}
		var v gomatrixserverlib.IRoomVersion
		if row != nil {
			if implementation, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersion(row_string(row, "version"))); err == nil {
				v = implementation
			}
		}
		versions[room] = v
		return v
	}
	event := func(v gomatrixserverlib.IRoomVersion, id string) gomatrixserverlib.PDU {
		if id == "" {
			return nil
		}
		row, err := networks.row("select body, redacted from events where id=?", id)
		if err != nil {
			fail("event read", err)
		}
		if row == nil {
			return nil
		}
		loaded, err := v.NewEventFromTrustedJSONWithEventID(id, []byte(row_string(row, "body")), row_int(row, "redacted") != 0)
		if err != nil {
			return nil
		}
		return loaded
	}
	// The create and power levels events of a stored state, by its chain of
	// changes to a full copy; none for a chain that is broken, runs past 100
	// steps or leaves its room, which is read as the empty state.
	const create, levels = "m.room.create\x00", "m.room.power_levels\x00"
	resolved := map[int64][2]string{}
	resolve := func(snapshot int64) [2]string {
		if ids, known := resolved[snapshot]; known {
			return ids
		}
		var ids [2]string
		settled := [2]bool{}
		room := ""
		for next, steps := snapshot, 0; ; steps++ {
			if next <= 0 || steps > 100 {
				ids = [2]string{}
				break
			}
			row, err := networks.row("select room, base, state from snapshots where id=?", next)
			if err != nil {
				fail("snapshot read", err)
			}
			if row == nil || (room != "" && row_string(row, "room") != room) {
				ids = [2]string{}
				break
			}
			room = row_string(row, "room")
			if row_int(row, "base") <= 0 {
				var state map[string]string
				if json.Unmarshal([]byte(row_string(row, "state")), &state) != nil {
					ids = [2]string{}
					break
				}
				for i, key := range []string{create, levels} {
					if !settled[i] {
						ids[i] = state[key]
					}
				}
				break
			}
			var delta struct {
				Set   map[string]string `json:"set"`
				Unset []string          `json:"unset"`
			}
			if json.Unmarshal([]byte(row_string(row, "state")), &delta) != nil {
				ids = [2]string{}
				break
			}
			for i, key := range []string{create, levels} {
				if settled[i] {
					continue
				}
				if slices.Contains(delta.Unset, key) {
					settled[i] = true
				} else if id, set := delta.Set[key]; set {
					ids[i], settled[i] = id, true
				}
			}
			next = row_int(row, "base")
		}
		resolved[snapshot] = ids
		return ids
	}
	// Whether a sender holds the room's redact power in a stored state.
	empowered := func(v gomatrixserverlib.IRoomVersion, snapshot int64, sender string) bool {
		var auth []gomatrixserverlib.PDU
		for _, id := range resolve(snapshot) {
			if loaded := event(v, id); loaded != nil {
				auth = append(auth, loaded)
			}
		}
		provider, err := gomatrixserverlib.NewAuthEvents(auth)
		if err != nil {
			return false
		}
		creator := ""
		if made, _ := provider.Create(); made != nil {
			if v.PrivilegedCreators() && slices.Contains(gomatrixserverlib.CreatorsFromCreateEvent(made), sender) {
				return true
			}
			creator = string(made.SenderID())
		}
		power, err := gomatrixserverlib.NewPowerLevelContentFromAuthEvents(provider, creator)
		return err == nil && power.UserLevel(spec.SenderID(sender)) >= power.Redact
	}

	// Whether a redaction is one the server would not apply.
	refused := func(row map[string]any) bool {
		id, room, sender := row_string(row, "id"), row_string(row, "room"), row_string(row, "sender")
		v := version(room)
		if v == nil || row_int(row, "rejected") != 0 {
			return true
		}
		redaction, err := v.NewEventFromTrustedJSONWithEventID(id, []byte(row_string(row, "body")), row_int(row, "redacted") != 0)
		if err != nil {
			return true
		}
		target := redaction.Redacts()
		if target == "" {
			var content struct {
				Redacts string `json:"redacts"`
			}
			json.Unmarshal(redaction.Content(), &content)
			target = content.Redacts
		}
		named, err := networks.row("select room, sender from events where id=?", target)
		if err != nil {
			fail("redacted event read", err)
		}
		if target == "" || named == nil || row_string(named, "room") != room {
			return true
		}
		author := row_string(named, "sender")
		if author == sender {
			return false
		}
		mine, err := spec.NewUserID(sender, true)
		theirs, failure := spec.NewUserID(author, true)
		if err == nil && failure == nil && mine.Domain() == theirs.Domain() {
			return false
		}
		return row_int(row, "outlier") != 0 || row_int(row, "before") <= 0 || !empowered(v, row_int(row, "before"), sender)
	}
	// Each page's marks in one transaction. A start cut short finds those of
	// the pages before marked, and the step, run again, judges the rest as it
	// would have: judging one redaction reads no other's mark.
	mark := func(ids []string) {
		tx, err := networks.internal.Begin()
		if err != nil {
			fail("begin", err)
		}
		defer tx.Rollback()
		for _, id := range ids {
			if _, err := tx.Exec("update events set withheld=1 where id=? and key is null", id); err != nil {
				fail("mark", err)
			}
		}
		if err := tx.Commit(); err != nil {
			fail("commit", err)
		}
	}
	// Paged by rowid, so no more than a page of the redactions, bodies and
	// all, is held at once, and each page starts where the last ended.
	last := int64(0)
	for {
		rows, err := networks.rows("select rowid, id, room, sender, body, redacted, rejected, outlier, before from events where rowid>? and type='m.room.redaction' and key is null and withheld=0 order by rowid limit 1000", last)
		if err != nil {
			fail("redactions read", err)
		}
		if len(rows) == 0 {
			return
		}
		last = row_int(rows[len(rows)-1], "rowid")
		var withheld []string
		for _, row := range rows {
			if refused(row) {
				withheld = append(withheld, row_string(row, "id"))
			}
		}
		if len(withheld) > 0 {
			mark(withheld)
		}
	}
}

// db_upgrade_69 gives networks.db's Mastodon registrations when each was last
// used, by which the least recently used goes past the bound on one server
// (mastodon_clients_trim), the registrations held before taking 0, and
// indexes the Matrix invitations by the user invited, by which the bounds on
// a user's are counted (rooms_invite_keep) and their syncs list them. A
// networks.db with no registrations or no invitations has nothing to change
// there; networks_create and rooms_tables lay the same for new installs.
func db_upgrade_69() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='clients'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 69: clients table lookup: %v", err))
	}
	if found {
		have, err := networks.exists("select 1 from pragma_table_info('clients') where name='used'")
		if err != nil {
			panic(fmt.Sprintf("Schema upgrade 69: clients column lookup: %v", err))
		}
		if !have {
			networks.exec("alter table clients add column used integer not null default 0")
		}
	}
	found, err = networks.exists("select 1 from sqlite_master where type='table' and name='invites'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 69: invites table lookup: %v", err))
	}
	if found {
		networks.exec("create index if not exists invites_user on invites(user)")
	}
}

// db_upgrade_70 indexes the mentions in networks.db's queue by direction and
// the address they came from, so the mentions one address has waiting
// (webmention_waiting_maximum) are counted without reading the queue whole.
// A networks.db with no mentions has nothing to change; db_create lays the
// same for new installs.
func db_upgrade_70() {
	networks := db_open("db/networks.db")
	found, err := networks.exists("select 1 from sqlite_master where type='table' and name='webmentions'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 70: webmentions table lookup: %v", err))
	}
	if found {
		networks.exec("create index if not exists webmentions_address on webmentions(direction, address)")
	}
}

// db_upgrade_71 gives peers.db's signed records the Expires of the subject's
// own announcement that last refreshed each, so a replay of that announcement
// after a restart refreshes nothing (peer_record_refresh); the records held
// before take 0. A peers.db with no records table has nothing to change;
// db_create lays the same for new installs.
func db_upgrade_71() {
	peers := db_open("db/peers.db")
	found, err := peers.exists("select 1 from sqlite_master where type='table' and name='records'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 71: records table lookup: %v", err))
	}
	if !found {
		return
	}
	have, err := peers.exists("select 1 from pragma_table_info('records') where name='expires'")
	if err != nil {
		panic(fmt.Sprintf("Schema upgrade 71: records column lookup: %v", err))
	}
	if !have {
		peers.exec("alter table records add column expires integer not null default 0")
	}
}

// db_upgrade_72 gives networks.db the registration that issued each linked
// Mastodon account's token, which the trim keeps while an account cites it, so
// the token can be revoked at unlink (mastodon_unlink). Accounts linked before
// are recorded by none. db_create lays the same for new installs.
func db_upgrade_72() {
	networks := db_open("db/networks.db")
	networks.exec("create table if not exists linked (user text not null, account text not null, host text not null, network text not null, client text not null, primary key (user, account))")
	networks.exec("create index if not exists linked_client on linked(host, network, client)")
}

// db_upgrade_12 adds the handle registry to users.db; db_create carries the
// same table for fresh installs.
func db_upgrade_12() {
	users := db_open("db/users.db")
	users.exec("create table if not exists handles (domain text not null, name text not null, user text not null references users(uid) on delete cascade, parent text not null default '', kind text not null default 'handle', created integer not null, primary key (domain, name))")
	users.exec("create index if not exists handles_user on handles(user)")
}

// db_upgrade_10 adds health.evicted, the timestamp of the first drop-subscriber
// dispatch for a recipient: only a stamped row is residue the cleanup sweep may
// delete. Existing rows default to 0, which correctly reads as never
// dispatched.
func db_upgrade_10() {
	queue := db_open("db/queue.db")
	if exists, _ := queue.exists("select 1 from pragma_table_info('health') where name='evicted'"); !exists {
		queue.exec("alter table health add column evicted integer not null default 0")
	}
}

// db_upgrade_8 adds the push retry queue.
func db_upgrade_8() {
	queue := db_open("db/queue.db")
	queue.exec(`create table if not exists pushes ( id text primary key, user text not null,
		account text not null, type text not null, identifier text not null default '',
		data text not null default '', app text not null default '', category text not null default '',
		object text not null default '', title text not null default '', body text not null default '',
		link text not null default '', event text not null default '', attempts integer not null default 0,
		next_retry integer not null, created integer not null )`)
	queue.exec("create index if not exists pushes_next_retry on pushes(next_retry)")
}

// db_upgrade_7 adds queue.claimed: when a row was last marked 'sending'.
// The stuck-sending safety net keyed on `created`, which is the enqueue time
// and never changes, so any row that had ever been retried was swept the
// instant it was claimed - racing the sender still holding it.
func db_upgrade_7() {
	queue := db_open("db/queue.db")
	if have, _ := queue.exists("select 1 from pragma_table_info('queue') where name=?", "claimed"); !have {
		queue.exec("alter table queue add column claimed integer not null default 0")
	}
}
