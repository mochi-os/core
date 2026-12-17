// Mochi server: AT Protocol repositories
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// A hosted Bluesky account's data is a repository: its records, keyed by
// collection and record key, in a Merkle search tree whose root each commit
// signs with the account's key. The tree and the records are blocks addressed
// by content, kept in the user's own networks.db, and the blobs the records
// reference are files in the user's directory. A repository has one writer at
// a time (repository_lock), which keeps the tree in memory between commits and
// makes each change - the index of records, the blocks, the operations waiting
// and the repository's row - in one transaction. Every commit goes out on the
// server's update stream (atproto.go) as the diff of blocks a relay needs to
// verify it, paced under the relay's budget for a new server: a commit of a
// person's own post goes at once while the budget holds, a sourced post waits
// when it is tight, and what waits is written when the budget frees. The
// format comes from indigo's packages, so a repository Mochi writes is one
// every relay and client reads.

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/repo/mst"
	"github.com/bluesky-social/indigo/atproto/syntax"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car"
	carutil "github.com/ipld/go-car/util"
	"github.com/multiformats/go-multihash"
)

// The content ids a repository uses: DAG-CBOR for records, tree nodes and
// commits, raw for blobs, both over SHA-256.
var cid_dagcbor = cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}
var cid_raw = cid.Prefix{Version: 1, Codec: cid.Raw, MhType: multihash.SHA2_256, MhLength: 32}

// repository_clock issues commit revisions, which must rise within a
// repository; one clock for the server keeps them rising across all of them.
var repository_clock = syntax.NewTIDClock(0)

// repository_blob_maximum caps a blob an account stores: Bluesky's own limit
// for a video is fifty megabytes, and the apps cut media to the network's
// limits before uploading.
var repository_blob_maximum = 50 << 20

// repository_commit_maximum and repository_commit_size are the most a relay
// takes in one commit: two hundred operations and two million bytes of
// blocks. A change past either goes out as several commits, each its own
// revision. Variables so tests can lower them.
var repository_commit_maximum = 200
var repository_commit_size = 2_000_000

// repository_depth bounds how deep repository_visit follows a tree: an honest
// tree's depth is set by its keys' hashes and never comes near it.
const repository_depth = 64

// A repository is a hosted account's row: its identifier, the root of its
// tree, its last commit and revision; root and head are empty before the
// first commit.
type repository struct {
	user    *User
	account string
	did     string
	root    string
	head    string
	rev     string
}

// A repository_operation is one change a commit makes: a record created or
// replaced (cid and data set) or deleted (cid nil). previous is filled in from
// the tree as the commit is made; waiting names the rows of the waiting
// operations it stands for, which go with the change that makes it.
type repository_operation struct {
	path     string
	cid      *cid.Cid
	previous *cid.Cid
	data     []byte
	waiting  []string
}

// A repository_event is what a commit answered: its id, revision and the
// stream sequence it went out under.
type repository_event struct {
	head     string
	rev      string
	sequence int64
}

// A repository_refusal is a change or an archive refused for what it is: the
// status and the protocol's name for the refusal, which a client reads.
type repository_refusal struct {
	status  int
	name    string
	message string
}

func (e *repository_refusal) Error() string { return e.message }

// repository_uncommitted refuses a read of a repository with no commit yet.
var repository_uncommitted = errors.New("the repository has no commit")

// repository_lock takes a repository's one writer and answers its release.
// Every change to the repository is made under it, from reading the row
// before the change to sending its commits out, so two changes never start
// from the same root and revisions reach the stream in order. Not reentrant:
// nothing that holds it calls an app, which could write to the same account.
func repository_lock(user *User, account string) func() {
	l := lock("repository " + user.UID + "/" + account)
	l.Lock()
	return l.Unlock
}

// repository_lock_try takes a repository's writer if no one holds it,
// answering its release, or false when it is taken.
func repository_lock_try(user *User, account string) (func(), bool) {
	l := lock("repository " + user.UID + "/" + account)
	if !l.TryLock() {
		return nil, false
	}
	return l.Unlock, true
}

// repository_database opens the user's networks.db, which keeps their
// repositories. The caller closes it.
func repository_database(user *User) *DB {
	return db_user(user, "networks") // handle-ok: the caller closes it
}

// A repository_reader is what a repository is read through: a database's
// pool, or one transaction on it, which sees one state of it throughout.
type repository_reader interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// repository_transaction runs work in one transaction on a user's networks.db,
// begun immediate so it holds the write lock from its first statement, and
// rolled back when work fails. Every statement of work goes through tx: a
// write through the pool would wait on the lock tx holds.
func repository_transaction(ctx context.Context, db *DB, work func(tx *sql.Tx) error) error {
	if db == nil {
		return fmt.Errorf("the user's database could not be opened")
	}
	tx, err := db.internal.BeginTx(ctx, db_transaction_options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// repository_snapshot begins a read of a user's networks.db that sees one
// state of it throughout, however the repository changes meanwhile. The
// caller rolls it back.
func repository_snapshot(ctx context.Context, db *DB) (*sql.Tx, error) {
	if db == nil {
		return nil, fmt.Errorf("the user's database could not be opened")
	}
	return db.internal.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

// repository_read reads an account's repository row, or nil before it is
// made.
func repository_read(ctx context.Context, q repository_reader, user *User, account string) (*repository, error) {
	r := &repository{user: user, account: account}
	err := q.QueryRowContext(ctx, "select did, root, head, rev from repositories where account=?", account).Scan(&r.did, &r.root, &r.head, &r.rev)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r, nil
}

// repository_current reads r's row afresh, under the writer, so a change
// starts from the repository as it stands rather than as the caller read it.
func repository_current(ctx context.Context, db *DB, r *repository) error {
	current, err := repository_read(ctx, db.internal, r.user, r.account)
	if err != nil {
		return err
	}
	if current == nil {
		return fmt.Errorf("account has no repository")
	}
	*r = *current
	return nil
}

// repository_block reads one of an account's blocks, or nil when it is not
// kept.
func repository_block(ctx context.Context, q repository_reader, account string, c string) ([]byte, error) {
	var data []byte
	err := q.QueryRowContext(ctx, "select data from blocks where account=? and cid=?", account, c).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

// repository_bytes reads a blob column, which the driver may hand back as
// bytes or as text.
func repository_bytes(v any) []byte {
	switch value := v.(type) {
	case []byte:
		return value
	case string:
		return []byte(value)
	}
	return nil
}

// repository_create makes an account's repository row, with no commit yet.
func repository_create(user *User, account string, did string) *repository {
	release := repository_lock(user, account)
	defer release()
	db := repository_database(user)
	defer db.close()
	db.exec("insert or ignore into repositories (account, did, created, cited, graphed) values (?, ?, ?, 1, 1)", account, did, now())
	return repository_get(user, account)
}

// repository_get reads an account's repository, or nil before it is made.
func repository_get(user *User, account string) *repository {
	db := repository_database(user)
	defer db.close()
	if db == nil {
		return nil
	}
	r, _ := repository_read(context.Background(), db.internal, user, account)
	return r
}

// repository_delete removes an account's repository with its blocks, records,
// the blobs they name, its blobs and waiting operations. A blob's file goes
// once no account of the user names it, and what it held is given back to the
// user's storage.
func repository_delete(user *User, account string) {
	release := repository_lock(user, account)
	defer release()
	held := repository_blob_hold(user)
	defer held()
	defer repository_tree_drop(user, account)
	db := repository_database(user)
	defer db.close()
	if db == nil {
		return
	}
	rows, _ := db.rows("select cid from blobs where account=?", account)
	err := repository_transaction(context.Background(), db, func(tx *sql.Tx) error {
		for _, table := range []string{"repositories", "blocks", "records", "citations", "blobs", "waiting", "imports"} {
			if _, err := tx.Exec("delete from "+table+" where account=?", account); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		warn("Repository %s not removed: %v", account, err)
		return
	}
	root, err := os.OpenRoot(filepath.Join(user_storage_dir(user), "blobs"))
	if err != nil {
		return
	}
	defer root.Close()
	for _, row := range rows {
		id := row_string(row, "cid")
		if named, _ := db.exists("select 1 from blobs where cid=?", id); named || strings.ContainsAny(id, "/\\") || id == "" {
			continue
		}
		storage_remove(root, user.UID, id)
	}
}

// === Blocks ===

// repository_source reads an account's blocks for the tree loader.
type repository_source struct {
	q       repository_reader
	account string
}

func (s *repository_source) Get(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	data, err := repository_block(ctx, s.q, s.account, c.String())
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, fmt.Errorf("block %s not found", c)
	}
	return blocks.NewBlockWithCid(data, c)
}

// repository_store collects the blocks a commit writes, in the order written,
// for the database and the event's archive. It is the blockstore the tree
// writes its changed nodes to.
type repository_store struct {
	order  []cid.Cid
	blocks map[cid.Cid][]byte
}

func repository_store_new() *repository_store {
	return &repository_store{blocks: map[cid.Cid][]byte{}}
}

func (s *repository_store) Put(ctx context.Context, block blocks.Block) error {
	c := block.Cid()
	if _, seen := s.blocks[c]; !seen {
		s.order = append(s.order, c)
	}
	s.blocks[c] = block.RawData()
	return nil
}

func (s *repository_store) PutMany(ctx context.Context, list []blocks.Block) error {
	for _, block := range list {
		s.Put(ctx, block)
	}
	return nil
}

func (s *repository_store) Get(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	data, found := s.blocks[c]
	if !found {
		return nil, fmt.Errorf("block %s not found", c)
	}
	return blocks.NewBlockWithCid(data, c)
}

func (s *repository_store) Has(ctx context.Context, c cid.Cid) (bool, error) {
	_, found := s.blocks[c]
	return found, nil
}

func (s *repository_store) GetSize(ctx context.Context, c cid.Cid) (int, error) {
	data, found := s.blocks[c]
	if !found {
		return 0, fmt.Errorf("block %s not found", c)
	}
	return len(data), nil
}

func (s *repository_store) DeleteBlock(ctx context.Context, c cid.Cid) error {
	delete(s.blocks, c)
	return nil
}

func (s *repository_store) AllKeysChan(ctx context.Context) (<-chan cid.Cid, error) {
	ch := make(chan cid.Cid, len(s.order))
	for _, c := range s.order {
		ch <- c
	}
	close(ch)
	return ch, nil
}

func (s *repository_store) HashOnRead(enabled bool) {}

// repository_nodes lists the content ids of every node of a tree, computing
// any not yet computed.
func repository_nodes(node *mst.Node, out *[]cid.Cid) error {
	if node == nil {
		return nil
	}
	c := node.CID
	if c == nil || node.Dirty {
		data := node.NodeData()
		_, computed, err := data.Bytes()
		if err != nil {
			return err
		}
		c = computed
	}
	*out = append(*out, *c)
	for _, entry := range node.Entries {
		if entry.Child != nil {
			if err := repository_nodes(entry.Child, out); err != nil {
				return err
			}
		} else if entry.ChildCID != nil {
			*out = append(*out, *entry.ChildCID)
		}
	}
	return nil
}

// repository_node_set is the set of a tree's nodes.
func repository_node_set(tree *mst.Tree) (map[cid.Cid]bool, error) {
	var list []cid.Cid
	if err := repository_nodes(tree.Root, &list); err != nil {
		return nil, err
	}
	set := make(map[cid.Cid]bool, len(list))
	for _, c := range list {
		set[c] = true
	}
	return set, nil
}

// === The tree a writer keeps ===
//
// A repository's tree is read from its blocks once and kept in memory between
// commits, with the set of its nodes and how many of its keys name each
// record, so a commit reads nothing back and drops by difference the blocks
// it no longer reaches. Only the repository's writer touches it; a few are
// kept, as many as fit a bound on the memory they take together, the least
// lately used going first.

// A repository_tree is a repository's tree as of a root, with how many keys
// it holds. Its writer changes keys as it commits while the trees kept are
// measured together under repository_trees_lock (repository_tree_keep), so
// keys is read and written atomically.
type repository_tree struct {
	root   string
	tree   *mst.Tree
	nodes  map[cid.Cid]bool
	values map[cid.Cid]int
	keys   atomic.Int64
	used   time.Time
}

// repository_trees_maximum is how many trees are kept at once, and
// repository_trees_bytes how much memory they may take together, as
// repository_tree_key_bytes estimates it: room for two trees of an import at
// its bound (repository_import_records), so two imports at once do not drop
// each other's tree at every batch. The tree just used is kept past both.
var repository_trees_maximum = 16
var repository_trees_bytes int64 = 768 << 20

// repository_tree_key_bytes is about the memory a kept tree takes for each of
// its keys: the entry, its key and record id, and its share of the node and
// record sets: some 350 bytes as measured on a tree of 40,000 records, and
// the same for a key naming a record other keys name.
const repository_tree_key_bytes = 350

// size estimates the memory a tree takes.
func (t *repository_tree) size() int64 {
	return t.keys.Load() * repository_tree_key_bytes
}

var repository_trees = map[string]*repository_tree{}
var repository_trees_lock sync.Mutex

// repository_tree_key is the key a repository's tree is kept under.
func repository_tree_key(user *User, account string) string {
	return user.UID + "/" + account
}

// repository_tree_load is the repository's tree as of its root, kept or read
// from its blocks. The caller holds the writer and has read r afresh.
func repository_tree_load(ctx context.Context, db *DB, r *repository) (*repository_tree, error) {
	key := repository_tree_key(r.user, r.account)
	repository_trees_lock.Lock()
	t := repository_trees[key]
	if t != nil && t.root == r.root {
		t.used = time.Now()
		repository_trees_lock.Unlock()
		return t, nil
	}
	repository_trees_lock.Unlock()
	t = &repository_tree{root: r.root, nodes: map[cid.Cid]bool{}, values: map[cid.Cid]int{}}
	if r.root == "" {
		empty := mst.NewEmptyTree()
		t.tree = &empty
	} else {
		root, err := cid.Decode(r.root)
		if err != nil {
			return nil, err
		}
		tree, err := mst.LoadTreeFromStore(ctx, &repository_source{db.internal, r.account}, root)
		if err != nil {
			return nil, err
		}
		t.tree = tree
		if t.nodes, err = repository_node_set(tree); err != nil {
			return nil, err
		}
		tree.Walk(func(key []byte, value cid.Cid) error {
			t.values[value]++
			t.keys.Add(1)
			return nil
		})
	}
	repository_tree_keep(key, t)
	return t, nil
}

// repository_tree_keep keeps a tree as used now, letting the least lately used
// of the others go past repository_trees_maximum or repository_trees_bytes.
func repository_tree_keep(key string, t *repository_tree) {
	repository_trees_lock.Lock()
	defer repository_trees_lock.Unlock()
	t.used = time.Now()
	repository_trees[key] = t
	var total int64
	for _, kept := range repository_trees {
		total += kept.size()
	}
	for len(repository_trees) > 1 && (len(repository_trees) > repository_trees_maximum || total > repository_trees_bytes) {
		oldest := ""
		for k, kept := range repository_trees {
			if k != key && (oldest == "" || kept.used.Before(repository_trees[oldest].used)) {
				oldest = k
			}
		}
		total -= repository_trees[oldest].size()
		delete(repository_trees, oldest)
	}
}

// repository_tree_drop forgets a repository's tree: a change that failed may
// have left it part made, and a repository removed has none.
func repository_tree_drop(user *User, account string) {
	repository_trees_lock.Lock()
	delete(repository_trees, repository_tree_key(user, account))
	repository_trees_lock.Unlock()
}

// === Records ===

// repository_encode puts a record in the network's form: parsed under the
// data model, encoded as DAG-CBOR, addressed by its content.
func repository_encode(record map[string]any) (map[string]any, []byte, cid.Cid, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, nil, cid.Undef, err
	}
	parsed, err := atdata.UnmarshalJSON(raw)
	if err != nil {
		return nil, nil, cid.Undef, fmt.Errorf("record: %w", err)
	}
	data, err := atdata.MarshalCBOR(parsed)
	if err != nil {
		return nil, nil, cid.Undef, err
	}
	return parsed, data, repository_cid(cid_dagcbor, data), nil
}

// repository_cid is the content id of a block under a prefix.
func repository_cid(prefix cid.Prefix, data []byte) cid.Cid {
	c, _ := prefix.Sum(data)
	return c
}

// repository_record reads a record of an account as it stands, committed or
// waiting: its content id and its value, or empty when there is none.
func repository_record(user *User, account string, collection string, rkey string) (string, map[string]any) {
	db := repository_database(user)
	defer db.close()
	row, _ := db.row("select n.cid, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid where r.account=? and r.collection=? and r.rkey=?", account, collection, rkey)
	if row == nil {
		return "", nil
	}
	value, err := atdata.UnmarshalCBOR(repository_bytes(row["data"]))
	if err != nil {
		return "", nil
	}
	return row_string(row, "cid"), value
}

// repository_records lists an account's records of a collection, newest
// record key first (or oldest with reverse), from the cursor given, up to
// limit of them; the cursor is the record key to continue from.
func repository_records(user *User, account string, collection string, limit int, cursor string, reverse bool) ([]map[string]any, string) {
	db := repository_database(user)
	defer db.close()
	order, compare := "desc", "<"
	if reverse {
		order, compare = "asc", ">"
	}
	query := "select r.rkey, n.cid, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid where r.account=? and r.collection=?"
	args := []any{account, collection}
	if cursor != "" {
		query += " and r.rkey" + compare + "?"
		args = append(args, cursor)
	}
	query += " order by r.rkey " + order + " limit ?"
	args = append(args, limit+1)
	rows, _ := db.rows(query, args...)
	var out []map[string]any
	next := ""
	for i, row := range rows {
		if i == limit {
			next = row_string(rows[i-1], "rkey")
			break
		}
		value, err := atdata.UnmarshalCBOR(repository_bytes(row["data"]))
		if err != nil {
			continue
		}
		out = append(out, map[string]any{"rkey": row_string(row, "rkey"), "cid": row_string(row, "cid"), "value": value})
	}
	return out, next
}

// === Writing ===

// repository_writable refuses a write to an account taken down, or gone, and
// answers the domain the account is on, whose host its events are told
// through and counted against (atproto_budget_hold).
func repository_writable(r *repository) (string, error) {
	row := account_hosted_get(r.user, r.account)
	if row == nil {
		return "", fmt.Errorf("no such account")
	}
	if atproto_down(row) {
		return "", atproto_takendown
	}
	domain, _ := account_data(row)["domain"].(string)
	return domain, nil
}

// repository_commits is how many commits n operations make at the most a
// relay takes in one.
func repository_commits(n int) int64 {
	return int64(max(1, (n+repository_commit_maximum-1)/repository_commit_maximum))
}

// repository_write records a change to an account's repository and commits
// it, or leaves it waiting when the budget is tight and the change may wait
// (a sourced post, decision 30). The record is readable at once either way;
// a relay learns of it with the commit. Answers the record's content id and
// whether the commit was made now. The caller holds the writer.
func repository_write(ctx context.Context, r *repository, collection string, rkey string, record map[string]any, sourced bool) (string, bool, error) {
	_, data, c, err := repository_encode(record)
	if err != nil {
		return "", false, err
	}
	domain, err := repository_writable(r)
	if err != nil {
		return "", false, err
	}
	op := repository_operation{path: collection + "/" + rkey, cid: &c, data: data}
	ops := append(repository_waiting(r), op)
	release, refused := atproto_budget_reserve(r.did, domain, repository_commits(len(ops)), sourced, false)
	if refused != nil {
		return c.String(), false, repository_hold(ctx, r, []repository_operation{op}, sourced, true)
	}
	defer release()
	if _, err := repository_commit(ctx, r, ops); err != nil {
		return "", false, err
	}
	return c.String(), true, nil
}

// repository_remove deletes a record, now or when the budget allows as
// repository_write does. A record the tree never held - one that only waited
// - has its waits dropped and nothing deleted, which relays would refuse as
// the deletion of nothing. The caller holds the writer.
func repository_remove(ctx context.Context, r *repository, collection string, rkey string, sourced bool) (bool, error) {
	domain, err := repository_writable(r)
	if err != nil {
		return false, err
	}
	db := repository_database(r.user)
	defer db.close()
	if held, _ := db.exists("select 1 from records where account=? and collection=? and rkey=?", r.account, collection, rkey); !held {
		return false, nil
	}
	if err := repository_current(ctx, db, r); err != nil {
		return false, err
	}
	t, err := repository_tree_load(ctx, db, r)
	if err != nil {
		return false, err
	}
	op := repository_operation{path: collection + "/" + rkey}
	committed, err := t.tree.Get([]byte(op.path))
	if err != nil {
		return false, err
	}
	if committed == nil {
		return false, repository_hold(ctx, r, []repository_operation{op}, sourced, false)
	}
	ops := append(repository_waiting(r), op)
	release, refused := atproto_budget_reserve(r.did, domain, repository_commits(len(ops)), sourced, false)
	if refused != nil {
		return false, repository_hold(ctx, r, []repository_operation{op}, sourced, true)
	}
	defer release()
	_, err = repository_commit(ctx, r, ops)
	return err == nil, err
}

// repository_waiting reads the operations of a repository that wait for the
// budget, oldest first, each with its row: the change that commits one drops
// its row with it. The caller holds the writer.
func repository_waiting(r *repository) []repository_operation {
	db := repository_database(r.user)
	defer db.close()
	rows, _ := db.rows("select id, path, cid from waiting where account=? order by created, rowid", r.account)
	var ops []repository_operation
	for _, row := range rows {
		op := repository_operation{path: row_string(row, "path"), waiting: []string{row_string(row, "id")}}
		if text := row_string(row, "cid"); text != "" {
			c, err := cid.Decode(text)
			if err != nil {
				continue
			}
			op.cid = &c
			op.data, _ = repository_block(context.Background(), db.internal, r.account, text)
		}
		ops = append(ops, op)
	}
	return ops
}

// repository_hold keeps operations waiting for the budget: the index changed
// at once so the record reads as it now stands, the record's block kept, and
// a waiting row for each, which is the last word on its path. With wait false
// a deletion only drops what waited, for a record the tree never held. The
// caller holds the writer.
func repository_hold(ctx context.Context, r *repository, ops []repository_operation, sourced bool, wait bool) error {
	db := repository_database(r.user)
	defer db.close()
	if err := repository_current(ctx, db, r); err != nil {
		return err
	}
	t, err := repository_tree_load(ctx, db, r)
	if err != nil {
		return err
	}
	return repository_transaction(ctx, db, func(tx *sql.Tx) error {
		var candidates []cid.Cid
		for _, op := range ops {
			rows, err := tx.QueryContext(ctx, "select cid from waiting where account=? and path=? and cid!=''", r.account, op.path)
			if err != nil {
				return err
			}
			for rows.Next() {
				var text string
				if err := rows.Scan(&text); err != nil {
					rows.Close()
					return err
				}
				if c, err := cid.Decode(text); err == nil {
					candidates = append(candidates, c)
				}
			}
			rows.Close()
			if _, err := tx.ExecContext(ctx, "delete from waiting where account=? and path=?", r.account, op.path); err != nil {
				return err
			}
			replaced, err := repository_index(ctx, tx, r.account, op)
			if err != nil {
				return err
			}
			candidates = append(candidates, replaced...)
			if op.cid != nil && op.data != nil {
				if _, err := tx.ExecContext(ctx, "insert or ignore into blocks (account, cid, data) values (?, ?, ?)", r.account, op.cid.String(), op.data); err != nil {
					return err
				}
			}
			if wait {
				text := ""
				if op.cid != nil {
					text = op.cid.String()
				}
				if _, err := tx.ExecContext(ctx, "insert into waiting (id, account, path, cid, sourced, created) values (?, ?, ?, ?, ?, ?)", uid(), r.account, op.path, text, sourced, now()); err != nil {
					return err
				}
			}
		}
		return repository_unreferenced(ctx, tx, r.account, t, candidates)
	})
}

// repository_index makes an operation's change to the index of records: a
// record written takes its path, a deletion drops it, and the blobs the path
// names (citations) change with it. Answers the content id the path named
// before, when the change replaced it.
func repository_index(ctx context.Context, tx *sql.Tx, account string, op repository_operation) ([]cid.Cid, error) {
	collection, rkey, _ := strings.Cut(op.path, "/")
	var replaced []cid.Cid
	var held string
	err := tx.QueryRowContext(ctx, "select cid from records where account=? and collection=? and rkey=?", account, collection, rkey).Scan(&held)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if held != "" && (op.cid == nil || held != op.cid.String()) {
		if c, err := cid.Decode(held); err == nil {
			replaced = append(replaced, c)
		}
	}
	if op.cid == nil {
		_, err = tx.ExecContext(ctx, "delete from records where account=? and collection=? and rkey=?", account, collection, rkey)
	} else {
		// A follow or block keeps the person it names beside it
		// (repository_subject).
		subject := ""
		if repository_graph_collections[collection] {
			data := op.data
			if data == nil {
				if data, err = repository_block(ctx, tx, account, op.cid.String()); err != nil {
					return nil, err
				}
			}
			subject = repository_subject(collection, data)
		}
		_, err = tx.ExecContext(ctx, "insert into records (account, collection, rkey, cid, subject, created, updated) values (?, ?, ?, ?, ?, ?, 0) on conflict(account, collection, rkey) do update set cid=excluded.cid, subject=excluded.subject, updated=? where cid!=excluded.cid", account, collection, rkey, op.cid.String(), subject, now(), now())
	}
	if err != nil || (op.cid != nil && held == op.cid.String()) {
		return replaced, err
	}
	return replaced, repository_cite(ctx, tx, account, op)
}

// repository_cite keeps the blobs a record written names (citations) in
// place of those its path named before; a deletion's path names none.
func repository_cite(ctx context.Context, tx *sql.Tx, account string, op repository_operation) error {
	if _, err := tx.ExecContext(ctx, "delete from citations where account=? and path=?", account, op.path); err != nil {
		return err
	}
	if op.cid == nil {
		return nil
	}
	data := op.data
	if data == nil {
		var err error
		if data, err = repository_block(ctx, tx, account, op.cid.String()); err != nil {
			return err
		}
	}
	for _, blob := range repository_cited(data) {
		if _, err := tx.ExecContext(ctx, "insert or ignore into citations (account, path, blob) values (?, ?, ?)", account, op.path, blob); err != nil {
			return err
		}
	}
	return nil
}

// repository_cited are the blobs a record's block names, however deep, each
// once.
func repository_cited(data []byte) []string {
	record, err := atdata.UnmarshalCBOR(data)
	if err != nil {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	xrpc_blobs_in(xrpc_plain(record), func(id string) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	})
	return out
}

// repository_cite_held keeps the blobs the records held name (citations),
// reading the records one at a time: an account's, or every account's where
// account is "".
func repository_cite_held(db *DB, account string) error {
	query := "select r.account, r.collection, r.rkey, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid"
	var values []any
	if account != "" {
		query += " where r.account=?"
		values = append(values, account)
	}
	rows, err := db.internal.Query(query, values...)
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
		for _, blob := range repository_cited(data) {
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

// repository_citations makes sure an account's citations are whole before
// they are read: a repository that came without them, after
// networks_upgrade_5 filled the rest, has them filled from its records under
// its writer, so no record changes while they are read, and is marked cited.
// A read that fails is its error, never citations taken as whole.
func repository_citations(user *User, account string) error {
	db := repository_database(user)
	defer db.close()
	if db == nil {
		return fmt.Errorf("the user's networks.db could not be opened")
	}
	cited := func() (bool, error) {
		uncited, err := db.exists("select 1 from repositories where account=? and cited=0", account)
		return !uncited, err
	}
	if whole, err := cited(); err != nil || whole {
		return err
	}
	release := repository_lock(user, account)
	defer release()
	if whole, err := cited(); err != nil || whole {
		return err
	}
	if err := repository_cite_held(db, account); err != nil {
		return err
	}
	return db.exec_e("update repositories set cited=1 where account=?", account)
}

// repository_graph_collections are the collections whose records name a
// person by their subject, which the records index keeps (records.subject), so
// the record naming one is found without reading the collection.
var repository_graph_collections = map[string]bool{"app.bsky.graph.follow": true, "app.bsky.graph.block": true}

// repository_subject is the person a record of a graph collection names: its
// subject, or empty for any other collection, a record that cannot be read or
// one whose subject is not text.
func repository_subject(collection string, data []byte) string {
	if !repository_graph_collections[collection] || data == nil {
		return ""
	}
	value, err := atdata.UnmarshalCBOR(data)
	if err != nil {
		return ""
	}
	subject, _ := value["subject"].(string)
	return subject
}

// repository_subjects fills records.subject for the graph records held, of
// one account or, for none named, of every account in the file, each read
// once.
func repository_subjects(db *DB, account string) error {
	query := "select r.account, r.collection, r.rkey, n.data from records r join blocks n on n.account=r.account and n.cid=r.cid where r.collection in ('app.bsky.graph.follow', 'app.bsky.graph.block')"
	var values []any
	if account != "" {
		query += " and r.account=?"
		values = append(values, account)
	}
	type named struct{ account, collection, rkey, subject string }
	var found []named
	rows, err := db.internal.Query(query, values...)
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
		if n.subject = repository_subject(n.collection, data); n.subject != "" {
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

// repository_graphed fills the subjects of an account's graph records where
// its repository came without them - moved from user.db (user_upgrade_6)
// after this file had the column - and marks it whole. The caller holds the
// repository's writer, so no record is written meanwhile.
func repository_graphed(db *DB, account string) error {
	ungraphed, err := db.exists("select 1 from repositories where account=? and graphed=0", account)
	if err != nil || !ungraphed {
		return err
	}
	if err := repository_subjects(db, account); err != nil {
		return err
	}
	return db.exec_e("update repositories set graphed=1 where account=?", account)
}

// repository_unreferenced drops the record blocks among candidates that
// nothing reaches any more: no key of the tree, no record of the index and no
// operation waiting.
func repository_unreferenced(ctx context.Context, tx *sql.Tx, account string, t *repository_tree, candidates []cid.Cid) error {
	seen := map[cid.Cid]bool{}
	for _, c := range candidates {
		if seen[c] || t.values[c] > 0 || t.nodes[c] {
			continue
		}
		seen[c] = true
		var found int
		err := tx.QueryRowContext(ctx, "select 1 from records where account=? and cid=? union all select 1 from waiting where account=? and cid=? limit 1", account, c.String(), account, c.String()).Scan(&found)
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx, "delete from blocks where account=? and cid=?", account, c.String()); err != nil {
			return err
		}
	}
	return nil
}

// repository_fold makes each path's operations one, the last, in the place
// of the first, carrying every waiting row it stands for: a relay refuses a
// commit naming a path twice. Answers the folded operations and the records
// the ones folded away wrote.
func repository_fold(ops []repository_operation) ([]repository_operation, []cid.Cid) {
	index := map[string]int{}
	var folded []repository_operation
	var superseded []cid.Cid
	for _, op := range ops {
		if i, seen := index[op.path]; seen {
			before := folded[i]
			if before.cid != nil {
				superseded = append(superseded, *before.cid)
			}
			op.waiting = append(append([]string{}, before.waiting...), op.waiting...)
			folded[i] = op
			continue
		}
		index[op.path] = len(folded)
		folded = append(folded, op)
	}
	return folded, superseded
}

// repository_key is the account's signing key in the form the commit signs
// with.
func repository_key(user *User, account string) (*atcrypto.PrivateKeyP256, error) {
	key := keypair_get(user, account, key_signing)
	if key == nil {
		return nil, fmt.Errorf("account has no signing key")
	}
	private, err := key_p256_private(key.Private)
	if err != nil {
		return nil, err
	}
	return atcrypto.ParsePrivateBytesP256(private.D.FillBytes(make([]byte, 32)))
}

// A repository_made is one commit of a change: its id and block, its revision
// and the tree's root, the revision and root it follows, the operations it
// carries and the blocks a relay is sent with it.
type repository_made struct {
	head       cid.Cid
	encoded    []byte
	rev        string
	root       cid.Cid
	since      string
	prior      string
	operations []repository_operation
	archive    []byte
}

// A repository_change is what one repository_commit makes: its commits in
// order, every operation as folded, the tree after them, the node blocks
// written, the record blocks of the operations made, and the records the
// operations folded away wrote.
type repository_change struct {
	commits    []repository_made
	folded     []repository_operation
	tree       *mst.Tree
	written    map[cid.Cid][]byte
	records    map[cid.Cid][]byte
	superseded []cid.Cid
}

// repository_commit makes a change to a repository: its operations, each
// path's last, applied to the tree, signed as one commit or - past what a
// relay takes in one - several, each its own revision; the blocks kept, the
// index changed, the waiting rows the operations stand for dropped, the row
// moved on and the blocks no longer reached dropped, all in one transaction;
// then each commit sent out on the stream with the blocks a relay needs - the
// commit, the changed nodes and the records written. An operation that would
// change nothing - a record written as it stands, the deletion of a record
// the tree does not hold - changes the index alone, and a change of nothing
// but those makes no commit. A commit with no operations (ops nil) re-signs
// the tree, which is how a new signing key is announced. An account taken
// down is refused; a deactivated one commits without telling the stream,
// whose relays the #sync on activation tells. The caller holds the writer.
func repository_commit(ctx context.Context, r *repository, ops []repository_operation) (*repository_event, error) {
	row := account_hosted_get(r.user, r.account)
	if row == nil {
		return nil, fmt.Errorf("no such account")
	}
	if atproto_down(row) {
		return nil, atproto_takendown
	}
	quiet := atproto_deactivated(row)
	key, err := repository_key(r.user, r.account)
	if err != nil {
		return nil, err
	}
	db := repository_database(r.user)
	defer db.close()
	if db == nil {
		return nil, fmt.Errorf("the user's database could not be opened")
	}
	if err := repository_current(ctx, db, r); err != nil {
		return nil, err
	}
	t, err := repository_tree_load(ctx, db, r)
	if err != nil {
		return nil, fmt.Errorf("repository %s: %w", r.account, err)
	}
	folded, superseded := repository_fold(ops)
	change, err := repository_build(ctx, db, r, t, key, folded, ops == nil, quiet)
	if err != nil {
		repository_tree_drop(r.user, r.account)
		return nil, err
	}
	change.superseded = superseded
	nodes := t.nodes
	if len(change.commits) > 0 {
		if nodes, err = repository_node_set(change.tree); err != nil {
			repository_tree_drop(r.user, r.account)
			return nil, err
		}
		for _, made := range change.commits {
			for _, op := range made.operations {
				if op.previous != nil {
					if t.values[*op.previous]--; t.values[*op.previous] <= 0 {
						delete(t.values, *op.previous)
					}
					t.keys.Add(-1)
				}
				if op.cid != nil {
					t.values[*op.cid]++
					t.keys.Add(1)
				}
			}
		}
	}
	err = repository_transaction(ctx, db, func(tx *sql.Tx) error {
		return repository_persist(ctx, tx, r, t, change, nodes)
	})
	if err != nil {
		repository_tree_drop(r.user, r.account)
		return nil, err
	}
	if len(change.commits) == 0 {
		return nil, nil
	}
	last := change.commits[len(change.commits)-1]
	t.tree, t.nodes, t.root = change.tree, nodes, last.root.String()
	repository_tree_keep(repository_tree_key(r.user, r.account), t)
	r.root, r.head, r.rev = last.root.String(), last.head.String(), last.rev
	event := &repository_event{head: r.head, rev: r.rev}
	if quiet {
		return event, nil
	}
	domain, _ := account_data(row)["domain"].(string)
	for _, made := range change.commits {
		event.sequence = stream_append(r.did, domain, "#commit", repository_body(r.did, made))
	}
	atproto_notify(domain)
	return event, nil
}

// repository_build applies folded operations to the tree, a commit's worth at
// a time, and signs each commit. The kept tree itself is changed, never a
// copy of it, so a change costs what it changes, not what the repository
// holds: a part of a change that would make a commit's blocks larger than a
// relay takes is undone (repository_undo) and tried again at half as many
// operations, and on an error the caller drops the kept tree, to be read
// again. A deactivated account's commits go to no relay and are made whole.
func repository_build(ctx context.Context, db *DB, r *repository, t *repository_tree, key *atcrypto.PrivateKeyP256, folded []repository_operation, resign bool, quiet bool) (*repository_change, error) {
	change := &repository_change{folded: folded, tree: t.tree, written: map[cid.Cid][]byte{}, records: map[cid.Cid][]byte{}}
	since, prior := r.rev, r.root
	for i := 0; i < len(folded) || (resign && len(change.commits) == 0); {
		limit := len(folded) - i
		if !quiet {
			limit = min(limit, repository_commit_maximum)
		}
		for {
			end, applied, err := repository_apply(change.tree, folded, i, limit, quiet)
			if err != nil {
				return nil, err
			}
			if len(applied) == 0 && !resign {
				i = end
				break
			}
			made, store, err := repository_seal(ctx, db, r, key, change.tree, applied, since, prior)
			if err != nil {
				return nil, err
			}
			if !quiet && len(made.archive) > repository_commit_size && len(applied) > 1 {
				if err := repository_undo(change.tree, applied); err != nil {
					return nil, err
				}
				limit = len(applied) / 2
				continue
			}
			i = end
			for _, c := range store.order {
				change.written[c] = store.blocks[c]
			}
			for _, op := range applied {
				if op.cid != nil && op.data != nil {
					change.records[*op.cid] = op.data
				}
			}
			change.commits = append(change.commits, *made)
			since, prior = made.rev, made.root.String()
			break
		}
	}
	return change, nil
}

// repository_apply applies folded operations from the one at from to the
// tree, until limit of them have changed it or, for a commit a relay is sent,
// the records written would pass what one commit carries. Answers where it
// stopped and the operations that changed the tree, their previous values
// filled in; the others - a record written as the tree holds it, a deletion
// of a key it does not hold - change nothing in it.
func repository_apply(tree *mst.Tree, folded []repository_operation, from int, limit int, quiet bool) (int, []repository_operation, error) {
	var applied []repository_operation
	size := 0
	for k := from; k < len(folded); k++ {
		op := folded[k]
		if len(applied) == limit || (!quiet && len(applied) > 0 && size+len(op.data) > repository_commit_size) {
			return k, applied, nil
		}
		result, err := atrepo.ApplyOp(tree, op.path, op.cid)
		if err != nil {
			return 0, nil, fmt.Errorf("record %s: %w", op.path, err)
		}
		if result.IsCreate() || result.IsUpdate() || result.IsDelete() {
			op.previous = result.Prev
			applied = append(applied, op)
			size += len(op.data)
		}
	}
	return len(folded), applied, nil
}

// repository_undo undoes operations repository_apply applied to the tree,
// the last first, each by its previous value, so the tree holds what it held
// before them. The nodes the undoing touches are marked changed, so the next
// commit writes each as it then stands.
func repository_undo(tree *mst.Tree, applied []repository_operation) error {
	for k := len(applied) - 1; k >= 0; k-- {
		if _, err := atrepo.ApplyOp(tree, applied[k].path, applied[k].previous); err != nil {
			return fmt.Errorf("record %s not undone: %w", applied[k].path, err)
		}
	}
	return nil
}

// repository_seal signs the tree as it stands as a commit following since
// and prior, and builds the archive a relay is sent with it: the commit
// first as its root, then the nodes changed, then the records written. A
// commit that changes nothing - a new signing key announced, an account
// activated - carries the tree's root from the database. Answers the commit
// and the nodes written.
func repository_seal(ctx context.Context, db *DB, r *repository, key *atcrypto.PrivateKeyP256, tree *mst.Tree, applied []repository_operation, since string, prior string) (*repository_made, *repository_store, error) {
	store := repository_store_new()
	root, err := tree.WriteDiffBlocks(ctx, store)
	if err != nil {
		return nil, nil, err
	}
	commit := atrepo.Commit{DID: r.did, Version: atrepo.ATPROTO_REPO_VERSION, Data: *root, Rev: repository_clock.Next().String()}
	if err := commit.Sign(key); err != nil {
		return nil, nil, err
	}
	var encoded bytes.Buffer
	if err := commit.MarshalCBOR(&encoded); err != nil {
		return nil, nil, err
	}
	head := repository_cid(cid_dagcbor, encoded.Bytes())
	var archive bytes.Buffer
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{head}, Version: 1}, &archive); err != nil {
		return nil, nil, err
	}
	carutil.LdWrite(&archive, head.Bytes(), encoded.Bytes())
	for _, c := range store.order {
		carutil.LdWrite(&archive, c.Bytes(), store.blocks[c])
	}
	if _, written := store.blocks[*root]; !written {
		data, err := repository_block(ctx, db.internal, r.account, root.String())
		if err != nil {
			return nil, nil, err
		}
		if data != nil {
			carutil.LdWrite(&archive, root.Bytes(), data)
		}
	}
	written := map[cid.Cid]bool{}
	for _, op := range applied {
		if op.cid != nil && op.data != nil && !written[*op.cid] {
			written[*op.cid] = true
			carutil.LdWrite(&archive, op.cid.Bytes(), op.data)
		}
	}
	return &repository_made{head: head, encoded: encoded.Bytes(), rev: commit.Rev, root: *root, since: since, prior: prior, operations: applied, archive: archive.Bytes()}, store, nil
}

// repository_persist writes a change in the transaction tx: the last
// commit's block, the nodes and records it reaches, each operation's change
// to the index and its waiting rows dropped, the row moved on, and the blocks
// the change left unreached dropped - the commit before it, the nodes no
// longer in the tree and the records no longer named.
func repository_persist(ctx context.Context, tx *sql.Tx, r *repository, t *repository_tree, change *repository_change, nodes map[cid.Cid]bool) error {
	insert := "insert or ignore into blocks (account, cid, data) values (?, ?, ?)"
	candidates := append([]cid.Cid{}, change.superseded...)
	if len(change.commits) > 0 {
		last := change.commits[len(change.commits)-1]
		if _, err := tx.ExecContext(ctx, insert, r.account, last.head.String(), last.encoded); err != nil {
			return err
		}
		for c, data := range change.written {
			if nodes[c] {
				if _, err := tx.ExecContext(ctx, insert, r.account, c.String(), data); err != nil {
					return err
				}
			}
		}
		for c, data := range change.records {
			if _, err := tx.ExecContext(ctx, insert, r.account, c.String(), data); err != nil {
				return err
			}
		}
		for _, made := range change.commits {
			for _, op := range made.operations {
				if op.previous != nil {
					candidates = append(candidates, *op.previous)
				}
			}
		}
	}
	for _, op := range change.folded {
		replaced, err := repository_index(ctx, tx, r.account, op)
		if err != nil {
			return err
		}
		candidates = append(candidates, replaced...)
		for _, id := range op.waiting {
			if _, err := tx.ExecContext(ctx, "delete from waiting where id=?", id); err != nil {
				return err
			}
		}
	}
	if len(change.commits) > 0 {
		last := change.commits[len(change.commits)-1]
		if _, err := tx.ExecContext(ctx, "update repositories set root=?, head=?, rev=?, updated=? where account=?", last.root.String(), last.head.String(), last.rev, now(), r.account); err != nil {
			return err
		}
		if r.head != "" && r.head != last.head.String() {
			if _, err := tx.ExecContext(ctx, "delete from blocks where account=? and cid=?", r.account, r.head); err != nil {
				return err
			}
		}
		for c := range t.nodes {
			if !nodes[c] {
				if _, err := tx.ExecContext(ctx, "delete from blocks where account=? and cid=?", r.account, c.String()); err != nil {
					return err
				}
			}
		}
	}
	return repository_unreferenced(ctx, tx, r.account, &repository_tree{values: t.values, nodes: nodes}, candidates)
}

// repository_body is a commit's #commit event: what changed, with the
// previous root for a relay to check the diff against (sync 1.1), and the
// previous revision.
func repository_body(did string, made repository_made) map[string]any {
	changes := []any{}
	for _, op := range made.operations {
		action := "create"
		switch {
		case op.cid == nil:
			action = "delete"
		case op.previous != nil:
			action = "update"
		}
		change := map[string]any{"action": action, "path": op.path, "cid": nil}
		if op.cid != nil {
			change["cid"] = atdata.CIDLink(*op.cid)
		}
		if op.previous != nil {
			change["prev"] = atdata.CIDLink(*op.previous)
		}
		changes = append(changes, change)
	}
	body := map[string]any{
		"rebase": false,
		"tooBig": false,
		"repo":   did,
		"commit": atdata.CIDLink(made.head),
		"rev":    made.rev,
		"since":  nil,
		"blocks": atdata.Bytes(made.archive),
		"ops":    changes,
		"blobs":  []any{},
	}
	if made.since != "" {
		body["since"] = made.since
	}
	if made.prior != "" {
		if c, err := cid.Decode(made.prior); err == nil {
			body["prevData"] = atdata.CIDLink(c)
		}
	}
	return body
}

// === Reading ===

// repository_visit walks the tree under root, reading each node's block with
// get: node is given each node's block before its keys, and entry each key in
// order with the record it names. A node met twice, or a tree deeper than
// repository_depth, is refused: no tree a writer makes has either.
func repository_visit(get func(cid.Cid) ([]byte, error), root cid.Cid, node func(cid.Cid, []byte) error, entry func([]byte, cid.Cid) error) error {
	seen := map[cid.Cid]bool{}
	var visit func(c cid.Cid, depth int) error
	visit = func(c cid.Cid, depth int) error {
		if depth > repository_depth {
			return fmt.Errorf("the tree is deeper than %d", repository_depth)
		}
		if seen[c] {
			return fmt.Errorf("node %s is in the tree twice", c)
		}
		seen[c] = true
		data, err := get(c)
		if err != nil {
			return err
		}
		if data == nil {
			return fmt.Errorf("node %s is missing", c)
		}
		if node != nil {
			if err := node(c, data); err != nil {
				return err
			}
		}
		nd, err := mst.NodeDataFromCBOR(bytes.NewReader(data))
		if err != nil {
			return fmt.Errorf("node %s: %w", c, err)
		}
		if nd.Left != nil {
			if err := visit(*nd.Left, depth+1); err != nil {
				return err
			}
		}
		var key []byte
		for _, e := range nd.Entries {
			if e.PrefixLen < 0 || e.PrefixLen > int64(len(key)) {
				return fmt.Errorf("node %s: %w", c, mst.ErrInvalidTree)
			}
			key = append(append([]byte{}, key[:e.PrefixLen]...), e.KeySuffix...)
			if entry != nil {
				if err := entry(key, e.Value); err != nil {
					return err
				}
			}
			if e.Right != nil {
				if err := visit(*e.Right, depth+1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return visit(root, 0)
}

// repository_head is the repository's latest commit alone, as an archive
// rooted at it, with its revision: what a #sync event carries, from which a
// relay reads the repository afresh. Read as one state of the repository.
func repository_head(ctx context.Context, user *User, account string) ([]byte, string, error) {
	db := repository_database(user)
	defer db.close()
	tx, err := repository_snapshot(ctx, db)
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback()
	r, err := repository_read(ctx, tx, user, account)
	if err != nil {
		return nil, "", err
	}
	if r == nil || r.head == "" {
		return nil, "", repository_uncommitted
	}
	head, err := cid.Decode(r.head)
	if err != nil {
		return nil, "", err
	}
	data, err := repository_block(ctx, tx, account, r.head)
	if err != nil {
		return nil, "", err
	}
	if data == nil {
		return nil, "", fmt.Errorf("repository %s does not keep its commit %s", account, r.head)
	}
	var archive bytes.Buffer
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{head}, Version: 1}, &archive); err != nil {
		return nil, "", err
	}
	carutil.LdWrite(&archive, head.Bytes(), data)
	return archive.Bytes(), r.rev, nil
}

// repository_archive writes the whole repository as a CAR - the commit as its
// root, every node of the tree and every record - to the writer open answers,
// block by block as each is read, all of one state of the repository. open is
// called once the commit is read, so a repository with none is refused
// (repository_uncommitted) before anything is written.
func repository_archive(ctx context.Context, user *User, account string, open func() io.Writer) error {
	db := repository_database(user)
	defer db.close()
	tx, err := repository_snapshot(ctx, db)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := repository_read(ctx, tx, user, account)
	if err != nil {
		return err
	}
	if r == nil || r.head == "" {
		return repository_uncommitted
	}
	head, err := cid.Decode(r.head)
	if err != nil {
		return err
	}
	root, err := cid.Decode(r.root)
	if err != nil {
		return err
	}
	data, err := repository_block(ctx, tx, account, r.head)
	if err != nil {
		return err
	}
	if data == nil {
		return fmt.Errorf("repository %s does not keep its commit %s", account, r.head)
	}
	w := open()
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{head}, Version: 1}, w); err != nil {
		return err
	}
	if err := carutil.LdWrite(w, head.Bytes(), data); err != nil {
		return err
	}
	get := func(c cid.Cid) ([]byte, error) { return repository_block(ctx, tx, account, c.String()) }
	written := map[cid.Cid]bool{}
	return repository_visit(get, root, func(c cid.Cid, data []byte) error {
		return carutil.LdWrite(w, c.Bytes(), data)
	}, func(key []byte, value cid.Cid) error {
		if written[value] {
			return nil
		}
		written[value] = true
		data, err := get(value)
		if err != nil {
			return err
		}
		if data == nil {
			return fmt.Errorf("record %s is missing", key)
		}
		return carutil.LdWrite(w, value.Bytes(), data)
	})
}

// repository_proof answers a record with what proves it: the commit, the
// nodes of the tree on the way from its root to the record's key, and the
// record, as a CAR. False when the tree does not hold the key, as for a record
// that only waits. Read as one state of the repository.
func repository_proof(ctx context.Context, user *User, account string, path string) ([]byte, bool, error) {
	db := repository_database(user)
	defer db.close()
	tx, err := repository_snapshot(ctx, db)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	r, err := repository_read(ctx, tx, user, account)
	if err != nil {
		return nil, false, err
	}
	if r == nil || r.head == "" {
		return nil, false, repository_uncommitted
	}
	head, err := cid.Decode(r.head)
	if err != nil {
		return nil, false, err
	}
	data, err := repository_block(ctx, tx, account, r.head)
	if err != nil || data == nil {
		return nil, false, fmt.Errorf("repository %s does not keep its commit %s", account, r.head)
	}
	var archive bytes.Buffer
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{head}, Version: 1}, &archive); err != nil {
		return nil, false, err
	}
	carutil.LdWrite(&archive, head.Bytes(), data)
	key := []byte(path)
	next, err := cid.Decode(r.root)
	if err != nil {
		return nil, false, err
	}
	for depth := 0; depth <= repository_depth; depth++ {
		data, err := repository_block(ctx, tx, account, next.String())
		if err != nil {
			return nil, false, err
		}
		if data == nil {
			return nil, false, fmt.Errorf("node %s is missing", next)
		}
		carutil.LdWrite(&archive, next.Bytes(), data)
		nd, err := mst.NodeDataFromCBOR(bytes.NewReader(data))
		if err != nil {
			return nil, false, err
		}
		// The key's place: before the node's first key is its left subtree,
		// between two keys the subtree to the right of the lower one.
		below := nd.Left
		var previous []byte
		for _, e := range nd.Entries {
			if e.PrefixLen < 0 || e.PrefixLen > int64(len(previous)) {
				return nil, false, mst.ErrInvalidTree
			}
			entry := append(append([]byte{}, previous[:e.PrefixLen]...), e.KeySuffix...)
			previous = entry
			order := bytes.Compare(key, entry)
			if order == 0 {
				record, err := repository_block(ctx, tx, account, e.Value.String())
				if err != nil {
					return nil, false, err
				}
				if record == nil {
					return nil, false, fmt.Errorf("record %s is missing", path)
				}
				carutil.LdWrite(&archive, e.Value.Bytes(), record)
				return archive.Bytes(), true, nil
			}
			if order < 0 {
				break
			}
			below = e.Right
		}
		if below == nil {
			return nil, false, nil
		}
		next = *below
	}
	return nil, false, fmt.Errorf("the tree is deeper than %d", repository_depth)
}

// repository_readers counts the archives being written of each repository,
// which repository_reading holds to repository_readers_maximum at once.
var repository_readers = map[string]int{}
var repository_readers_lock sync.Mutex
var repository_readers_maximum = 2

// repository_transfers holds, for each repository, the clients moving an
// archive of it now, to a client (repository_reading) or from one
// (xrpc_import), each by the key every per-address limiter charges
// (rate_limit_client_key), an IPv6 one its /64: one transfer each, so one
// client cannot take every place.
var repository_transfers = map[string]map[string]bool{}

// repository_reading takes a place among the archives being written of a
// repository, and the reader's address's one transfer of it
// (repository_transfers), answering their release, or false when the places
// are all taken or the address holds its own already.
func repository_reading(user *User, account string, address string) (func(), bool) {
	key := repository_tree_key(user, account)
	repository_readers_lock.Lock()
	defer repository_readers_lock.Unlock()
	if repository_readers[key] >= repository_readers_maximum || repository_transfers[key][address] {
		return nil, false
	}
	repository_readers[key]++
	done := repository_transfer_take(key, address)
	return func() {
		repository_readers_lock.Lock()
		defer repository_readers_lock.Unlock()
		done()
		if repository_readers[key]--; repository_readers[key] <= 0 {
			delete(repository_readers, key)
		}
	}, true
}

// repository_transfer takes an address's one transfer of a repository
// (repository_transfers), answering its release, or false when it holds its
// own already.
func repository_transfer(user *User, account string, address string) (func(), bool) {
	key := repository_tree_key(user, account)
	repository_readers_lock.Lock()
	defer repository_readers_lock.Unlock()
	if repository_transfers[key][address] {
		return nil, false
	}
	done := repository_transfer_take(key, address)
	return func() {
		repository_readers_lock.Lock()
		defer repository_readers_lock.Unlock()
		done()
	}, true
}

// repository_transfer_take marks an address as moving an archive of a
// repository, answering the unmarking. The caller holds
// repository_readers_lock for both.
func repository_transfer_take(key string, address string) func() {
	if repository_transfers[key] == nil {
		repository_transfers[key] = map[string]bool{}
	}
	repository_transfers[key][address] = true
	return func() {
		if delete(repository_transfers[key], address); len(repository_transfers[key]) == 0 {
			delete(repository_transfers, key)
		}
	}
}

// === Importing ===
//
// An archive a client imports for an arriving account is read as it comes in
// into a staging table, block by block, its hashes checked by the reader;
// then its tree is walked from there twice: once to check every path, node
// and record, writing nothing, and once to commit the records in batches. The
// staged blocks go when the import ends, whether it was taken or not.

// repository_import_operations and repository_import_bytes bound a batch of
// imported records committed at once.
var repository_import_operations = 5000
var repository_import_bytes = 8 << 20

// repository_import_records bounds the records a repository may hold after
// an import, far above what a person's own posts, likes and follows come to.
// Each key of the tree costs the writer about repository_tree_key_bytes while
// the tree is kept, and an archive's keys may all name one record, so its
// size alone bounds them only loosely: half a gigabyte of shared ids is some
// ten million keys. A var so a test can lower it.
var repository_import_records = 1_000_000

// repository_staged reads a block of an import being checked, or nil.
func repository_staged(ctx context.Context, q repository_reader, account string, c cid.Cid) ([]byte, error) {
	var data []byte
	err := q.QueryRowContext(ctx, "select data from imports where account=? and cid=?", account, c.String()).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

// A repository_limited reads no more than its bound from a body, noting when
// the body runs past it, or past the bound the server holds a request's body
// to (http.MaxBytesReader).
type repository_limited struct {
	reader   io.Reader
	left     int64
	exceeded bool
}

func (l *repository_limited) Read(p []byte) (int, error) {
	var capped *http.MaxBytesError
	if l.left <= 0 {
		var probe [1]byte
		if n, err := l.reader.Read(probe[:]); n > 0 || errors.As(err, &capped) {
			l.exceeded = true
			return 0, fmt.Errorf("the archive is too large")
		}
		return 0, io.EOF
	}
	if int64(len(p)) > l.left {
		p = p[:l.left]
	}
	n, err := l.reader.Read(p)
	l.left -= int64(n)
	if errors.As(err, &capped) {
		l.exceeded = true
	}
	return n, err
}

// repository_import takes an archive into an account's repository as it comes
// from body, at most maximum bytes, and room bytes of the user's storage. The
// archive is staged whole before the repository's writer is taken, so a
// client sending it slowly holds no writer; then, under the writer, take
// answers the repository as it stands, or an error refusing the import, for
// an account changed while the archive came. The archive's commit must be the
// account's, and every key of its tree a valid path naming a record held in
// it; the records are written on top of the repository's own, signed with the
// account's key here. One import of an account runs at a time (xrpc_import).
func repository_import(ctx context.Context, user *User, account string, body io.Reader, maximum int64, room int64, take func() (*repository, error)) error {
	db := repository_database(user)
	defer db.close()
	clear := func(ctx context.Context) error {
		return repository_transaction(ctx, db, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "delete from imports where account=?", account)
			return err
		})
	}
	// What an import that did not finish left goes first, and this one's
	// when it ends.
	if err := clear(ctx); err != nil {
		return err
	}
	defer clear(context.Background())

	limited := &repository_limited{reader: body, left: maximum}
	reader, err := car.NewCarReader(limited)
	if err != nil {
		return &repository_refusal{http.StatusBadRequest, "InvalidRequest", "The archive could not be read"}
	}
	staged, err := repository_stage(ctx, db, account, reader, room)
	if limited.exceeded {
		return &repository_refusal{http.StatusRequestEntityTooLarge, "PayloadTooLarge", "The repository is too large"}
	}
	if err != nil {
		return err
	}
	release := repository_lock(user, account)
	defer release()
	r, err := take()
	if err != nil {
		return err
	}
	get := func(c cid.Cid) ([]byte, error) { return repository_staged(ctx, db.internal, r.account, c) }
	invalid := func(format string, values ...any) error {
		return &repository_refusal{http.StatusBadRequest, "InvalidRequest", fmt.Sprintf(format, values...)}
	}
	data, err := get(reader.Header.Roots[0])
	if err != nil {
		return err
	}
	var commit atrepo.Commit
	if data == nil || commit.UnmarshalCBOR(bytes.NewReader(data)) != nil || commit.VerifyStructure() != nil {
		return invalid("The archive has no commit")
	}
	if commit.DID != r.did {
		return invalid("The repository is not the account's")
	}

	// The first pass writes nothing: the archive is refused at its first
	// fault, or once the records it brings would take the repository past
	// repository_import_records.
	var records int
	if err := db.internal.QueryRowContext(ctx, "select count(*) from records where account=?", r.account).Scan(&records); err != nil {
		return err
	}
	var previous []byte
	err = repository_visit(get, commit.Data, func(c cid.Cid, data []byte) error {
		if c.Prefix() != cid_dagcbor {
			return invalid("Node %s is not DAG-CBOR", c)
		}
		return nil
	}, func(key []byte, value cid.Cid) error {
		if records++; records > repository_import_records {
			return &repository_refusal{http.StatusRequestEntityTooLarge, "PayloadTooLarge", fmt.Sprintf("The repository has more than the %d records this server takes", repository_import_records)}
		}
		if previous != nil && bytes.Compare(key, previous) <= 0 {
			return invalid("The tree's keys are out of order at %s", key)
		}
		previous = key
		if _, _, err := syntax.ParseRepoPath(string(key)); err != nil || !mst.IsValidKey(key) {
			return invalid("Invalid path %s", key)
		}
		if value.Prefix() != cid_dagcbor {
			return invalid("Record %s is not DAG-CBOR", key)
		}
		data, err := get(value)
		if err != nil {
			return err
		}
		if data == nil {
			return invalid("Record %s is missing", key)
		}
		if _, err := atdata.UnmarshalCBOR(data); err != nil {
			return invalid("Record %s: %v", key, err)
		}
		return nil
	})
	if err != nil {
		var refusal *repository_refusal
		if errors.As(err, &refusal) {
			return err
		}
		return invalid("%v", err)
	}

	var batch []repository_operation
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := repository_commit(ctx, r, batch)
		batch, size = nil, 0
		return err
	}
	err = repository_visit(get, commit.Data, nil, func(key []byte, value cid.Cid) error {
		data, err := get(value)
		if err != nil {
			return err
		}
		v := value
		batch = append(batch, repository_operation{path: string(key), cid: &v, data: data})
		size += len(data)
		if len(batch) >= repository_import_operations || size >= repository_import_bytes {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return err
	}
	storage_add(r.user.UID, staged)
	return nil
}

// repository_stage reads an archive's blocks into the staging table in
// batches, each its own short transaction, counting them against room bytes
// of the user's storage. Answers the bytes staged.
func repository_stage(ctx context.Context, db *DB, account string, reader *car.CarReader, room int64) (int64, error) {
	var total int64
	var batch []blocks.Block
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := repository_transaction(ctx, db, func(tx *sql.Tx) error {
			for _, block := range batch {
				if _, err := tx.ExecContext(ctx, "insert or ignore into imports (account, cid, data) values (?, ?, ?)", account, block.Cid().String(), block.RawData()); err != nil {
					return err
				}
			}
			return nil
		})
		batch, size = nil, 0
		return err
	}
	for {
		block, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return total, &repository_refusal{http.StatusBadRequest, "InvalidRequest", "The archive could not be read"}
		}
		total += int64(len(block.RawData()))
		if total > room {
			return total, &repository_refusal{http.StatusRequestEntityTooLarge, "PayloadTooLarge", "The repository does not fit the storage left to the account"}
		}
		batch = append(batch, block)
		size += len(block.RawData())
		if len(batch) >= 1000 || size >= 4<<20 {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	return total, flush()
}

// === Blobs ===

// repository_blob_path is where a blob's bytes live: in the user's own
// directory, named by content.
func repository_blob_path(user *User, id string) string {
	return filepath.Join(user_storage_dir(user), "blobs", id)
}

// repository_blob_hold holds a user's blob files: a blob stored and a blob's
// file removed once no account names it are one at a time.
func repository_blob_hold(user *User) func() {
	l := lock("blobs " + user.UID)
	l.Lock()
	return l.Unlock
}

// repository_blob_store keeps a blob for an account and answers its content
// id; the same bytes stored twice are one file. The file is written through
// the user's storage quota under a name of its own and moved into place once
// whole, so a write refused or cut short leaves nothing under the blob's id.
func repository_blob_store(user *User, account string, data []byte, kind string) (string, error) {
	if len(data) == 0 || len(data) > repository_blob_maximum {
		return "", fmt.Errorf("a blob must be between 1 and %d bytes", repository_blob_maximum)
	}
	// A blob kept as an ActivityPub document could pass, served from the
	// account's host, for an actor or a key there, as an upload could
	// (media_store).
	if resolve_activitypub_accepted(kind) {
		return "", fmt.Errorf("a blob may not be kept as %s", kind)
	}
	id := repository_cid(cid_raw, data).String()
	if kind == "" {
		kind = "application/octet-stream"
	}
	release := repository_blob_hold(user)
	defer release()
	directory := filepath.Dir(repository_blob_path(user, id))
	if err := storage_make(directory, 0o700); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if _, err := root.Stat(id); err != nil {
		if _, err := storage_remaining(nil, user); err != nil {
			return "", err
		}
		partial := id + ".partial"
		if _, err := root_write_file(root, partial, bytes.NewReader(data)); err != nil {
			storage_remove(root, user.UID, partial)
			return "", err
		}
		if err := storage_rename(root, user.UID, partial, id); err != nil {
			storage_remove(root, user.UID, partial)
			return "", err
		}
	}
	db := repository_database(user)
	defer db.close()
	if err := db.exec_e("insert or ignore into blobs (account, cid, type, size, created) values (?, ?, ?, ?, ?)", account, id, kind, len(data), now()); err != nil {
		return "", err
	}
	return id, nil
}

// repository_blob reads a blob of an account: its type and bytes, or false.
func repository_blob(user *User, account string, id string) (string, []byte, bool) {
	row, _ := db_user_brief(user, "networks").row("select type from blobs where account=? and cid=?", account, id)
	if row == nil || strings.ContainsAny(id, "/\\") {
		return "", nil, false
	}
	data, err := os.ReadFile(repository_blob_path(user, id))
	if err != nil {
		return "", nil, false
	}
	return row_string(row, "type"), data, true
}

// repository_blob_reference is how a record names a blob.
func repository_blob_reference(id string, kind string, size int) map[string]any {
	return map[string]any{"$type": "blob", "ref": map[string]any{"$link": id}, "mimeType": kind, "size": size}
}

// === The budget ===
//
// The relay admits a new data server at 1,500 events an hour and 10,000 a day
// (decision 30), and limits each host apart: each host the accounts are
// reached at (signin_reached) is a data server of its own to it, with a
// stream of its own (atproto_subscribe). Every event told through a host
// counts against that host's budget alone, so that one domain's activity is
// neither seen nor felt through another's; the stream's own rows of the host
// are the measure, with the commits under way reserved beside them so writes
// made at once are held to it together. A person's own writes go out while
// the budget holds; a sourced post waits once four fifths of it is spent,
// and the manager writes what waits as the budget frees. A Bluesky client's
// writes are held to the account's share as well, and refused past it, so
// one client's bulk writes leave the rest of the host room.

var atproto_budget_hour int64 = 1500
var atproto_budget_day int64 = 10000

// atproto_budget_share is the part of the budget one account's clients may
// spend.
var atproto_budget_share = 0.5

var atproto_budget_lock sync.Mutex

// atproto_budget_held counts the events reserved for commits under way by
// host, and atproto_budget_reserved the same by identifier.
var atproto_budget_held = map[string]int64{}
var atproto_budget_reserved = map[string]int64{}

// atproto_budget_used counts the events of the last hour and the last day of
// the accounts reached at a host.
func atproto_budget_used(host string) (int64, int64) {
	db := networks_database()
	hour, _ := db.row("select count(*) as n from firehose where host=? and created>?", host, now()-3600)
	day, _ := db.row("select count(*) as n from firehose where host=? and created>?", host, now()-86400)
	return row_int(hour, "n"), row_int(day, "n")
}

// atproto_budget_busiest counts the events of the last hour and the last day
// of the host that sent the most in each, for the owner's Status page: the
// budget is each host's, and the busiest is the nearest its end.
func atproto_budget_busiest() (int64, int64) {
	db := networks_database()
	hour, _ := db.row("select coalesce(max(n), 0) as n from (select count(*) as n from firehose where created>? group by host)", now()-3600)
	day, _ := db.row("select coalesce(max(n), 0) as n from (select count(*) as n from firehose where created>? group by host)", now()-86400)
	return row_int(hour, "n"), row_int(day, "n")
}

// atproto_budget_spent counts one identifier's events of the last hour and
// the last day.
func atproto_budget_spent(did string) (int64, int64) {
	db := networks_database()
	hour, _ := db.row("select count(*) as n from firehose where created>? and did=?", now()-3600, did)
	day, _ := db.row("select count(*) as n from firehose where created>? and did=?", now()-86400, did)
	return row_int(hour, "n"), row_int(day, "n")
}

// An atproto_budget_refusal is a commit the budget does not hold now: the
// limit of the window it is over, what is left of it and when it next frees,
// as the protocol's rate-limit headers give them.
type atproto_budget_refusal struct {
	limit     int64
	remaining int64
	reset     int64
	window    int64
	server    bool // the host's budget refused, not the account's share
}

func (e *atproto_budget_refusal) Error() string { return "the relay's budget is spent for now" }

// atproto_budget_check holds spent events of the last hour and day, and count
// more, to a fraction of the budget; did names the identifier counted, or ""
// for the host's events.
func atproto_budget_check(hour int64, day int64, count int64, fraction float64, host string, did string) *atproto_budget_refusal {
	limits := []struct {
		spent  int64
		limit  int64
		window int64
	}{
		{hour, int64(float64(atproto_budget_hour) * fraction), 3600},
		{day, int64(float64(atproto_budget_day) * fraction), 86400},
	}
	for _, l := range limits {
		if l.spent+count <= l.limit {
			continue
		}
		query, args := "select min(created) as oldest from firehose where host=? and created>?", []any{host, now() - l.window}
		if did != "" {
			query, args = "select min(created) as oldest from firehose where did=? and created>?", []any{did, now() - l.window}
		}
		reset := now() + 1
		if row, _ := networks_database().row(query, args...); row_int(row, "oldest") > 0 {
			reset = max(row_int(row, "oldest")+l.window, reset)
		}
		return &atproto_budget_refusal{limit: l.limit, remaining: max(l.limit-l.spent, 0), reset: reset, window: l.window}
	}
	return nil
}

// atproto_budget_reserve reserves count events for the commits of an
// identifier whose account is on a domain while the budget of the host it is
// reached at holds them: all of it for a person's own write, four fifths for
// a sourced one, and with share the account's share as well. Answers the
// release, for once the commits have gone out, or the refusal.
func atproto_budget_reserve(did string, domain string, count int64, sourced bool, share bool) (func(), *atproto_budget_refusal) {
	fraction := 1.0
	if sourced {
		fraction = 0.8
	}
	return atproto_budget_hold(did, domain, count, fraction, share)
}

// atproto_budget_status reserves the events of a change of an account's
// standing that must not wait on others: its deactivation, and an arriving
// account's first activation
// (atproto_budget_first). Held to the account's share, but past its host's
// budget, as a takedown's are, so others having spent it neither keeps the
// account from leaving nor leaves it dark.
func atproto_budget_status(did string, domain string, count int64) (func(), *atproto_budget_refusal) {
	return atproto_budget_hold(did, domain, count, 0, true)
}

// atproto_budget_first says whether an identifier has sent nothing on the
// stream within the day, as an account arriving here for the first time has
// not: removing it and adding it again does not earn it another first
// activation past the server's budget.
func atproto_budget_first(did string) bool {
	_, day := atproto_budget_spent(did)
	return day == 0
}

// atproto_budget_hold reserves count events for an identifier whose account
// is on a domain within the fraction given of the budget of the host the
// account is reached at, as its events are told through it (stream_append),
// none asking it, and with share the account's share as well.
func atproto_budget_hold(did string, domain string, count int64, fraction float64, share bool) (func(), *atproto_budget_refusal) {
	host := signin_reached("bluesky", domain)
	atproto_budget_lock.Lock()
	defer atproto_budget_lock.Unlock()
	if fraction > 0 {
		hour, day := atproto_budget_used(host)
		held := atproto_budget_held[host]
		if refusal := atproto_budget_check(hour+held, day+held, count, fraction, host, ""); refusal != nil {
			refusal.server = true
			return nil, refusal
		}
	}
	if share {
		hour, day := atproto_budget_spent(did)
		mine := atproto_budget_reserved[did]
		if refusal := atproto_budget_check(hour+mine, day+mine, count, atproto_budget_share, host, did); refusal != nil {
			return nil, refusal
		}
	}
	atproto_budget_held[host] += count
	atproto_budget_reserved[did] += count
	var once sync.Once
	return func() {
		once.Do(func() {
			atproto_budget_lock.Lock()
			defer atproto_budget_lock.Unlock()
			if atproto_budget_held[host] -= count; atproto_budget_held[host] <= 0 {
				delete(atproto_budget_held, host)
			}
			if atproto_budget_reserved[did] -= count; atproto_budget_reserved[did] <= 0 {
				delete(atproto_budget_reserved, did)
			}
		})
	}, nil
}

// === Draining what waits ===

var atproto_drain_lock sync.Mutex

// atproto_drain_warned holds the accounts whose failing drain has been
// reported, until one succeeds: what waits stays and is tried each pass.
var atproto_drain_warned sync.Map

// atproto_drain commits what waits, account by account, oldest first, for as
// long as the budget of the host each is reached at allows; an account whose
// oldest wait is a person's own write goes before one whose waits are all
// sourced. A host whose budget is spent has the rest of its accounts wait for
// the next pass, and those of other hosts go on. Answers how many commits it
// made.
func atproto_drain(ctx context.Context) int {
	atproto_drain_lock.Lock()
	defer atproto_drain_lock.Unlock()
	made := 0
	spent := map[string]bool{}
	for _, row := range atproto_waiting_accounts() {
		if atproto_drain_account(ctx, row, spent) {
			made++
		}
	}
	return made
}

// atproto_drain_account commits what waits for one account, as far as the
// budget of the host it is reached at allows, and adds the host to spent
// once its budget is; an account of a host in spent is passed by. A failure
// of one account's - its database, its key, a record - is reported and
// leaves what waits for the next pass, without ending the pass or the
// server. An account whose writer another holds - an import, an export, a
// takedown - is passed by until the next pass, since one drain serves the
// whole server. So is a quiet user's, closing, being restored or suspended,
// as nothing of them goes out, what waits kept for once they are not.
// Answers whether a commit was made.
func atproto_drain_account(ctx context.Context, row map[string]any, spent map[string]bool) (committed bool) {
	account := row_string(row, "account")
	defer func() {
		if failure := recover(); failure != nil {
			warn("Repository %s: draining failed: %v", account, failure)
			committed = false
		}
	}()
	user := user_by_uid(row_string(row, "user"))
	if user == nil || user_quiet(user) {
		return false
	}
	release, free := repository_lock_try(user, account)
	if !free {
		return false
	}
	defer release()
	// What waits is dropped only for an account or a repository that is
	// gone, never for one that could not be read now.
	hosted, err := account_hosted_read(user, account)
	if err != nil {
		debug("Repository %s: account not read for the drain: %v", account, err)
		return false
	}
	if hosted != nil && atproto_status(hosted) != "" {
		// Waits until the account is restored or activated.
		return false
	}
	host := account_reached(hosted)
	if hosted != nil && spent[host] {
		return false
	}
	db := repository_database(user)
	defer db.close()
	if db == nil {
		return false
	}
	r, err := repository_read(ctx, db.internal, user, account)
	if err != nil {
		debug("Repository %s: not read for the drain: %v", account, err)
		return false
	}
	if hosted == nil || r == nil {
		if err := db.exec_e("delete from waiting where account=?", account); err != nil {
			warn("Repository %s: waiting operations not dropped: %v", account, err)
		}
		return false
	}
	key := repository_tree_key(user, account)
	domain, _ := account_data(hosted)["domain"].(string)
	committed, refusal, err := atproto_waiting_budgeted(ctx, r, domain, row_int(row, "own") == 0)
	if refusal != nil {
		spent[host] = true
	}
	if err != nil {
		if _, reported := atproto_drain_warned.LoadOrStore(key, true); reported {
			debug("Repository %s: %v", account, err)
		} else {
			warn("Repository %s: %v", account, err)
		}
		return false
	}
	if committed {
		atproto_drain_warned.Delete(key)
	}
	return committed
}

// atproto_waiting_budgeted commits what waits for a repository, whose account
// is on a domain, as far as the relay's budget allows: all of it, or else
// what one commit carries; sourced says every wait is a sourced write, held
// to the smaller part of the budget. Answers whether a commit was made, and
// the budget's refusal when it holds not even one. The caller holds the
// writer.
func atproto_waiting_budgeted(ctx context.Context, r *repository, domain string, sourced bool) (bool, *atproto_budget_refusal, error) {
	ops := repository_waiting(r)
	if len(ops) == 0 {
		return false, nil, nil
	}
	held, refused := atproto_budget_reserve(r.did, domain, repository_commits(len(ops)), sourced, false)
	if refused != nil {
		// What one commit carries, if the budget holds that.
		held, refused = atproto_budget_reserve(r.did, domain, 1, sourced, false)
		if refused != nil {
			return false, refused, nil
		}
		ops = ops[:min(len(ops), repository_commit_maximum)]
	}
	defer held()
	if _, err := repository_commit(ctx, r, ops); err != nil {
		return false, nil, err
	}
	return true, nil, nil
}

// atproto_waiting_export commits what waits for an account before its own
// export (atproto_sync_repo), so the archive holds what it may: all of it
// while the account is deactivated, whose commits go to no relay; otherwise
// what the relay's budget allows, as the drain commits it. While a person's
// own write still waits past the budget the export is refused with the
// budget's refusal, for the client to ask again once it frees, since an
// archive without it would lose it to a move; sourced writes left waiting
// are left out. The caller holds the writer.
func atproto_waiting_export(ctx context.Context, user *User, account string) error {
	row := account_hosted_get(user, account)
	if row == nil || atproto_down(row) {
		return nil
	}
	if atproto_deactivated(row) {
		return atproto_waiting_commit(ctx, user, account)
	}
	r := repository_get(user, account)
	if r == nil {
		return nil
	}
	domain, _ := account_data(row)["domain"].(string)
	for {
		own, _ := db_user_brief(user, "networks").exists("select 1 from waiting where account=? and sourced=0", account)
		committed, refusal, err := atproto_waiting_budgeted(ctx, r, domain, !own)
		switch {
		case err != nil:
			return err
		case !own:
			return nil
		case refusal != nil:
			return refusal
		case !committed:
			return nil
		}
	}
}

// atproto_waiting_commit commits what waits for an account at once, whatever
// the budget, so the repository holds every write: as the account is
// deactivated, whose commits go to no relay, and for a deactivated account's
// own export (atproto_waiting_export). The caller holds the writer.
func atproto_waiting_commit(ctx context.Context, user *User, account string) error {
	r := repository_get(user, account)
	if r == nil {
		return nil
	}
	ops := repository_waiting(r)
	if len(ops) == 0 {
		return nil
	}
	_, err := repository_commit(ctx, r, ops)
	return err
}

// atproto_waiting_accounts lists the accounts with waiting operations across
// every user with a hosted Bluesky account: user, account, whether any wait
// is a person's own write, and the oldest wait; those with an own write
// first, then oldest first.
func atproto_waiting_accounts() []map[string]any {
	var out []map[string]any
	rows, _ := networks_database().rows("select distinct user from identities")
	for _, row := range rows {
		user := user_by_uid(row_string(row, "user"))
		if user == nil {
			continue
		}
		waits, _ := db_user_brief(user, "networks").rows("select account, max(case when sourced=0 then 1 else 0 end) as own, min(created) as oldest from waiting group by account")
		for _, wait := range waits {
			wait["user"] = user.UID
			out = append(out, wait)
		}
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0; j-- {
			a, b := out[j-1], out[j]
			if row_int(a, "own") > row_int(b, "own") || (row_int(a, "own") == row_int(b, "own") && row_int(a, "oldest") <= row_int(b, "oldest")) {
				break
			}
			out[j-1], out[j] = b, a
		}
	}
	return out
}

// atproto_manager writes what waits as the budget frees, every half minute,
// and drops stream rows past the replay window once an hour. A pass that
// fails is reported and the next one runs.
func atproto_manager() {
	go func() {
		for range time.Tick(30 * time.Second) {
			if network_enabled("bluesky") {
				atproto_drain_pass(context.Background())
			}
		}
	}()
	// Identity operations the directory has not taken go again as they fall
	// due, the network on or off, since a tombstone is owed for an account
	// removed after it was turned off.
	go func() {
		for range time.Tick(time.Minute) {
			guard("identity resend", nil, func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				defer cancel()
				plc_resend(ctx)
			})
		}
	}()
	// The relay is asked to listen before any account's events go out, and
	// each hour the accounts it does not hold are announced again.
	atproto_crawls.Go(atproto_crawl_all)
	// The feed generator records made before each named its account's own
	// domain are renamed at a start, until a pass has renamed them whole.
	guard("Bluesky feed renaming", nil, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		atproto_generators_once(ctx)
	})
	for range time.Tick(time.Hour) {
		guard("Bluesky stream cleanup", nil, stream_cleanup)
		guard("Bluesky relay repair", nil, atproto_repair_pass)
	}
}

// atproto_repair_pass is the manager's hourly repair, given five minutes.
func atproto_repair_pass() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	atproto_repair(ctx)
}

// atproto_drain_pass is one pass of the manager's drain, a failure of which
// is reported rather than ending the server.
func atproto_drain_pass(ctx context.Context) {
	defer func() {
		if failure := recover(); failure != nil {
			warn("Bluesky drain failed: %v", failure)
		}
	}()
	atproto_drain(ctx)
}
