// Mochi server: Git repository operations
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"container/heap"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"core/third_party/pack"
	"core/third_party/unified"

	"github.com/dsnet/compress/bzip2"
	"github.com/gin-gonic/gin"
	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/idxfile"
	"github.com/go-git/go-git/v5/plumbing/format/objfile"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/sideband"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/server"
	"github.com/go-git/go-git/v5/storage"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"
	"github.com/go-git/go-git/v5/utils/merkletrie"
	"github.com/go-git/go-git/v5/utils/merkletrie/noder"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

var api_git = sls.FromStringDict(sl.String("mochi.git"), sl.StringDict{
	"init":     sl.NewBuiltin("mochi.git.init", api_git_init),
	"delete":   sl.NewBuiltin("mochi.git.delete", api_git_delete),
	"refs":     sl.NewBuiltin("mochi.git.refs", api_git_refs),
	"branches": sl.NewBuiltin("mochi.git.branches", api_git_branches),
	"tags":     sl.NewBuiltin("mochi.git.tags", api_git_tags),
	"tree":     sl.NewBuiltin("mochi.git.tree", api_git_tree),
	"archive":  sl.NewBuiltin("mochi.git.archive", api_git_archive),
	"branch": sls.FromStringDict(sl.String("mochi.git.branch"), sl.StringDict{
		"create":   sl.NewBuiltin("mochi.git.branch.create", api_git_branch_create),
		"creator":  sl.NewBuiltin("mochi.git.branch.creator", api_git_branch_creator),
		"delete":   sl.NewBuiltin("mochi.git.branch.delete", api_git_branch_delete),
		"writable": sl.NewBuiltin("mochi.git.branch.writable", api_git_branch_writable),
		"default": sls.FromStringDict(sl.String("mochi.git.branch.default"), sl.StringDict{
			"get": sl.NewBuiltin("mochi.git.branch.default.get", api_git_branch_default_get),
			"set": sl.NewBuiltin("mochi.git.branch.default.set", api_git_branch_default_set),
		}),
	}),
	"writers": sls.FromStringDict(sl.String("mochi.git.writers"), sl.StringDict{
		"get": sl.NewBuiltin("mochi.git.writers.get", api_git_writers_get),
		"set": sl.NewBuiltin("mochi.git.writers.set", api_git_writers_set),
	}),
	"commit": sls.FromStringDict(sl.String("mochi.git.commit"), sl.StringDict{
		"list":    sl.NewBuiltin("mochi.git.commit.list", api_git_commit_list),
		"get":     sl.NewBuiltin("mochi.git.commit.get", api_git_commit_get),
		"log":     sl.NewBuiltin("mochi.git.commit.log", api_git_commit_log),
		"history": sl.NewBuiltin("mochi.git.commit.history", api_git_commit_history),
		"between": sl.NewBuiltin("mochi.git.commit.between", api_git_commit_between),
		"range":   sl.NewBuiltin("mochi.git.commit.range", api_git_commit_range),
	}),
	"blob": sls.FromStringDict(sl.String("mochi.git.blob"), sl.StringDict{
		"content": sl.NewBuiltin("mochi.git.blob.content", api_git_blob_content),
		"get":     sl.NewBuiltin("mochi.git.blob.get", api_git_blob_get),
		"write":   sl.NewBuiltin("mochi.git.blob.write", api_git_blob_write),
	}),
	"diff": &git_diff_module{},
	"merge": sls.FromStringDict(sl.String("mochi.git.merge"), sl.StringDict{
		"base":    sl.NewBuiltin("mochi.git.merge.base", api_git_merge_base),
		"check":   sl.NewBuiltin("mochi.git.merge.check", api_git_merge_check),
		"perform": sl.NewBuiltin("mochi.git.merge.perform", api_git_merge_perform),
	}),
})

// git_loader implements server.Loader to load repository storage from filesystem paths.
// budget, when positive, is the number of decoded object bytes the store may
// take (see git_storage). staging, when set, is a directory objects are written
// to instead of the repository (see git_quarantine).
// keep holds each pack file open across reads (git_kept); the caller closes the
// store with git_close. go-git's own sessions (git_transport) close nothing, so
// their loader leaves it unset.
type git_loader struct {
	budget  int64
	staging string
	keep    bool
}

// Load loads a storer.Storer for the given endpoint path
func (l *git_loader) Load(ep *transport.Endpoint) (storer.Storer, error) {
	fs := git_live{Filesystem: osfs.New(ep.Path)}
	if _, err := fs.Stat("config"); err != nil {
		return nil, transport.ErrRepositoryNotFound
	}
	wrapped := &git_storage{
		Storer: git_large_open(fs, filesystem.Options{KeepDescriptors: l.keep, LargeObjectThreshold: git_held_maximum}),
		meter:  git_meter{remaining: l.budget, metered: l.budget > 0},
		path:   ep.Path,
	}
	// The staging store makes its folders through git_live as the repository
	// does, so a push across its owner's purge does not lay them again.
	if l.staging != "" {
		wrapped.staging = filesystem.NewStorageWithOptions(git_live{Filesystem: osfs.New(l.staging)}, cache.NewObjectLRUDefault(), filesystem.Options{LargeObjectThreshold: git_held_maximum})
	}
	return wrapped, nil
}

// git_storage wraps a repository's storer.Storer. For a push stored object by
// object (git_loosen), go-git's packfile parser resolves thin-pack deltas from
// the object store and hands every decoded object to SetEncodedObject, which
// meters it. The meter counts decoded bytes against a quota measured on disk,
// so it refuses early.
//
// With staging set the wrapper is a quarantine: objects are WRITTEN to the
// staging store and READ from staging first, then the repository. The reads
// have to fall through or a thin pack could not resolve its deltas, whose base
// objects are in the repository and not in the pack. git_promote moves the
// staged objects across once the whole pack has been accepted; until then a
// refusal leaves the repository untouched.
type git_storage struct {
	storer.Storer
	staging storer.EncodedObjectStorer // quarantine for this push, when set
	meter   git_meter
	path    string // the repository directory, for git_packed_tidy
}

// RemoveReference removes a reference, and for a packed annotated tag the line
// go-git leaves behind. go-git v5 rewrites packed-refs without the tag's own
// line but keeps the "^<peeled>" line under it, which then belongs to no
// reference; git refuses the whole file ("unexpected line in packed-refs") and
// with it the repository. go-git fixed this in v6 only.
func (s *git_storage) RemoveReference(name plumbing.ReferenceName) error {
	if err := s.Storer.RemoveReference(name); err != nil {
		return err
	}
	// The reference is gone either way; a failed tidy must not report the
	// delete as failed to the client.
	if err := git_packed_tidy(s.path); err != nil {
		warn("git: unable to tidy packed-refs in %q after removing %s: %v", s.path, name, err)
	}
	return nil
}

// git_packed_tidy drops every peeled line ("^<hash>") in a repository's
// packed-refs that does not directly follow a reference line, so the file is
// one git reads again. A file with nothing to drop is left as it is. It holds
// the lock go-git takes on packed-refs while rewriting it, and reads the file
// under that lock, so a rewrite by another removal is neither lost nor undone.
func git_packed_tidy(path string) error {
	if path == "" {
		return nil
	}
	lock, err := osfs.New(path).OpenFile("packed-refs", os.O_RDWR, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := lock.Lock(); err != nil {
		return err
	}
	defer lock.Unlock()

	file := filepath.Join(path, "packed-refs")
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}

	var kept strings.Builder
	owned, changed := false, false
	for _, line := range strings.SplitAfter(string(data), "\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "^") {
			if !owned {
				changed = true
				continue
			}
			owned = false
		} else {
			owned = !strings.HasPrefix(line, "#")
		}
		kept.WriteString(line)
	}
	if !changed {
		return nil
	}

	information, err := os.Stat(file)
	if err != nil {
		return err
	}
	temporary, err := os.CreateTemp(path, ".packed-refs-")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	if _, err := temporary.WriteString(kept.String()); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Chmod(information.Mode().Perm()); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(temporary.Name(), file)
}

func (s *git_storage) EncodedObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	if s.staging != nil {
		if obj, err := s.staging.EncodedObject(t, h); err == nil {
			return obj, nil
		}
	}
	return s.Storer.EncodedObject(t, h)
}

func (s *git_storage) HasEncodedObject(h plumbing.Hash) error {
	if s.staging != nil {
		if err := s.staging.HasEncodedObject(h); err == nil {
			return nil
		}
	}
	return s.Storer.HasEncodedObject(h)
}

// DeltaObject answers an object as the repository stores it - a delta when it
// is one - so a pack sent from it reuses the stored delta rather than sending
// the object whole. Without it the wrapper hid the method, and a clone was
// sent every object whole.
func (s *git_storage) DeltaObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	if s.staging != nil {
		if obj, err := s.staging.EncodedObject(t, h); err == nil {
			return obj, nil
		}
	}
	if stored, ok := s.Storer.(storer.DeltaObjectStorer); ok {
		return stored.DeltaObject(t, h)
	}
	return s.Storer.EncodedObject(t, h)
}

func (s *git_storage) EncodedObjectSize(h plumbing.Hash) (int64, error) {
	if s.staging != nil {
		if size, err := s.staging.EncodedObjectSize(h); err == nil {
			return size, nil
		}
	}
	return s.Storer.EncodedObjectSize(h)
}

func (s *git_storage) SetEncodedObject(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	// This bounds what is STORED, not peak memory: go-git has already
	// inflated the object by the time it calls this. See the header comment
	// on git_object_maximum.
	if err := s.meter.charge(obj.Size()); err != nil {
		return plumbing.ZeroHash, err
	}
	if s.staging != nil {
		return s.staging.SetEncodedObject(obj)
	}
	return s.Storer.SetEncodedObject(obj)
}

// git_meter counts the decoded bytes a push adds against what its account may
// still store.
type git_meter struct {
	remaining int64 // decoded bytes still allowed, when metered
	metered   bool
}

// charge counts an object of size bytes. A fixed ceiling applies as well as
// the quota: the quota is the account's remaining storage, which for a fresh
// account is the whole allowance, so on its own it lets one object be
// arbitrarily large.
func (m *git_meter) charge(size int64) error {
	if !m.metered {
		return nil
	}
	if size > git_object_maximum {
		return &git_refusal{reason: fmt.Sprintf("push contains an object of %d bytes, over the %d limit", size, git_object_maximum)}
	}
	m.remaining -= size
	if m.remaining < 0 {
		return &git_refusal{reason: "push exceeds the storage available to this account"}
	}
	return nil
}

// entry counts one entry of a pushed pack at git_entry_cost, whatever it holds.
func (m *git_meter) entry() error {
	if !m.metered {
		return nil
	}
	m.remaining -= git_entry_cost
	if m.remaining < 0 {
		return &git_refusal{reason: "push exceeds the storage available to this account"}
	}
	return nil
}

// git_refusal is a push refused outright, rather than left to be stored object
// by object: for what it would store, however it were stored, or for a pack no
// parse stores soundly.
type git_refusal struct {
	reason string
}

func (r *git_refusal) Error() string {
	return r.reason
}

// git_object_maximum is the largest single object a push may add.
//
// A whole object's size is in its pack entry's header, and git_index refuses
// it there, before it is inflated; a delta's, in the first bytes of its
// content, which git_index reads in the same pass (git_delta_maximum). A push
// stored object by object (git_loosen) is charged for each object only once
// it is inflated, but only a pack git_index has scanned whole reaches it.
// Metering that parse earlier is not available to this package: go-git's
// parser streams an object straight to disk only for a storage satisfying its
// `lazyObjectWriter`, whose header-callback result type
// (`packfile.objectHeaderWriter`) is unexported, so no type declared outside
// that package can satisfy it - `filesystem.Storage`, which has the method with
// the identical underlying signature, does not either. Verified by assertion
// against go-git v5.19.2, not inferred.
//
// The parse holds each object whole while it hashes it, and a base with deltas
// a second time for its cache, so this is what one object of a push may cost
// in memory, about three times over, however well it compresses: the size of
// git_delta_maximum, over the 100 MB at which GitHub refuses a file.
const git_object_maximum int64 = 128 << 20 // 128MB

// git_delta_maximum is the largest object a pushed delta may make, the largest
// base it may apply to and the most instructions it may carry. go-git's parse
// resolves a delta in memory - its instructions, its base and what it makes,
// beside a cache of up to 96 MiB of resolved bases - so one delta costs about
// three times this: some 400 MiB, as a whole object of git_object_maximum does
// in the same parse. It is over the 100 MB at which GitHub refuses a file, so a
// repository GitHub holds pushes here, and git itself makes no delta of a file
// over its own 512 MiB core.bigFileThreshold.
const git_delta_maximum int64 = 128 << 20 // 128MB

// git_entries_maximum is the most entries a pushed pack may hold, of the order
// of the largest packs git makes (some ten million objects for the Linux
// kernel's history). The parse keeps a record of every entry, whatever its
// size, so the count is refused from the pack's header before any is read.
const git_entries_maximum = 20_000_000

// git_entry_cost is what the meter charges each entry of a pushed pack beyond
// its size: an object stored one by one takes at least a block of disk, and
// the parse a record of its own, so a pack of empty objects is not free. With
// it the room an account has bounds how many entries its push may hold.
const git_entry_cost int64 = 4 << 10 // 4KB

// git_delta_sizes keeps the first bytes of a delta as it is inflated, which
// say the size of the object it applies to and of the object it makes, and
// throws the rest away.
type git_delta_sizes struct {
	head []byte
}

// git_delta_head is the most the two sizes take: ten bytes each, seven bits a
// byte, as any 64-bit size needs.
const git_delta_head = 20

func (d *git_delta_sizes) Write(p []byte) (int, error) {
	if room := git_delta_head - len(d.head); room > 0 {
		d.head = append(d.head, p[:min(room, len(p))]...)
	}
	return len(p), nil
}

// sizes reads the base's size and the result's, each a little-endian base-128
// number as git writes them, and whether both were there.
func (d *git_delta_sizes) sizes() (base, result uint64, ok bool) {
	rest := d.head
	read := func() (uint64, bool) {
		var size uint64
		for i := 0; i < git_delta_head/2 && len(rest) > 0; i++ {
			b := rest[0]
			rest = rest[1:]
			size |= uint64(b&0x7f) << (7 * i)
			if b&0x80 == 0 {
				return size, true
			}
		}
		return 0, false
	}
	if base, ok = read(); !ok {
		return 0, 0, false
	}
	result, ok = read()
	return base, result, ok
}

// git_push_maximum is the largest receive-pack body accepted, whatever the
// pusher's quota says. Without it the body limit IS the quota - up to
// file_maximum_storage - so a fresh account may send a 10GB body, and what that
// costs to parse is a multiple of it.
const git_push_maximum int64 = 4 << 30 // 4GB

// git_read_maximum is the largest blob mochi.git.blob.content returns. The
// blob becomes one Starlark string, so this is the memory a single call may
// take; a public repository holding a larger file is otherwise a per-request
// allocation of that size for anyone allowed to read it. The size comes from
// the tree entry, so the refusal costs nothing.
const git_read_maximum int64 = 8 << 20 // 8MB

// git_compare_maximum is the largest file, per side, mochi.git.diff will
// compare. It bounds time before memory: go-git's line diff is superlinear in
// the number of differing lines and runs under a one-hour internal deadline,
// and a builtin already running cannot be stopped by the Starlark call timeout
// (see starlark_context). Measured against go-git v5.19.2: two 1 MB sides of
// short distinct lines diffed in 20 s; two 8 MB sides were still running after
// five minutes. A larger file is reported in the diff, not compared.
const git_compare_maximum int64 = 1 << 20 // 1MB

// git_changes_maximum is the most changed files one diff reports, and
// git_patch_maximum the most rendered patch text it returns; both stop the
// walk with a truncation note rather than failing the call.
const git_changes_maximum = 1000
const git_patch_maximum = 8 << 20 // 8MB

// git_rename_maximum is the most added, and the most deleted, files a diff
// looks for renames among; past it each is reported as added or deleted.
// go-git's rename matching runs to completion once started - the context
// reaches the tree walk but not the matching - so its cost is bounded before
// it starts. Identical files pair by hash, except that files sharing one
// content (empty files, a licence copied into every package) are scored
// against each other pair by pair: measured against go-git v5.19.2, 1,000
// deleted against 1,000 added empty files took 0.25 s.
const git_rename_maximum = 1000

// git_pairs_maximum and git_similarity_maximum bound rename detection by
// content, which pairs a file moved and edited in the same commit. go-git
// scores each deleted file against each added one of similar size, reading
// and indexing the added file afresh for every pair, so the cost is the pairs
// plus the deleted count times the added bytes. Past either limit only
// identical files are paired, and a file over git_compare_maximum only ever
// pairs when identical. Measured against go-git v5.19.2, the slowest shapes at
// these limits - 8 deleted against 8 added 1 MB files, or 100 against 100 of
// 6.7 KB, every line distinct - took 1.4 s.
const git_pairs_maximum = 10000
const git_similarity_maximum int64 = 64 << 20 // 64MB

// git_list_maximum and git_offset_maximum bound commit listings. limit and
// offset come from app callers who pass user input through; a negative limit
// returned nothing and a huge one, or a huge offset, walked the whole history
// into memory.
const git_list_maximum = 1000
const git_offset_maximum = 10000

// git_push_commands_maximum is the most references one push may name. A var
// so tests can lower it.
var git_push_commands_maximum = 50000

// git_push_excess is the read failure of a push naming more references than
// git_push_commands_maximum, before the rest of its commands are read.
var git_push_excess = errors.New("push names too many references")

// git_commands_reader hands a push's body on to the decoder, reading each
// pkt-line's length before any of the line goes on, and fails the read of
// the line past lines, so a push naming more references than a push may is
// refused with the rest of its command list neither read nor decoded. The
// first flush packet ends the list, and the pack after it passes untouched.
// lines leaves room for the one shallow line a push may carry before its
// commands, the decoded commands being counted exactly once decoded.
type git_commands_reader struct {
	reader  io.ReadCloser
	lines   int
	length  [4]byte
	held    []byte
	payload int
	through bool
	failure error
}

func (r *git_commands_reader) Read(p []byte) (int, error) {
	if r.failure != nil {
		return 0, r.failure
	}
	if len(r.held) > 0 {
		n := copy(p, r.held)
		r.held = r.held[n:]
		return n, nil
	}
	if r.through || len(p) == 0 {
		return r.reader.Read(p)
	}
	if r.payload > 0 {
		n, err := r.reader.Read(p[:min(len(p), r.payload)])
		r.payload -= n
		return n, err
	}
	n, err := io.ReadFull(r.reader, r.length[:])
	r.held = r.length[:n]
	if err != nil {
		// A body ending inside a length is the decoder's to refuse.
		r.through = true
		if n == 0 {
			return 0, err
		}
		return r.Read(p)
	}
	length, failure := strconv.ParseUint(string(r.length[:]), 16, 16)
	switch {
	case failure != nil || length < 4:
		// The flush packet ends the command list, and anything else short
		// of a line is the decoder's to refuse.
		r.through = true
	case r.lines <= 0:
		r.held, r.failure = nil, git_push_excess
		return 0, r.failure
	default:
		r.lines--
		r.payload = int(length) - 4
	}
	return r.Read(p)
}

func (r *git_commands_reader) Close() error {
	return r.reader.Close()
}

// git_link_maximum is the longest symlink target the archive writer reads. A
// symlink-mode blob can hold anything a pusher stores; a real target is under
// PATH_MAX, so a longer one is skipped rather than read whole.
const git_link_maximum int64 = 4096

// git_transport is the go-git server transport for handling git protocol.
// Unmetered: it serves fetches and ref advertisements, which store nothing,
// and the protocol of a push, whose pack git_receive takes and meters itself.
var git_transport = server.NewServer(&git_loader{})

// git_diff_module is a callable module that also has a .stats method
type git_diff_module struct{}

func (m *git_diff_module) String() string        { return "mochi.git.diff" }
func (m *git_diff_module) Type() string          { return "module" }
func (m *git_diff_module) Freeze()               {}
func (m *git_diff_module) Truth() sl.Bool        { return sl.True }
func (m *git_diff_module) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: module") }
func (m *git_diff_module) Name() string          { return "mochi.git.diff" }
func (m *git_diff_module) AttrNames() []string   { return []string{"stats"} }

func (m *git_diff_module) Attr(name string) (sl.Value, error) {
	if name == "stats" {
		return sl.NewBuiltin("mochi.git.diff.stats", api_git_diff_stats), nil
	}
	return nil, nil
}

func (m *git_diff_module) CallInternal(thread *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_git_diff(thread, nil, args, kwargs)
}

// git_repo_path returns a repository's directory. It uses the calling app's id,
// so it lines up with every other path-composing API: published apps land at
// users/<uid>/<app-entity-id>/<repo-entity>/, dev apps at
// users/<uid>/<app-name>/<repo-entity>/.
func git_repo_path(owner *User, app *App, entity string) string {
	return fmt.Sprintf("%s/users/%s/%s/%s", data_dir, owner.UID, app.id, entity)
}

// git_open opens a repository with its pack files held open across reads
// (git_kept). The caller closes it with git_close.
func git_open(owner *User, app *App, entity string) (*git.Repository, error) {
	path := git_repo_path(owner, app, entity)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil, git.ErrRepositoryNotExists
		}
		return nil, err
	}
	storage := git_kept(path)
	repo, err := git.Open(storage, nil)
	if err != nil {
		storage.Close()
		return nil, err
	}
	return repo, nil
}

// git_kept opens a repository's store holding each pack file open once read,
// to be closed with git_close. go-git's default opens and closes the pack for
// every object read, resolving its path afresh each time: 40-45% of a history
// walk, a fetch or a clone. A kept pack is one file position, so the store
// serves one goroutine at a time (git_serial for the pack encoder's).
func git_kept(path string) *git_large {
	return git_large_open(git_live{Filesystem: osfs.New(path)}, filesystem.Options{KeepDescriptors: true, LargeObjectThreshold: git_held_maximum})
}

// git_large is a repository's store as go-git keeps it, but that an object
// over git_held_maximum a pack holds is read through git_patched. context ends
// such a read (git_bind). A kept store, which holds its packs open and is
// closed by whoever opened it, reads its packs' entries (git_stored) once and
// holds them until it closes; any other reads them for each object it reads.
type git_large struct {
	*filesystem.Storage
	context context.Context
	kept    bool
	lock    sync.Mutex
	stored  *git_stored
	read    bool
}

// git_large_open opens the store of the repository whose files are fs.
func git_large_open(fs billy.Filesystem, options filesystem.Options) *git_large {
	return &git_large{Storage: filesystem.NewStorageWithOptions(fs, cache.NewObjectLRUDefault(), options), context: context.Background(), kept: options.KeepDescriptors}
}

func (s *git_large) EncodedObject(kind plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	object, err := s.Storage.EncodedObject(kind, hash)
	if err != nil || object.Size() <= git_held_maximum {
		return object, err
	}
	// A loose object is whole, and go-git streams it.
	if _, packed := object.(*packfile.FSObject); !packed {
		return object, nil
	}
	return &git_patched{EncodedObject: object, store: s}, nil
}

// packs answers the entries of the store's packs, nil for none, and what to
// call once done with them.
func (s *git_large) packs() (*git_stored, func()) {
	if !s.kept {
		stored := git_stored_open(s.Storage)
		if stored == nil {
			return nil, func() {}
		}
		return stored, stored.close
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	if !s.read {
		s.stored = git_stored_open(s.Storage)
		s.read = true
	}
	return s.stored, func() {}
}

// Close releases the packs' entries the store read, then the store.
func (s *git_large) Close() error {
	s.lock.Lock()
	if s.stored != nil {
		s.stored.close()
	}
	s.stored, s.read = nil, false
	s.lock.Unlock()
	return s.Storage.Close()
}

// git_bind has the reads of storage's objects over git_held_maximum stop once
// ctx ends: a builtin's, so its call's timeout stops the builtin.
func git_bind(storage storer.EncodedObjectStorer, ctx context.Context) {
	if wrapped, ok := storage.(*git_storage); ok {
		storage = wrapped.Storer
	}
	if large, ok := storage.(*git_large); ok {
		large.context = ctx
	}
}

// git_unwrap answers go-git's own store under storage's wrappers, or nil for a
// store of another kind.
func git_unwrap(storage storer.Storer) *filesystem.Storage {
	if wrapped, ok := storage.(*git_storage); ok {
		storage = wrapped.Storer
	}
	if large, ok := storage.(*git_large); ok {
		return large.Storage
	}
	store, _ := storage.(*filesystem.Storage)
	return store
}

// git_patched is an object over git_held_maximum. One a pack holds as a delta
// is read by applying the delta to its base as the object is read, the base
// resolved once into memory or a temporary file and read where each copy
// names (git_chain): linear in the object and its bases however the copies
// are ordered. go-git's own stream of it went back to the start of its base
// at every copy from before where the last ended, so a pushed delta of
// one-byte copies alternating between two ends of a large base cost a core
// minutes for a page showing the file, and hours for its download, with the
// base held whole meanwhile. It also lost its place in the base at such a
// copy and read every copy after it from the wrong bytes.
//
// Whatever the packs' search (git_stored) finds is read through git_chain,
// whole or a delta, and never through go-git's object: that names the copy in
// whichever pack go-git's map of them gave first, so where two packs hold the
// object, one whole and one as a delta, the whole copy judged by one pack was
// read through go-git's stream of the other's delta.
type git_patched struct {
	plumbing.EncodedObject
	store *git_large
}

func (o *git_patched) Reader() (io.ReadCloser, error) {
	stored, done := o.store.packs()
	if stored == nil {
		// No pack could be read: the object is looked for loose.
		stored = &git_stored{}
	}
	chain := &git_chain{context: o.store.context, stored: stored, files: o.store.Storage.Filesystem()}
	reader, size, err := chain.open(o.Hash(), 0)
	if err == nil && size != o.Size() {
		reader.Close()
		err = fmt.Errorf("%s resolves to %d bytes, not the %d its store holds", o.Hash(), size, o.Size())
	}
	if err != nil {
		done()
		return nil, err
	}
	return &git_closing{Reader: reader, close: func() error {
		reader.Close()
		done()
		return nil
	}}, nil
}

// git_closing is a reader with a close of its own.
type git_closing struct {
	io.Reader
	close func() error
}

func (c *git_closing) Close() error {
	return c.close()
}

// git_chain_maximum is the longest chain of deltas git_chain follows to an
// object's root; git writes none longer than 4095.
const git_chain_maximum = 4096

// git_chain reads objects of a repository from its packs (stored) and its
// loose files, each delta applied as it is read (git_patcher) to its base
// resolved first. It goes through no go-git store: a kept store serves one
// goroutine at a time, and a read runs beside the lookups of the store it
// came from.
type git_chain struct {
	context context.Context
	stored  *git_stored
	files   billy.Filesystem
}

// open answers a reader of the object hash, and its size. depth is how many
// deltas lead to it.
func (c *git_chain) open(hash plumbing.Hash, depth int) (io.ReadCloser, int64, error) {
	if depth > git_chain_maximum {
		return nil, 0, fmt.Errorf("%s is past a chain of %d deltas", hash, git_chain_maximum)
	}
	entry, found := c.stored.entry(hash)
	if !found {
		return c.loose(hash)
	}
	switch entry.Type {
	case plumbing.CommitObject, plumbing.TreeObject, plumbing.BlobObject, plumbing.TagObject:
		inflated, err := git_inflate(entry)
		if err != nil {
			return nil, 0, err
		}
		return &git_closing{Reader: io.LimitReader(inflated, entry.Size), close: inflated.Close}, entry.Size, nil
	case plumbing.OFSDeltaObject, plumbing.REFDeltaObject:
		// The base first, so each delta along the chain holds nothing open
		// until its base is whole.
		base, err := c.base(entry.Base, depth+1)
		if err != nil {
			return nil, 0, err
		}
		inflated, err := git_inflate(entry)
		if err != nil {
			base.release()
			return nil, 0, err
		}
		patcher := &git_patcher{context: c.context, delta: bufio.NewReaderSize(io.LimitReader(inflated, entry.Size), 64<<10), base: base.reader, release: func() {
			inflated.Close()
			base.release()
		}}
		source, err := git_varint(patcher.delta)
		if err == nil && source != uint64(base.size) {
			err = packfile.ErrInvalidDelta
		}
		target, failure := git_varint(patcher.delta)
		if err == nil {
			err = failure
		}
		if err != nil || target > math.MaxInt64 {
			patcher.Close()
			return nil, 0, fmt.Errorf("the delta of %s: %w", hash, errors.Join(err, packfile.ErrInvalidDelta))
		}
		patcher.size, patcher.left = source, target
		return patcher, int64(target), nil
	}
	return nil, 0, fmt.Errorf("%s is stored as an entry of type %d", hash, int(entry.Type))
}

// git_inflate answers a reader of a pack entry's content.
func git_inflate(entry pack.Entry) (io.ReadCloser, error) {
	raw, err := entry.Open()
	if err != nil {
		return nil, err
	}
	return zlib.NewReader(raw)
}

// loose answers a reader of the loose object hash, and its size.
func (c *git_chain) loose(hash plumbing.Hash) (io.ReadCloser, int64, error) {
	name := hash.String()
	file, err := c.files.Open(c.files.Join("objects", name[:2], name[2:]))
	if err != nil {
		return nil, 0, fmt.Errorf("%s: %w", hash, plumbing.ErrObjectNotFound)
	}
	reader, err := objfile.NewReader(file)
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	_, size, err := reader.Header()
	if err == nil && size < 0 {
		// go-git reads the header's size as any signed number, and a base
		// of a negative size is a slice no allocation can make.
		err = fmt.Errorf("%s declares a size of %d: %w", hash, size, objfile.ErrNegativeSize)
	}
	if err != nil {
		reader.Close()
		file.Close()
		return nil, 0, err
	}
	return &git_closing{Reader: io.LimitReader(reader, size), close: func() error {
		reader.Close()
		return file.Close()
	}}, size, nil
}

// git_base is an object a delta copies from, readable where each copy names.
type git_base struct {
	reader  io.ReaderAt
	size    int64
	release func()
}

// base resolves the object hash for a delta to copy from: into memory when it
// is no larger than git_held_maximum, into a temporary file when it is.
func (c *git_chain) base(hash plumbing.Hash, depth int) (git_base, error) {
	reader, size, err := c.open(hash, depth)
	if err != nil {
		return git_base{}, err
	}
	defer reader.Close()
	source := &git_cancellable{context: c.context, reader: reader}
	if size <= git_held_maximum {
		data := make([]byte, size)
		if _, err := io.ReadFull(source, data); err != nil {
			return git_base{}, fmt.Errorf("the base %s: %w", hash, err)
		}
		return git_base{reader: bytes.NewReader(data), size: size, release: func() {}}, nil
	}
	file, err := os.CreateTemp("", "git-base-")
	if err != nil {
		return git_base{}, err
	}
	release := func() {
		file.Close()
		os.Remove(file.Name())
	}
	if copied, err := io.Copy(file, source); err != nil || copied != size {
		release()
		return git_base{}, fmt.Errorf("the base %s: %d of %d bytes: %w", hash, copied, size, errors.Join(err, packfile.ErrInvalidDelta))
	}
	return git_base{reader: file, size: size, release: release}, nil
}

// git_cancellable is a reader that stops once its context ends.
type git_cancellable struct {
	context context.Context
	reader  io.Reader
}

func (c *git_cancellable) Read(buffer []byte) (int, error) {
	if err := c.context.Err(); err != nil {
		return 0, err
	}
	return c.reader.Read(buffer)
}

// git_varint reads a size as a delta's header writes it: seven bits a byte,
// the lowest first.
func git_varint(reader io.ByteReader) (uint64, error) {
	var value uint64
	for shift := uint(0); shift < 64; shift += 7 {
		b, err := reader.ReadByte()
		if err != nil {
			return 0, packfile.ErrInvalidDelta
		}
		value |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return value, nil
		}
	}
	return 0, packfile.ErrInvalidDelta
}

// git_patcher is a delta applied to its base as its result is read: each copy
// read from the base where it names, each insert from the delta, the context
// looked at before each instruction.
type git_patcher struct {
	context   context.Context
	delta     *bufio.Reader
	base      io.ReaderAt
	release   func()
	size      uint64 // the base's
	left      uint64 // of the result, still to come
	copying   uint64 // of the current copy, still to come
	from      uint64 // where in the base the copy goes on
	inserting uint64 // of the current insert, still to come
	failed    error
}

func (p *git_patcher) Read(buffer []byte) (int, error) {
	written := 0
	for written < len(buffer) && p.failed == nil {
		switch {
		case p.copying > 0:
			n := int(min(uint64(len(buffer)-written), p.copying))
			read, err := p.base.ReadAt(buffer[written:written+n], int64(p.from))
			written += read
			p.copying -= uint64(read)
			p.from += uint64(read)
			if read < n {
				p.failed = errors.Join(err, packfile.ErrInvalidDelta)
			}
		case p.inserting > 0:
			n := int(min(uint64(len(buffer)-written), p.inserting))
			read, err := io.ReadFull(p.delta, buffer[written:written+n])
			written += read
			p.inserting -= uint64(read)
			if err != nil {
				p.failed = errors.Join(err, packfile.ErrInvalidDelta)
			}
		case p.left == 0:
			// Every byte of the delta is spent once its result is whole.
			if _, err := p.delta.ReadByte(); err != io.EOF {
				p.failed = packfile.ErrInvalidDelta
			} else {
				p.failed = io.EOF
			}
		default:
			if err := p.context.Err(); err != nil {
				p.failed = err
			} else {
				p.failed = p.next()
			}
		}
	}
	if written > 0 {
		return written, nil
	}
	return 0, p.failed
}

// next reads the delta's next instruction.
func (p *git_patcher) next() error {
	command, err := p.delta.ReadByte()
	if err != nil {
		return packfile.ErrInvalidDelta
	}
	if command&0x80 == 0 {
		if command == 0 || uint64(command) > p.left {
			return packfile.ErrInvalidDelta
		}
		p.inserting = uint64(command)
		p.left -= p.inserting
		return nil
	}
	var offset, size uint64
	for i := range 7 {
		if command&(1<<i) == 0 {
			continue
		}
		b, err := p.delta.ReadByte()
		if err != nil {
			return packfile.ErrInvalidDelta
		}
		if i < 4 {
			offset |= uint64(b) << (8 * i)
		} else {
			size |= uint64(b) << (8 * (i - 4))
		}
	}
	if size == 0 {
		size = 0x10000
	}
	if size > p.left || offset > p.size || size > p.size-offset {
		return packfile.ErrInvalidDelta
	}
	p.copying, p.from = size, offset
	p.left -= size
	return nil
}

func (p *git_patcher) Close() error {
	if p.release != nil {
		p.release()
		p.release = nil
	}
	return nil
}

// git_held_maximum is the largest object a store reads whole into memory when
// it is looked up or read; a larger one is streamed from its file. Without it
// go-git read a loose object whole when it was looked up, and inflated a
// packed one whole before its first byte was returned: reading 8 KB of a
// pushed 2 GB file to see whether it was text cost 2 GB, per request.
const git_held_maximum int64 = 1 << 20 // 1MB

// git_close releases the pack files a store opened by git_open, git_kept or a
// keeping git_loader holds. Each opener's caller defers it: a descriptor left
// open stays open until the collector finds it.
func git_close(storage storer.EncodedObjectStorer) {
	if wrapped, ok := storage.(*git_storage); ok {
		git_close(wrapped.Storer)
		if wrapped.staging != nil {
			git_close(wrapped.staging)
		}
		return
	}
	if closer, ok := storage.(io.Closer); ok {
		closer.Close()
	}
}

// git_serial serialises the lookups of a store shared by the pack encoder's
// goroutines: its delta search walks trees and blobs at once, and a kept pack
// is one file position and one unguarded map. Reading an object's content
// opens the pack afresh, so only the lookups wait on each other.
type git_serial struct {
	storer.Storer
	lock sync.Mutex
}

func (s *git_serial) EncodedObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.Storer.EncodedObject(t, h)
}

func (s *git_serial) DeltaObject(t plumbing.ObjectType, h plumbing.Hash) (plumbing.EncodedObject, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if stored, ok := s.Storer.(storer.DeltaObjectStorer); ok {
		return stored.DeltaObject(t, h)
	}
	return s.Storer.EncodedObject(t, h)
}

func (s *git_serial) HasEncodedObject(h plumbing.Hash) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.Storer.HasEncodedObject(h)
}

func (s *git_serial) EncodedObjectSize(h plumbing.Hash) (int64, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.Storer.EncodedObjectSize(h)
}

// git_can_write reports whether the thread's authenticated identity holds
// repository/<entity> write in owner's repositories ACL - the same grant a git
// push requires - and fails closed. A P2P event runs as the entity owner, so a
// caller authorizing a remote initiator must check its verified `from` itself.
func git_can_write(t *sl.Thread, owner *User, app *App, entity string) bool {
	if owner == nil || app == nil || entity == "" {
		return false
	}
	user := principal_caller(t)
	if user == nil {
		return false
	}
	// Prefer the acting identity (set in action / service / remote contexts);
	// fall back to the account's person entity, matching the git push
	// (receive-pack) path. Fail closed if neither yields an identity.
	identity_id := ""
	if user.Identity != nil {
		identity_id = user.Identity.ID
	} else if ident := user.identity(); ident != nil {
		identity_id = ident.ID
	}
	if identity_id == "" {
		return false
	}
	app_db := db_app_system(owner, app)
	defer app_db.close()
	if app_db == nil {
		return false
	}
	// Rules that could not be read refuse: the builtins asking raise on it.
	allowed, err := app_db.access_check(owner, identity_id, user.Role, "repository/"+entity, "write")
	if err != nil {
		info("git_can_write: %v", err)
		return false
	}
	return allowed
}

// git_can_read reports whether the thread's identity - or anyone, for a public
// "*" read grant - holds repository/<entity> read or write: a write grant
// carries read, and a collaborator is given write alone. Unlike git_can_write
// it does not fail closed on a missing identity, so anonymous read of public
// repositories survives: an anonymous caller has no identity, even in a
// `public: true` action that runs on the owner's storage, and passes only on a
// "*" grant. A service call carries the calling user. A P2P event runs as the
// entity's owner, so an app answering one checks its verified sender itself.
func git_can_read(t *sl.Thread, owner *User, app *App, entity string) bool {
	if owner == nil || app == nil || entity == "" {
		return false
	}
	identity_id := ""
	role := ""
	if user := principal_caller(t); user != nil {
		if user.Identity != nil {
			identity_id = user.Identity.ID
		} else if ident := user.identity(); ident != nil {
			identity_id = ident.ID
		}
		role = user.Role
	}
	app_db := db_app_system(owner, app)
	defer app_db.close()
	if app_db == nil {
		return false
	}
	allowed, err := app_db.access_check_any(owner, identity_id, role, "repository/"+entity, git_reading)
	if err != nil {
		info("git_can_read: %v", err)
		return false
	}
	return allowed
}

// git_reading are the operations that let a caller read a repository: write
// carries read (the repositories app's levels).
var git_reading = []string{"read", "write"}

// git_init creates a bare repository with no commits and no refs - only HEAD
// pointing symbolically at refs/heads/main, so the first pushed branch lands as
// main. No placeholder commit: one makes every first push a divergent-history
// rejection. The display layer treats a repo with no refs as empty.
func git_init(owner *User, app *App, entity string) error {
	path := git_repo_path(owner, app, entity)

	// Made whole under the owner's storage lock, and refused once they are
	// removed (storage_make): the repository's folders are laid by go-git's
	// own filesystem, which git_live's guard does not see.
	holder := storage_holder(path)
	release := storage_hold(holder)
	defer release()
	if user_absent(holder) {
		return error_user_absent
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}

	repo, err := git.PlainInit(path, true) // true = bare repository
	if err != nil {
		return err
	}
	// Nothing is packed yet, and what is packed from now on is searched by path.
	if err := git_searched_mark(repo.Storer); err != nil {
		return err
	}

	// Set HEAD to point to main
	head := plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("main"))
	return repo.Storer.SetReference(head)
}

// git_default_branches are the branches a repository's default is looked for
// among, in order: the one git_init points HEAD at, then git's older default.
var git_default_branches = []string{"main", "master"}

// git_head_settle points an unresolvable HEAD at a branch that now exists.
// git_init leaves HEAD symbolic to refs/heads/main so the first push lands as
// main, which holds only when the client's branch IS main: push master and the
// refs are there while HEAD still names a branch that never existed. Everything
// that resolves HEAD then answers "not found" against a repository that plainly
// has commits - the archive default ref, and the default branch the browser
// asks for. Only an unborn HEAD moves: once it resolves, a later push must not
// retarget it, and an owner's explicit default must stick. The repository is
// opened through git_live (git_kept), so a settle across the owner's purge
// writes no HEAD into a repository being removed.
//
// The branch is the first that exists of git_default_branches, then of the
// branches commands pushed, in the order the push named them - the client's
// own first branch - and only then the first branch listed. Taking the first
// listed alone settled `git push --all` of bugfix-1, develop and master on
// bugfix-1. With "creator" writers the default branch is the owner's alone, so
// a branch a collaborator created (git_creator) is passed over at every step,
// and HEAD stays unborn when only theirs remain: a collaborator's master was
// settled on at the owner's first push of develop.
func git_head_settle(path string, commands []*packp.Command) {
	storage := git_kept(path)
	defer git_close(storage)
	repo, err := git.Open(storage, nil)
	if err != nil {
		return
	}
	if _, err := repo.Head(); err == nil {
		return
	}
	settings, err := repo.Config()
	if err != nil {
		return
	}
	creator := git_writers(settings) == git_writers_creator
	creators := git_creators(settings)
	owners := func(name plumbing.ReferenceName) bool {
		return !creator || creators[name] == ""
	}
	var preferred []plumbing.ReferenceName
	for _, name := range git_default_branches {
		preferred = append(preferred, plumbing.NewBranchReferenceName(name))
	}
	for _, command := range commands {
		if command.Name.IsBranch() && command.Action() != packp.Delete {
			preferred = append(preferred, command.Name)
		}
	}
	var chosen plumbing.ReferenceName
	for _, name := range preferred {
		if _, err := repo.Reference(name, true); err == nil && owners(name) {
			chosen = name
			break
		}
	}
	if chosen == "" {
		branches, err := repo.Branches()
		if err != nil {
			return
		}
		branches.ForEach(func(r *plumbing.Reference) error {
			if chosen == "" && owners(r.Name()) {
				chosen = r.Name()
			}
			return nil
		})
		branches.Close()
	}
	if chosen == "" {
		return
	}
	head := plumbing.NewSymbolicReference(plumbing.HEAD, chosen)
	if err := repo.Storer.SetReference(head); err != nil {
		info("git_head_settle: %s: %v", path, err)
	}
}

// Delete a repository
func git_delete(owner *User, app *App, entity string) error {
	path := git_repo_path(owner, app, entity)
	// Under the repository's own lock, which a repack holds for its run: one
	// removed under a repack was laid again by the pack it closed, holding the
	// names of every object its owner deleted. A running repack is told to
	// stop, and the lock is taken first, so the wait for it holds nothing
	// else: under the push lock it held every push, merge and branch change of
	// the owner's for the repack's run. Then under the owner's push lock,
	// which a tag pack holds (git_tags_pack): a repository removed under a
	// pack was recreated by it, holding only a packed-refs. A tag pack only
	// tries the push lock, under the repository's, so the order cannot
	// deadlock.
	git_repack_stops.Store(path, true)
	defer git_repack_stops.Delete(path)
	repository := git_repository_lock(path)
	repository.Lock()
	defer repository.Unlock()
	lock := git_push_lock(owner.UID)
	lock.Lock()
	defer lock.Unlock()
	return os.RemoveAll(path)
}

// git_branch_reference builds refs/heads/<name> and validates it before any
// storer sees it. plumbing concatenates without checking and the filesystem
// storer joins the result onto the repository directory, so a name containing
// ".." resolves onto the repository's own config, HEAD or packed-refs.
func git_branch_reference(name string) (plumbing.ReferenceName, error) {
	reference := plumbing.NewBranchReferenceName(name)
	if err := reference.Validate(); err != nil {
		return "", fmt.Errorf("invalid branch name %q: %v", name, err)
	}
	return reference, nil
}

// git_tag_reference is the tag-namespace counterpart of git_branch_reference.
func git_tag_reference(name string) (plumbing.ReferenceName, error) {
	reference := plumbing.NewTagReferenceName(name)
	if err := reference.Validate(); err != nil {
		return "", fmt.Errorf("invalid tag name %q: %v", name, err)
	}
	return reference, nil
}

// git_mover is who moves a branch: the repository's owner, whose push lock the
// move holds, and the identities the move is judged for (git_writable), none
// where the owner moves it for itself.
type git_mover struct {
	owner      *User
	identities []string
}

// allowed reports whether every identity the move is judged for may write to
// reference.
func (m git_mover) allowed(store storage.Storer, reference plumbing.ReferenceName) bool {
	for _, identity := range m.identities {
		if !git_writable(store, m.owner, identity, reference) {
			return false
		}
	}
	return true
}

// error_git_protected is git_update_branch's refusal of a move that an
// identity it is judged for may not make.
var error_git_protected = errors.New("only the creator of the branch or the repository's owner may write to it")

// git_update_branch points branch at hash, but only while the branch exists
// and still holds expected, and the identities mover names may write to it. A
// merge does tree work after resolving its target, so an unconditional
// SetReference would silently discard a push that landed meanwhile;
// CheckAndSetReference returns storage.ErrReferenceHasChanged instead. go-git's
// compare creates the branch's file before it reads it, and a branch that does
// not exist was left an empty file every reference listing then fails on, so
// the branch is read first, under the owner's push lock that a push and a
// branch's creation and deletion hold as well. Who may write to it is judged
// under the same lock: a branch deleted and made again by another collaborator
// while the merge worked can hold the very commit the merge read, and is then
// theirs.
func git_update_branch(repo *git.Repository, mover git_mover, branch string, expected plumbing.Hash, hash plumbing.Hash) error {
	name, err := git_branch_reference(branch)
	if err != nil {
		return err
	}
	lock := git_push_lock(mover.owner.UID)
	lock.Lock()
	defer lock.Unlock()
	if _, err := repo.Storer.Reference(name); errors.Is(err, plumbing.ErrReferenceNotFound) {
		return fmt.Errorf("branch %q does not exist", branch)
	} else if err != nil {
		return err
	}
	if !mover.allowed(repo.Storer, name) {
		return error_git_protected
	}
	err = repo.Storer.CheckAndSetReference(
		plumbing.NewHashReference(name, hash),
		plumbing.NewHashReference(name, expected),
	)
	if errors.Is(err, storage.ErrReferenceHasChanged) {
		return fmt.Errorf("branch %q changed while the merge was in progress - retry against its new tip", branch)
	}
	return err
}

// Who may write to a repository's references - its branches, its tags and any
// other - kept as `writers` in the `[mochi]` section of its config: anyone the
// access list allows to write (the default, and what any other value reads
// as), or a reference's creator and the repository's owner alone.
const (
	git_writers_access  = "access"
	git_writers_creator = "creator"
)

// git_writers answers a repository's writers setting.
func git_writers(settings *config.Config) string {
	if settings.Raw.HasSection("mochi") && settings.Raw.Section("mochi").Option("writers") == git_writers_creator {
		return git_writers_creator
	}
	return git_writers_access
}

// git_writers_save stores a repository's writers setting.
func git_writers_save(store storage.Storer, writers string) error {
	return git_config_change(store, func(settings *config.Config) {
		settings.Raw.Section("mochi").SetOption("writers", writers)
	})
}

// git_config_locks serialise each repository's config changes: every change
// reads the whole config and renames a rewritten file over it, so two at once
// keep only the later one's. Striped by the repository's directory, as
// git_push_locks are by owner; a repack's mark takes no push lock.
var git_config_locks [64]sync.Mutex

// git_config_change applies change to a repository's config and saves it,
// holding the repository's config lock from the read to the rename.
func git_config_change(store storage.Storer, change func(*config.Config)) error {
	directory, err := git_filesystem(store)
	if err != nil {
		return err
	}
	root := filepath.Clean(directory.Root())
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	sum := fnv.New32a()
	sum.Write([]byte(root))
	lock := &git_config_locks[sum.Sum32()%uint32(len(git_config_locks))]
	lock.Lock()
	defer lock.Unlock()
	settings, err := store.Config()
	if err != nil {
		return err
	}
	change(settings)
	return git_config_save(store, settings)
}

// git_creator answers the identity that created reference, a full name such
// as refs/heads/topic or refs/tags/v1, as the `[mochi "creators"]` records of a
// repository's config hold it: each `reference = <identity> <full name>`. A
// reference with no record, the owner's own and every one made before records
// were kept, answers "": it is the owner's.
func git_creator(settings *config.Config, reference plumbing.ReferenceName) string {
	if !settings.Raw.HasSection("mochi") || !settings.Raw.Section("mochi").HasSubsection("creators") {
		return ""
	}
	for _, value := range settings.Raw.Section("mochi").Subsection("creators").OptionAll("reference") {
		identity, name, ok := strings.Cut(value, " ")
		if ok && name == reference.String() {
			return identity
		}
	}
	return ""
}

// git_creators is every creator record git_creator reads, by reference, for
// judging many references with one read.
func git_creators(settings *config.Config) map[plumbing.ReferenceName]string {
	creators := map[plumbing.ReferenceName]string{}
	if !settings.Raw.HasSection("mochi") || !settings.Raw.Section("mochi").HasSubsection("creators") {
		return creators
	}
	for _, value := range settings.Raw.Section("mochi").Subsection("creators").OptionAll("reference") {
		identity, name, ok := strings.Cut(value, " ")
		if _, seen := creators[plumbing.ReferenceName(name)]; ok && !seen {
			creators[plumbing.ReferenceName(name)] = identity
		}
	}
	return creators
}

// git_creators_record applies created and deleted references to a repository's
// creator records: creators maps a full reference name to the identity that
// created it, or to "" for a reference deleted or made by the owner, which
// keeps no record.
func git_creators_record(store storage.Storer, creators map[plumbing.ReferenceName]string) error {
	if len(creators) == 0 {
		return nil
	}
	return git_config_change(store, func(settings *config.Config) {
		records := settings.Raw.Section("mochi").Subsection("creators")
		kept := []string{}
		for _, value := range records.OptionAll("reference") {
			_, name, _ := strings.Cut(value, " ")
			if _, changed := creators[plumbing.ReferenceName(name)]; !changed {
				kept = append(kept, value)
			}
		}
		names := make([]string, 0, len(creators))
		for name, identity := range creators {
			if identity != "" {
				names = append(names, name.String())
			}
		}
		sort.Strings(names)
		for _, name := range names {
			kept = append(kept, creators[plumbing.ReferenceName(name)]+" "+name)
		}
		records.RemoveOption("reference")
		for _, value := range kept {
			records.AddOption("reference", value)
		}
		if len(kept) == 0 {
			settings.Raw.Section("mochi").RemoveSubsection("creators")
		}
	})
}

// git_person answers the identity a user acts as: the one an action, service or
// remote request names, or else the account's person entity, as git_can_write
// resolves it. "" for a user with neither.
func git_person(user *User) string {
	if user == nil {
		return ""
	}
	if user.Identity != nil {
		return user.Identity.ID
	}
	if identity := user.identity(); identity != nil {
		return identity.ID
	}
	return ""
}

// git_identity_owned reports whether identity, an entity id or fingerprint, is
// one of the owner's own entities.
func git_identity_owned(owner *User, identity string) bool {
	if owner == nil || identity == "" {
		return false
	}
	if owner.Identity != nil && (owner.Identity.ID == identity || owner.Identity.Fingerprint == identity) {
		return true
	}
	entity := entity_by_any(identity)
	return entity != nil && entity.User == owner.UID
}

// git_writable reports whether identity may create, move or delete reference,
// a full name such as refs/heads/topic or refs/tags/v1, in a repository whose
// owner is owner, once its write access is settled. The owner may write to
// every reference, and with the default writers setting so may anyone with
// write access. With "creator", a branch, a tag or any other reference is its
// creator's and the owner's: anyone with write access may make a new one, but
// the default branch, a reference with no recorded creator and another
// person's are refused. A config that cannot be read refuses everyone but the
// owner, so the change waits for them rather than going through unguarded.
func git_writable(store storage.Storer, owner *User, identity string, reference plumbing.ReferenceName) bool {
	writing := git_writing_read(store, owner, identity)
	if writing.decided {
		return writing.writable
	}
	_, err := store.Reference(reference)
	if err != nil && !errors.Is(err, plumbing.ErrReferenceNotFound) {
		info("git_writable: unable to read %q: %v", reference, err)
		return false
	}
	return writing.judge(reference, err == nil)
}

// git_writing is what git_writable judges a reference by, read once for any
// number of references: decided when the answer is the same for every one
// (the owner; the default writers setting; settings that cannot be read; no
// identity), else HEAD's target and the creator records by reference.
type git_writing struct {
	decided  bool
	writable bool
	identity string
	head     plumbing.ReferenceName
	creators map[plumbing.ReferenceName]string
}

// git_writing_read reads what git_writable judges identity's writes by.
func git_writing_read(store storage.Storer, owner *User, identity string) git_writing {
	if git_identity_owned(owner, identity) {
		return git_writing{decided: true, writable: true}
	}
	settings, err := store.Config()
	if err != nil {
		info("git_writable: unable to read the repository's settings: %v", err)
		return git_writing{decided: true}
	}
	if git_writers(settings) != git_writers_creator {
		return git_writing{decided: true, writable: true}
	}
	if identity == "" {
		return git_writing{decided: true}
	}
	writing := git_writing{identity: identity, creators: git_creators(settings)}
	if head, err := store.Reference(plumbing.HEAD); err == nil && head.Type() == plumbing.SymbolicReference {
		writing.head = head.Target()
	}
	return writing
}

// judge is git_writable's answer for reference, which the repository holds
// when held.
func (w git_writing) judge(reference plumbing.ReferenceName, held bool) bool {
	if w.decided {
		return w.writable
	}
	if reference == w.head {
		return false
	}
	if !held {
		return true
	}
	return w.creators[reference] == w.identity
}

// git_owning reports whether the thread's caller is the owner of the
// repository it addresses. A P2P event runs as the owner, so an app acting on
// a remote request checks the request's verified sender itself.
func git_owning(t *sl.Thread, owner *User) bool {
	caller := principal_caller(t)
	return caller != nil && owner != nil && caller.UID == owner.UID
}

// Resolve a reference string to a commit hash
func git_resolve_ref(repo *git.Repository, ref string) (*plumbing.Hash, error) {
	if ref == "" || ref == "HEAD" {
		head, err := repo.Head()
		if err == nil {
			hash := head.Hash()
			return &hash, nil
		}
		// HEAD might point to a non-existent branch (e.g., master when main was pushed)
		// Try common default branch names
		for _, branch := range git_default_branches {
			branch_ref, err := repo.Reference(plumbing.NewBranchReferenceName(branch), true)
			if err == nil {
				hash := branch_ref.Hash()
				return &hash, nil
			}
		}
		return nil, err
	}

	// Try as a branch. An invalid name is skipped rather than fatal: the ref
	// may still be a raw SHA, handled below.
	if name, err := git_branch_reference(ref); err == nil {
		if branch_ref, err := repo.Reference(name, true); err == nil {
			hash := branch_ref.Hash()
			return &hash, nil
		}
	}

	// Try as a tag, likewise skipped when the name is not a valid ref.
	if name, err := git_tag_reference(ref); err == nil {
		if tag_ref, err := repo.Reference(name, true); err == nil {
			// For annotated tags, dereference to get the commit hash
			tag_obj, err := repo.TagObject(tag_ref.Hash())
			if err == nil {
				// Annotated tag - get the commit it points to
				commit, err := tag_obj.Commit()
				if err == nil {
					hash := commit.Hash
					return &hash, nil
				}
			}
			// Lightweight tag or failed to dereference - use tag hash directly
			hash := tag_ref.Hash()
			return &hash, nil
		}
	}

	// A full object name the repository holds. plumbing.NewHash decodes as
	// many leading hex pairs as it finds and fills the rest with zeros, so
	// any name opening with two hex digits - "develop", "deploy", a short
	// SHA - became a hash of nothing, and a branch created from one named an
	// object no clone could fetch.
	if hash, ok := git_object_name(ref); ok && repo.Storer.HasEncodedObject(hash) == nil {
		return &hash, nil
	}

	return nil, fmt.Errorf("cannot resolve ref %q", ref)
}

// git_object_name reads text as a whole object name: forty hexadecimal digits.
func git_object_name(text string) (plumbing.Hash, bool) {
	var hash plumbing.Hash
	if len(text) != 2*len(hash) {
		return hash, false
	}
	if _, err := hex.Decode(hash[:], []byte(text)); err != nil {
		return hash, false
	}
	return hash, true
}

// mochi.git.init(entity) -> bool: Initialize a bare git repository
//
// Deliberately ungated: the entity's access grants are written after this runs,
// so a git_can_write here would consult an ACL that does not exist yet.
// Repositories are created under the calling app's own directory.
func api_git_init(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	err := git_init(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to initialize repository: %v", err)
	}

	return sl.True, nil
}

// mochi.git.delete(entity) -> bool: Delete a git repository
func api_git_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_write(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository write required to delete a repository")
	}

	err := git_delete(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to delete repository: %v", err)
	}

	return sl.True, nil
}

// mochi.git.refs(entity) -> list: List all refs (branches and tags)
func api_git_refs(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to list refs")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	var refs []map[string]any
	iter, err := repo.References()
	if err != nil {
		return sl_error(fn, "failed to list refs: %v", err)
	}

	err = iter.ForEach(func(ref *plumbing.Reference) error {
		name := ref.Name().String()
		reference_type := "unknown"
		short_name := name

		if ref.Name().IsBranch() {
			reference_type = "branch"
			short_name = ref.Name().Short()
		} else if ref.Name().IsTag() {
			reference_type = "tag"
			short_name = ref.Name().Short()
		} else if ref.Name().IsRemote() {
			reference_type = "remote"
			short_name = ref.Name().Short()
		}

		refs = append(refs, map[string]any{
			"name": short_name,
			"full": name,
			"type": reference_type,
			"sha":  ref.Hash().String(),
		})
		return nil
	})

	if err != nil {
		return sl_error(fn, "failed to iterate refs: %v", err)
	}

	return sl_encode(refs), nil
}

// mochi.git.branches(entity) -> list: List branches
func api_git_branches(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to list branches")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	storage := git_unwrap(repo.Storer)
	if storage == nil {
		return sl_error(fn, "failed to list branches: unexpected storage")
	}
	heads, err := git_heads(storage.Filesystem())
	if err != nil {
		return sl_error(fn, "failed to list branches: %v", err)
	}

	var branches []map[string]any
	for _, ref := range heads {
		branches = append(branches, map[string]any{
			"name": ref.Name().Short(),
			"sha":  ref.Hash().String(),
		})
	}

	return sl_encode(branches), nil
}

// git_heads lists a repository's branches: the files under refs/heads, then
// the refs/heads lines of packed-refs, a file winning over its packed line as
// in git, in the order go-git's Branches gives. Branches reads every ref and
// keeps the heads, so a repository with thousands of pushed tags opened a file
// per tag on every listing. A branch file caught empty mid-write gives way to
// its packed line, or is left out until the write lands, where go-git's walk
// fails the whole listing.
func git_heads(fs billy.Filesystem) ([]*plumbing.Reference, error) {
	var heads []*plumbing.Reference
	seen := map[plumbing.ReferenceName]bool{}

	var walk func(parts []string) error
	walk = func(parts []string) error {
		entries, err := fs.ReadDir(fs.Join(parts...))
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			path := append(append([]string(nil), parts...), entry.Name())
			if entry.IsDir() {
				if err := walk(path); err != nil {
					return err
				}
				continue
			}
			file, err := fs.Open(fs.Join(path...))
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return err
			}
			content, err := io.ReadAll(file)
			file.Close()
			if err != nil {
				return err
			}
			line := strings.TrimSpace(string(content))
			if line == "" {
				continue
			}
			ref := plumbing.NewReferenceFromStrings(strings.Join(path, "/"), line)
			heads = append(heads, ref)
			seen[ref.Name()] = true
		}
		return nil
	}
	if err := walk([]string{"refs", "heads"}); err != nil {
		return nil, err
	}

	packed, err := fs.Open("packed-refs")
	if os.IsNotExist(err) {
		return heads, nil
	}
	if err != nil {
		return nil, err
	}
	defer packed.Close()
	scanner := bufio.NewScanner(packed)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || line[0] == '#' || line[0] == '^' {
			continue
		}
		fields := strings.Split(line, " ")
		if len(fields) != 2 {
			return nil, fmt.Errorf("malformed packed-refs line %q", line)
		}
		ref := plumbing.NewReferenceFromStrings(fields[1], fields[0])
		if ref.Name().IsBranch() && !seen[ref.Name()] {
			heads = append(heads, ref)
			seen[ref.Name()] = true
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return heads, nil
}

// mochi.git.tags(entity, after?, limit?) -> list: List tags. With after or
// limit, the tags are in name order, those named after after only, at most
// limit of them (at most git_offset_maximum): a page, for which only the
// page's annotated tags are read, rather than every tag's.
func api_git_tags(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var entity, after string
	limit := 0
	if err := sl.UnpackArgs("mochi.git.tags", args, kwargs, "entity", &entity, "after?", &after, "limit?", &limit); err != nil {
		return sl_error(fn, "syntax: <entity: string>, [after: string], [limit: int]")
	}
	if !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}
	if limit < 0 {
		return sl_error(fn, "invalid limit")
	}
	limit = min(limit, git_offset_maximum)

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to list tags")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	iter, err := repo.Tags()
	if err != nil {
		return sl_error(fn, "failed to list tags: %v", err)
	}
	var refs []*plumbing.Reference
	if err := iter.ForEach(func(ref *plumbing.Reference) error {
		refs = append(refs, ref)
		return nil
	}); err != nil {
		return sl_error(fn, "failed to iterate tags: %v", err)
	}
	if after != "" || limit > 0 {
		// By the whole reference name, which orders as the short name does,
		// every tag's sharing refs/tags/: Short parses each name it is given.
		sort.Slice(refs, func(i, j int) bool { return refs[i].Name() < refs[j].Name() })
		cursor := plumbing.NewTagReferenceName(after)
		start := sort.Search(len(refs), func(i int) bool { return refs[i].Name() > cursor })
		refs = refs[start:]
		if limit > 0 && len(refs) > limit {
			refs = refs[:limit]
		}
	}

	var tags []map[string]any
	for _, ref := range refs {
		tag := map[string]any{
			"name": ref.Name().Short(),
			"sha":  ref.Hash().String(),
		}

		// Try to get annotated tag info
		tag_obj, err := repo.TagObject(ref.Hash())
		if err == nil {
			tag["message"] = strings.TrimSpace(tag_obj.Message)
			tag["tagger"] = tag_obj.Tagger.Name
			tag["date"] = tag_obj.Tagger.When.Unix()
		}

		tags = append(tags, tag)
	}

	return sl_encode(tags), nil
}

// mochi.git.branch.create(entity, name, ref) -> bool: Create a new branch
func api_git_branch_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <entity: string>, <name: string>, <ref: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid branch name")
	}

	ref, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid ref")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_write(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository write required to create a branch")
	}

	branch_ref, err := git_branch_reference(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// Under the owner's push lock, as a push records creators: the branch and
	// its record change together.
	lock := git_push_lock(owner.UID)
	lock.Lock()
	defer lock.Unlock()

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	owning := git_owning(t, owner)
	person := git_person(principal_caller(t))
	if !owning && !git_writable(repo.Storer, owner, person, branch_ref) {
		return sl_error(fn, "permission denied: only the creator of %q or the repository's owner may write to it", name)
	}

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl_error(fn, "failed to resolve ref: %v", err)
	}
	// A branch names a commit: one on a tree, a blob or nothing at all is a
	// branch no clone or fetch can follow.
	if _, err := repo.CommitObject(*hash); err != nil {
		return sl_error(fn, "%q names no commit: %v", ref, err)
	}

	// Creating a branch never moves one: written over, a branch someone else
	// made lost every commit only it reached. The push lock held above
	// keeps another creator from passing this check at the same time.
	if _, err = repo.Storer.Reference(branch_ref); !errors.Is(err, plumbing.ErrReferenceNotFound) {
		if err != nil {
			return sl_error(fn, "failed to read branch: %v", err)
		}
		return sl_error(fn, "%v", refuse(http.StatusConflict, "errors.branch_exists", nil))
	}
	// As a push's create is refused (git_reference_pushable, git_names.taken).
	if git_names_reserved(branch_ref) {
		return sl_error(fn, "invalid branch name %q: a lock file's or a device's name", name)
	}
	names, err := git_names_read(repo.Storer)
	if err != nil {
		return sl_error(fn, "failed to read references: %v", err)
	}
	if other := names.taken(branch_ref); other != "" {
		return sl_error(fn, "%q exists; cannot create %q", other.String(), branch_ref.String())
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(branch_ref, *hash)); err != nil {
		return sl_error(fn, "failed to create branch: %v", err)
	}
	creator := person
	if owning {
		creator = ""
	}
	if err := git_creators_record(repo.Storer, map[plumbing.ReferenceName]string{branch_ref: creator}); err != nil {
		warn("git: unable to record the creator of branch %q: %v", name, err)
	}

	return sl.True, nil
}

// mochi.git.branch.delete(entity, name) -> bool: Delete a branch
func api_git_branch_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <entity: string>, <name: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid branch name")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_write(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository write required to delete a branch")
	}

	branch_ref, err := git_branch_reference(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	lock := git_push_lock(owner.UID)
	lock.Lock()
	defer lock.Unlock()

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	if !git_owning(t, owner) && !git_writable(repo.Storer, owner, git_person(principal_caller(t)), branch_ref) {
		return sl_error(fn, "permission denied: only the creator of %q or the repository's owner may write to it", name)
	}

	err = repo.Storer.RemoveReference(branch_ref)
	if err != nil {
		return sl_error(fn, "failed to delete branch: %v", err)
	}
	if err := git_creators_record(repo.Storer, map[plumbing.ReferenceName]string{branch_ref: ""}); err != nil {
		warn("git: unable to forget the creator of branch %q: %v", name, err)
	}

	return sl.True, nil
}

// mochi.git.branch.default.get(entity) -> string: Get default branch name
func api_git_branch_default_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to read the default branch")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	head, err := repo.Head()
	if err != nil {
		// Empty repo, return "main" as default
		return sl.String("main"), nil
	}

	return sl.String(head.Name().Short()), nil
}

// mochi.git.branch.default.set(entity, name) -> bool: Set default branch
func api_git_branch_default_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <entity: string>, <name: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid branch name")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	owning := git_owning(t, owner)
	if !owning && !git_can_write(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository write required to set the default branch")
	}

	lock := git_push_lock(owner.UID)
	lock.Lock()
	defer lock.Unlock()

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	// With "creator" the default branch is the owner's alone, as git_writable
	// keeps it; with "access" anyone who may write may push to it, and so
	// choose it.
	if !owning {
		settings, err := repo.Storer.Config()
		if err != nil {
			return sl_error(fn, "failed to read the repository's settings: %v", err)
		}
		if git_writers(settings) == git_writers_creator {
			return sl_error(fn, "permission denied: only the repository's owner may set the default branch")
		}
	}

	// Verify the branch exists
	branch_name, err := git_branch_reference(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	branch_ref, err := repo.Reference(branch_name, true)
	if err != nil {
		return sl_error(fn, "branch %q does not exist", name)
	}

	// Set HEAD to point to the branch
	head_reference := plumbing.NewSymbolicReference(plumbing.HEAD, branch_ref.Name())
	err = repo.Storer.SetReference(head_reference)
	if err != nil {
		return sl_error(fn, "failed to set default branch: %v", err)
	}

	return sl.True, nil
}

// git_settings_open opens the repository a writers or creator call names, its
// first argument, once the caller is found to hold read access to it.
func git_settings_open(t *sl.Thread, args sl.Tuple) (*git.Repository, *User, error) {
	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return nil, nil, fmt.Errorf("invalid entity")
	}
	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return nil, nil, fmt.Errorf("no owner")
	}
	if app == nil {
		return nil, nil, fmt.Errorf("no app")
	}
	if !git_can_read(t, owner, app, entity) {
		return nil, nil, fmt.Errorf("permission denied: repository read required")
	}
	repo, err := git_open(owner, app, entity)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open repository: %v", err)
	}
	return repo, owner, nil
}

// mochi.git.writers.get(entity) -> string: Who may write to the repository's branches and tags: "access", anyone the access list allows to write, or "creator", a branch's or tag's creator and the owner
func api_git_writers_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <entity: string>")
	}
	repo, _, err := git_settings_open(t, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer git_close(repo.Storer)
	settings, err := repo.Storer.Config()
	if err != nil {
		return sl_error(fn, "failed to read the repository's settings: %v", err)
	}
	return sl.String(git_writers(settings)), nil
}

// mochi.git.writers.set(entity, writers) -> string: Set who may write to the repository's branches and tags, "access" or "creator"; owner only
func api_git_writers_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <entity: string>, <writers: string>")
	}
	writers, ok := sl.AsString(args[1])
	if !ok || (writers != git_writers_access && writers != git_writers_creator) {
		return sl_error(fn, "invalid writers: %q or %q", git_writers_access, git_writers_creator)
	}
	repo, owner, err := git_settings_open(t, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer git_close(repo.Storer)
	if !git_owning(t, owner) {
		return sl_error(fn, "permission denied: only the repository's owner may set who writes to its branches")
	}
	lock := git_push_lock(owner.UID)
	lock.Lock()
	defer lock.Unlock()
	if err := git_writers_save(repo.Storer, writers); err != nil {
		return sl_error(fn, "failed to save the repository's settings: %v", err)
	}
	return sl.String(writers), nil
}

// mochi.git.branch.creator(entity, name) -> string: The identity that created the branch, or "" for a branch that is the owner's
func api_git_branch_creator(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <entity: string>, <name: string>")
	}
	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid branch name")
	}
	reference, err := git_branch_reference(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	repo, _, err := git_settings_open(t, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer git_close(repo.Storer)
	settings, err := repo.Storer.Config()
	if err != nil {
		return sl_error(fn, "failed to read the repository's settings: %v", err)
	}
	return sl.String(git_creator(settings, reference)), nil
}

// mochi.git.branch.writable(entity, name, identity?) -> bool: Whether the identity, by default the caller's, may create, move or delete the branch under the repository's writers setting; write access is checked apart
func api_git_branch_writable(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 2 || len(args) > 3 {
		return sl_error(fn, "syntax: <entity: string>, <name: string>, [identity: string]")
	}
	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid branch name")
	}
	identity := git_person(principal_caller(t))
	if len(args) == 3 {
		identity, ok = sl.AsString(args[2])
		if !ok || (identity != "" && !valid(identity, "entity")) {
			return sl_error(fn, "invalid identity")
		}
	}
	reference, err := git_branch_reference(name)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	repo, owner, err := git_settings_open(t, args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer git_close(repo.Storer)
	return sl.Bool(git_writable(repo.Storer, owner, identity, reference)), nil
}

// git_page validates a commit listing's limit and offset in place. Both come
// from app callers passing user input through: a negative limit is refused,
// one over git_list_maximum is clamped to it, and an offset past
// git_offset_maximum is refused rather than clamped, since a clamped offset
// would silently answer a different page than the one asked for.
func git_page(limit, offset *int) error {
	if *limit < 0 {
		return fmt.Errorf("invalid limit: %d", *limit)
	}
	if *limit > git_list_maximum {
		*limit = git_list_maximum
	}
	if *offset < 0 || *offset > git_offset_maximum {
		return fmt.Errorf("invalid offset: %d", *offset)
	}
	return nil
}

// git_identity makes a name or email safe to encode into a commit signature.
// go-git writes "name <email>" with no escaping, so a newline in either injects
// a header line into the commit object - an injected committer line replaced
// the real one on decode - and an angle bracket in the email breaks the
// parse. git's own fmt_ident strips the same characters.
func git_identity(s string) string {
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		switch r {
		case '<', '>', '\n', '\r', 0:
			return -1
		}
		return r
	}, s))
}

// mochi.git.commit.list(entity, ref, limit, offset) -> list: List commits
func api_git_commit_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 4 {
		return sl_error(fn, "syntax: <entity: string>, [ref: string], [limit: int], [offset: int]")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	ref := "HEAD"
	if len(args) > 1 && args[1] != sl.None {
		ref, _ = sl.AsString(args[1])
	}

	limit := 50
	if len(args) > 2 && args[2] != sl.None {
		limit, _ = sl.AsInt32(args[2])
	}

	offset := 0
	if len(args) > 3 && args[3] != sl.None {
		offset, _ = sl.AsInt32(args[3])
	}
	if err := git_page(&limit, &offset); err != nil {
		return sl_error(fn, "%v", err)
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to list commits")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl.None, nil // ref not found
	}

	tip, err := repo.CommitObject(*hash)
	if err != nil {
		return sl.None, nil // log not found
	}
	iter := git_log_start(repo, tip, nil)

	// The first page is read as history is walked. A deeper one comes from
	// the walk git_walked remembers, so only its own commits are read.
	var page []*object.Commit
	if offset == 0 {
		err = iter.ForEach(func(c *object.Commit) error {
			if len(page) >= limit {
				return storer.ErrStop
			}
			page = append(page, c)
			return nil
		})
		if err != nil {
			return sl_error(fn, "failed to iterate commits: %v", err)
		}
	} else {
		key := git_repo_path(owner, app, entity) + " " + hash.String()
		hashes, err := git_walked(starlark_context(t), iter, key, offset+limit)
		if err != nil {
			return sl_error(fn, "failed to iterate commits: %v", err)
		}
		for _, h := range hashes[min(offset, len(hashes)):min(offset+limit, len(hashes))] {
			c, err := repo.CommitObject(h)
			if err != nil {
				return sl_error(fn, "failed to read commit %s: %v", h, err)
			}
			page = append(page, c)
		}
	}

	var commits []map[string]any
	for _, c := range page {
		var parents []string
		for _, p := range c.ParentHashes {
			parents = append(parents, p.String())
		}

		commits = append(commits, map[string]any{
			"sha":     c.Hash.String(),
			"message": strings.TrimSpace(c.Message),
			"author":  c.Author.Name,
			"email":   c.Author.Email,
			"date":    c.Author.When.Unix(),
			"parents": parents,
		})
	}

	return sl_encode(commits), nil
}

// git_walk_entries caps how many walks git_walks remembers. Each holds at
// most git_offset_maximum + git_list_maximum hashes, 220 KB.
const git_walk_entries = 32

// git_log walks history from a commit in git log's order: newest first by
// committer time, and between commits of the same second, the one reached
// first. follow answers the parents a commit's history goes on through; nil
// follows them all. go-git's own walk goes depth first down first parents,
// which lists a merged branch's commits after the whole main line back to the
// root.
type git_log struct {
	repo   *git.Repository
	follow func(*object.Commit) ([]plumbing.Hash, error)
	queue  git_log_queue
	queued map[plumbing.Hash]bool
	count  int
	held   int
}

// git_log_held caps how many waiting commits a walk keeps read. The rest keep
// only their hash and time and are read again when their turn comes, so a
// merge of thousands of parents does not hold every parent's message at once.
// Ordinary history never waits on this many.
const git_log_held = 64

// git_log_entry is a commit waiting in a walk, and when it was queued. commit
// is nil past git_log_held.
type git_log_entry struct {
	hash   plumbing.Hash
	when   time.Time
	commit *object.Commit
	order  int
}

// git_log_queue holds a walk's waiting commits, the next to list on top.
type git_log_queue []git_log_entry

func (q git_log_queue) Len() int      { return len(q) }
func (q git_log_queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q git_log_queue) Less(i, j int) bool {
	a, b := q[i].when, q[j].when
	if !a.Equal(b) {
		return a.After(b)
	}
	return q[i].order < q[j].order
}
func (q *git_log_queue) Push(x any) { *q = append(*q, x.(git_log_entry)) }
func (q *git_log_queue) Pop() any {
	last := (*q)[len(*q)-1]
	*q = (*q)[:len(*q)-1]
	return last
}

func git_log_start(repo *git.Repository, tip *object.Commit, follow func(*object.Commit) ([]plumbing.Hash, error)) *git_log {
	l := &git_log{repo: repo, follow: follow, queued: map[plumbing.Hash]bool{}}
	l.add(tip)
	return l
}

func (l *git_log) add(c *object.Commit) {
	l.queued[c.Hash] = true
	entry := git_log_entry{hash: c.Hash, when: c.Committer.When, order: l.count}
	if l.held < git_log_held {
		entry.commit = c
		l.held++
	}
	heap.Push(&l.queue, entry)
	l.count++
}

// Next answers the next commit, queueing the parents its history goes on
// through.
func (l *git_log) Next() (*object.Commit, error) {
	if l.queue.Len() == 0 {
		return nil, io.EOF
	}
	entry := heap.Pop(&l.queue).(git_log_entry)
	c := entry.commit
	if c != nil {
		l.held--
	} else {
		var err error
		if c, err = l.repo.CommitObject(entry.hash); err != nil {
			return nil, err
		}
	}
	parents := c.ParentHashes
	if l.follow != nil {
		var err error
		if parents, err = l.follow(c); err != nil {
			return nil, err
		}
	}
	for _, hash := range parents {
		if l.queued[hash] {
			continue
		}
		parent, err := l.repo.CommitObject(hash)
		if err != nil {
			return nil, err
		}
		l.add(parent)
	}
	return c, nil
}

// ForEach calls each with every commit in turn, as go-git's walks do: an
// each that answers storer.ErrStop ends the walk without error.
func (l *git_log) ForEach(each func(*object.Commit) error) error {
	for {
		c, err := l.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := each(c); err != nil {
			if err == storer.ErrStop {
				return nil
			}
			return err
		}
	}
}

func (l *git_log) Close() {}

// git_walk is how far a commit listing has walked history from one tip, in
// the order it lists commits, and whether that reached the end.
type git_walk struct {
	hashes   []plumbing.Hash
	complete bool
	used     int64
}

// git_walks remembers recent walks by repository and tip, so a deeper page of
// a commit listing does not walk again past every commit above it. A push
// moves the tip, so a remembered walk never goes stale. walking holds the
// walks under way, each closed when its walk ends.
var git_walks = struct {
	sync.Mutex
	entries map[string]*git_walk
	walking map[string]chan struct{}
	clock   int64
}{entries: map[string]*git_walk{}, walking: map[string]chan struct{}{}}

// git_walked answers the hashes of at least need commits that iter walks, or
// of all of them if history is shorter, remembering them under key. A walk
// goes twice as deep as asked and as the one before, so paging to the end of
// a history walks it a few times rather than once a page. A request that
// finds the same history being walked waits for that walk rather than walking
// it too, so one key's walks run one at a time and each goes deeper than the
// one it replaces.
func git_walked(ctx context.Context, iter object.CommitIter, key string, need int) ([]plumbing.Hash, error) {
	depth := 2 * need
	git_walks.Lock()
	for {
		if walk := git_walks.entries[key]; walk != nil {
			git_walks.clock++
			walk.used = git_walks.clock
			if walk.complete || len(walk.hashes) >= need {
				git_walks.Unlock()
				return walk.hashes, nil
			}
			depth = max(depth, 2*len(walk.hashes))
		}
		walking := git_walks.walking[key]
		if walking == nil {
			break
		}
		git_walks.Unlock()
		select {
		case <-walking:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		git_walks.Lock()
	}
	done := make(chan struct{})
	git_walks.walking[key] = done
	git_walks.Unlock()
	defer func() {
		git_walks.Lock()
		delete(git_walks.walking, key)
		git_walks.Unlock()
		close(done)
	}()
	depth = max(min(depth, git_offset_maximum+git_list_maximum), need)

	var hashes []plumbing.Hash
	err := iter.ForEach(func(c *object.Commit) error {
		if len(hashes) >= depth {
			return storer.ErrStop
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		hashes = append(hashes, c.Hash)
		return nil
	})
	if err != nil {
		return nil, err
	}

	git_walks.Lock()
	defer git_walks.Unlock()
	if git_walks.entries[key] == nil && len(git_walks.entries) >= git_walk_entries {
		oldest := ""
		for name, walk := range git_walks.entries {
			if oldest == "" || walk.used < git_walks.entries[oldest].used {
				oldest = name
			}
		}
		delete(git_walks.entries, oldest)
	}
	git_walks.clock++
	git_walks.entries[key] = &git_walk{hashes: hashes, complete: len(hashes) < depth, used: git_walks.clock}
	return hashes, nil
}

// mochi.git.commit.get(entity, sha) -> dict: Get a single commit
func api_git_commit_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <entity: string>, <sha: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	sha, ok := sl.AsString(args[1])
	if !ok || sha == "" {
		return sl_error(fn, "invalid sha")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to read a commit")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	hash := plumbing.NewHash(sha)
	commit, err := repo.CommitObject(hash)
	if err != nil {
		return sl.None, nil
	}

	var parents []string
	for _, p := range commit.ParentHashes {
		parents = append(parents, p.String())
	}

	return sl_encode(map[string]any{
		"sha":       commit.Hash.String(),
		"message":   strings.TrimSpace(commit.Message),
		"author":    commit.Author.Name,
		"email":     commit.Author.Email,
		"date":      commit.Author.When.Unix(),
		"committer": commit.Committer.Name,
		"parents":   parents,
	}), nil
}

// mochi.git.commit.log(entity, ref, path, limit) -> list: Commits affecting a path
func api_git_commit_log(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	commits, _, found, err := git_commit_history(t, fn, args)
	if err != nil || !found {
		return sl.None, err
	}
	return sl_encode(commits), nil
}

// mochi.git.commit.history(entity, ref, path, limit) -> dict or None: The commits affecting a path, newest first, as {commits, partial}: partial when the walk stopped at git_walk_maximum commits, so older history was not searched. None for a ref not found.
func api_git_commit_history(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	commits, partial, found, err := git_commit_history(t, fn, args)
	if err != nil || !found {
		return sl.None, err
	}
	return sl_encode(map[string]any{"commits": commits, "partial": partial}), nil
}

// git_commit_history answers mochi.git.commit.log and history: the commits of
// ref affecting path, newest first, at most limit; whether the walk stopped at
// git_walk_maximum before it found them all; and false for a ref not found.
func git_commit_history(t *sl.Thread, fn *sl.Builtin, args sl.Tuple) ([]map[string]any, bool, bool, error) {
	failed := func(format string, values ...any) ([]map[string]any, bool, bool, error) {
		_, err := sl_error(fn, format, values...)
		return nil, false, false, err
	}
	if len(args) < 3 || len(args) > 4 {
		return failed("syntax: <entity: string>, <ref: string>, <path: string>, [limit: int]")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return failed("invalid entity")
	}

	ref, ok := sl.AsString(args[1])
	if !ok {
		ref = "HEAD"
	}

	path, ok := sl.AsString(args[2])
	if !ok {
		return failed("invalid path")
	}

	limit := 50
	if len(args) > 3 && args[3] != sl.None {
		limit, _ = sl.AsInt32(args[3])
	}
	offset := 0
	if err := git_page(&limit, &offset); err != nil {
		return failed("%v", err)
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return failed("no owner")
	}
	if app == nil {
		return failed("no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return failed("permission denied: repository read required to read the commit log")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return failed("failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return nil, false, false, nil // ref not found
	}

	tip, err := repo.CommitObject(*hash)
	if err != nil {
		return nil, false, false, nil // log not found
	}

	commits, partial, err := git_path_history(starlark_context(t), repo, tip, path, limit)
	if err != nil {
		return failed("failed to iterate commits: %v", err)
	}
	return commits, partial, true, nil
}

// git_path_history walks the history from tip for the commits affecting path,
// newest first, at most limit, and says whether it stopped at
// git_walk_maximum commits before finding them all: a path the history rarely
// or never touches is answered with what the newest commits hold, not read for
// in all of it.
func git_path_history(ctx context.Context, repo *git.Repository, tip *object.Commit, path string, limit int) ([]map[string]any, bool, error) {
	paths := git_path_walker(repo, path)
	iter := git_log_start(repo, tip, func(c *object.Commit) ([]plumbing.Hash, error) {
		_, parents, err := paths.touched(c)
		return parents, err
	})
	commits := []map[string]any{}
	visited := 0
	partial := false
	err := iter.ForEach(func(c *object.Commit) error {
		if len(commits) >= limit {
			return io.EOF
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		visited++
		if visited > git_walk_maximum {
			partial = true
			return io.EOF
		}
		touched, _, err := paths.touched(c)
		if err != nil {
			return err
		}
		if touched {
			commits = append(commits, map[string]any{
				"sha":     c.Hash.String(),
				"message": strings.TrimSpace(c.Message),
				"author":  c.Author.Name,
				"date":    c.Author.When.Unix(),
			})
		}
		return nil
	})
	if err != nil && err != io.EOF {
		return nil, false, err
	}
	return commits, partial, nil
}

// git_path_entry is what a tree holds at a path: the object and its mode, or
// nothing.
type git_path_entry struct {
	hash  plumbing.Hash
	mode  filemode.FileMode
	found bool
}

// git_paths answers which commits changed one path. Each commit is compared
// with its own parents, so a merge's side branch is not mistaken for a change,
// and only the trees along the path are read: a folder whose hash a commit
// shares with its parent is not opened. What it reads is remembered by hash
// for the rest of the walk, since most commits leave most folders as they
// were.
type git_paths struct {
	repo     *git.Repository
	segments []string
	trees    []map[plumbing.Hash]git_path_entry
	commits  map[plumbing.Hash]git_path_entry
}

// git_path_walker prepares a walk for path. An empty path is the whole tree,
// which every commit with a change of any kind touches. A directory is its
// own entries only: "src" is not "src2" or "src.txt".
func git_path_walker(repo *git.Repository, path string) *git_paths {
	var segments []string
	for _, segment := range strings.Split(strings.Trim(path, "/"), "/") {
		if segment != "" {
			segments = append(segments, segment)
		}
	}
	trees := make([]map[plumbing.Hash]git_path_entry, len(segments))
	for i := range trees {
		trees[i] = map[plumbing.Hash]git_path_entry{}
	}
	return &git_paths{repo: repo, segments: segments, trees: trees, commits: map[plumbing.Hash]git_path_entry{}}
}

// touched reports whether c changed the path, and the parents the path's
// history goes on through. A commit with no parent created the path if it
// holds it. One that left the path as a parent had it did not change it, and
// as in git log its history goes on through the first such parent only: what
// the others did to the path was not kept, so their commits are not its
// history. One that left the path unlike every parent changed it, and its
// history goes on through them all.
func (w *git_paths) touched(c *object.Commit) (bool, []plumbing.Hash, error) {
	entry, err := w.at(c.Hash, c.TreeHash)
	if err != nil {
		return false, nil, err
	}
	if len(c.ParentHashes) == 0 {
		return entry.found, nil, nil
	}
	for _, parent := range c.ParentHashes {
		previous, err := w.commit(parent)
		if err != nil {
			return false, nil, err
		}
		if previous == entry {
			return false, []plumbing.Hash{parent}, nil
		}
	}
	return true, c.ParentHashes, nil
}

// commit answers the entry at the path in the commit with this hash.
func (w *git_paths) commit(hash plumbing.Hash) (git_path_entry, error) {
	if entry, ok := w.commits[hash]; ok {
		return entry, nil
	}
	c, err := w.repo.CommitObject(hash)
	if err != nil {
		return git_path_entry{}, err
	}
	return w.at(hash, c.TreeHash)
}

// at answers the entry at the path in a commit's root tree.
func (w *git_paths) at(commit, root plumbing.Hash) (git_path_entry, error) {
	if entry, ok := w.commits[commit]; ok {
		return entry, nil
	}
	entry := git_path_entry{hash: root, mode: filemode.Dir, found: true}
	if len(w.segments) > 0 {
		var err error
		entry, err = w.lookup(0, root)
		if err != nil {
			return git_path_entry{}, err
		}
	}
	w.commits[commit] = entry
	return entry, nil
}

// lookup answers the entry for the path's segments from depth down, inside
// the tree with this hash.
func (w *git_paths) lookup(depth int, tree plumbing.Hash) (git_path_entry, error) {
	if entry, ok := w.trees[depth][tree]; ok {
		return entry, nil
	}
	t, err := w.repo.TreeObject(tree)
	if err != nil {
		return git_path_entry{}, err
	}
	var entry git_path_entry
	for _, e := range t.Entries {
		if e.Name != w.segments[depth] {
			continue
		}
		if depth == len(w.segments)-1 {
			entry = git_path_entry{hash: e.Hash, mode: e.Mode, found: true}
		} else if e.Mode == filemode.Dir {
			entry, err = w.lookup(depth+1, e.Hash)
			if err != nil {
				return git_path_entry{}, err
			}
		}
		break
	}
	w.trees[depth][tree] = entry
	return entry, nil
}

// mochi.git.commit.between(entity, base, head) -> list: Commits between refs
func api_git_commit_between(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	commits, _, found, err := git_commit_range(t, fn, args)
	if err != nil || !found {
		return sl.None, err
	}
	return sl_encode(commits), nil
}

// mochi.git.commit.range(entity, base, head) -> dict or None: The commits head reaches and base does not, oldest first, as {commits, partial}: partial when the list holds only the newest of them - past git_list_maximum, or past the commits the walk reads. None for a ref or commit not found.
func api_git_commit_range(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	commits, partial, found, err := git_commit_range(t, fn, args)
	if err != nil || !found {
		return sl.None, err
	}
	return sl_encode(map[string]any{"commits": commits, "partial": partial}), nil
}

// git_commit_range answers mochi.git.commit.between and range: the commits
// head reaches and base does not, oldest first; whether the list was cut
// short; and false for a ref or commit not found.
func git_commit_range(t *sl.Thread, fn *sl.Builtin, args sl.Tuple) ([]map[string]any, bool, bool, error) {
	failed := func(format string, values ...any) ([]map[string]any, bool, bool, error) {
		_, err := sl_error(fn, format, values...)
		return nil, false, false, err
	}
	if len(args) != 3 {
		return failed("syntax: <entity: string>, <base: string>, <head: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return failed("invalid entity")
	}

	base, ok := sl.AsString(args[1])
	if !ok || base == "" {
		return failed("invalid base")
	}

	head, ok := sl.AsString(args[2])
	if !ok || head == "" {
		return failed("invalid head")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return failed("no owner")
	}
	if app == nil {
		return failed("no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return failed("permission denied: repository read required to list commits")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return failed("failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	base_hash, err := git_resolve_ref(repo, base)
	if err != nil {
		return nil, false, false, nil // base ref not found
	}

	head_hash, err := git_resolve_ref(repo, head)
	if err != nil {
		return nil, false, false, nil // head ref not found
	}

	head_commit, err := repo.CommitObject(*head_hash)
	if err != nil {
		return nil, false, false, nil // head commit not found
	}

	base_commit, err := repo.CommitObject(*base_hash)
	if err != nil {
		return nil, false, false, nil // base commit not found
	}

	between, partial, err := git_between(starlark_context(t), repo, base_commit, head_commit)
	if err != nil {
		return failed("failed to list commits: %v", err)
	}

	// Oldest first.
	commits := make([]map[string]any, 0, len(between))
	for i := len(between) - 1; i >= 0; i-- {
		c := between[i]
		commits = append(commits, map[string]any{
			"sha":     c.Hash.String(),
			"message": strings.TrimSpace(c.Message),
			"author":  c.Author.Name,
			"date":    c.Author.When.Unix(),
		})
	}

	return commits, partial, true, nil
}

// Which side of a comparison reaches a commit.
const (
	git_from_head uint8 = 1
	git_from_base uint8 = 2
)

// git_between_slop is how many commits git_between walks past the point
// where everything left is base's, for a commit whose committer clock was
// set behind its parent's.
const git_between_slop = 5

// git_between_maximum is how many commits git_between walks, both sides
// together: git_offset_maximum each, as the two separate walks did.
var git_between_maximum = 2 * git_offset_maximum

// git_between lists the commits head reaches and base does not, newest first,
// at most git_list_maximum of them, and whether there are more: past that
// many, or past the git_between_maximum commits the walk reads. It reads the
// range and the history just past it rather than all of either (git_paint);
// a longer range is answered with its newest commits.
func git_between(ctx context.Context, repo *git.Repository, base, head *object.Commit) ([]*object.Commit, bool, error) {
	marks, order, loaded, cut, err := git_paint(ctx, repo.CommitObject, []*object.Commit{head}, []*object.Commit{base}, git_between_maximum)
	if err != nil {
		return nil, false, err
	}

	// A commit listed before base's walk reached it is base's after all.
	var commits []*object.Commit
	for _, hash := range order {
		if marks[hash] != git_from_head {
			continue
		}
		if len(commits) == git_list_maximum {
			return commits, true, nil
		}
		commits = append(commits, loaded[hash])
	}
	return commits, cut, nil
}

// git_paint walks the histories of heads and bases together, newest first,
// carrying each side's mark down to the parents, and stops once every commit
// still to visit is one bases reach. It answers each commit's marks, the
// commits it walked that only heads had reached when they were walked, in
// walk order - a mark can arrive later, so a caller reads the commit's mark
// again - and the commits it loaded. limit, when positive, ends the walk after
// that many commits, and cut says it did so with commits only heads reach
// still to visit. As in git's own walk, a commit whose clock was wrong by
// more than git_between_slop commits can leave bases' older history
// unwalked, and commits there are then taken for heads' alone. The other way
// round never happens: a mark travels only from a commit to its parents, so a
// commit is marked as bases' only when bases reach it.
func git_paint(ctx context.Context, load func(plumbing.Hash) (*object.Commit, error), heads, bases []*object.Commit, limit int) (marks map[plumbing.Hash]uint8, order []plumbing.Hash, loaded map[plumbing.Hash]*object.Commit, cut bool, err error) {
	marks = map[plumbing.Hash]uint8{}
	walked := map[plumbing.Hash]bool{}
	loaded = map[plumbing.Hash]*object.Commit{}
	queue := &git_commit_queue{}
	// How often each commit is queued, and how many queued entries are of
	// commits bases do not reach yet. The walk's end is tested after every
	// commit, and a scan of the queue for it made a fetch offering many haves
	// cost time quadratic in their number.
	queued := map[plumbing.Hash]int{}
	lacking := 0
	push := func(c *object.Commit) {
		heap.Push(queue, c)
		queued[c.Hash]++
		if marks[c.Hash]&git_from_base == 0 {
			lacking++
		}
	}
	set := func(hash plumbing.Hash, side uint8) {
		if side&git_from_base != 0 && marks[hash]&git_from_base == 0 {
			lacking -= queued[hash]
		}
		marks[hash] |= side
	}
	mark := func(c *object.Commit, side uint8) {
		if marks[c.Hash]&side == side {
			return
		}
		set(c.Hash, side)
		loaded[c.Hash] = c
		if !walked[c.Hash] {
			push(c)
			return
		}
		// Base reaches a commit already walked for head, a clock out of
		// order: its parents are loaded, so carry base's mark down through
		// them now rather than walking them again.
		if side&git_from_base == 0 {
			return
		}
		stack := []*object.Commit{c}
		for len(stack) > 0 {
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for _, hash := range top.ParentHashes {
				parent := loaded[hash]
				if parent == nil || marks[hash]&git_from_base != 0 {
					continue
				}
				set(hash, git_from_base)
				if walked[hash] {
					stack = append(stack, parent)
				} else {
					push(parent)
				}
			}
		}
	}
	for _, head := range heads {
		mark(head, git_from_head)
	}
	for _, base := range bases {
		mark(base, git_from_base)
	}

	slop := git_between_slop
	for visited := 0; queue.Len() > 0 && (limit <= 0 || visited < limit); {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, false, err
		}
		c := heap.Pop(queue).(*object.Commit)
		queued[c.Hash]--
		if marks[c.Hash]&git_from_base == 0 {
			lacking--
		}
		// Queued twice when the second side reached it before it was walked.
		if walked[c.Hash] {
			continue
		}
		walked[c.Hash] = true
		visited++
		side := marks[c.Hash]
		if side == git_from_head {
			order = append(order, c.Hash)
		}
		for _, hash := range c.ParentHashes {
			parent, ok := loaded[hash]
			if !ok {
				parent, err = load(hash)
				if err != nil {
					return nil, nil, nil, false, err
				}
			}
			mark(parent, side)
		}

		if lacking == 0 {
			slop--
			if slop == 0 {
				break
			}
		} else {
			slop = git_between_slop
		}
	}
	return marks, order, loaded, limit > 0 && queue.Len() > 0 && lacking > 0, nil
}

// git_commit_queue holds commits newest first by committer time, as git
// walks history.
type git_commit_queue []*object.Commit

func (q git_commit_queue) Len() int { return len(q) }
func (q git_commit_queue) Less(i, j int) bool {
	return q[i].Committer.When.After(q[j].Committer.When)
}
func (q git_commit_queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *git_commit_queue) Push(x any)   { *q = append(*q, x.(*object.Commit)) }
func (q *git_commit_queue) Pop() any {
	old := *q
	c := old[len(old)-1]
	*q = old[:len(old)-1]
	return c
}

// Marks of the merge base walk, as git names them in paint_down_to_common.
const (
	git_first  uint8 = 1 // reached from the first commit
	git_second uint8 = 2 // reached from the others
	git_stale  uint8 = 4 // below a commit both reach, so no best base lies there
)

// git_merge_bases answers the best common ancestors of one and other - those
// no other common ancestor reaches - newest first, as `git merge-base --all`
// does; empty when the histories never meet. It walks both histories newest
// first from the two commits and stops once every commit left to visit lies
// below a common one, so it reads the two branches and the history just under
// where they meet. go-git's MergeBase indexed every ancestor of one side
// first: the whole history, on every compare page and merge request check.
func git_merge_bases(ctx context.Context, load func(plumbing.Hash) (*object.Commit, error), one, other *object.Commit) ([]*object.Commit, error) {
	if one.Hash == other.Hash {
		return []*object.Commit{one}, nil
	}
	// One budget for the whole search, the redundancy walks below included.
	budget := git_merge_maximum
	_, found, err := git_merge_paint(ctx, load, one, []*object.Commit{other}, &budget)
	if err != nil {
		return nil, err
	}
	var bases []*object.Commit
	for _, hash := range found {
		c := one
		if hash == other.Hash {
			c = other
		} else if hash != one.Hash {
			if c, err = load(hash); err != nil {
				return nil, err
			}
		}
		bases = append(bases, c)
	}
	git_newest_first(bases)
	if len(bases) < 2 {
		return bases, nil
	}

	// Drop any base another one reaches, as git's remove_redundant does: a
	// walk down from each against the rest marks it second when one of them
	// reaches it, and marks first any of them it reaches itself. Only a clock
	// out of order finds such a base, one found before the base above it.
	redundant := make([]bool, len(bases))
	for i := range bases {
		if redundant[i] {
			continue
		}
		var others []*object.Commit
		var index []int
		for j := range bases {
			if j != i && !redundant[j] {
				others = append(others, bases[j])
				index = append(index, j)
			}
		}
		// Nothing left to compare it with: a walk against no others never
		// goes stale, and would read the whole history.
		if len(others) == 0 {
			continue
		}
		marks, _, err := git_merge_paint(ctx, load, bases[i], others, &budget)
		if errors.Is(err, error_git_walk_exceeded) {
			// Every caller reads the newest base, which the bases found
			// already hold: out of budget, they are answered unreduced.
			return bases, nil
		}
		if err != nil {
			return nil, err
		}
		if marks[bases[i].Hash]&git_second != 0 {
			redundant[i] = true
		}
		for k, c := range others {
			if marks[c.Hash]&git_first != 0 {
				redundant[index[k]] = true
			}
		}
	}
	kept := bases[:0]
	for i, c := range bases {
		if !redundant[i] {
			kept = append(kept, c)
		}
	}
	return kept, nil
}

// git_merge_paint is git's paint_down_to_common: one is marked first and
// others second, each mark carried down to the parents newest first; a commit
// both reach is found, and what lies below it marked stale. The walk ends
// once every commit waiting is stale. It answers every mark it set, and the
// commits found in the order they were found. A commit is held as its hash,
// time and parents only, and each commit the walk reads spends one of budget:
// with none left it gives up with error_git_walk_exceeded, as histories that
// never meet, or meet only far down, are otherwise read whole for each
// request.
func git_merge_paint(ctx context.Context, load func(plumbing.Hash) (*object.Commit, error), one *object.Commit, others []*object.Commit, budget *int) (map[plumbing.Hash]uint8, []plumbing.Hash, error) {
	marks := map[plumbing.Hash]uint8{}
	loaded := map[plumbing.Hash]*git_merge_node{}
	result := map[plumbing.Hash]bool{}
	var found []plumbing.Hash
	queue := &git_merge_queue{}
	// How often each commit waits in the queue, and how many waiting entries
	// are not stale, so the end is known without scanning the queue.
	queued := map[plumbing.Hash]int{}
	fresh := 0
	set := func(hash plumbing.Hash, side uint8) {
		if side&git_stale != 0 && marks[hash]&git_stale == 0 {
			fresh -= queued[hash]
		}
		marks[hash] |= side
	}
	node := func(c *object.Commit) *git_merge_node {
		n := &git_merge_node{hash: c.Hash, when: c.Committer.When.Unix(), parents: c.ParentHashes}
		loaded[c.Hash] = n
		return n
	}
	push := func(n *git_merge_node) {
		heap.Push(queue, git_merge_entry{node: n, order: queue.count})
		queue.count++
		queued[n.hash]++
		if marks[n.hash]&git_stale == 0 {
			fresh++
		}
	}
	set(one.Hash, git_first)
	push(node(one))
	for _, c := range others {
		set(c.Hash, git_second)
		push(node(c))
	}

	for fresh > 0 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		n := heap.Pop(queue).(git_merge_entry).node
		queued[n.hash]--
		side := marks[n.hash] & (git_first | git_second | git_stale)
		if side&git_stale == 0 {
			fresh--
		}
		if side == git_first|git_second {
			if !result[n.hash] {
				result[n.hash] = true
				found = append(found, n.hash)
			}
			side |= git_stale
		}
		for _, hash := range n.parents {
			if marks[hash]&side == side {
				continue
			}
			parent, ok := loaded[hash]
			if !ok {
				if *budget <= 0 {
					return nil, nil, error_git_walk_exceeded
				}
				*budget--
				c, err := load(hash)
				if err != nil {
					return nil, nil, err
				}
				parent = node(c)
			}
			set(hash, side)
			push(parent)
		}
	}
	return marks, found, nil
}

// git_merge_node is a commit as the merge base walk holds it: what it orders
// and follows the commit by, and no message, tree or signature. git's times
// are whole seconds.
type git_merge_node struct {
	hash    plumbing.Hash
	when    int64
	parents []plumbing.Hash
}

// git_walk_maximum bounds the commits a walk with no end of its own - a merge
// base search, a file's history - reads for one answer. A var so tests can
// shorten it.
var git_walk_maximum = 100000

// git_merge_maximum bounds the commits a merge base search reads - the compare
// page and the merge check - for anyone who may read the repository. At about
// 7 us a commit that is 3-3.5 s of one core for a search that reaches it, and a
// comparison git answers in under a second is not refused below it. A var so
// tests can shorten it.
var git_merge_maximum = 500000

// error_git_walk_exceeded is a merge base search that read git_walk_maximum
// commits without finding where two histories meet, or that they never do:
// answered to the reader in their language, not as a fault of the server.
var error_git_walk_exceeded = refuse(422, "errors.histories_too_long", nil)

// git_merge_queue holds the merge base walk's commits newest first by
// committer time, and commits of the same time in the order they were queued,
// as git's own queue does: which of two bases found in the same second comes
// first decides the tree a merge is made against.
type git_merge_queue struct {
	entries []git_merge_entry
	count   int
}

type git_merge_entry struct {
	node  *git_merge_node
	order int
}

func (q *git_merge_queue) Len() int { return len(q.entries) }
func (q *git_merge_queue) Less(i, j int) bool {
	a, b := q.entries[i], q.entries[j]
	if a.node.when != b.node.when {
		return a.node.when > b.node.when
	}
	return a.order < b.order
}
func (q *git_merge_queue) Swap(i, j int) { q.entries[i], q.entries[j] = q.entries[j], q.entries[i] }
func (q *git_merge_queue) Push(x any)    { q.entries = append(q.entries, x.(git_merge_entry)) }
func (q *git_merge_queue) Pop() any {
	last := q.entries[len(q.entries)-1]
	q.entries = q.entries[:len(q.entries)-1]
	return last
}

// git_newest_first orders commits by committer time, newest first, keeping
// the given order between commits of the same time.
func git_newest_first(commits []*object.Commit) {
	sort.SliceStable(commits, func(i, j int) bool {
		return commits[i].Committer.When.After(commits[j].Committer.When)
	})
}

// mochi.git.tree(entity, ref, path, after, limit) -> list or dict: List
// directory contents. With limit (or after) it answers one page,
// {"entries": [...], "more": bool, "next": string}: at most limit entries,
// git_list_maximum at most, in tree order, starting after the place after
// names in that order, as next gives it for the page's last entry. A file's
// place is its name, so the name of the last entry listed serves too, but
// after a directory's it lists the directory again.
// Without either it answers the whole list, refusing a directory of more than
// git_offset_maximum entries.
func api_git_tree(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var entity, after string
	var ref_value, path_value sl.Value = sl.None, sl.None
	limit := 0
	if err := sl.UnpackArgs("mochi.git.tree", args, kwargs, "entity", &entity, "ref?", &ref_value, "path?", &path_value, "after?", &after, "limit?", &limit); err != nil {
		return sl_error(fn, "syntax: <entity: string>, [ref: string], [path: string], [after: string], [limit: int]")
	}
	if !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}
	if limit < 0 {
		return sl_error(fn, "invalid limit")
	}
	paged := limit > 0 || after != ""
	if paged && (limit == 0 || limit > git_list_maximum) {
		limit = git_list_maximum
	}

	ref := "HEAD"
	if ref_value != sl.None {
		ref, _ = sl.AsString(ref_value)
	}

	path := ""
	if path_value != sl.None {
		path, _ = sl.AsString(path_value)
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to browse the tree")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl.None, nil // ref not found
	}

	commit, err := repo.CommitObject(*hash)
	if err != nil {
		return sl.None, nil // commit not found
	}

	// Each directory on the path, and the one listed, is read entry by entry
	// as stored: decoded whole, a directory of millions of entries cost
	// gigabytes on every request.
	directory := commit.TreeHash
	if path != "" {
		for _, part := range strings.Split(path, "/") {
			found := false
			err := git_tree_scan(repo.Storer, directory, func(entry object.TreeEntry) bool {
				if entry.Name != part {
					return true
				}
				found = entry.Mode == filemode.Dir
				directory = entry.Hash
				return false
			})
			if errors.Is(err, error_git_tree_large) {
				return sl_error(fn, "%v", err)
			}
			if err != nil || !found {
				return sl.None, nil // path not found
			}
		}
	}

	capacity := git_offset_maximum
	if paged {
		capacity = min(limit, git_offset_maximum)
	}
	// The page starts after the entry after names, by its place in git's
	// order (git_tree_order, as next answers it) or by its name, where the
	// tree stores it. Were it gone meanwhile, the page starts at the first
	// entry git orders after that place: started after a name, a removed
	// file's cursor passed every entry git orders between "name" and
	// "name/", README.md after README. Until the entry is met, the entries
	// git orders after it are kept aside for that, so a tree stored out of
	// git's order before pushes were checked (git_tree_valid) pages through
	// whole, not round and round.
	var listed, ordered []object.TreeEntry
	found := after == ""
	more := false
	err = git_tree_scan(repo.Storer, directory, func(entry object.TreeEntry) bool {
		if !found {
			order := git_tree_order(entry)
			if order == after || entry.Name == after {
				found = true
			} else if order > after && len(ordered) <= capacity {
				ordered = append(ordered, entry)
			}
			return true
		}
		if len(listed) == capacity {
			more = true
			return false
		}
		listed = append(listed, entry)
		return true
	})
	if errors.Is(err, error_git_tree_large) {
		return sl_error(fn, "%v", err)
	}
	if err != nil {
		return sl.None, nil // tree not found
	}
	if !found {
		listed = ordered
		if len(listed) > capacity {
			listed = listed[:capacity]
			more = true
		}
	}

	entries := []map[string]any{}
	next := ""
	for _, entry := range listed {
		entry_type := "file"
		if entry.Mode == filemode.Dir {
			entry_type = "dir"
		} else if entry.Mode == filemode.Submodule {
			entry_type = "submodule"
		} else if entry.Mode == filemode.Symlink {
			entry_type = "symlink"
		}

		e := map[string]any{
			"name": entry.Name,
			"type": entry_type,
			"sha":  entry.Hash.String(),
			"mode": fmt.Sprintf("%o", entry.Mode),
		}

		// The size from the store's entry header: reading the blob to learn
		// it inflated every small or delta-stored file in the folder.
		if entry_type == "file" {
			if size, err := repo.Storer.EncodedObjectSize(entry.Hash); err == nil {
				e["size"] = size
			}
		}

		entries = append(entries, e)
		next = git_tree_order(entry)
	}

	// Deliberately unsorted: the consumer sorts user-facing strings (the web
	// re-sorts with naturalCompare). Entries arrive in git's own tree order.
	if paged {
		return sl_encode(map[string]any{"entries": entries, "more": more, "next": next}), nil
	}
	if more {
		return sl_error(fn, "the directory holds more than %d entries: list it in pages", git_offset_maximum)
	}
	return sl_encode(entries), nil
}

// git_tree_maximum is the largest directory a listing reads. A listing reads
// the whole of one, entry by entry, for each page, so this bounds a request's
// time; a directory of entries of ordinary names this size holds some 300,000.
// A var so tests can shorten it.
var git_tree_maximum int64 = 16 << 20 // 16MB

// error_git_tree_large is a directory over git_tree_maximum.
var error_git_tree_large = errors.New("the directory is over the size a listing reads")

// git_tree_scan reads the tree hash entry by entry as it is stored, calling
// each with every entry, its mode as go-git gives it, until each answers false.
// A tree over git_tree_maximum is refused before a byte of it is read.
func git_tree_scan(store storer.EncodedObjectStorer, hash plumbing.Hash, each func(object.TreeEntry) bool) error {
	size, err := store.EncodedObjectSize(hash)
	if err != nil {
		return err
	}
	if size > git_tree_maximum {
		return error_git_tree_large
	}
	stored, err := store.EncodedObject(plumbing.TreeObject, hash)
	if err != nil {
		return err
	}
	return git_tree_parse(stored, func(mode filemode.FileMode, name string, hash plumbing.Hash) bool {
		return each(object.TreeEntry{Name: name, Mode: git_tree_mode(mode), Hash: hash})
	})
}

// git_commit_file answers the file at path in commit, as go-git's commit.File
// does, but read entry by entry as stored and taking a name git takes
// (git_name_valid): commit.File refuses a path holding a control character
// (pathutil.ValidTreePath), so a file such as the Finder's "Icon\r" was listed
// and could not be read.
func git_commit_file(store storer.EncodedObjectStorer, commit *object.Commit, path string) (*object.File, error) {
	directory := commit.TreeHash
	parts := strings.Split(path, "/")
	var found object.TreeEntry
	for i, part := range parts {
		stored, err := store.EncodedObject(plumbing.TreeObject, directory)
		if err != nil {
			return nil, err
		}
		held := false
		err = git_tree_parse(stored, func(mode filemode.FileMode, name string, hash plumbing.Hash) bool {
			if name != part {
				return true
			}
			found, held = object.TreeEntry{Name: name, Mode: git_tree_mode(mode), Hash: hash}, true
			return false
		})
		if err != nil {
			return nil, err
		}
		if !held || (i < len(parts)-1 && found.Mode != filemode.Dir) {
			return nil, object.ErrFileNotFound
		}
		directory = found.Hash
	}
	if !found.Mode.IsFile() {
		return nil, object.ErrFileNotFound
	}
	blob, err := object.GetBlob(store, found.Hash)
	if err != nil {
		return nil, err
	}
	return object.NewFile(path, found.Mode, blob), nil
}

// git_tree_mode is the mode go-git's decoder gives an entry stored with mode:
// the kind its type bits name.
func git_tree_mode(mode filemode.FileMode) filemode.FileMode {
	switch mode & 0o170000 {
	case 0o040000:
		return filemode.Dir
	case 0o100000:
		if mode&0o111 != 0 {
			return filemode.Executable
		}
		return filemode.Regular
	case 0o120000:
		return filemode.Symlink
	}
	return filemode.Submodule
}

// git_tree_order is an entry's place in git's order of a tree: its name, a
// directory's with a "/" after it.
func git_tree_order(entry object.TreeEntry) string {
	if entry.Mode == filemode.Dir {
		return entry.Name + "/"
	}
	return entry.Name
}

// error_git_tree_malformed is a stored tree that is not a list of entries.
var error_git_tree_malformed = errors.New("malformed tree")

// git_tree_parse reads a stored tree's entries in order, each mode as it is
// written, calling each until it answers false, without holding the tree.
func git_tree_parse(stored plumbing.EncodedObject, each func(mode filemode.FileMode, name string, hash plumbing.Hash) bool) error {
	reader, err := stored.Reader()
	if err != nil {
		return err
	}
	defer reader.Close()
	buffered := bufio.NewReader(reader)
	for {
		mode, err := buffered.ReadString(' ')
		if err == io.EOF && mode == "" {
			return nil
		}
		if err != nil {
			return error_git_tree_malformed
		}
		value, err := strconv.ParseUint(mode[:len(mode)-1], 8, 32)
		if err != nil {
			return error_git_tree_malformed
		}
		name, err := buffered.ReadString(0)
		if err != nil {
			return error_git_tree_malformed
		}
		var hash plumbing.Hash
		if _, err := io.ReadFull(buffered, hash[:]); err != nil {
			return error_git_tree_malformed
		}
		if !each(filemode.FileMode(value), name[:len(name)-1], hash) {
			return nil
		}
	}
}

// mochi.git.blob.content(entity, ref, path) -> string: Get file contents
func api_git_blob_content(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <entity: string>, <ref: string>, <path: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	ref, ok := sl.AsString(args[1])
	if !ok {
		ref = "HEAD"
	}

	path, ok := sl.AsString(args[2])
	if !ok || path == "" {
		return sl_error(fn, "invalid path")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to read file content")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)
	git_bind(repo.Storer, starlark_context(t))

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl.None, nil // ref not found
	}

	commit, err := repo.CommitObject(*hash)
	if err != nil {
		return sl.None, nil // commit not found
	}

	file, err := git_commit_file(repo.Storer, commit, path)
	if err != nil {
		return sl.None, nil // file not found
	}

	// The size is the tree entry's, so this refuses before a byte of the blob
	// is read. blob.get answers the size, so a caller can learn a file is too
	// large without asking for it.
	if file.Size > git_read_maximum {
		return sl_error(fn, "file is %d bytes, over the %d limit", file.Size, git_read_maximum)
	}

	content, err := file.Contents()
	if err != nil {
		return sl_error(fn, "failed to read file: %v", err)
	}

	return sl.String(content), nil
}

// mochi.git.blob.get(entity, ref, path) -> dict: Get file metadata
func api_git_blob_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <entity: string>, <ref: string>, <path: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	ref, ok := sl.AsString(args[1])
	if !ok {
		ref = "HEAD"
	}

	path, ok := sl.AsString(args[2])
	if !ok || path == "" {
		return sl_error(fn, "invalid path")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to read a file")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)
	git_bind(repo.Storer, starlark_context(t))

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl.None, nil // ref not found
	}

	commit, err := repo.CommitObject(*hash)
	if err != nil {
		return sl.None, nil // commit not found
	}

	file, err := git_commit_file(repo.Storer, commit, path)
	if err != nil {
		return sl.None, nil // file not found
	}

	// Check if binary by looking for null bytes in first 8KB
	reader, err := file.Reader()
	if err != nil {
		return sl_error(fn, "failed to read file: %v", err)
	}
	defer reader.Close()

	// Through the store's stream (git_held_maximum): the first 8 KB is read,
	// not the file.
	buf := make([]byte, 8192)
	n, _ := io.ReadFull(reader, buf)
	binary := false
	for i := 0; i < n; i++ {
		if buf[i] == 0 {
			binary = true
			break
		}
	}

	return sl_encode(map[string]any{
		"sha":    file.Hash.String(),
		"size":   file.Size,
		"binary": binary,
	}), nil
}

// mochi.git.blob.write(entity, ref, path, [stream]) -> int or None: Stream a file's bytes, as the repository holds them, to the action's HTTP response (default) or to a Stream, answering the bytes written, or None where the ref or the file is not there and nothing was written. Of any size and any encoding: the caller sets its Content-Type and Content-Disposition first, as for mochi.git.archive
func api_git_blob_write(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 3 || len(args) > 4 {
		return sl_error(fn, "syntax: <entity: string>, <ref: string>, <path: string>, [stream: Stream]")
	}
	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}
	ref, ok := sl.AsString(args[1])
	if !ok || ref == "" {
		ref = "HEAD"
	}
	path, ok := sl.AsString(args[2])
	if !ok || path == "" {
		return sl_error(fn, "invalid path")
	}
	var stream *Stream
	if len(args) > 3 && args[3] != sl.None {
		if stream, ok = args[3].(*Stream); !ok {
			return sl_error(fn, "invalid stream")
		}
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}
	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to download a file")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)
	git_bind(repo.Storer, starlark_context(t))
	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl.None, nil
	}
	commit, err := repo.CommitObject(*hash)
	if err != nil {
		return sl.None, nil
	}
	file, err := git_commit_file(repo.Storer, commit, path)
	if err != nil {
		return sl.None, nil
	}
	reader, err := file.Reader()
	if err != nil {
		return sl_error(fn, "failed to read file: %v", err)
	}
	defer reader.Close()

	var dest io.Writer
	var destination *stream_destination
	var served *Action
	if stream != nil {
		// As mochi.git.archive: a transfer ending with its call, reset if it
		// fails so the far end cannot take part of the file for the whole.
		defer stream.close_write()
		stop := stream_bound(t, stream)
		defer stop()
		destination = &stream_destination{writer: stream.writer}
		dest = destination
	} else {
		action, ok := t.Local("action").(*Action)
		if !ok || action == nil {
			return sl_error(fn, "called from non-action and no stream provided")
		}
		starlark_serving_set(t, action.web.Writer)
		if !action.web.Writer.Written() {
			action.web.Status(http.StatusOK)
		}
		dest = action.web.Writer
		served = action
	}
	written, err := io.Copy(dest, reader)
	if err != nil && stream != nil {
		if destination.failed != nil {
			stream.abandoned = true
		}
		stream.reset()
	}
	if err != nil && served != nil {
		// As mochi.git.archive: the response is aborted (web_action_written),
		// so a client cannot take part of the file, ended as any whole
		// response ends, for the whole.
		served.broken.Store(true)
	}
	if err != nil && !is_client_disconnect(err) {
		return sl_error(fn, "failed to write file: %v", err)
	}
	return sl.MakeInt64(written), nil
}

// git_changes lists what changed from base to head, renames paired, limited
// to path when it is not empty. A nil base is the empty tree, so every file in
// head is added. The tree walk stops when ctx is cancelled. Renames are paired
// after the walk rather than by its own option so that their cost can be
// checked before go-git starts on them.
func git_changes(ctx context.Context, repo *git.Repository, base, head *object.Tree, path string) (object.Changes, error) {
	changes, err := git_diff_trees(ctx, repo.Storer, base, head)
	if err != nil {
		return nil, err
	}
	changes, err = git_renames(repo, changes)
	if err != nil {
		return nil, err
	}
	if path == "" {
		return changes, nil
	}

	// After pairing, so a file moved into or out of path is reported as the
	// rename it is rather than as an addition or a deletion.
	var within object.Changes
	for _, change := range changes {
		if git_within(change.From.Name, path) || git_within(change.To.Name, path) {
			within = append(within, change)
		}
	}
	return within, nil
}

// git_diff_trees is go-git's tree diff (object.DiffTreeWithOptions without
// options) over git_noder in place of go-git's own node, which lists a
// directory with its tree walker: that walker ends, with no error, at a
// subdirectory it cannot read, so a diff past a damaged or missing directory
// came back short. A nil tree is the empty tree.
func git_diff_trees(ctx context.Context, store storer.EncodedObjectStorer, base, head *object.Tree) (object.Changes, error) {
	equal := func(one, other noder.Hasher) bool { return bytes.Equal(one.Hash(), other.Hash()) }
	found, err := merkletrie.DiffTreeContext(ctx, git_noder_root(store, base), git_noder_root(store, head), equal)
	if errors.Is(err, merkletrie.ErrCanceled) {
		return nil, object.ErrCanceled
	}
	if err != nil {
		return nil, err
	}
	changes := make(object.Changes, len(found))
	for i, change := range found {
		from, err := git_change_entry(change.From)
		if err != nil {
			return nil, err
		}
		to, err := git_change_entry(change.To)
		if err != nil {
			return nil, err
		}
		changes[i] = &object.Change{From: from, To: to}
	}
	return changes, nil
}

// git_change_entry is the side of a change a diff path names: the entry, the
// tree holding it and its whole path. A nil path is no entry.
//
// The entry's own name holding a control character, which git takes
// (git_name_valid), is set aside for "_": go-git reads a side's content
// through Tree.TreeEntryFile (Change.Files, under Patch and the rename
// scores), which refuses such a name, while a patch and Mochi's reports name
// the side by its whole path, kept as it is.
func git_change_entry(path noder.Path) (object.ChangeEntry, error) {
	if path == nil {
		return object.ChangeEntry{}, nil
	}
	node, ok := path.Last().(*git_noder)
	if !ok {
		return object.ChangeEntry{}, fmt.Errorf("%q is not a tree entry", path.String())
	}
	name := node.name
	if strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		name = "_"
	}
	return object.ChangeEntry{
		Name:      path.String(),
		Tree:      node.parent,
		TreeEntry: object.TreeEntry{Name: name, Mode: node.mode, Hash: node.hash},
	}, nil
}

// git_noder is a tree entry as go-git's merkletrie compares it, the same as
// go-git's own node except in how a directory is listed: its tree is read by
// hash, and one that cannot be read is an error. A name git_name_valid
// refuses is refused here too; one holding a control character, which go-git's
// walker refuses, is taken, as git takes it.
type git_noder struct {
	store    storer.EncodedObjectStorer
	parent   *object.Tree // the tree holding the entry, and for the root the root itself
	path     string
	name     string
	mode     filemode.FileMode
	hash     plumbing.Hash
	root     bool
	children []noder.Noder
}

// git_noder_root is the node of a whole tree, an empty one for nil.
func git_noder_root(store storer.EncodedObjectStorer, tree *object.Tree) noder.Noder {
	if tree == nil {
		return &git_noder{store: store}
	}
	return &git_noder{store: store, parent: tree, mode: filemode.Dir, hash: tree.Hash, root: true}
}

// Hash is the entry's hash and mode, a deprecated file mode read as a
// regular file, so a changed mode is a changed entry.
func (n *git_noder) Hash() []byte {
	mode := n.mode
	if mode == filemode.Deprecated {
		mode = filemode.Regular
	}
	return append(n.hash[:], mode.Bytes()...)
}

func (n *git_noder) String() string { return "git_noder <" + n.path + ">" }
func (n *git_noder) Name() string   { return n.name }
func (n *git_noder) IsDir() bool    { return n.mode == filemode.Dir }
func (n *git_noder) Skip() bool     { return false }

// Children lists a directory's entries, reading its tree the first time.
func (n *git_noder) Children() ([]noder.Noder, error) {
	if n.mode != filemode.Dir {
		return noder.NoChildren, nil
	}
	if n.children != nil {
		return n.children, nil
	}
	tree := n.parent
	if !n.root {
		var err error
		tree, err = object.GetTree(n.store, n.hash)
		if err != nil {
			return nil, fmt.Errorf("directory %q (%s) cannot be read: %w", n.path, n.hash, err)
		}
	}
	children := make([]noder.Noder, 0, len(tree.Entries))
	for _, entry := range tree.Entries {
		path := entry.Name
		if n.path != "" {
			path = n.path + "/" + entry.Name
		}
		if !git_name_valid(entry.Name) {
			return nil, fmt.Errorf("%q is not a valid tree entry name", path)
		}
		children = append(children, &git_noder{store: n.store, parent: tree, path: path, name: entry.Name, mode: entry.Mode, hash: entry.Hash})
	}
	n.children = children
	return children, nil
}

func (n *git_noder) NumChildren() (int, error) {
	children, err := n.Children()
	return len(children), err
}

// git_within reports whether name is path or lies under it, on whole
// segments: "src" holds "src/a.go" but not "srcfoo/a.go".
func git_within(name, path string) bool {
	return name == path || strings.HasPrefix(name, path+"/")
}

// git_renames pairs the deletions and additions in changes that are one file
// moved, under git_rename_maximum, git_pairs_maximum and
// git_similarity_maximum: identical files by hash, then files edited as well
// as moved by content.
func git_renames(repo *git.Repository, changes object.Changes) (object.Changes, error) {
	added := 0
	deleted := 0
	for _, change := range changes {
		action, err := change.Action()
		if err != nil {
			return nil, err
		}
		switch action {
		case merkletrie.Insert:
			added++
		case merkletrie.Delete:
			deleted++
		}
	}
	if added == 0 || deleted == 0 || added > git_rename_maximum || deleted > git_rename_maximum {
		return changes, nil
	}
	changes, err := object.DetectRenames(changes, &object.DiffTreeOptions{DetectRenames: true, OnlyExactRenames: true})
	if err != nil {
		return nil, err
	}

	// What is left unpaired is compared by content, apart from what go-git
	// would skip (anything not a regular file) and files too large to compare,
	// which it would read whole for every pair. The sizes come from the object
	// headers.
	var kept, candidates object.Changes
	added = 0
	deleted = 0
	var total int64
	for _, change := range changes {
		action, err := change.Action()
		if err != nil {
			return nil, err
		}
		entry := change.To
		if action == merkletrie.Delete {
			entry = change.From
		}
		if action == merkletrie.Modify || entry.TreeEntry.Mode != filemode.Regular {
			kept = append(kept, change)
			continue
		}
		size, err := repo.Storer.EncodedObjectSize(entry.TreeEntry.Hash)
		if err != nil {
			return nil, err
		}
		if size > git_compare_maximum {
			kept = append(kept, change)
			continue
		}
		candidates = append(candidates, change)
		if action == merkletrie.Insert {
			added++
			total += size
		} else {
			deleted++
		}
	}
	if added == 0 || deleted == 0 || added*deleted > git_pairs_maximum || int64(deleted)*total > git_similarity_maximum {
		return changes, nil
	}
	candidates, err = object.DetectRenames(candidates, &object.DiffTreeOptions{DetectRenames: true, RenameScore: object.DefaultDiffTreeOptions.RenameScore})
	if err != nil {
		return nil, err
	}
	changes = append(kept, candidates...)
	sort.Sort(changes)
	return changes, nil
}

// git_status answers how a change is reported: name is the new path, or the
// old one for a deletion; previous is the old path of a rename and otherwise
// empty. A side that is not a file - absent, or a submodule - has no path, as
// in the rendered patch, and a change with neither has no status.
func git_status(change *object.Change) (name, previous, status string) {
	from := ""
	if change.From.TreeEntry.Mode.IsFile() {
		from = change.From.Name
	}
	to := ""
	if change.To.TreeEntry.Mode.IsFile() {
		to = change.To.Name
	}
	switch {
	case from == "" && to == "":
		return "", "", ""
	case from == "":
		return to, "", "added"
	case to == "":
		return from, "", "deleted"
	case from != to:
		return to, from, "renamed"
	}
	return to, "", "modified"
}

// git_identical reports a file moved without an edit. It has nothing to
// compare, whatever its size, so it is rendered from its paths alone rather
// than having both sides read.
func git_identical(change *object.Change) bool {
	return change.From.TreeEntry.Mode.IsFile() && change.From.TreeEntry.Mode == change.To.TreeEntry.Mode && change.From.TreeEntry.Hash == change.To.TreeEntry.Hash
}

// git_comparable answers whether both sides of a change are small enough to
// diff. An absent side (an add or a delete) has no size to check.
func git_comparable(change *object.Change) (bool, error) {
	from, to, err := change.Files()
	if err != nil {
		return false, err
	}
	if from != nil && from.Size > git_compare_maximum {
		return false, nil
	}
	if to != nil && to.Size > git_compare_maximum {
		return false, nil
	}
	return true, nil
}

// git_patch renders a diff one change at a time, under the caps: a file over
// git_compare_maximum on either side is listed with a note instead of
// compared, at most git_changes_maximum files are rendered, the text stops at
// git_patch_maximum, and the call's context is checked between files so a
// cancelled call stops at the next file rather than running to the end. Each
// note is a line the unified format has no meaning for, so a parser walks past
// it and the reader sees why the file has no hunks.
func git_patch(ctx context.Context, changes object.Changes) (string, error) {
	var out strings.Builder
	for i, change := range changes {
		if i >= git_changes_maximum || out.Len() >= git_patch_maximum || ctx.Err() != nil {
			fmt.Fprintf(&out, "# diff truncated: %d more files\n", len(changes)-i)
			break
		}
		// Paths quoted as git quotes them (unified.Quote): a name holding a
		// newline spelled further header lines, hunks or notes.
		name, previous, status := git_status(change)
		renamed := func() {
			fmt.Fprintf(&out, "diff --git %s %s\nrename from %s\nrename to %s\n",
				unified.Quote("a/"+previous), unified.Quote("b/"+name), unified.Quote(previous), unified.Quote(name))
		}
		if git_identical(change) {
			renamed()
			continue
		}
		ok, err := git_comparable(change)
		if err != nil {
			return "", err
		}
		if !ok {
			if status == "renamed" {
				renamed()
			} else {
				fmt.Fprintf(&out, "diff --git %s %s\n", unified.Quote("a/"+name), unified.Quote("b/"+name))
			}
			fmt.Fprintf(&out, "# not compared: over the %d byte limit\n", git_compare_maximum)
			continue
		}
		patch, err := object.Changes{change}.Patch()
		if err != nil {
			return "", err
		}
		// The text patch.String() writes, from a copy of go-git's encoder that
		// splits lines without a regular expression.
		if err := unified.NewUnifiedEncoder(&out, unified.DefaultContextLines).Encode(patch); err != nil {
			return "", err
		}
	}
	return out.String(), nil
}

// git_diff_changes answers what mochi.git.diff and mochi.git.diff.stats
// report: the arguments checked, the caller's read access checked, and the
// changes from base to head. A base of None or "" is the empty tree, for a
// first commit, which has no parent.
func git_diff_changes(t *sl.Thread, fn *sl.Builtin, args sl.Tuple) (object.Changes, *git.Repository, error) {
	failure := func(format string, values ...any) (object.Changes, *git.Repository, error) {
		_, err := sl_error(fn, format, values...)
		return nil, nil, err
	}

	if len(args) < 3 || len(args) > 4 {
		return failure("syntax: <entity: string>, <base: string or None>, <head: string>, [path: string]")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return failure("invalid entity")
	}

	base := ""
	if args[1] != sl.None {
		base, ok = sl.AsString(args[1])
		if !ok {
			return failure("invalid base")
		}
	}

	head, ok := sl.AsString(args[2])
	if !ok || head == "" {
		return failure("invalid head")
	}

	path := ""
	if len(args) > 3 && args[3] != sl.None {
		path, ok = sl.AsString(args[3])
		if !ok {
			return failure("invalid path")
		}
	}
	path = strings.Trim(path, "/")

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return failure("no owner")
	}
	if app == nil {
		return failure("no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return failure("permission denied: repository read required to diff")
	}

	// The changes read their blobs through the repository after this
	// returns, so once it is open the caller closes it, error or not.
	repo, err := git_open(owner, app, entity)
	if err != nil {
		return failure("failed to open repository: %v", err)
	}
	failure = func(format string, values ...any) (object.Changes, *git.Repository, error) {
		_, err := sl_error(fn, format, values...)
		return nil, repo, err
	}

	var base_tree *object.Tree
	if base != "" {
		base_hash, err := git_resolve_ref(repo, base)
		if err != nil {
			return failure("failed to resolve base: %v", err)
		}
		base_commit, err := repo.CommitObject(*base_hash)
		if err != nil {
			return failure("failed to get base commit: %v", err)
		}
		base_tree, err = base_commit.Tree()
		if err != nil {
			return failure("failed to get base tree: %v", err)
		}
	}

	head_hash, err := git_resolve_ref(repo, head)
	if err != nil {
		return failure("failed to resolve head: %v", err)
	}

	head_commit, err := repo.CommitObject(*head_hash)
	if err != nil {
		return failure("failed to get head commit: %v", err)
	}

	head_tree, err := head_commit.Tree()
	if err != nil {
		return failure("failed to get head tree: %v", err)
	}

	changes, err := git_changes(starlark_context(t), repo, base_tree, head_tree, path)
	if err != nil {
		return failure("failed to compute diff: %v", err)
	}
	return changes, repo, nil
}

// mochi.git.diff(entity, base, head, [path]) -> string: Get unified diff, base None for the empty tree, limited to a file or folder
func api_git_diff(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	changes, repo, err := git_diff_changes(t, fn, args)
	if repo != nil {
		defer git_close(repo.Storer)
	}
	if err != nil {
		return sl.None, err
	}

	patch, err := git_patch(starlark_context(t), changes)
	if err != nil {
		return sl_error(fn, "failed to generate patch: %v", err)
	}

	return sl.String(patch), nil
}

// mochi.git.diff.stats(entity, base, head, [path]) -> dict: Get diff statistics, base None for the empty tree, limited to a file or folder
func api_git_diff_stats(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// A call cancelled during the tree walk has compared nothing.
	truncated := false
	changes, repo, err := git_diff_changes(t, fn, args)
	if repo != nil {
		defer git_close(repo.Storer)
	}
	if errors.Is(err, object.ErrCanceled) {
		truncated = true
	} else if err != nil {
		return sl.None, err
	}

	// One file at a time under the same caps as git_patch: the counts need the
	// diff computed, which is the expensive part, but not the text rendered.
	// A file too large to compare is listed as skipped with no counts.
	ctx := starlark_context(t)
	var files []map[string]any
	additions := 0
	deletions := 0
	for i, change := range changes {
		if i >= git_changes_maximum || ctx.Err() != nil {
			truncated = true
			break
		}
		name, previous, status := git_status(change)
		if status == "" {
			// A submodule, which the patch does not render either.
			continue
		}
		file := map[string]any{
			"name":      name,
			"previous":  previous,
			"status":    status,
			"additions": 0,
			"deletions": 0,
			"skipped":   false,
		}
		files = append(files, file)
		if git_identical(change) {
			continue
		}
		ok, err := git_comparable(change)
		if err != nil {
			return sl_error(fn, "failed to compute diff: %v", err)
		}
		if !ok {
			file["skipped"] = true
			continue
		}
		patch, err := object.Changes{change}.Patch()
		if err != nil {
			return sl_error(fn, "failed to generate patch: %v", err)
		}
		// A binary file has no stats, so it is listed with no counts.
		added := 0
		removed := 0
		for _, stat := range patch.Stats() {
			added += stat.Addition
			removed += stat.Deletion
		}
		file["additions"] = added
		file["deletions"] = removed
		additions += added
		deletions += removed
	}

	return sl_encode(map[string]any{
		"files":     files,
		"additions": additions,
		"deletions": deletions,
		"truncated": truncated,
	}), nil
}

// mochi.git.merge.base(entity, ref1, ref2) -> string: Find common ancestor
func api_git_merge_base(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <entity: string>, <ref1: string>, <ref2: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	ref1, ok := sl.AsString(args[1])
	if !ok || ref1 == "" {
		return sl_error(fn, "invalid ref1")
	}

	ref2, ok := sl.AsString(args[2])
	if !ok || ref2 == "" {
		return sl_error(fn, "invalid ref2")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to find the merge base")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	hash1, err := git_resolve_ref(repo, ref1)
	if err != nil {
		return sl_error(fn, "failed to resolve ref1: %v", err)
	}

	hash2, err := git_resolve_ref(repo, ref2)
	if err != nil {
		return sl_error(fn, "failed to resolve ref2: %v", err)
	}

	commit1, err := repo.CommitObject(*hash1)
	if err != nil {
		return sl_error(fn, "failed to get commit1: %v", err)
	}

	commit2, err := repo.CommitObject(*hash2)
	if err != nil {
		return sl_error(fn, "failed to get commit2: %v", err)
	}

	bases, err := git_merge_bases(starlark_context(t), repo.CommitObject, commit1, commit2)
	if err != nil {
		return sl_error(fn, "failed to find merge base: %v", err)
	}

	if len(bases) == 0 {
		return sl.None, nil
	}

	return sl.String(bases[0].Hash.String()), nil
}

// mochi.git.merge.check(entity, source, target) -> dict: Check whether source merges cleanly into target. Answers {"mergeable", "can_merge", "conflicts": [paths], "base", "ahead", "behind", "partial"}, or, where the two share no history, {"mergeable": false, "can_merge": false, "conflicts": [], "error": "errors.no_common_ancestor"}, the key mochi.git.merge.perform refuses with
func api_git_merge_check(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <entity: string>, <source: string>, <target: string>")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	source, ok := sl.AsString(args[1])
	if !ok || source == "" {
		return sl_error(fn, "invalid source")
	}

	target, ok := sl.AsString(args[2])
	if !ok || target == "" {
		return sl_error(fn, "invalid target")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to check merge")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	source_hash, err := git_resolve_ref(repo, source)
	if err != nil {
		return sl_error(fn, "failed to resolve source: %v", err)
	}

	target_hash, err := git_resolve_ref(repo, target)
	if err != nil {
		return sl_error(fn, "failed to resolve target: %v", err)
	}

	source_commit, err := repo.CommitObject(*source_hash)
	if err != nil {
		return sl_error(fn, "failed to get source commit: %v", err)
	}

	target_commit, err := repo.CommitObject(*target_hash)
	if err != nil {
		return sl_error(fn, "failed to get target commit: %v", err)
	}

	// Find merge base
	bases, err := git_merge_bases(starlark_context(t), repo.CommitObject, source_commit, target_commit)
	if err != nil {
		return sl_error(fn, "failed to find merge base: %v", err)
	}
	if len(bases) == 0 {
		return sl_encode(map[string]any{
			"mergeable": false,
			"can_merge": false,
			"conflicts": []string{},
			"error":     git_unrelated,
		}), nil
	}
	ctx := starlark_context(t)

	// What each side holds that the other does not, counted by reachability:
	// the commits newer than the base are not that once a side has merged the
	// other in after doing its own work.
	ahead, ahead_cut, err := git_merge_count(ctx, repo, source_commit, target_commit)
	if err != nil {
		return sl_error(fn, "failed to count the source's commits: %v", err)
	}
	behind, behind_cut, err := git_merge_count(ctx, repo, target_commit, source_commit)
	if err != nil {
		return sl_error(fn, "failed to count the target's commits: %v", err)
	}

	source_changes, err := git_merge_changes(ctx, repo.Storer, bases[0].TreeHash, source_commit.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to diff base to source: %v", err)
	}
	target_changes, err := git_merge_changes(ctx, repo.Storer, bases[0].TreeHash, target_commit.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to diff base to target: %v", err)
	}
	conflicts := git_merge_conflicts(source_changes, target_changes)

	// can_merge is mergeable's name of the release before, kept beside it
	// until the apps read the new one.
	return sl_encode(map[string]any{
		"mergeable": len(conflicts) == 0,
		"can_merge": len(conflicts) == 0,
		"conflicts": conflicts,
		"base":      bases[0].Hash.String(),
		"ahead":     ahead,
		"behind":    behind,
		"partial":   ahead_cut || behind_cut,
	}), nil
}

// git_merge_count counts the commits one reaches and other does not, reading at
// most git_between_maximum commits; cut says the walk stopped there with more
// of one's own still to count.
func git_merge_count(ctx context.Context, repo *git.Repository, one, other *object.Commit) (int, bool, error) {
	marks, order, _, cut, err := git_paint(ctx, repo.CommitObject, []*object.Commit{one}, []*object.Commit{other}, git_between_maximum)
	if err != nil {
		return 0, false, err
	}
	count := 0
	for _, hash := range order {
		if marks[hash] == git_from_head {
			count++
		}
	}
	return count, cut, nil
}

// git_merge_change is what one side of a merge, or one replayed commit, did to
// a path: the entry it found there and the entry it left, nil where there was
// none - a path added has no from, a path removed no to. Paths are files - a
// blob, a symlink or a submodule - since a tree diff reports no directories.
type git_merge_change struct {
	from *object.TreeEntry
	to   *object.TreeEntry
}

// git_merge_changes is what changed from the tree from to the tree to, by
// path, under ctx: each file one holds that the other does not hold alike. A
// zero hash is the empty tree, and a directory both hold alike is not read.
// Renames are not paired: a merge takes a moved file as removed and added, and
// go-git's pairing is unbounded and runs to completion once started
// (git_rename_maximum). go-git's tree diff is not used either: its walk ends,
// with no error, at a directory it cannot read, so every change past one went
// missing and a merge made without them reverted them.
func git_merge_changes(ctx context.Context, store storer.EncodedObjectStorer, from, to plumbing.Hash) (map[string]git_merge_change, error) {
	changes := map[string]git_merge_change{}
	if err := git_merge_walk(ctx, store, from, to, "", 0, changes); err != nil {
		return nil, err
	}
	return changes, nil
}

// git_tree_depth is the deepest directory a merge or a tree walk reads, as
// go-git's own walk bounds it: a deeper tree is damaged or made to cost.
const git_tree_depth = 1024

// git_merge_walk adds to changes what differs between the directories from
// and to, which lie at prefix, depth levels down.
func git_merge_walk(ctx context.Context, store storer.EncodedObjectStorer, from, to plumbing.Hash, prefix string, depth int, changes map[string]git_merge_change) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > git_tree_depth {
		return fmt.Errorf("%q is nested over %d directories deep", prefix, git_tree_depth)
	}
	before, err := git_tree_entries(store, from)
	if err != nil {
		return err
	}
	after, err := git_tree_entries(store, to)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(before)+len(after))
	for name := range before {
		names = append(names, name)
	}
	for name := range after {
		if _, ok := before[name]; !ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	for _, name := range names {
		old, had := before[name]
		current, has := after[name]
		if had && has && old.Hash == current.Hash && old.Mode == current.Mode {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "/" + name
		}
		// A directory is walked into; a file on either side is a change of
		// its own, so a file that became a directory is removed and its new
		// entries added.
		var change git_merge_change
		var below_from, below_to plumbing.Hash
		if had {
			if old.Mode == filemode.Dir {
				below_from = old.Hash
			} else {
				change.from = &old
			}
		}
		if has {
			if current.Mode == filemode.Dir {
				below_to = current.Hash
			} else {
				change.to = &current
			}
		}
		if change.from != nil || change.to != nil {
			changes[path] = change
		}
		if !below_from.IsZero() || !below_to.IsZero() {
			if err := git_merge_walk(ctx, store, below_from, below_to, path, depth+1, changes); err != nil {
				return err
			}
		}
	}
	return nil
}

// git_tree_entries reads the tree hash's entries by name, none for a zero
// hash. A tree naming one entry twice is refused, as git's fsck refuses it:
// only one of them could be answered.
func git_tree_entries(store storer.EncodedObjectStorer, hash plumbing.Hash) (map[string]object.TreeEntry, error) {
	if hash.IsZero() {
		return map[string]object.TreeEntry{}, nil
	}
	tree, err := object.GetTree(store, hash)
	if err != nil {
		return nil, err
	}
	entries := make(map[string]object.TreeEntry, len(tree.Entries))
	for _, entry := range tree.Entries {
		if _, ok := entries[entry.Name]; ok {
			return nil, fmt.Errorf("tree %s names %q twice", hash, entry.Name)
		}
		entries[entry.Name] = entry
	}
	return entries, nil
}

// git_merge_same reports whether two entries a path may hold agree: both none,
// or the same content in the same mode.
func git_merge_same(one, other *object.TreeEntry) bool {
	if one == nil || other == nil {
		return one == nil && other == nil
	}
	return one.Hash == other.Hash && one.Mode == other.Mode
}

// git_merge_conflicts lists, sorted, the paths where two sides' changes since
// their base cannot both be taken: a path both changed to different results,
// and a file one side leaves where the other leaves a path under it - a file
// and a directory of one name, which no tree may hold. A path both sides
// changed alike merges cleanly, as in git.
func git_merge_conflicts(source, target map[string]git_merge_change) []string {
	found := map[string]bool{}
	for path, ours := range source {
		if theirs, ok := target[path]; ok && !git_merge_same(ours.to, theirs.to) {
			found[path] = true
		}
	}
	// Each side's tree is a valid one, so a clash needs a path from each.
	clash := func(one, other map[string]git_merge_change) {
		for path, change := range one {
			if change.to == nil {
				continue
			}
			for end := strings.LastIndexByte(path, '/'); end > 0; end = strings.LastIndexByte(path[:end], '/') {
				if above, ok := other[path[:end]]; ok && above.to != nil {
					found[path[:end]] = true
					found[path] = true
				}
			}
		}
	}
	clash(source, target)
	clash(target, source)
	conflicts := make([]string, 0, len(found))
	for path := range found {
		conflicts = append(conflicts, path)
	}
	sort.Strings(conflicts)
	return conflicts
}

// git_merge_refused is merge.perform's answer for a merge it will not make as
// asked, beside a conflict's {"success": false, "conflicts": [...]}: a key the
// calling app answers with its own label. Each was raised, which an app cannot
// catch, so an event acting on a remote request ended with no answer.
// git_unrelated is the refusal mochi.git.merge.check and mochi.git.merge.perform
// answer for two branches that share no history.
const git_unrelated = "errors.no_common_ancestor" // label-ok: a refusal code the calling app maps to its own label

func git_merge_refused(key string) (sl.Value, error) {
	return sl_encode(map[string]any{"success": false, "error": key}), nil
}

// mochi.git.merge.perform(entity, source, target, message, author_name, author_email, method?, identity?) -> dict: Merge source into the branch target by method ("merge", "squash" or "rebase"). Answers {"success": true, "commit", "forwarded"}, adding "current" where the target holds the source already; {"success": false, "conflicts": [paths]}; or {"success": false, "error": key} where the source resolves to no commit (errors.source_not_found), the target is no branch (errors.target_not_found), the two share no history (errors.no_common_ancestor), or the branch is not the identity's to write to under the repository's writers setting (errors.branch_protected). identity is who the merge is for, judged with the caller where the caller is not the repository's owner; an event acting on a remote request runs as the owner, and names the verified sender
func api_git_merge_perform(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 6 || len(args) > 8 {
		return sl_error(fn, "syntax: <entity: string>, <source: string>, <target: string>, <message: string>, <author_name: string>, <author_email: string>, [method: string], [identity: string]")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	source, ok := sl.AsString(args[1])
	if !ok || source == "" {
		return sl_error(fn, "invalid source")
	}

	target, ok := sl.AsString(args[2])
	if !ok || target == "" {
		return sl_error(fn, "invalid target")
	}

	message, ok := sl.AsString(args[3])
	if !ok || message == "" {
		message = "Merge branch"
	}

	// Both reach the commit object verbatim, and the repositories app forwards
	// them from a remote peer's merge event - see git_identity.
	author_name, _ := sl.AsString(args[4])
	author_name = git_identity(author_name)
	if author_name == "" {
		author_name = "Mochi"
	}

	author_email, _ := sl.AsString(args[5])
	author_email = git_identity(author_email)

	method := "merge"
	if len(args) >= 7 {
		m, ok := sl.AsString(args[6])
		if ok && m != "" {
			method = m
		}
	}
	if method != "merge" && method != "squash" && method != "rebase" {
		return sl_error(fn, "invalid method: must be 'merge', 'squash', or 'rebase'")
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	// Who the merge is judged for under the writers setting: the caller,
	// where it is not the owner, and the identity it names. "" names no one,
	// which "creator" refuses, as branch.writable answers for it. A caller
	// that is not the owner is judged as itself whatever it names, so naming
	// the owner gains it nothing.
	mover := git_mover{owner: owner}
	if !git_owning(t, owner) {
		mover.identities = append(mover.identities, git_person(principal_caller(t)))
	}
	if len(args) == 8 {
		identity, ok := sl.AsString(args[7])
		if !ok || (identity != "" && !valid(identity, "entity")) {
			return sl_error(fn, "invalid identity")
		}
		mover.identities = append(mover.identities, identity)
	}

	if !git_can_write(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository write required to merge")
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)

	// No branch can hold a name that is not a valid one.
	target_ref, err := git_branch_reference(target)
	if err != nil {
		return git_merge_refused("errors.target_not_found") // label-ok: a refusal code the calling app maps to its own label
	}

	// Who may write to the target, and its tip, read together under the
	// owner's push lock, which a push and a branch's creation and deletion
	// hold. The move takes the lock again and judges again (git_update_branch),
	// since the work between can take a while; this answers before any of it.
	lock := git_push_lock(owner.UID)
	lock.Lock()
	allowed := mover.allowed(repo.Storer, target_ref)
	target_reference, err := repo.Reference(target_ref, true)
	lock.Unlock()
	if !allowed {
		return git_merge_refused("errors.branch_protected") // label-ok: a refusal code the calling app maps to its own label
	}

	// The target is a branch and nothing else: a tag, a commit or HEAD names
	// no branch to move, and moving refs/heads/<target> where there is none
	// would make one.
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		return git_merge_refused("errors.target_not_found") // label-ok: a refusal code the calling app maps to its own label
	}
	if err != nil {
		return sl_error(fn, "failed to resolve target: %v", err)
	}
	target_hash := target_reference.Hash()

	// A source that names no commit: no branch, tag or object of that name,
	// or one that is not a commit, such as a tag on a tree.
	source_hash, err := git_resolve_ref(repo, source)
	if err != nil {
		return git_merge_refused("errors.source_not_found") // label-ok: a refusal code the calling app maps to its own label
	}

	source_commit, err := repo.CommitObject(*source_hash)
	if errors.Is(err, plumbing.ErrObjectNotFound) {
		return git_merge_refused("errors.source_not_found") // label-ok: a refusal code the calling app maps to its own label
	}
	if err != nil {
		return sl_error(fn, "failed to get source commit: %v", err)
	}

	target_commit, err := repo.CommitObject(target_hash)
	if err != nil {
		return sl_error(fn, "failed to get target commit: %v", err)
	}

	ctx := starlark_context(t)
	bases, err := git_merge_bases(ctx, repo.CommitObject, source_commit, target_commit)
	if err != nil {
		return sl_error(fn, "failed to find merge base: %v", err)
	}
	if len(bases) == 0 {
		return git_merge_refused(git_unrelated)
	}
	base_commit := bases[0]
	author := object.Signature{Name: author_name, Email: author_email, When: time.Now()}

	// The source is the base: the target holds it already, the source itself
	// included.
	if base_commit.Hash == *source_hash {
		return sl_encode(git_merge_current(target_hash)), nil
	}

	// The target is the base: every method but squash moves it onto the source.
	if base_commit.Hash == target_hash {
		if method == "squash" {
			return git_merge_commit(fn, repo, mover, target, target_hash, source_commit.TreeHash, nil, message, author)
		}
		if err := git_update_branch(repo, mover, target, target_hash, *source_hash); errors.Is(err, error_git_protected) {
			return git_merge_refused("errors.branch_protected") // label-ok: a refusal code the calling app maps to its own label
		} else if err != nil {
			return sl_error(fn, "failed to fast-forward: %v", err)
		}
		return sl_encode(git_merge_answer(*source_hash, true)), nil
	}

	if method == "rebase" {
		return git_merge_rebase(ctx, fn, repo, mover, source_commit, target_commit, target, author)
	}

	source_changes, err := git_merge_changes(ctx, repo.Storer, base_commit.TreeHash, source_commit.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to diff base to source: %v", err)
	}
	target_changes, err := git_merge_changes(ctx, repo.Storer, base_commit.TreeHash, target_commit.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to diff base to target: %v", err)
	}
	if conflicts := git_merge_conflicts(source_changes, target_changes); len(conflicts) > 0 {
		return sl_encode(map[string]any{"success": false, "conflicts": conflicts}), nil
	}

	// The target's tree with the source's changes made to it: every path the
	// source changed and the target did not change alike.
	edit, err := git_edit_open(repo.Storer, target_commit.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to read target tree: %v", err)
	}
	var taking []string
	for path, change := range source_changes {
		if theirs, ok := target_changes[path]; ok && git_merge_same(theirs.to, change.to) {
			continue
		}
		taking = append(taking, path)
	}
	clash, err := git_merge_edit(edit, source_changes, taking)
	if err != nil {
		return sl_error(fn, "failed to build merged tree: %v", err)
	}
	if clash != "" {
		return sl_encode(map[string]any{"success": false, "conflicts": []string{clash}}), nil
	}
	tree, err := edit.store(ctx)
	if err != nil {
		return sl_error(fn, "failed to build merged tree: %v", err)
	}

	// A merge commit has both tips as parents, a squash the target's alone.
	var source_parent []plumbing.Hash
	if method == "merge" {
		source_parent = []plumbing.Hash{*source_hash}
	}
	return git_merge_commit(fn, repo, mover, target, target_hash, tree, source_parent, message, author)
}

// git_merge_commit commits tree onto branch's tip, expected, with parents after
// it, and moves the branch there as mover.
func git_merge_commit(fn *sl.Builtin, repo *git.Repository, mover git_mover, branch string, expected, tree plumbing.Hash, parents []plumbing.Hash, message string, author object.Signature) (sl.Value, error) {
	hash, err := git_commit_store(repo, &object.Commit{
		Author:       author,
		Committer:    author,
		Message:      message,
		TreeHash:     tree,
		ParentHashes: append([]plumbing.Hash{expected}, parents...),
	})
	if err != nil {
		return sl_error(fn, "failed to store merge commit: %v", err)
	}
	if err := git_update_branch(repo, mover, branch, expected, hash); errors.Is(err, error_git_protected) {
		return git_merge_refused("errors.branch_protected") // label-ok: a refusal code the calling app maps to its own label
	} else if err != nil {
		return sl_error(fn, "failed to update target branch: %v", err)
	}
	return sl_encode(git_merge_answer(hash, false)), nil
}

// git_commit_store stores a commit and answers its hash.
func git_commit_store(repo *git.Repository, commit *object.Commit) (plumbing.Hash, error) {
	obj := repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		return plumbing.ZeroHash, err
	}
	return repo.Storer.SetEncodedObject(obj)
}

// git_merge_answer is what mochi.git.merge.perform answers for a merge that
// landed: the target's new tip, and whether it was moved onto the source's own
// commit. fast_forward is forwarded's name of the release before, kept beside
// it until the apps read the new one.
func git_merge_answer(commit plumbing.Hash, forwarded bool) map[string]any {
	return map[string]any{
		"success":      true,
		"commit":       commit.String(),
		"forwarded":    forwarded,
		"fast_forward": forwarded,
	}
}

// git_merge_current is the answer for a target that holds the source already,
// left where it was. up_to_date is current's name of the release before.
func git_merge_current(commit plumbing.Hash) map[string]any {
	answer := git_merge_answer(commit, false)
	answer["current"] = true
	answer["up_to_date"] = true
	return answer
}

// git_merge_rebase replays onto target the commits source reaches and target
// does not, parents before children, as `git rebase` does: each commit's own
// changes against its first parent, made to the tree the commit before it
// left. A merge commit is not replayed; the commits on both its sides are.
// Each change must find its path as the commit found it, or already as the
// commit left it, or the rebase stops with that path as a conflict and moves
// nothing, so a change the target made meanwhile is never overwritten. A
// commit whose every change the target holds already is dropped.
func git_merge_rebase(ctx context.Context, fn *sl.Builtin, repo *git.Repository, mover git_mover, source, target *object.Commit, branch string, committer object.Signature) (sl.Value, error) {
	replay, err := git_merge_replayed(ctx, repo, source, target)
	if err != nil {
		return sl_error(fn, "failed to list the commits to replay: %v", err)
	}
	edit, err := git_edit_open(repo.Storer, target.TreeHash)
	if err != nil {
		return sl_error(fn, "failed to read target tree: %v", err)
	}
	conflict := func(paths ...string) (sl.Value, error) {
		sort.Strings(paths)
		return sl_encode(map[string]any{"success": false, "conflicts": paths}), nil
	}

	tip := target.Hash
	for _, c := range replay {
		if err := ctx.Err(); err != nil {
			return sl_error(fn, "rebase stopped: %v", err)
		}
		var before plumbing.Hash
		if len(c.ParentHashes) > 0 {
			parent, err := repo.CommitObject(c.ParentHashes[0])
			if err != nil {
				return sl_error(fn, "failed to get parent commit: %v", err)
			}
			before = parent.TreeHash
		}
		changes, err := git_merge_changes(ctx, repo.Storer, before, c.TreeHash)
		if err != nil {
			return sl_error(fn, "failed to diff commit: %v", err)
		}

		var taking, conflicts []string
		for path, change := range changes {
			current, err := edit.get(path)
			if err != nil {
				return sl_error(fn, "failed to read rebased tree: %v", err)
			}
			if git_merge_same(current, change.from) {
				taking = append(taking, path)
			} else if !git_merge_same(current, change.to) {
				conflicts = append(conflicts, path)
			}
		}
		if len(conflicts) > 0 {
			return conflict(conflicts...)
		}
		if len(changes) > 0 && len(taking) == 0 {
			continue
		}
		clash, err := git_merge_edit(edit, changes, taking)
		if err != nil {
			return sl_error(fn, "failed to build rebased tree: %v", err)
		}
		if clash != "" {
			return conflict(clash)
		}
		tree, err := edit.store(ctx)
		if err != nil {
			return sl_error(fn, "failed to build rebased tree: %v", err)
		}
		tip, err = git_commit_store(repo, &object.Commit{
			Author:       c.Author,
			Committer:    committer,
			Message:      c.Message,
			Encoding:     c.Encoding,
			TreeHash:     tree,
			ParentHashes: []plumbing.Hash{tip},
		})
		if err != nil {
			return sl_error(fn, "failed to store rebased commit: %v", err)
		}
	}

	if tip == target.Hash {
		return sl_encode(git_merge_current(tip)), nil
	}
	if err := git_update_branch(repo, mover, branch, target.Hash, tip); errors.Is(err, error_git_protected) {
		return git_merge_refused("errors.branch_protected") // label-ok: a refusal code the calling app maps to its own label
	} else if err != nil {
		return sl_error(fn, "failed to update target branch: %v", err)
	}
	return sl_encode(git_merge_answer(tip, false)), nil
}

// git_merge_replayed lists the commits a rebase of source onto target replays:
// those source reaches and target does not, each after its parents among them,
// merge commits left out. Under ctx it reads at most git_between_maximum
// commits and lists at most git_list_maximum, refusing a longer range rather
// than replaying part of it.
func git_merge_replayed(ctx context.Context, repo *git.Repository, source, target *object.Commit) ([]*object.Commit, error) {
	marks, _, loaded, cut, err := git_paint(ctx, repo.CommitObject, []*object.Commit{source}, []*object.Commit{target}, git_between_maximum)
	if err != nil {
		return nil, err
	}
	if cut {
		return nil, error_git_walk_exceeded
	}

	// Depth first from the source, each commit listed once its parents in the
	// range are, so a parent is always replayed before its child.
	type frame struct {
		commit *object.Commit
		next   int
	}
	seen := map[plumbing.Hash]bool{source.Hash: true}
	stack := []frame{{commit: source}}
	var replay []*object.Commit
	for len(stack) > 0 {
		top := &stack[len(stack)-1]
		if top.next < len(top.commit.ParentHashes) {
			parent := top.commit.ParentHashes[top.next]
			top.next++
			if !seen[parent] && marks[parent] == git_from_head {
				seen[parent] = true
				stack = append(stack, frame{commit: loaded[parent]})
			}
			continue
		}
		commit := top.commit
		stack = stack[:len(stack)-1]
		if len(commit.ParentHashes) > 1 {
			continue
		}
		if len(replay) == git_list_maximum {
			return nil, error_git_walk_exceeded
		}
		replay = append(replay, commit)
	}
	return replay, nil
}

// git_merge_edit makes the changes at paths to edit, the removals first so a
// file may take the place of a directory the same changes empty. It answers the
// path of a change that would leave a file and a directory of one name, and
// makes no further change once it meets one.
func git_merge_edit(edit *git_edit, changes map[string]git_merge_change, paths []string) (string, error) {
	sort.Strings(paths)
	for _, removing := range []bool{true, false} {
		for _, path := range paths {
			to := changes[path].to
			if (to == nil) != removing {
				continue
			}
			err := edit.set(path, to)
			var clash *git_edit_clash
			if errors.As(err, &clash) {
				return clash.path, nil
			}
			if err != nil {
				return "", err
			}
		}
	}
	return "", nil
}

// git_edit is a tree a merge changes path by path. A directory is read only
// when a change reaches into it, and every directory no change reaches is kept
// by its hash, so a merge reads and writes the directories on its changed
// paths and no others.
type git_edit struct {
	storer   storer.EncodedObjectStorer
	hash     plumbing.Hash               // the tree as read or last stored
	entries  map[string]object.TreeEntry // by name
	children map[string]*git_edit        // the directories read, by name
	changed  bool                        // entries differ from hash's
}

// git_edit_clash is a change that would leave a file and a directory of one
// name: a file where a directory holds entries, or a path under a file.
type git_edit_clash struct {
	path string
}

func (c *git_edit_clash) Error() string {
	return fmt.Sprintf("%q is both a file and a directory", c.path)
}

// git_edit_open reads the tree hash for editing; a zero hash is a directory the
// edit makes.
func git_edit_open(store storer.EncodedObjectStorer, hash plumbing.Hash) (*git_edit, error) {
	entries, err := git_tree_entries(store, hash)
	if err != nil {
		return nil, err
	}
	return &git_edit{storer: store, hash: hash, entries: entries, children: map[string]*git_edit{}, changed: hash.IsZero()}, nil
}

// child answers the directory e holds under name, read on first use, or nil
// when e holds none there.
func (e *git_edit) child(name string) (*git_edit, error) {
	if child, ok := e.children[name]; ok {
		return child, nil
	}
	entry, ok := e.entries[name]
	if !ok || entry.Mode != filemode.Dir {
		return nil, nil
	}
	child, err := git_edit_open(e.storer, entry.Hash)
	if err != nil {
		return nil, err
	}
	e.children[name] = child
	return child, nil
}

// get answers the file at path - a blob, a symlink or a submodule - or nil
// where none is: a directory at path is no file.
func (e *git_edit) get(path string) (*object.TreeEntry, error) {
	parts := strings.Split(path, "/")
	node := e
	for _, part := range parts[:len(parts)-1] {
		next, err := node.child(part)
		if err != nil || next == nil {
			return nil, err
		}
		node = next
	}
	entry, ok := node.entries[parts[len(parts)-1]]
	if !ok || entry.Mode == filemode.Dir {
		return nil, nil
	}
	return &entry, nil
}

// set puts entry's content and mode at path, or with a nil entry removes the
// file there; a directory left empty goes with it, as git keeps none. Putting a
// file where a directory holds entries, or a path under a file, is refused as a
// git_edit_clash.
func (e *git_edit) set(path string, entry *object.TreeEntry) error {
	parts := strings.Split(path, "/")
	trail := []*git_edit{e}
	node := e
	for i, part := range parts[:len(parts)-1] {
		next, err := node.child(part)
		if err != nil {
			return err
		}
		if next == nil {
			if entry == nil {
				return nil
			}
			if _, ok := node.entries[part]; ok {
				return &git_edit_clash{path: strings.Join(parts[:i+1], "/")}
			}
			next, _ = git_edit_open(node.storer, plumbing.ZeroHash)
			node.children[part] = next
			node.entries[part] = object.TreeEntry{Name: part, Mode: filemode.Dir}
		}
		node = next
		trail = append(trail, node)
	}

	name := parts[len(parts)-1]
	existing, exists := node.entries[name]
	if entry == nil {
		if !exists || existing.Mode == filemode.Dir {
			return nil
		}
		delete(node.entries, name)
		// Empty directories go, the deepest first.
		for i := len(trail) - 1; i > 0 && len(trail[i].entries) == 0; i-- {
			delete(trail[i-1].entries, parts[i-1])
			delete(trail[i-1].children, parts[i-1])
		}
	} else {
		if exists && existing.Mode == filemode.Dir {
			child, err := node.child(name)
			if err != nil {
				return err
			}
			if len(child.entries) > 0 {
				return &git_edit_clash{path: path}
			}
			delete(node.children, name)
		}
		node.entries[name] = object.TreeEntry{Name: name, Mode: entry.Mode, Hash: entry.Hash}
	}
	for _, changed := range trail {
		changed.changed = true
	}
	return nil
}

// store writes the directories the edit changed, from the leaves up, and
// answers the tree's hash. A tree the repository holds already is not written
// again: go-git writes a loose copy of any object not already loose, packed
// or not.
func (e *git_edit) store(ctx context.Context) (plumbing.Hash, error) {
	if !e.changed {
		return e.hash, nil
	}
	if err := ctx.Err(); err != nil {
		return plumbing.ZeroHash, err
	}
	for name, child := range e.children {
		if !child.changed {
			continue
		}
		hash, err := child.store(ctx)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		e.entries[name] = object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: hash}
	}

	entries := make([]object.TreeEntry, 0, len(e.entries))
	for _, entry := range e.entries {
		entries = append(entries, entry)
	}
	// git orders a directory as its name with a "/" after it.
	key := func(entry object.TreeEntry) string {
		if entry.Mode == filemode.Dir {
			return entry.Name + "/"
		}
		return entry.Name
	}
	sort.Slice(entries, func(i, j int) bool { return key(entries[i]) < key(entries[j]) })

	obj := e.storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("failed to encode tree: %v", err)
	}
	hash := obj.Hash()
	if e.storer.HasEncodedObject(hash) != nil {
		if _, err := e.storer.SetEncodedObject(obj); err != nil {
			return plumbing.ZeroHash, fmt.Errorf("failed to store tree: %v", err)
		}
	}
	e.hash = hash
	e.changed = false
	return hash, nil
}

// mochi.git.archive(entity, ref, format, [prefix], [stream]) -> int: Stream a tree archive to the action's HTTP response (default) or to a Stream
func api_git_archive(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 3 || len(args) > 5 {
		return sl_error(fn, "syntax: <entity: string>, <ref: string>, <format: string>, [prefix: string], [stream: Stream]")
	}

	entity, ok := sl.AsString(args[0])
	if !ok || !valid(entity, "entity") {
		return sl_error(fn, "invalid entity")
	}

	ref, ok := sl.AsString(args[1])
	if !ok || ref == "" {
		return sl_error(fn, "invalid ref")
	}

	format, ok := sl.AsString(args[2])
	if !ok || (format != "zip" && format != "tar.gz" && format != "tar.bz2") {
		return sl_error(fn, "format must be 'zip', 'tar.gz', or 'tar.bz2'")
	}

	prefix := ""
	var stream *Stream
	for i := 3; i < len(args); i++ {
		if args[i] == sl.None {
			continue
		}
		if s, ok := args[i].(*Stream); ok {
			stream = s
		} else if str, ok := sl.AsString(args[i]); ok {
			prefix = str
		}
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	owner := principal_owner(t)
	app := principal_app(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}
	if app == nil {
		return sl_error(fn, "no app")
	}

	if !git_can_read(t, owner, app, entity) {
		return sl_error(fn, "permission denied: repository read required to download an archive")
	}

	// A signed-out caller of an action is metered by its address, which no
	// app is told: an app metering them together had any one of them keep
	// every other waiting.
	if action, _ := t.Local("action").(*Action); stream == nil && action != nil && principal_caller(t) == nil {
		key := rate_limit_client_key(action.web)
		if !rate_limit_git_archive.allow(key) {
			return sl_error(fn, rate_limit_refuse(rate_limit_git_archive, key, "archives per minute per address"))
		}
	}

	repo, err := git_open(owner, app, entity)
	if err != nil {
		return sl_error(fn, "failed to open repository: %v", err)
	}
	defer git_close(repo.Storer)
	ctx := starlark_context(t)
	git_bind(repo.Storer, ctx)

	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		return sl_error(fn, "ref not found: %v", err)
	}

	commit, err := repo.CommitObject(*hash)
	if err != nil {
		return sl_error(fn, "commit not found: %v", err)
	}

	tree, err := commit.Tree()
	if err != nil {
		return sl_error(fn, "tree not found: %v", err)
	}

	var dest io.Writer
	var destination *stream_destination
	var served *Action
	if stream != nil {
		defer stream.close_write()
		// A transfer to a peer, ending with its call (stream_bound) and reset
		// below if it fails, so the far end cannot take part of an archive for
		// the whole of it. Written through a destination, as send does, so a
		// requester that went away is told from a failure here.
		stop := stream_bound(t, stream)
		defer stop()
		destination = &stream_destination{writer: stream.writer}
		dest = destination
	} else {
		action, ok := t.Local("action").(*Action)
		if !ok || action == nil {
			return sl_error(fn, "called from non-action and no stream provided")
		}
		starlark_serving_set(t, action.web.Writer)
		if !action.web.Writer.Written() {
			action.web.Status(http.StatusOK)
		}
		dest = action.web.Writer
		served = action
	}

	mtime := commit.Author.When
	written, err := git_archive_serve(ctx, dest, git_archive_path(owner, app, entity, *hash, format, prefix), func(w io.Writer) error {
		switch format {
		case "zip":
			return git_archive_write_zip(w, repo.Storer, tree, prefix, mtime)
		case "tar.gz":
			return git_archive_write_targz(w, repo.Storer, tree, prefix, mtime)
		}
		return git_archive_write_tarbz2(w, repo.Storer, tree, prefix, mtime)
	})
	if err != nil && stream != nil {
		if destination.failed != nil {
			stream.abandoned = true
		}
		stream.reset()
	}
	if err != nil && served != nil {
		// The 200 and part of the archive may be out, closed as an archive
		// of fewer files: the response is aborted (web_action_written), so
		// the client sees the download fail rather than take it for whole.
		served.broken.Store(true)
	}
	if err != nil && !is_client_disconnect(err) {
		return sl_error(fn, "failed to write archive: %v", err)
	}

	return sl.MakeInt64(written), nil
}

// git_archive_counter wraps an io.Writer and counts bytes written
type git_archive_counter struct {
	w io.Writer
	n int64
}

func (c *git_archive_counter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// git_archive_builds holds a slot for each archive being built, server-wide:
// a build reads and compresses a whole tree, and archives of other commits,
// formats or prefixes are each a build of their own, however their callers
// are metered. Half the processors, one at the least; a build waits for a
// slot until its call ends. A var so a test can narrow it.
var git_archive_builds = make(chan struct{}, max(1, runtime.NumCPU()/2))

// git_archive_building holds, for each archive being built, a channel closed
// when its build ends: a request for one being built waits for it, and is
// served what it kept.
var (
	git_archive_lock     sync.Mutex
	git_archive_building = map[string]chan struct{}{}
)

// rate_limit_git_archive meters the archives signed-out callers of an action
// ask for, six a minute an address: one every ten seconds, as the
// repositories app metered them all together.
var rate_limit_git_archive = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 6, window: 60}

// git_archive_version names the archives git_archive_serve keeps as written by
// the archive writers as they are. A change to what they write raises it, so an
// archive kept from before is never served in place of one built afresh.
const git_archive_version = 1

// git_archive_path names where git_archive_serve keeps the archive of commit,
// in format with its entries under prefix, of the repository entity of
// owner's app: in the owner's part of the app's cache, evicted with the app's
// own entries, after which a request builds it again, but under a folder whose
// leading dot no name of mochi.cache may have (path_valid), so the app cannot
// write what is served as the repository's archive. Empty with no cache.
func git_archive_path(owner *User, app *App, entity string, commit plumbing.Hash, format, prefix string) string {
	if cache_dir == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(prefix))
	return filepath.Join(cache_dir, "apps", owner.UID, app.id, ".git", "archive", strconv.Itoa(git_archive_version), entity, fmt.Sprintf("%s-%s.%s", commit, hex.EncodeToString(digest[:8]), format))
}

// git_archive_serve writes the archive kept at path to destination, first
// building it with build and keeping it there when it is not kept, and answers
// the bytes destination took. An archive is built once at a time, and no more
// at once than git_archive_builds holds. A build goes on to be kept when
// destination fails part way, whose failure is then the answer; ctx ending
// ends it. A path of "" keeps nothing.
func git_archive_serve(ctx context.Context, destination io.Writer, path string, build func(io.Writer) error) (int64, error) {
	if path != "" {
		for {
			if file, err := os.Open(path); err == nil {
				cache_used(path)
				written, err := io.Copy(destination, file)
				file.Close()
				return written, err
			}
			git_archive_lock.Lock()
			building, busy := git_archive_building[path]
			if !busy {
				git_archive_building[path] = make(chan struct{})
			}
			git_archive_lock.Unlock()
			if !busy {
				break
			}
			select {
			case <-building:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		defer func() {
			git_archive_lock.Lock()
			close(git_archive_building[path])
			delete(git_archive_building, path)
			git_archive_lock.Unlock()
		}()
	}

	select {
	case git_archive_builds <- struct{}{}:
		defer func() { <-git_archive_builds }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}

	tee := &git_archive_tee{context: ctx, destination: destination}
	if path == "" {
		err := build(tee)
		if err == nil {
			err = tee.failed
		}
		return tee.written, err
	}
	release, err := cache_directory_hold(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	temporary := fmt.Sprintf("%s.%s.partial", path, uid())
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	release()
	if err != nil {
		return 0, err
	}
	kept := &cache_tee{file: file, temporary: temporary, target: path}
	tee.file = file
	err = build(tee)
	kept.finish(err == nil)
	if err == nil {
		err = tee.failed
	}
	return tee.written, err
}

// git_archive_tee is an archive being built, written to the file it is kept
// in, when there is one, and to the destination it is served to, which once it
// fails is written to no more while the build goes on.
type git_archive_tee struct {
	context     context.Context
	file        *os.File
	destination io.Writer
	written     int64 // what destination took
	failed      error // why destination took no more
}

func (w *git_archive_tee) Write(data []byte) (int, error) {
	if err := w.context.Err(); err != nil {
		return 0, err
	}
	if w.file != nil {
		if _, err := w.file.Write(data); err != nil {
			return 0, err
		}
	}
	if w.failed == nil {
		n, err := w.destination.Write(data)
		w.written += int64(n)
		if err != nil {
			w.failed = err
			if w.file == nil {
				return n, err
			}
		}
	}
	return len(data), nil
}

// git_tree_files visits each file under tree with its path, as go-git's file
// iterator does - not directories, nor submodules, which name a commit in
// another repository - but through git_tree_walk, so a directory that cannot
// be read is an error rather than the end of the files.
func git_tree_files(store storer.EncodedObjectStorer, tree *object.Tree, visit func(*object.File) error) error {
	return git_tree_walk(context.Background(), store, tree, func(path string, entry object.TreeEntry) error {
		if entry.Mode == filemode.Dir || entry.Mode == filemode.Submodule {
			return nil
		}
		blob, err := object.GetBlob(store, entry.Hash)
		if err != nil {
			return fmt.Errorf("file %q (%s) cannot be read: %w", path, entry.Hash, err)
		}
		return visit(object.NewFile(path, entry.Mode, blob))
	})
}

// git_archive_write_zip walks the tree and writes a zip archive
func git_archive_write_zip(w io.Writer, store storer.EncodedObjectStorer, tree *object.Tree, prefix string, mtime time.Time) (err error) {
	zw := zip.NewWriter(w)
	// Close writes the central directory: an archive whose last write failed
	// is not one, and the caller must hear so.
	defer func() { err = errors.Join(err, zw.Close()) }()

	// Always include the prefix directory entry — extracting an empty repo's
	// archive should still yield <prefix>/ rather than a pile of nothing.
	if prefix != "" {
		dir := &zip.FileHeader{
			Name:     prefix,
			Method:   zip.Store,
			Modified: mtime,
		}
		dir.SetMode(os.ModeDir | 0755)
		if _, err := zw.CreateHeader(dir); err != nil {
			return err
		}
	}

	return git_tree_files(store, tree, func(f *object.File) error {
		hdr := &zip.FileHeader{
			Name:     prefix + f.Name,
			Method:   zip.Deflate,
			Modified: mtime,
		}
		if f.Mode == filemode.Executable {
			hdr.SetMode(0755)
		} else if f.Mode == filemode.Symlink {
			hdr.SetMode(os.ModeSymlink | 0777)
		} else {
			hdr.SetMode(0644)
		}

		entry, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}

		reader, err := f.Reader()
		if err != nil {
			return err
		}
		defer reader.Close()

		_, err = io.Copy(entry, reader)
		return err
	})
}

// git_archive_write_targz walks the tree and writes a gzipped tar archive. The
// compressor's Close writes its last block and trailer, so its error is the
// archive's.
func git_archive_write_targz(w io.Writer, store storer.EncodedObjectStorer, tree *object.Tree, prefix string, mtime time.Time) error {
	gz := gzip.NewWriter(w)
	err := git_archive_write_tar(gz, store, tree, prefix, mtime)
	return errors.Join(err, gz.Close())
}

// git_archive_write_tarbz2 walks the tree and writes a bzip2-compressed tar
// archive, its last block written by Close.
func git_archive_write_tarbz2(w io.Writer, store storer.EncodedObjectStorer, tree *object.Tree, prefix string, mtime time.Time) error {
	bz, err := bzip2.NewWriter(w, &bzip2.WriterConfig{Level: bzip2.DefaultCompression})
	if err != nil {
		return err
	}
	err = git_archive_write_tar(bz, store, tree, prefix, mtime)
	return errors.Join(err, bz.Close())
}

// git_archive_write_tar walks the tree and writes a tar archive to w, its end
// blocks written by Close.
func git_archive_write_tar(w io.Writer, store storer.EncodedObjectStorer, tree *object.Tree, prefix string, mtime time.Time) (err error) {
	tw := tar.NewWriter(w)
	defer func() { err = errors.Join(err, tw.Close()) }()

	// Always include the prefix directory entry — extracting an empty repo's
	// archive should still yield <prefix>/ rather than a pile of nothing.
	if prefix != "" {
		if err := tw.WriteHeader(&tar.Header{
			Name:     prefix,
			Typeflag: tar.TypeDir,
			Mode:     0755,
			ModTime:  mtime,
		}); err != nil {
			return err
		}
	}

	return git_tree_files(store, tree, func(f *object.File) error {
		hdr := &tar.Header{
			Name:    prefix + f.Name,
			Size:    f.Size,
			ModTime: mtime,
		}
		switch f.Mode {
		case filemode.Executable:
			hdr.Typeflag = tar.TypeReg
			hdr.Mode = 0755
		case filemode.Symlink:
			// The target is the blob's whole content; a pusher can store
			// anything under symlink mode, so an implausible one is left out
			// of the archive rather than read into memory.
			if f.Size > git_link_maximum {
				return nil
			}
			hdr.Typeflag = tar.TypeSymlink
			hdr.Mode = 0777
			target, err := f.Contents()
			if err != nil {
				return err
			}
			hdr.Linkname = target
			hdr.Size = 0
		default:
			hdr.Typeflag = tar.TypeReg
			hdr.Mode = 0644
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}

		if hdr.Typeflag == tar.TypeSymlink {
			return nil
		}

		reader, err := f.Reader()
		if err != nil {
			return err
		}
		defer reader.Close()

		_, err = io.Copy(tw, reader)
		return err
	})
}

// git_http_handler handles the Smart HTTP protocol for git clone, push and
// fetch: info/refs, git-upload-pack and git-receive-pack under the entity URL.
// web_action has already resolved the entity, by id or fingerprint, so the
// handler takes it rather than looking it up again - it used to re-query
// users.db by fingerprint on every git request, in a second copy of this
// function that served the path-routed URL.
//
// Who is asking comes from a git credential alone - a token of this app
// minted for git, sent as Basic auth (git_authenticate) - never from the user
// web_action resolved from the session cookie or a Bearer token: no git client
// sends a cookie, and a token minted for another purpose must not clone or
// push. With none the caller is anonymous.
func git_http_handler(c *gin.Context, a *App, owner *User, e *Entity, path string) bool {
	if owner == nil || e == nil {
		c.String(http.StatusNotFound, "Repository not found") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	// Mid-restore the owner's files are renamed underneath anything holding
	// them, the repositories and the app database the access rules live in.
	if user_pending(owner) {
		c.String(http.StatusServiceUnavailable, "Account is being restored") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// Build repository path from the pre-resolved entity
	repo_path := git_repo_path(owner, a, e.ID)
	if _, err := os.Stat(repo_path); os.IsNotExist(err) {
		c.String(http.StatusNotFound, "Repository not found") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// The operation comes from the path, never the caller-controlled ?service=
	// query: honouring that let a receive-pack POST be authorised as a read
	// and dispatched as a push. Only info/refs may read the query, and only
	// through git_service_name.
	service := ""
	if path == "git-upload-pack" {
		service = "git-upload-pack"
	} else if path == "git-receive-pack" {
		service = "git-receive-pack"
	} else if path == "info/refs" {
		service = git_service_name(c.Query("service"))
	}

	// Determine if this is a read or write operation
	is_write := service == "git-receive-pack"

	user := git_authenticate(c, a, e)

	// A missing app-system database is refused, not skipped: db_app_system
	// returns nil when the handle cannot be created at all, and treating that
	// as "no rules to apply" would hand anonymous callers clone and push.
	app_db := db_app_system(owner, a)
	defer app_db.close()
	if app_db == nil {
		info("git_http_handler: no app-system database for user %q app %q; refusing", owner.UID, a.id)
		c.String(http.StatusInternalServerError, "Repository access unavailable") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	identity_id := ""
	role := ""
	if user != nil {
		if id := user.identity(); id != nil {
			identity_id = id.ID
		}
		role = user.Role
	}
	operations := git_reading
	if is_write {
		operations = []string{"write"}
	}
	allowed, err := app_db.access_check_any(owner, identity_id, role, "repository/"+e.ID, operations)
	if err != nil {
		// Not "not found" or "authentication required": the rules could not
		// be read, and a client asked for credentials it already gave would
		// ask its user again for nothing.
		info("git_http_handler: %v", err)
		c.String(http.StatusInternalServerError, "Repository access unavailable") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	if !allowed {
		if user == nil {
			c.Header("WWW-Authenticate", `Basic realm="Mochi Git"`)
			c.String(http.StatusUnauthorized, "Authentication required") // i18n-ok: git protocol, read by the client not a person
		} else {
			c.String(http.StatusNotFound, "Repository not found") // i18n-ok: git protocol, read by the client not a person
		}
		return true
	}

	// Route to appropriate handler
	if path == "info/refs" {
		return git_info_refs(c, repo_path, service)
	} else if path == "git-upload-pack" {
		return git_service_rpc(c, repo_path, "git-upload-pack", owner, user)
	} else if path == "git-receive-pack" {
		return git_service_rpc(c, repo_path, "git-receive-pack", owner, user)
	}

	c.String(http.StatusNotFound, "Not found") // i18n-ok: git protocol, read by the client not a person
	return true
}

// git_authenticate extracts and validates Basic Auth credentials from the
// request for repository e. A token minted for one repository (its entity,
// by id or fingerprint, as token_allows reads a binding) opens that one alone;
// one bound to no entity opens every repository its user may reach.
func git_authenticate(c *gin.Context, a *App, e *Entity) *User {
	_, password, ok := c.Request.BasicAuth()
	if !ok {
		return nil
	}

	// Validate token (checks expiration, updates used timestamp)
	token := token_validate(password)
	if token == nil {
		return nil
	}

	// Token must be for the repositories app
	if token.App != a.id {
		return nil
	}

	// ...and minted for git. Basic auth parses no api_token, so web_action's
	// action binding is never consulted here; this scope is the matching gate,
	// stopping a token minted for something else from cloning or pushing. Tokens
	// carrying no scopes still mean "all".
	if !token_has_scope(token, "git") {
		return nil
	}
	if token.Entity != "" && (e == nil || (token.Entity != e.ID && token.Entity != e.Fingerprint)) {
		return nil
	}

	user := user_by_uid(token.User)
	if user == nil {
		return nil
	}

	// web_action refuses an app request from an account that is closing or
	// mid-restore, but both gates read the user it resolved from a cookie or a
	// Bearer token. Basic auth produces neither, so a git client reaches here
	// with those gates unevaluated, and user_by_uid filters only "suspended".
	// Without this a closed account keeps cloning and pushing for the whole
	// 30-day grace window, when every other surface says it is gone.
	if user.Status != "active" {
		return nil
	}

	return user
}

// git_service_name returns the requested service only when it names one of the
// two git services, and "" otherwise. info/refs is the one endpoint whose
// service legitimately comes from the query string, so the value is whitelisted
// first.
func git_service_name(requested string) string {
	if requested == "git-upload-pack" || requested == "git-receive-pack" {
		return requested
	}
	return ""
}

// git_upload_pack_advertise adds the fetch capabilities this server implements
// to an upload-pack advertisement. None come from go-git, whose session rejects
// anything beyond agent and ofs-delta - which is why git_upload_pack builds the
// packfile itself. Every entry here must have a matching implementation below.
func git_upload_pack_advertise(capabilities *capability.List) {
	// multi_ack_detailed tells the client during negotiation which commits we
	// already share. Without it there is only NAK, so a client on the stateless
	// HTTP transport keeps offering haves until it runs out and the request that
	// finally asks for the pack carries its oldest haves, excluding almost
	// nothing.
	capabilities.Add(capability.MultiACKDetailed)
	capabilities.Add(capability.MultiACK)

	// side-band-64k multiplexes the packfile with progress and error messages;
	// without it a clone shows no "remote:" lines at all and a failure after the
	// pack starts has no channel to explain itself. side-band is the 1000-byte
	// legacy form; no-progress asks for the band without the commentary.
	capabilities.Add(capability.Sideband64k)
	capabilities.Add(capability.Sideband)
	capabilities.Add(capability.NoProgress)

	// shallow lets a client bound how much history it takes. Without it `git clone
	// --depth 1` fails outright rather than degrading to a full clone.
	// deepen-since and deepen-not name a boundary; deepen-relative measures it
	// from where the client's history currently stops.
	capabilities.Add(capability.Shallow)
	capabilities.Add(capability.DeepenSince)
	capabilities.Add(capability.DeepenNot)
	capabilities.Add(capability.DeepenRelative)

	// thin-pack lets the pack refer to objects the client already holds and
	// send only the difference against them. Without it every changed file
	// travels in full, however small the edit, because the only bases a pack
	// may use are the ones it also carries.
	capabilities.Add(capability.ThinPack)

	// filter is partial clone: unadvertised, `git clone --filter=blob:none`
	// silently cloned everything. include-tag saves a round trip for the tags on a
	// branch being cloned.
	capabilities.Add(capability.Filter)
	capabilities.Add(capability.IncludeTag)

	// A partial clone comes back for skipped objects by name rather than by ref.
	// These say it may; this server already serves any object it holds in a
	// repository the caller may read, so nothing new is granted.
	capabilities.Add(capability.AllowTipSHA1InWant)
	capabilities.Add(capability.AllowReachableSHA1InWant)
}

// git_advertise_peeled fills in what an annotated tag ultimately points at, so
// the advertisement carries the "<commit> <ref>^{}" line beside the tag object.
func git_advertise_peeled(storage storer.Storer, refs *packp.AdvRefs) {
	for name, hash := range refs.References {
		if !strings.HasPrefix(name, "refs/tags/") {
			continue
		}
		if target, tags, err := git_peel(storage, hash); err == nil && len(tags) > 0 {
			refs.Peeled[name] = target
		}
	}
}

// git_filter_rule reports whether one object survives one filter. depth is the
// object's distance from the root tree of a commit carrying it, or -1 when it
// sits in no tree.
type git_filter_rule func(kind plumbing.ObjectType, size int64, depth int) bool

// git_filter_apply drops the objects a partial-clone filter excludes. An
// unimplemented specification is refused rather than ignored, since the client
// has been told we honour it. A filter never removes an object named as a want,
// only ones reached from them - otherwise a lazy fetch could never retrieve its
// blob.
func git_filter_apply(ctx context.Context, storage storer.Storer, objects []plumbing.Hash, specification string, wants []plumbing.Hash) ([]plumbing.Hash, error) {
	rules, measured, err := git_filter_parse(specification)
	if err != nil {
		return nil, err
	}
	requested := git_hash_set(wants)

	depths := map[plumbing.Hash]int{}
	if measured {
		if depths, err = git_object_depths(ctx, storage, objects); err != nil {
			return nil, err
		}
	}

	kept := make([]plumbing.Hash, 0, len(objects))
	for _, hash := range objects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if requested[hash] {
			kept = append(kept, hash)
			continue
		}
		object, err := storage.EncodedObject(plumbing.AnyObject, hash)
		if err != nil {
			return nil, err
		}
		depth, known := depths[hash]
		if !known {
			depth = -1
		}
		keep := true
		for _, rule := range rules {
			if !rule(object.Type(), object.Size(), depth) {
				keep = false
				break
			}
		}
		if keep {
			kept = append(kept, hash)
		}
	}
	return kept, nil
}

// git_filter_parse turns a filter specification into the rules an object has to
// satisfy, and reports whether any of them needs to know how deep an object
// sits - which costs a tree walk, so it is only paid for when asked.
func git_filter_parse(specification string) ([]git_filter_rule, bool, error) {
	// A combined filter omits an object that ANY of its parts omits, so the
	// parts simply concatenate.
	if rest, ok := strings.CutPrefix(specification, "combine:"); ok {
		var rules []git_filter_rule
		measured := false
		for _, part := range strings.Split(rest, "+") {
			decoded, err := url.QueryUnescape(part)
			if err != nil {
				return nil, false, fmt.Errorf("malformed combined filter %q", specification)
			}
			inner, needed, err := git_filter_parse(decoded)
			if err != nil {
				return nil, false, err
			}
			rules = append(rules, inner...)
			measured = measured || needed
		}
		return rules, measured, nil
	}

	switch {
	case specification == "blob:none":
		return []git_filter_rule{func(kind plumbing.ObjectType, _ int64, _ int) bool {
			return kind != plumbing.BlobObject
		}}, false, nil

	case strings.HasPrefix(specification, "blob:limit="):
		limit, err := git_filter_size(strings.TrimPrefix(specification, "blob:limit="))
		if err != nil {
			return nil, false, err
		}
		return []git_filter_rule{func(kind plumbing.ObjectType, size int64, _ int) bool {
			return kind != plumbing.BlobObject || size < limit
		}}, false, nil

	case strings.HasPrefix(specification, "tree:"):
		limit, err := strconv.Atoi(strings.TrimPrefix(specification, "tree:"))
		if err != nil || limit < 0 {
			return nil, false, fmt.Errorf("malformed filter %q", specification)
		}
		return []git_filter_rule{func(kind plumbing.ObjectType, _ int64, depth int) bool {
			if kind != plumbing.TreeObject && kind != plumbing.BlobObject {
				return true
			}
			return depth >= 0 && depth < limit
		}}, true, nil

	case strings.HasPrefix(specification, "object:type="):
		wanted, err := git_filter_kind(strings.TrimPrefix(specification, "object:type="))
		if err != nil {
			return nil, false, err
		}
		return []git_filter_rule{func(kind plumbing.ObjectType, _ int64, _ int) bool {
			return kind == wanted
		}}, false, nil
	}

	return nil, false, fmt.Errorf("unsupported filter %q", specification)
}

// git_filter_size reads a byte count, which a client may scale with k, m or g.
func git_filter_size(text string) (int64, error) {
	multiplier := int64(1)
	switch strings.ToLower(text[max(len(text)-1, 0):]) {
	case "k":
		multiplier = 1 << 10
	case "m":
		multiplier = 1 << 20
	case "g":
		multiplier = 1 << 30
	}
	if multiplier > 1 {
		text = text[:len(text)-1]
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("malformed size %q", text)
	}
	return value * multiplier, nil
}

// git_filter_kind reads an object type name.
func git_filter_kind(name string) (plumbing.ObjectType, error) {
	switch name {
	case "blob":
		return plumbing.BlobObject, nil
	case "tree":
		return plumbing.TreeObject, nil
	case "commit":
		return plumbing.CommitObject, nil
	case "tag":
		return plumbing.TagObject, nil
	}
	return plumbing.InvalidObject, fmt.Errorf("unknown object type %q", name)
}

// git_object_depths measures how far each tree and blob sits from the root tree
// of a commit carrying it: the root tree is 0, its own entries 1, and so on.
// An object reached by several paths takes the shallowest.
func git_object_depths(ctx context.Context, storage storer.Storer, objects []plumbing.Hash) (map[plumbing.Hash]int, error) {
	depths := map[plumbing.Hash]int{}
	err := git_walk_paths(ctx, storage, git_commit_roots(storage, objects), func(path string, hash plumbing.Hash) {
		depth := 0
		if path != "" {
			depth = strings.Count(path, "/") + 1
		}
		if current, seen := depths[hash]; !seen || depth < current {
			depths[hash] = depth
		}
	})
	return depths, err
}

// git_commit_roots picks the commits out of an object list. They are the roots
// of every tree the list carries.
func git_commit_roots(storage storer.Storer, objects []plumbing.Hash) []plumbing.Hash {
	var commits []plumbing.Hash
	for _, hash := range objects {
		if _, err := storage.EncodedObject(plumbing.CommitObject, hash); err == nil {
			commits = append(commits, hash)
		}
	}
	return commits
}

// git_include_tags adds any annotated tag whose target is already in the pack.
// That is what include-tag asks for: a clone taking a branch gets the tags on
// it without a second round trip.
func git_include_tags(storage storer.Storer, objects []plumbing.Hash) ([]plumbing.Hash, error) {
	iterator, err := storage.IterReferences()
	if err != nil {
		return nil, err
	}
	defer iterator.Close()

	sending := git_hash_set(objects)
	err = iterator.ForEach(func(reference *plumbing.Reference) error {
		if reference.Type() != plumbing.HashReference || !strings.HasPrefix(reference.Name().String(), "refs/tags/") {
			return nil
		}
		target, tags, err := git_peel(storage, reference.Hash())
		if err != nil || !sending[target] {
			return nil
		}
		for _, tag := range tags {
			if !sending[tag] {
				sending[tag] = true
				objects = append(objects, tag)
			}
		}
		return nil
	})
	return objects, err
}

// git_request is an upload-pack request: what the client wants, what it has,
// and how much history it asks for. Parsed here rather than by
// packp.UploadRequest.Decode, which holds a single Depth (so it cannot combine
// deepen-not with deepen-since) and rejects a "filter" line outright.
type git_request struct {
	capabilities *capability.List
	wants        []plumbing.Hash
	haves        []plumbing.Hash
	shallows     []plumbing.Hash // the client's own boundary: it holds these but nothing behind them
	depth        int             // deepen <n>: commits along any path, counting the tip as 1; 0 when absent
	relative     bool            // deepen-relative: depth counts from the client's boundary, not from the tips
	since        time.Time       // deepen-since
	exclude      []string        // deepen-not, one per line
	filter       string
	tags         bool // include-tag: send annotated tags whose target is in the pack
	done         bool
}

// deepening reports whether the client asked for a different amount of history
// than it currently holds. Only a deepening request gets a shallow-info section
// in the response - a client that merely declares its existing boundary is not
// expecting one and fails on the lines it did not ask for.
func (r *git_request) deepening() bool {
	return r.depth > 0 || !r.since.IsZero() || len(r.exclude) > 0
}

// shallow reports whether shallow history is involved at all, in either
// direction.
func (r *git_request) shallow() bool {
	return len(r.shallows) > 0 || r.deepening()
}

// git_exclusions_maximum is the most different deepen-not names one request
// may give. git sends one per --shallow-exclude it is given; a request body of
// up to git_negotiation_maximum compressed held hundreds of thousands, each
// read and resolved.
const git_exclusions_maximum = 64

// exclusion adds a deepen-not name, once however often it is given, and
// refuses one past git_exclusions_maximum.
func (r *git_request) exclusion(name string) error {
	for _, given := range r.exclude {
		if given == name {
			return nil
		}
	}
	if len(r.exclude) == git_exclusions_maximum {
		return fmt.Errorf("more than %d deepen-not lines", git_exclusions_maximum)
	}
	r.exclude = append(r.exclude, name)
	return nil
}

// git_request_decode reads a whole upload-pack request body in one pass: every
// line in the v0 grammar is tagged by its keyword, so the sections need not be
// tracked, and flush packets carry nothing and are skipped.
func git_request_decode(reader io.Reader) (*git_request, error) {
	request := &git_request{capabilities: capability.NewList()}
	scanner := pktline.NewScanner(reader)
	first := true

	for scanner.Scan() {
		line := strings.TrimSuffix(string(scanner.Bytes()), "\n")
		if line == "" {
			continue
		}
		keyword, argument, _ := strings.Cut(line, " ")

		switch keyword {
		case "want":
			// Capabilities ride on the first want line, after the hash.
			name, capabilities, _ := strings.Cut(argument, " ")
			hash, err := git_request_hash(name)
			if err != nil {
				return nil, err
			}
			request.wants = append(request.wants, hash)
			if first && capabilities != "" {
				if err := request.capabilities.Decode([]byte(capabilities)); err != nil {
					return nil, fmt.Errorf("invalid capabilities %q: %w", capabilities, err)
				}
				request.relative = request.capabilities.Supports(capability.DeepenRelative)
				request.tags = request.capabilities.Supports(capability.IncludeTag)
			}
			first = false

		case "have":
			hash, err := git_request_hash(argument)
			if err != nil {
				return nil, err
			}
			request.haves = append(request.haves, hash)

		case "shallow":
			hash, err := git_request_hash(argument)
			if err != nil {
				return nil, err
			}
			request.shallows = append(request.shallows, hash)

		case "deepen":
			depth, err := strconv.Atoi(argument)
			if err != nil || depth < 0 {
				return nil, fmt.Errorf("malformed depth %q", argument)
			}
			request.depth = depth

		case "deepen-since":
			seconds, err := strconv.ParseInt(argument, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("malformed deepen-since %q", argument)
			}
			request.since = time.Unix(seconds, 0).UTC()

		case "deepen-not":
			if err := request.exclusion(argument); err != nil {
				return nil, err
			}

		case "filter":
			request.filter = argument

		case "done":
			request.done = true

		default:
			return nil, fmt.Errorf("unexpected line %q", line)
		}
	}

	return request, scanner.Err()
}

// git_request_hash parses an object name: forty hexadecimal digits
// (git_object_name), not all zero, which names no object. plumbing.NewHash
// reports nothing for malformed input - it decodes the leading hexadecimal
// pairs and stops, so "aa" and 38 x's read as aa000... - so the text is
// checked here.
func git_request_hash(text string) (plumbing.Hash, error) {
	hash, ok := git_object_name(text)
	if !ok || hash.IsZero() {
		return plumbing.ZeroHash, fmt.Errorf("malformed object name %q", text)
	}
	return hash, nil
}

func git_info_refs(c *gin.Context, repo_path string, service string) bool {
	if service != "git-upload-pack" && service != "git-receive-pack" {
		c.String(http.StatusForbidden, "Service not enabled") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// A v2 advertisement carries no references at all, so it is answered
	// before any of the work below. Push stays on v0: its session is go-git's,
	// which has no v2 at all, and a client offered v0 simply uses it.
	if service == "git-upload-pack" && git_protocol_version(c) == 2 {
		return git_v2_advertise(c, service)
	}

	// Create endpoint for the repository path
	ep := &transport.Endpoint{Path: repo_path}
	ctx := context.Background()

	// Create appropriate session based on service and get advertised refs
	var refs *packp.AdvRefs
	if service == "git-upload-pack" {
		session, err := git_transport.NewUploadPackSession(ep, nil)
		if err != nil {
			info("git_info_refs: upload-pack session failed for %s: %v", repo_path, err)
			c.String(http.StatusInternalServerError, "Failed to create session") // i18n-ok: git protocol, read by the client not a person
			return true
		}
		defer session.Close()
		refs, err = session.AdvertisedReferencesContext(ctx)
		if err != nil {
			info("git_info_refs: upload-pack advertise refs failed for %s: %v", repo_path, err)
			c.String(http.StatusInternalServerError, "Failed to get refs") // i18n-ok: git protocol, read by the client not a person
			return true
		}
		git_upload_pack_advertise(refs.Capabilities)

		// go-git's advertisement carries no peeled refs, so an annotated tag gives
		// the client no way to see the commit behind it and `git ls-remote` shows no
		// "^{}" lines.
		if storage, err := (&git_loader{keep: true}).Load(ep); err == nil {
			git_advertise_peeled(storage, refs)
			git_close(storage)
		}
	} else {
		session, err := git_transport.NewReceivePackSession(ep, nil)
		if err != nil {
			info("git_info_refs: receive-pack session failed for %s: %v", repo_path, err)
			c.String(http.StatusInternalServerError, "Failed to create session") // i18n-ok: git protocol, read by the client not a person
			return true
		}
		defer session.Close()
		refs, err = session.AdvertisedReferencesContext(ctx)
		if err != nil {
			info("git_info_refs: receive-pack advertise refs failed for %s: %v", repo_path, err)
			c.String(http.StatusInternalServerError, "Failed to get refs") // i18n-ok: git protocol, read by the client not a person
			return true
		}
	}

	c.Status(http.StatusOK)
	c.Header("Content-Type", fmt.Sprintf("application/x-%s-advertisement", service))
	c.Header("Cache-Control", "no-cache")

	// Git protocol: first send a packet-line with the service name
	git_service := fmt.Sprintf("# service=%s\n", service)
	pkt_line := fmt.Sprintf("%04x%s0000", len(git_service)+4, git_service)
	c.Writer.WriteString(pkt_line)

	// Encode advertised refs
	if err := refs.Encode(c.Writer); err != nil {
		info("git_info_refs: failed to encode refs: %v", err)
	}

	return true
}

// Ceiling on a git-upload-pack request body. It carries want/have negotiation
// lines only — never repository content — so it stays small however large the
// repository is: at roughly 50 bytes a line this allows hundreds of thousands
// of them.
const git_negotiation_maximum = 16 << 20 // 16MB

// git_limited_reader fails once more than remaining bytes have been read,
// rather than truncating the way io.LimitReader does. Truncation would surface
// as a corrupt-object error from the pack decoder, hiding a size refusal behind
// a confusing failure.
type git_limited_reader struct {
	reader    io.Reader
	remaining int64
}

func (r *git_limited_reader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, fmt.Errorf("git request body exceeds the maximum accepted size")
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.reader.Read(p)
	r.remaining -= int64(n)
	return n, err
}

// git_storage_budget returns the storage the owner may still consume, clamped
// to a finite value (administrators are quota-exempt and report MaxInt64, but
// unbounded is the thing being bounded here). It returns 0 when there is no
// owner or the figure cannot be established, which callers read as "no push".
func git_storage_budget(owner *User) int64 {
	// user_storage_remaining dereferences the user to locate its storage
	// directory, so a missing owner must not reach it.
	if owner == nil {
		return 0
	}
	remaining, err := user_storage_remaining(owner)
	if err != nil || remaining <= 0 {
		return 0
	}
	if remaining > file_maximum_storage {
		remaining = file_maximum_storage
	}
	return remaining
}

// git_storage_room is what owner may still store, measured for a push whose
// pack, held bytes, was in its staging directory by landed. A walk of the
// owner's storage begun since then counted that pack, which is not stored
// yet, so it is given back; one begun before counted none of it, or some,
// and nothing is given back.
func git_storage_room(owner *User, held int64, landed time.Time) int64 {
	remaining := git_storage_budget(owner)
	if held <= 0 || remaining >= file_maximum_storage {
		return remaining
	}
	figure := storage_figure_of(owner.UID)
	figure.lock.Lock()
	walked := figure.measured.After(landed)
	figure.lock.Unlock()
	if !walked {
		return remaining
	}
	// Measured afresh: git_storage_budget answers none for a pack that took
	// the figure past the quota, and that pack's own bytes are given back.
	remaining, err := user_storage_remaining(owner)
	if err != nil {
		return 0
	}
	return min(max(remaining+held, 0), file_maximum_storage)
}

// git_budget_needed reports whether a service spends the owner's storage budget.
// Only receive-pack does, and git_request_maximum below is the reason: it
// answers the fixed negotiation ceiling for everything else without reading the
// budget at all. The two are pinned together by a test, so a service that starts
// spending the budget is not left without one.
func git_budget_needed(service string) bool {
	return service == "git-receive-pack"
}

// git_request_maximum returns the largest request body this service may send. A
// receive-pack body becomes repository content, so it is bounded by the owner's
// remaining storage; upload-pack negotiation is never stored and gets the fixed
// ceiling above. This bounds the pack as sent - git_receive meters what it
// decodes to.
func git_request_maximum(service string, budget int64) int64 {
	if service != "git-receive-pack" {
		return git_negotiation_maximum
	}
	// No owner, or no room left, still has to allow the small bodies: the
	// flush-packet authentication probe and a delete-only push carry no pack.
	// The decode meter is what refuses content in that state.
	if budget <= 0 {
		return git_negotiation_maximum
	}
	// The quota alone is not a bound: a fresh account's is the whole allowance.
	if budget > git_push_maximum {
		return git_push_maximum
	}
	return budget
}

// git_service_rpc handles POST /git-upload-pack and /git-receive-pack. owner
// holds the repository; pusher is who authenticated, nil for nobody.
func git_service_rpc(c *gin.Context, repo_path string, service string, owner *User, pusher *User) bool {
	// Bound the request body. A pushed pack takes more than web_body_limit's
	// general cap, so this replaces it on the client's own reader; the gzip
	// expansion is bounded below, or any client allowed to fetch could send a
	// decompression bomb.
	//
	// Only receive-pack spends the budget: git_request_maximum answers the fixed
	// negotiation ceiling for every other service without reading it. Measuring
	// it anyway walked the owner's whole storage directory on every fetch,
	// including the anonymous ones the public git route admits, and threw the
	// answer away.
	budget := int64(0)
	if git_budget_needed(service) {
		budget = git_storage_budget(owner)
	}
	maximum := git_request_maximum(service, budget)
	c.Request.Body = http.MaxBytesReader(c.Writer, web_body_original(c), maximum)

	// Handle gzip compressed request body
	var reader io.ReadCloser = c.Request.Body
	if c.GetHeader("Content-Encoding") == "gzip" {
		gz_reader, err := gzip.NewReader(c.Request.Body)
		if err != nil {
			c.String(http.StatusBadRequest, "Invalid gzip data") // i18n-ok: git protocol, read by the client not a person
			return true
		}
		defer gz_reader.Close()
		// Bound the decompressed stream too: the cap above limits what the
		// client sends, not what it expands to.
		reader = io.NopCloser(&git_limited_reader{reader: gz_reader, remaining: maximum})
	}

	// A request whose body exceeds the client's http.postBuffer cannot be
	// replayed on an authentication challenge, so git first sends a probe
	// request containing a single flush packet to settle authentication.
	// git-http-backend answers it with an empty success; go-git's decoders
	// reject the bare flush, so answer it here before dispatching.
	buffered := bufio.NewReader(reader)
	head, _ := buffered.Peek(4)
	if string(head) == "0000" {
		c.Status(http.StatusOK)
		c.Header("Content-Type", fmt.Sprintf("application/x-%s-result", service))
		c.Header("Cache-Control", "no-cache")
		return true
	}
	reader = io.NopCloser(buffered)

	if service == "git-upload-pack" {
		if git_protocol_version(c) == 2 {
			return git_v2_serve(c, repo_path, reader)
		}
		return git_upload_pack(c, repo_path, reader)
	}
	return git_receive_pack(c, repo_path, reader, owner, pusher, budget)
}

// Protocol version 2 ---------------------------------------------------------

// git_protocol_version reads the version a client asked for from the
// Git-Protocol header's colon-separated parameters. An unknown version is
// answered in v0, the documented fallback.
func git_protocol_version(c *gin.Context) int {
	for _, parameter := range strings.Split(c.GetHeader("Git-Protocol"), ":") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(parameter), "version="); ok {
			if version, err := strconv.Atoi(value); err == nil {
				return version
			}
		}
	}
	return 0
}

// git_v2_advertise answers the opening info/refs request in protocol v2: a
// version line and the commands this server implements, and notably NOT the
// references. That omission is the point - v0 sends every ref on every
// connection, tens of kilobytes before an object moves; in v2 the client asks.
func git_v2_advertise(c *gin.Context, service string) bool {
	c.Status(http.StatusOK)
	c.Header("Content-Type", fmt.Sprintf("application/x-%s-advertisement", service))
	c.Header("Cache-Control", "no-cache")

	encoder := pktline.NewEncoder(c.Writer)
	// The service line is v0's framing, but a v2 client steps over it when it
	// is there and reads the version line behind it, so one shape serves both
	// and any smart-HTTP intermediary still sees what it expects.
	encoder.Encodef("# service=%s\n", service)
	encoder.Flush()

	encoder.Encodef("version 2\n")
	// The agent value may not be empty, and build_version is stamped in by the
	// linker - it is blank in any build that did not go through the Makefile.
	version := build_version
	if version == "" {
		version = "unknown"
	}
	encoder.Encodef("agent=mochi/%s\n", version)
	encoder.Encodef("ls-refs\n")
	// Only features beyond the base fetch arguments are named here: shallow
	// covers the whole deepen family, filter is partial clone. thin-pack,
	// no-progress, ofs-delta and include-tag are base arguments in v2 and are
	// not advertised.
	encoder.Encodef("fetch=shallow filter\n")
	encoder.Encodef("object-format=sha1\n")
	encoder.Flush()
	return true
}

// Packet kinds git_pktline distinguishes. v2 gives 0001 and 0002 meanings that
// v0 never had.
const (
	git_packet_data = iota
	git_packet_flush
	git_packet_delimiter
	git_packet_end
)

// git_pktline reads packet lines, telling the special packets apart. go-git's
// scanner was written for v0, where a length of 1 or 2 cannot occur, and
// rejects a delimiter packet as an invalid length.
type git_pktline struct {
	reader *bufio.Reader
}

// next returns the next packet's payload with its trailing newline removed, or
// an empty payload and the kind of special packet that was found.
func (p *git_pktline) next() (string, int, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(p.reader, header); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return "", git_packet_end, nil
		}
		return "", git_packet_data, err
	}

	length, err := strconv.ParseInt(string(header), 16, 32)
	if err != nil {
		return "", git_packet_data, fmt.Errorf("malformed packet length %q", header)
	}
	switch length {
	case 0:
		return "", git_packet_flush, nil
	case 1:
		return "", git_packet_delimiter, nil
	case 2:
		return "", git_packet_end, nil
	}
	if length < 4 || length > 65524 {
		return "", git_packet_data, fmt.Errorf("packet length %d out of range", length)
	}

	payload := make([]byte, length-4)
	if _, err := io.ReadFull(p.reader, payload); err != nil {
		return "", git_packet_data, err
	}
	return strings.TrimSuffix(string(payload), "\n"), git_packet_data, nil
}

// git_v2_delimiter writes a delimiter packet, which separates the sections of a
// v2 response. go-git's encoder has no notion of one.
func git_v2_delimiter(writer io.Writer) error {
	_, err := writer.Write([]byte("0001"))
	return err
}

// git_v2_command is a v2 request: one command, and the arguments that follow
// the delimiter packet.
type git_v2_command struct {
	name      string
	arguments []string
}

// git_v2_decode reads a v2 command request. Before the delimiter the client
// names the command and the capabilities it is using; after it come the
// command's own arguments.
func git_v2_decode(reader io.Reader) (*git_v2_command, error) {
	lines := &git_pktline{reader: bufio.NewReader(reader)}
	command := &git_v2_command{}
	arguments := false

	for {
		payload, kind, err := lines.next()
		if err != nil {
			return nil, err
		}
		switch kind {
		case git_packet_data:
			if arguments {
				command.arguments = append(command.arguments, payload)
				continue
			}
			if name, ok := strings.CutPrefix(payload, "command="); ok {
				command.name = name
			}
			// Anything else before the delimiter is a capability the client
			// is using - agent, object-format - and none of them change what
			// this server does.
		case git_packet_delimiter:
			arguments = true
		case git_packet_flush, git_packet_end:
			if command.name == "" {
				return nil, fmt.Errorf("request names no command")
			}
			return command, nil
		}
	}
}

// git_v2_serve dispatches one v2 command.
func git_v2_serve(c *gin.Context, repo_path string, reader io.ReadCloser) bool {
	storage, err := (&git_loader{keep: true}).Load(&transport.Endpoint{Path: repo_path})
	if err != nil {
		info("git_v2_serve: cannot load %s: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Failed to open repository") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	defer git_close(storage)

	command, err := git_v2_decode(reader)
	if err != nil {
		c.String(http.StatusBadRequest, "Failed to decode request: %v", err) // i18n-ok: git protocol, read by the client not a person
		return true
	}

	switch command.name {
	case "ls-refs":
		return git_v2_ls_refs(c, storage, command.arguments)
	case "fetch":
		return git_v2_fetch(c, storage, repo_path, command.arguments)
	}
	c.String(http.StatusBadRequest, "Unknown command %q", command.name) // i18n-ok: git protocol, read by the client not a person
	return true
}

// git_v2_ls_refs answers the v2 reference advertisement, which unlike v0's is
// asked for explicitly and can be narrowed to the refs the client cares about.
func git_v2_ls_refs(c *gin.Context, storage storer.Storer, arguments []string) bool {
	var prefixes []string
	peel, symrefs := false, false
	for _, argument := range arguments {
		switch {
		case argument == "peel":
			peel = true
		case argument == "symrefs":
			symrefs = true
		case strings.HasPrefix(argument, "ref-prefix "):
			prefixes = append(prefixes, strings.TrimPrefix(argument, "ref-prefix "))
		}
	}

	type advertised struct {
		name   string
		hash   plumbing.Hash
		target string
		peeled plumbing.Hash
	}
	var refs []advertised

	wanted := func(name string) bool {
		if len(prefixes) == 0 {
			return true
		}
		for _, prefix := range prefixes {
			if strings.HasPrefix(name, prefix) {
				return true
			}
		}
		return false
	}

	// HEAD comes first and is the one ref that is normally symbolic, so the
	// client learns which branch a fresh clone should check out.
	if head, err := storage.Reference(plumbing.HEAD); err == nil && wanted("HEAD") {
		entry := advertised{name: "HEAD"}
		if head.Type() == plumbing.SymbolicReference {
			if symrefs {
				entry.target = head.Target().String()
			}
			resolved, err := storer.ResolveReference(storage, head.Target())
			if err == nil && resolved != nil {
				entry.hash = resolved.Hash()
			}
		} else {
			entry.hash = head.Hash()
		}
		// A HEAD pointing at a branch with no commits yet has nothing to
		// advertise, and this server does not offer the unborn feature.
		if !entry.hash.IsZero() {
			refs = append(refs, entry)
		}
	}

	iterator, err := storage.IterReferences()
	if err != nil {
		info("git_v2_ls_refs: cannot iterate references: %v", err)
		c.String(http.StatusInternalServerError, "Failed to get refs") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	err = iterator.ForEach(func(reference *plumbing.Reference) error {
		name := reference.Name().String()
		if reference.Type() != plumbing.HashReference || name == "HEAD" || !wanted(name) {
			return nil
		}
		entry := advertised{name: name, hash: reference.Hash()}
		if peel {
			// A peeled line names what an annotated tag ultimately points at,
			// so the client can tell a tag object from the commit it tags
			// without fetching it first.
			if target, tags, err := git_peel(storage, reference.Hash()); err == nil && len(tags) > 0 {
				entry.peeled = target
			}
		}
		refs = append(refs, entry)
		return nil
	})
	iterator.Close()
	if err != nil {
		info("git_v2_ls_refs: cannot read references: %v", err)
		c.String(http.StatusInternalServerError, "Failed to get refs") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// HEAD stays at the front; the rest go in name order so the same
	// repository advertises the same way twice.
	sort.SliceStable(refs, func(i, j int) bool {
		if refs[i].name == "HEAD" || refs[j].name == "HEAD" {
			return refs[i].name == "HEAD" && refs[j].name != "HEAD"
		}
		return refs[i].name < refs[j].name
	})

	c.Status(http.StatusOK)
	c.Header("Content-Type", "application/x-git-upload-pack-result")
	c.Header("Cache-Control", "no-cache")

	encoder := pktline.NewEncoder(c.Writer)
	for _, entry := range refs {
		line := entry.hash.String() + " " + entry.name
		if entry.target != "" {
			line += " symref-target:" + entry.target
		}
		if !entry.peeled.IsZero() {
			line += " peeled:" + entry.peeled.String()
		}
		encoder.Encodef("%s\n", line)
	}
	encoder.Flush()
	return true
}

// git_v2_fetch answers the v2 fetch command.
func git_v2_fetch(c *gin.Context, storage storer.Storer, repo_path string, arguments []string) bool {
	request, err := git_v2_fetch_request(arguments)
	if err != nil {
		c.String(http.StatusBadRequest, "Failed to decode request: %v", err) // i18n-ok: git protocol, read by the client not a person
		return true
	}
	if len(request.wants) == 0 {
		c.String(http.StatusBadRequest, "Request asks for nothing") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	var known []plumbing.Hash
	for _, have := range request.haves {
		if storage.HasEncodedObject(have) != nil {
			continue
		}
		commit, _, err := git_peel(storage, have)
		if err != nil {
			continue
		}
		known = append(known, commit)
	}

	// "ready" says a pack can be built from what has been found in common, and
	// commits this response to carrying it. Without it the client keeps offering
	// haves until it runs out.
	ready := !request.done && len(known) > 0

	selection, err := git_upload_pack_select(c.Request.Context(), storage, request, known, request.done || ready)
	if err != nil {
		info("git_v2_fetch: selecting objects for %s failed: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Upload pack failed") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	c.Status(http.StatusOK)
	c.Header("Content-Type", "application/x-git-upload-pack-result")
	c.Header("Cache-Control", "no-cache")
	encoder := pktline.NewEncoder(c.Writer)

	// The acknowledgements section is omitted entirely once the client has
	// said "done" - the specification requires that - and is the whole
	// response while negotiation has not converged.
	if !request.done {
		encoder.Encodef("acknowledgments\n")
		if !ready {
			encoder.Encodef("NAK\n")
			encoder.Flush()
			return true
		}
		for _, hash := range known {
			encoder.Encodef("ACK %s\n", hash.String())
		}
		encoder.Encodef("ready\n")
		git_v2_delimiter(c.Writer)
	}

	if selection.update != nil {
		encoder.Encodef("shallow-info\n")
		for _, hash := range selection.update.Shallows {
			encoder.Encodef("shallow %s\n", hash.String())
		}
		for _, hash := range selection.update.Unshallows {
			encoder.Encodef("unshallow %s\n", hash.String())
		}
		git_v2_delimiter(c.Writer)
	}

	encoder.Encodef("packfile\n")

	// v2 always multiplexes the packfile section, so the band is not something
	// the client opts into here; git_v2_fetch_request sets the capability.
	band := git_band_open(c.Writer, request.capabilities)
	band.message("Enumerating objects: %d, done.\n", len(selection.objects))
	if err := git_upload_pack_send(c.Request.Context(), band, storage, selection); err != nil {
		info("git_v2_fetch: encoding the packfile for %s failed: %v", repo_path, err)
		band.fail("packfile generation failed")
	}
	band.close()
	git_repack_read(repo_path)
	return true
}

// git_v2_fetch_request turns v2 argument lines into the same request the v0
// decoder produces, so the history walk, the shallow boundary, the filter and
// the pack are one implementation serving both protocols.
func git_v2_fetch_request(arguments []string) (*git_request, error) {
	request := &git_request{capabilities: capability.NewList()}
	// The packfile section of a v2 response is always multiplexed.
	request.capabilities.Add(capability.Sideband64k)

	for _, argument := range arguments {
		keyword, value, _ := strings.Cut(argument, " ")
		switch keyword {
		case "want":
			hash, err := git_request_hash(value)
			if err != nil {
				return nil, err
			}
			request.wants = append(request.wants, hash)

		case "have":
			hash, err := git_request_hash(value)
			if err != nil {
				return nil, err
			}
			request.haves = append(request.haves, hash)

		case "shallow":
			hash, err := git_request_hash(value)
			if err != nil {
				return nil, err
			}
			request.shallows = append(request.shallows, hash)

		case "deepen":
			depth, err := strconv.Atoi(value)
			if err != nil || depth < 0 {
				return nil, fmt.Errorf("malformed depth %q", value)
			}
			request.depth = depth

		case "deepen-since":
			seconds, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("malformed deepen-since %q", value)
			}
			request.since = time.Unix(seconds, 0).UTC()

		case "deepen-not":
			if err := request.exclusion(value); err != nil {
				return nil, err
			}

		case "deepen-relative":
			request.relative = true

		case "filter":
			request.filter = value

		case "done":
			request.done = true

		case "thin-pack":
			request.capabilities.Add(capability.ThinPack)

		case "no-progress":
			request.capabilities.Add(capability.NoProgress)

		case "include-tag":
			request.tags = true

		case "ofs-delta":
			// The pack encoder uses offset deltas within a pack already, and
			// falls back to reference deltas only for a thin pack's outside
			// bases, where an offset cannot reach.

		default:
			return nil, fmt.Errorf("unexpected argument %q", argument)
		}
	}
	return request, nil
}

// git_selection is what a fetch decided to do: the objects to send, and - when
// the client asked about shallow history - where its history now stops.
type git_selection struct {
	objects []plumbing.Hash
	update  *packp.ShallowUpdate
	edges   []plumbing.Hash // the commits the client holds where the pack's history meets its own
	thin    bool            // the client will resolve deltas against bases the pack does not carry
	cut     bool            // the request deepens to a depth, date or exclusion, so history stops short
}

// git_upload_pack_select decides what a fetch sends. pack is false for an
// exploratory negotiation round, which still needs the shallow boundary
// answered but must not pay for the object walk that would build a packfile.
func git_upload_pack_select(ctx context.Context, storage storer.Storer, request *git_request, known []plumbing.Hash, pack bool) (*git_selection, error) {
	selection := &git_selection{
		thin: request.capabilities.Supports(capability.ThinPack),
		cut:  request.deepening(),
	}

	if !request.shallow() {
		if !pack {
			return selection, nil
		}
		// A clone holds nothing, so everything the wants reach goes: every
		// commit behind them, and what their trees reach.
		if len(known) == 0 {
			tips, tags, named, err := git_wants(storage, request.wants)
			if err != nil {
				return nil, err
			}
			commits, _, err := git_history(ctx, storage, tips, nil, nil)
			if err != nil {
				return nil, err
			}
			if selection.objects, err = git_objects(ctx, storage, commits, nil, tags, named); err != nil {
				return nil, err
			}
			return selection, git_upload_pack_trim(ctx, storage, request, selection)
		}
		// The ordinary case, walked as git walks it: the commits the wants
		// reach and the haves do not, then what their trees reach less what
		// the client holds where its history meets them. Expanding everything
		// the haves reach instead cost a fetch of one commit the whole
		// history's objects, read twice.
		tips, tags, named, err := git_wants(storage, request.wants)
		if err != nil {
			return nil, err
		}
		wanted, held, err := git_fetch_commits(ctx, storage, tips, known)
		if err != nil {
			return nil, err
		}
		edge, err := git_edges(storage, wanted, held)
		if err != nil {
			return nil, err
		}
		selection.edges = edge
		if selection.objects, err = git_objects(ctx, storage, wanted, edge, tags, named); err != nil {
			return nil, err
		}
		return selection, git_upload_pack_trim(ctx, storage, request, selection)
	}

	tips, tags, named, err := git_wants(storage, request.wants)
	if err != nil {
		return nil, err
	}

	// Only a deepening request gets a shallow list. A client that merely
	// declared its existing boundary is not expecting one and treats the lines
	// it did not ask for as a protocol error.
	var included []plumbing.Hash
	if request.deepening() {
		var boundary []plumbing.Hash
		if included, boundary, err = git_upload_pack_history(ctx, storage, request, tips); err != nil {
			return nil, err
		}
		edge := git_hash_set(boundary)
		reached := git_hash_set(included)
		selection.update = &packp.ShallowUpdate{Shallows: boundary}
		for _, hash := range request.shallows {
			if reached[hash] && !edge[hash] {
				selection.update.Unshallows = append(selection.update.Unshallows, hash)
			}
		}
	}

	if !pack {
		return selection, nil
	}

	// What the client already holds, its own boundary respected. A walk that
	// ran past that boundary would conclude it has objects it does not, and
	// the pack would arrive missing them.
	held, _, err := git_history(ctx, storage, known, git_hash_set(request.shallows), nil)
	if err != nil {
		return nil, err
	}
	holds := git_hash_set(held)

	// A client keeping its boundary - a plain fetch in a shallow clone - is
	// sent what the wants reach short of what it holds, as git's server walks
	// it: from the wants until the client's history, its shallow commits taken
	// as having no parents. Walking every commit the wants reach sent one new
	// commit of a long history with the whole history behind it. A side branch
	// merged in from below the client's boundary is not held, so its history
	// is walked and sent, as git sends it.
	if !request.deepening() {
		cut := git_hash_set(request.shallows)
		for _, hash := range held {
			cut[hash] = true
		}
		reached, _, err := git_history(ctx, storage, tips, cut, nil)
		if err != nil {
			return nil, err
		}
		for _, hash := range reached {
			if !holds[hash] {
				included = append(included, hash)
			}
		}
	}

	edge, err := git_edges(storage, included, holds)
	if err != nil {
		return nil, err
	}
	// The commits the client offered are edges too, wherever they sit, as
	// git takes them for a shallow client: it holds each one's whole tree,
	// and the history a shallow fetch carries need not meet its own at all -
	// another branch, forked below where the client's history stops, is sent
	// as just its newest commits.
	seen := git_hash_set(edge)
	for _, hash := range known {
		if !seen[hash] {
			seen[hash] = true
			edge = append(edge, hash)
		}
	}
	selection.edges = edge
	if selection.objects, err = git_objects(ctx, storage, included, edge, tags, named); err != nil {
		return nil, err
	}
	return selection, git_upload_pack_trim(ctx, storage, request, selection)
}

// git_wants sorts a fetch's wants. A commit is a tip to walk history from; a
// want naming an annotated tag is peeled, however long the chain of tags, and
// the tag objects walked through travel alongside what they name. A blob or tree is content to include, not
// a tip to walk from - that is how a partial clone comes back for an object -
// and so is a blob or tree a tag names.
func git_wants(storage storer.EncodedObjectStorer, wants []plumbing.Hash) (tips, tags, named []plumbing.Hash, err error) {
	for _, want := range wants {
		target, kind, walked, err := git_peel_object(storage, want, 0)
		if err != nil {
			return nil, nil, nil, err
		}
		tags = append(tags, walked...)
		if kind == plumbing.CommitObject {
			tips = append(tips, target)
		} else {
			named = append(named, target)
		}
	}
	return tips, tags, named, nil
}

// git_fetch_commits walks what a fetch asks for against what the client says
// it holds, as git's own walk does (git_paint): it answers the commits the
// tips reach and the haves do not, and those the walk found the haves reach.
// A commit a have reaches is one the client holds, with its whole history and
// every tree, since a client whose history stops short takes the shallow path
// instead. The walk reads the new history and a little past where it meets
// the client's, not the client's whole history. Every commit the tips reach
// that is not among those answered is one the haves reach.
func git_fetch_commits(ctx context.Context, storage storer.EncodedObjectStorer, tips, haves []plumbing.Hash) (wanted []plumbing.Hash, held map[plumbing.Hash]bool, err error) {
	load := func(hash plumbing.Hash) (*object.Commit, error) {
		return object.GetCommit(storage, hash)
	}
	commits := func(hashes []plumbing.Hash) ([]*object.Commit, error) {
		loaded := make([]*object.Commit, 0, len(hashes))
		for _, hash := range hashes {
			commit, err := load(hash)
			if err != nil {
				return nil, err
			}
			loaded = append(loaded, commit)
		}
		return loaded, nil
	}
	heads, err := commits(tips)
	if err != nil {
		return nil, nil, err
	}
	bases, err := commits(haves)
	if err != nil {
		return nil, nil, err
	}

	// No limit: a walk cut short would leave commits the client lacks out of
	// the pack.
	marks, order, _, _, err := git_paint(ctx, load, heads, bases, 0)
	if err != nil {
		return nil, nil, err
	}
	held = map[plumbing.Hash]bool{}
	for hash, side := range marks {
		if side&git_from_base != 0 {
			held[hash] = true
		}
	}
	for _, hash := range order {
		if marks[hash] == git_from_head {
			wanted = append(wanted, hash)
		}
	}
	return wanted, held, nil
}

// git_edges returns the commits the client holds where the history a pack
// carries meets its own: any of commits it holds, and their parents it holds.
// What their trees reach is left out of the pack. An object the client holds
// only further back in its history is sent again, as git sends it: a pack may
// carry more than the client lacks, never less.
func git_edges(storage storer.EncodedObjectStorer, commits []plumbing.Hash, held map[plumbing.Hash]bool) ([]plumbing.Hash, error) {
	if len(held) == 0 {
		return nil, nil
	}
	var edges []plumbing.Hash
	seen := map[plumbing.Hash]bool{}
	add := func(hash plumbing.Hash) {
		if held[hash] && !seen[hash] {
			seen[hash] = true
			edges = append(edges, hash)
		}
	}
	for _, hash := range commits {
		add(hash)
		commit, err := object.GetCommit(storage, hash)
		if err != nil {
			return nil, err
		}
		for _, parent := range commit.ParentHashes {
			add(parent)
		}
	}
	return edges, nil
}

// git_upload_pack_trim adds the tags include-tag asked to travel with the pack,
// drops whatever a partial-clone filter excludes, and settles the order. Tags
// first, since a filter is entitled to remove one again.
func git_upload_pack_trim(ctx context.Context, storage storer.Storer, request *git_request, selection *git_selection) error {
	var err error
	if request.tags {
		if selection.objects, err = git_include_tags(storage, selection.objects); err != nil {
			return err
		}
	}
	if request.filter != "" {
		if selection.objects, err = git_filter_apply(ctx, storage, selection.objects, request.filter, request.wants); err != nil {
			return err
		}
	}
	git_sort_hashes(selection.objects)
	return nil
}

// git_sort_hashes puts an object list in a stable order. The pack is written
// from it in order, and revlist returns its result by iterating a Go map, so
// without this two identical fetches produce different bytes.
func git_sort_hashes(hashes []plumbing.Hash) {
	sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
}

// git_upload_pack_history works out which commits a shallow fetch covers, and
// which of them end up on the boundary.
func git_upload_pack_history(ctx context.Context, storage storer.Storer, request *git_request, tips []plumbing.Hash) (included, boundary []plumbing.Hash, err error) {
	// deepen-relative measures depth from where the client's history stops, so the
	// new boundary comes from its shallow commits first. Counting a shallow commit
	// itself as 1, depth+1 adds exactly the generations asked for.
	if request.relative && request.depth > 0 && len(request.shallows) > 0 {
		_, edge, err := git_history(ctx, storage, request.shallows, nil, git_depth_limit(request.depth+1))
		if err != nil {
			return nil, nil, err
		}
		return git_history(ctx, storage, tips, git_hash_set(edge), nil)
	}

	follow, err := git_upload_pack_limit(ctx, storage, request)
	if err != nil {
		return nil, nil, err
	}
	return git_history(ctx, storage, tips, nil, follow)
}

// git_upload_pack_limit builds the rule deciding how far back a deepening
// request reaches. It returns nil when the client named no limit at all, which
// means walk the whole history - `git fetch --unshallow` arrives as a depth of
// 2147483647 and amounts to the same thing.
func git_upload_pack_limit(ctx context.Context, storage storer.Storer, request *git_request) (func(*object.Commit, int) bool, error) {
	var excluded map[plumbing.Hash]bool
	if len(request.exclude) > 0 {
		var err error
		if excluded, err = git_excluded(ctx, storage, request.exclude); err != nil {
			return nil, err
		}
	}
	depth, since := request.depth, request.since
	if depth == 0 && since.IsZero() && excluded == nil {
		return nil, nil
	}
	return func(parent *object.Commit, reached int) bool {
		if depth > 0 && reached > depth {
			return false
		}
		if !since.IsZero() && parent.Committer.When.Before(since) {
			return false
		}
		return !excluded[parent.Hash]
	}, nil
}

// git_depth_limit stops a walk a fixed number of commits along any path.
func git_depth_limit(depth int) func(*object.Commit, int) bool {
	return func(_ *object.Commit, reached int) bool { return reached <= depth }
}

// git_excluded resolves the refs a deepen-not names and returns every commit
// reachable from them: --shallow-exclude means "stop where this history begins".
// The history is walked once from all of them together, however many name the
// same commit, so its cost is one walk whatever the request says.
func git_excluded(ctx context.Context, storage storer.Storer, refs []string) (map[plumbing.Hash]bool, error) {
	var roots []plumbing.Hash
	named := map[plumbing.Hash]bool{}
	for _, name := range refs {
		hash, err := git_reference_hash(storage, name)
		if err != nil {
			return nil, err
		}
		commit, _, err := git_peel(storage, hash)
		if err != nil {
			return nil, err
		}
		if !named[commit] {
			named[commit] = true
			roots = append(roots, commit)
		}
	}
	reached, _, err := git_history(ctx, storage, roots, nil, nil)
	if err != nil {
		return nil, err
	}
	return git_hash_set(reached), nil
}

// git_reference_hash resolves a name the client gave, trying the abbreviations
// git itself accepts before falling back to reading it as an object name.
func git_reference_hash(storage storer.ReferenceStorer, name string) (plumbing.Hash, error) {
	for _, candidate := range []string{name, "refs/" + name, "refs/tags/" + name, "refs/heads/" + name} {
		reference, err := storer.ResolveReference(storage, plumbing.ReferenceName(candidate))
		if err == nil && reference != nil {
			return reference.Hash(), nil
		}
	}
	if hash, err := git_request_hash(name); err == nil {
		return hash, nil
	}
	return plumbing.ZeroHash, fmt.Errorf("cannot resolve %q", name)
}

// git_history walks back from roots and returns the commits reached, plus the
// boundary: those with a parent that is not itself reached. A boundary commit
// is what a "shallow" line names - the client is told its history stops there.
//
// follow decides each parent edge, given the parent and its distance from a
// root, counting a root as 1; nil follows every edge. Commits in cut are
// grafted roots: they are reached, but nothing behind them is. The walk stops
// with ctx's error once ctx is done, so a request whose client has gone does
// not walk on to the end of the history.
func git_history(
	ctx context.Context,
	storage storer.EncodedObjectStorer,
	roots []plumbing.Hash,
	cut map[plumbing.Hash]bool,
	follow func(parent *object.Commit, depth int) bool,
) (reached []plumbing.Hash, boundary []plumbing.Hash, err error) {
	type step struct {
		hash  plumbing.Hash
		depth int
	}

	parents := map[plumbing.Hash][]plumbing.Hash{}
	included := map[plumbing.Hash]bool{}
	// Parents read to ask follow about them, kept until they are walked so
	// each commit is read once.
	loaded := map[plumbing.Hash]*object.Commit{}
	queue := make([]step, 0, len(roots))
	for _, root := range roots {
		queue = append(queue, step{hash: root, depth: 1})
	}

	// Breadth first, so the first time a commit is taken off the queue is by
	// its shortest path from a root. A depth limit that saw a longer path
	// first would cut away history the client asked for.
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		current := queue[0]
		queue = queue[1:]
		if included[current.hash] {
			continue
		}
		commit, ok := loaded[current.hash]
		if ok {
			delete(loaded, current.hash)
		} else if commit, err = object.GetCommit(storage, current.hash); err != nil {
			return nil, nil, err
		}
		included[current.hash] = true
		reached = append(reached, current.hash)
		parents[current.hash] = commit.ParentHashes

		if cut[current.hash] {
			continue
		}
		for _, parent := range commit.ParentHashes {
			if included[parent] {
				continue
			}
			ancestor, ok := loaded[parent]
			if !ok {
				if ancestor, err = object.GetCommit(storage, parent); err != nil {
					// A parent this repository does not hold ends the
					// history here as surely as a depth limit does.
					continue
				}
			}
			if follow != nil && !follow(ancestor, current.depth+1) {
				continue
			}
			loaded[parent] = ancestor
			queue = append(queue, step{hash: parent, depth: current.depth + 1})
		}
	}

	// The boundary can only be settled once the whole reachable set is known:
	// a parent refused along one path may well arrive by a shorter one, and a
	// commit is only shallow if NO path reached its parent.
	for _, hash := range reached {
		for _, parent := range parents[hash] {
			if !included[parent] {
				boundary = append(boundary, hash)
				break
			}
		}
	}
	return reached, boundary, nil
}

// git_objects turns the commits a pack carries into the objects to send: what
// their trees reach and the edge commits' trees do not (git_edges), plus the
// commits and tag objects. Only trees are walked, never parents - the caller
// has already decided which commits are in play.
func git_objects(ctx context.Context, storage storer.Storer, wanted, edge, tags, named []plumbing.Hash) ([]plumbing.Hash, error) {
	edge_trees, err := git_trees(storage, edge)
	if err != nil {
		return nil, err
	}
	wanted_trees, err := git_trees(storage, wanted)
	if err != nil {
		return nil, err
	}
	// The edge trees are expanded into everything they reach, once, and the
	// wanted trees walked against that. Only trees go in, so neither walk
	// reaches a parent commit the client does not hold. Objects named
	// directly by the client are walked the same way, so a tree asked for by
	// name brings what it contains.
	walked := map[plumbing.Hash]bool{}
	if _, err := git_tree_objects(ctx, storage, edge_trees, walked, true); err != nil {
		return nil, err
	}
	objects, err := git_tree_objects(ctx, storage, append(wanted_trees, named...), walked, false)
	if err != nil {
		return nil, err
	}

	// Only trees were walked, so the commits and tags are not in the list yet.
	seen := git_hash_set(edge)
	for _, hash := range append(append([]plumbing.Hash{}, wanted...), tags...) {
		if !seen[hash] {
			seen[hash] = true
			objects = append(objects, hash)
		}
	}
	return objects, nil
}

// git_tree_objects answers the trees and blobs roots reach that seen does not
// hold, adding each to seen, and stops with ctx's error once ctx is done. A
// root is a tree or a blob. A tree's entries are followed by their mode, so a
// blob is named without being read, and a submodule's entry - a commit in
// another repository - is left out. With absent set an object the store does
// not hold is passed over, for the client's side of a fetch, which revlist
// read the same way; without it, it fails the walk.
func git_tree_objects(ctx context.Context, storage storer.EncodedObjectStorer, roots []plumbing.Hash, seen map[plumbing.Hash]bool, absent bool) ([]plumbing.Hash, error) {
	var found []plumbing.Hash
	pending := append([]plumbing.Hash{}, roots...)
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hash := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[hash] {
			continue
		}
		// Only a root or a directory is read: a root to learn its type, a
		// directory for its entries.
		obj, err := storage.EncodedObject(plumbing.AnyObject, hash)
		if absent && errors.Is(err, plumbing.ErrObjectNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		seen[hash] = true
		found = append(found, hash)
		if obj.Type() != plumbing.TreeObject {
			continue
		}
		tree, err := object.DecodeTree(storage, obj)
		if err != nil {
			return nil, err
		}
		for _, entry := range tree.Entries {
			switch {
			case seen[entry.Hash] || entry.Mode == filemode.Submodule:
			case entry.Mode == filemode.Dir:
				pending = append(pending, entry.Hash)
			default:
				seen[entry.Hash] = true
				found = append(found, entry.Hash)
			}
		}
	}
	return found, nil
}

// git_trees returns the tree each commit points at.
func git_trees(storage storer.EncodedObjectStorer, commits []plumbing.Hash) ([]plumbing.Hash, error) {
	trees := make([]plumbing.Hash, 0, len(commits))
	for _, hash := range commits {
		commit, err := object.GetCommit(storage, hash)
		if err != nil {
			return nil, err
		}
		trees = append(trees, commit.TreeHash)
	}
	return trees, nil
}

// git_peel resolves an object name to the commit it names, returning any tag
// objects walked through so they can travel in the pack alongside it.
func git_peel(storage storer.EncodedObjectStorer, hash plumbing.Hash) (plumbing.Hash, []plumbing.Hash, error) {
	// A tag pointing at a tag is legal; a chain long enough to matter is not.
	target, kind, tags, err := git_peel_object(storage, hash, 16)
	if err != nil {
		return plumbing.ZeroHash, nil, err
	}
	if kind != plumbing.CommitObject {
		return plumbing.ZeroHash, nil, fmt.Errorf("object %s is a %s, not a commit", target, kind)
	}
	return target, tags, nil
}

// git_peel_object resolves an object name through any annotated tags to the
// object they name, and its type, returning the tag objects walked through.
// limit, when positive, is the longest chain of tags it follows.
func git_peel_object(storage storer.EncodedObjectStorer, hash plumbing.Hash, limit int) (plumbing.Hash, plumbing.ObjectType, []plumbing.Hash, error) {
	var tags []plumbing.Hash
	walked := map[plumbing.Hash]bool{}
	current := hash
	for limit <= 0 || len(tags) < limit {
		encoded, err := storage.EncodedObject(plumbing.AnyObject, current)
		if err != nil {
			return plumbing.ZeroHash, plumbing.InvalidObject, nil, err
		}
		switch encoded.Type() {
		case plumbing.CommitObject, plumbing.TreeObject, plumbing.BlobObject:
			return current, encoded.Type(), tags, nil
		case plumbing.TagObject:
			decoded, err := object.DecodeObject(storage, encoded)
			if err != nil {
				return plumbing.ZeroHash, plumbing.InvalidObject, nil, err
			}
			tag, ok := decoded.(*object.Tag)
			if !ok {
				return plumbing.ZeroHash, plumbing.InvalidObject, nil, fmt.Errorf("object %s does not decode as a tag", current)
			}
			// Only a damaged store can name a tag twice in one chain.
			if walked[current] {
				return plumbing.ZeroHash, plumbing.InvalidObject, nil, fmt.Errorf("tag chain from %s returns to %s", hash, current)
			}
			walked[current] = true
			tags = append(tags, current)
			current = tag.Target
		default:
			return plumbing.ZeroHash, plumbing.InvalidObject, nil, fmt.Errorf("object %s is a %s, not a commit", current, encoded.Type())
		}
	}
	return plumbing.ZeroHash, plumbing.InvalidObject, nil, fmt.Errorf("tag chain from %s is too long to follow", hash)
}

// git_hash_set indexes hashes for membership tests.
func git_hash_set(hashes []plumbing.Hash) map[plumbing.Hash]bool {
	set := make(map[plumbing.Hash]bool, len(hashes))
	for _, hash := range hashes {
		set[hash] = true
	}
	return set
}

// git_upload_pack handles the git-upload-pack service (fetch/clone). The
// packfile is built here rather than by go-git's upSession.UploadPack, which
// refuses any capability beyond agent and ofs-delta - so every capability
// advertised would have to be stripped from the request and would still be
// unimplemented.
func git_upload_pack(c *gin.Context, repo_path string, reader io.ReadCloser) bool {
	ep := &transport.Endpoint{Path: repo_path}

	storage, err := (&git_loader{keep: true}).Load(ep)
	if err != nil {
		info("git_upload_pack: cannot load %s: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Failed to open repository") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	defer git_close(storage)

	// The whole body in one pass - wants and capabilities, shallow and deepen
	// lines, haves, and the final "done". The negotiation section is not optional:
	// without haves every fetch ships the full repository, and a round without
	// "done" must not answer with a packfile ("bad line length character: PACK").
	request, err := git_request_decode(reader)
	if err != nil {
		c.String(http.StatusBadRequest, "Failed to decode request: %v", err) // i18n-ok: git protocol, read by the client not a person
		return true
	}
	if len(request.wants) == 0 {
		c.String(http.StatusBadRequest, "Request asks for nothing") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// Keep only the haves this repository holds, peeled to the commits they
	// name: the client legitimately offers commits from its other branches,
	// and the history walk fails outright on an object it cannot read.
	var known []plumbing.Hash
	for _, have := range request.haves {
		if storage.HasEncodedObject(have) != nil {
			continue
		}
		commit, _, err := git_peel(storage, have)
		if err != nil {
			continue
		}
		known = append(known, commit)
	}

	c.Header("Content-Type", "application/x-git-upload-pack-result")
	c.Header("Cache-Control", "no-cache")

	// The shallow boundary has to be settled even for an exploratory round: a
	// deepening client reads the shallow list and its flush before it will look at
	// an acknowledgement. The packfile is another matter, so no object walk here.
	selection, err := git_upload_pack_select(c.Request.Context(), storage, request, known, request.done)
	if err != nil {
		info("git_upload_pack: selecting objects for %s failed: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Upload pack failed") // i18n-ok: git protocol, read by the client not a person
		return true
	}

	if !request.done {
		// An exploratory round: the client expects acknowledgement lines, never a
		// packfile. Each have we hold is acknowledged "common" and the last "ready",
		// which ends negotiation while the client's haves are still recent. A bare
		// "ACK <sha>" must NOT be used - in single-ack that means "pack next", and
		// the client would expect one in this response.
		c.Status(http.StatusOK)
		if selection.update != nil {
			if err := selection.update.Encode(c.Writer); err != nil {
				info("git_upload_pack: failed to encode the shallow list: %v", err)
				return true
			}

			// A deepening client's first request asks only where its history will stop:
			// it reads the shallow list and its flush, then stops reading. Anything
			// written after that surfaces at the head of the NEXT response ("fatal: git
			// fetch-pack: expected shallow list").
			if len(request.haves) == 0 {
				return true
			}
		}
		e := pktline.NewEncoder(c.Writer)
		if len(known) == 0 {
			e.Encodef("NAK\n")
			return true
		}
		for _, have := range known {
			e.Encodef("ACK %s common\n", have.String())
		}
		// NAK terminates the round - not "nothing in common", but "every have here
		// has been answered". Omitting it blocks fetch-pack on a socket read, and a
		// flush packet in its place is refused outright.
		e.Encodef("NAK\n")
		return true
	}

	c.Status(http.StatusOK)

	// The shallow list comes before everything else, and carries its own flush
	// packet. A deepening client reads it - and requires that flush - before it
	// will read an acknowledgement.
	if selection.update != nil {
		if err := selection.update.Encode(c.Writer); err != nil {
			info("git_upload_pack: failed to encode the shallow list: %v", err)
			return true
		}
	}

	// The final round: a single ACK naming the commit the pack was built against,
	// or NAK when nothing is in common. Exactly one - more would be the "common"
	// lines of the exploratory rounds. Always plain pkt-line; the side band, if
	// any, begins at the packfile.
	acknowledgement := packp.ServerResponse{}
	if len(known) > 0 {
		acknowledgement.ACKs = []plumbing.Hash{known[len(known)-1]}
	}
	if err := acknowledgement.Encode(c.Writer, true); err != nil {
		info("git_upload_pack: failed to encode acknowledgements: %v", err)
		return true
	}

	band := git_band_open(c.Writer, request.capabilities)
	band.message("Enumerating objects: %d, done.\n", len(selection.objects))

	if err := git_upload_pack_send(c.Request.Context(), band, storage, selection); err != nil {
		// Past this point the status and the acknowledgements have gone out,
		// so there is no HTTP error left to send. With a side band the client
		// gets the reason; without one it sees a truncated pack and says so
		// itself.
		info("git_upload_pack: encoding the packfile for %s failed: %v", repo_path, err)
		band.fail("packfile generation failed")
	}
	band.close()
	git_repack_read(repo_path)

	return true
}

// Sliding window the packfile encoder uses when looking for delta bases. 10 is
// go-git's own choice for a server-side pack.
const git_pack_window = 10

// How much packfile data goes out between progress messages.
const git_progress_interval = 1 << 20

// Largest fetch a thin pack is attempted for. Beyond this the fetch is
// effectively a clone, where the saving is proportionally small and the cost of
// holding two candidate packs in memory to compare them is not.
const git_thin_maximum = 50000

// Largest object a delta is computed for, in a thin pack and in the encoder's
// search alike (pack.Encoder.Maximum). Both sides are held in memory to diff
// them, so a pathological blob would otherwise decide how much memory a fetch
// or a repack takes.
const git_thin_object_maximum = 64 << 20

// Most a candidate pack may occupy in memory. Comparing thin against whole
// holds both at once, and the object ceiling bounds no bytes at all - one large
// blob is one object. A pack over this is streamed by the ordinary encoder
// instead. A variable rather than a constant so a test can lower it.
var git_pack_memory_maximum = 64 << 20

// git_pack_oversize reports a candidate pack that outgrew the memory allowed
// for comparing it. It is not a failure - the streamed encoder still has a
// correct answer - so callers fall back rather than fail the fetch.
var git_pack_oversize = errors.New("pack exceeds the memory allowed for comparing candidates")

// git_capped collects a pack in memory but refuses to grow past a limit, so a
// pack built only to be measured cannot decide how much memory a fetch takes.
type git_capped struct {
	buffer bytes.Buffer
	limit  int
}

func (c *git_capped) Write(p []byte) (int, error) {
	if c.buffer.Len()+len(p) > c.limit {
		return 0, git_pack_oversize
	}
	return c.buffer.Write(p)
}

// git_upload_pack_send encodes objects as a packfile and writes it to the band.
// For a thin pack the smaller of two candidates is sent: thin deltifies against
// what the client already holds, the ordinary encoder deltifies within the pack,
// and neither wins every time (git_upload_pack_candidate). Oversize fetches
// skip the comparison.
func git_upload_pack_send(ctx context.Context, band *git_band, storage storer.Storer, selection *git_selection) error {
	if whole := git_pack_whole(storage, selection.objects); whole != nil {
		defer whole.Close()
		written, err := band.send(whole)
		if err != nil {
			return err
		}
		band.message("Sending objects: %s, done.\n", git_bytes(written))
		return nil
	}
	if chosen := git_upload_pack_candidate(ctx, storage, selection); chosen != nil {
		written, err := band.send(bytes.NewReader(chosen))
		if err != nil {
			return err
		}
		band.message("Sending objects: %s, done.\n", git_bytes(written))
		return nil
	}

	// The encoder runs beside the send and reads the store, so the send
	// waits for it to stop before the request closes the store: a client
	// gone mid-pack closes the pipe, and the encoder ends at its next write.
	// It runs under guard, since recover sees only its own goroutine's
	// panics: the encoder panics on states it does not expect, in a pack a
	// pusher sent, and a panic here ended the server for one fetch.
	reader, writer := io.Pipe()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		guard("git pack encoder", func() {
			writer.CloseWithError(errors.New("the pack could not be encoded"))
		}, func() {
			encoder, done := git_encoder(writer, storage)
			defer done()
			// History cut short leaves nearly every file stored against an
			// older version of itself that is not sent. Searching each for
			// another base ran it against a window of unrelated files, which
			// found almost nothing, for most of a core-size repository's
			// shallow clone: only one with another version in the pack is
			// searched (Related). A fetch keeps the search, which finds the
			// other versions it carries.
			encoder.Related = selection.cut
			_, err := encoder.Encode(selection.objects, git_pack_window)
			writer.CloseWithError(err)
		})
	}()
	written, err := band.send(reader)
	reader.Close()
	<-stopped
	if err != nil {
		return err
	}
	band.message("Sending objects: %s, done.\n", git_bytes(written))
	return nil
}

// git_upload_pack_candidate returns the pack to send when a thin one was worth
// building and both candidates fitted in memory to be compared, and nil when
// the streamed encoder is the answer.
func git_upload_pack_candidate(ctx context.Context, storage storer.Storer, selection *git_selection) []byte {
	thin, compare := git_thin_candidate(ctx, storage, selection)
	if thin == nil {
		return nil
	}
	// The whole pack comes out smaller through deltas between the objects it
	// carries: for a file or folder the thin pack had to send whole, and for
	// several new versions of one path, which the thin pack sends each as a
	// delta against the one copy the client holds - carrying every change
	// since that copy - where the whole pack keeps the chain of small deltas
	// between them. Without either, building the whole pack - delta search
	// and all - to find out cost more than the fetch's every other step
	// together.
	if !compare {
		debug("git_upload_pack_candidate: thin pack chosen, %d bytes, every file and folder a delta of its own base", len(thin))
		return thin
	}

	plain, err := git_pack_plain(storage, selection.objects)
	if err != nil {
		// An ordinary pack that outgrew the comparison limit is by definition
		// larger than the thin one, which did not - so the choice is already
		// made, and made in thin's favour. That is exactly the case thin-pack
		// exists for: a small edit to a large file.
		if errors.Is(err, git_pack_oversize) {
			debug("git_upload_pack_candidate: thin pack chosen, %d bytes against a whole pack over %d",
				len(thin), git_pack_memory_maximum)
			return thin
		}
		debug("git_upload_pack_candidate: building the whole pack failed: %v", err)
		return nil
	}

	if len(plain) <= len(thin) {
		debug("git_upload_pack_candidate: whole pack chosen, %d bytes against %d", len(plain), len(thin))
		return plain
	}
	debug("git_upload_pack_candidate: thin pack chosen, %d bytes against %d", len(thin), len(plain))
	return thin
}

// git_thin_candidate builds the thin pack for a selection, with whether the
// whole pack may be the smaller (git_upload_pack_candidate): some file or
// folder went whole, or one base serves several objects. It returns nil when
// a thin pack is not worth having: the
// client did not ask, the fetch is too large, no object had a base on the
// client's side, or the build did not fit or failed. None of those is fatal -
// the ordinary encoder still has a correct answer. The bases come from the
// trees of the commits where the client's history meets the pack's, as git
// takes them for a thin pack, rather than from every commit the client
// offered, whose trees cost the search more than the rest of it.
func git_thin_candidate(ctx context.Context, storage storer.Storer, selection *git_selection) ([]byte, bool) {
	if !selection.thin || len(selection.objects) > git_thin_maximum || len(selection.edges) == 0 {
		return nil, false
	}
	bases, err := git_thin_bases(ctx, storage, selection.objects, selection.edges)
	if err != nil || len(bases) == 0 {
		if err != nil {
			debug("git_thin_candidate: choosing delta bases failed: %v", err)
		}
		return nil, false
	}
	pack, deltas, whole, err := git_pack_thin(storage, selection.objects, bases)
	if err != nil {
		debug("git_thin_candidate: building the thin pack failed: %v", err)
		return nil, false
	}
	if deltas == 0 {
		return nil, false
	}
	served := map[plumbing.Hash]bool{}
	shared := false
	for _, base := range bases {
		if served[base] {
			shared = true
			break
		}
		served[base] = true
	}
	return pack, whole > 0 || shared
}

// git_pack_whole opens the repository's pack when it is the only one and holds
// exactly the objects to send - a clone of a repository just pushed or just
// repacked - so the pack can be sent as it is, with nothing encoded. A pack
// holding anything more is never sent: an object the references no longer
// reach may be one its owner meant to be rid of.
func git_pack_whole(storage storer.Storer, objects []plumbing.Hash) *os.File {
	store := git_unwrap(storage)
	if store == nil || len(objects) == 0 {
		return nil
	}
	found := git_packs(store.Filesystem().Root())
	if len(found) != 1 {
		return nil
	}
	name := strings.TrimSuffix(found[0], ".pack")

	// The index's fan-out table ends with its object count, so most requests
	// are told apart without reading the rest.
	index, err := os.Open(name + ".idx")
	if err != nil {
		return nil
	}
	defer index.Close()
	header := make([]byte, 8+256*4)
	if _, err := io.ReadFull(index, header); err != nil {
		return nil
	}
	if binary.BigEndian.Uint32(header[len(header)-4:]) != uint32(len(objects)) {
		return nil
	}
	if _, err := index.Seek(0, io.SeekStart); err != nil {
		return nil
	}
	decoded := idxfile.NewMemoryIndex()
	if err := idxfile.NewDecoder(bufio.NewReader(index)).Decode(decoded); err != nil {
		return nil
	}
	for _, hash := range objects {
		if held, err := decoded.Contains(hash); err != nil || !held {
			return nil
		}
	}
	pack, err := os.Open(name + ".pack")
	if err != nil {
		return nil
	}
	return pack
}

// git_pack_plain encodes objects with the copy of go-git's encoder, which
// sends what is stored as it is stored and deltifies the rest against each
// other within a sliding window, never against anything the pack does not
// carry.
func git_pack_plain(storage storer.Storer, objects []plumbing.Hash) ([]byte, error) {
	capped := &git_capped{limit: git_pack_memory_maximum}
	encoder, done := git_encoder(capped, storage)
	defer done()
	if _, err := encoder.Encode(objects, git_pack_window); err != nil {
		return nil, err
	}
	return capped.buffer.Bytes(), nil
}

// git_encoder makes the pack encoder a fetch or clone sends with: its lookups
// serialised for its goroutines (git_serial), loose objects searched for a
// delta base (git_loose), and what the repository's packs hold copied as they
// hold it (git_stored). done releases the packs it opened.
func git_encoder(writer io.Writer, storage storer.Storer) (encoder *pack.Encoder, done func()) {
	encoder = pack.NewEncoder(writer, &git_serial{Storer: storage}, false)
	encoder.Search = git_loose(storage)
	encoder.Maximum = git_thin_object_maximum
	stored := git_stored_open(storage)
	if stored == nil {
		return encoder, func() {}
	}
	encoder.Reuse = stored.entry
	return encoder, stored.close
}

// git_stored indexes every entry of a repository's packs, so a pack being sent
// copies an object's compressed bytes as they are stored, as git's own
// pack-objects does. Without it every object sent was inflated and deflated
// again: a clone of a repository holding more than one pack - which is every
// active one, each push being kept as a pack of its own - took two to four
// times as long as one sent as the single pack it was stored as.
//
// Each pack is opened once, so its bytes stay readable for the send though a
// repack removes it meanwhile. An entry is copied only once the bytes between
// its offset and the next entry's - the extent the index gives, not a length
// the pack claims - match the CRC the index records for it.
type git_stored struct {
	packs []git_stored_pack
}

// git_stored_pack is one pack, its index as read, and its entries in the
// order the pack holds them: for where each ends, and for the object at the
// offset an offset delta names.
type git_stored_pack struct {
	file    *os.File
	index   *idxfile.MemoryIndex
	places  []git_stored_place
	trailer int64 // where the pack's checksum begins
}

type git_stored_place struct {
	offset int64
	hash   plumbing.Hash
}

// git_stored_open indexes the packs a repository's store holds, or answers nil
// for a store with none to read from. What it holds is each pack's index as
// read and its entries' offsets in order, about thirty bytes an object: a map
// of every object cost each fetch some 390 bytes an object, ten megabytes for
// core's history.
func git_stored_open(storage storer.Storer) *git_stored {
	store := git_unwrap(storage)
	if store == nil {
		return nil
	}
	found := git_packs(store.Filesystem().Root())
	if len(found) == 0 {
		return nil
	}
	stored := &git_stored{}
	for _, path := range found {
		pack, err := git_stored_pack_open(path)
		if err != nil {
			// A pack removed by a repack since the listing, or unreadable:
			// its objects are encoded afresh.
			debug("git_stored_open: %s: %v", path, err)
			continue
		}
		stored.packs = append(stored.packs, pack)
	}
	if len(stored.packs) == 0 {
		return nil
	}
	return stored
}

// git_stored_pack_open opens a pack and reads its index, and orders its
// entries by offset. The pack's trailing checksum has to be the one its index
// names.
func git_stored_pack_open(path string) (pack git_stored_pack, err error) {
	index, err := os.Open(strings.TrimSuffix(path, ".pack") + ".idx")
	if err != nil {
		return pack, err
	}
	defer index.Close()
	decoded := idxfile.NewMemoryIndex()
	if err := idxfile.NewDecoder(bufio.NewReader(index)).Decode(decoded); err != nil {
		return pack, err
	}

	file, err := os.Open(path)
	if err != nil {
		return pack, err
	}
	pack, err = git_stored_pack_read(file, decoded)
	if err != nil {
		file.Close()
	}
	return pack, err
}

// git_stored_pack_read orders the entries of the pack open in file by offset,
// by its index: one read from its .idx file, or a push's held in memory
// (git_pushed_open).
func git_stored_pack_read(file *os.File, decoded *idxfile.MemoryIndex) (pack git_stored_pack, err error) {
	information, err := file.Stat()
	if err != nil {
		return pack, err
	}
	trailer := information.Size() - 20
	if trailer < 12 {
		return pack, fmt.Errorf("pack of %d bytes is too short", information.Size())
	}
	var checksum [20]byte
	if _, err := file.ReadAt(checksum[:], trailer); err != nil {
		return pack, err
	}
	if checksum != decoded.PackfileChecksum {
		return pack, errors.New("the pack is not the one its index describes")
	}

	count, err := decoded.Count()
	if err != nil {
		return pack, err
	}
	entries, err := decoded.Entries()
	if err != nil {
		return pack, err
	}
	defer entries.Close()
	places := make([]git_stored_place, 0, count)
	for {
		entry, err := entries.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return pack, err
		}
		offset := int64(entry.Offset)
		if offset < 12 || offset >= trailer {
			return pack, fmt.Errorf("index gives %s an offset of %d", entry.Hash, offset)
		}
		places = append(places, git_stored_place{offset: offset, hash: entry.Hash})
	}
	sort.Slice(places, func(i, j int) bool { return places[i].offset < places[j].offset })
	for i := 1; i < len(places); i++ {
		if places[i].offset == places[i-1].offset {
			return pack, fmt.Errorf("index gives %s and %s one offset", places[i-1].hash, places[i].hash)
		}
	}
	return git_stored_pack{file: file, index: decoded, places: places, trailer: trailer}, nil
}

// place answers where an entry at offset sits among the pack's entries.
func (p *git_stored_pack) place(offset int64) (int, bool) {
	i := sort.Search(len(p.places), func(i int) bool { return p.places[i].offset >= offset })
	return i, i < len(p.places) && p.places[i].offset == offset
}

// entry answers how a pack stores an object, for the encoder to copy (see
// pack.Entry), or false when none holds it or its entry does not parse.
func (s *git_stored) entry(hash plumbing.Hash) (pack.Entry, bool) {
	// The first pack holding it, as the store looks.
	var held *git_stored_pack
	var stored struct {
		offset, end int64
		checksum    uint32
	}
	for i := range s.packs {
		offset, err := s.packs[i].index.FindOffset(hash)
		if err != nil {
			continue
		}
		checksum, err := s.packs[i].index.FindCRC32(hash)
		if err != nil {
			continue
		}
		place, ok := s.packs[i].place(offset)
		if !ok {
			continue
		}
		held = &s.packs[i]
		stored.offset, stored.checksum = offset, checksum
		stored.end = held.trailer
		if place+1 < len(held.places) {
			stored.end = held.places[place+1].offset
		}
		break
	}
	if held == nil {
		return pack.Entry{}, false
	}

	// The longest header: a type and size of ten bytes, then a base's offset
	// of up to ten or its name of twenty.
	header := make([]byte, min(stored.end-stored.offset, 32))
	if n, err := held.file.ReadAt(header, stored.offset); n < len(header) && err != nil {
		return pack.Entry{}, false
	}
	kind, size, length, ok := git_stored_header(header)
	if !ok {
		return pack.Entry{}, false
	}
	entry := pack.Entry{Type: kind, Size: size}
	switch kind {
	case plumbing.CommitObject, plumbing.TreeObject, plumbing.BlobObject, plumbing.TagObject:
	case plumbing.OFSDeltaObject:
		// The base's distance back, in git's offset encoding: seven bits a
		// byte, most significant first, each continuation adding one.
		if length >= len(header) {
			return pack.Entry{}, false
		}
		c := header[length]
		length++
		distance := int64(c & 0x7f)
		for c&0x80 != 0 {
			if length >= len(header) || distance >= 1<<55 {
				return pack.Entry{}, false
			}
			c = header[length]
			length++
			distance = (distance+1)<<7 | int64(c&0x7f)
		}
		i, found := held.place(stored.offset - distance)
		if distance <= 0 || !found {
			return pack.Entry{}, false
		}
		entry.Base = held.places[i].hash
	case plumbing.REFDeltaObject:
		if length+20 > len(header) {
			return pack.Entry{}, false
		}
		copy(entry.Base[:], header[length:length+20])
		length += 20
	default:
		return pack.Entry{}, false
	}

	start := stored.offset + int64(length)
	entry.Open = func() (io.Reader, error) {
		sum := crc32.NewIEEE()
		if _, err := io.Copy(sum, io.NewSectionReader(held.file, stored.offset, stored.end-stored.offset)); err != nil {
			return nil, err
		}
		if sum.Sum32() != stored.checksum {
			warn("git: the stored entry of %s does not match its pack index, so it is encoded afresh", hash)
			return nil, fmt.Errorf("entry of %s does not match its index", hash)
		}
		return io.NewSectionReader(held.file, start, stored.end-start), nil
	}
	return entry, true
}

// git_stored_header reads an entry's type and size from the start of its
// header, and answers how many bytes they took.
func git_stored_header(header []byte) (plumbing.ObjectType, int64, int, bool) {
	if len(header) == 0 {
		return plumbing.InvalidObject, 0, 0, false
	}
	c := header[0]
	kind := plumbing.ObjectType(c >> 4 & 7)
	size := int64(c & 0x0f)
	shift := uint(4)
	length := 1
	for c&0x80 != 0 {
		if length >= len(header) || shift > 56 {
			return plumbing.InvalidObject, 0, 0, false
		}
		c = header[length]
		length++
		size |= int64(c&0x7f) << shift
		shift += 7
	}
	return kind, size, length, true
}

// close releases the packs git_stored_open opened.
func (s *git_stored) close() {
	for _, held := range s.packs {
		held.file.Close()
	}
}

// git_pack_thin writes objects as a packfile, sending any object with a chosen
// base as a delta against it. That base is not in the pack - the client
// resolves it from its own store, which is what makes the pack thin - so the
// entry has to be a REF_DELTA naming the base by hash. An OFS_DELTA names its
// base by offset within the pack and cannot reach outside it.
//
// Returns the pack, how many entries ended up deltified, and how many blobs and
// trees went whole.
func git_pack_thin(storage storer.Storer, objects []plumbing.Hash, bases map[plumbing.Hash]plumbing.Hash) (pack []byte, deltas int, whole int, err error) {
	capped := &git_capped{limit: git_pack_memory_maximum}
	// The trailing checksum covers every byte of the pack, so the digest runs
	// alongside the buffer rather than over it afterwards.
	digest := sha1.New()
	writer := io.MultiWriter(capped, digest)

	if _, err := writer.Write([]byte("PACK")); err != nil {
		return nil, 0, 0, err
	}
	if err := binary.Write(writer, binary.BigEndian, uint32(2)); err != nil {
		return nil, 0, 0, err
	}
	if err := binary.Write(writer, binary.BigEndian, uint32(len(objects))); err != nil {
		return nil, 0, 0, err
	}

	compressor := zlib.NewWriter(writer)
	for _, hash := range objects {
		object, err := storage.EncodedObject(plumbing.AnyObject, hash)
		if err != nil {
			return nil, 0, 0, err
		}

		payload := object
		kind := object.Type()
		base := plumbing.ZeroHash
		if candidate, ok := bases[hash]; ok {
			if delta, err := git_thin_delta(storage, candidate, object); err == nil && delta != nil {
				payload, kind, base = delta, plumbing.REFDeltaObject, candidate
				deltas++
			}
		}
		if base.IsZero() && (kind == plumbing.BlobObject || kind == plumbing.TreeObject) {
			whole++
		}

		if err := git_pack_entry(writer, kind, payload.Size()); err != nil {
			return nil, 0, 0, err
		}
		if !base.IsZero() {
			if _, err := writer.Write(base[:]); err != nil {
				return nil, 0, 0, err
			}
		}

		content, err := payload.Reader()
		if err != nil {
			return nil, 0, 0, err
		}
		compressor.Reset(writer)
		if _, err := io.Copy(compressor, content); err != nil {
			content.Close()
			return nil, 0, 0, err
		}
		content.Close()
		if err := compressor.Close(); err != nil {
			return nil, 0, 0, err
		}
	}

	if _, err := capped.Write(digest.Sum(nil)); err != nil {
		return nil, 0, 0, err
	}
	return capped.buffer.Bytes(), deltas, whole, nil
}

// git_thin_delta produces the delta from base to target, or nil when it is not
// worth sending one. A delta no smaller than the object it replaces is a loss
// twice over: a bigger entry, and work for the client to apply it.
func git_thin_delta(storage storer.Storer, base plumbing.Hash, target plumbing.EncodedObject) (plumbing.EncodedObject, error) {
	if target.Size() > git_thin_object_maximum {
		return nil, nil
	}
	source, err := storage.EncodedObject(plumbing.AnyObject, base)
	if err != nil {
		return nil, err
	}
	if source.Type() != target.Type() || source.Size() > git_thin_object_maximum {
		return nil, nil
	}
	delta, err := packfile.GetDelta(source, target)
	if err != nil {
		return nil, err
	}
	if delta.Size() >= target.Size() {
		return nil, nil
	}
	return delta, nil
}

// git_pack_entry writes an entry header: the object type and the uncompressed
// size of what follows, in git's variable-width encoding. The first byte holds
// the type and the low four bits of the size; each byte after it holds seven
// more size bits, least significant first, with the top bit set while more
// follow.
func git_pack_entry(writer io.Writer, kind plumbing.ObjectType, size int64) error {
	current := byte(kind)<<4 | byte(size&0x0f)
	size >>= 4
	header := []byte{}
	for size > 0 {
		header = append(header, current|0x80)
		current = byte(size & 0x7f)
		size >>= 7
	}
	header = append(header, current)
	_, err := writer.Write(header)
	return err
}

// git_thin_bases pairs each object about to be sent with an object the client
// already holds at the same path. Path is the signal git's own "preferred base"
// selection uses; matching by size or similarity would mean scanning the
// client's whole store per object.
func git_thin_bases(ctx context.Context, storage storer.Storer, objects []plumbing.Hash, known []plumbing.Hash) (map[plumbing.Hash]plumbing.Hash, error) {
	held := map[string]plumbing.Hash{}
	if err := git_walk_paths(ctx, storage, known, func(path string, hash plumbing.Hash) {
		if _, seen := held[path]; !seen {
			held[path] = hash
		}
	}); err != nil {
		return nil, err
	}
	if len(held) == 0 {
		return nil, nil
	}

	// The commits being sent are the roots of the trees being sent, so they
	// are where the paths of everything else in the pack come from.
	var roots []plumbing.Hash
	for _, hash := range objects {
		if object, err := storage.EncodedObject(plumbing.CommitObject, hash); err == nil && object != nil {
			roots = append(roots, hash)
		}
	}

	sending := git_hash_set(objects)
	bases := map[plumbing.Hash]plumbing.Hash{}
	if err := git_walk_paths(ctx, storage, roots, func(path string, hash plumbing.Hash) {
		if !sending[hash] {
			return
		}
		if _, chosen := bases[hash]; chosen {
			return
		}
		if base, ok := held[path]; ok && base != hash {
			bases[hash] = base
		}
	}); err != nil {
		return nil, err
	}
	return bases, nil
}

// git_walk_paths visits every path in the given commits' trees, root tree
// included, skipping submodule entries - those name a commit in another
// repository, which this one does not hold.
func git_walk_paths(ctx context.Context, storage storer.EncodedObjectStorer, commits []plumbing.Hash, visit func(path string, hash plumbing.Hash)) error {
	for _, hash := range commits {
		commit, err := object.GetCommit(storage, hash)
		if err != nil {
			continue
		}
		tree, err := commit.Tree()
		if err != nil {
			return err
		}
		visit("", tree.Hash)
		if err := git_tree_walk(ctx, storage, tree, func(path string, entry object.TreeEntry) error {
			if entry.Mode != filemode.Submodule {
				visit(path, entry.Hash)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// git_tree_walk visits every entry under tree with its path, a directory
// before what it holds, in the tree's order, while ctx lasts. It walks as
// go-git's tree walker does but for a directory it cannot read: the walker
// ends there with no error, so a walk or an archive past a damaged or missing
// directory came back short. Here that is an error, as is a name the walker
// refuses (git_name_valid) and a tree nested past git_tree_depth.
func git_tree_walk(ctx context.Context, store storer.EncodedObjectStorer, tree *object.Tree, visit func(path string, entry object.TreeEntry) error) error {
	return git_tree_walk_below(ctx, store, tree, "", 0, visit)
}

// git_tree_walk_below walks the directory tree, which lies at prefix, depth
// levels down.
func git_tree_walk_below(ctx context.Context, store storer.EncodedObjectStorer, tree *object.Tree, prefix string, depth int, visit func(path string, entry object.TreeEntry) error) error {
	if depth > git_tree_depth {
		return fmt.Errorf("%q is nested over %d directories deep", prefix, git_tree_depth)
	}
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := entry.Name
		if prefix != "" {
			path = prefix + "/" + entry.Name
		}
		if !git_name_valid(entry.Name) {
			return fmt.Errorf("%q is not a valid tree entry name", path)
		}
		if err := visit(path, entry); err != nil {
			return err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		below, err := object.GetTree(store, entry.Hash)
		if err != nil {
			return fmt.Errorf("directory %q (%s) cannot be read: %w", path, entry.Hash, err)
		}
		if err := git_tree_walk_below(ctx, store, below, path, depth+1, visit); err != nil {
			return err
		}
	}
	return nil
}

// git_band writes the packfile section of an upload-pack response. Without a
// side band the packfile is simply the rest of the body; with one it is
// multiplexed into pkt-lines across pack, progress and error channels.
type git_band struct {
	writer   gin.ResponseWriter
	idle     *git_idle_writer // the writer, its deadline moved on per write
	muxer    *sideband.Muxer  // nil when the client asked for no side band
	target   io.Writer        // the muxer when there is one, the idle writer when there is not
	progress bool             // false when the client sent no-progress
}

// git_idle is how long one write of a pack may wait for the client to take it
// before the connection is cut. The listener sets no WriteTimeout, which would
// cut a large pack short, so without it a client that stays connected and reads
// nothing holds the request's goroutine and repository for as long as it likes.
// It is long because over HTTP/2 the client grants credit in steps - curl's
// window is 10 MB, refilled as half of it is read - so a write can wait out a
// whole step behind a slow reader that is still reading; at fifteen minutes only
// one slower than about 6 KB/s is cut. A var so a test can shorten it.
var git_idle = 15 * time.Minute

// git_idle_writer bounds each write of an upload-pack response by git_idle,
// lifting the deadline when the write returns: over HTTP/2 a deadline left set
// resets the stream when it passes, written to or not, which would cut a clone
// while the server is still choosing the objects for its pack.
type git_idle_writer struct {
	writer     io.Writer
	controller *http.ResponseController
}

func (w *git_idle_writer) Write(p []byte) (int, error) {
	_ = w.controller.SetWriteDeadline(time.Now().Add(git_idle))
	defer w.controller.SetWriteDeadline(time.Time{})
	return w.writer.Write(p)
}

// flush pushes out what the response holds buffered, bounded as a write is.
func (w *git_idle_writer) flush(flusher http.Flusher) {
	_ = w.controller.SetWriteDeadline(time.Now().Add(git_idle))
	defer w.controller.SetWriteDeadline(time.Time{})
	flusher.Flush()
}

// git_band_open picks the side band the client asked for, if any. A client only
// asks for what git_upload_pack_advertise offered, so an old client that knows
// only the 1000-byte form still gets one.
func git_band_open(writer gin.ResponseWriter, capabilities *capability.List) *git_band {
	idle := &git_idle_writer{writer: writer, controller: http.NewResponseController(writer)}
	band := &git_band{writer: writer, idle: idle, target: idle}
	switch {
	case capabilities.Supports(capability.Sideband64k):
		band.muxer = sideband.NewMuxer(sideband.Sideband64k, idle)
	case capabilities.Supports(capability.Sideband):
		band.muxer = sideband.NewMuxer(sideband.Sideband, idle)
	default:
		return band
	}
	band.target = band.muxer
	band.progress = !capabilities.Supports(capability.NoProgress)
	return band
}

// send copies the packfile onto the band, reporting how much has gone out as it
// goes. The report has to come from inside the copy loop: on a slow link the
// whole point is the line that arrives while the transfer is still running.
func (b *git_band) send(reader io.Reader) (int64, error) {
	var written, reported int64
	buffer := make([]byte, 32<<10)
	for {
		n, err := reader.Read(buffer)
		if n > 0 {
			if _, failure := b.target.Write(buffer[:n]); failure != nil {
				return written, failure
			}
			written += int64(n)
			if written-reported >= git_progress_interval {
				reported = written
				b.message("Sending objects: %s\r", git_bytes(written))
			}
		}
		if err == io.EOF {
			return written, nil
		}
		if err != nil {
			return written, err
		}
	}
}

// message reports progress. It is flushed immediately - a progress line whose
// whole purpose is to arrive before the thing it describes finishes must not
// sit in a buffer waiting for the pack to fill it.
func (b *git_band) message(format string, a ...any) {
	if b.muxer == nil || !b.progress {
		return
	}
	b.muxer.WriteChannel(sideband.ProgressMessage, []byte(fmt.Sprintf(format, a...)))
	b.idle.flush(b.writer)
}

// fail sends an error the client can print. It ignores no-progress: that
// suppresses commentary, not the explanation for a pack that stopped early.
// With no side band there is no channel for it and the client sees only a short
// read, which is what happened to every failure before the band existed.
func (b *git_band) fail(format string, a ...any) {
	if b.muxer == nil {
		return
	}
	b.muxer.WriteChannel(sideband.ErrorMessage, []byte(fmt.Sprintf(format, a...)))
	b.idle.flush(b.writer)
}

// close terminates a multiplexed response. The side band is a pkt-line stream
// and needs its flush packet to end; a raw packfile ends at the end of the body.
// Either way the last of the response - what the server still holds buffered,
// the chunked terminator, the final DATA frame - goes out after the handler
// returns, so the deadline is left set for it; net/http lifts it when the
// response ends.
func (b *git_band) close() {
	if b.muxer != nil {
		pktline.NewEncoder(b.idle).Flush()
		b.idle.flush(b.writer)
	}
	if b.idle != nil {
		_ = b.idle.controller.SetWriteDeadline(time.Now().Add(git_idle))
	}
}

// git_bytes renders a byte count for a progress message, in the units git's own
// progress output uses.
func git_bytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.2f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d bytes", n)
}

// git_locks is a table of locks by key, whose entry for a key is there only
// while someone holds or waits for its lock, so it holds the keys at work, not
// every key seen.
type git_locks struct {
	lock    sync.Mutex
	entries map[string]*git_lock_entry
}

// git_push_locks serialises each owner's pushes, and every other writer of
// their references and repositories, one lock per owner: with the 64 stripes
// it replaced, one owner's push held one account in 64 of everyone else's
// too.
var git_push_locks = &git_locks{entries: map[string]*git_lock_entry{}}

// git_lock_entry is one key's lock, and how many hold or wait for it.
type git_lock_entry struct {
	mutex sync.Mutex
	users int
}

// git_lock_hold is one key's lock as one caller takes it.
type git_lock_hold struct {
	table *git_locks
	key   string
	entry *git_lock_entry
}

// git_push_lock answers the lock an owner's pushes serialise on.
func git_push_lock(account string) *git_lock_hold {
	return &git_lock_hold{table: git_push_locks, key: account}
}

// enter answers the key's entry, counted as used.
func (h *git_lock_hold) enter() *git_lock_entry {
	entry := h.table.entries[h.key]
	if entry == nil {
		entry = &git_lock_entry{}
		h.table.entries[h.key] = entry
	}
	entry.users++
	return entry
}

// leave counts the entry unused once more, dropping it when nobody holds or
// waits for it.
func (h *git_lock_hold) leave(entry *git_lock_entry) {
	entry.users--
	if entry.users == 0 {
		delete(h.table.entries, h.key)
	}
}

func (h *git_lock_hold) Lock() {
	h.table.lock.Lock()
	entry := h.enter()
	h.table.lock.Unlock()
	entry.mutex.Lock()
	h.entry = entry
}

// TryLock takes the lock only when nobody holds it.
func (h *git_lock_hold) TryLock() bool {
	h.table.lock.Lock()
	defer h.table.lock.Unlock()
	entry := h.enter()
	if !entry.mutex.TryLock() {
		h.leave(entry)
		return false
	}
	h.entry = entry
	return true
}

func (h *git_lock_hold) Unlock() {
	entry := h.entry
	h.entry = nil
	entry.mutex.Unlock()
	h.table.lock.Lock()
	h.leave(entry)
	h.table.lock.Unlock()
}

// git_quarantine_maximum is how long a staging directory may outlive its push.
// Only a killed process leaves one behind - every ordinary exit path removes
// its own - and sweeping on the way in stops a crash costing the owner storage
// permanently, which is the thing quarantine exists to prevent.
const git_quarantine_maximum = time.Hour

// Repacking. go-git writes every object loose and never packs, so a repository
// grows one small file per object for ever: on the production server 34
// repositories held 7.7 GiB in 691,566 files, and packing a sample of them cut
// it by 89%. The cost is not really the bytes, it is that every backup, sweep
// and directory walk crosses all those files.
//
// A push is what creates loose objects, so a push is what considers packing
// them - no timer, no sweep over repositories nobody touches. An idle
// repository costs nothing.
var (
	// git_repack_minimum is how many loose objects a repository must hold
	// before a push repacks it. git's own gc --auto uses the same number.
	git_repack_minimum = 6700

	// git_packs_maximum is how many packs a repository may hold before a push
	// repacks it: each push is kept as a pack of its own, and every object
	// read looks through them all. git's own gc.autoPackLimit.
	git_packs_maximum = 50

	// git_repack_interval bounds how often one repository repacks, so a busy
	// repository that stays over the threshold does not repack per push, and a
	// repository that fails (a corrupt object) retries slowly rather than on
	// every push.
	git_repack_interval = int64(6 * 3600)

	// git_prune_age is how long an unreachable object survives. git's own
	// default, and not to be shortened: a bare repository keeps no reflog, so
	// this expiry is the only thing standing between a force-pushed commit and
	// oblivion - and the only thing that stops a prune racing a push, whose
	// objects are unreachable between promotion and the reference update.
	git_prune_age = 14 * 24 * time.Hour

	// The repositories a repack has been attempted on, by path, against the
	// unix time it last ran. In memory: a restart costs one extra attempt.
	git_repack_attempted sync.Map
	git_repack_running   sync.Map

	// The loose objects each repository's last repack left behind, by path:
	// unreachable objects too young to prune, which no repack can reduce.
	// Counted against the threshold, enough of them - a large branch deleted
	// or force-pushed away - would repack the repository on every push until
	// they aged out. In memory: a restart costs one repack that finds them.
	git_repack_remaining sync.Map
)

// git_repack_slot is held by the one repack the server runs at a time, whatever
// the repository. A repository's first repack searches every object for
// deltas, and one of core's history took 68 s and 1.4 GB inside the server
// process; pushes to many repositories in a row, as pushing every repository
// does, started them all at once. A repack waiting for the slot holds nothing
// yet.
var git_repack_slot = make(chan struct{}, 1)

// git_repack_consider counts a repository's loose objects and repacks it in the
// background when there are enough of them. Called after a push has promoted
// its objects and moved its references, so what it counts is settled, and by
// git_repack_read.
func git_repack_consider(repo_path string) {
	if err := git_retired_sweep(repo_path); err != nil {
		info("Repository sweep of retired packs failed for %q: %v", repo_path, err)
	}
	if last, seen := git_repack_attempted.Load(repo_path); seen {
		if moment, ok := last.(int64); ok && now()-moment < git_repack_interval {
			return
		}
	}
	remaining := 0
	if left, seen := git_repack_remaining.Load(repo_path); seen {
		remaining, _ = left.(int)
	}
	objects := git_loose_count(repo_path)-remaining >= git_repack_minimum || git_pack_count(repo_path) > git_packs_maximum || git_unsearched(repo_path)
	// Resolved here, not in the background: it reads the data directory.
	account := git_repository_account(repo_path)
	// A push of tags alone brings no objects, so loose tags have a trigger of
	// their own: packing them is a file rewrite, not a repack.
	if !objects && git_tags_loose(repo_path) < git_tags_minimum {
		return
	}
	// One repack per repository waiting or running, and one running on the
	// whole server (git_repack_slot). Nothing else serialises against it,
	// and a concurrent push loses nothing to it: repack replaces only the packs
	// it listed before writing its own, writes out loose whatever they hold
	// that the references it walked do not reach, and its sweep leaves the
	// fresh index of a pack still landing alone.
	if _, running := git_repack_running.LoadOrStore(repo_path, true); running {
		return
	}
	git_repack_attempted.Store(repo_path, now())
	go func() {
		// Under guard: this is a bare goroutine, so a panic in the git library
		// would take the whole server down rather than one repository's
		// housekeeping. go-git panics rather than erroring on at least one
		// misuse (a Prune with no handler), which is exactly the shape of fault
		// that should cost a warning and nothing else.
		guard("repository repack", nil, func() {
			defer git_repack_running.Delete(repo_path)
			git_repack_slot <- struct{}{}
			defer func() { <-git_repack_slot }()
			// Under the repository's own lock, which git_delete takes before
			// removing it, and only while it is still there: a pack closed
			// into a repository removed under it laid its folders again.
			lock := git_repository_lock(repo_path)
			lock.Lock()
			defer lock.Unlock()
			if git_repack_stopping(repo_path) || !file_exists(filepath.Join(repo_path, "HEAD")) {
				return
			}
			if objects {
				if err := git_repack_dispatch(repo_path); errors.Is(err, pack.ErrStopped) {
					// The repository is being deleted (git_delete).
					return
				} else if err != nil {
					// What a failed repack left says nothing about what the
					// next one can do, so it retries after the interval.
					warn("Repository repack failed for %q: %v", repo_path, err)
					return
				}
				git_repack_remaining.Store(repo_path, git_loose_count(repo_path))
			}
			if err := git_tags_dispatch(repo_path, account); err != nil {
				warn("Repository tag packing failed for %q: %v", repo_path, err)
			}
		})
	}()
}

// git_repository_locks holds a lock for each repository directory by path,
// while a repack or git_delete holds or waits for it: a repack holds it for its
// run, and git_delete takes it before removing the repository.
var git_repository_locks = &git_locks{entries: map[string]*git_lock_entry{}}

// git_repository_lock answers the lock of the repository at path.
func git_repository_lock(path string) *git_lock_hold {
	return &git_lock_hold{table: git_repository_locks, key: path}
}

// git_repack_stops holds the paths of repositories git_delete is removing, so
// a repack running in one stops (git_repack_stopping) rather than holding the
// delete for its whole run.
var git_repack_stops sync.Map

// git_repack_stopping reports whether the repository at path is being deleted.
func git_repack_stopping(path string) bool {
	_, stopping := git_repack_stops.Load(path)
	return stopping
}

// git_repack_read repacks, in the background, a repository a clone or fetch has
// just been sent from, when its packs were made before the path search
// (git_unsearched): a repository nobody pushes to again otherwise kept its
// several times larger pack, and its slow clones, for good. It goes through
// git_repack_consider, so the interval and the one server-wide slot bound it
// exactly as they bound a push; a repository already searched costs a look at
// its config. Either way the packs a repack retired are swept once their grace
// is over (git_retired_sweep).
func git_repack_read(repo_path string) {
	if git_unsearched(repo_path) {
		git_repack_consider(repo_path)
		return
	}
	if err := git_retired_sweep(repo_path); err != nil {
		info("Repository sweep of retired packs failed for %q: %v", repo_path, err)
	}
}

// git_repack_dispatch is git_repack behind a var, so tests can watch the
// decision without doing the work.
var git_repack_dispatch = git_repack

// git_tags_dispatch is git_tags_pack behind a var, for the same reason.
var git_tags_dispatch = git_tags_pack

// git_tags_minimum is how many loose tags make a repository worth packing them
// for when its objects are not: below it a listing opens few files anyway.
const git_tags_minimum = 50

// git_tags_loose counts a repository's loose tag references.
func git_tags_loose(repo_path string) int {
	count := 0
	filepath.WalkDir(filepath.Join(repo_path, "refs", "tags"), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			count++
		}
		return nil
	})
	return count
}

// git_tags_pack moves a repository's loose tags into packed-refs, as git's
// pack-refs does: each pushed tag otherwise stays one file for good, and every
// listing of refs or tags, and a clone's or fetch's advertisement, opens them
// all - 115-200 ms at 4,000 tags.
//
// Only tags, and under the owner's push lock. go-git's PackRefs deletes each
// loose file it packed without checking it still holds what was packed, and a
// writer that opened the file before the delete then writes into a file no
// longer linked: the update is lost. A push is the only writer of a tag, and
// it holds the same lock, so no tag moves while it is packed. Branches stay
// loose; there are few of them. A view of the repository that shows
// only refs/tags under refs keeps PackRefs to the tags, while it keeps every
// entry packed-refs already holds; the new file is written and flushed before
// any loose tag goes (git_durable), so a crash leaves both forms or the old.
// account is the repository's owner (git_repository_account), the key its
// pushes serialise on.
func git_tags_pack(repo_path string, account string) error {
	if account == "" || git_tags_loose(repo_path) == 0 {
		return nil
	}
	// Tried, not waited for: a push holds the lock for its whole receive, and
	// this holds the server's one repack slot. The tags are packed at the
	// next repack instead.
	lock := git_push_lock(account)
	if !lock.TryLock() {
		return nil
	}
	defer lock.Unlock()
	// Deleted meanwhile (git_delete takes the same lock): packing would
	// recreate it.
	if _, err := os.Stat(filepath.Join(repo_path, "HEAD")); err != nil {
		return nil
	}
	git_packed_temporaries_sweep(repo_path)
	view := git_tags_view{git_durable{Filesystem: git_live{Filesystem: osfs.New(repo_path)}, root: repo_path}}
	if err := dotgit.New(view).PackRefs(); err != nil {
		return err
	}
	// go-git makes it 0600; the loose tags it replaces were 0644, readable
	// by a backup or by git run as another user.
	return os.Chmod(filepath.Join(repo_path, "packed-refs"), 0o644)
}

// git_packed_temporaries_sweep removes the temporary files a rewrite of
// packed-refs left when it died before its rename. Only old ones: a rewrite
// under way holds its own for moments.
func git_packed_temporaries_sweep(repo_path string) {
	temporaries, _ := filepath.Glob(filepath.Join(repo_path, "._packed-refs*"))
	for _, temporary := range temporaries {
		if information, err := os.Stat(temporary); err == nil && time.Since(information.ModTime()) > 10*time.Minute {
			_ = os.Remove(temporary)
		}
	}
}

// git_repository_account is the owner a repository at path belongs to - the
// key its pushes serialise on (git_push_lock) - or "" for a path outside
// data_dir/users/<owner>/<app>/<entity>.
func git_repository_account(path string) string {
	relative, err := filepath.Rel(filepath.Join(data_dir, "users"), path)
	if err != nil {
		return ""
	}
	parts := strings.Split(filepath.ToSlash(relative), "/")
	if len(parts) != 3 || parts[0] == ".." || parts[0] == "" {
		return ""
	}
	return parts[0]
}

// git_tags_view is a repository's filesystem showing, under refs, only tags.
type git_tags_view struct {
	git_durable
}

// ReadDir lists a folder, and refs with only its tags folder.
func (v git_tags_view) ReadDir(path string) ([]os.FileInfo, error) {
	entries, err := v.git_durable.ReadDir(path)
	if err != nil || filepath.Clean(path) != "refs" {
		return entries, err
	}
	var tags []os.FileInfo
	for _, entry := range entries {
		if entry.Name() == "tags" && entry.IsDir() {
			tags = append(tags, entry)
		}
	}
	return tags, nil
}

// git_repack prunes unreachable objects past git_prune_age, then writes one
// packfile for everything the references reach and drops the loose copies.
//
// Not go-git's Prune and RepackObjects: both walk the references with a walker
// that fails on the first blob it meets other than as a regular or executable
// file - a symlink, or a tag naming a blob - and every Mochi app repository
// holds a symlink, so none of them could ever be packed. It also follows a
// submodule entry into a commit this repository does not hold. One walk
// serves both steps.
func git_repack(repo_path string) error {
	// On a filesystem that flushes what it writes before the repack deletes
	// what that replaces (git_durable).
	durable := git_durable{Filesystem: git_live{Filesystem: osfs.New(repo_path)}, root: repo_path}
	repo, err := git.Open(git_large_open(durable, filesystem.Options{LargeObjectThreshold: git_held_maximum}), nil)
	if err != nil {
		return err
	}
	reachable, names, err := git_reachable(repo.Storer)
	if err != nil {
		return err
	}
	// A repository being deleted (git_delete) stops between the steps, and
	// within the pack's (git_pack).
	if git_repack_stopping(repo_path) {
		return pack.ErrStopped
	}
	if err := git_prune(repo.Storer, reachable, time.Now().Add(-git_prune_age)); err != nil {
		return err
	}
	if git_repack_stopping(repo_path) {
		return pack.ErrStopped
	}
	// A repository packed before packs were searched by path searches every
	// object stored whole, once; after that only loose objects, which no
	// search has seen.
	searched := git_searched(repo.Storer)
	var search func(plumbing.Hash) bool
	if searched {
		search = git_loose(repo.Storer)
	}
	if err := git_pack(repo.Storer, reachable, names, search); err != nil {
		return err
	}
	if !searched {
		return git_searched_mark(repo.Storer)
	}
	return nil
}

// git_searched reports whether every object a repository holds in a pack has
// been searched for a delta base by a search that knew its path: by the git
// client that pushed it, or by a repack. Packs made before were searched by
// type and size alone, and found a third of the deltas git does.
func git_searched(storage storage.Storer) bool {
	settings, err := storage.Config()
	if err != nil {
		return false
	}
	return settings.Raw.Section("mochi").Option("deltas") == "paths"
}

// git_searched_mark records that git_searched holds for a repository.
func git_searched_mark(storage storage.Storer) error {
	return git_config_change(storage, func(settings *config.Config) {
		settings.Raw.Section("mochi").SetOption("deltas", "paths")
	})
}

// git_config_save writes a repository's config whole to a new file and renames
// it over the old one, as git writes it: go-git's SetConfig empties the live
// file and then writes into it, so a crash between the two left it empty, and
// one partway through the write left a config no open of the repository could
// read.
func git_config_save(storage storage.Storer, settings *config.Config) error {
	if err := settings.Validate(); err != nil {
		return err
	}
	data, err := settings.Marshal()
	if err != nil {
		return err
	}
	directory, err := git_filesystem(storage)
	if err != nil {
		return err
	}
	file, err := directory.TempFile("", "config.")
	if err != nil {
		return err
	}
	name := file.Name()
	if _, err := file.Write(data); err != nil {
		file.Close()
		directory.Remove(name)
		return err
	}
	if err := file.Close(); err != nil {
		directory.Remove(name)
		return err
	}
	// A temporary file is the owner's alone; a config is not.
	if changer, ok := directory.(billy.Chmod); ok {
		if err := changer.Chmod(name, 0644); err != nil {
			directory.Remove(name)
			return err
		}
	}
	if err := directory.Rename(name, "config"); err != nil {
		directory.Remove(name)
		return err
	}
	return nil
}

// git_loose answers whether the repository in storage holds an object loose:
// written by Mochi itself, or by a push that could not be kept whole, and
// searched for a delta base by nothing yet. A packed object has been, so a
// clone sends it as it is stored rather than searching for it again.
func git_loose(storage storer.Storer) func(plumbing.Hash) bool {
	if wrapped, ok := storage.(*git_storage); ok {
		storage = wrapped.Storer
	}
	loose := map[plumbing.Hash]struct{}{}
	if store, ok := storage.(storer.LooseObjectStorer); ok {
		store.ForEachObjectHash(func(hash plumbing.Hash) error {
			loose[hash] = struct{}{}
			return nil
		})
	}
	return func(hash plumbing.Hash) bool {
		_, found := loose[hash]
		return found
	}
}

// git_reachable answers every object the references reach, and for each tree
// and file the git_name of the first path the walk met it at, which sorts
// versions of one file together when a repack looks for delta bases. A blob
// has nothing beneath it, so one named by a file entry is counted without
// being read - a walk that read them would decompress every file in the
// history. A submodule entry names a commit in another repository, so it is
// not followed.
func git_reachable(storage storage.Storer) (map[plumbing.Hash]struct{}, map[plumbing.Hash]uint32, error) {
	references, err := storage.IterReferences()
	if err != nil {
		return nil, nil, err
	}
	type entry struct {
		hash plumbing.Hash
		path string
	}
	var pending []entry
	err = references.ForEach(func(reference *plumbing.Reference) error {
		if reference.Type() == plumbing.HashReference {
			pending = append(pending, entry{hash: reference.Hash()})
		}
		return nil
	})
	references.Close()
	if err != nil {
		return nil, nil, err
	}

	// A stack rather than recursion, since a history is as deep as it is long.
	reachable := map[plumbing.Hash]struct{}{}
	names := map[plumbing.Hash]uint32{}
	for len(pending) > 0 {
		next := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if _, seen := reachable[next.hash]; seen {
			continue
		}
		reachable[next.hash] = struct{}{}
		names[next.hash] = git_name(next.path)
		found, err := object.GetObject(storage, next.hash)
		if err != nil {
			return nil, nil, fmt.Errorf("reading object %s: %v", next.hash, err)
		}
		switch found := found.(type) {
		case *object.Commit:
			pending = append(pending, entry{hash: found.TreeHash})
			for _, parent := range found.ParentHashes {
				pending = append(pending, entry{hash: parent})
			}
		case *object.Tree:
			for _, child := range found.Entries {
				path := child.Name
				if next.path != "" {
					path = next.path + "/" + child.Name
				}
				switch {
				case child.Mode == filemode.Submodule:
				case child.Mode.IsFile():
					if _, seen := reachable[child.Hash]; !seen {
						reachable[child.Hash] = struct{}{}
						names[child.Hash] = git_name(path)
					}
				default:
					pending = append(pending, entry{hash: child.Hash, path: path})
				}
			}
		case *object.Tag:
			pending = append(pending, entry{hash: found.Target})
		}
	}
	return reachable, names, nil
}

// git_name is git's pack_name_hash of a path: in effect its last sixteen
// characters other than spaces, the last counting most, so files of one name
// sort together and files ending alike sort near each other.
func git_name(path string) uint32 {
	var hash uint32
	for i := 0; i < len(path); i++ {
		switch c := path[i]; c {
		case ' ', '\t', '\n', '\v', '\f', '\r':
		default:
			hash = (hash >> 2) + uint32(c)<<24
		}
	}
	return hash
}

// git_prune deletes the loose objects the references do not reach and that are
// older than cutoff. An unreachable object in a pack is written out loose by
// git_unpack when its pack is replaced, and ages from then.
func git_prune(storage storage.Storer, reachable map[plumbing.Hash]struct{}, cutoff time.Time) error {
	loose, ok := storage.(storer.LooseObjectStorer)
	if !ok {
		return git.ErrLooseObjectsNotSupported
	}
	root := git_root(storage)
	owner := storage_owner(root)
	return loose.ForEachObjectHash(func(hash plumbing.Hash) error {
		if _, kept := reachable[hash]; kept {
			return nil
		}
		// An object that cannot be dated - packed meanwhile, or deleted - is
		// not this prune's to remove.
		written, err := loose.LooseObjectTime(hash)
		if err != nil || !written.Before(cutoff) {
			return nil
		}
		return storage_delete(owner, git_loose_path(root, hash), func() error { return loose.DeleteLooseObject(hash) })
	})
}

// git_root answers the directory a repository's storage lives in, or "" for
// storage that is not a directory.
func git_root(storage storage.Storer) string {
	directory, err := git_filesystem(storage)
	if err != nil {
		return ""
	}
	return directory.Root()
}

// git_loose_path answers where a repository keeps an object loose.
func git_loose_path(root string, hash plumbing.Hash) string {
	name := hash.String()
	return filepath.Join(root, "objects", name[:2], name[2:])
}

// git_pack writes the reachable objects into one packfile, then deletes their
// loose copies and retires the packs it replaces (git_retire), unpacking
// whatever those hold that is no longer reachable. A delta already stored is kept; names, each object's
// git_name, sort versions of one file together for the delta search, and
// search says which objects stored whole to search for a base, nil meaning
// all of them. The pack is closed - checked, indexed and moved into
// place - before anything is deleted, so a pack that fails to write costs
// nothing; go-git's own repack deletes the loose copies first, and a failed
// close then loses them.
//
// It needs the plain filesystem storer: the push path wraps it to hide
// PackfileWriter, and a wrapped storer cannot pack.
func git_pack(storage storage.Storer, reachable map[plumbing.Hash]struct{}, names map[plumbing.Hash]uint32, search func(plumbing.Hash) bool) error {
	packed, ok := storage.(storer.PackedObjectStorer)
	if !ok {
		return git.ErrPackedObjectsNotSupported
	}
	loose, ok := storage.(storer.LooseObjectStorer)
	if !ok {
		return git.ErrLooseObjectsNotSupported
	}
	packer, ok := storage.(storer.PackfileWriter)
	if !ok {
		return fmt.Errorf("the repository's storage cannot write a packfile")
	}
	directory, err := git_filesystem(storage)
	if err != nil {
		return err
	}
	root := directory.Root()
	owner := storage_owner(root)
	// The pack is written beside the others before it is renamed into place,
	// where a walk may count it before storage_add does.
	defer storage_expire(owner, time.Now())
	previous, err := packed.ObjectPacks()
	if err != nil {
		return err
	}
	settings, err := storage.Config()
	if err != nil {
		return err
	}

	hashes := make([]plumbing.Hash, 0, len(reachable))
	for hash := range reachable {
		hashes = append(hashes, hash)
	}
	writer, err := packer.PackfileWriter()
	if err != nil {
		return err
	}
	encoder := pack.NewEncoder(writer, storage, false)
	encoder.Names = names
	encoder.Search = search
	encoder.Maximum = git_thin_object_maximum
	encoder.Stop = func() bool { return git_repack_stopping(root) }
	written, err := encoder.Encode(hashes, settings.Pack.Window)
	if err != nil {
		writer.Close()
		return err
	}
	// Bytes a repack wrote before carry that pack's name, which may be one
	// retired since: it is claimed back before the pack lands, so no sweep
	// deletes it from under the references.
	if err := git_reinstate(root, written); err != nil {
		writer.Close()
		return err
	}
	// A pack already there under this name is these bytes, and counted.
	name := filepath.Join(root, "objects", "pack", "pack-"+written.String())
	existed := storage_stat(name+".pack") != nil
	if err := writer.Close(); err != nil {
		return err
	}
	if !existed {
		storage_add(owner, storage_file(name+".pack")+storage_file(name+".idx"))
	}

	err = loose.ForEachObjectHash(func(hash plumbing.Hash) error {
		if _, kept := reachable[hash]; kept {
			return storage_delete(owner, git_loose_path(root, hash), func() error { return loose.DeleteLooseObject(hash) })
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, old := range previous {
		if old == written {
			continue
		}
		if err := git_unpack(storage, old, reachable); err != nil {
			return err
		}
		if err := git_retire(root, old); err != nil {
			return err
		}
	}
	if err := git_retired_sweep(root); err != nil {
		return err
	}
	return git_pack_sweep(storage)
}

// git_sweep_age is how long a file named after a missing pack is left before
// the sweep removes it. A push writes its pack's index before the pack itself
// (git_keep), so for a moment the index is named after a pack that is not
// there yet; it is seconds old.
const git_sweep_age = time.Hour

// git_pack_sweep removes whatever is named after a pack that is gone - the
// bitmap and reverse index git writes beside each pack, and any other file of
// that name. go-git deletes only a pack and its index, and the packs on the
// production server were written by git itself, so every repack that replaced
// one left both behind. Sweeping for any orphan rather than naming the packs
// just replaced also clears what an earlier repack stranded, and what a push
// that died between its index and its pack left. A fresh orphan is left for a
// later sweep: it may be a push's index whose pack is still landing, and
// without it the repository could not read that pack.
func git_pack_sweep(storage storage.Storer) error {
	directory, err := git_filesystem(storage)
	if err != nil {
		return err
	}
	// A retired pack's files are left out of the listing (git_live), so they
	// are not taken for a missing pack's until git_retired_sweep deletes it.
	folder := directory.Join("objects", "pack")
	entries, err := directory.ReadDir(folder)
	if err != nil {
		return err
	}
	present := map[string]bool{}
	for _, entry := range entries {
		if base, found := strings.CutSuffix(entry.Name(), ".pack"); found {
			present[base] = true
		}
	}
	owner := storage_owner(directory.Root())
	cutoff := time.Now().Add(-git_sweep_age)
	for _, entry := range entries {
		name := entry.Name()
		base := strings.TrimSuffix(name, filepath.Ext(name))
		if !strings.HasPrefix(base, "pack-") || present[base] || entry.ModTime().After(cutoff) {
			continue
		}
		path := directory.Join(folder, name)
		if err := storage_delete(owner, filepath.Join(directory.Root(), path), func() error { return directory.Remove(path) }); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// git_filesystem answers the directory a repository's storage lives in.
func git_filesystem(storage storage.Storer) (billy.Filesystem, error) {
	holder, ok := storage.(interface{ Filesystem() billy.Filesystem })
	if !ok {
		return nil, fmt.Errorf("the repository's storage is not a directory")
	}
	return holder.Filesystem(), nil
}

// git_pack_grace is how long a pack a repack replaced stays on disk, retired,
// before a sweep deletes it. go-git reads a pack lazily and opens an object
// over 16 KB afresh by its path, even in a store holding its packs open, so a
// fetch reads the packs it found for as long as it runs: deleted at once, they
// failed a fetch that spanned the repack. A retired pack is left out of every
// listing (git_live, git_packs), so only a read already under way uses it.
// The grace bounds that read, it does not track it: a read begun before the
// repack and still running an hour later - a clone of a large repository over
// a slow link - fails on the pack swept from under it. A var so tests can
// change it.
var git_pack_grace = time.Hour

// git_retire_locks holds a lock for each repository while one is held or
// waited for, which git_retired_sweep deletes under and git_reinstate claims a
// retired pack back under, so a pack stored under a retired name is never
// deleted from beneath it.
var git_retire_locks = &git_locks{entries: map[string]*git_lock_entry{}}

// git_retire_lock answers a repository's lock, by its directory with links
// resolved, as go-git's filesystem resolves them: one repository is one lock
// whichever way its path was spelled.
func git_retire_lock(root string) *git_lock_hold {
	key := filepath.Clean(root)
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		key = resolved
	}
	return &git_lock_hold{table: git_retire_locks, key: key}
}

// git_retired_path answers where a pack's retirement mark is kept: beside it,
// named as it is.
func git_retired_path(root string, pack plumbing.Hash) string {
	return filepath.Join(root, "objects", "pack", "pack-"+pack.String()+".retired")
}

// git_retire records that a repack replaced a pack. The mark is the record and
// its time is when, so a crash before the sweep leaves nothing a later sweep
// cannot finish, and a mark a crash lost leaves the pack live for the next
// repack to replace again.
func git_retire(root string, pack plumbing.Hash) error {
	return os.WriteFile(git_retired_path(root, pack), nil, 0644)
}

// git_reinstate claims back a retired pack whose name a pack being stored
// carries. Pack names are their bytes' checksum, so the two are one pack, and
// live again. Under the repository's lock, so a sweep that found the pack
// retired has finished deleting it, or never will.
func git_reinstate(root string, pack plumbing.Hash) error {
	lock := git_retire_lock(root)
	lock.Lock()
	defer lock.Unlock()
	if err := os.Remove(git_retired_path(root, pack)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// git_retired_sweep deletes the packs retired longer ago than git_pack_grace:
// each pack, then its index, then its mark, so a sweep cut short leaves the
// mark for the next. What else git writes beside a pack is left to
// git_pack_sweep, which removes whatever a missing pack leaves. A pack that
// cannot be deleted - open elsewhere, on a system that refuses that - is
// tried again by the next sweep.
func git_retired_sweep(root string) error {
	lock := git_retire_lock(root)
	lock.Lock()
	defer lock.Unlock()
	folder := filepath.Join(root, "objects", "pack")
	entries, err := os.ReadDir(folder)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	owner := storage_owner(root)
	cutoff := time.Now().Add(-git_pack_grace)
	var failure error
	for _, entry := range entries {
		base, found := strings.CutSuffix(entry.Name(), ".retired")
		if !found || !strings.HasPrefix(base, "pack-") {
			continue
		}
		information, err := entry.Info()
		if err != nil || information.ModTime().After(cutoff) {
			continue
		}
		for _, extension := range []string{".pack", ".idx", ".retired"} {
			path := filepath.Join(folder, base+extension)
			if err := storage_delete(owner, path, func() error { return os.Remove(path) }); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if failure == nil {
					failure = err
				}
				break
			}
		}
	}
	return failure
}

// git_retired answers the names ("pack-<hash>") of the retired packs among the
// files of a pack folder.
func git_retired(names []string) map[string]bool {
	retired := map[string]bool{}
	for _, name := range names {
		if base, found := strings.CutSuffix(name, ".retired"); found {
			retired[base] = true
		}
	}
	return retired
}

// git_packs answers the paths of a repository's live packs: its pack files,
// less those a repack retired.
func git_packs(root string) []string {
	folder := filepath.Join(root, "objects", "pack")
	entries, err := os.ReadDir(folder)
	if err != nil {
		return nil
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	retired := git_retired(names)
	var live []string
	for _, name := range names {
		base, found := strings.CutSuffix(name, ".pack")
		if found && strings.HasPrefix(base, "pack-") && !retired[base] {
			live = append(live, filepath.Join(folder, name))
		}
	}
	return live
}

// git_live is a repository's filesystem whose listing of its packs leaves out
// those a repack retired, with their files. go-git finds a repository's packs
// by listing them, so a store opened after a repack reads none of them; a pack
// is still opened by its path, which is how a read begun before the repack
// goes on reading the pack it found.
type git_live struct {
	billy.Filesystem
}

// ReadDir lists a folder, the pack folder without its retired packs.
func (l git_live) ReadDir(path string) ([]os.FileInfo, error) {
	entries, err := l.Filesystem.ReadDir(path)
	if err != nil || filepath.Clean(path) != filepath.Join("objects", "pack") {
		return entries, err
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	retired := git_retired(names)
	live := make([]os.FileInfo, 0, len(entries))
	for _, entry := range entries {
		if !retired[strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))] {
			live = append(live, entry)
		}
	}
	return live, nil
}

// Rename flushes a new packed-refs, and then its folder, around the rename
// that replaces the old: go-git rewrites the file whole when a push deletes a
// packed tag, and a crash before its bytes reached disk could leave it empty,
// every packed tag gone at once. Other renames pass through.
func (l git_live) Rename(from, to string) error {
	release, err := l.guard()
	if err != nil {
		return err
	}
	defer release()
	if filepath.Base(to) != "packed-refs" {
		return l.Filesystem.Rename(from, to)
	}
	root := l.Filesystem.Root()
	if err := git_flush(filepath.Join(root, from)); err != nil {
		return err
	}
	if err := l.Filesystem.Rename(from, to); err != nil {
		return err
	}
	return git_flush(filepath.Dir(filepath.Join(root, to)))
}

// git_live's create paths - a file, a temporary file, a folder, a rename,
// each of which makes the folders it needs - run under the storage lock of the
// user whose repository it is, and are refused once that user is removed
// (storage_make): a push or a repack in flight across a purge would otherwise
// lay the repository's folders again behind it.
func (l git_live) guard() (func(), error) {
	owner := storage_holder(l.Filesystem.Root())
	release := storage_hold(owner)
	if user_absent(owner) {
		release()
		return nil, error_user_absent
	}
	return release, nil
}

func (l git_live) Create(name string) (billy.File, error) {
	release, err := l.guard()
	if err != nil {
		return nil, err
	}
	defer release()
	return l.Filesystem.Create(name)
}

func (l git_live) OpenFile(name string, flag int, mode os.FileMode) (billy.File, error) {
	if flag&os.O_CREATE == 0 {
		return l.Filesystem.OpenFile(name, flag, mode)
	}
	release, err := l.guard()
	if err != nil {
		return nil, err
	}
	defer release()
	return l.Filesystem.OpenFile(name, flag, mode)
}

func (l git_live) TempFile(directory, prefix string) (billy.File, error) {
	release, err := l.guard()
	if err != nil {
		return nil, err
	}
	defer release()
	return l.Filesystem.TempFile(directory, prefix)
}

func (l git_live) MkdirAll(name string, mode os.FileMode) error {
	release, err := l.guard()
	if err != nil {
		return err
	}
	defer release()
	return l.Filesystem.MkdirAll(name, mode)
}

// Chmod passes through, as git_durable's does: embedding hides it.
func (l git_live) Chmod(name string, mode os.FileMode) error {
	if changer, ok := l.Filesystem.(billy.Chmod); ok {
		return changer.Chmod(name, mode)
	}
	return nil
}

// git_unpack writes out loose whatever a pack about to be deleted holds that
// the references no longer reach - a commit force-pushed away, a deleted
// branch - as git's own repack does with --unpack-unreachable. Deleted with its
// pack, such an object went at the next repack however recently it became
// unreachable, and a bare repository keeps no reflog to recover it from.
// Loose, it is dated from now and git_prune keeps it for git_prune_age.
func git_unpack(storage storage.Storer, pack plumbing.Hash, reachable map[plumbing.Hash]struct{}) error {
	directory, err := git_filesystem(storage)
	if err != nil {
		return err
	}
	file, err := directory.Open(directory.Join("objects", "pack", fmt.Sprintf("pack-%s.idx", pack)))
	if err != nil {
		return err
	}
	defer file.Close()
	index := idxfile.NewMemoryIndex()
	if err := idxfile.NewDecoder(file).Decode(index); err != nil {
		return err
	}
	entries, err := index.Entries()
	if err != nil {
		return err
	}
	defer entries.Close()

	root := directory.Root()
	owner := storage_owner(root)
	for {
		entry, err := entries.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if _, kept := reachable[entry.Hash]; kept {
			continue
		}
		found, err := storage.EncodedObject(plumbing.AnyObject, entry.Hash)
		if err != nil {
			return err
		}
		// Written out loose, the object counts from now; one already loose
		// was counted already.
		path := git_loose_path(root, entry.Hash)
		existed := storage_stat(path) != nil
		if _, err := storage.SetEncodedObject(found); err != nil {
			return err
		}
		if !existed {
			storage_add(owner, storage_file(path))
		}
	}
}

// git_pack_count counts a repository's live packs (git_packs).
func git_pack_count(repo_path string) int {
	return len(git_packs(repo_path))
}

// git_unsearched reports a repository holding packs that git_searched does not
// cover, which the next repack searches again.
func git_unsearched(repo_path string) bool {
	if git_pack_count(repo_path) == 0 {
		return false
	}
	return !git_searched(filesystem.NewStorage(osfs.New(repo_path), nil))
}

// git_loose_count counts the loose objects a repository holds, reading only the
// two-character fan-out directories - no stat per object, and nothing outside
// objects/ (a push's quarantine lives beside it and is not part of this).
func git_loose_count(repo_path string) int {
	entries, err := os.ReadDir(filepath.Join(repo_path, "objects"))
	if err != nil {
		return 0
	}
	count := 0
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != 2 {
			continue
		}
		objects, err := os.ReadDir(filepath.Join(repo_path, "objects", entry.Name()))
		if err != nil {
			continue
		}
		count += len(objects)
	}
	return count
}

// git_quarantine makes a directory for this push's objects. It lives inside the
// repository so promoting them is a rename on one filesystem rather than a copy
// through a second one, and so a leftover is visible next to what it belongs to.
func git_quarantine(repo_path string) (string, error) {
	matches, err := filepath.Glob(filepath.Join(repo_path, "incoming-*"))
	if err == nil {
		for _, match := range matches {
			if entry, err := os.Stat(match); err == nil && time.Since(entry.ModTime()) > git_quarantine_maximum {
				os.RemoveAll(match)
			}
		}
	}
	path := filepath.Join(repo_path, "incoming-"+uid())
	if err := storage_make(filepath.Join(path, "objects"), 0755); err != nil {
		return "", fmt.Errorf("unable to create a staging directory: %v", err)
	}
	return path, nil
}

// git_push_pack names the copy of a push's pack kept in its staging directory.
const git_push_pack = "push.pack"

// git_spool takes a push's pack whole into its staging directory, off the
// network, before the owner's push lock is taken (git_receive_pack): taken
// first, a client sending a byte a minute held the lock, and with it every
// push and repository deletion of the owner's, for as long as it liked. From
// when they arrive until the staging directory is removed the bytes count
// against account's storage, as an upload's do (multipart_inflight), and the
// spool is refused once the account's bytes in flight pass budget, when budget
// is positive: pushes spooling at once, or staged and waiting for the lock,
// cannot each take the whole of it. It answers the bytes it counted, which the
// caller gives back where it removes the staging directory; a spool that fails
// removes what it wrote and gives them back itself. The caller closes the file.
func git_spool(pack io.Reader, staging, account string, budget int64) (*os.File, int64, error) {
	file, err := os.OpenFile(filepath.Join(staging, git_push_pack), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	if err != nil {
		return nil, 0, err
	}
	copied := int64(0)
	fail := func(failure error) (*os.File, int64, error) {
		file.Close()
		os.Remove(file.Name())
		if account != "" {
			multipart_inflight_add(account, -copied)
		}
		return nil, 0, failure
	}
	buffer := make([]byte, 32<<10)
	for {
		n, err := pack.Read(buffer)
		if n > 0 {
			copied += int64(n)
			if account != "" {
				multipart_inflight_add(account, int64(n))
				if budget > 0 && multipart_inflight_total(account) > budget {
					return fail(&git_refusal{reason: "push exceeds the storage available to this account"})
				}
			}
			if _, failure := file.Write(buffer[:n]); failure != nil {
				return fail(failure)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(err)
		}
	}
	if copied == 0 {
		return fail(packfile.ErrEmptyPackfile)
	}
	if account == "" {
		return file, 0, nil
	}
	return file, copied, nil
}

// git_receive readies a push's pack, spooled into its staging directory by
// git_spool: indexed, to be kept as it came (git_index), or, when it cannot be
// kept, its objects stored one by one (git_loosen). It answers the index, or
// nil for a push stored object by object. budget, when positive, is the
// decoded bytes the account may still store. An error refuses the push, and
// nothing has reached the repository.
func git_receive(file *os.File, staging, repo_path string, budget int64) (*idxfile.MemoryIndex, error) {
	index, err := git_index(file, repo_path, git_meter{remaining: budget, metered: budget > 0})
	if err == nil {
		return index, nil
	}
	var refusal *git_refusal
	if errors.As(err, &refusal) {
		return nil, err
	}
	info("git_receive: the pack pushed to %s cannot be kept, storing its objects instead: %v", repo_path, err)
	return nil, git_loosen(file, staging, repo_path, budget)
}

// git_index readies a push's pack, in file, to be kept as it came rather than
// as the objects it holds one by one, so the deltas the pushing client found
// are kept. Repacking loose objects finds fewer, and searching for them costs
// more than the push. A thin pack, which a git client pushes, has deltas based
// on objects the repository already holds; those bases are appended, as git's
// index-pack --fix-thin does, since a stored pack must hold every base its
// deltas need. The pack is then parsed once, charging the meter for each object
// it holds and building its index, which is answered; nil for a pack of no
// objects. The parse's work is bounded (git_resolving).
//
// A refusal by the meter refuses the push. Any other error leaves the file as
// it came, for the push to be stored object by object, by the parse that
// stored every push before packs were kept: it decides whether the pack is
// sound, as it always has. That parse reads whole every base in the repository
// a reference delta names, so no such error is answered before each of those
// bases has been held to the size its deltas declare: a pack the first pass
// cannot read to its end is refused, as no parse stores it either.
func git_index(file *os.File, repo_path string, meter git_meter) (index *idxfile.MemoryIndex, err error) {
	// A first pass reads what the entries' headers say: each whole object's
	// size and each delta's, charged before any object is resolved, and the
	// bases of reference deltas. go-git's parser resolves a delta whose base is not in the pack
	// only from a store it has written every object of the pack to, and that
	// writing is what storing a push object by object costs.
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, &git_refusal{reason: fmt.Sprintf("the pack cannot be read: %v", err)}
	}
	scanner := packfile.NewScanner(file)
	_, count, err := scanner.Header()
	if err != nil {
		return nil, &git_refusal{reason: fmt.Sprintf("the pack cannot be read: %v", err)}
	}
	if count > git_entries_maximum {
		return nil, &git_refusal{reason: fmt.Sprintf("the pack holds %d entries, over the %d limit", count, git_entries_maximum)}
	}
	//
	// It also checks what go-git's storage-free parse does not, and git does:
	// each entry's type, and that its content inflates to the size it
	// declares. go-git's scanner refuses content past that size, not short of
	// it. An entry of a type git does not know refuses the push wherever it is
	// in the pack, since go-git's parse into a store, which a pack not kept
	// goes to, panics on type 0; a short entry is left to that parse, and the
	// scan goes on past it so that such an entry later still refuses the push.
	scan := meter
	// The base size each reference delta declares, by the base it names.
	referenced := map[plumbing.Hash]uint64{}
	var candidates []plumbing.Hash
	var short error
	// What each entry resolves to, in the order the entries start, for
	// git_resolving.
	var sizes []git_entry_size
	var resolved int64
	for range count {
		header, err := scanner.NextObjectHeader()
		if err != nil {
			return nil, &git_refusal{reason: fmt.Sprintf("the pack cannot be read: %v", err)}
		}
		if err := scan.entry(); err != nil {
			return nil, err
		}
		var content io.Writer = io.Discard
		var delta *git_delta_sizes
		switch header.Type {
		case plumbing.CommitObject, plumbing.TreeObject, plumbing.BlobObject, plumbing.TagObject:
			if err := scan.charge(header.Length); err != nil {
				return nil, err
			}
			sizes = append(sizes, git_entry_size{offset: header.Offset, size: header.Length})
			resolved += header.Length
		case plumbing.OFSDeltaObject, plumbing.REFDeltaObject:
			if header.Length > git_delta_maximum {
				return nil, &git_refusal{reason: fmt.Sprintf("the pack holds a delta of %d bytes, over the %d limit", header.Length, git_delta_maximum)}
			}
			delta = &git_delta_sizes{}
			content = delta
		default:
			return nil, &git_refusal{reason: fmt.Sprintf("the pack holds an entry of unknown type %d", int(header.Type))}
		}
		written, _, err := scanner.NextObject(content)
		if err != nil {
			return nil, &git_refusal{reason: fmt.Sprintf("the pack cannot be read: %v", err)}
		}
		// What a delta makes is known only from its own first bytes, and
		// go-git's parse builds it whole in memory before saying how large it
		// was: a few kilobytes of copy instructions declared an object of tens
		// of gigabytes. The declared sizes are true bounds, since the patch
		// refuses a delta whose base or result is not the size it declares.
		if delta != nil {
			base, result, ok := delta.sizes()
			if !ok {
				return nil, &git_refusal{reason: "the pack holds a delta whose sizes cannot be read"}
			}
			if base > uint64(git_delta_maximum) || result > uint64(git_delta_maximum) {
				return nil, &git_refusal{reason: fmt.Sprintf("the pack holds a delta of a %d byte object onto a %d byte one, over the %d limit", result, base, git_delta_maximum)}
			}
			// The base a reference delta names may be a repository object of
			// any size, read whole by the parse: what each declares is checked
			// against it below, before it is read.
			if header.Type == plumbing.REFDeltaObject {
				if declared, found := referenced[header.Reference]; !found {
					referenced[header.Reference] = base
					candidates = append(candidates, header.Reference)
				} else if declared != base {
					return nil, &git_refusal{reason: fmt.Sprintf("the pack holds deltas onto %s declaring it %d and %d bytes", header.Reference, declared, base)}
				}
			}
			if err := scan.charge(int64(result)); err != nil {
				return nil, err
			}
			sizes = append(sizes, git_entry_size{offset: header.Offset, size: int64(result)})
			resolved += int64(result)
		}
		if written != header.Length && short == nil {
			short = fmt.Errorf("an entry declaring %d bytes inflates to %d", header.Length, written)
		}
	}

	// Which deltas a reference names are in the pack is known only once they
	// are resolved, so every base the repository holds is appended; one it
	// lacks has to be in the pack, which the parse finds out. A base appended
	// that the pack carries as well is caught below: the index lists an
	// object once, and the pack then holds more objects than its index.
	//
	// Each is checked here, before any other fault of the pack is looked at:
	// a pack not kept is stored object by object (git_loosen), whose parse
	// reads such a base whole as well.
	repository := git_kept(repo_path)
	defer repository.Close()
	var bases []plumbing.Hash
	var lengths []int64
	var appended int64
	for _, hash := range candidates {
		base, err := repository.EncodedObject(plumbing.AnyObject, hash)
		if errors.Is(err, plumbing.ErrObjectNotFound) {
			continue
		}
		if err != nil {
			info("git_index: the base %s in %s cannot be read: %v", hash, repo_path, err)
			return nil, &git_refusal{reason: fmt.Sprintf("the pack holds a delta onto %s, which the repository cannot read", hash)}
		}
		// A delta onto an object of another size than it declares can never
		// apply, and both parses read its base whole before finding so, twice
		// on the kept path: an entry of a few dozen bytes naming a large file
		// would cost the file's size in memory. The declared size is held to
		// git_delta_maximum, so this bounds every base read.
		if declared := referenced[hash]; uint64(base.Size()) != declared {
			return nil, &git_refusal{reason: fmt.Sprintf("the pack holds a delta onto %s declaring it %d bytes, which the repository holds as %d", hash, declared, base.Size())}
		}
		bases = append(bases, hash)
		lengths = append(lengths, base.Size())
		appended += base.Size()
	}

	if short != nil {
		return nil, short
	}
	// A pack ends with a checksum of everything before it, and nothing
	// after. go-git's parser takes a pack cut off exactly at the checksum for
	// a whole one, with a checksum of zeros, and checks nothing past it: such
	// a pack was kept under an all-zero name and streamed to cloners, whom it
	// fails, and the next pack cut the same way found that name taken and was
	// discarded with its objects. Kept whole or not at all: the push is then
	// stored object by object, each checked against its own hash.
	checksum, err := scanner.Checksum()
	if err != nil {
		return nil, fmt.Errorf("the pack's checksum is missing or wrong: %w", err)
	}
	size, err := scanner.SeekFromStart(0)
	if err != nil {
		return nil, err
	}
	information, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if size != information.Size() {
		return nil, fmt.Errorf("%d bytes follow the pack's checksum", information.Size()-size)
	}
	if count == 0 {
		return nil, nil
	}

	// The bases are whole copies of objects the repository holds, and the
	// account is charged for them as for the pushed objects, in the meter's
	// own unit. When they do not fit the pack is not kept: its objects are
	// stored one by one, each whole, needing no base. This is checked again
	// once the parse has charged the deltas too.
	if scan.metered && appended > scan.remaining {
		return nil, fmt.Errorf("the %d bytes of bases the pack needs exceed the %d the account may still store", appended, scan.remaining)
	}
	end := size - sha1.Size
	if len(bases) > 0 {
		// A pack not restored is not the pack as it came, and is not stored
		// object by object either: it would be charged for its bases.
		defer func() {
			if err != nil {
				if problem := git_thin(file, end, count, checksum); problem != nil {
					info("git_index: the pack pushed to %s could not be restored: %v, after: %v", repo_path, problem, err)
					err = &git_refusal{reason: "the pack could not be restored after its bases were appended"}
				}
			}
		}()
		offsets, err := git_thicken(file, repository, count, bases)
		if err != nil {
			return nil, err
		}
		for i, offset := range offsets {
			sizes = append(sizes, git_entry_size{offset: offset, size: lengths[i]})
		}
		resolved += appended
	}

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	indexer := &git_indexer{meter: meter, end: end}
	reader := &git_resolving{file: file, sizes: sizes, remaining: git_resolve_factor * resolved, resolved: resolved}
	parser, err := packfile.NewParser(packfile.NewScanner(reader), indexer)
	if err != nil {
		return nil, err
	}
	if _, err := parser.Parse(); err != nil {
		return nil, err
	}
	if indexer.meter.metered && appended > indexer.meter.remaining {
		return nil, fmt.Errorf("the %d bytes of bases the pack needs exceed the %d the account may still store", appended, indexer.meter.remaining)
	}
	index, err = indexer.Index()
	if err != nil {
		return nil, err
	}
	listed, err := index.Count()
	if err != nil {
		return nil, err
	}
	if held := int64(count) + int64(len(bases)); listed != held {
		return nil, fmt.Errorf("the pack holds %d objects and its index %d: one is in the pack twice", held, listed)
	}
	return index, nil
}

// git_resolve_factor bounds the work of indexing a pushed pack, as a multiple
// of what its objects resolve to (git_resolving). Resolving each object once
// costs once over, and go-git's parser reads each delta about twice. A var so
// a test can lower it.
var git_resolve_factor int64 = 16

// git_resolving is a pushed pack as go-git's parser reads it to resolve its
// deltas, charging the parse, each time it goes back to an entry, for what the
// entry resolves to: sizes, by where each entry starts. The parser keeps the
// objects deltas are based on in a cache of 96 MiB, and resolves one it no
// longer holds again from its chain's root, so a pack whose bases fall out of
// the cache - one larger than the cache, or chains interleaved past it - costs
// the square of what it holds. The parse stops once it has cost
// git_resolve_factor times what the pack resolves to, and the pack is then not
// kept but stored object by object (git_loosen), whose parse resolves each
// object once.
type git_resolving struct {
	file      *os.File
	sizes     []git_entry_size // in the order the entries start
	remaining int64
	resolved  int64 // what the pack's objects resolve to, for the error
}

// git_entry_size is what the entry of a pack starting at offset resolves to,
// sixteen bytes an entry.
type git_entry_size struct {
	offset int64
	size   int64
}

func (r *git_resolving) Read(buffer []byte) (int, error) {
	return r.file.Read(buffer)
}

func (r *git_resolving) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekStart {
		i := sort.Search(len(r.sizes), func(i int) bool { return r.sizes[i].offset >= offset })
		if i < len(r.sizes) && r.sizes[i].offset == offset {
			r.remaining -= r.sizes[i].size
			if r.remaining < 0 {
				return 0, fmt.Errorf("resolving the pack's deltas costs over %d times the %d bytes its objects hold", git_resolve_factor, r.resolved)
			}
		}
	}
	return r.file.Seek(offset, whence)
}

// git_indexer builds a pack's index as go-git's parser resolves it, charging
// the meter for each object the push sent: those before end. The bases
// appended after them were charged before the pack was thickened.
type git_indexer struct {
	idxfile.Writer
	meter git_meter
	end   int64
}

// OnInflatedObjectHeader is called with each object's resolved type and size,
// a delta's included.
func (x *git_indexer) OnInflatedObjectHeader(kind plumbing.ObjectType, size int64, position int64) error {
	if position < x.end {
		if err := x.meter.charge(size); err != nil {
			return err
		}
	}
	return x.Writer.OnInflatedObjectHeader(kind, size, position)
}

// git_loosen stores the objects of a push's pack, in file, one by one in its
// staging directory, for a pack that cannot be kept as it came. It is go-git's
// own parse into a quarantine store: thin deltas resolve through the store's
// reads, which fall through to the repository, and the store meters each
// object it is given.
func git_loosen(file *os.File, staging, repo_path string, budget int64) error {
	store, err := (&git_loader{budget: budget, staging: staging, keep: true}).Load(&transport.Endpoint{Path: repo_path})
	if err != nil {
		return err
	}
	defer git_close(store)
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	parser, err := packfile.NewParserWithStorage(packfile.NewScanner(file), store)
	if err != nil {
		return err
	}
	_, err = parser.Parse()
	return err
}

// git_store moves an accepted push into the repository from its staging
// directory: its pack as it came when git_receive indexed it, or the objects
// it held one by one.
func git_store(staging, repo_path string, index *idxfile.MemoryIndex) error {
	if index != nil {
		return git_keep(staging, repo_path, index)
	}
	return git_promote(staging, repo_path)
}

// git_keep moves a push's pack, indexed by git_index, into the repository.
func git_keep(staging, repo_path string, index *idxfile.MemoryIndex) error {
	pack := filepath.Join(staging, git_push_pack)

	// The index goes in first, as go-git writes them: packs are found by their
	// .pack file, so one is never seen without its index.
	hash := plumbing.Hash(index.PackfileChecksum)
	name := filepath.Join(repo_path, "objects", "pack", "pack-"+hash.String())
	// A repack may have retired a pack of these same bytes: claimed back first,
	// the one already there serves the push and no sweep deletes it later.
	if err := git_reinstate(repo_path, hash); err != nil {
		return err
	}
	if _, err := os.Stat(name + ".pack"); err == nil {
		return nil
	}
	if err := storage_make(filepath.Dir(name), 0755); err != nil {
		return err
	}
	// An index without its pack is left by a push of the same pack that
	// stopped between the two. It is read-only, so it is replaced, not
	// rewritten.
	owner := storage_owner(repo_path)
	if err := storage_delete(owner, name+".idx", func() error { return os.Remove(name + ".idx") }); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	encoded, err := os.OpenFile(name+".idx", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0444)
	if err != nil {
		return err
	}
	if _, err := idxfile.NewEncoder(encoded).Encode(index); err != nil {
		encoded.Close()
		os.Remove(name + ".idx")
		return err
	}
	if err := encoded.Close(); err != nil {
		os.Remove(name + ".idx")
		return err
	}
	if err := os.Chmod(pack, 0444); err != nil {
		os.Remove(name + ".idx")
		return err
	}
	// On disk before it can be found, and found before the references move:
	// after a crash a reference must never name a pack whose bytes were lost.
	if err := git_flush(name + ".idx"); err != nil {
		os.Remove(name + ".idx")
		return err
	}
	if err := git_flush(pack); err != nil {
		os.Remove(name + ".idx")
		return err
	}
	if err := os.Rename(pack, name+".pack"); err != nil {
		os.Remove(name + ".idx")
		return err
	}
	// The push's bytes count from here, so the owner's next push in the
	// storage figure's lifetime sees them.
	storage_add(owner, storage_file(name+".pack")+storage_file(name+".idx"))
	return git_flush(filepath.Dir(name))
}

// git_flush writes a file's contents, or a directory's entries, through to
// disk. A rename or a write is otherwise on disk whenever the kernel gets to
// it, and after a crash a file renamed into place can be there with its bytes
// lost. A directory the system will not flush (Windows opens none for it) is
// skipped: the files are what matter there. Behind a var so a test can see
// what is flushed, and when.
var git_flush = func(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		if information, problem := file.Stat(); problem == nil && information.IsDir() {
			return nil
		}
		return err
	}
	return nil
}

// git_durable is a repository's filesystem whose new files and renames reach
// disk before they can be found. go-git writes a pack to a temporary file and
// renames it into place, and a repack then deletes the loose objects and the
// packs it replaces: without this, a crash could keep the deletions and lose
// the new pack's bytes, and with them the repository's history.
type git_durable struct {
	billy.Filesystem
	root string
}

// Rename flushes what is renamed, then the folder it lands in.
func (d git_durable) Rename(from, to string) error {
	if err := git_flush(filepath.Join(d.root, from)); err != nil {
		return err
	}
	if err := d.Filesystem.Rename(from, to); err != nil {
		return err
	}
	return git_flush(filepath.Dir(filepath.Join(d.root, to)))
}

// Chmod passes through: go-git makes a pack and its index read-only once they
// are in place, through billy.Chmod, which embedding the filesystem hides.
func (d git_durable) Chmod(name string, mode os.FileMode) error {
	if changer, ok := d.Filesystem.(billy.Chmod); ok {
		return changer.Chmod(name, mode)
	}
	return nil
}

// Create answers a file flushed as it closes: a pack's index, written before
// the pack is renamed beside it.
func (d git_durable) Create(name string) (billy.File, error) {
	file, err := d.Filesystem.Create(name)
	if err != nil {
		return nil, err
	}
	return git_durable_file{File: file, path: filepath.Join(d.root, name)}, nil
}

type git_durable_file struct {
	billy.File
	path string
}

func (f git_durable_file) Close() error {
	if err := f.File.Close(); err != nil {
		return err
	}
	return git_flush(f.path)
}

// git_thicken appends bases, whole, to the pack in file, whose deltas need them
// but which does not carry them, and rewrites the pack's object count and
// checksum to match. It answers where each base's entry starts, in the order
// of bases.
func git_thicken(file *os.File, store storer.EncodedObjectStorer, count uint32, bases []plumbing.Hash) ([]int64, error) {
	information, err := file.Stat()
	if err != nil {
		return nil, err
	}
	end := information.Size() - sha1.Size
	if end < 12 {
		return nil, fmt.Errorf("pack too short to hold %d objects", count)
	}
	if err := file.Truncate(end); err != nil {
		return nil, err
	}
	if _, err := file.Seek(end, io.SeekStart); err != nil {
		return nil, err
	}
	buffered := bufio.NewWriter(file)
	writer := &git_archive_counter{w: buffered}
	compressor := zlib.NewWriter(writer)
	offsets := make([]int64, 0, len(bases))
	for _, hash := range bases {
		base, err := store.EncodedObject(plumbing.AnyObject, hash)
		if err != nil {
			return nil, err
		}
		offsets = append(offsets, end+writer.n)
		if err := git_pack_entry(writer, base.Type(), base.Size()); err != nil {
			return nil, err
		}
		content, err := base.Reader()
		if err != nil {
			return nil, err
		}
		compressor.Reset(writer)
		_, err = io.Copy(compressor, content)
		content.Close()
		if err != nil {
			return nil, err
		}
		if err := compressor.Close(); err != nil {
			return nil, err
		}
	}
	if err := buffered.Flush(); err != nil {
		return nil, err
	}

	var total [4]byte
	binary.BigEndian.PutUint32(total[:], count+uint32(len(bases)))
	if _, err := file.WriteAt(total[:], 8); err != nil {
		return nil, err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	digest := sha1.New()
	if _, err := io.Copy(digest, file); err != nil {
		return nil, err
	}
	if _, err := file.Write(digest.Sum(nil)); err != nil {
		return nil, err
	}
	return offsets, nil
}

// git_thin undoes git_thicken: the pack in file is cut back to its own objects,
// which end at end, with the object count and checksum it came with.
func git_thin(file *os.File, end int64, count uint32, checksum plumbing.Hash) error {
	if err := file.Truncate(end); err != nil {
		return err
	}
	if _, err := file.WriteAt(checksum[:], end); err != nil {
		return err
	}
	var total [4]byte
	binary.BigEndian.PutUint32(total[:], count)
	_, err := file.WriteAt(total[:], 8)
	return err
}

// git_promote moves the staged objects into the repository, once the whole pack
// has been accepted. SetEncodedObject writes loose objects, so this is a rename
// per object within one filesystem; an object the repository already holds is
// left where it is, since git object names are their content.
func git_promote(staging, repo_path string) error {
	source := filepath.Join(staging, "objects")
	entries, err := os.ReadDir(source)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // a delete-only push carries no pack and writes nothing
		}
		return err
	}
	// What lands counts from here, so the owner's next push in the storage
	// figure's lifetime sees it - whatever stops the promotion part way.
	var moved int64
	defer func() { storage_add(storage_owner(repo_path), moved) }()
	for _, entry := range entries {
		// Loose objects live in two-character directories. "info" and "pack"
		// are the other names git puts here; neither is written by this path.
		if !entry.IsDir() || len(entry.Name()) != 2 {
			continue
		}
		files, err := os.ReadDir(filepath.Join(source, entry.Name()))
		if err != nil {
			return err
		}
		target := filepath.Join(repo_path, "objects", entry.Name())
		if err := storage_make(target, 0755); err != nil {
			return err
		}
		for _, file := range files {
			to := filepath.Join(target, file.Name())
			if _, err := os.Stat(to); err == nil {
				continue
			}
			if err := os.Rename(filepath.Join(source, entry.Name(), file.Name()), to); err != nil {
				return err
			}
			moved += storage_file(to)
		}
	}
	return nil
}

// git_pushed reads what a push staged before it is stored: its pack, through
// the index git_receive built, or the objects git_loosen stored one by one.
type git_pushed interface {
	HasEncodedObject(plumbing.Hash) error
	EncodedObject(plumbing.ObjectType, plumbing.Hash) (plumbing.EncodedObject, error)
}

// git_pushed_pack reads a push's pack, kept in its staging directory, through
// its index. Thin bases were appended to it, so every delta it holds resolves
// within it. An object over git_held_maximum the pack holds as a delta is read
// through git_chain, as a stored pack's is (git_patched): go-git's stream of
// it went back to the start of its base at every copy from before where the
// last ended, so a pushed tree of one-byte copies alternating between two
// ends of a large base cost a core minutes on every push, with nothing to stop
// it. context ends such a read.
type git_pushed_pack struct {
	context context.Context
	index   *idxfile.MemoryIndex
	pack    *packfile.Packfile
	stored  *git_stored
	files   billy.Filesystem
}

func (p *git_pushed_pack) HasEncodedObject(hash plumbing.Hash) error {
	if held, err := p.index.Contains(hash); err != nil || !held {
		return plumbing.ErrObjectNotFound
	}
	return nil
}

func (p *git_pushed_pack) EncodedObject(_ plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	object, err := p.pack.Get(hash)
	if err != nil || object.Size() <= git_held_maximum || p.stored == nil {
		return object, err
	}
	entry, found := p.stored.entry(hash)
	if !found || (entry.Type != plumbing.OFSDeltaObject && entry.Type != plumbing.REFDeltaObject) {
		return object, nil
	}
	return &git_pushed_patched{EncodedObject: object, pushed: p}, nil
}

// git_pushed_patched is an object over git_held_maximum a push's pack holds as
// a delta, read by applying the delta to its base as it is read (git_chain).
type git_pushed_patched struct {
	plumbing.EncodedObject
	pushed *git_pushed_pack
}

func (o *git_pushed_patched) Reader() (io.ReadCloser, error) {
	chain := &git_chain{context: o.pushed.context, stored: o.pushed.stored, files: o.pushed.files}
	reader, size, err := chain.open(o.Hash(), 0)
	if err == nil && size != o.Size() {
		reader.Close()
		err = fmt.Errorf("%s resolves to %d bytes, not the %d its pack holds", o.Hash(), size, o.Size())
	}
	return reader, err
}

// git_pushed_open opens what a push staged in staging, for git_unconnected:
// the pack index names, or with no index the objects stored one by one, of
// which a push carrying no objects has none. A read of a delta in the pack
// over git_held_maximum stops once ctx ends; the objects stored one by one
// are whole. The function answered closes it.
func git_pushed_open(ctx context.Context, staging string, index *idxfile.MemoryIndex) (git_pushed, func(), error) {
	fs := osfs.New(staging)
	if index == nil {
		store := filesystem.NewStorageWithOptions(fs, cache.NewObjectLRUDefault(), filesystem.Options{LargeObjectThreshold: git_held_maximum})
		return store, func() { git_close(store) }, nil
	}
	file, err := fs.Open(git_push_pack)
	if err != nil {
		return nil, nil, err
	}
	pack := packfile.NewPackfile(index, fs, file, git_held_maximum)
	pushed := &git_pushed_pack{context: ctx, index: index, pack: pack, files: fs}
	// The same pack again, as git_chain reads a stored one: its own
	// descriptor, its entries ordered by the index the push made.
	if held, err := os.Open(filepath.Join(staging, git_push_pack)); err != nil {
		info("git_pushed_open: %s: %v", staging, err)
	} else if stored, err := git_stored_pack_read(held, index); err != nil {
		held.Close()
		info("git_pushed_open: %s: %v", staging, err)
	} else {
		pushed.stored = &git_stored{packs: []git_stored_pack{stored}}
	}
	return pushed, func() {
		pack.Close()
		if pushed.stored != nil {
			pushed.stored.close()
		}
	}, nil
}

// git_unconnected answers the commands, but deletes, whose new tip reaches an
// object neither the push nor the repository holds, as git's receive-pack
// checks before a reference moves: a reference on a commit whose history has
// a gap fails every later clone and every repack.
//
// As git's rev-list --objects --not --all, the walk trusts only what the
// repository's references reach: those objects were checked on their way in.
// An object the repository holds and no reference reaches is not trusted. A
// push whose other commands went ahead stores what a refused command carried,
// a push may carry objects no command names, and a prune takes an unreachable
// commit's older tree before the commit, so such an object may name one the
// repository lacks. The walk reads it like one the push carries.
//
// Commits are judged first. Those the push carries are walked down to the
// commits the repository holds, and each of those is whole when the
// references reach it (git_paint). One they do not is refused: a client sends
// everything the references it was shown do not reach, so it carried any such
// commit it built on. Then the trees: everything the trees of the commits
// pushed onto reach is whole, so a new commit's tree is walked only where it
// differs from its parent's. Blobs are only looked up, never read. A tag's
// target is followed as whatever it is, not as the type the tag declares, and
// each object is settled once for every command that reaches it.
func git_unconnected(commands []*packp.Command, pushed git_pushed, repository storer.Storer) (map[plumbing.ReferenceName]string, error) {
	carried := func(hash plumbing.Hash) bool {
		return pushed.HasEncodedObject(hash) == nil
	}
	read := func(hash plumbing.Hash) (plumbing.EncodedObject, error) {
		if carried(hash) {
			return pushed.EncodedObject(plumbing.AnyObject, hash)
		}
		return repository.EncodedObject(plumbing.AnyObject, hash)
	}

	// What the references name, and the tags they name peeled down to the
	// commits under them: the commits the trusted walk starts from.
	referenced := map[plumbing.Hash]bool{}
	var bases []*object.Commit
	references, err := repository.IterReferences()
	if err != nil {
		return nil, err
	}
	err = references.ForEach(func(reference *plumbing.Reference) error {
		if reference.Type() != plumbing.HashReference {
			return nil
		}
		for hash := reference.Hash(); !referenced[hash]; {
			referenced[hash] = true
			stored, err := repository.EncodedObject(plumbing.AnyObject, hash)
			if err != nil {
				return nil // a reference to nothing reaches nothing
			}
			switch stored.Type() {
			case plumbing.CommitObject:
				commit, err := object.DecodeCommit(repository, stored)
				if err == nil {
					bases = append(bases, commit)
				}
				return nil
			case plumbing.TagObject:
				tag, err := object.DecodeTag(repository, stored)
				if err != nil {
					return nil
				}
				hash = tag.Target
			default:
				return nil
			}
		}
		return nil
	})
	references.Close()
	if err != nil {
		return nil, err
	}

	// The commits and tags the commands reach through what the push carries,
	// down to the commits the repository holds: those are the candidates, and
	// the ones a carried commit names as a parent are what it was pushed onto.
	candidates := map[plumbing.Hash]*object.Commit{}
	onto := map[plumbing.Hash]bool{}
	seen := map[plumbing.Hash]bool{}
	type step struct {
		hash   plumbing.Hash
		parent bool
	}
	var steps []step
	for _, command := range commands {
		if command.Action() != packp.Delete {
			steps = append(steps, step{hash: command.New})
		}
	}
	for len(steps) > 0 {
		s := steps[len(steps)-1]
		steps = steps[:len(steps)-1]
		if seen[s.hash] {
			if s.parent && candidates[s.hash] != nil {
				onto[s.hash] = true
			}
			continue
		}
		seen[s.hash] = true
		stored, err := read(s.hash)
		if err != nil {
			continue // missing: the whole walk below refuses what reaches it
		}
		switch stored.Type() {
		case plumbing.CommitObject:
			if !carried(s.hash) {
				commit, err := object.DecodeCommit(repository, stored)
				if err != nil {
					return nil, err
				}
				candidates[s.hash] = commit
				if s.parent {
					onto[s.hash] = true
				}
				continue
			}
			commit, err := object.DecodeCommit(nil, stored)
			if err != nil {
				return nil, err
			}
			for _, parent := range commit.ParentHashes {
				steps = append(steps, step{hash: parent, parent: true})
			}
		case plumbing.TagObject:
			if referenced[s.hash] && !carried(s.hash) {
				continue
			}
			tag, err := object.DecodeTag(nil, stored)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step{hash: tag.Target})
		}
	}

	// A candidate is whole when a reference reaches it.
	trusted := map[plumbing.Hash]bool{}
	var heads []*object.Commit
	for hash, commit := range candidates {
		if referenced[hash] {
			trusted[hash] = true
		} else {
			heads = append(heads, commit)
		}
	}
	if len(heads) > 0 && len(bases) > 0 {
		load := func(hash plumbing.Hash) (*object.Commit, error) {
			return object.GetCommit(repository, hash)
		}
		marks, _, _, _, err := git_paint(context.Background(), load, heads, bases, git_walk_maximum)
		if err != nil {
			return nil, err
		}
		for _, head := range heads {
			if marks[head.Hash]&git_from_base != 0 {
				trusted[head.Hash] = true
			}
		}
	}

	// Everything the trees of the commits pushed onto reach is whole.
	kept := map[plumbing.Hash]bool{}
	for hash := range onto {
		if !trusted[hash] {
			continue
		}
		trees := []plumbing.Hash{candidates[hash].TreeHash}
		for len(trees) > 0 {
			tree := trees[len(trees)-1]
			trees = trees[:len(trees)-1]
			if kept[tree] {
				continue
			}
			kept[tree] = true
			// As git's own marking, a tree the history lacks marks nothing
			// under it; whatever names it is still walked.
			stored, err := repository.EncodedObject(plumbing.TreeObject, tree)
			if err != nil {
				delete(kept, tree)
				continue
			}
			decoded, err := object.DecodeTree(repository, stored)
			if err != nil {
				delete(kept, tree)
				continue
			}
			for _, entry := range decoded.Entries {
				if entry.Mode == filemode.Dir {
					trees = append(trees, entry.Hash)
				}
			}
		}
	}

	// whole records an object settled: true when it and everything it names
	// are held, false when something is missing.
	whole := map[plumbing.Hash]bool{}
	// named reads what an object names: a commit's tree and parents, a tree's
	// entries but its submodules, a tag's target as whatever it is. Each comes
	// with the type it must have, so a blob is looked up and not read. A tree
	// read here, one the push carries or one the repository holds outside the
	// history its references reach (kept), is refused, with
	// error_git_tree_invalid, when it holds an entry git's fsck refuses: an
	// earlier push's pack, kept whole, can hold a tree nothing named, which a
	// later push's commit then names without carrying it.
	type name struct {
		hash plumbing.Hash
		kind plumbing.ObjectType
	}
	named := func(hash plumbing.Hash, stored plumbing.EncodedObject) ([]name, error) {
		var names []name
		switch stored.Type() {
		case plumbing.CommitObject:
			commit, err := object.DecodeCommit(nil, stored)
			if err != nil {
				return nil, err
			}
			names = append(names, name{commit.TreeHash, plumbing.TreeObject})
			for _, parent := range commit.ParentHashes {
				names = append(names, name{parent, plumbing.CommitObject})
			}
		case plumbing.TreeObject:
			if !git_tree_valid(stored) {
				return nil, error_git_tree_invalid
			}
			tree, err := object.DecodeTree(nil, stored)
			if err != nil {
				return nil, err
			}
			for _, entry := range tree.Entries {
				switch entry.Mode {
				case filemode.Submodule:
				case filemode.Dir:
					names = append(names, name{entry.Hash, plumbing.TreeObject})
				default:
					names = append(names, name{entry.Hash, plumbing.BlobObject})
				}
			}
		case plumbing.TagObject:
			tag, err := object.DecodeTag(nil, stored)
			if err != nil {
				return nil, err
			}
			names = append(names, name{tag.Target, plumbing.AnyObject})
		}
		return names, nil
	}
	// settle answers whether an object is whole as far as is known without
	// reading it, or else the object, whose names must be settled first.
	settle := func(item name) (bool, plumbing.EncodedObject, error) {
		if done, ok := whole[item.hash]; ok {
			return done, nil, nil
		}
		if item.kind == plumbing.BlobObject {
			// A blob names nothing: held or carried is whole.
			whole[item.hash] = carried(item.hash) || repository.HasEncodedObject(item.hash) == nil
			return whole[item.hash], nil, nil
		}
		if kept[item.hash] {
			whole[item.hash] = true
			return true, nil, nil
		}
		stored, err := read(item.hash)
		if err != nil {
			whole[item.hash] = false
			return false, nil, nil
		}
		if carried(item.hash) {
			return false, stored, nil
		}
		switch stored.Type() {
		case plumbing.CommitObject:
			whole[item.hash] = trusted[item.hash]
			return whole[item.hash], nil, nil
		case plumbing.TagObject:
			if referenced[item.hash] {
				whole[item.hash] = true
				return true, nil, nil
			}
		case plumbing.BlobObject:
			whole[item.hash] = true
			return true, nil, nil
		}
		return false, stored, nil
	}

	type frame struct {
		hash  plumbing.Hash
		names []name
		next  int
	}
	// invalid records an object settled as not whole for a tree under it
	// holding an entry git refuses, rather than for an object missing.
	invalid := map[plumbing.Hash]bool{}
	refused := map[plumbing.ReferenceName]string{}
	for _, command := range commands {
		if command.Action() == packp.Delete {
			continue
		}
		done, open, err := settle(name{command.New, plumbing.AnyObject})
		if err != nil {
			return nil, err
		}
		if open != nil {
			// Depth first, without recursion: a pushed history may be a long
			// chain of parents. An object is whole when everything it names
			// is, and the first missing or refused name settles it and every
			// object above it on the stack as not whole.
			var stack []frame
			fail := func(hash plumbing.Hash, refusing bool) {
				whole[hash] = false
				invalid[hash] = refusing
				for _, f := range stack {
					whole[f.hash] = false
					invalid[f.hash] = refusing
				}
				stack = nil
			}
			names, err := named(command.New, open)
			if errors.Is(err, error_git_tree_invalid) {
				fail(command.New, true)
			} else if err != nil {
				return nil, err
			} else {
				stack = []frame{{hash: command.New, names: names}}
			}
			for len(stack) > 0 {
				top := &stack[len(stack)-1]
				if top.next == len(top.names) {
					whole[top.hash] = true
					stack = stack[:len(stack)-1]
					continue
				}
				item := top.names[top.next]
				top.next++
				ok, open, err := settle(item)
				if err != nil {
					return nil, err
				}
				if open != nil {
					names, err := named(item.hash, open)
					if errors.Is(err, error_git_tree_invalid) {
						fail(item.hash, true)
						continue
					}
					if err != nil {
						return nil, err
					}
					stack = append(stack, frame{hash: item.hash, names: names})
					continue
				}
				if !ok {
					fail(item.hash, invalid[item.hash])
				}
			}
			done = whole[command.New]
		}
		if !done {
			refused[command.Name] = "missing necessary objects"
			if invalid[command.New] {
				refused[command.Name] = "tree has an invalid entry"
			}
		}
	}
	return refused, nil
}

// error_git_tree_invalid is a pushed tree holding an entry git's fsck refuses.
var error_git_tree_invalid = errors.New("tree has an invalid entry")

// git_tree_valid reports whether a stored tree holds only entries git's fsck
// accepts: every mode one git knows; no name holding a "/" or one
// git_name_valid refuses; no name twice; and the entries in git's order,
// strictly ascending (git_tree_order), which a listing's pages rely on
// (api_git_tree). Such an entry went into archives as a member outside their
// folder, or over the repository itself once checked out. The tree is read as
// stored: go-git's decoder turns any mode it does not know into one it does.
func git_tree_valid(stored plumbing.EncodedObject) bool {
	names := map[string]bool{}
	previous := ""
	valid := true
	err := git_tree_parse(stored, func(mode filemode.FileMode, name string, _ plumbing.Hash) bool {
		switch mode {
		case filemode.Regular, filemode.Executable, filemode.Deprecated, filemode.Symlink, filemode.Dir, filemode.Submodule:
		default:
			valid = false
		}
		if strings.Contains(name, "/") || !git_name_valid(name) || names[name] {
			valid = false
		}
		order := git_tree_order(object.TreeEntry{Name: name, Mode: git_tree_mode(mode)})
		if len(names) > 0 && order <= previous {
			valid = false
		}
		names[name] = true
		previous = order
		return valid
	})
	return err == nil && valid
}

// git_name_valid reports whether a tree entry's name is one Mochi reads, on a
// push (git_tree_valid) and in its own walks (git_tree_walk, git_noder): split
// at "/" and "\", at least one part and none ".", ".." or a spelling of ".git"
// (git_dotgit), the rule of go-git's pathutil.ValidTreePath but for its
// refusal of control characters. git and its fsck take those, real histories
// hold them (the Finder's custom icon file is "Icon\r"), and Mochi's readers
// carry the name as data: a patch quotes it (unified.Quote), and an archive
// member's name holds its bytes as git archive's does.
func git_name_valid(name string) bool {
	parts := strings.FieldsFunc(name, func(r rune) bool { return r == '/' || r == '\\' })
	if len(parts) == 0 || filepath.VolumeName(name) != "" {
		return false
	}
	for _, part := range parts {
		if part == "." || part == ".." || git_dotgit(part) {
			return false
		}
	}
	return true
}

// git_dotgit reports whether a name stands for ".git" on some filesystem:
// in any case; with the characters HFS+ ignores; with the dots and spaces
// NTFS drops from a name's end, or followed by an NTFS stream (":"); or as
// NTFS's short name for it.
func git_dotgit(name string) bool {
	folded := strings.Map(func(r rune) rune {
		switch {
		case r >= 0x200c && r <= 0x200f, r >= 0x202a && r <= 0x202e, r >= 0x206a && r <= 0x206f, r == 0xfeff:
			return -1
		}
		return r
	}, name)
	if stream := strings.IndexByte(folded, ':'); stream >= 0 {
		folded = folded[:stream]
	}
	folded = strings.ToLower(strings.TrimRight(folded, ". "))
	return folded == ".git" || folded == "git~1"
}

// git_push_refused answers the commands git_unconnected refuses, reading what
// the push staged and the repository as it was before the push. On an error
// every command but a delete is refused, as nothing it reaches is known whole.
// The walk's reads of large pushed deltas stop once ctx ends.
func git_push_refused(ctx context.Context, ep *transport.Endpoint, staging string, index *idxfile.MemoryIndex, commands []*packp.Command) (map[plumbing.ReferenceName]string, error) {
	refused, err := func() (map[plumbing.ReferenceName]string, error) {
		pushed, done, err := git_pushed_open(ctx, staging, index)
		if err != nil {
			return nil, err
		}
		defer done()
		repository, err := (&git_loader{keep: true}).Load(ep)
		if err != nil {
			return nil, err
		}
		defer git_close(repository)
		git_bind(repository, ctx)
		return git_unconnected(commands, pushed, repository)
	}()
	if err != nil {
		refused = map[plumbing.ReferenceName]string{}
		for _, command := range commands {
			if command.Action() != packp.Delete {
				refused[command.Name] = "missing necessary objects"
			}
		}
	}
	return refused, err
}

// git_commands_refused reports each command refused names as refused for the
// reason it maps to, and answers the rest, which go ahead.
func git_commands_refused(commands []*packp.Command, status *packp.ReportStatus, refused map[plumbing.ReferenceName]string) []*packp.Command {
	var rest []*packp.Command
	for _, command := range commands {
		reason, found := refused[command.Name]
		if !found {
			rest = append(rest, command)
			continue
		}
		if status != nil {
			status.CommandStatuses = append(status.CommandStatuses, &packp.CommandStatus{ReferenceName: command.Name, Status: reason})
		}
	}
	return rest
}

// git_references_apply performs the reference updates a push asked for.
//
// go-git's own updateReferences compares nothing against cmd.Old, so a push
// computed against a tip that has since moved silently discarded whatever
// landed meanwhile, and it never checks that cmd.New names an object the
// repository holds, so a command line with no pack left a dangling reference
// that failed every later fetch. Both were answered "ok".
//
// CheckAndSetReference is a locked compare-and-swap on the reference file, so
// an update is atomic even against another process sharing the data directory.
// Create cannot be expressed through it - the API has no "only if absent" mode
// - so it stays a check-then-set, which the per-owner push lock covers. A
// create that would collide with another reference (git_names.taken), one
// already here or one the push itself has made, is refused as git's
// receive-pack refuses it.
//
// The status strings are git's own protocol vocabulary, read by the client and
// not by a person. i18n-ok: git protocol, read by the client not a person.
func git_references_apply(store storer.Storer, commands []*packp.Command) []*packp.CommandStatus {
	statuses := make([]*packp.CommandStatus, 0, len(commands))
	report := func(name plumbing.ReferenceName, status string) {
		statuses = append(statuses, &packp.CommandStatus{ReferenceName: name, Status: status})
	}
	// The branch HEAD names is the repository's default branch: it is what
	// mochi.git.branch.default.get answers, and the repositories app already
	// refuses to remove it. Read once, before any command moves anything.
	head := plumbing.ReferenceName("")
	if reference, err := store.Reference(plumbing.HEAD); err == nil && reference.Type() == plumbing.SymbolicReference {
		head = reference.Target()
	}
	// Read at the first create, and kept as the push goes on, so its own
	// creates and deletes count.
	var names *git_names
	var failure error
	for _, command := range commands {
		current, err := store.Reference(command.Name)
		exists := err == nil
		switch command.Action() {
		case packp.Create:
			if exists {
				report(command.Name, "reference already exists")
				continue
			}
			if names == nil && failure == nil {
				names, failure = git_names_read(store)
			}
			if failure != nil {
				report(command.Name, failure.Error())
				continue
			}
			if other := names.taken(command.Name); other != "" {
				report(command.Name, fmt.Sprintf("'%s' exists; cannot create '%s'", other, command.Name))
				continue
			}
			if store.HasEncodedObject(command.New) != nil {
				report(command.Name, "missing necessary objects")
				continue
			}
			if err := store.SetReference(plumbing.NewHashReference(command.Name, command.New)); err != nil {
				report(command.Name, err.Error())
				continue
			}
			names.add(command.Name)
		case packp.Delete:
			if !exists {
				report(command.Name, "reference does not exist")
				continue
			}
			// Removing the branch HEAD names leaves a repository that clones to
			// nothing, and nothing in the product puts it back except another
			// push. git refuses this and so does the repositories app, so the
			// two ways of deleting a branch answer the same.
			if command.Name == head {
				report(command.Name, "deletion of the current branch prohibited")
				continue
			}
			if current.Hash() != command.Old {
				report(command.Name, "stale info")
				continue
			}
			if err := store.RemoveReference(command.Name); err != nil {
				report(command.Name, err.Error())
				continue
			}
			if names != nil {
				names.remove(command.Name)
			}
		case packp.Update:
			if !exists {
				report(command.Name, "reference does not exist")
				continue
			}
			if store.HasEncodedObject(command.New) != nil {
				report(command.Name, "missing necessary objects")
				continue
			}
			err := store.CheckAndSetReference(
				plumbing.NewHashReference(command.Name, command.New),
				plumbing.NewHashReference(command.Name, command.Old),
			)
			if errors.Is(err, storage.ErrReferenceHasChanged) {
				report(command.Name, "stale info")
				continue
			}
			if err != nil {
				report(command.Name, err.Error())
				continue
			}
		}
		report(command.Name, "ok")
	}
	return statuses
}

// git_reference_pushable reports whether a push may name command's reference,
// as git's receive-pack decides: a well-formed name under refs/, two levels
// below it unless the command deletes it. A new one may not name a lock file
// in any case, or on Windows a device (git_names_reserved).
func git_reference_pushable(command *packp.Command) bool {
	rest, found := strings.CutPrefix(command.Name.String(), "refs/")
	if !found || command.Name.Validate() != nil {
		return false
	}
	if command.Action() == packp.Create && git_names_reserved(command.Name) {
		return false
	}
	return command.Action() == packp.Delete || strings.Contains(rest, "/")
}

// git_funny_commands answers the commands of a push that name a reference no
// push may (git_reference_pushable), each refused as git refuses it. Anything
// outside refs/ is a file beside the repository's own: a pseudo-ref such as
// HEAD, or a name such as CONFIG that a case-insensitive filesystem reads as
// the repository's config.
func git_funny_commands(commands []*packp.Command) map[plumbing.ReferenceName]string {
	refused := map[plumbing.ReferenceName]string{}
	for _, command := range commands {
		if !git_reference_pushable(command) {
			refused[command.Name] = "funny refname"
		}
	}
	return refused
}

// git_names indexes a repository's references under refs/ by their names as
// a case-insensitive filesystem compares them (git_names_fold), and by each
// folder those names sit in, so that a new reference is checked against them
// all at once (taken).
type git_names struct {
	names   map[string]map[plumbing.ReferenceName]bool
	folders map[string]map[plumbing.ReferenceName]bool
}

// git_names_read indexes every reference store holds, loose and packed.
func git_names_read(store storer.ReferenceStorer) (*git_names, error) {
	index := &git_names{names: map[string]map[plumbing.ReferenceName]bool{}, folders: map[string]map[plumbing.ReferenceName]bool{}}
	references, err := store.IterReferences()
	if err != nil {
		return nil, err
	}
	defer references.Close()
	err = references.ForEach(func(reference *plumbing.Reference) error {
		index.add(reference.Name())
		return nil
	})
	if err != nil {
		return nil, err
	}
	return index, nil
}

// git_names_fold is a reference name as the case-insensitive filesystems
// compare it, each component folded alike (git_names_component), so that two
// names any of them stores as one file fold to one string.
func git_names_fold(name plumbing.ReferenceName) string {
	components := strings.Split(name.String(), "/")
	for i, component := range components {
		components[i] = git_names_component(component)
	}
	return strings.Join(components, "/")
}

// git_names_folder is Unicode's full case folding, stateless and so shared.
var git_names_folder = cases.Fold()

// git_names_component is one component of a reference name as the
// case-insensitive filesystems compare it (git_names_unicode). A name in
// ASCII alone, as nearly every one is, folds to its lower case without the
// trailing dots and spaces Windows drops, which is what the whole fold
// answers for it at a fraction of the cost: a push reads every reference
// under its lock.
func git_names_component(component string) string {
	for i := 0; i < len(component); i++ {
		if component[i] >= 0x80 {
			return git_names_unicode(component)
		}
	}
	return strings.TrimRight(strings.ToLower(component), ". ")
}

// git_names_unicode is one component of a reference name as the
// case-insensitive filesystems compare it, folding at least as far as each:
// canonically decomposed, as HFS+ stores names, and case-folded, as Unicode
// matches without case (ς and σ, ſ and s, ß and ss, ﬁ and fi); lowered from
// its upper case, as NTFS compares by upper case alone (ı and i are both I);
// without the default-ignorable code points HFS+ skips (U+200C); and without
// the trailing dots and spaces Windows drops, so that refs/tags/v1./x is
// stored at refs/tags/v1/x.
func git_names_unicode(component string) string {
	folded := norm.NFD.String(git_names_folder.String(norm.NFD.String(component)))
	folded = strings.ToLower(strings.ToUpper(folded))
	folded = strings.Map(func(r rune) rune {
		if unicode.In(r, unicode.Cf, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector) {
			return -1
		}
		return r
	}, folded)
	return strings.TrimRight(norm.NFD.String(folded), ". ")
}

// git_names_windows is whether the server runs on Windows, the only system
// whose files take a device's name: elsewhere a reference may be called CON,
// as GitHub allows.
var git_names_windows = runtime.GOOS == "windows"

// git_names_devices are the names Windows keeps for its devices, as
// git_names_component folds them.
var git_names_devices = func() map[string]bool {
	devices := map[string]bool{"con": true, "prn": true, "aux": true, "nul": true, "conin$": true, "conout$": true}
	for _, digit := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³"} {
		devices["com"+digit] = true
		devices["lpt"+digit] = true
	}
	return devices
}()

// git_names_reserved reports whether a component of name, as a
// case-insensitive filesystem reads it (git_names_component), is a file no
// new reference may be: one ending in .lock, which git takes as its lock on
// the reference the rest of the name gives and go-git's Validate refuses
// only in lower case; or, on a server running on Windows
// (git_names_windows), a device, whose name stands for the device with any
// extension (CON, nul.txt).
func git_names_reserved(name plumbing.ReferenceName) bool {
	for _, component := range strings.Split(name.String(), "/") {
		folded := git_names_component(component)
		base, _, _ := strings.Cut(folded, ".")
		if strings.HasSuffix(folded, ".lock") || (git_names_windows && git_names_devices[strings.TrimRight(base, " ")]) {
			return true
		}
	}
	return false
}

// git_names_folders answers each folder folded sits in, nearest first:
// refs/tags/v1/x sits in refs/tags/v1, refs/tags and refs.
func git_names_folders(folded string) []string {
	var folders []string
	for i := strings.LastIndex(folded, "/"); i > 0; i = strings.LastIndex(folded[:i], "/") {
		folders = append(folders, folded[:i])
	}
	return folders
}

// git_names_first answers the first reference of set, by name, other than
// except, or "" for none.
func git_names_first(set map[plumbing.ReferenceName]bool, except plumbing.ReferenceName) plumbing.ReferenceName {
	first := plumbing.ReferenceName("")
	for name := range set {
		if name != except && (first == "" || name < first) {
			first = name
		}
	}
	return first
}

// add records reference name.
func (n *git_names) add(name plumbing.ReferenceName) {
	if !strings.HasPrefix(name.String(), "refs/") {
		return
	}
	folded := git_names_fold(name)
	if n.names[folded] == nil {
		n.names[folded] = map[plumbing.ReferenceName]bool{}
	}
	n.names[folded][name] = true
	for _, folder := range git_names_folders(folded) {
		if n.folders[folder] == nil {
			n.folders[folder] = map[plumbing.ReferenceName]bool{}
		}
		n.folders[folder][name] = true
	}
}

// remove forgets reference name.
func (n *git_names) remove(name plumbing.ReferenceName) {
	folded := git_names_fold(name)
	delete(n.names[folded], name)
	if len(n.names[folded]) == 0 {
		delete(n.names, folded)
	}
	for _, folder := range git_names_folders(folded) {
		delete(n.folders[folder], name)
		if len(n.folders[folder]) == 0 {
			delete(n.folders, folder)
		}
	}
}

// taken answers a reference a new one called name would collide with, or ""
// for none. A name folding alike (git_names_component), differing only in
// case, Unicode form, ignorable code points or trailing dots, is the same
// file on a case-insensitive filesystem, where the new loose file then stands
// in for the other, which may be packed and so not seen when name alone is
// looked up. A reference whose name is a folder of name's, or one in the
// folder name would be, cannot be stored beside it, here or by any client
// fetching both.
func (n *git_names) taken(name plumbing.ReferenceName) plumbing.ReferenceName {
	folded := git_names_fold(name)
	if other := git_names_first(n.names[folded], name); other != "" {
		return other
	}
	for _, folder := range git_names_folders(folded) {
		if other := git_names_first(n.names[folder], ""); other != "" {
			return other
		}
	}
	return git_names_first(n.folders[folded], "")
}

// git_unwritable_commands answers the commands of a push by identity that name
// a reference of the repository at repo_path it may not write to
// (git_writable), each with the reason it is refused, for refusal when the
// pusher is not the owner. A creation, an update and a deletion are judged
// alike: each moves the reference. Branches, tags and every other reference
// are judged by the same rule.
//
// What the commands are judged by is read once for the push, the references
// the repository holds included (git_writing): read per command, the config,
// with a creator record for each reference collaborators made, and the packed
// references were parsed once for each command, under the owner's push lock.
func git_unwritable_commands(repo_path string, owner *User, identity string, commands []*packp.Command) map[plumbing.ReferenceName]string {
	store := git_kept(repo_path)
	defer git_close(store)
	return git_unwritable_judged(store, owner, identity, commands)
}

// git_unwritable_judged is git_unwritable_commands over an open store.
func git_unwritable_judged(store storage.Storer, owner *User, identity string, commands []*packp.Command) map[plumbing.ReferenceName]string {
	refused := map[plumbing.ReferenceName]string{}
	writing := git_writing_read(store, owner, identity)
	held := map[plumbing.ReferenceName]bool{}
	if !writing.decided {
		references, err := store.IterReferences()
		if err != nil {
			info("git_unwritable_commands: unable to list references: %v", err)
			writing = git_writing{decided: true}
		} else {
			references.ForEach(func(reference *plumbing.Reference) error {
				held[reference.Name()] = true
				return nil
			})
			references.Close()
		}
	}
	for _, command := range commands {
		if writing.judge(command.Name, held[command.Name]) {
			continue
		}
		switch {
		case command.Name.IsBranch():
			refused[command.Name] = "protected branch"
		case command.Name.IsTag():
			refused[command.Name] = "protected tag"
		default:
			refused[command.Name] = "protected reference"
		}
	}
	return refused
}

// git_creator_mode reports whether the repository at repo_path keeps each
// reference to its creator. A config that cannot be read answers true, the
// stricter reading.
func git_creator_mode(repo_path string) bool {
	store := git_kept(repo_path)
	defer git_close(store)
	settings, err := store.Config()
	if err != nil {
		return true
	}
	return git_writers(settings) == git_writers_creator
}

// git_push_creators answers the creator records a push's applied commands
// change: a reference it created is the pusher's, or the owner's with no
// record when the owner pushed, and a reference it deleted keeps no record.
func git_push_creators(commands []*packp.Command, applied []*packp.CommandStatus, identity string, owning bool) map[plumbing.ReferenceName]string {
	ok := map[plumbing.ReferenceName]bool{}
	for _, status := range applied {
		if status.Status == "ok" {
			ok[status.ReferenceName] = true
		}
	}
	creators := map[plumbing.ReferenceName]string{}
	for _, command := range commands {
		if !ok[command.Name] {
			continue
		}
		switch command.Action() {
		case packp.Create:
			if owning {
				creators[command.Name] = ""
			} else {
				creators[command.Name] = identity
			}
		case packp.Delete:
			creators[command.Name] = ""
		}
	}
	return creators
}

// git_deletes_only reports whether every command a push carries removes a
// reference, which is exactly when git sends no packfile. Reading it from the
// commands rather than by looking at the body is git's own rule: send-pack asks
// for pack data the moment one command is not a deletion, so a delete alongside
// anything else still arrives with a pack.
func git_deletes_only(commands []*packp.Command) bool {
	if len(commands) == 0 {
		return false
	}
	for _, command := range commands {
		if command.Action() != packp.Delete {
			return false
		}
	}
	return true
}

// git_receive_pack handles the git-receive-pack service (push). budget is the
// decoded object bytes the owner may still store. pusher is who pushed: anyone
// but the owner writes only to the references the repository's writers
// setting leaves them (git_writable).
func git_receive_pack(c *gin.Context, repo_path string, reader io.ReadCloser, owner *User, pusher *User, budget int64) bool {
	owning := owner != nil && pusher != nil && pusher.UID == owner.UID
	person := git_person(pusher)
	ep := &transport.Endpoint{Path: repo_path}
	ctx := context.Background()
	account := ""
	if owner != nil {
		account = owner.UID
	}

	// The pack lands here first, and it or its objects move into the
	// repository only once the whole pack has been accepted. Without it a push
	// refused part-way - over quota, or a corrupt pack - left everything it had
	// already written on disk, unreachable and counting against the owner's
	// storage with nothing in the product able to reclaim it.
	staging, err := git_quarantine(repo_path)
	if err != nil {
		info("git_receive_pack: %s: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Failed to stage push") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	defer os.RemoveAll(staging)
	if owner != nil {
		// The push is staged beside the repository, where a walk may count it
		// before storage_add does when it lands.
		defer storage_expire(owner.UID, time.Now())
	}

	// Decode the reference update request from the client. Each command is
	// judged, applied and recorded under the owner's push lock, and nothing
	// else bounds how many a push names: one naming more is refused as its
	// commands are read (git_commands_reader), and exactly once decoded.
	req := packp.NewReferenceUpdateRequest()
	if err := req.Decode(&git_commands_reader{reader: reader, lines: git_push_commands_maximum + 1}); errors.Is(err, git_push_excess) {
		info("git_receive_pack: push to %s names over %d references", repo_path, git_push_commands_maximum)
		c.String(http.StatusBadRequest, "A push may name at most %d references", git_push_commands_maximum) // i18n-ok: git protocol, read by the client not a person
		return true
	} else if err != nil {
		info("git_receive_pack: failed to decode request for %s: %v", repo_path, err)
		c.String(http.StatusBadRequest, "Failed to decode request: %v", err) // i18n-ok: git protocol, read by the client not a person
		return true
	}
	if len(req.Commands) > git_push_commands_maximum {
		info("git_receive_pack: push to %s names %d references, over %d", repo_path, len(req.Commands), git_push_commands_maximum)
		c.String(http.StatusBadRequest, "A push may name at most %d references", git_push_commands_maximum) // i18n-ok: git protocol, read by the client not a person
		return true
	}

	// go-git's ReceivePack call updates the references, and its update is what
	// this function replaces - see git_references_apply. Taking the commands
	// off the request leaves it out.
	commands := req.Commands
	req.Commands = nil

	// A push whose every command is a delete carries no packfile at all - git
	// sends the command list, its flush packet, and stops. go-git sets Packfile
	// to the rest of the body whatever is left in it, so it is non-nil at end of
	// input, and git_receive, handed that, answers "empty packfile" and takes
	// the whole push down with it. Nothing here needs the pack, so drop it: a
	// delete moves a reference and stores nothing.
	if git_deletes_only(commands) {
		req.Packfile = nil
	}

	// go-git is handed no pack, which leaves the call the protocol: the pack
	// is taken whole into staging (git_spool) and readied there (git_receive),
	// so it can be kept as it came. go-git's own handling parsed every pushed
	// object into a file of its own, which cost most of the push and was
	// thrown away when the pack was kept. It is taken before the owner's lock,
	// however slowly it arrives; its refusal is reported once the lock is held.
	pack := req.Packfile
	req.Packfile = nil
	var spooled *os.File
	var staged int64
	var refusal error
	if pack != nil {
		spooled, staged, refusal = git_spool(pack, staging, account, budget)
	}
	landed := time.Now()

	// One push per owner at a time, and only for what must be serial: the
	// budget measured again, the pack indexed and metered, its connectivity
	// checked, its objects stored and the references moved. budget was
	// measured before this call from the owner's on-disk total, so pushes
	// running together were each handed the whole remaining quota and the
	// account could overshoot its allowance once per concurrent client.
	lock := git_push_lock(account)
	lock.Lock()
	defer lock.Unlock()
	// What is left of the staging directory goes before the lock is let go,
	// so the next push's measure does not count a pack refused here, and the
	// staged pack stops counting in flight as it goes.
	defer func() {
		if spooled != nil {
			spooled.Close()
		}
		os.RemoveAll(staging)
		multipart_inflight_add(account, -staged)
	}()
	// Measured again under the lock, so a push that waited here behind another
	// does not spend room the other has just filled. The storage figure
	// carries what each push stored.
	if owner != nil {
		held := int64(0)
		if spooled != nil {
			if information, err := spooled.Stat(); err == nil {
				held = information.Size()
			}
		}
		budget = min(budget, git_storage_room(owner, held, landed))
	}

	// A budget of 0 would read as "unmetered", and a push with no room left
	// must store nothing at all: meter it at one byte, which every real object
	// exceeds.
	if budget <= 0 {
		budget = 1
	}

	session, err := git_transport.NewReceivePackSession(ep, nil)
	if err != nil {
		info("git_receive_pack: failed to create session for %s: %v", repo_path, err)
		c.String(http.StatusInternalServerError, "Failed to create session") // i18n-ok: git protocol, read by the client not a person
		return true
	}
	defer session.Close()

	status, err := session.ReceivePack(ctx, req)
	var index *idxfile.MemoryIndex
	if err == nil && pack != nil {
		err = refusal
		if err == nil {
			index, err = git_receive(spooled, staging, repo_path, budget)
			// Closed before the pack is moved into the repository, which a
			// system that cannot rename an open file refuses.
			spooled.Close()
			spooled = nil
		}
		if err != nil && status != nil {
			// As go-git reports a pack it could not store.
			status.UnpackStatus = err.Error()
		}
	}
	if err != nil {
		// The pack was refused. The deferred removal takes what was staged
		// with it, so the repository is exactly as it was, and no reference is
		// touched.
		info("git_receive_pack: %s: %v", repo_path, err)
	} else {
		// What each new tip reaches must be held - in the push or already
		// here - before it is stored or any reference moves onto it, as git's
		// receive-pack checks. A command refused so goes no further, and a
		// push with nothing left to store stores nothing.
		// The walk stops with the push's request: a pusher gone leaves
		// nothing to answer.
		walk := context.Background()
		if c.Request != nil {
			walk = c.Request.Context()
		}
		refused, err := git_push_refused(walk, ep, staging, index, commands)
		if err != nil {
			info("git_receive_pack: %s: unable to check what the push reaches: %v", repo_path, err)
		}
		for name, reason := range refused {
			info("git_receive_pack: %s: %s refused: %s", repo_path, name, reason)
		}
		commands = git_commands_refused(commands, status, git_funny_commands(commands))
		commands = git_commands_refused(commands, status, refused)
		if !owning {
			commands = git_commands_refused(commands, status, git_unwritable_commands(repo_path, owner, person, commands))
		}
		// A push whose every update was refused stores nothing.
		storing := false
		for _, command := range commands {
			storing = storing || command.Action() != packp.Delete
		}
		if storing {
			if err := git_store(staging, repo_path, index); err != nil {
				warn("git_receive_pack: unable to promote staged objects for %s: %v", repo_path, err)
				c.String(http.StatusInternalServerError, "Failed to store push") // i18n-ok: git protocol, read by the client not a person
				return true
			}
		}
		// Opened after promotion so the reference updates below see what just
		// landed rather than a view cached before it did.
		store, err := (&git_loader{keep: true}).Load(ep)
		if err != nil {
			warn("git_receive_pack: unable to reopen %s after promotion: %v", repo_path, err)
			c.String(http.StatusInternalServerError, "Failed to store push") // i18n-ok: git protocol, read by the client not a person
			return true
		}
		applied := git_references_apply(store, commands)
		git_close(store)
		if status != nil {
			status.CommandStatuses = append(status.CommandStatuses, applied...)
		}
		if creators := git_push_creators(commands, applied, person, owning); len(creators) > 0 {
			kept := git_kept(repo_path)
			if err := git_creators_record(kept, creators); err != nil {
				warn("git_receive_pack: %s: unable to record reference creators: %v", repo_path, err)
			}
			git_close(kept)
		}
		// The references are settled, so what a repack would pack is settled
		// too. It runs in the background: the pusher waits for nothing.
		git_repack_consider(repo_path)
	}
	// Which branch an empty repository's HEAD settles on becomes its default
	// branch, which with "creator" writers is the owner's alone: there only the
	// owner's push settles it.
	if owning || !git_creator_mode(repo_path) {
		git_head_settle(repo_path, commands)
	}

	// Always send the report status back to the client if available,
	// even on error — the git protocol requires it
	if status != nil {
		c.Status(http.StatusOK)
		c.Header("Content-Type", "application/x-git-receive-pack-result")
		c.Header("Cache-Control", "no-cache")
		if err := status.Encode(c.Writer); err != nil {
			info("git_receive_pack: failed to encode status: %v", err)
		}
		return true
	}

	// No status report at all — something went very wrong
	if err != nil {
		c.String(http.StatusInternalServerError, "Receive pack failed") // i18n-ok: git protocol, read by the client not a person
	}

	return true
}
