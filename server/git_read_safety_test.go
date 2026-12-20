// Mochi server: what a read of a repository may cost.
//
// The mochi.git builtins were written for a trusted caller, but the
// repositories app hands them to public actions, other apps' service calls
// and remote peers. Each test here pins one ceiling: a blob read, a file
// compared, the number of files and the text a diff renders, a listing's
// page, the two walks of commit.between, and what a merge writes into a
// commit's identity lines.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/tar"
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/idxfile"
	"github.com/go-git/go-git/v5/plumbing/format/objfile"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage"
	sl "go.starlark.net/starlark"
)

// read_identity is the owner's identity in every test here; the access
// grants are made against it.
const read_identity = "12ReadOwnerAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

// read_id pads a label to the shape the entity validator accepts, so the
// builtins see an id they would from a real caller.
func read_id(label string) string {
	return label + strings.Repeat("0", 50-len(label))
}

// read_env makes an empty repository the owner holds every right on, and a
// thread that calls the git builtins as that owner. The repository's entity
// id is the label padded by read_id.
func read_env(t *testing.T, label string) (string, *User, *git.Repository, *sl.Thread) {
	t.Helper()
	repo := read_id(label)
	owner, _ := create_git_test_env(t)
	owner.Identity = &Entity{ID: read_identity}
	os.MkdirAll(filepath.Join(data_dir, "users", owner.UID, test_app.id), 0755)
	os.MkdirAll(filepath.Join(data_dir, "db"), 0755)

	db := db_app_system(owner, test_app)
	if db == nil {
		t.Fatal("db_app_system returned nil")
	}
	defer db.close()
	db.access_setup()
	db.exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( ?, ?, ?, ?, ?, ? )",
		read_identity, "repository/"+repo, "*", 1, read_identity, now())

	if err := git_init(owner, test_app, repo); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	repository, err := git_open(owner, test_app, repo)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}

	thread := &sl.Thread{}
	thread.SetLocal("user", owner)
	thread.SetLocal("owner", owner)
	thread.SetLocal("app", test_app)
	return repo, owner, repository, thread
}

// read_env_repo is read_env for tests that never need the owner.
func read_env_repo(t *testing.T, label string) (string, *git.Repository, *sl.Thread) {
	t.Helper()
	id, _, repo, thread := read_env(t, label)
	return id, repo, thread
}

// read_file is one entry of a snapshot: its mode and content.
type read_file struct {
	mode filemode.FileMode
	data []byte
}

// read_text is a regular file holding s.
func read_text(s string) read_file {
	return read_file{mode: filemode.Regular, data: []byte(s)}
}

// read_blob stores content as a loose blob.
func read_blob(t testing.TB, repo *git.Repository, data []byte) plumbing.Hash {
	t.Helper()
	obj := repo.Storer.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		t.Fatalf("blob writer: %v", err)
	}
	writer.Write(data)
	writer.Close()
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store blob: %v", err)
	}
	return hash
}

// read_snapshot stores a tree holding files, keyed by path; a "/" in a path
// makes a subtree. Entries are ordered the way git orders them, a directory
// sorting as its name with "/" appended.
func read_snapshot(t testing.TB, repo *git.Repository, files map[string]read_file) plumbing.Hash {
	t.Helper()
	direct := map[string]read_file{}
	nested := map[string]map[string]read_file{}
	for path, file := range files {
		if before, after, found := strings.Cut(path, "/"); found {
			if nested[before] == nil {
				nested[before] = map[string]read_file{}
			}
			nested[before][after] = file
		} else {
			direct[path] = file
		}
	}
	var entries []object.TreeEntry
	for name, file := range direct {
		entries = append(entries, object.TreeEntry{Name: name, Mode: file.mode, Hash: read_blob(t, repo, file.data)})
	}
	for name, sub := range nested {
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: read_snapshot(t, repo, sub)})
	}
	key := func(e object.TreeEntry) string {
		if e.Mode == filemode.Dir {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(entries, func(i, j int) bool { return key(entries[i]) < key(entries[j]) })
	obj := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	return hash
}

// read_clock hands every test commit a later time than the last, so the
// commit-time iterators walk a chain newest first.
var read_clock int64

// read_commit stores a commit on tree with the given parents.
func read_commit(t *testing.T, repo *git.Repository, parents []plumbing.Hash, tree plumbing.Hash, message string) plumbing.Hash {
	t.Helper()
	read_clock++
	return read_commit_at(t, repo, parents, tree, message, time.Unix(1700000000+read_clock, 0))
}

// read_commit_at stores a commit made at when.
func read_commit_at(t *testing.T, repo *git.Repository, parents []plumbing.Hash, tree plumbing.Hash, message string, when time.Time) plumbing.Hash {
	t.Helper()
	signature := object.Signature{Name: "Reader", Email: "reader@example.com", When: when}
	commit := &object.Commit{
		Author:       signature,
		Committer:    signature,
		Message:      message,
		TreeHash:     tree,
		ParentHashes: parents,
	}
	obj := repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		t.Fatalf("encode commit: %v", err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store commit: %v", err)
	}
	return hash
}

// read_branch points a branch at a commit.
func read_branch(t *testing.T, repo *git.Repository, name string, hash plumbing.Hash) {
	t.Helper()
	if err := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewBranchReferenceName(name), hash)); err != nil {
		t.Fatalf("set branch %s: %v", name, err)
	}
}

// read_call invokes a builtin the way the interpreter would.
func read_call(t *testing.T, thread *sl.Thread, fn func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) (sl.Value, error) {
	t.Helper()
	return fn(thread, nil, sl.Tuple(args), nil)
}

// TestBlobContentRefusesAnOversizedFile. The blob became one Starlark string
// with no ceiling, so a public repository holding a large file was a
// per-request allocation of that size for anyone allowed to read it. The size
// is the tree entry's, so the refusal must not read the blob.
func TestBlobContentRefusesAnOversizedFile(t *testing.T) {
	id, repo, thread := read_env_repo(t, "blob")
	tree := read_snapshot(t, repo, map[string]read_file{
		"small.txt": read_text("hello"),
		"big.bin":   {mode: filemode.Regular, data: bytes.Repeat([]byte("0"), int(git_read_maximum)+1)},
	})
	read_branch(t, repo, "main", read_commit(t, repo, nil, tree, "files"))

	value, err := read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String("small.txt"))
	if err != nil {
		t.Fatalf("a small file was refused: %v", err)
	}
	if got, _ := sl.AsString(value); got != "hello" {
		t.Errorf("small file content = %q, want %q", got, "hello")
	}

	_, err = read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String("big.bin"))
	if err == nil {
		t.Fatal("a file over git_read_maximum was returned whole")
	}
	if !strings.Contains(err.Error(), "over the") {
		t.Errorf("refusal does not name the limit: %v", err)
	}
}

// TestBlobWriteServesTheBytesAsHeld is #1016: a file's Download is its bytes
// as the repository holds them, of any size and in any encoding - text that
// is not UTF-8 went through a JSON string and came out with every invalid
// byte replaced, and a file over git_read_maximum had no Download at all. A
// file not there writes nothing and answers None.
func TestBlobWriteServesTheBytesAsHeld(t *testing.T) {
	id, repo, thread := read_env_repo(t, "download")
	latin := []byte("caf\xe9 cr\xe8me")
	big := bytes.Repeat([]byte{0, 1, 2, 3}, int(git_read_maximum)/4+1)
	tree := read_snapshot(t, repo, map[string]read_file{
		"latin.txt": {mode: filemode.Regular, data: latin},
		"big.bin":   {mode: filemode.Regular, data: big},
	})
	read_branch(t, repo, "main", read_commit(t, repo, nil, tree, "files"))
	for path, want := range map[string][]byte{"latin.txt": latin, "big.bin": big} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		thread.SetLocal("action", &Action{web: c})
		value, err := read_call(t, thread, api_git_blob_write, sl.String(id), sl.String("main"), sl.String(path))
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if !bytes.Equal(recorder.Body.Bytes(), want) || value != sl.MakeInt(len(want)) {
			t.Errorf("THE POINT: %s served %d bytes (answered %v), not the %d it holds", path, recorder.Body.Len(), value, len(want))
		}
	}
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	thread.SetLocal("action", &Action{web: c})
	if value, err := read_call(t, thread, api_git_blob_write, sl.String(id), sl.String("main"), sl.String("absent.txt")); err != nil || value != sl.None || recorder.Body.Len() != 0 {
		t.Errorf("a file not there answered %v, %v and wrote %d bytes", value, err, recorder.Body.Len())
	}
}

// TestBlobWriteAbortsAFailedDownload is #95: a file whose read fails after
// bytes have gone out marks the action broken, so web_action_written aborts
// the response, as mochi.git.archive's does, rather than ending it as a whole
// file ends and leaving the client part of the file as the file.
func TestBlobWriteAbortsAFailedDownload(t *testing.T) {
	id, owner, repo, thread := read_env(t, "downloadcut")
	data := make([]byte, 2*git_held_maximum)
	rand.New(rand.NewSource(1)).Read(data)
	blob := read_blob(t, repo, data)
	read_branch(t, repo, "main", read_commit(t, repo, nil, read_tree(t, repo, object.TreeEntry{Name: "cut.bin", Mode: filemode.Regular, Hash: blob}), "cut"))
	loose := git_loose_path(git_repo_path(owner, test_app, id), blob)
	information, err := os.Stat(loose)
	if err != nil {
		t.Fatalf("CONTROL: the blob is not loose: %v", err)
	}
	// Loose objects are stored read-only.
	if err := os.Chmod(loose, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(loose, information.Size()/2); err != nil {
		t.Fatal(err)
	}

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	action := &Action{web: c}
	thread.SetLocal("action", action)
	_, err = read_call(t, thread, api_git_blob_write, sl.String(id), sl.String("main"), sl.String("cut.bin"))
	if err == nil || recorder.Body.Len() == 0 || recorder.Body.Len() >= len(data) {
		t.Fatalf("CONTROL: the read did not fail part way: %v after %d bytes", err, recorder.Body.Len())
	}
	if !action.broken.Load() {
		t.Error("THE POINT: a download whose read failed part way was not marked broken")
	}
}

// TestArchiveCarriesAControlCharacterName is #98: git and its fsck take a name
// holding a control character, as the Finder's "Icon\r" does, and the archive
// carries it as its member's name rather than failing the whole archive. The
// blob builtins read the file a listing names, where go-git's commit.File
// refused its path.
func TestArchiveCarriesAControlCharacterName(t *testing.T) {
	id, repo, thread := read_env_repo(t, "archivecontrol")
	tree := read_snapshot(t, repo, map[string]read_file{"Icon\r": read_text("icon"), "a.txt": read_text("a"), "folder/Icon\r": read_text("inner")})
	hash := read_commit(t, repo, nil, tree, "icon")
	read_branch(t, repo, "main", hash)
	commit, err := repo.CommitObject(hash)
	if err != nil {
		t.Fatalf("commit object: %v", err)
	}
	for path, want := range map[string]string{"Icon\r": "icon", "folder/Icon\r": "inner", "a.txt": "a"} {
		value, err := read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String(path))
		if content, _ := sl.AsString(value); err != nil || content != want {
			t.Errorf("THE POINT: blob.content of %q answered %v, %v; want %q", path, value, err, want)
		}
		value, err = read_call(t, thread, api_git_blob_get, sl.String(id), sl.String("main"), sl.String(path))
		if err != nil || value == sl.None {
			t.Errorf("THE POINT: blob.get of %q answered %v, %v", path, value, err)
		}
	}
	for _, path := range []string{"missing", "folder", "a.txt/x", "folder/missing", ""} {
		if value, err := read_call(t, thread, api_git_blob_get, sl.String(id), sl.String("main"), sl.String(path)); err == nil && value != sl.None {
			t.Errorf("CONTROL: blob.get of %q answered %v, %v; want None", path, value, err)
		}
	}
	root, err := commit.Tree()
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	var buffer bytes.Buffer
	if err := git_archive_write_tar(&buffer, repo.Storer, root, "p/", time.Unix(0, 0)); err != nil {
		t.Fatalf("THE POINT: the archive of a tree holding Icon\\r failed: %v", err)
	}
	names := map[string]bool{}
	reader := tar.NewReader(&buffer)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read archive: %v", err)
		}
		names[header.Name] = true
	}
	if !names["p/Icon\r"] || !names["p/a.txt"] {
		t.Errorf("THE POINT: the archive holds %v, want p/Icon\\r and p/a.txt", names)
	}
}

// TestArchiveSkipsAnImplausibleSymlink. The archive writer reads a symlink's
// target with Contents(), and a pusher can store any blob under symlink mode.
// A target longer than any path the OS accepts is left out of the archive.
func TestArchiveSkipsAnImplausibleSymlink(t *testing.T) {
	_, repo, _ := read_env_repo(t, "archive")
	tree := read_snapshot(t, repo, map[string]read_file{
		"file":     read_text("content"),
		"link":     {mode: filemode.Symlink, data: []byte("file")},
		"enormous": {mode: filemode.Symlink, data: bytes.Repeat([]byte("x"), int(git_link_maximum)+1)},
	})
	commit, err := repo.CommitObject(read_commit(t, repo, nil, tree, "links"))
	if err != nil {
		t.Fatalf("commit object: %v", err)
	}
	root, err := commit.Tree()
	if err != nil {
		t.Fatalf("tree: %v", err)
	}

	var buffer bytes.Buffer
	if err := git_archive_write_tar(&buffer, repo.Storer, root, "p/", time.Unix(0, 0)); err != nil {
		t.Fatalf("archive: %v", err)
	}
	names := map[string]string{}
	reader := tar.NewReader(&buffer)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read archive: %v", err)
		}
		names[header.Name] = header.Linkname
	}
	if names["p/link"] != "file" {
		t.Errorf("a plausible symlink was not archived with its target: %q", names["p/link"])
	}
	if _, ok := names["p/file"]; !ok {
		t.Error("a regular file was not archived")
	}
	if _, ok := names["p/enormous"]; ok {
		t.Error("a symlink with a target over git_link_maximum was archived, so its blob was read whole")
	}
}

// TestBlobGetReadsNoWholeFile. Stores were opened with no large-object
// threshold, so go-git read a loose object whole when it was looked up and
// inflated a packed one whole before its first byte: blob.get, which reads 8 KB
// to see whether a file is text, cost the file's whole size per request,
// loose or packed.
func TestBlobGetReadsNoWholeFile(t *testing.T) {
	id, owner, repo, thread := read_env(t, "blobget")
	size := 64 << 20
	tree := read_snapshot(t, repo, map[string]read_file{"large.bin": {mode: filemode.Regular, data: make([]byte, size)}})
	read_branch(t, repo, "main", read_commit(t, repo, nil, tree, "large"))
	allocated := func() uint64 {
		t.Helper()
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		value, err := read_call(t, thread, api_git_blob_get, sl.String(id), sl.String("main"), sl.String("large.bin"))
		runtime.ReadMemStats(&after)
		if err != nil {
			t.Fatalf("blob.get: %v", err)
		}
		if result := read_dict(t, value); result["binary"] != true || result["size"] != size {
			t.Fatalf("blob.get answered %v", result)
		}
		return after.TotalAlloc - before.TotalAlloc
	}
	if got := allocated(); got > uint64(size/4) {
		t.Errorf("THE POINT: blob.get of a loose %d byte file allocated %d bytes", size, got)
	}
	if err := git_repack(git_repo_path(owner, test_app, id)); err != nil {
		t.Fatalf("repack: %v", err)
	}
	if got := allocated(); got > uint64(size/4) {
		t.Errorf("THE POINT: blob.get of a packed %d byte file allocated %d bytes", size, got)
	}
}

// read_copy is a delta's copy of size bytes from offset of its base, as git
// writes it: only the bytes of each that are not zero, a size of 0x10000
// written as none.
func read_copy(offset, size uint32) []byte {
	command := byte(0x80)
	var operands []byte
	for i := range 4 {
		if b := byte(offset >> (8 * i)); b != 0 {
			command |= 1 << i
			operands = append(operands, b)
		}
	}
	if size != 0x10000 {
		for i := range 3 {
			if b := byte(size >> (8 * i)); b != 0 {
				command |= 0x10 << i
				operands = append(operands, b)
			}
		}
	}
	return append([]byte{command}, operands...)
}

// read_alternating is a base over git_held_maximum, and a delta onto it of
// one-byte copies alternating between its two ends, with the delta's result:
// go-git's stream of the result goes back to the start of the base at every
// other copy.
func read_alternating() (base, result, delta []byte) {
	base = make([]byte, 2<<20)
	base[0], base[len(base)-1] = 'a', 'z'
	result = append([]byte("hello"), base[1:1+0x10000]...)
	instructions := append([]byte{5}, "hello"...)
	instructions = append(instructions, read_copy(1, 0x10000)...)
	for len(result) < 3<<19 {
		result = append(result, 'z', 'a')
		instructions = append(instructions, read_copy(uint32(len(base)-1), 1)...)
		instructions = append(instructions, read_copy(0, 1)...)
	}
	delta = append(append(push_delta_size(uint64(len(base))), push_delta_size(uint64(len(result)))...), instructions...)
	return base, result, delta
}

// TestPushWalkReadsADeltaThroughItsBase is #608: the walk of what a push
// reaches (git_unconnected) read its pack's objects through go-git's reader,
// so a pushed tree over git_held_maximum stored as read_alternating's delta
// cost a core minutes on every push, with nothing to stop it. The pushed
// pack's large deltas are read as a stored pack's are (git_chain), and the
// read stops with the push's request.
func TestPushWalkReadsADeltaThroughItsBase(t *testing.T) {
	id, owner, _, _ := read_env(t, "pushedpatched")
	base, result, delta := read_alternating()
	staging, index := store_receive(t, git_repo_path(owner, test_app, id), push_delta_pack(t, base, delta), 0)
	if index == nil {
		t.Fatal("CONTROL: the push's pack was not kept whole")
	}
	hash := plumbing.ComputeHash(plumbing.BlobObject, result)
	read := func(ctx context.Context) (plumbing.EncodedObject, []byte, error) {
		t.Helper()
		pushed, done, err := git_pushed_open(ctx, staging, index)
		if err != nil {
			t.Fatalf("git_pushed_open: %v", err)
		}
		defer done()
		object, err := pushed.EncodedObject(plumbing.AnyObject, hash)
		if err != nil {
			t.Fatalf("the delta's result: %v", err)
		}
		// Fatal: read through go-git's stream it would run for hours.
		if _, patched := object.(*git_pushed_patched); !patched {
			t.Fatalf("THE POINT: a pushed delta over git_held_maximum was read by go-git's stream (%T)", object)
		}
		reader, err := object.Reader()
		if err != nil {
			return object, nil, err
		}
		defer reader.Close()
		content, err := io.ReadAll(reader)
		return object, content, err
	}

	started := time.Now()
	_, content, err := read(context.Background())
	if err != nil || !bytes.Equal(content, result) {
		t.Fatalf("the pushed delta read back %d bytes (%v), not its %d", len(content), err, len(result))
	}
	if elapsed := time.Since(started); elapsed > 30*time.Second {
		t.Errorf("THE POINT: reading the pushed delta took %v", elapsed)
	}

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := read(ended); err == nil {
		t.Error("THE POINT: a read of a pushed delta went on past the end of its push")
	}
}

// TestChainRefusesALooseBaseOfNegativeSize: go-git reads a loose object's
// header size as any signed number, and git_chain made a slice of that size
// for a delta's base, which panicked on a negative one. It is refused.
func TestChainRefusesALooseBaseOfNegativeSize(t *testing.T) {
	directory := t.TempDir()
	hash := plumbing.NewHash("0123456789abcdef0123456789abcdef01234567")
	name := hash.String()
	path := filepath.Join(directory, "objects", name[:2], name[2:])
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	var data bytes.Buffer
	compressor := zlib.NewWriter(&data)
	compressor.Write([]byte("blob -5\x00"))
	compressor.Close()
	if err := os.WriteFile(path, data.Bytes(), 0444); err != nil {
		t.Fatal(err)
	}
	chain := &git_chain{context: context.Background(), stored: &git_stored{}, files: osfs.New(directory)}
	var err error
	func() {
		defer func() {
			if problem := recover(); problem != nil {
				err = fmt.Errorf("panicked: %v", problem)
			}
		}()
		var base git_base
		if base, err = chain.base(hash, 1); err == nil {
			base.release()
		}
	}()
	if !errors.Is(err, objfile.ErrNegativeSize) {
		t.Errorf("THE POINT: a loose base declaring -5 bytes gave %v, want it refused", err)
	}
}

// TestBlobReadsADeltaThroughItsBase is #88: a file over git_held_maximum that
// a pushed pack holds as a delta was read by go-git's stream, which went back
// to the start of its base at every copy from before where the last ended,
// holding the base whole meanwhile: a delta of one-byte copies alternating
// between the two ends of its base cost a core minutes for blob.get's 8 KB and
// hours for the file. It is read with its base in a temporary file, at the
// offsets each copy names, and the read stops when its call does.
func TestBlobReadsADeltaThroughItsBase(t *testing.T) {
	id, owner, repo, thread := read_env(t, "patched")
	base, result, delta := read_alternating()
	store_push(t, git_repo_path(owner, test_app, id), push_delta_pack(t, base, delta), 0)

	// A tree naming the delta's result, which is stored nowhere else.
	hash := plumbing.ComputeHash(plumbing.BlobObject, result)
	tree := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: []object.TreeEntry{{Name: "large.bin", Mode: filemode.Regular, Hash: hash}}}).Encode(tree); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	root, err := repo.Storer.SetEncodedObject(tree)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	read_branch(t, repo, "main", read_commit(t, repo, nil, root, "delta"))

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	value, err := read_call(t, thread, api_git_blob_get, sl.String(id), sl.String("main"), sl.String("large.bin"))
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("blob.get: %v", err)
	}
	if got := read_dict(t, value); got["size"] != len(result) {
		t.Fatalf("blob.get answered %v", got)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > uint64(len(base)/2) {
		t.Fatalf("THE POINT: blob.get of a %d byte file stored as a delta onto a %d byte base allocated %d bytes: the base was held whole", len(result), len(base), allocated)
	}

	// The call's end ends the read.
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	thread.SetLocal("context", ended)
	if _, err := read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String("large.bin")); err == nil {
		t.Error("THE POINT: blob.content of a delta-stored file read on past the end of its call")
	}
	thread.SetLocal("context", context.Background())

	// Read whole, it is the delta's result.
	value, err = read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String("large.bin"))
	if err != nil {
		t.Fatalf("blob.content: %v", err)
	}
	if content, _ := sl.AsString(value); content != string(result) {
		t.Errorf("a delta-stored file read back %d bytes that are not its %d", len(content), len(result))
	}

	// A kept store reads its packs' entries once, however many of its
	// objects are read, and a loose object, which is whole, goes to go-git.
	loose := read_blob(t, repo, make([]byte, 2<<20))
	store := git_kept(git_repo_path(owner, test_app, id))
	read := func(hash plumbing.Hash) plumbing.EncodedObject {
		t.Helper()
		object, err := store.EncodedObject(plumbing.BlobObject, hash)
		if err != nil {
			t.Fatalf("lookup of %s: %v", hash, err)
		}
		reader, err := object.Reader()
		if err != nil {
			t.Fatalf("reader of %s: %v", hash, err)
		}
		io.Copy(io.Discard, reader)
		reader.Close()
		return object
	}
	if _, patched := read(loose).(*git_patched); patched {
		t.Error("a loose object over git_held_maximum was read through the packs")
	}
	if _, patched := read(hash).(*git_patched); !patched {
		t.Fatal("CONTROL: the delta-stored object was not read through the packs")
	}
	first := store.stored
	read(hash)
	if first == nil || store.stored != first {
		t.Error("a kept store read its packs' entries again for a second object")
	}
	store.Close()
	if store.stored != nil {
		t.Error("closing a kept store left its packs' entries open")
	}
}

// TestBlobReadsTheCopyItFindsWhereTwoPacksHoldIt: a file over
// git_held_maximum that one pack holds whole and another as a delta was read
// as whole, judged by the first pack holding it, through go-git's object,
// which names whichever pack go-git's map of them gave first. From the
// delta's pack that was go-git's stream, which counts from the wrong place
// after a copy from before where the last ended, so the file was served with
// wrong bytes, and a push naming it as a base was refused as missing objects.
// It is read from the entry the packs were searched for.
func TestBlobReadsTheCopyItFindsWhereTwoPacksHoldIt(t *testing.T) {
	id, owner, repo, thread := read_env(t, "twopacks")
	path := git_repo_path(owner, test_app, id)

	// A copy from before where the last ended, then one past it: go-git's
	// stream reads the third copy from the wrong place in its base. A pack is
	// named by its checksum, and the packs are searched in name order: the
	// base is drawn again until the pack holding the file whole comes first.
	var base, result, whole, deltas []byte
	for {
		base = push_noise(t, 3<<20)
		result = append([]byte("hello"), base[1<<20:1<<20+0x10000]...)
		result = append(result, base[:16]...)
		result = append(result, base[1<<20+0x20000:1<<20+0x20000+0x100000]...)
		instructions := append([]byte{5}, "hello"...)
		instructions = append(instructions, read_copy(1<<20, 0x10000)...)
		instructions = append(instructions, read_copy(0, 16)...)
		instructions = append(instructions, read_copy(1<<20+0x20000, 0x100000)...)
		delta := append(append(push_delta_size(uint64(len(base))), push_delta_size(uint64(len(result)))...), instructions...)
		deltas = push_delta_pack(t, base, delta)
		_, whole = push_blob(t, result)
		if bytes.Compare(whole[len(whole)-20:], deltas[len(deltas)-20:]) < 0 {
			break
		}
	}
	hash := plumbing.ComputeHash(plumbing.BlobObject, result)
	store_push(t, path, deltas, 0)
	store_push(t, path, whole, 0)
	folder := filepath.Join(path, "objects", "pack")
	name := "pack-" + plumbing.Hash(deltas[len(deltas)-20:]).String()
	if packs := git_packs(path); len(packs) != 2 || filepath.Base(packs[1]) != name+".pack" {
		t.Fatalf("CONTROL: the packs are %v, not the whole copy's and then %s", packs, name)
	}

	// go-git's own object of the delta's copy, read through its stream, is
	// not the file: otherwise nothing here tells which copy was read.
	file, err := os.Open(filepath.Join(folder, name+".idx"))
	if err != nil {
		t.Fatal(err)
	}
	index := idxfile.NewMemoryIndex()
	err = idxfile.NewDecoder(file).Decode(index)
	file.Close()
	if err != nil {
		t.Fatal(err)
	}
	files := osfs.New(folder)
	opened, err := files.Open(name + ".pack")
	if err != nil {
		t.Fatal(err)
	}
	packed := packfile.NewPackfile(index, files, opened, git_held_maximum)
	defer packed.Close()
	streamed, err := packed.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	read := func(object plumbing.EncodedObject) []byte {
		t.Helper()
		reader, err := object.Reader()
		if err != nil {
			t.Fatalf("reader of %s: %v", hash, err)
		}
		defer reader.Close()
		content, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read of %s: %v", hash, err)
		}
		return content
	}
	if bytes.Equal(read(streamed), result) {
		t.Fatal("CONTROL: go-git's stream read the delta's copy right")
	}

	// Handed go-git's object of the delta's copy, the store reads the copy
	// its own search finds, the whole one, rightly.
	store := git_kept(path)
	defer store.Close()
	stored, done := store.packs()
	if stored == nil {
		t.Fatal("CONTROL: the store read no packs")
	}
	entry, found := stored.entry(hash)
	done()
	if !found || entry.Type != plumbing.BlobObject {
		t.Fatalf("CONTROL: the first pack holding the file is not the one holding it whole (%v, %v)", found, entry.Type)
	}
	if !bytes.Equal(read(&git_patched{EncodedObject: streamed, store: store}), result) {
		t.Fatal("THE POINT: a file two packs hold was read as the whole copy through go-git's stream of the delta")
	}

	// Through the repository, whichever pack go-git finds it in.
	tree := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: []object.TreeEntry{{Name: "large.bin", Mode: filemode.Regular, Hash: hash}}}).Encode(tree); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	root, err := repo.Storer.SetEncodedObject(tree)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	read_branch(t, repo, "main", read_commit(t, repo, nil, root, "two packs"))
	for i := range 16 {
		value, err := read_call(t, thread, api_git_blob_content, sl.String(id), sl.String("main"), sl.String("large.bin"))
		if err != nil {
			t.Fatalf("blob.content: %v", err)
		}
		if content, _ := sl.AsString(value); content != string(result) {
			t.Fatalf("THE POINT: read %d of a file two packs hold gave %d bytes that are not its %d (%s)", i, len(content), len(result), value.Type())
		}
	}
}

// read_short is a writer with room for so many bytes, failing the write that
// would take it past them: a disk filling, a peer gone.
type read_short struct {
	room int
}

func (w *read_short) Write(p []byte) (int, error) {
	if len(p) > w.room {
		written := w.room
		w.room = 0
		return written, errors.New("no room left")
	}
	w.room -= len(p)
	return len(p), nil
}

// TestArchiveReportsItsLastWrite. Every archive's last bytes - the zip
// central directory, the tar end blocks, the compressor's final block - are
// written by Close, whose error was dropped: an archive cut short there was
// reported whole, and a peer told it had the archive.
func TestArchiveReportsItsLastWrite(t *testing.T) {
	_, repo, _ := read_env_repo(t, "archiveclose")
	tree := read_snapshot(t, repo, map[string]read_file{"file": read_text("content")})
	commit, err := repo.CommitObject(read_commit(t, repo, nil, tree, "files"))
	if err != nil {
		t.Fatalf("commit object: %v", err)
	}
	root, err := commit.Tree()
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	for format, write := range read_archive_writers {
		var whole bytes.Buffer
		if err := write(&whole, repo.Storer, root, "p/", time.Unix(0, 0)); err != nil {
			t.Fatalf("CONTROL: %s archive: %v", format, err)
		}
		if err := write(&read_short{room: whole.Len() - 1}, repo.Storer, root, "p/", time.Unix(0, 0)); err == nil {
			t.Errorf("THE POINT: a %s archive whose last byte could not be written was reported whole", format)
		}
	}
}

// read_archive_writers are the archive writers by format.
var read_archive_writers = map[string]func(io.Writer, storer.EncodedObjectStorer, *object.Tree, string, time.Time) error{
	"zip":     git_archive_write_zip,
	"tar":     git_archive_write_tar,
	"tar.gz":  git_archive_write_targz,
	"tar.bz2": git_archive_write_tarbz2,
}

// TestTreeWalksReportAnUnreadableDirectory. Diffs, archives and the path walks
// of thin packs and filters walked trees with go-git's tree walker, which ends
// with no error at a directory it cannot read: a diff or an archive past a
// damaged or missing directory came back short, reported whole. Each now
// fails, naming the directory.
func TestTreeWalksReportAnUnreadableDirectory(t *testing.T) {
	id, repo, thread := read_env_repo(t, "unreadable")
	blob := func(text string) plumbing.Hash { return read_blob(t, repo, []byte(text)) }
	missing := plumbing.NewHash(strings.Repeat("d", 40))
	// "b" sorts before "c": the walk meets the missing directory with a file
	// still to come after it.
	damaged := read_tree(t, repo,
		object.TreeEntry{Name: "a", Mode: filemode.Regular, Hash: blob("a")},
		object.TreeEntry{Name: "b", Mode: filemode.Dir, Hash: missing},
		object.TreeEntry{Name: "c", Mode: filemode.Regular, Hash: blob("c")})
	whole := read_tree(t, repo,
		object.TreeEntry{Name: "a", Mode: filemode.Regular, Hash: blob("a")},
		object.TreeEntry{Name: "b", Mode: filemode.Dir, Hash: read_tree(t, repo, object.TreeEntry{Name: "x", Mode: filemode.Regular, Hash: blob("x")})},
		object.TreeEntry{Name: "c", Mode: filemode.Regular, Hash: blob("c")})
	tree := func(hash plumbing.Hash) *object.Tree {
		t.Helper()
		found, err := repo.TreeObject(hash)
		if err != nil {
			t.Fatalf("tree: %v", err)
		}
		return found
	}

	changes, err := git_changes(context.Background(), repo, nil, tree(whole), "")
	if err != nil || len(changes) != 3 {
		t.Fatalf("CONTROL: a whole tree's diff answered %d changes, %v; want 3", len(changes), err)
	}
	if changes, err := git_changes(context.Background(), repo, nil, tree(damaged), ""); err == nil {
		t.Errorf("THE POINT: a diff past a missing directory answered %d changes and no error", len(changes))
	} else if !strings.Contains(err.Error(), `"b"`) {
		t.Errorf("the diff's error %q does not name the directory", err)
	}

	for format, write := range read_archive_writers {
		if err := write(io.Discard, repo.Storer, tree(whole), "p/", time.Unix(0, 0)); err != nil {
			t.Fatalf("CONTROL: a whole tree's %s archive: %v", format, err)
		}
		if err := write(io.Discard, repo.Storer, tree(damaged), "p/", time.Unix(0, 0)); err == nil {
			t.Errorf("THE POINT: a %s archive past a missing directory was reported whole", format)
		}
	}

	commits := map[string]plumbing.Hash{
		"whole":   read_commit(t, repo, nil, whole, "whole"),
		"damaged": read_commit(t, repo, nil, damaged, "damaged"),
	}
	var paths []string
	if err := git_walk_paths(context.Background(), repo.Storer, []plumbing.Hash{commits["whole"]}, func(path string, _ plumbing.Hash) { paths = append(paths, path) }); err != nil {
		t.Fatalf("CONTROL: walking a whole tree: %v", err)
	}
	if fmt.Sprint(paths) != "[ a b b/x c]" {
		t.Errorf("CONTROL: a whole tree walked %q, want [ a b b/x c]", paths)
	}
	if err := git_walk_paths(context.Background(), repo.Storer, []plumbing.Hash{commits["damaged"]}, func(string, plumbing.Hash) {}); err == nil {
		t.Error("THE POINT: a path walk past a missing directory reported no error")
	}

	// Over HTTP the 200 and the archive's first files are out when the walk
	// fails, and the writer then closes it as an archive of fewer files: the
	// action is marked broken, so web_action_written aborts the response.
	for name, hash := range commits {
		read_branch(t, repo, name, hash)
	}
	archive := func(ref string) (*Action, error) {
		t.Helper()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/repositories/archive", nil)
		action := &Action{web: c}
		thread.SetLocal("action", action)
		_, err := read_call(t, thread, api_git_archive, sl.String(id), sl.String(ref), sl.String("zip"))
		return action, err
	}
	if action, err := archive("whole"); err != nil || action.broken.Load() {
		t.Fatalf("CONTROL: a whole tree's archive over HTTP answered %v, broken %v", err, action.broken.Load())
	}
	action, err := archive("damaged")
	if err == nil {
		t.Error("THE POINT: an archive over HTTP past a missing directory reported no error")
	}
	if !action.broken.Load() {
		t.Error("THE POINT: an archive over HTTP that failed part way left its response to end as though whole")
	}
}

// read_archive_env is a repository holding one file on main, the cache in a
// directory of the test's own, and anyone allowed to read it. It answers the
// repository, its owner, the file's blob and a thread calling as the owner.
func read_archive_env(t *testing.T, label string) (string, *User, plumbing.Hash, *sl.Thread) {
	t.Helper()
	saved := cache_dir
	cache_dir = t.TempDir()
	t.Cleanup(func() { cache_dir = saved })
	id, owner, repo, thread := read_env(t, label)
	blob := read_blob(t, repo, []byte("archived content\n"))
	tree := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: []object.TreeEntry{{Name: "file.txt", Mode: filemode.Regular, Hash: blob}}}).Encode(tree); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	root, err := repo.Storer.SetEncodedObject(tree)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	read_branch(t, repo, "main", read_commit(t, repo, nil, root, "archived"))
	db := db_app_system(owner, test_app)
	defer db.close()
	db.exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( '*', ?, 'read', 1, ?, ? )", "repository/"+id, read_identity, now())
	return id, owner, blob, thread
}

// read_archive asks for main's zip archive over HTTP on thread, from address,
// and answers the bytes served.
func read_archive(t *testing.T, thread *sl.Thread, id, address string) ([]byte, error) {
	t.Helper()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("GET", "/repositories/archive", nil)
	c.Request.RemoteAddr = address + ":4000"
	thread.SetLocal("action", &Action{web: c})
	_, err := read_call(t, thread, api_git_archive, sl.String(id), sl.String("main"), sl.String("zip"))
	return recorder.Body.Bytes(), err
}

// TestArchiveIsKept is #454 and #455: every request built a whole archive
// afresh, so the app metered them, by a clock a signed-out visitor or a peer's
// new identity could hold or step around. An archive built is kept by its
// commit, format and prefix, and a request for it again reads what was kept.
func TestArchiveIsKept(t *testing.T) {
	id, owner, blob, thread := read_archive_env(t, "kept")
	first, err := read_archive(t, thread, id, "192.0.2.1")
	if err != nil || len(first) == 0 {
		t.Fatalf("CONTROL: the first archive answered %d bytes, %v", len(first), err)
	}
	// Built again, the archive would fail: its file is gone.
	name := blob.String()
	if err := os.Remove(filepath.Join(git_repo_path(owner, test_app, id), "objects", name[:2], name[2:])); err != nil {
		t.Fatalf("removing the file's blob: %v", err)
	}
	second, err := read_archive(t, thread, id, "192.0.2.1")
	if err != nil || !bytes.Equal(first, second) {
		t.Errorf("THE POINT: the archive asked for again was built again (%d bytes, %v), not read from what was kept", len(second), err)
	}
}

// TestArchiveIsKeptWhereTheAppCannotWrite: archives were kept in the app's
// own part of the cache under a name mochi.cache could write, so the app could
// put any bytes where the repository's archive was then served from, and the
// name carried nothing of the writer, so a change to the archive writers went
// on serving what the old ones had kept. The archive stays in the owner's part
// of the app's cache, under a name no mochi.cache call may have, and its name
// carries git_archive_version.
func TestArchiveIsKeptWhereTheAppCannotWrite(t *testing.T) {
	id, owner, _, thread := read_archive_env(t, "planted")
	tip, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	hash := read_resolve(t, tip, "main")
	git_close(tip.Storer)
	path := git_archive_path(owner, test_app, id, *hash, "zip", "")
	base := filepath.Join(cache_dir, "apps", owner.UID, test_app.id)
	name, err := filepath.Rel(base, path)
	if err != nil || !filepath.IsLocal(name) {
		t.Fatalf("THE POINT: the archive is kept at %s, outside the owner's part of the app's cache, %s", path, base)
	}
	if !slices.Contains(strings.Split(filepath.ToSlash(name), "/"), strconv.Itoa(git_archive_version)) {
		t.Errorf("THE POINT: the archive's name %s does not carry the writer's version %d", name, git_archive_version)
	}

	write := sl.NewBuiltin("mochi.cache.write", api_cache_write)
	if _, err := api_cache_write(thread, write, sl.Tuple{sl.String("control"), sl.String("bytes")}, nil); err != nil {
		t.Fatalf("CONTROL: the app could not write its own cache: %v", err)
	}
	api_cache_write(thread, write, sl.Tuple{sl.String(filepath.ToSlash(name)), sl.String("planted")}, nil)
	served, err := read_archive(t, thread, id, "192.0.2.1")
	if err != nil {
		t.Fatalf("the archive was not served: %v", err)
	}
	if string(served) == "planted" {
		t.Error("THE POINT: the app wrote the bytes served as the repository's archive")
	}
}

// TestArchiveBuildsWaitForASlot is #455: nothing bounded how many archives
// were built at once, each compressing a whole tree. A build waits for one of
// git_archive_builds' slots, for as long as its call lasts.
func TestArchiveBuildsWaitForASlot(t *testing.T) {
	id, _, _, thread := read_archive_env(t, "slots")
	saved := git_archive_builds
	git_archive_builds = make(chan struct{}, 1)
	t.Cleanup(func() { git_archive_builds = saved })
	git_archive_builds <- struct{}{}

	ending, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	thread.SetLocal("context", ending)
	if served, err := read_archive(t, thread, id, "192.0.2.1"); err == nil || len(served) != 0 {
		t.Errorf("THE POINT: an archive was built with every slot held (%d bytes, %v)", len(served), err)
	}
	<-git_archive_builds
	thread.SetLocal("context", context.Background())
	if served, err := read_archive(t, thread, id, "192.0.2.1"); err != nil || len(served) == 0 {
		t.Errorf("CONTROL: with a slot free the archive answered %d bytes, %v", len(served), err)
	}
}

// TestArchiveBuiltOnceAtATime is #455: a request for an archive being built
// waits for that build and is served what it kept, rather than building it
// beside it.
func TestArchiveBuiltOnceAtATime(t *testing.T) {
	id, owner, _, thread := read_archive_env(t, "once")
	tip, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	hash := read_resolve(t, tip, "main")
	git_close(tip.Storer)
	path := git_archive_path(owner, test_app, id, *hash, "zip", "")
	building := make(chan struct{})
	git_archive_lock.Lock()
	git_archive_building[path] = building
	git_archive_lock.Unlock()

	type answer struct {
		served []byte
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		served, err := read_archive(t, thread, id, "192.0.2.1")
		answered <- answer{served, err}
	}()
	select {
	case got := <-answered:
		t.Fatalf("THE POINT: a request for an archive being built was answered beside the build (%d bytes, %v)", len(got.served), got.err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("as the build kept it"), 0644); err != nil {
		t.Fatal(err)
	}
	git_archive_lock.Lock()
	delete(git_archive_building, path)
	git_archive_lock.Unlock()
	close(building)
	select {
	case got := <-answered:
		if got.err != nil || string(got.served) != "as the build kept it" {
			t.Errorf("THE POINT: the waiting request was served %q, %v, not what the build kept", got.served, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting request was not answered once the build ended")
	}
}

// TestArchiveSignedOutMeteredByAddress is #454: the repositories app metered
// every signed-out caller of a repository on one clock, since an app is not
// told a caller's address, so one request every ten seconds kept every other
// signed-out visitor from downloading. Core meters them by address.
func TestArchiveSignedOutMeteredByAddress(t *testing.T) {
	id, owner, _, _ := read_archive_env(t, "address")
	anonymous := &sl.Thread{}
	anonymous.SetLocal("app", test_app)
	anonymous.SetLocal("owner", owner)
	signed := &sl.Thread{}
	signed.SetLocal("app", test_app)
	signed.SetLocal("owner", owner)
	signed.SetLocal("user", owner)
	for _, address := range []string{"192.0.2.7", "192.0.2.8"} {
		rate_limit_git_archive.reset(address)
		t.Cleanup(func() { rate_limit_git_archive.reset(address) })
	}

	for i := range rate_limit_git_archive.limit {
		if _, err := read_archive(t, anonymous, id, "192.0.2.7"); err != nil {
			t.Fatalf("CONTROL: signed-out request %d from one address was refused: %v", i+1, err)
		}
	}
	var limited *RateLimitError
	if _, err := read_archive(t, anonymous, id, "192.0.2.7"); !errors.As(err, &limited) {
		t.Errorf("THE POINT: signed-out request %d a minute from one address gave %v, want it limited", rate_limit_git_archive.limit+1, err)
	}
	if _, err := read_archive(t, anonymous, id, "192.0.2.8"); err != nil {
		t.Errorf("THE POINT: a signed-out caller at another address was refused: %v", err)
	}
	if _, err := read_archive(t, signed, id, "192.0.2.7"); err != nil {
		t.Errorf("a signed-in caller at a limited address was refused: %v", err)
	}
}

// read_diff_repository is a base and head that change one small file and
// one file too large to compare.
func read_diff_repository(t *testing.T) (string, *git.Repository, *sl.Thread) {
	t.Helper()
	id, repo, thread := read_env_repo(t, "diff")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{
		"small.txt": read_text("a\n"),
		"large.txt": read_text("old\n"),
	}), "base")
	head := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{
		"small.txt": read_text("b\n"),
		"large.txt": {mode: filemode.Regular, data: bytes.Repeat([]byte("x\n"), int(git_compare_maximum)/2+1)},
	}), "head")
	read_branch(t, repo, "base", base)
	read_branch(t, repo, "head", head)
	return id, repo, thread
}

// TestDiffLeavesOversizedFilesUncompared. changes.Patch() compared every file
// whatever its size, and go-git's line diff runs for minutes on a few
// megabytes of differing lines - under a one-hour internal deadline the
// Starlark call timeout cannot interrupt. A file over git_compare_maximum on
// either side is listed with a note instead.
func TestDiffLeavesOversizedFilesUncompared(t *testing.T) {
	id, _, thread := read_diff_repository(t)
	value, err := read_call(t, thread, api_git_diff, sl.String(id), sl.String("base"), sl.String("head"))
	if err != nil {
		t.Fatalf("diff: %v", err)
	}
	patch, _ := sl.AsString(value)
	if !strings.Contains(patch, "-a\n") || !strings.Contains(patch, "+b\n") {
		t.Errorf("the small file was not diffed:\n%s", patch)
	}
	if !strings.Contains(patch, "diff --git a/large.txt b/large.txt\n# not compared:") {
		t.Errorf("the oversized file carries no note:\n%.400s", patch)
	}
	if strings.Contains(patch, "+x\n") || len(patch) > 4096 {
		t.Errorf("the oversized file was compared and rendered (%d bytes of patch)", len(patch))
	}
}

// TestDiffStatsSkipsOversizedFiles. diff.stats paid the whole comparison to
// return per-file counts; a file too large to compare is reported skipped.
func TestDiffStatsSkipsOversizedFiles(t *testing.T) {
	id, _, thread := read_diff_repository(t)
	value, err := read_call(t, thread, api_git_diff_stats, sl.String(id), sl.String("base"), sl.String("head"))
	if err != nil {
		t.Fatalf("diff.stats: %v", err)
	}
	result := read_dict(t, value)
	files := read_files(t, result["files"])
	if files["small.txt"]["additions"] != 1 || files["small.txt"]["deletions"] != 1 || files["small.txt"]["skipped"] != false {
		t.Errorf("small.txt counts = %v, want one addition and one deletion", files["small.txt"])
	}
	if files["large.txt"]["skipped"] != true || files["large.txt"]["additions"] != 0 {
		t.Errorf("large.txt = %v, want skipped with no counts", files["large.txt"])
	}
	if result["truncated"] != false {
		t.Error("a two-file diff was reported truncated")
	}
}

// read_dict decodes a Starlark dict of scalars, nested lists included.
func read_dict(t *testing.T, value sl.Value) map[string]any {
	t.Helper()
	dict, ok := value.(*sl.Dict)
	if !ok {
		t.Fatalf("result is %T, want dict", value)
	}
	out := map[string]any{}
	for _, item := range dict.Items() {
		key, _ := sl.AsString(item[0])
		out[key] = read_value(t, item[1])
	}
	return out
}

func read_value(t *testing.T, value sl.Value) any {
	t.Helper()
	switch v := value.(type) {
	case sl.String:
		return string(v)
	case sl.Bool:
		return bool(v)
	case sl.Int:
		n, _ := v.Int64()
		return int(n)
	case *sl.List:
		var out []any
		for i := 0; i < v.Len(); i++ {
			out = append(out, read_value(t, v.Index(i)))
		}
		return out
	case sl.Tuple:
		// sl_encode renders a Go slice as a tuple.
		out := []any{}
		for _, item := range v {
			out = append(out, read_value(t, item))
		}
		return out
	case *sl.Dict:
		return read_dict(t, v)
	case sl.NoneType:
		return nil
	}
	t.Fatalf("unexpected Starlark value %T", value)
	return nil
}

// read_files indexes a diff.stats file list by name.
func read_files(t *testing.T, value any) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	list, _ := value.([]any)
	for _, item := range list {
		file, _ := item.(map[string]any)
		name, _ := file["name"].(string)
		out[name] = file
	}
	return out
}

// TestDiffStopsAtTheChangesLimit. A diff of two commits can touch any number
// of files; both the rendered patch and the stats stop at git_changes_maximum
// and say so.
func TestDiffStopsAtTheChangesLimit(t *testing.T) {
	id, repo, thread := read_env_repo(t, "many")
	before := map[string]read_file{"keep": read_text("k")}
	after := map[string]read_file{"keep": read_text("k")}
	for i := 0; i <= git_changes_maximum; i++ {
		after[fmt.Sprintf("f%04d", i)] = read_text("new\n")
	}
	base := read_commit(t, repo, nil, read_snapshot(t, repo, before), "base")
	head := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, after), "head")
	read_branch(t, repo, "base", base)
	read_branch(t, repo, "head", head)

	value, err := read_call(t, thread, api_git_diff, sl.String(id), sl.String("base"), sl.String("head"))
	if err != nil {
		t.Fatalf("diff: %v", err)
	}
	patch, _ := sl.AsString(value)
	if !strings.Contains(patch, "# diff truncated: 1 more files\n") {
		t.Errorf("a diff of %d files carries no truncation note", git_changes_maximum+1)
	}
	if strings.Count(patch, "diff --git ") != git_changes_maximum {
		t.Errorf("rendered %d files, want %d", strings.Count(patch, "diff --git "), git_changes_maximum)
	}

	value, err = read_call(t, thread, api_git_diff_stats, sl.String(id), sl.String("base"), sl.String("head"))
	if err != nil {
		t.Fatalf("diff.stats: %v", err)
	}
	result := read_dict(t, value)
	if result["truncated"] != true {
		t.Error("stats over the changes limit were not reported truncated")
	}
	if files, _ := result["files"].([]any); len(files) != git_changes_maximum {
		t.Errorf("stats listed %d files, want %d", len(files), git_changes_maximum)
	}
}

// TestDiffStopsWhenTheCallIsCancelled. thread.Cancel is only observed between
// interpreter steps, so the 90 s call timeout could not stop a diff already
// running inside Go. Checking the call's context between files means a
// cancelled call stops at the next file instead of running to the end.
func TestDiffStopsWhenTheCallIsCancelled(t *testing.T) {
	id, repo, thread := read_diff_repository(t)
	base, _ := repo.CommitObject(*read_resolve(t, repo, "base"))
	head, _ := repo.CommitObject(*read_resolve(t, repo, "head"))
	base_tree, _ := base.Tree()
	head_tree, _ := head.Tree()
	changes, err := base_tree.Diff(head_tree)
	if err != nil {
		t.Fatalf("diff: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	patch, err := git_patch(ctx, changes)
	if err != nil {
		t.Fatalf("git_patch: %v", err)
	}
	if patch != fmt.Sprintf("# diff truncated: %d more files\n", len(changes)) {
		t.Errorf("a cancelled diff still rendered:\n%.300s", patch)
	}

	thread.SetLocal("context", ctx)
	value, err := read_call(t, thread, api_git_diff_stats, sl.String(id), sl.String("base"), sl.String("head"))
	if err != nil {
		t.Fatalf("diff.stats: %v", err)
	}
	result := read_dict(t, value)
	if result["truncated"] != true {
		t.Error("cancelled stats were not reported truncated")
	}
	if files, _ := result["files"].([]any); len(files) != 0 {
		t.Errorf("cancelled stats still compared %d files", len(files))
	}
}

func read_resolve(t *testing.T, repo *git.Repository, ref string) *plumbing.Hash {
	t.Helper()
	hash, err := git_resolve_ref(repo, ref)
	if err != nil {
		t.Fatalf("resolve %s: %v", ref, err)
	}
	return hash
}

// TestMergeAuthorIsSanitised. go-git writes "name <email>" into the commit
// with no escaping, so a newline in the author name injected a header line -
// an injected committer line replaced the real one on decode - and the
// repositories app forwards both fields from a remote peer's merge event.
func TestMergeAuthorIsSanitised(t *testing.T) {
	id, repo, thread := read_env_repo(t, "merge")
	main := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "main")
	feature := read_commit(t, repo, []plumbing.Hash{main}, read_snapshot(t, repo, map[string]read_file{
		"a": read_text("a"), "b": read_text("b"),
	}), "feature")
	read_branch(t, repo, "main", main)
	read_branch(t, repo, "feature", feature)

	name := "Eve\ncommitter Mallory <mallory@evil> 1700000000 +0000\ngpgsig fake"
	_, err := read_call(t, thread, api_git_merge_perform,
		sl.String(id), sl.String("feature"), sl.String("main"), sl.String("squash it"),
		sl.String(name), sl.String("<eve@x>\n"), sl.String("squash"))
	if err != nil {
		t.Fatalf("merge: %v", err)
	}

	tip, err := repo.CommitObject(*read_resolve(t, repo, "main"))
	if err != nil {
		t.Fatalf("read the merge commit: %v", err)
	}
	if tip.Committer.Name == "Mallory" {
		t.Error("the injected committer line replaced the real committer")
	}
	if strings.ContainsAny(tip.Author.Name, "<>\r\n") || strings.ContainsAny(tip.Author.Email, "<>\r\n") {
		t.Errorf("the identity reached the commit unsanitised: name %q email %q", tip.Author.Name, tip.Author.Email)
	}
	if tip.Author.Email != "eve@x" {
		t.Errorf("author email = %q, want %q", tip.Author.Email, "eve@x")
	}
}

// TestIdentityStripsWhatGitStrips pins git_identity itself.
func TestIdentityStripsWhatGitStrips(t *testing.T) {
	cases := map[string]string{
		"Plain Name":                  "Plain Name",
		" padded ":                    "padded",
		"a<b>c":                       "abc",
		"line\nbreak\r":               "linebreak",
		"nul\x00byte":                 "nulbyte",
		"\n<committer x@y 1 +0000>\n": "committer x@y 1 +0000",
	}
	for in, want := range cases {
		if got := git_identity(in); got != want {
			t.Errorf("git_identity(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestCommitLogIgnoresSiblingPaths. The path filter was a bare prefix test,
// so the log for "src" included every commit touching "src2/" or "src.txt".
func TestCommitLogIgnoresSiblingPaths(t *testing.T) {
	id, repo, thread := read_env_repo(t, "log")
	first := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{
		"src/a.txt": read_text("a"),
	}), "touch src")
	second := read_commit(t, repo, []plumbing.Hash{first}, read_snapshot(t, repo, map[string]read_file{
		"src/a.txt": read_text("a"), "src2/b.txt": read_text("b"),
	}), "touch src2")
	third := read_commit(t, repo, []plumbing.Hash{second}, read_snapshot(t, repo, map[string]read_file{
		"src/a.txt": read_text("a"), "src2/b.txt": read_text("b"), "src.txt": read_text("c"),
	}), "touch src.txt")
	read_branch(t, repo, "main", third)

	messages := func(path string) []string {
		value, err := read_call(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String(path), sl.None)
		if err != nil {
			t.Fatalf("log %q: %v", path, err)
		}
		var out []string
		for _, item := range read_value(t, value).([]any) {
			out = append(out, item.(map[string]any)["message"].(string))
		}
		return out
	}
	if got := messages("src"); len(got) != 1 || got[0] != "touch src" {
		t.Errorf("log for src = %v, want only the commit that touched src/", got)
	}
	if got := messages("src/"); len(got) != 1 {
		t.Errorf("log for src/ = %v, want the same one commit", got)
	}
	if got := messages(""); len(got) != 3 {
		t.Errorf("log for the whole tree = %v, want all three commits", got)
	}
}

// TestCommitLogComparesEachCommitWithItsParents. The log compared each commit
// with the next one the walk visited rather than with its parents, so after a
// merge a branch's work was credited to the merge and to commits on the other
// branch that never touched the path.
func TestCommitLogComparesEachCommitWithItsParents(t *testing.T) {
	id, repo, thread := read_env_repo(t, "parents")
	root := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{
		"readme": read_text("r"),
	}), "root")
	side := read_commit(t, repo, []plumbing.Hash{root}, read_snapshot(t, repo, map[string]read_file{
		"readme": read_text("r"), "lib/g.txt": read_text("g"),
	}), "side adds g")
	main := read_commit(t, repo, []plumbing.Hash{root}, read_snapshot(t, repo, map[string]read_file{
		"readme": read_text("r"), "f.txt": read_text("f"),
	}), "main adds f")
	merge := read_commit(t, repo, []plumbing.Hash{main, side}, read_snapshot(t, repo, map[string]read_file{
		"readme": read_text("r"), "f.txt": read_text("f"), "lib/g.txt": read_text("g"),
	}), "merge side")
	resolved := read_commit(t, repo, []plumbing.Hash{merge, side}, read_snapshot(t, repo, map[string]read_file{
		"readme": read_text("r"), "f.txt": read_text("f"), "lib/g.txt": read_text("g, resolved"),
	}), "merge again, resolving g")
	read_branch(t, repo, "main", resolved)

	messages := func(path string) []string {
		value, err := read_call(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String(path), sl.None)
		if err != nil {
			t.Fatalf("log %q: %v", path, err)
		}
		var out []string
		for _, item := range read_value(t, value).([]any) {
			out = append(out, item.(map[string]any)["message"].(string))
		}
		sort.Strings(out)
		return out
	}
	want := func(path string, expected ...string) {
		t.Helper()
		sort.Strings(expected)
		if got := messages(path); strings.Join(got, "|") != strings.Join(expected, "|") {
			t.Errorf("log for %q = %v, want %v", path, got, expected)
		}
	}
	// THE POINT: the merge took g whole from the side branch, so the side
	// commit is g's change; root and the merge are not.
	want("lib/g.txt", "side adds g", "merge again, resolving g")
	want("lib", "side adds g", "merge again, resolving g")
	want("f.txt", "main adds f")
	want("readme", "root")
	want("missing.txt")
	// A merge's tree differs from both its parents', so it is a change to the
	// whole tree.
	want("", "root", "side adds g", "main adds f", "merge side", "merge again, resolving g")
}

// read_messages answers the messages of the commits a list or log call
// returns, in its order.
func read_messages(t *testing.T, thread *sl.Thread, fn func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) []string {
	t.Helper()
	value, err := read_call(t, thread, fn, args...)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	var out []string
	for _, item := range read_value(t, value).([]any) {
		out = append(out, item.(map[string]any)["message"].(string))
	}
	return out
}

func read_same(t *testing.T, label string, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("%s = %v, want %v", label, got, want)
	}
}

// TestCommitListsAreNewestFirst. Both lists walked depth first down first
// parents, so a merged branch's commits came after the whole main line back
// to the root, however recent they were.
func TestCommitListsAreNewestFirst(t *testing.T) {
	id, repo, thread := read_env_repo(t, "newest")
	files := func(names ...string) plumbing.Hash {
		snapshot := map[string]read_file{}
		for _, name := range names {
			snapshot[name] = read_text(name)
		}
		return read_snapshot(t, repo, snapshot)
	}
	root := read_commit(t, repo, nil, files("readme"), "root")
	main := read_commit(t, repo, []plumbing.Hash{root}, files("readme", "lib/a"), "main adds a")
	side := read_commit(t, repo, []plumbing.Hash{root}, files("readme", "lib/b"), "side adds b")
	later := read_commit(t, repo, []plumbing.Hash{main}, files("readme", "lib/a", "notes"), "main adds notes")
	merge := read_commit(t, repo, []plumbing.Hash{later, side}, files("readme", "lib/a", "lib/b", "notes"), "merge side")
	read_branch(t, repo, "main", merge)

	// THE POINT: the side branch's commit sits by its time, not after root.
	read_same(t, "commit list", read_messages(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(10), sl.MakeInt(0)),
		"merge side", "main adds notes", "side adds b", "main adds a", "root")
	// A deeper page comes from the remembered walk, in the same order.
	read_same(t, "second page", read_messages(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(2), sl.MakeInt(2)),
		"side adds b", "main adds a")
	read_same(t, "history of lib", read_messages(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String("lib"), sl.None),
		"merge side", "side adds b", "main adds a")
}

// TestCommitLogLeavesOutChangesAMergeDiscarded. A merge that kept the path as
// one parent had it goes on through that parent only, as git log does, so a
// change on the other side that the merge threw away is not the path's
// history. Every parent was walked, and such a change was listed.
func TestCommitLogLeavesOutChangesAMergeDiscarded(t *testing.T) {
	id, repo, thread := read_env_repo(t, "discarded")
	files := func(f, g, h string) plumbing.Hash {
		return read_snapshot(t, repo, map[string]read_file{"f": read_text(f), "g": read_text(g), "h": read_text(h)})
	}
	root := read_commit(t, repo, nil, files("1", "1", "1"), "root")
	side := read_commit(t, repo, []plumbing.Hash{root}, files("2", "1", "1"), "side changes f")
	main := read_commit(t, repo, []plumbing.Hash{root}, files("1", "2", "2"), "main changes g and h")
	merge := read_commit(t, repo, []plumbing.Hash{main, side}, files("1", "2", "1"), "merge, keeping main's f and side's h")
	read_branch(t, repo, "main", merge)

	log := func(path string) []string {
		return read_messages(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String(path), sl.None)
	}
	// THE POINT: the merge kept the first parent's f and the second's h, so
	// neither side's change to them is listed.
	read_same(t, "history of f", log("f"), "root")
	read_same(t, "history of h", log("h"), "root")
	read_same(t, "history of g", log("g"), "main changes g and h", "root")
}

// TestCommitListsBreakTiesAsGitDoes. Between commits of the same second, git
// log lists first the one it reached first: a merge's parents in their order.
func TestCommitListsBreakTiesAsGitDoes(t *testing.T) {
	id, repo, thread := read_env_repo(t, "ties")
	when := time.Unix(1800000000, 0)
	root := read_commit_at(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"readme": read_text("r")}), "root", when.Add(-time.Hour))
	var parents []plumbing.Hash
	all := map[string]read_file{"readme": read_text("r")}
	for _, name := range []string{"p1", "p2", "p3", "p4"} {
		tree := read_snapshot(t, repo, map[string]read_file{"readme": read_text("r"), "lib/" + name: read_text(name)})
		parents = append(parents, read_commit_at(t, repo, []plumbing.Hash{root}, tree, name, when))
		all["lib/"+name] = read_text(name)
	}
	merge := read_commit_at(t, repo, parents, read_snapshot(t, repo, all), "octopus", when.Add(time.Second))
	read_branch(t, repo, "main", merge)

	// THE POINT: the four parents share a second, and come in their order.
	read_same(t, "commit list", read_messages(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(10), sl.MakeInt(0)),
		"octopus", "p1", "p2", "p3", "p4", "root")
	read_same(t, "history of lib", read_messages(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String("lib"), sl.None),
		"octopus", "p1", "p2", "p3", "p4")
}

// TestCommitWalkHoldsFewWaitingCommits. A walk queues a merge's parents all
// at once; a merge of thousands of parents with long messages would hold every
// one of them in memory while its walk lasted.
func TestCommitWalkHoldsFewWaitingCommits(t *testing.T) {
	_, repo, _ := read_env_repo(t, "wide")
	when := time.Unix(1800000000, 0)
	tree := read_snapshot(t, repo, map[string]read_file{"readme": read_text("r")})
	root := read_commit_at(t, repo, nil, tree, "root", when.Add(-time.Hour))
	var parents []plumbing.Hash
	want := []string{"octopus"}
	for i := range git_log_held + 8 {
		name := fmt.Sprintf("p%03d", i)
		parents = append(parents, read_commit_at(t, repo, []plumbing.Hash{root}, tree, name, when))
		want = append(want, name)
	}
	want = append(want, "root")
	tip, err := repo.CommitObject(read_commit_at(t, repo, parents, tree, "octopus", when.Add(time.Second)))
	if err != nil {
		t.Fatalf("tip: %v", err)
	}

	walk := git_log_start(repo, tip, nil)
	first, err := walk.Next()
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	// THE POINT: with every parent waiting, only git_log_held are kept read.
	held := 0
	for _, entry := range walk.queue {
		if entry.commit != nil {
			held++
		}
	}
	if len(walk.queue) != len(parents) || held > git_log_held {
		t.Errorf("waiting %d, held %d; want %d waiting, at most %d held", len(walk.queue), held, len(parents), git_log_held)
	}
	// The rest are read again in their turn, in the same order.
	got := []string{first.Message}
	walk.ForEach(func(c *object.Commit) error {
		got = append(got, c.Message)
		return nil
	})
	read_same(t, "walk", got, want...)
}

// TestCommitBetweenMatchesReachability. between walks both histories newest
// first and stops once everything left is base's; whatever it lists must be
// exactly what head reaches and base does not, across merges both ways and a
// commit whose clock was set behind its parent's, newest first.
func TestCommitBetweenMatchesReachability(t *testing.T) {
	id, repo, thread := read_env_repo(t, "reach")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	commit := func(message string, parents ...plumbing.Hash) plumbing.Hash {
		return read_commit(t, repo, parents, tree, message)
	}
	root := commit("root")
	a1 := commit("a1", root)
	b1 := commit("b1", root)
	a2 := commit("a2", a1)
	b2 := commit("b2", b1)
	b3 := commit("b3", b2, a2) // main merged into the feature
	a3 := commit("a3", a2, b2) // the feature's start merged into main
	b4 := commit("b4", b3)
	// A commit dated before its own parent and grandparent, as a wrong clock
	// writes it.
	read_clock -= 3
	skewed := commit("skewed", b4)
	read_clock += 10
	b5 := commit("b5", skewed)
	refs := map[string]plumbing.Hash{"root": root, "a1": a1, "a2": a2, "a3": a3, "b1": b1, "b2": b2, "b3": b3, "b4": b4, "skewed": skewed, "b5": b5}
	for name, hash := range refs {
		read_branch(t, repo, name, hash)
	}

	ancestors := func(hash plumbing.Hash) map[plumbing.Hash]bool {
		seen := map[plumbing.Hash]bool{}
		queue := []plumbing.Hash{hash}
		for len(queue) > 0 {
			h := queue[0]
			queue = queue[1:]
			if seen[h] {
				continue
			}
			seen[h] = true
			c, err := repo.CommitObject(h)
			if err != nil {
				t.Fatalf("commit %s: %v", h, err)
			}
			queue = append(queue, c.ParentHashes...)
		}
		return seen
	}
	for base := range refs {
		for head := range refs {
			value, err := read_call(t, thread, api_git_commit_between, sl.String(id), sl.String(base), sl.String(head))
			if err != nil {
				t.Fatalf("between %s..%s: %v", base, head, err)
			}
			excluded := ancestors(refs[base])
			want := map[string]bool{}
			for h := range ancestors(refs[head]) {
				if !excluded[h] {
					want[h.String()] = true
				}
			}
			got := map[string]bool{}
			for _, item := range read_value(t, value).([]any) {
				entry := item.(map[string]any)
				got[entry["sha"].(string)] = true
			}
			if len(got) != len(want) {
				t.Errorf("between %s..%s listed %d commits, want %d", base, head, len(got), len(want))
				continue
			}
			for sha := range want {
				if !got[sha] {
					t.Errorf("between %s..%s left out %s", base, head, sha)
				}
			}
		}
	}
}

// read_counter wraps a repository's object store and counts the objects read
// from it, by type.
type read_counter struct {
	storage.Storer
	reads map[plumbing.ObjectType]int
}

func (s *read_counter) EncodedObject(kind plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	o, err := s.Storer.EncodedObject(kind, hash)
	if err == nil {
		s.reads[o.Type()]++
	}
	return o, err
}

// read_counted opens repo again over a counting store.
func read_counted(t *testing.T, repo *git.Repository) (*git.Repository, *read_counter) {
	t.Helper()
	counter := &read_counter{Storer: repo.Storer, reads: map[plumbing.ObjectType]int{}}
	counted, err := git.Open(counter, nil)
	if err != nil {
		t.Fatalf("open counted: %v", err)
	}
	return counted, counter
}

// TestCommitBetweenReadsOnlyTheRange. between loaded every ancestor of base
// and of head on every call, so comparing two neighbouring commits read the
// whole history twice. It reads the range and a few commits past it.
func TestCommitBetweenReadsOnlyTheRange(t *testing.T) {
	_, repo, _ := read_env_repo(t, "range")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	tip := read_commit(t, repo, nil, tree, "root")
	var chain []plumbing.Hash
	for i := 0; i < 300; i++ {
		tip = read_commit(t, repo, []plumbing.Hash{tip}, tree, fmt.Sprintf("c%d", i))
		chain = append(chain, tip)
	}
	counted, counter := read_counted(t, repo)
	base, _ := counted.CommitObject(chain[296])
	head, _ := counted.CommitObject(chain[299])
	counter.reads = map[plumbing.ObjectType]int{}

	commits, _, err := git_between(context.Background(), counted, base, head)
	if err != nil {
		t.Fatalf("between: %v", err)
	}
	if len(commits) != 3 {
		t.Fatalf("between listed %d commits, want 3", len(commits))
	}
	// THE POINT: three commits apart is a few reads, not two walks of 300.
	if reads := counter.reads[plumbing.CommitObject]; reads > 3+git_between_slop+3 {
		t.Errorf("between read %d commits for a range of 3", reads)
	}
}

// TestCommitRangeSaysWhenItIsCut. A comparison's commits stop at
// git_list_maximum and at the commits the walk reads, and the list said
// nothing of it: a range cut by the walk read as the whole range, and the
// compare page could tell a cut only at exactly 1,000. mochi.git.commit.range
// answers partial when the list holds only the newest commits.
func TestCommitRangeSaysWhenItIsCut(t *testing.T) {
	_, repo, _ := read_env_repo(t, "cut")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	root := read_commit(t, repo, nil, tree, "root")
	chain := []plumbing.Hash{root}
	for i := 0; i < git_list_maximum+1; i++ {
		chain = append(chain, read_commit(t, repo, []plumbing.Hash{chain[len(chain)-1]}, tree, fmt.Sprintf("c%d", i)))
	}
	between := func(from, to int) ([]*object.Commit, bool) {
		t.Helper()
		base, _ := repo.CommitObject(chain[from])
		head, _ := repo.CommitObject(chain[to])
		commits, partial, err := git_between(context.Background(), repo, base, head)
		if err != nil {
			t.Fatalf("between: %v", err)
		}
		return commits, partial
	}

	if commits, partial := between(0, git_list_maximum); len(commits) != git_list_maximum || partial {
		t.Errorf("CONTROL: a range of exactly %d listed %d, partial %v; want all, not partial", git_list_maximum, len(commits), partial)
	}
	if commits, partial := between(0, git_list_maximum+1); len(commits) != git_list_maximum || !partial {
		t.Errorf("THE POINT: a range of %d listed %d, partial %v; want the newest %d, partial", git_list_maximum+1, len(commits), partial, git_list_maximum)
	}

	previous := git_between_maximum
	git_between_maximum = 50
	t.Cleanup(func() { git_between_maximum = previous })
	if commits, partial := between(0, 200); !partial {
		t.Errorf("THE POINT: a range of 200 walked 50 deep listed %d, partial %v; want partial", len(commits), partial)
	}
	if commits, partial := between(190, 200); len(commits) != 10 || partial {
		t.Errorf("CONTROL: a range of 10 walked 50 deep listed %d, partial %v; want all 10, not partial", len(commits), partial)
	}
}

// TestCommitHistorySaysWhenItIsCut. File history stops at git_walk_maximum
// commits, and the list said nothing of it: a path last touched further back
// read as never touched since. mochi.git.commit.history answers partial.
func TestCommitHistorySaysWhenItIsCut(t *testing.T) {
	_, repo, _ := read_env_repo(t, "history")
	files := map[string]read_file{"kept.txt": read_text("kept")}
	tip := read_commit(t, repo, nil, read_snapshot(t, repo, files), "add kept")
	for i := 0; i < 30; i++ {
		files[fmt.Sprintf("other%d.txt", i)] = read_text(fmt.Sprint(i))
		tip = read_commit(t, repo, []plumbing.Hash{tip}, read_snapshot(t, repo, files), fmt.Sprintf("other %d", i))
	}
	start, err := repo.CommitObject(tip)
	if err != nil {
		t.Fatal(err)
	}
	commits, partial, err := git_path_history(context.Background(), repo, start, "kept.txt", 50)
	if err != nil || len(commits) != 1 || partial {
		t.Fatalf("CONTROL: the whole history found %d commits, partial %v, %v; want the one, not partial", len(commits), partial, err)
	}
	previous := git_walk_maximum
	git_walk_maximum = 10
	t.Cleanup(func() { git_walk_maximum = previous })
	commits, partial, err = git_path_history(context.Background(), repo, start, "kept.txt", 50)
	if err != nil || len(commits) != 0 || !partial {
		t.Errorf("THE POINT: a walk stopped 10 deep found %d commits, partial %v, %v; want none, partial", len(commits), partial, err)
	}
}

// TestCommitLogOpensOnlyThePathsFolders. The log diffed every commit's whole
// tree against the next commit's to find the few that touched one path. It
// reads each commit's top folder, and a folder below only when its hash
// changed.
func TestCommitLogOpensOnlyThePathsFolders(t *testing.T) {
	_, repo, _ := read_env_repo(t, "folders")
	files := map[string]read_file{"lib/g.txt": read_text("g")}
	tip := read_commit(t, repo, nil, read_snapshot(t, repo, files), "add g")
	for i := 0; i < 40; i++ {
		files[fmt.Sprintf("other/deep/f%d.txt", i)] = read_text(fmt.Sprint(i))
		tip = read_commit(t, repo, []plumbing.Hash{tip}, read_snapshot(t, repo, files), fmt.Sprintf("other %d", i))
	}
	counted, counter := read_counted(t, repo)
	start, err := counted.CommitObject(tip)
	if err != nil {
		t.Fatalf("tip: %v", err)
	}
	counter.reads = map[plumbing.ObjectType]int{}
	paths := git_path_walker(counted, "lib/g.txt")
	iter := git_log_start(counted, start, func(c *object.Commit) ([]plumbing.Hash, error) {
		_, parents, err := paths.touched(c)
		return parents, err
	})
	var touched []string
	err = iter.ForEach(func(c *object.Commit) error {
		changed, _, err := paths.touched(c)
		if changed {
			touched = append(touched, c.Message)
		}
		return err
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if len(touched) != 1 || touched[0] != "add g" {
		t.Fatalf("touched %v, want only the commit that added g", touched)
	}
	// THE POINT: 41 top folders and lib once, and no "other" folder.
	if reads := counter.reads[plumbing.TreeObject]; reads > 41+1 {
		t.Errorf("the walk read %d trees for 41 commits", reads)
	}
}

// TestCommitListRefusesBadPaging. limit and offset came from sl.AsInt32 with
// the error ignored: a negative limit returned nothing, an absurd limit or
// offset walked the whole history into memory.
func TestCommitListRefusesBadPaging(t *testing.T) {
	id, repo, thread := read_env_repo(t, "page")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	read_branch(t, repo, "main", read_commit(t, repo, nil, tree, "only"))

	if _, err := read_call(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(-1), sl.MakeInt(0)); err == nil {
		t.Error("a negative limit was accepted")
	}
	if _, err := read_call(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(5), sl.MakeInt(-1)); err == nil {
		t.Error("a negative offset was accepted")
	}
	if _, err := read_call(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(5), sl.MakeInt(git_offset_maximum+1)); err == nil {
		t.Error("an offset past git_offset_maximum was accepted")
	}
	if _, err := read_call(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String(""), sl.MakeInt(-1)); err == nil {
		t.Error("commit.log accepted a negative limit")
	}
	if _, err := read_call(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(5), sl.MakeInt(0)); err != nil {
		t.Errorf("a well-formed page was refused: %v", err)
	}

	limit, offset := 5000, 0
	if err := git_page(&limit, &offset); err != nil || limit != git_list_maximum {
		t.Errorf("git_page(5000, 0) = limit %d err %v, want the limit clamped to %d", limit, err, git_list_maximum)
	}
}

// read_history commits count commits to branch main from a root, merging in
// a side branch of three, begun five commits back, at every twentieth, so the
// walk order is not simply newest first. It answers the tip.
func read_history(t *testing.T, repo *git.Repository, count int) plumbing.Hash {
	t.Helper()
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	tip := read_commit(t, repo, nil, tree, "root")
	line := []plumbing.Hash{tip}
	for i := 1; i < count; i++ {
		parents := []plumbing.Hash{tip}
		if i%20 == 0 && len(line) > 5 {
			side := line[len(line)-5]
			for j := range 3 {
				side = read_commit(t, repo, []plumbing.Hash{side}, tree, fmt.Sprintf("side %d %d", i, j))
			}
			parents = append(parents, side)
		}
		tip = read_commit(t, repo, parents, tree, fmt.Sprintf("commit %d", i))
		line = append(line, tip)
	}
	read_branch(t, repo, "main", tip)
	return tip
}

// read_walk lists history from tip in the order commit.list walks it.
func read_walk(t *testing.T, repo *git.Repository, tip plumbing.Hash) []string {
	t.Helper()
	start, err := repo.CommitObject(tip)
	if err != nil {
		t.Fatalf("tip: %v", err)
	}
	iter := git_log_start(repo, start, nil)
	var out []string
	iter.ForEach(func(c *object.Commit) error {
		out = append(out, c.Hash.String())
		return nil
	})
	return out
}

// read_page lists one page of main's commits through mochi.git.commit.list.
func read_page(t *testing.T, thread *sl.Thread, id string, limit, offset int) []string {
	t.Helper()
	value, err := read_call(t, thread, api_git_commit_list, sl.String(id), sl.String("main"), sl.MakeInt(limit), sl.MakeInt(offset))
	if err != nil {
		t.Fatalf("commit.list(%d, %d): %v", limit, offset, err)
	}
	commits, _ := read_value(t, value).([]any)
	out := []string{}
	for _, commit := range commits {
		out = append(out, commit.(map[string]any)["sha"].(string))
	}
	return out
}

// TestCommitListPagesFollowTheWalk. A page below the first comes from a walk
// remembered for the repository and tip. Paged in any size, a history with
// merges lists as the first page's walk does, and a push that moves the tip
// moves the pages with it.
func TestCommitListPagesFollowTheWalk(t *testing.T) {
	id, repo, thread := read_env_repo(t, "pages")
	tip := read_history(t, repo, 300)
	want := read_walk(t, repo, tip)

	var got []string
	for offset := 0; ; offset += 50 {
		page := read_page(t, thread, id, 50, offset)
		got = append(got, page...)
		if len(page) < 50 {
			break
		}
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("paging by 50 listed %d commits out of walk order, want %d", len(got), len(want))
	}

	for _, page := range [][2]int{{7, 13}, {1, len(want) - 1}, {100, 250}, {50, len(want) - 20}, {50, len(want)}, {50, git_offset_maximum}} {
		limit, offset := page[0], page[1]
		expect := want[min(offset, len(want)):min(offset+limit, len(want))]
		if got := read_page(t, thread, id, limit, offset); strings.Join(got, " ") != strings.Join(expect, " ") {
			t.Errorf("page of %d at %d listed %d commits, not the walk's %d there", limit, offset, len(got), len(expect))
		}
	}

	commit, _ := repo.CommitObject(tip)
	moved := read_commit(t, repo, []plumbing.Hash{tip}, commit.TreeHash, "pushed")
	read_branch(t, repo, "main", moved)
	want = read_walk(t, repo, moved)
	if got := read_page(t, thread, id, 50, 50); strings.Join(got, " ") != strings.Join(want[50:100], " ") {
		t.Error("THE POINT: after a push, the second page still listed the old tip's commits")
	}
}

// TestCommitListDeepPagesReadOnlyTheirOwnCommits. Every page walked from the
// tip past each commit above it, so scrolling down a history read it once a
// page. Once a walk is remembered, a page 2,000 commits down costs what one
// 50 down does.
func TestCommitListDeepPagesReadOnlyTheirOwnCommits(t *testing.T) {
	id, repo, thread := read_env_repo(t, "deep")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	tip := read_commit(t, repo, nil, tree, "root")
	for i := range 2100 {
		tip = read_commit(t, repo, []plumbing.Hash{tip}, tree, fmt.Sprintf("commit %d", i))
	}
	read_branch(t, repo, "main", tip)

	allocations := func(offset int) float64 {
		return testing.AllocsPerRun(3, func() { read_page(t, thread, id, 50, offset) })
	}
	shallow, deep, last := allocations(50), allocations(2000), allocations(2090)
	if deep-shallow > 1000 {
		t.Errorf("THE POINT: a page 2,000 commits down took %.0f allocations more than one 50 down", deep-shallow)
	}
	// The last page asks past the end of the 2,101 commits, which a walk
	// that reached the end already answers.
	if last-shallow > 1000 {
		t.Errorf("the last page took %.0f allocations more than one 50 down", last-shallow)
	}
}

// TestCommitListPagingWalksAFewTimes. Paging down a history 50 at a time
// walks it from the tip a few times, each twice as deep as the last, rather
// than once a page.
func TestCommitListPagingWalksAFewTimes(t *testing.T) {
	_, repo, _ := read_env_repo(t, "paging")
	tip := read_history(t, repo, 2000)
	counted, counter := read_counted(t, repo)
	total := len(read_walk(t, repo, tip))
	for offset := 50; offset < total; offset += 50 {
		iter, err := counted.Log(&git.LogOptions{From: tip})
		if err != nil {
			t.Fatalf("log: %v", err)
		}
		if _, err := git_walked(context.Background(), iter, "paging "+tip.String(), offset+50); err != nil {
			t.Fatalf("git_walked: %v", err)
		}
	}
	if reads := counter.reads[plumbing.CommitObject]; reads > 4*total {
		t.Errorf("THE POINT: paging down %d commits read %d", total, reads)
	}
}

// TestCommitListRemembersFewWalks. git_walks keeps git_walk_entries walks and
// drops the one used longest ago.
func TestCommitListRemembersFewWalks(t *testing.T) {
	_, repo, _ := read_env_repo(t, "walks")
	tip := read_history(t, repo, 5)
	saved := git_walks.entries
	git_walks.entries = map[string]*git_walk{}
	t.Cleanup(func() { git_walks.entries = saved })

	walk := func(key string) {
		iter, err := repo.Log(&git.LogOptions{From: tip})
		if err != nil {
			t.Fatalf("log: %v", err)
		}
		if _, err := git_walked(context.Background(), iter, key, 2); err != nil {
			t.Fatalf("git_walked: %v", err)
		}
	}
	for i := range git_walk_entries {
		walk(fmt.Sprintf("walk %d", i))
	}
	walk("walk 0")
	walk("one more")
	if len(git_walks.entries) != git_walk_entries {
		t.Errorf("%d walks remembered, want %d", len(git_walks.entries), git_walk_entries)
	}
	if git_walks.entries["walk 0"] == nil || git_walks.entries["one more"] == nil {
		t.Error("the walks used last were dropped")
	}
	if git_walks.entries["walk 1"] != nil {
		t.Error("the walk used longest ago was kept")
	}
}

// read_held is a walk that says when it starts and, given a release, waits for
// it before walking.
type read_held struct {
	object.CommitIter
	started chan struct{}
	release chan struct{}
}

func read_hold(t *testing.T, repo *git.Repository, tip plumbing.Hash, release chan struct{}) *read_held {
	t.Helper()
	start, err := repo.CommitObject(tip)
	if err != nil {
		t.Fatalf("tip: %v", err)
	}
	return &read_held{CommitIter: git_log_start(repo, start, nil), started: make(chan struct{}), release: release}
}

func (h *read_held) ForEach(each func(*object.Commit) error) error {
	close(h.started)
	if h.release != nil {
		<-h.release
	}
	return h.CommitIter.ForEach(each)
}

// read_walked is what a git_walked call answered.
type read_walked struct {
	hashes []plumbing.Hash
	err    error
}

// read_walking calls git_walked in a goroutine of its own.
func read_walking(ctx context.Context, iter object.CommitIter, key string, need int) chan read_walked {
	out := make(chan read_walked, 1)
	go func() {
		hashes, err := git_walked(ctx, iter, key, need)
		out <- read_walked{hashes, err}
	}()
	return out
}

func read_answer(t *testing.T, label string, answer chan read_walked) read_walked {
	t.Helper()
	select {
	case walked := <-answer:
		return walked
	case <-time.After(10 * time.Second):
		t.Fatalf("%s never answered", label)
	}
	return read_walked{}
}

// read_fresh_walks starts a test with no walks remembered or under way.
func read_fresh_walks(t *testing.T) {
	git_walks.Lock()
	entries, walking := git_walks.entries, git_walks.walking
	git_walks.entries, git_walks.walking = map[string]*git_walk{}, map[string]chan struct{}{}
	git_walks.Unlock()
	t.Cleanup(func() {
		git_walks.Lock()
		git_walks.entries, git_walks.walking = entries, walking
		git_walks.Unlock()
	})
}

// read_settle is long enough for a request that does not wait to have walked.
const read_settle = 200 * time.Millisecond

// TestCommitListWalksAHistoryOnce. Deeper pages of one history asked for
// together each walked it, and whichever walk ended last was remembered, so a
// shallower walk could replace a deeper one.
func TestCommitListWalksAHistoryOnce(t *testing.T) {
	_, repo, _ := read_env_repo(t, "once")
	tip := read_history(t, repo, 200)
	read_fresh_walks(t)
	ctx := context.Background()

	// The same page asked for while its walk is under way.
	key := "same " + tip.String()
	release := make(chan struct{})
	first := read_hold(t, repo, tip, release)
	first_answer := read_walking(ctx, first, key, 60)
	<-first.started
	second := read_hold(t, repo, tip, nil)
	second_answer := read_walking(ctx, second, key, 60)
	time.Sleep(read_settle)
	close(release)
	a, b := read_answer(t, "first", first_answer), read_answer(t, "second", second_answer)
	if a.err != nil || b.err != nil || len(a.hashes) != 120 || len(b.hashes) != 120 {
		t.Errorf("answered %d (%v) and %d (%v), want 120 each", len(a.hashes), a.err, len(b.hashes), b.err)
	}
	select {
	case <-second.started:
		t.Error("THE POINT: the second request walked the history too")
	default:
	}

	// A deeper page asked for while a shallower one's walk is under way.
	key = "deeper " + tip.String()
	release = make(chan struct{})
	shallow := read_hold(t, repo, tip, release)
	shallow_answer := read_walking(ctx, shallow, key, 10)
	<-shallow.started
	deep_answer := read_walking(ctx, read_hold(t, repo, tip, nil), key, 60)
	time.Sleep(read_settle)
	close(release)
	read_answer(t, "shallow", shallow_answer)
	read_answer(t, "deep", deep_answer)
	git_walks.Lock()
	remembered := len(git_walks.entries[key].hashes)
	git_walks.Unlock()
	if remembered != 120 {
		t.Errorf("THE POINT: a walk of %d replaced the deeper one of 120", remembered)
	}
}

// TestCommitListWaitEndsWithItsRequest. A request waiting on another's walk
// gives up when it is cancelled, and walks itself when the walk it waited on
// fails.
func TestCommitListWaitEndsWithItsRequest(t *testing.T) {
	_, repo, _ := read_env_repo(t, "handover")
	tip := read_history(t, repo, 200)
	read_fresh_walks(t)
	key := "handover " + tip.String()

	release := make(chan struct{})
	walker, cancel := context.WithCancel(context.Background())
	first := read_hold(t, repo, tip, release)
	first_answer := read_walking(walker, first, key, 60)
	<-first.started

	gone, stop := context.WithCancel(context.Background())
	stop()
	select {
	case walked := <-read_walking(gone, read_hold(t, repo, tip, nil), key, 60):
		if walked.err != context.Canceled {
			t.Errorf("a cancelled wait answered %v", walked.err)
		}
	case <-time.After(2 * time.Second):
		t.Error("THE POINT: a cancelled request went on waiting for the walk")
	}

	waiter := read_hold(t, repo, tip, nil)
	waiter_answer := read_walking(context.Background(), waiter, key, 60)
	time.Sleep(read_settle)
	cancel()
	close(release)
	if walked := read_answer(t, "walker", first_answer); walked.err != context.Canceled {
		t.Errorf("the cancelled walk answered %v", walked.err)
	}
	if walked := read_answer(t, "waiter", waiter_answer); walked.err != nil || len(walked.hashes) != 120 {
		t.Errorf("THE POINT: after the walk it waited on failed, the waiting request answered %d (%v), want 120", len(walked.hashes), walked.err)
	}
}

// TestCommitBetweenIsBounded. between walked every ancestor of base into a map
// and every ancestor of head into the result. Both walks stop at
// git_offset_maximum commits and the result at git_list_maximum, and the
// visit cap keeps the base cap honest: without it, base ancestors older than
// the map's cut-off would be reported as new.
func TestCommitBetweenIsBounded(t *testing.T) {
	id, repo, thread := read_env_repo(t, "between")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	root := read_commit(t, repo, nil, tree, "root")
	tip := root
	for i := 1; i < git_offset_maximum+5; i++ {
		tip = read_commit(t, repo, []plumbing.Hash{tip}, tree, fmt.Sprintf("c%d", i))
	}
	fresh := read_commit(t, repo, []plumbing.Hash{tip}, tree, "fresh")
	read_branch(t, repo, "root", root)
	read_branch(t, repo, "tip", tip)
	read_branch(t, repo, "fresh", fresh)

	count := func(base, head string) int {
		value, err := read_call(t, thread, api_git_commit_between, sl.String(id), sl.String(base), sl.String(head))
		if err != nil {
			t.Fatalf("between %s..%s: %v", base, head, err)
		}
		return len(read_value(t, value).([]any))
	}
	if got := count("tip", "fresh"); got != 1 {
		t.Errorf("tip..fresh = %d commits, want 1 - base ancestors beyond the map cap were reported as new", got)
	}
	if got := count("root", "fresh"); got != git_list_maximum {
		t.Errorf("root..fresh = %d commits, want the result capped at %d", got, git_list_maximum)
	}
}

// TestGitHandlerServesTheEntityItIsGiven. The path-routed handler used to
// re-resolve the repository by fingerprint from users.db although web_action
// had already resolved the entity; there is one handler now, and it needs no
// entities row at all. A request with no entity is refused.
func TestGitHandlerServesTheEntityItIsGiven(t *testing.T) {
	id, owner, _, _ := read_env(t, "served")
	db := db_app_system(owner, test_app)
	db.exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( ?, ?, ?, ?, ?, ? )",
		"*", "repository/"+id, "read", 1, read_identity, now())
	db.close()
	gin.SetMode(gin.TestMode)

	serve := func(e *Entity) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("GET", "/x/git/info/refs?service=git-upload-pack", nil)
		if !git_http_handler(c, test_app, owner, e, "info/refs") {
			t.Fatal("handler did not handle the request")
		}
		return recorder
	}
	if recorder := serve(&Entity{ID: id, Class: "repository"}); recorder.Code != http.StatusOK {
		t.Errorf("info/refs for the given entity answered %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := serve(nil); recorder.Code != http.StatusNotFound {
		t.Errorf("info/refs with no entity answered %d, want 404", recorder.Code)
	}
}

// read_bases answers git_merge_bases for two commits, as sorted hashes.
func read_bases(t *testing.T, repo *git.Repository, one, other plumbing.Hash) []string {
	t.Helper()
	a, err := repo.CommitObject(one)
	if err != nil {
		t.Fatalf("commit %s: %v", one, err)
	}
	b, err := repo.CommitObject(other)
	if err != nil {
		t.Fatalf("commit %s: %v", other, err)
	}
	bases, err := git_merge_bases(context.Background(), repo.CommitObject, a, b)
	if err != nil {
		t.Fatalf("merge bases: %v", err)
	}
	var out []string
	for _, c := range bases {
		out = append(out, c.Hash.String())
	}
	sort.Strings(out)
	return out
}

// read_git_bases answers `git merge-base --all` for two commits, as sorted
// hashes.
func read_git_bases(t *testing.T, path string, one, other plumbing.Hash) []string {
	t.Helper()
	cmd := exec.Command("git", "-C", path, "merge-base", "--all", one.String(), other.String())
	out, err := cmd.Output()
	if err != nil {
		// Exit status 1 with no output: the histories never meet.
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 1 && len(out) == 0 {
			return nil
		}
		t.Fatalf("git merge-base: %v", err)
	}
	bases := strings.Fields(string(out))
	sort.Strings(bases)
	return bases
}

// TestMergeBasesMatchGit. go-git's MergeBase indexed one side's whole history
// before walking the other. git_merge_bases is git's own walk, and answers
// what `git merge-base --all` answers: an ancestor, a fork, a criss-cross
// merge's two bases, histories that never meet, a commit with itself, a
// commit dated before its parent, and pairs from a random history of merges.
func TestMergeBasesMatchGit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	_, owner, repo, _ := read_env(t, "bases")
	path := git_repo_path(owner, test_app, read_id("bases"))
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	commit := func(message string, parents ...plumbing.Hash) plumbing.Hash {
		return read_commit(t, repo, parents, tree, message)
	}

	root := commit("root")
	x := commit("x", root)
	a1 := commit("a1", x)
	b1 := commit("b1", x)
	a2 := commit("a2", a1, b1)
	b2 := commit("b2", b1, a1)
	a3 := commit("a3", a2)
	b3 := commit("b3", b2)
	m := x
	for i := 0; i < 30; i++ {
		m = commit(fmt.Sprintf("main %d", i), m)
	}
	f1 := commit("f1", x)
	f2 := commit("f2", f1)
	lone := commit("lone")
	lonely := commit("lonely", lone)
	// Dated a day before its parent.
	skew := read_commit_at(t, repo, []plumbing.Hash{m}, tree, "skew", time.Unix(1600000000, 0))
	after := commit("after", skew)

	// Merges of c1 and of c2, an ancestor of c1 dated after it. Both are found
	// in common, and the walk stops before c1's mark reaches c2: only
	// dropping a base another base reaches leaves c1 alone.
	at := func(message string, offset int64, parents ...plumbing.Hash) plumbing.Hash {
		return read_commit_at(t, repo, parents, tree, message, time.Unix(1800000000+offset, 0))
	}
	r := at("r", 0)
	c2 := at("c2", 500, r)
	d := at("d", 100, c2)
	c1 := at("c1", 200, d)
	m1 := at("m1", 900, c1, c2)
	m2 := at("m2", 900, c2, c1)

	pairs := [][2]plumbing.Hash{
		{m1, m2},      // a base another base reaches
		{a3, a1},      // an ancestor
		{f2, m},       // a fork
		{a3, b3},      // criss-cross: two bases
		{lonely, m},   // never meet
		{m, m},        // itself
		{after, f2},   // through the commit dated before its parent
		{after, skew}, // the skewed commit itself
	}

	// A random history of branches and merges, dated in order.
	random := rand.New(rand.NewSource(42))
	commits := []plumbing.Hash{commit("random root")}
	for i := 0; i < 60; i++ {
		parents := []plumbing.Hash{commits[random.Intn(len(commits))]}
		if random.Intn(3) == 0 {
			if other := commits[random.Intn(len(commits))]; other != parents[0] {
				parents = append(parents, other)
			}
		}
		commits = append(commits, commit(fmt.Sprintf("random %d", i), parents...))
	}
	for i := 0; i < 40; i++ {
		pairs = append(pairs, [2]plumbing.Hash{commits[random.Intn(len(commits))], commits[random.Intn(len(commits))]})
	}

	for _, pair := range pairs {
		got := read_bases(t, repo, pair[0], pair[1])
		want := read_git_bases(t, path, pair[0], pair[1])
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("THE POINT: merge bases of %s and %s are %v, git answers %v", pair[0], pair[1], got, want)
		}
	}
}

// TestMergeBaseReadsOnlyTheBranches. A merge base three commits back on a
// history of 300 read all 300 for every compare page and merge request check.
// It reads the two branches and the history just under where they meet.
func TestMergeBaseReadsOnlyTheBranches(t *testing.T) {
	_, repo, _ := read_env_repo(t, "basecost")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	tip := read_commit(t, repo, nil, tree, "root")
	var chain []plumbing.Hash
	for i := 0; i < 300; i++ {
		tip = read_commit(t, repo, []plumbing.Hash{tip}, tree, fmt.Sprintf("c%d", i))
		chain = append(chain, tip)
	}
	feature := chain[290]
	for i := 0; i < 3; i++ {
		feature = read_commit(t, repo, []plumbing.Hash{feature}, tree, fmt.Sprintf("f%d", i))
	}

	counted, counter := read_counted(t, repo)
	head, _ := counted.CommitObject(feature)
	main, _ := counted.CommitObject(chain[299])
	counter.reads = map[plumbing.ObjectType]int{}
	bases, err := git_merge_bases(context.Background(), counted.CommitObject, head, main)
	if err != nil {
		t.Fatalf("merge bases: %v", err)
	}
	if len(bases) != 1 || bases[0].Hash != chain[290] {
		t.Fatalf("merge bases %v, want %s", bases, chain[290])
	}
	if reads := counter.reads[plumbing.CommitObject]; reads > 30 {
		t.Errorf("THE POINT: finding a base 9 and 3 commits back read %d commits of a 300 commit history", reads)
	}

	// Two bases found, one reaching the other: dropping the one reached reads
	// down to it, and the base left has nothing to be compared with.
	at := func(message string, offset int64, parents ...plumbing.Hash) plumbing.Hash {
		return read_commit_at(t, repo, parents, tree, message, time.Unix(1800000000+offset, 0))
	}
	c2 := at("c2", 500, chain[299])
	d := at("d", 100, c2)
	c1 := at("c1", 200, d)
	m1 := at("m1", 900, c1, c2)
	m2 := at("m2", 900, c2, c1)
	one, _ := counted.CommitObject(m1)
	other, _ := counted.CommitObject(m2)
	counter.reads = map[plumbing.ObjectType]int{}
	if bases, err = git_merge_bases(context.Background(), counted.CommitObject, one, other); err != nil {
		t.Fatalf("merge bases: %v", err)
	}
	if len(bases) != 1 || bases[0].Hash != c1 {
		t.Fatalf("merge bases %v, want %s", bases, c1)
	}
	if reads := counter.reads[plumbing.CommitObject]; reads > 30 {
		t.Errorf("THE POINT: two merges of neighbouring commits read %d commits of a 300 commit history", reads)
	}
}

// TestTreeSizesComeFromTheHeader. The files page read every file in a folder
// whole to report its size. The size comes from the store's header for it, so
// a file whose content cannot be read whole - its end lost here - is still
// listed with its size.
func TestTreeSizesComeFromTheHeader(t *testing.T) {
	id, owner, repo, thread := read_env(t, "sizes")
	// Random, so the deflated object is as long as its content and the cut
	// below lands well past the header.
	large := make([]byte, 64<<10)
	rand.New(rand.NewSource(7)).Read(large)
	tree := read_snapshot(t, repo, map[string]read_file{
		"small.txt": read_text("small"),
		"large.bin": {mode: filemode.Regular, data: large},
	})
	read_branch(t, repo, "main", read_commit(t, repo, nil, tree, "sizes"))

	// The loose object's header stays readable; its content does not.
	hash := plumbing.ComputeHash(plumbing.BlobObject, large).String()
	loose := filepath.Join(git_repo_path(owner, test_app, id), "objects", hash[:2], hash[2:])
	information, err := os.Stat(loose)
	if err != nil {
		t.Fatalf("the large blob is not loose: %v", err)
	}
	if err := os.Chmod(loose, 0644); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err := os.Truncate(loose, information.Size()/2); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	value, err := read_call(t, thread, api_git_tree, sl.String(id), sl.String("main"))
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	sizes := map[string]any{}
	for _, entry := range read_value(t, value).([]any) {
		row := entry.(map[string]any)
		sizes[row["name"].(string)] = row["size"]
	}
	if fmt.Sprint(sizes["small.txt"]) != "5" {
		t.Errorf("small.txt size %v, want 5", sizes["small.txt"])
	}
	if fmt.Sprint(sizes["large.bin"]) != fmt.Sprint(len(large)) {
		t.Errorf("THE POINT: large.bin size %v, want %d from its header - the listing read the file whole", sizes["large.bin"], len(large))
	}
}

// TestTreeListsADirectoryInPages. A listing built a map for every entry of the
// directory and encoded them all, and a directory may be as large as any
// object a push stores: one of a few million entries was gigabytes per
// request to a public action. A listing is read entry by entry, answered in
// pages of at most git_list_maximum, and a directory over git_tree_maximum is
// refused before it is read.
func TestTreeListsADirectoryInPages(t *testing.T) {
	id, repo, thread := read_env_repo(t, "treepages")
	blob := read_blob(t, repo, []byte("content"))
	var entries []object.TreeEntry
	for i := 0; i < 25; i++ {
		entries = append(entries, object.TreeEntry{Name: fmt.Sprintf("f%02d", i), Mode: filemode.Regular, Hash: blob})
	}
	inner := read_tree(t, repo, object.TreeEntry{Name: "inside", Mode: filemode.Regular, Hash: blob})
	entries = append(entries, object.TreeEntry{Name: "sub", Mode: filemode.Dir, Hash: inner}, object.TreeEntry{Name: "sub.c", Mode: filemode.Regular, Hash: blob})
	read_branch(t, repo, "main", read_commit(t, repo, nil, read_tree(t, repo, entries...), "many"))

	names := func(value sl.Value) []string {
		var out []string
		for _, entry := range read_value(t, value).([]any) {
			out = append(out, entry.(map[string]any)["name"].(string))
		}
		return out
	}
	value, err := read_call(t, thread, api_git_tree, sl.String(id), sl.String("main"))
	if err != nil {
		t.Fatalf("CONTROL: tree: %v", err)
	}
	whole := names(value)
	if len(whole) != 27 {
		t.Fatalf("CONTROL: the whole listing holds %d entries, want 27", len(whole))
	}

	var paged []string
	after := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("THE POINT: the pages never ended")
		}
		value, err := api_git_tree(thread, nil, sl.Tuple{sl.String(id), sl.String("main"), sl.None},
			[]sl.Tuple{{sl.String("after"), sl.String(after)}, {sl.String("limit"), sl.MakeInt(10)}})
		if err != nil {
			t.Fatalf("page: %v", err)
		}
		page := read_dict(t, value)
		listed, _ := page["entries"].([]any)
		if len(listed) > 10 {
			t.Errorf("THE POINT: a page of 10 held %d entries", len(listed))
		}
		for _, entry := range listed {
			after = entry.(map[string]any)["name"].(string)
			paged = append(paged, after)
		}
		if page["more"] != true {
			break
		}
	}
	if fmt.Sprint(paged) != fmt.Sprint(whole) {
		t.Errorf("THE POINT: the pages listed %v, want %v", paged, whole)
	}

	// #94: pages of one, each asked from the last one's next, list sub.c and
	// the directory sub, which git orders after it, once each.
	page := func(after string, limit int) (names []string, next string, more bool) {
		value, err := api_git_tree(thread, nil, sl.Tuple{sl.String(id), sl.String("main"), sl.None},
			[]sl.Tuple{{sl.String("after"), sl.String(after)}, {sl.String("limit"), sl.MakeInt(limit)}})
		if err != nil {
			t.Fatalf("page: %v", err)
		}
		answer := read_dict(t, value)
		for _, entry := range answer["entries"].([]any) {
			names = append(names, entry.(map[string]any)["name"].(string))
		}
		next, _ = answer["next"].(string)
		return names, next, answer["more"] == true
	}
	paged = nil
	after = "f23"
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("THE POINT: the pages of one never ended")
		}
		names, next, more := page(after, 1)
		paged = append(paged, names...)
		after = next
		if !more {
			break
		}
	}
	if fmt.Sprint(paged) != "[f24 sub.c sub]" {
		t.Errorf("THE POINT: pages of one from each next listed %v, want [f24 sub.c sub]", paged)
	}

	// A cursor naming a file removed since: the entries git orders between
	// "name" and "name/" come next, not after "name/".
	removed := read_tree(t, repo,
		object.TreeEntry{Name: "README-old", Mode: filemode.Regular, Hash: blob},
		object.TreeEntry{Name: "README.md", Mode: filemode.Regular, Hash: blob},
		object.TreeEntry{Name: "zeta", Mode: filemode.Regular, Hash: blob})
	read_branch(t, repo, "main", read_commit(t, repo, nil, removed, "removed"))
	if names, _, _ := page("README", 10); fmt.Sprint(names) != "[README-old README.md zeta]" {
		t.Errorf("THE POINT: the page after the removed README listed %v, want [README-old README.md zeta]", names)
	}

	// #97: a tree stored out of git's order, as one pushed before pushes were
	// checked may be, pages through whole and ends, in the order stored.
	unsorted := repo.Storer.NewEncodedObject()
	if err := (push_raw_tree{
		{Name: "z", Mode: filemode.Regular, Hash: blob},
		{Name: "a", Mode: filemode.Regular, Hash: blob},
		{Name: "b", Mode: filemode.Regular, Hash: blob},
	}).Encode(unsorted); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.Storer.SetEncodedObject(unsorted)
	if err != nil {
		t.Fatal(err)
	}
	read_branch(t, repo, "main", read_commit(t, repo, nil, stored, "unsorted"))
	paged = nil
	after = ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatalf("THE POINT: the pages of an unsorted tree never ended: %v", paged)
		}
		names, next, more := page(after, 1)
		paged = append(paged, names...)
		after = next
		if !more {
			break
		}
	}
	if fmt.Sprint(paged) != "[z a b]" {
		t.Errorf("THE POINT: pages of an unsorted tree listed %v, want [z a b]", paged)
	}
	read_branch(t, repo, "main", read_commit(t, repo, nil, read_tree(t, repo, entries...), "many"))

	value, err = read_call(t, thread, api_git_tree, sl.String(id), sl.String("main"), sl.String("sub"))
	if err != nil || fmt.Sprint(names(value)) != "[inside]" {
		t.Errorf("a listing of sub answered %v, %v", value, err)
	}

	previous := git_tree_maximum
	git_tree_maximum = 100
	t.Cleanup(func() { git_tree_maximum = previous })
	if _, err := read_call(t, thread, api_git_tree, sl.String(id), sl.String("main")); err == nil {
		t.Error("THE POINT: a directory over git_tree_maximum was listed")
	}
}

// read_gitlink stores a tree holding a.txt and a submodule at sub pointing at
// pointer.
func read_gitlink(t *testing.T, repo *git.Repository, text string, pointer plumbing.Hash) plumbing.Hash {
	t.Helper()
	entries := []object.TreeEntry{
		{Name: "a.txt", Mode: filemode.Regular, Hash: read_blob(t, repo, []byte(text))},
		{Name: "sub", Mode: filemode.Submodule, Hash: pointer},
	}
	obj := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	return hash
}

// TestMergeTakesSubmoduleChanges. The merge check and merge read every
// changed file whole (change.Files) to learn its name, and Files answers
// nothing for a submodule: a submodule moved on both sides was no conflict,
// and a submodule moved on the source branch was dropped from the merge. The
// names, hashes and modes come from the tree diff.
func TestMergeTakesSubmoduleChanges(t *testing.T) {
	id, repo, thread := read_env_repo(t, "gitlink")
	first := plumbing.NewHash(strings.Repeat("1", 40))
	second := plumbing.NewHash(strings.Repeat("2", 40))
	third := plumbing.NewHash(strings.Repeat("3", 40))

	base := read_commit(t, repo, nil, read_gitlink(t, repo, "a", first), "base")
	moved := read_commit(t, repo, []plumbing.Hash{base}, read_gitlink(t, repo, "a", second), "move the submodule")
	edited := read_commit(t, repo, []plumbing.Hash{base}, read_gitlink(t, repo, "a edited", first), "edit a.txt")
	elsewhere := read_commit(t, repo, []plumbing.Hash{base}, read_gitlink(t, repo, "a", third), "move it elsewhere")
	read_branch(t, repo, "moved", moved)
	read_branch(t, repo, "edited", edited)
	read_branch(t, repo, "elsewhere", elsewhere)

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("moved"), sl.String("elsewhere"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	result := read_dict(t, value)
	if fmt.Sprint(result["conflicts"]) != "[sub]" || result["can_merge"] != false {
		t.Errorf("THE POINT: a submodule moved on both branches checks as %v, want a conflict on sub", result)
	}

	value, err = read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("moved"), sl.String("edited"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if result := read_dict(t, value); result["can_merge"] != true {
		t.Errorf("branches changing different paths check as %v", result)
	}

	_, err = read_call(t, thread, api_git_merge_perform,
		sl.String(id), sl.String("moved"), sl.String("edited"), sl.String("merge"),
		sl.String("Merger"), sl.String("merger@example.com"))
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	merged, err := repo.CommitObject(*read_resolve(t, repo, "edited"))
	if err != nil {
		t.Fatalf("merge commit: %v", err)
	}
	tree, err := merged.Tree()
	if err != nil {
		t.Fatalf("merge tree: %v", err)
	}
	entry, err := tree.FindEntry("sub")
	if err != nil {
		t.Fatalf("the merge lost sub: %v", err)
	}
	if entry.Hash != second || entry.Mode != filemode.Submodule {
		t.Errorf("THE POINT: the merge holds sub at %s mode %v, want the source branch's %s", entry.Hash, entry.Mode, second)
	}
	text, err := tree.File("a.txt")
	if err != nil {
		t.Fatalf("a.txt: %v", err)
	}
	if contents, _ := text.Contents(); contents != "a edited" {
		t.Errorf("the merge holds a.txt %q, want the target's edit", contents)
	}

	// Moved on both branches, the merge refuses rather than taking one.
	value, err = read_call(t, thread, api_git_merge_perform,
		sl.String(id), sl.String("moved"), sl.String("elsewhere"), sl.String("merge"),
		sl.String("Merger"), sl.String("merger@example.com"))
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if result := read_dict(t, value); fmt.Sprint(result["conflicts"]) != "[sub]" {
		t.Errorf("THE POINT: merging a submodule moved on both branches answered %v, want a conflict on sub", result)
	}

	// A rebase replays the move onto the target.
	read_branch(t, repo, "onto", edited)
	_, err = read_call(t, thread, api_git_merge_perform,
		sl.String(id), sl.String("moved"), sl.String("onto"), sl.String("rebase"),
		sl.String("Merger"), sl.String("merger@example.com"), sl.String("rebase"))
	if err != nil {
		t.Fatalf("rebase: %v", err)
	}
	rebased, err := repo.CommitObject(*read_resolve(t, repo, "onto"))
	if err != nil {
		t.Fatalf("rebased commit: %v", err)
	}
	tree, err = rebased.Tree()
	if err != nil {
		t.Fatalf("rebased tree: %v", err)
	}
	if entry, err := tree.FindEntry("sub"); err != nil || entry.Hash != second {
		t.Errorf("THE POINT: the rebase holds sub at %v (%v), want the replayed move to %s", entry, err, second)
	}
}

// read_tip_file reads the text of path in branch's tip, and whether it is
// there.
func read_tip_file(t *testing.T, repo *git.Repository, branch, path string) (string, bool) {
	t.Helper()
	commit, err := repo.CommitObject(*read_resolve(t, repo, branch))
	if err != nil {
		t.Fatalf("tip of %s: %v", branch, err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatalf("tree of %s: %v", branch, err)
	}
	file, err := tree.File(path)
	if err != nil {
		return "", false
	}
	text, err := file.Contents()
	if err != nil {
		t.Fatalf("%s in %s: %v", path, branch, err)
	}
	return text, true
}

// read_tree stores a tree of entries as given, in git's order: for trees no
// read_snapshot makes, one naming an object the repository does not hold.
func read_tree(t *testing.T, repo *git.Repository, entries ...object.TreeEntry) plumbing.Hash {
	t.Helper()
	key := func(e object.TreeEntry) string {
		if e.Mode == filemode.Dir {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(entries, func(i, j int) bool { return key(entries[i]) < key(entries[j]) })
	obj := repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	return hash
}

// read_merge runs merge.perform of source into target by method.
func read_merge(t *testing.T, thread *sl.Thread, id, source, target, method string) map[string]any {
	t.Helper()
	value, err := read_call(t, thread, api_git_merge_perform, sl.String(id), sl.String(source), sl.String(target),
		sl.String(method), sl.String("Merger"), sl.String("merger@example.com"), sl.String(method))
	if err != nil {
		t.Fatalf("%s of %s into %s: %v", method, source, target, err)
	}
	return read_dict(t, value)
}

// TestRebaseReplaysWhatOnlyTheSourceReaches. The rebase walked first parents
// from the source until it met the merge base. A source that has merged the
// target in reaches the base only through that merge's second parent, so the
// walk went on to the root and replayed the repository's whole first-parent
// history onto the target, reverting the target's edits since the base. A
// rebase replays the commits the source reaches and the target does not,
// leaving the merge among them out.
func TestRebaseReplaysWhatOnlyTheSourceReaches(t *testing.T) {
	id, repo, thread := read_env_repo(t, "rebasereach")
	files := func(pairs ...string) plumbing.Hash {
		snapshot := map[string]read_file{}
		for i := 0; i < len(pairs); i += 2 {
			snapshot[pairs[i]] = read_text(pairs[i+1])
		}
		return read_snapshot(t, repo, snapshot)
	}
	m0 := read_commit(t, repo, nil, files("a", "a0", "b", "b0"), "m0")
	f1 := read_commit(t, repo, []plumbing.Hash{m0}, files("a", "a0", "b", "b0", "f", "f1"), "f1")
	m1 := read_commit(t, repo, []plumbing.Hash{m0}, files("a", "a0", "b", "b0", "m", "m1"), "m1")
	x := read_commit(t, repo, []plumbing.Hash{f1, m1}, files("a", "a0", "b", "b0", "f", "f1", "m", "m1"), "update feature")
	f2 := read_commit(t, repo, []plumbing.Hash{x}, files("a", "a0", "b", "b0", "f", "f2", "m", "m1"), "f2")
	m2 := read_commit(t, repo, []plumbing.Hash{m1}, files("a", "a2", "b", "b0", "m", "m1"), "m2")
	read_branch(t, repo, "main", m2)
	read_branch(t, repo, "feature", f2)

	if result := read_merge(t, thread, id, "feature", "main", "rebase"); result["success"] != true {
		t.Fatalf("rebase answered %v", result)
	}
	if text, _ := read_tip_file(t, repo, "main", "a"); text != "a2" {
		t.Errorf("THE POINT: the rebase left a = %q, reverting the target's edit", text)
	}
	if text, _ := read_tip_file(t, repo, "main", "f"); text != "f2" {
		t.Errorf("the rebase left f = %q, want the source's f2", text)
	}
	tip, err := repo.CommitObject(*read_resolve(t, repo, "main"))
	if err != nil {
		t.Fatalf("tip: %v", err)
	}
	var replayed []string
	for tip.Hash != m2 && len(replayed) < 10 {
		replayed = append(replayed, strings.TrimSpace(tip.Message))
		if len(tip.ParentHashes) != 1 {
			t.Fatalf("rebased commit %q has %d parents", tip.Message, len(tip.ParentHashes))
		}
		if tip, err = repo.CommitObject(tip.ParentHashes[0]); err != nil {
			t.Fatalf("parent: %v", err)
		}
	}
	if fmt.Sprint(replayed) != "[f2 f1]" {
		t.Errorf("THE POINT: the rebase put %v onto main, want [f2 f1]", replayed)
	}
}

// TestRebaseStopsAtAChangeTheTargetMade. Each replayed commit's files were
// written over the running tree whatever it held, the conflicts judged once
// on the net change: a file the source changed and changed back was no
// conflict, yet its replay overwrote the target's edit with the base's. A
// change must find the file as its commit did.
func TestRebaseStopsAtAChangeTheTargetMade(t *testing.T) {
	id, repo, thread := read_env_repo(t, "rebasecheck")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"x": read_text("1"), "k": read_text("k")}), "base")
	f1 := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"x": read_text("2"), "k": read_text("k")}), "f1")
	f2 := read_commit(t, repo, []plumbing.Hash{f1}, read_snapshot(t, repo, map[string]read_file{"x": read_text("1"), "k": read_text("k"), "z": read_text("z")}), "f2")
	t1 := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"x": read_text("3"), "k": read_text("k")}), "t1")
	read_branch(t, repo, "feature", f2)
	read_branch(t, repo, "onto", t1)
	read_branch(t, repo, "main", t1)

	result := read_merge(t, thread, id, "feature", "onto", "rebase")
	if result["success"] != false || fmt.Sprint(result["conflicts"]) != "[x]" {
		t.Errorf("THE POINT: the rebase answered %v, want a conflict on x", result)
	}
	if *read_resolve(t, repo, "onto") != t1 {
		t.Error("a rebase that met a conflict moved the target")
	}

	// CONTROL: a merge takes the net change, which leaves x alone.
	if result := read_merge(t, thread, id, "feature", "main", "merge"); result["success"] != true {
		t.Fatalf("CONTROL: merge answered %v", result)
	}
	if text, _ := read_tip_file(t, repo, "main", "x"); text != "3" {
		t.Errorf("CONTROL: the merge left x = %q, want the target's 3", text)
	}
	if text, _ := read_tip_file(t, repo, "main", "z"); text != "z" {
		t.Errorf("CONTROL: the merge left z = %q, want the source's z", text)
	}
}

// TestMergeRefusesATargetThatIsNoBranch. The target was resolved as any ref,
// and the branch of its name then moved by compare-and-set, which go-git
// starts by creating the branch's file: a merge into a tag left an empty
// refs/heads/<tag> that every reference listing then failed on, taking the
// repository offline for git clients.
func TestMergeRefusesATargetThatIsNoBranch(t *testing.T) {
	id, owner, repo, thread := read_env(t, "mergetag")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	feature := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("a"), "b": read_text("b")}), "feature")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "feature", feature)
	if err := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName("v1"), base)); err != nil {
		t.Fatalf("tag: %v", err)
	}

	value, err := read_call(t, thread, api_git_merge_perform, sl.String(id), sl.String("feature"), sl.String("v1"),
		sl.String("merge"), sl.String("Merger"), sl.String("merger@example.com"))
	if err != nil {
		t.Fatalf("a merge into a tag raised %v, want it answered", err)
	}
	if answer := read_dict(t, value); answer["success"] != false || answer["error"] != "errors.target_not_found" {
		t.Errorf("a merge into a tag answered %v, want errors.target_not_found", answer)
	}
	if _, err := os.Stat(filepath.Join(git_repo_path(owner, test_app, id), "refs", "heads", "v1")); !os.IsNotExist(err) {
		t.Errorf("THE POINT: a merge into a tag left refs/heads/v1 behind (%v)", err)
	}
	references, err := repo.References()
	if err != nil {
		t.Fatalf("references: %v", err)
	}
	if err := references.ForEach(func(*plumbing.Reference) error { return nil }); err != nil {
		t.Errorf("listing references after a merge into a tag: %v", err)
	}
}

// TestMergeAnswersWhatItCannotMerge. merge.perform raised for a source that
// resolves to no commit, a target that is no branch and two branches with no
// history in common, which an app cannot catch: an event acting on a remote
// request ended with no answer for the requester, and core warned the
// administrator of each. Each is answered, as a conflict is, by every method.
func TestMergeAnswersWhatItCannotMerge(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergeanswers")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	base := read_commit(t, repo, nil, tree, "base")
	feature := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("b")}), "feature")
	other := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"z": read_text("z")}), "unrelated")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "feature", feature)
	read_branch(t, repo, "other", other)
	if err := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName("tree"), tree)); err != nil {
		t.Fatalf("tag: %v", err)
	}

	for _, test := range []struct {
		source, target, want string
	}{
		{"gone", "main", "errors.source_not_found"},
		{"tree", "main", "errors.source_not_found"},
		{"feature", "gone", "errors.target_not_found"},
		{"feature", "a..b", "errors.target_not_found"},
		{"other", "main", "errors.no_common_ancestor"},
	} {
		for _, method := range []string{"merge", "squash", "rebase"} {
			value, err := read_call(t, thread, api_git_merge_perform, sl.String(id), sl.String(test.source), sl.String(test.target),
				sl.String(method), sl.String("Merger"), sl.String("merger@example.com"), sl.String(method))
			if err != nil {
				t.Errorf("THE POINT: a %s of %s into %s raised %v, want %s answered", method, test.source, test.target, err, test.want)
				continue
			}
			if answer := read_dict(t, value); answer["success"] != false || answer["error"] != test.want {
				t.Errorf("a %s of %s into %s answered %v, want %s", method, test.source, test.target, answer, test.want)
			}
		}
	}
	if tip := read_resolve(t, repo, "main"); *tip != base {
		t.Error("a refused merge moved main")
	}
	if answer := read_merge(t, thread, id, "feature", "main", "merge"); answer["success"] != true {
		t.Errorf("CONTROL: a merge of related branches answered %v", answer)
	}
}

// TestMergeTreatsAFileAndADirectoryOfOneNameAsAConflict. Conflicts were paths
// changed on both sides, so a file added as a on one side and a/b on the other
// was none, and the merge committed a tree holding two entries named a. A
// file taking the place of a directory its own side emptied is no conflict.
func TestMergeTreatsAFileAndADirectoryOfOneNameAsAConflict(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergeclash")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"k": read_text("k"), "d/x": read_text("x")}), "base")
	file := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"k": read_text("k"), "d/x": read_text("x"), "a": read_text("file")}), "a file")
	directory := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"k": read_text("k"), "d/x": read_text("x"), "a/b": read_text("nested")}), "a directory")
	read_branch(t, repo, "file", file)
	read_branch(t, repo, "directory", directory)

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("file"), sl.String("directory"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if result := read_dict(t, value); fmt.Sprint(result["conflicts"]) != "[a a/b]" || result["mergeable"] != false {
		t.Errorf("THE POINT: a file and a directory of one name checked as %v, want a conflict on a and a/b", result)
	}
	if result := read_merge(t, thread, id, "file", "directory", "merge"); fmt.Sprint(result["conflicts"]) != "[a a/b]" {
		t.Errorf("THE POINT: the merge answered %v, want a conflict on a and a/b", result)
	}
	if *read_resolve(t, repo, "directory") != directory {
		t.Error("a merge that met a conflict moved the target")
	}

	// CONTROL: d becomes a file on one side, which empties the directory d
	// on that side first.
	replaced := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"k": read_text("k"), "d": read_text("now a file")}), "d a file")
	other := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"k": read_text("k"), "d/x": read_text("x"), "t": read_text("t")}), "t")
	read_branch(t, repo, "replaced", replaced)
	read_branch(t, repo, "other", other)
	if result := read_merge(t, thread, id, "replaced", "other", "merge"); result["success"] != true {
		t.Fatalf("CONTROL: a file replacing its own side's directory answered %v", result)
	}
	if text, _ := read_tip_file(t, repo, "other", "d"); text != "now a file" {
		t.Errorf("CONTROL: the merge holds d = %q, want the file", text)
	}
	if _, found := read_tip_file(t, repo, "other", "d/x"); found {
		t.Error("CONTROL: the merge kept d/x beside the file d")
	}
}

// TestMergeTakesAChangeBothSidesMadeAlike. A path both sides changed was a
// conflict whatever the change, so a fix cherry-picked to both branches made
// a request the product could not merge. git merges it cleanly.
func TestMergeTakesAChangeBothSidesMadeAlike(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergealike")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"x": read_text("1"), "k": read_text("k")}), "base")
	source := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"x": read_text("2"), "k": read_text("k"), "s": read_text("s")}), "source")
	target := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"x": read_text("2"), "k": read_text("k"), "t": read_text("t")}), "target")
	read_branch(t, repo, "source", source)
	read_branch(t, repo, "target", target)

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("source"), sl.String("target"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if result := read_dict(t, value); result["mergeable"] != true || result["can_merge"] != true {
		t.Errorf("THE POINT: a change both sides made alike checked as %v, want mergeable", result)
	}
	if result := read_merge(t, thread, id, "source", "target", "merge"); result["success"] != true {
		t.Fatalf("THE POINT: the merge answered %v", result)
	}
	for path, want := range map[string]string{"x": "2", "s": "s", "t": "t", "k": "k"} {
		if text, _ := read_tip_file(t, repo, "target", path); text != want {
			t.Errorf("the merge holds %s = %q, want %q", path, text, want)
		}
	}
}

// TestMergeCheckCountsByReachability. ahead and behind counted the commits
// newer than the base, so a source that did its work before merging the
// target in counted its merge alone. They count what one side reaches and the
// other does not, and say when the walk's bound cut the count short.
func TestMergeCheckCountsByReachability(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergecount")
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	at := func(n int64) time.Time { return time.Unix(1800000000+n, 0) }
	m0 := read_commit_at(t, repo, nil, tree, "m0", at(1))
	f1 := read_commit_at(t, repo, []plumbing.Hash{m0}, tree, "f1", at(2))
	f2 := read_commit_at(t, repo, []plumbing.Hash{f1}, tree, "f2", at(3))
	m1 := read_commit_at(t, repo, []plumbing.Hash{m0}, tree, "m1", at(4))
	m2 := read_commit_at(t, repo, []plumbing.Hash{m1}, tree, "m2", at(5))
	x := read_commit_at(t, repo, []plumbing.Hash{f2, m2}, tree, "update feature", at(6))
	read_branch(t, repo, "main", m2)
	read_branch(t, repo, "feature", x)

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("feature"), sl.String("main"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	result := read_dict(t, value)
	if result["ahead"] != 3 || result["behind"] != 0 || result["partial"] != false {
		t.Errorf("THE POINT: ahead %v, behind %v, partial %v; want 3, 0, false as git counts them", result["ahead"], result["behind"], result["partial"])
	}

	previous := git_between_maximum
	git_between_maximum = 2
	t.Cleanup(func() { git_between_maximum = previous })
	value, err = read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("feature"), sl.String("main"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if result := read_dict(t, value); result["partial"] != true {
		t.Errorf("a count the walk's bound cut short answered %v, want partial", result)
	}
}

// TestMergeKeepsADirectoryNoChangeReaches. A merge flattened the target's
// whole tree, skipping without an error any directory it could not read, so
// the merge commit deleted that directory and reported success. A merge reads
// only the directories its changes reach and keeps every other by its hash.
func TestMergeKeepsADirectoryNoChangeReaches(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergekeep")
	unreadable := plumbing.NewHash(strings.Repeat("d", 40))
	blob := func(text string) plumbing.Hash { return read_blob(t, repo, []byte(text)) }
	kept := object.TreeEntry{Name: "kept", Mode: filemode.Dir, Hash: unreadable}
	k := object.TreeEntry{Name: "k", Mode: filemode.Regular, Hash: blob("k")}
	base := read_commit(t, repo, nil, read_tree(t, repo, k, kept), "base")
	source := read_commit(t, repo, []plumbing.Hash{base}, read_tree(t, repo, k, kept,
		object.TreeEntry{Name: "s", Mode: filemode.Regular, Hash: blob("s")}), "source")
	target := read_commit(t, repo, []plumbing.Hash{base}, read_tree(t, repo, k, kept,
		object.TreeEntry{Name: "t", Mode: filemode.Regular, Hash: blob("t")}), "target")
	read_branch(t, repo, "source", source)
	read_branch(t, repo, "target", target)

	if result := read_merge(t, thread, id, "source", "target", "merge"); result["success"] != true {
		t.Fatalf("merge answered %v", result)
	}
	tip, err := repo.CommitObject(*read_resolve(t, repo, "target"))
	if err != nil {
		t.Fatalf("tip: %v", err)
	}
	tree, err := repo.TreeObject(tip.TreeHash)
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	var names []string
	for _, entry := range tree.Entries {
		names = append(names, entry.Name)
		if entry.Name == "kept" && entry.Hash != unreadable {
			t.Errorf("kept is %s, want its hash %s kept", entry.Hash, unreadable)
		}
	}
	if fmt.Sprint(names) != "[k kept s t]" {
		t.Errorf("THE POINT: the merged tree holds %v, want [k kept s t]", names)
	}
}

// TestMergeCheckReportsAFailedDiff. Both diffs dropped their error, so a pair
// whose trees could not be compared checked as mergeable with no conflicts.
func TestMergeCheckReportsAFailedDiff(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergediff")
	k := object.TreeEntry{Name: "k", Mode: filemode.Regular, Hash: read_blob(t, repo, []byte("k"))}
	directory := func(fill string) object.TreeEntry {
		return object.TreeEntry{Name: "d", Mode: filemode.Dir, Hash: plumbing.NewHash(strings.Repeat(fill, 40))}
	}
	base := read_commit(t, repo, nil, read_tree(t, repo, k, directory("1")), "base")
	source := read_commit(t, repo, []plumbing.Hash{base}, read_tree(t, repo, k, directory("2")), "source")
	target := read_commit(t, repo, []plumbing.Hash{base}, read_tree(t, repo, directory("1"),
		object.TreeEntry{Name: "t", Mode: filemode.Regular, Hash: read_blob(t, repo, []byte("t"))}), "target")
	read_branch(t, repo, "source", source)
	read_branch(t, repo, "target", target)

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("source"), sl.String("target"))
	if err == nil {
		t.Errorf("THE POINT: trees that could not be compared checked as %v", read_dict(t, value))
	}
}

// TestMergeChangesPairNoRenames. The merge diffs paired renames by content,
// unbounded and uncancellable; a merge takes a moved file as removed and
// added, and stops with its call.
func TestMergeChangesPairNoRenames(t *testing.T) {
	_, repo, _ := read_env_repo(t, "mergerenames")
	content := strings.Repeat("the same content\n", 20)
	before := read_snapshot(t, repo, map[string]read_file{"a": read_text(content)})
	after := read_snapshot(t, repo, map[string]read_file{"b": read_text(content)})
	changes, err := git_merge_changes(context.Background(), repo.Storer, before, after)
	if err != nil {
		t.Fatalf("changes: %v", err)
	}
	if a, b := changes["a"], changes["b"]; len(changes) != 2 || a.from == nil || a.to != nil || b.from != nil || b.to == nil {
		t.Errorf("THE POINT: a moved file read as %v, want a removed and b added", changes)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := git_merge_changes(cancelled, repo.Storer, before, after); err == nil {
		t.Error("THE POINT: a cancelled call still diffed the trees")
	}
}

// TestMergeAnswersSingleWordKeys. merge.perform answers forwarded and
// current, with fast_forward and up_to_date beside them for one release.
func TestMergeAnswersSingleWordKeys(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergekeys")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	feature := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("b")}), "feature")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "feature", feature)

	result := read_merge(t, thread, id, "feature", "main", "merge")
	if result["forwarded"] != true || result["fast_forward"] != true {
		t.Errorf("a fast-forward answered %v", result)
	}
	result = read_merge(t, thread, id, "feature", "main", "merge")
	if result["current"] != true || result["up_to_date"] != true || result["forwarded"] != false {
		t.Errorf("a target holding the source answered %v", result)
	}
}

// TestMergeBasesInGitsOrder. merge.check and merge.perform take the first
// base, so which of two bases comes first decides the tree a criss-cross merge
// is made against. Between commits of the same second the order follows the
// walk, and the walk takes such commits in the order it queued them, as git's
// does: the bases come in the order `git merge-base --all` prints them.
func TestMergeBasesInGitsOrder(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	_, owner, repo, _ := read_env(t, "order")
	path := git_repo_path(owner, test_app, read_id("order"))
	tree := read_snapshot(t, repo, map[string]read_file{"a": read_text("a")})
	random := rand.New(rand.NewSource(17))
	mismatched, compared := 0, 0
	for history := 0; history < 40; history++ {
		// Three seconds between them, so most commits share one.
		commits := []plumbing.Hash{read_commit_at(t, repo, nil, tree, fmt.Sprintf("root %d", history), time.Unix(1900000000, 0))}
		for i := 0; i < 24; i++ {
			parents := []plumbing.Hash{commits[random.Intn(len(commits))]}
			if random.Intn(2) == 0 {
				if other := commits[random.Intn(len(commits))]; other != parents[0] {
					parents = append(parents, other)
				}
			}
			when := time.Unix(1900000000+int64(1+i/8), 0)
			commits = append(commits, read_commit_at(t, repo, parents, tree, fmt.Sprintf("history %d commit %d", history, i), when))
		}
		for pair := 0; pair < 10; pair++ {
			one, other := commits[random.Intn(len(commits))], commits[random.Intn(len(commits))]
			a, _ := repo.CommitObject(one)
			b, _ := repo.CommitObject(other)
			bases, err := git_merge_bases(context.Background(), repo.CommitObject, a, b)
			if err != nil {
				t.Fatalf("merge bases: %v", err)
			}
			var got []string
			for _, c := range bases {
				got = append(got, c.Hash.String())
			}
			out, _ := exec.Command("git", "-C", path, "-c", "core.commitGraph=false", "merge-base", "--all", one.String(), other.String()).Output()
			want := strings.Fields(string(out))
			compared++
			if strings.Join(got, " ") != strings.Join(want, " ") {
				mismatched++
				t.Errorf("THE POINT: bases of %s and %s are %v, git answers %v in that order", one, other, got, want)
			}
		}
	}
	t.Logf("%d of %d pairs in git's order", compared-mismatched, compared)
}

// read_chain stores n commits each on the one before, the first with no
// parent, and answers the last.
func read_chain(t *testing.T, repo *git.Repository, tree plumbing.Hash, label string, n int) plumbing.Hash {
	t.Helper()
	var tip plumbing.Hash
	for i := 0; i < n; i++ {
		var parents []plumbing.Hash
		if i > 0 {
			parents = []plumbing.Hash{tip}
		}
		tip = read_commit(t, repo, parents, tree, fmt.Sprintf("%s %d", label, i))
	}
	return tip
}

// read_walk_limit sets git_walk_maximum and git_merge_maximum for the test.
func read_walk_limit(t *testing.T, limit int) {
	t.Helper()
	previous, merge := git_walk_maximum, git_merge_maximum
	git_walk_maximum, git_merge_maximum = limit, limit
	t.Cleanup(func() { git_walk_maximum, git_merge_maximum = previous, merge })
}

// TestMergeBaseGivesUpPastTheWalkLimit. Two histories that never meet were
// walked whole for each comparison - an anonymous visitor's compare page on a
// public repository, its default mode - holding every commit read. Past
// git_walk_maximum the walk gives up with an error, not a claim that the two
// share nothing.
func TestMergeBaseGivesUpPastTheWalkLimit(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergebase")
	tree := read_snapshot(t, repo, map[string]read_file{"a.txt": read_text("a")})
	read_branch(t, repo, "main", read_chain(t, repo, tree, "main", 20))
	read_branch(t, repo, "pages", read_chain(t, repo, tree, "pages", 20))

	value, err := read_call(t, thread, api_git_merge_base, sl.String(id), sl.String("main"), sl.String("pages"))
	if err != nil || value != sl.None {
		t.Fatalf("CONTROL: two unrelated histories within the limit = %v, %v; want None", value, err)
	}
	read_walk_limit(t, 25)
	value, err = read_call(t, thread, api_git_merge_base, sl.String(id), sl.String("main"), sl.String("pages"))
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.histories_too_long" {
		t.Errorf("THE POINT: past the walk limit the merge base = %v, %v; want the walk to give up, refused in the reader's language", value, err)
	}
}

// TestMergeBaseHasItsOwnBudget. A comparison reads up to git_merge_maximum
// commits, five times the bound on other walks: git answers one of a long-lived
// branch in under a second, and the compare page refused it.
func TestMergeBaseHasItsOwnBudget(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergebudget")
	tree := read_snapshot(t, repo, map[string]read_file{"a.txt": read_text("a")})
	read_branch(t, repo, "main", read_chain(t, repo, tree, "main", 20))
	read_branch(t, repo, "pages", read_chain(t, repo, tree, "pages", 20))

	previous, merge := git_walk_maximum, git_merge_maximum
	git_walk_maximum, git_merge_maximum = 5, 100
	t.Cleanup(func() { git_walk_maximum, git_merge_maximum = previous, merge })
	value, err := read_call(t, thread, api_git_merge_base, sl.String(id), sl.String("main"), sl.String("pages"))
	if err != nil || value != sl.None {
		t.Errorf("THE POINT: a comparison within git_merge_maximum but past git_walk_maximum = %v, %v; want it answered", value, err)
	}
	if merge < 5*previous {
		t.Errorf("git_merge_maximum is %d, under five times the walk bound of %d", merge, previous)
	}
}

// TestMergeCheckReportsAFailedWalk. The merge check folded the merge base
// walk's failure - a cancellation, a damaged object, the walk limit - into a
// successful answer that the branches share no history.
func TestMergeCheckReportsAFailedWalk(t *testing.T) {
	id, repo, thread := read_env_repo(t, "mergecheck")
	tree := read_snapshot(t, repo, map[string]read_file{"a.txt": read_text("a")})
	read_branch(t, repo, "main", read_chain(t, repo, tree, "main", 10))
	read_branch(t, repo, "feature", read_chain(t, repo, tree, "feature", 10))

	value, err := read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("feature"), sl.String("main"))
	if err != nil {
		t.Fatalf("CONTROL: merge check = %v", err)
	}
	if answer := read_value(t, value).(map[string]any); answer["error"] != "errors.no_common_ancestor" {
		t.Fatalf("CONTROL: two unrelated histories checked = %v, want errors.no_common_ancestor", answer)
	}
	read_walk_limit(t, 5)
	value, err = read_call(t, thread, api_git_merge_check, sl.String(id), sl.String("feature"), sl.String("main"))
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.histories_too_long" {
		t.Errorf("THE POINT: a walk that gave up answered %v, %v, as if the branches shared no history", value, err)
	}
}

// TestCommitLogStopsAtTheWalkLimit. A path the history rarely touches was
// read for through every commit, up to the request's deadline; past
// git_walk_maximum commits the log answers what it found.
func TestCommitLogStopsAtTheWalkLimit(t *testing.T) {
	id, repo, thread := read_env_repo(t, "loglimit")
	first := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"old.txt": read_text("old")}), "add old")
	tip := first
	for i := 0; i < 10; i++ {
		tip = read_commit(t, repo, []plumbing.Hash{tip}, read_snapshot(t, repo, map[string]read_file{
			"old.txt": read_text("old"), "new.txt": read_text(fmt.Sprintf("new %d", i)),
		}), fmt.Sprintf("touch new %d", i))
	}
	read_branch(t, repo, "main", tip)
	count := func() int {
		value, err := read_call(t, thread, api_git_commit_log, sl.String(id), sl.String("main"), sl.String("old.txt"), sl.None)
		if err != nil {
			t.Fatalf("log: %v", err)
		}
		return len(read_value(t, value).([]any))
	}
	if got := count(); got != 1 {
		t.Fatalf("CONTROL: the log for old.txt holds %d commits, want the one that added it", got)
	}
	read_walk_limit(t, 5)
	if got := count(); got != 0 {
		t.Errorf("THE POINT: with a walk limit of 5 the log read %d commits deep for old.txt, past the limit", got)
	}
}

// TestTagsAnswerAPage. A paged tag list read and sorted every tag, opening
// each annotation, for each part; asked for a page, the list is in name order
// from the cursor on, and only the page is read.
func TestTagsAnswerAPage(t *testing.T) {
	id, repo, thread := read_env_repo(t, "tags")
	commit := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a.txt": read_text("a")}), "tagged")
	for _, name := range []string{"t5", "t1", "t4", "t2"} {
		if err := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName(name), commit)); err != nil {
			t.Fatalf("tag %s: %v", name, err)
		}
	}
	// t3 is annotated: a page still carries what its annotation says.
	if _, err := repo.CreateTag("t3", commit, &git.CreateTagOptions{Tagger: &object.Signature{Name: "Tagger", Email: "tagger@example.com", When: time.Unix(1700000500, 0)}, Message: "release three"}); err != nil {
		t.Fatalf("annotated tag: %v", err)
	}
	names := func(kwargs []sl.Tuple) []string {
		value, err := api_git_tags(thread, nil, sl.Tuple{sl.String(id)}, kwargs)
		if err != nil {
			t.Fatalf("tags: %v", err)
		}
		var out []string
		for _, item := range read_value(t, value).([]any) {
			out = append(out, item.(map[string]any)["name"].(string))
		}
		return out
	}
	if got := names(nil); len(got) != 5 {
		t.Errorf("CONTROL: every tag = %v, want 5", got)
	}
	if got := names([]sl.Tuple{{sl.String("after"), sl.String("t2")}, {sl.String("limit"), sl.MakeInt(2)}}); !slices.Equal(got, []string{"t3", "t4"}) {
		t.Errorf("THE POINT: the page after t2 of 2 = %v, want [t3 t4]", got)
	}
	if got := names([]sl.Tuple{{sl.String("limit"), sl.MakeInt(2)}}); !slices.Equal(got, []string{"t1", "t2"}) {
		t.Errorf("the first page of 2 = %v, want [t1 t2]", got)
	}
	if got := names([]sl.Tuple{{sl.String("after"), sl.String("t3")}}); !slices.Equal(got, []string{"t4", "t5"}) {
		t.Errorf("every tag after t3 = %v, want [t4 t5]", got)
	}
	if got := names([]sl.Tuple{{sl.String("after"), sl.String("t9")}}); len(got) != 0 {
		t.Errorf("the tags after the last = %v, want none", got)
	}
	value, err := api_git_tags(thread, nil, sl.Tuple{sl.String(id)}, []sl.Tuple{{sl.String("after"), sl.String("t2")}, {sl.String("limit"), sl.MakeInt(1)}})
	if err != nil {
		t.Fatalf("tags: %v", err)
	}
	page := read_value(t, value).([]any)
	if len(page) != 1 || page[0].(map[string]any)["message"] != "release three" || page[0].(map[string]any)["tagger"] != "Tagger" {
		t.Errorf("the annotated tag on its page = %v, want its message and tagger", page)
	}
}

// TestMergeBasesShareOneBudget. Each walk of a merge base search - the one
// that finds the bases and those that drop any another reaches - had a budget
// of its own, so a search with several bases read several times the limit;
// and a redundancy walk that ran out failed a search that had already found
// its bases. A criss-cross history has two bases, each a parent of both tips.
func TestMergeBasesShareOneBudget(t *testing.T) {
	_, repo, _ := read_env_repo(t, "crisscross")
	tree := read_snapshot(t, repo, map[string]read_file{"a.txt": read_text("a")})
	root := read_commit(t, repo, nil, tree, "root")
	before := read_commit(t, repo, []plumbing.Hash{root}, tree, "before")
	left := read_commit(t, repo, []plumbing.Hash{before}, tree, "left")
	right := read_commit(t, repo, []plumbing.Hash{before}, tree, "right")
	one := read_commit(t, repo, []plumbing.Hash{left, right}, tree, "merge one")
	other := read_commit(t, repo, []plumbing.Hash{right, left}, tree, "merge other")
	commit := func(hash plumbing.Hash) *object.Commit {
		c, err := repo.CommitObject(hash)
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		return c
	}
	loads := 0
	load := func(hash plumbing.Hash) (*object.Commit, error) {
		loads++
		return repo.CommitObject(hash)
	}
	bases, err := git_merge_bases(context.Background(), load, commit(one), commit(other))
	if err != nil || len(bases) != 2 {
		t.Fatalf("CONTROL: the criss-cross's merge bases = %v, %v; want left and right", bases, err)
	}
	whole := loads
	budget := git_walk_maximum
	loads = 0
	if _, _, err := git_merge_paint(context.Background(), load, commit(one), []*object.Commit{commit(other)}, &budget); err != nil {
		t.Fatalf("the finding walk: %v", err)
	}
	finding := git_walk_maximum - budget
	if whole <= loads {
		t.Fatalf("CONTROL: the search read %d commits, the finding walk alone %d: the redundancy walks read none, so this test measures nothing", whole, loads)
	}

	// Enough for the finding walk, short of the redundancy walks.
	read_walk_limit(t, finding)
	loads = 0
	bases, err = git_merge_bases(context.Background(), load, commit(one), commit(other))
	if err != nil {
		t.Errorf("THE POINT: a search whose redundancy walks ran out after its bases were found failed: %v", err)
	}
	if len(bases) == 0 {
		t.Errorf("THE POINT: out of budget, the search answered no bases; the ones found answer it")
	}
	// Besides its walks the search reads each base it found once more.
	if loads > finding+len(bases) {
		t.Errorf("THE POINT: the search read %d commits on a budget of %d and %d bases: its walks each spent a budget of their own", loads, finding, len(bases))
	}
}
