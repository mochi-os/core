// Mochi server: what a push may do to a repository.
//
// go-git's receive-pack applies a reference update without comparing cmd.Old
// against the current tip and without checking that cmd.New names an object the
// repository holds, and it writes the pack object by object with no rollback.
// The three together meant a push could discard someone else's commits, leave a
// dangling reference, or be refused and still consume the owner's storage - each
// reported to the client as "ok".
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
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/go-git/go-git/v5/storage/memory"
)

// push_hash returns a hash the repository will never hold, distinct per label.
func push_hash(label byte) plumbing.Hash {
	var hash plumbing.Hash
	for i := range hash {
		hash[i] = label
	}
	return hash
}

// push_pack is the canonical empty packfile: the signature, version 2, a zero
// object count and the trailing checksum over those twelve bytes. A real client
// sends one of these whenever a push has anything but deletions in it, however
// few objects the remote turns out to need. It sends nothing whatsoever when
// every command is a delete - see TestPushDeleteCarriesNoPack, which is the
// shape this helper cannot express.
func push_pack(t *testing.T) []byte {
	t.Helper()
	header := []byte{'P', 'A', 'C', 'K', 0, 0, 0, 2, 0, 0, 0, 0}
	sum := sha1.Sum(header)
	return append(header, sum[:]...)
}

// push_blob builds a blob and a packfile carrying it, standing in for a client
// sending an object the repository does not hold yet. The empty pack exercises
// the reference half alone; anything about storing objects needs a real one.
func push_blob(t *testing.T, body []byte) (plumbing.Hash, []byte) {
	t.Helper()
	store := memory.NewStorage()
	object := store.NewEncodedObject()
	object.SetType(plumbing.BlobObject)
	writer, err := object.Writer()
	if err != nil {
		t.Fatalf("object writer: %v", err)
	}
	writer.Write(body)
	writer.Close()
	hash, err := store.SetEncodedObject(object)
	if err != nil {
		t.Fatalf("store object: %v", err)
	}
	var pack bytes.Buffer
	if _, err := packfile.NewEncoder(&pack, store, false).Encode([]plumbing.Hash{hash}, 0); err != nil {
		t.Fatalf("encode pack: %v", err)
	}
	return hash, pack.Bytes()
}

// push_send drives git_receive_pack the way the HTTP route does and answers the
// per-reference statuses the client would read.
func push_send(t *testing.T, user *User, repo string, commands ...*packp.Command) map[string]string {
	t.Helper()
	return push_send_pack(t, user, repo, push_pack(t), commands...)
}

// push_send_pack is push_send with a caller-supplied packfile.
func push_send_pack(t *testing.T, user *User, repo string, pack []byte, commands ...*packp.Command) map[string]string {
	t.Helper()
	statuses := map[string]string{}
	for _, status := range push_report(t, user, repo, pack, commands...).CommandStatuses {
		statuses[status.ReferenceName.String()] = status.Status
	}
	return statuses
}

// push_report is push_send_pack answering the whole report the client reads,
// with an account that may store 1MB more, pushed by the account's own user.
func push_report(t *testing.T, user *User, repo string, pack []byte, commands ...*packp.Command) *packp.ReportStatus {
	t.Helper()
	return push_report_by(t, user, user, repo, pack, commands...)
}

// push_report_by is push_report with the push made by pusher, who need not be
// the repository's owner.
func push_report_by(t *testing.T, user *User, pusher *User, repo string, pack []byte, commands ...*packp.Command) *packp.ReportStatus {
	t.Helper()
	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = commands
	request.Packfile = io.NopCloser(bytes.NewReader(pack))
	var body bytes.Buffer
	if err := request.Encode(&body); err != nil {
		t.Fatalf("encode push: %v", err)
	}

	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/", nil)
	git_receive_pack(context, git_repo_path(user, test_app, repo), io.NopCloser(&body), user, pusher, 1<<20)

	report := packp.NewReportStatus()
	if err := report.Decode(recorder.Body); err != nil {
		t.Fatalf("decode report (body %q): %v", recorder.Body.String(), err)
	}
	return report
}

// push_default seeds the branch HEAD names, so a test working on some other
// branch is not working on the repository's default one - which a push may not
// delete. Without it git_head_settle points HEAD at whatever branch arrived
// first, and every delete in this file would be a delete of the default branch.
func push_default(t *testing.T, user *User, repo string) {
	t.Helper()
	main := plumbing.NewBranchReferenceName("main")
	hash := push_object(t, user, repo, []byte("default branch"))
	push_send(t, user, repo, &packp.Command{Name: main, Old: plumbing.ZeroHash, New: hash})
}

// push_store opens the repository fresh, so a read sees what is on disk rather
// than a view cached before the push.
func push_store(t *testing.T, user *User, repo string) storer.Storer {
	t.Helper()
	store, err := (&git_loader{}).Load(&transport.Endpoint{Path: git_repo_path(user, test_app, repo)})
	if err != nil {
		t.Fatalf("open repository: %v", err)
	}
	return store
}

// push_object writes an object straight into the repository, standing in for one
// an earlier push landed.
func push_object(t *testing.T, user *User, repo string, body []byte) plumbing.Hash {
	t.Helper()
	store := push_store(t, user, repo)
	object := store.NewEncodedObject()
	object.SetType(plumbing.BlobObject)
	writer, err := object.Writer()
	if err != nil {
		t.Fatalf("object writer: %v", err)
	}
	writer.Write(body)
	writer.Close()
	hash, err := store.SetEncodedObject(object)
	if err != nil {
		t.Fatalf("store object: %v", err)
	}
	return hash
}

// TestPushRefusesAStaleOldHash. Two people pushing to one branch both landed,
// and the second tip won although it did not contain the first one's commits -
// which became unreachable with nobody told. Real git refuses this.
func TestPushRefusesAStaleOldHash(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "stale"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	main := plumbing.NewBranchReferenceName("main")
	first := push_object(t, user, "stale", []byte("first"))
	second := push_object(t, user, "stale", []byte("second"))
	third := push_object(t, user, "stale", []byte("third"))

	if status := push_send(t, user, "stale", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: first}); status[main.String()] != "ok" {
		t.Fatalf("creating the branch was refused: %q", status[main.String()])
	}
	if status := push_send(t, user, "stale", &packp.Command{Name: main, Old: first, New: second}); status[main.String()] != "ok" {
		t.Fatalf("a well-formed update was refused: %q", status[main.String()])
	}

	// Computed against the tip as it was two pushes ago.
	status := push_send(t, user, "stale", &packp.Command{Name: main, Old: first, New: third})
	if status[main.String()] != "stale info" {
		t.Errorf("a push against a stale tip was answered %q, want a refusal", status[main.String()])
	}
	reference, err := push_store(t, user, "stale").Reference(main)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	if reference.Hash() != second {
		t.Errorf("main is at %s, want the tip the accepted push set - the refused one moved it", reference.Hash())
	}
}

// TestPushRefusesAReferenceWithNoObject. A command line with no pack, or a pack
// missing that object, left a reference nothing could resolve: every later fetch
// answered 500 and info/refs kept advertising it.
func TestPushRefusesAReferenceWithNoObject(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "dangling"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	main := plumbing.NewBranchReferenceName("main")
	absent := push_hash(0x11)

	status := push_send(t, user, "dangling", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: absent})
	if status[main.String()] != "missing necessary objects" {
		t.Errorf("a create pointing at an absent object was answered %q, want a refusal", status[main.String()])
	}
	if _, err := push_store(t, user, "dangling").Reference(main); err == nil {
		t.Error("the reference was created even though the repository does not hold its object")
	}

	// The same on an update, where the branch already exists.
	present := push_object(t, user, "dangling", []byte("real"))
	push_send(t, user, "dangling", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: present})
	status = push_send(t, user, "dangling", &packp.Command{Name: main, Old: present, New: absent})
	if status[main.String()] != "missing necessary objects" {
		t.Errorf("an update pointing at an absent object was answered %q, want a refusal", status[main.String()])
	}
}

// TestPushDeleteIsBoundToTheTipItSaw. RemoveReference took no old value at all,
// so a delete computed before someone else's push still removed the branch they
// had just moved.
func TestPushDeleteIsBoundToTheTipItSaw(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "delete"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "delete")
	topic := plumbing.NewBranchReferenceName("topic")
	first := push_object(t, user, "delete", []byte("first"))
	second := push_object(t, user, "delete", []byte("second"))

	push_send(t, user, "delete", &packp.Command{Name: topic, Old: plumbing.ZeroHash, New: first})
	push_send(t, user, "delete", &packp.Command{Name: topic, Old: first, New: second})

	status := push_send(t, user, "delete", &packp.Command{Name: topic, Old: first, New: plumbing.ZeroHash})
	if status[topic.String()] != "stale info" {
		t.Errorf("a delete against a stale tip was answered %q, want a refusal", status[topic.String()])
	}
	if _, err := push_store(t, user, "delete").Reference(topic); err != nil {
		t.Error("the branch was deleted by a command computed against a tip it no longer had")
	}
}

// TestPushDeleteCarriesNoPack. A delete-only push sends the command list, its
// flush packet, and stops - measured against git 2.53.0, which puts 192 bytes
// of packfile after the flush for every other shape of push and zero for this
// one. go-git points Packfile at the rest of the body whatever is left in it,
// so it was non-nil at end of input and the scanner answered "empty packfile",
// failing the push before any reference moved. No branch or tag could be
// deleted over git, on a server whose own advertisement offers delete-refs.
//
// Every other push test here goes through push_send, which always attaches an
// empty-but-well-formed pack, and the scanner accepts that - which is why this
// stayed hidden.
func TestPushDeleteCarriesNoPack(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "nopack"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "nopack")
	topic := plumbing.NewBranchReferenceName("topic")
	tip := push_object(t, user, "nopack", []byte("tip"))
	push_send(t, user, "nopack", &packp.Command{Name: topic, Old: plumbing.ZeroHash, New: tip})

	status := push_send_pack(t, user, "nopack", nil, &packp.Command{Name: topic, Old: tip, New: plumbing.ZeroHash})
	if status[topic.String()] != "ok" {
		t.Errorf("a delete sent the way a real client sends it was answered %q, want ok", status[topic.String()])
	}
	if _, err := push_store(t, user, "nopack").Reference(topic); err == nil {
		t.Error("the branch is still there after a delete the client was told succeeded")
	}
}

// TestPushDeleteBesideAnUpdateStillReadsThePack. git asks for pack data the
// moment one command is not a deletion, so a delete travelling with an update
// arrives with a pack and must still be read. Skipping it on the wrong signal -
// any delete present, rather than nothing but deletes - would drop the objects
// the update needs and leave a dangling reference.
func TestPushDeleteBesideAnUpdateStillReadsThePack(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "mixed"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "mixed")
	doomed := plumbing.NewBranchReferenceName("doomed")
	kept := plumbing.NewBranchReferenceName("kept")
	tip := push_object(t, user, "mixed", []byte("tip"))
	push_send(t, user, "mixed", &packp.Command{Name: doomed, Old: plumbing.ZeroHash, New: tip})

	// The blob exists only in the pack, so the update can only be answered "ok"
	// if the pack was read.
	hash, pack := push_blob(t, []byte("carried by the pack"))
	status := push_send_pack(t, user, "mixed", pack,
		&packp.Command{Name: doomed, Old: tip, New: plumbing.ZeroHash},
		&packp.Command{Name: kept, Old: plumbing.ZeroHash, New: hash})
	if status[doomed.String()] != "ok" {
		t.Errorf("the delete half was answered %q, want ok", status[doomed.String()])
	}
	if status[kept.String()] != "ok" {
		t.Errorf("the update half was answered %q, want ok - the pack was not read", status[kept.String()])
	}
	store := push_store(t, user, "mixed")
	if _, err := store.Reference(doomed); err == nil {
		t.Error("the deleted branch is still there")
	}
	if store.HasEncodedObject(hash) != nil {
		t.Error("the object the pack carried was not stored")
	}
}

// TestPushMayNotDeleteTheDefaultBranch. Removing the branch HEAD names leaves a
// repository that clones to nothing, and only another push puts it back. The
// repositories app already refuses it; once a delete-only push worked at all,
// git was the way around that rule.
func TestPushMayNotDeleteTheDefaultBranch(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "default"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	main := plumbing.NewBranchReferenceName("main")
	tip := push_object(t, user, "default", []byte("tip"))
	push_send(t, user, "default", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: tip})

	status := push_send_pack(t, user, "default", nil, &packp.Command{Name: main, Old: tip, New: plumbing.ZeroHash})
	if status[main.String()] != "deletion of the current branch prohibited" {
		t.Errorf("deleting the default branch was answered %q, want a refusal", status[main.String()])
	}
	if _, err := push_store(t, user, "default").Reference(main); err != nil {
		t.Error("the default branch was deleted")
	}
}

// TestPushMayDeleteABranchTheOwnerMovedHeadOffOf. The refusal follows HEAD, not
// the name "main": an owner who makes another branch the default must be able to
// delete the one they moved away from.
func TestPushMayDeleteABranchTheOwnerMovedHeadOffOf(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "moved"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	main := plumbing.NewBranchReferenceName("main")
	release := plumbing.NewBranchReferenceName("release")
	tip := push_object(t, user, "moved", []byte("tip"))
	push_send(t, user, "moved", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: tip})
	push_send(t, user, "moved", &packp.Command{Name: release, Old: plumbing.ZeroHash, New: tip})

	// What mochi.git.branch.default.set does: point HEAD at the other branch.
	store := push_store(t, user, "moved")
	if err := store.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, release)); err != nil {
		t.Fatalf("move HEAD: %v", err)
	}

	status := push_send_pack(t, user, "moved", nil, &packp.Command{Name: main, Old: tip, New: plumbing.ZeroHash})
	if status[main.String()] != "ok" {
		t.Errorf("deleting a branch that is no longer the default was answered %q, want ok", status[main.String()])
	}
	if _, err := push_store(t, user, "moved").Reference(main); err == nil {
		t.Error("the branch is still there after a delete the client was told succeeded")
	}
	status = push_send_pack(t, user, "moved", nil, &packp.Command{Name: release, Old: tip, New: plumbing.ZeroHash})
	if status[release.String()] != "deletion of the current branch prohibited" {
		t.Errorf("deleting the new default branch was answered %q, want a refusal", status[release.String()])
	}
}

// TestPushWithNoCommandsIsNotReadAsADelete. An empty command list must not look
// like a delete-only push: there is nothing to delete, the client sent a pack
// like any other push, and treating it as deletes would discard it unread.
func TestPushWithNoCommandsIsNotReadAsADelete(t *testing.T) {
	if git_deletes_only(nil) {
		t.Error("a push carrying no commands was read as a delete-only push")
	}
}

// TestRefusedPushStoresNothing. The meter refuses the object that would take the
// account over quota, but every object before it in the pack had already been
// written, and nothing in core reclaims them: no gc, no prune, no affordance in
// the product. A refused push permanently consumed the owner's storage.
func TestRefusedPushStoresNothing(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "refused"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "refused")
	before, err := dir_size(path)
	if err != nil {
		t.Fatalf("dir_size: %v", err)
	}

	// A budget that fits two objects but not three, driven through the wrapper
	// exactly as a real over-quota push is.
	staging, err := git_quarantine(path)
	if err != nil {
		t.Fatalf("git_quarantine: %v", err)
	}
	store, err := (&git_loader{budget: 3 * 4096, staging: staging}).Load(&transport.Endpoint{Path: path})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	accepted := 0
	for i := 0; i < 4; i++ {
		body := make([]byte, 4096)
		body[0] = byte(i)
		object := store.NewEncodedObject()
		object.SetType(plumbing.BlobObject)
		writer, _ := object.Writer()
		writer.Write(body)
		writer.Close()
		if _, err := store.SetEncodedObject(object); err != nil {
			break
		}
		accepted++
	}
	if accepted == 0 || accepted == 4 {
		t.Fatalf("the meter accepted %d of 4 objects; the test needs a partial pack to measure", accepted)
	}

	// The push failed, so the staging directory is discarded rather than promoted.
	os.RemoveAll(staging)

	after, err := dir_size(path)
	if err != nil {
		t.Fatalf("dir_size: %v", err)
	}
	if after != before {
		t.Errorf("a refused push left %d bytes in the repository (%d -> %d); it must store nothing",
			after-before, before, after)
	}
}

// TestAcceptedPushPromotesAndCleansUp. The quarantine is only correct if a
// successful push still lands its objects and leaves no staging directory behind
// to consume quota.
func TestAcceptedPushPromotesAndCleansUp(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "accepted"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "accepted")
	main := plumbing.NewBranchReferenceName("main")

	// The object arrives in the pack, so it is written to the quarantine and
	// only reaches the repository if the promotion runs.
	hash, pack := push_blob(t, []byte("promoted"))
	if status := push_send_pack(t, user, "accepted", pack, &packp.Command{Name: main, Old: plumbing.ZeroHash, New: hash}); status[main.String()] != "ok" {
		t.Fatalf("a well-formed push was refused: %q", status[main.String()])
	}
	if err := push_store(t, user, "accepted").HasEncodedObject(hash); err != nil {
		t.Errorf("the pushed object is not in the repository: %v", err)
	}
	leftover, _ := filepath.Glob(filepath.Join(path, "incoming-*"))
	if len(leftover) != 0 {
		t.Errorf("the push left %d staging directories behind: %v", len(leftover), leftover)
	}
}

// TestPushOverQuotaIsReported. A push the account's storage cannot take is
// refused as an unpack error, which the client shows the pusher, and moves no
// reference and stores nothing.
func TestPushOverQuotaIsReported(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "full"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "full")
	main := plumbing.NewBranchReferenceName("main")

	hash, pack := push_blob(t, make([]byte, 2<<20))
	report := push_report(t, user, "full", pack, &packp.Command{Name: main, Old: plumbing.ZeroHash, New: hash})
	if !strings.Contains(report.UnpackStatus, "exceeds the storage available") {
		t.Errorf("THE POINT: a 2MB push against 1MB of storage was reported as %q", report.UnpackStatus)
	}
	store := push_store(t, user, "full")
	if _, err := store.Reference(main); err == nil {
		t.Error("the refused push created its branch")
	}
	if err := store.HasEncodedObject(hash); err == nil {
		t.Error("the refused push stored its object")
	}
	if leftover, _ := filepath.Glob(filepath.Join(path, "incoming-*")); len(leftover) != 0 {
		t.Errorf("the push left staging directories behind: %v", leftover)
	}
}

// TestQuarantineSweepsAbandonedStaging. Only a killed process leaves a staging
// directory; without the sweep it would consume the owner's storage forever,
// which is the thing quarantine exists to prevent.
func TestQuarantineSweepsAbandonedStaging(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "sweep"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "sweep")

	abandoned := filepath.Join(path, "incoming-abandoned")
	if err := os.MkdirAll(filepath.Join(abandoned, "objects"), 0755); err != nil {
		t.Fatalf("create abandoned staging: %v", err)
	}
	stale := time.Now().Add(-2 * git_quarantine_maximum)
	if err := os.Chtimes(abandoned, stale, stale); err != nil {
		t.Fatalf("age abandoned staging: %v", err)
	}

	fresh, err := git_quarantine(path)
	if err != nil {
		t.Fatalf("git_quarantine: %v", err)
	}
	defer os.RemoveAll(fresh)

	if _, err := os.Stat(abandoned); err == nil {
		t.Error("a staging directory older than the maximum was left in place")
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Errorf("the new staging directory was not created: %v", err)
	}
}

// TestPushLockIsPerOwner. The budget is measured once per request from the
// on-disk total, so pushes running together were each handed the whole remaining
// quota. Serialising them per owner makes the second measure what the first
// stored; two owners must still push at the same time.
func TestPushLockIsPerOwner(t *testing.T) {
	alice := git_push_lock("alice")
	alice.Lock()
	if git_push_lock("alice").TryLock() {
		t.Error("one owner's pushes take different locks, so they do not serialise")
	}
	// With 64 stripes one owner in 64 waited on another's push.
	for i := 0; i < 1000; i++ {
		other := git_push_lock(fmt.Sprintf("owner %d", i))
		if !other.TryLock() {
			t.Errorf("THE POINT: owner %d waits on alice's push", i)
			continue
		}
		other.Unlock()
	}
	alice.Unlock()
	if again := git_push_lock("alice"); !again.TryLock() {
		t.Error("alice's lock is still held once let go")
	} else {
		again.Unlock()
	}
	git_push_locks.lock.Lock()
	left := len(git_push_locks.entries)
	git_push_locks.lock.Unlock()
	if left != 0 {
		t.Errorf("%d owners' locks are kept with nobody holding them", left)
	}
}

// TestPushSpoolsShareTheOwnersRoom. Taken off the network before the owner's
// lock, pushes arriving together could each spool the whole of the owner's
// remaining storage. Their bytes in flight count together, as uploads' do.
func TestPushSpoolsShareTheOwnersRoom(t *testing.T) {
	account := "spooling-owner"
	reader, writer := io.Pipe()
	type spooled struct {
		staged int64
		err    error
	}
	first := make(chan spooled, 1)
	go func() {
		file, staged, err := git_spool(reader, t.TempDir(), account, 1000)
		if file != nil {
			file.Close()
		}
		first <- spooled{staged, err}
	}()
	go writer.Write(make([]byte, 600))
	for deadline := time.Now().Add(5 * time.Second); multipart_inflight_total(account) < 600; {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the first spool's bytes never counted")
		}
		time.Sleep(10 * time.Millisecond)
	}

	file, _, err := git_spool(bytes.NewReader(make([]byte, 600)), t.TempDir(), account, 1000)
	var refusal *git_refusal
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: a second spool of 600 bytes beside one of 600 against room for 1000 gave %v, want a refusal", err)
	}
	if file != nil {
		file.Close()
	}

	writer.Close()
	result := <-first
	if result.err != nil {
		t.Fatalf("CONTROL: the first spool: %v", result.err)
	}
	// #89: a pack spooled and staged, waiting for its owner's push lock, still
	// counts until its staging directory is removed; the refused one does not.
	if total := multipart_inflight_total(account); total != 600 || result.staged != 600 {
		t.Errorf("THE POINT: %d bytes counted in flight (%d answered) once the first pack was staged, want its 600", total, result.staged)
	}
	file, _, err = git_spool(bytes.NewReader(make([]byte, 600)), t.TempDir(), account, 1000)
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: a spool of 600 bytes beside a staged pack of 600 against room for 1000 gave %v, want a refusal", err)
	}
	if file != nil {
		file.Close()
	}

	// As git_receive_pack does where it removes the staging directory.
	multipart_inflight_add(account, -result.staged)
	file, staged, err := git_spool(bytes.NewReader(make([]byte, 600)), t.TempDir(), account, 1000)
	if err != nil {
		t.Errorf("CONTROL: a spool alone within the room was refused: %v", err)
	}
	if file != nil {
		file.Close()
	}
	multipart_inflight_add(account, -staged)
	if total := multipart_inflight_total(account); total != 0 {
		t.Errorf("%d bytes are still counted in flight once every staged pack was given back", total)
	}
}

// TestPushStagedPackCountsUntilRemoved is #89 through git_receive_pack: a push
// whose pack is staged while another push of its owner holds the lock counts
// its pack against the owner's room for as long as it waits, and gives it back
// once its staging is gone.
func TestPushStagedPackCountsUntilRemoved(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "queued"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	hash, pack := push_blob(t, push_noise(t, 4096))
	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = []*packp.Command{{Name: plumbing.NewBranchReferenceName("main"), Old: plumbing.ZeroHash, New: hash}}
	request.Packfile = io.NopCloser(bytes.NewReader(pack))
	var body bytes.Buffer
	if err := request.Encode(&body); err != nil {
		t.Fatalf("encode push: %v", err)
	}

	lock := git_push_lock(user.UID)
	lock.Lock()
	locked := true
	defer func() {
		if locked {
			lock.Unlock()
		}
	}()
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/", nil)
	done := make(chan struct{})
	go func() {
		git_receive_pack(context, git_repo_path(user, test_app, "queued"), io.NopCloser(&body), user, user, 1<<20)
		close(done)
	}()
	staged := int64(len(pack))
	for deadline := time.Now().Add(5 * time.Second); multipart_inflight_total(user.UID) < staged; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("THE POINT: a push staged and waiting for the lock counts %d bytes in flight, want its pack's %d", multipart_inflight_total(user.UID), staged)
		}
	}
	file, _, err := git_spool(bytes.NewReader(make([]byte, 100)), t.TempDir(), user.UID, staged+99)
	var refusal *git_refusal
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: a spool beside a queued push's staged pack, past the room, gave %v, want a refusal", err)
	}
	if file != nil {
		file.Close()
	}

	lock.Unlock()
	locked = false
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the queued push did not finish once the lock was free")
	}
	if total := multipart_inflight_total(user.UID); total != 0 {
		t.Errorf("THE POINT: %d bytes still counted in flight once the push's staging was removed", total)
	}
}

// TestPushTakesItsPackBeforeTheLock. The owner's push lock was taken before
// the request was read and held while the pack came in, which only an idle
// rule of two minutes bounded: a client sending a byte a minute held every
// push and repository deletion of its owner for as long as it liked. The pack
// is taken first.
func TestPushTakesItsPackBeforeTheLock(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "slow"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	hash, pack := push_blob(t, push_noise(t, 4096))
	main := plumbing.NewBranchReferenceName("main")
	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = []*packp.Command{{Name: main, Old: plumbing.ZeroHash, New: hash}}
	request.Packfile = io.NopCloser(bytes.NewReader(pack))
	var body bytes.Buffer
	if err := request.Encode(&body); err != nil {
		t.Fatalf("encode push: %v", err)
	}
	whole := body.Bytes()
	reader, writer := io.Pipe()
	proceed := make(chan struct{})
	go func() {
		writer.Write(whole[:len(whole)-100])
		<-proceed
		writer.Write(whole[len(whole)-100:])
		writer.Close()
	}()
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/", nil)
	done := make(chan struct{})
	go func() {
		git_receive_pack(context, git_repo_path(user, test_app, "slow"), reader, user, user, 1<<20)
		close(done)
	}()

	time.Sleep(300 * time.Millisecond)
	lock := git_push_lock(user.UID)
	if lock.TryLock() {
		lock.Unlock()
	} else {
		t.Error("THE POINT: a push still arriving holds its owner's push lock")
	}
	close(proceed)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the push did not finish once its pack arrived")
	}
	report := packp.NewReportStatus()
	if err := report.Decode(recorder.Body); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if len(report.CommandStatuses) != 1 || report.CommandStatuses[0].Status != "ok" {
		t.Errorf("CONTROL: the slow push was answered %+v", report.CommandStatuses)
	}
}

// TestGitBudgetMeasuredOnlyWhereItIsSpent. Measuring the budget walks the
// owner's whole storage directory, and git_request_maximum reads it for
// receive-pack alone: every other service, including the anonymous fetches the
// public git route admits, was paying for an answer that was then discarded.
// The two must agree, so a service that starts spending the budget is not left
// without one.
func TestGitBudgetMeasuredOnlyWhereItIsSpent(t *testing.T) {
	for _, service := range []string{"git-upload-pack", "info/refs", ""} {
		if git_budget_needed(service) {
			t.Errorf("%q measures the owner's storage, which is a directory walk", service)
		}
		if git_request_maximum(service, 1) != git_request_maximum(service, 1<<40) {
			t.Errorf("%q's body limit varies with the budget, so it must be measured after all", service)
		}
	}
	if !git_budget_needed("git-receive-pack") {
		t.Error("receive-pack does not measure the budget, so a push would be unmetered")
	}
	if git_request_maximum("git-receive-pack", 1) == git_request_maximum("git-receive-pack", 1<<40) {
		t.Error("receive-pack's body limit ignores the budget; the measurement would be pointless")
	}
}

// TestGitAuthenticateRefusesInactiveAccounts. web_action blocks an app request
// from an account that is closing or mid-restore, but both gates read the user
// it resolved from a cookie or a Bearer token. Basic auth produces neither, so
// a git client reached the repository with those gates unevaluated and
// user_by_uid filters only "suspended".
func TestGitAuthenticateRefusesInactiveAccounts(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)
	db_create()

	users := db_open("db/users.db")
	for _, account := range []struct{ uid, status string }{
		{"git-active", "active"},
		{"git-closing", "closing"},
		{"git-restore", "pending-restore"},
	} {
		users.exec("insert into users (uid, username, role, status) values (?, ?, 'user', ?)",
			account.uid, account.uid+"@example.com", account.status)
		users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', ?)",
			"e-"+account.uid, fingerprint("e-"+account.uid), account.uid, account.uid)
	}

	app := create_external_app("repositories")
	authenticate := func(uid string) *User {
		token := token_create(uid, app.id, "git", []string{"git"}, 0, "", "")
		recorder := httptest.NewRecorder()
		context, _ := gin.CreateTestContext(recorder)
		context.Request = httptest.NewRequest("POST", "/", nil)
		context.Request.SetBasicAuth(uid, token)
		return git_authenticate(context, app, nil)
	}

	if user := authenticate("git-active"); user == nil {
		t.Fatal("an active account was refused, so the test below proves nothing")
	}
	if user := authenticate("git-closing"); user != nil {
		t.Error("an account pending closure can still clone and push through its API token")
	}
	if user := authenticate("git-restore"); user != nil {
		t.Error("an account mid-restore can still clone and push through its API token")
	}
}

// push_tag stores an annotated tag on a fresh blob and answers the tag object's
// hash and the blob's, which is what packed-refs records as the tag's peeled value.
func push_tag(t *testing.T, user *User, repo, name string) (plumbing.Hash, plumbing.Hash) {
	t.Helper()
	target := push_object(t, user, repo, []byte("tagged "+name))
	tag := &object.Tag{Name: name, Tagger: object.Signature{Name: "Tagger", Email: "tagger@example.com", When: time.Unix(1700000000, 0)},
		Message: name, TargetType: plumbing.BlobObject, Target: target}
	store := push_store(t, user, repo)
	encoded := store.NewEncodedObject()
	if err := tag.Encode(encoded); err != nil {
		t.Fatalf("encode tag: %v", err)
	}
	hash, err := store.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store tag: %v", err)
	}
	return hash, target
}

// TestPushDeletingAPackedTagLeavesPackedRefsWhole. go-git v5 removed a packed
// annotated tag's own line and kept the "^<peeled>" line beneath it, a line that
// then belongs to no reference; git refuses such a file, and so the repository.
func TestPushDeletingAPackedTagLeavesPackedRefsWhole(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "tags"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "tags")
	first, first_target := push_tag(t, user, "tags", "1.0")
	second, second_target := push_tag(t, user, "tags", "1.1")
	path := git_repo_path(user, test_app, "tags")
	header := "# pack-refs with: peeled fully-peeled sorted \n"
	packed := header +
		first.String() + " refs/tags/1.0\n^" + first_target.String() + "\n" +
		second.String() + " refs/tags/1.1\n^" + second_target.String() + "\n"
	if err := os.WriteFile(filepath.Join(path, "packed-refs"), []byte(packed), 0600); err != nil {
		t.Fatalf("write packed-refs: %v", err)
	}

	name := plumbing.NewTagReferenceName("1.0")
	status := push_send_pack(t, user, "tags", nil, &packp.Command{Name: name, Old: first, New: plumbing.ZeroHash})
	if status[name.String()] != "ok" {
		t.Fatalf("deleting the tag was answered %q, want ok", status[name.String()])
	}

	data, err := os.ReadFile(filepath.Join(path, "packed-refs"))
	if err != nil {
		t.Fatalf("read packed-refs: %v", err)
	}
	want := header + second.String() + " refs/tags/1.1\n^" + second_target.String() + "\n"
	if string(data) != want {
		t.Errorf("packed-refs after the delete:\n%s\nwant:\n%s", data, want)
	}
	if _, err := push_store(t, user, "tags").Reference(plumbing.NewTagReferenceName("1.1")); err != nil {
		t.Errorf("the other tag is gone after deleting one: %v", err)
	}
	if git, err := exec.LookPath("git"); err == nil {
		if output, err := exec.Command(git, "--git-dir", path, "for-each-ref").CombinedOutput(); err != nil {
			t.Errorf("git cannot read the repository after the delete: %v\n%s", err, output)
		}
	}
}

// TestGitPackedTidyKeepsEachReferencesOwnPeel. A peeled line survives only
// directly under a reference; one under the header, under another peeled line
// or under nothing at all is dropped, and a file with nothing to drop is not
// rewritten.
func TestGitPackedTidyKeepsEachReferencesOwnPeel(t *testing.T) {
	directory := t.TempDir()
	file := filepath.Join(directory, "packed-refs")
	a, b, c := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	broken := "# pack-refs with: peeled fully-peeled sorted \n^" + c + "\n" +
		a + " refs/tags/1.0\n^" + b + "\n^" + c + "\n" +
		b + " refs/heads/main\n^" + a + "\n" +
		c + " refs/tags/2.0\n^" + a + "\n"
	if err := os.WriteFile(file, []byte(broken), 0600); err != nil {
		t.Fatal(err)
	}
	if err := git_packed_tidy(directory); err != nil {
		t.Fatalf("git_packed_tidy: %v", err)
	}
	data, _ := os.ReadFile(file)
	want := "# pack-refs with: peeled fully-peeled sorted \n" +
		a + " refs/tags/1.0\n^" + b + "\n" +
		b + " refs/heads/main\n^" + a + "\n" +
		c + " refs/tags/2.0\n^" + a + "\n"
	if string(data) != want {
		t.Errorf("tidied packed-refs:\n%s\nwant:\n%s", data, want)
	}
	information, _ := os.Stat(file)
	if information.Mode().Perm() != 0600 {
		t.Errorf("mode after tidy is %o, want 600", information.Mode().Perm())
	}

	before := information.ModTime()
	time.Sleep(10 * time.Millisecond)
	if err := git_packed_tidy(directory); err != nil {
		t.Fatalf("git_packed_tidy on a whole file: %v", err)
	}
	if after, _ := os.Stat(file); !after.ModTime().Equal(before) {
		t.Error("a file with nothing to drop was rewritten")
	}
	if err := git_packed_tidy(t.TempDir()); err != nil {
		t.Errorf("a repository with no packed-refs: %v", err)
	}
}

// TestGitPackedTidyWaitsForTheLock. go-git rewrites packed-refs holding a lock
// on it; a tidy that ignored the lock could replace that rewrite with a copy
// read before it, bringing a removed reference back.
func TestGitPackedTidyWaitsForTheLock(t *testing.T) {
	directory := t.TempDir()
	file := filepath.Join(directory, "packed-refs")
	a := strings.Repeat("a", 40)
	if err := os.WriteFile(file, []byte(a+" refs/tags/1.0\n^"+a+"\n^"+a+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	held, err := osfs.New(directory).OpenFile("packed-refs", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := held.Lock(); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- git_packed_tidy(directory) }()
	select {
	case err := <-done:
		t.Fatalf("the tidy ran while another writer held the packed-refs lock (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	held.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("git_packed_tidy: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the tidy did not finish once the lock was released")
	}
	if data, _ := os.ReadFile(file); string(data) != a+" refs/tags/1.0\n^"+a+"\n" {
		t.Errorf("packed-refs after the tidy: %q", data)
	}
}

// push_noise answers bytes that do not compress, so a pack of them is as large
// as they are.
func push_noise(t *testing.T, size int) []byte {
	t.Helper()
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	return data
}

// push_route sends a push of one new blob on a new branch through the
// receive-pack route, the budget measured as the route measures it, and
// answers the branch's status, or the route's refusal.
func push_route(t *testing.T, user *User, repo string, branch string, body []byte) string {
	t.Helper()
	hash, pack := push_blob(t, body)
	name := plumbing.NewBranchReferenceName(branch)
	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = []*packp.Command{{Name: name, Old: plumbing.ZeroHash, New: hash}}
	request.Packfile = io.NopCloser(bytes.NewReader(pack))
	var encoded bytes.Buffer
	if err := request.Encode(&encoded); err != nil {
		t.Fatalf("encode push: %v", err)
	}
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/git-receive-pack", &encoded)
	git_service_rpc(context, git_repo_path(user, test_app, repo), "git-receive-pack", user, user)
	report := packp.NewReportStatus()
	if err := report.Decode(bytes.NewReader(recorder.Body.Bytes())); err != nil {
		return "refused: " + recorder.Body.String()
	}
	for _, status := range report.CommandStatuses {
		if status.ReferenceName == name {
			return status.Status
		}
	}
	return "refused: " + report.UnpackStatus
}

// push_window sets an account up with room for one push of size bytes and
// not two, and answers its user.
func push_window(t *testing.T, repo string, size int) *User {
	t.Helper()
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, repo); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	used, err := dir_size(user_storage_dir(user))
	if err != nil {
		t.Fatal(err)
	}
	previous := file_maximum_storage
	file_maximum_storage = used + int64(size)*3/2
	t.Cleanup(func() { file_maximum_storage = previous })
	return user
}

// TestPushSeesTheEarlierPushInItsWindow. The owner's storage is walked at
// most once a minute, and a push measures its room from that figure. Before
// the figure, each push walked the storage and saw what the last one stored;
// the figure must carry it, or every push inside the minute is handed the
// same room and an account fills its quota once per push.
func TestPushSeesTheEarlierPushInItsWindow(t *testing.T) {
	size := 64 << 10
	user := push_window(t, "window", size)
	if status := push_route(t, user, "window", "first", push_noise(t, size)); status != "ok" {
		t.Fatalf("setup: the first push, which fits, was answered %q", status)
	}
	if status := push_route(t, user, "window", "second", push_noise(t, size)); status == "ok" {
		t.Error("THE POINT: a second push inside the window passed on the room the first had filled")
	}
	if used, _ := dir_size(user_storage_dir(user)); used > file_maximum_storage {
		t.Errorf("THE POINT: the account stores %d bytes, past its quota of %d", used, file_maximum_storage)
	}
}

// TestPushWaitingBehindAnotherSeesItsBytes. A push's room is measured before
// it takes the owner's push lock, so a push that waited there behind another
// carries a measurement from before the other stored. It measures again
// under the lock.
func TestPushWaitingBehindAnotherSeesItsBytes(t *testing.T) {
	size := 64 << 10
	user := push_window(t, "behind", size)
	if status := push_route(t, user, "behind", "first", push_noise(t, size)); status != "ok" {
		t.Fatalf("setup: the first push, which fits, was answered %q", status)
	}
	// push_report hands the route a budget of a megabyte: the room measured
	// before the first push stored.
	hash, pack := push_blob(t, push_noise(t, size))
	name := plumbing.NewBranchReferenceName("second")
	report := push_report(t, user, "behind", pack, &packp.Command{Name: name, Old: plumbing.ZeroHash, New: hash})
	for _, status := range report.CommandStatuses {
		if status.ReferenceName == name && status.Status == "ok" {
			t.Error("THE POINT: a push measured before the lock passed on room the push ahead of it had filled")
		}
	}
}

// TestPushStoredCountsInTheFigure. What a push stores - a pack kept as it
// came, replacing an index a stopped push left, or objects promoted one by
// one - counts in the storage figure as a walk would count it.
func TestPushStoredCountsInTheFigure(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "counted"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "counted")
	compare := func(what string) {
		t.Helper()
		walked, err := dir_size(user_storage_dir(user))
		if err != nil {
			t.Fatal(err)
		}
		found, _ := storage_figures.Load(user.UID)
		figure := found.(*storage_figure)
		figure.lock.Lock()
		used := figure.used
		figure.lock.Unlock()
		if used != walked {
			t.Errorf("THE POINT: after %s the figure is %d bytes and a walk finds %d", what, used, walked)
		}
	}

	// A kept pack, over the index a push of the same pack left when it stopped.
	staging := t.TempDir()
	_, pack := push_blob(t, push_noise(t, 20000))
	index, err := git_receive(store_spool(t, staging, pack), staging, path, 0)
	if err != nil || index == nil {
		t.Fatalf("setup: git_receive kept nothing: %v", err)
	}
	stale := filepath.Join(path, "objects", "pack", "pack-"+plumbing.Hash(index.PackfileChecksum).String()+".idx")
	if err := os.MkdirAll(filepath.Dir(stale), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, make([]byte, 3000), 0444); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Minute)
	if err := os.Chtimes(stale, past, past); err != nil {
		t.Fatal(err)
	}
	if _, err := user_storage_remaining(user); err != nil {
		t.Fatal(err)
	}
	if err := git_store(staging, path, index); err != nil {
		t.Fatalf("git_store: %v", err)
	}
	compare("a kept pack")

	// Objects promoted one by one.
	staging = t.TempDir()
	loose := filesystem.NewStorage(osfs.New(staging), cache.NewObjectLRUDefault())
	for i := range 3 {
		store_blob(t, loose, push_noise(t, 5000+i))
	}
	if err := git_store(staging, path, nil); err != nil {
		t.Fatalf("git_store: %v", err)
	}
	compare("promoted objects")
}

// push_walking reads a push's body and, once most of it has been read and
// staged, runs walk: a walk of the owner's storage made by another request
// while the push is under way.
type push_walking struct {
	reader io.Reader
	at     int
	read   int
	walk   func()
}

func (p *push_walking) Read(data []byte) (int, error) {
	if p.walk != nil && p.read >= p.at {
		p.walk()
		p.walk = nil
	}
	n, err := p.reader.Read(data)
	p.read += n
	return n, err
}

// TestPushStagedDuringAWalkCountedOnce. A push is staged beside the
// repository, inside the owner's storage, where a walk made while it runs
// counts it; the pack is counted again when it lands. The figure must not keep
// both: the owner would be refused room they have until the figure expired.
func TestPushStagedDuringAWalkCountedOnce(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "staged"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	if _, err := user_storage_remaining(user); err != nil {
		t.Fatal(err)
	}
	hash, pack := push_blob(t, push_noise(t, 256<<10))
	name := plumbing.NewBranchReferenceName("staged")
	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = []*packp.Command{{Name: name, Old: plumbing.ZeroHash, New: hash}}
	request.Packfile = io.NopCloser(bytes.NewReader(pack))
	var encoded bytes.Buffer
	if err := request.Encode(&encoded); err != nil {
		t.Fatalf("encode push: %v", err)
	}
	walked := false
	body := &push_walking{reader: &encoded, at: encoded.Len() * 3 / 4, walk: func() {
		found, _ := storage_figures.Load(user.UID)
		figure := found.(*storage_figure)
		figure.lock.Lock()
		figure.measured = figure.measured.Add(-storage_lifetime)
		figure.lock.Unlock()
		if _, err := user_storage_remaining(user); err != nil {
			t.Error(err)
		}
		walked = true
	}}
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/git-receive-pack", body)
	git_service_rpc(context, git_repo_path(user, test_app, "staged"), "git-receive-pack", user, user)
	report := packp.NewReportStatus()
	if err := report.Decode(bytes.NewReader(recorder.Body.Bytes())); err != nil || len(report.CommandStatuses) != 1 || report.CommandStatuses[0].Status != "ok" {
		t.Fatalf("setup: the push was not stored: %v %q", err, recorder.Body.String())
	}
	if !walked {
		t.Fatal("setup: no walk ran while the push was staged")
	}

	if _, err := user_storage_remaining(user); err != nil {
		t.Fatal(err)
	}
	walk, err := dir_size(user_storage_dir(user))
	if err != nil {
		t.Fatal(err)
	}
	found, _ := storage_figures.Load(user.UID)
	figure := found.(*storage_figure)
	figure.lock.Lock()
	used := figure.used
	figure.lock.Unlock()
	if used != walk {
		t.Errorf("THE POINT: after a push a walk ran beside, the figure is %d bytes and a walk finds %d", used, walk)
	}
}

// push_encode stores obj in store and answers its hash.
func push_encode(t *testing.T, store *memory.Storage, obj interface {
	Encode(plumbing.EncodedObject) error
}) plumbing.Hash {
	t.Helper()
	encoded := store.NewEncodedObject()
	if err := obj.Encode(encoded); err != nil {
		t.Fatalf("encode: %v", err)
	}
	hash, err := store.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	return hash
}

// push_raw_tree is a tree's entries encoded in the order given, as a client
// may send them: go-git's own encoder refuses entries out of its order.
type push_raw_tree []object.TreeEntry

func (entries push_raw_tree) Encode(encoded plumbing.EncodedObject) error {
	encoded.SetType(plumbing.TreeObject)
	writer, err := encoded.Writer()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		fmt.Fprintf(writer, "%o %s\x00", entry.Mode, entry.Name)
		writer.Write(entry.Hash[:])
	}
	return writer.Close()
}

// TestPushRefusesAPackMissingAnObject. A push was checked only for its new
// tip, so a pack carrying a commit and its tree but not a blob the tree names
// was answered ok: every later clone failed on the gap, and so did every
// repack. What each new tip reaches must be held before it is stored or a
// reference moves onto it, as git's receive-pack checks - on every path a
// push is stored by, and for each command on its own.
func TestPushRefusesAPackMissingAnObject(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "gap"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	store := memory.NewStorage()
	blob := func(body string) plumbing.Hash {
		encoded := store.NewEncodedObject()
		encoded.SetType(plumbing.BlobObject)
		writer, _ := encoded.Writer()
		writer.Write([]byte(body))
		writer.Close()
		hash, err := store.SetEncodedObject(encoded)
		if err != nil {
			t.Fatalf("store blob: %v", err)
		}
		return hash
	}
	signature := object.Signature{Name: "Pusher", Email: "pusher@example.com", When: time.Unix(1700000000, 0)}
	commit := func(message string, content plumbing.Hash) (plumbing.Hash, plumbing.Hash) {
		tree := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "a.txt", Mode: filemode.Regular, Hash: content}}})
		return push_encode(t, store, &object.Commit{Author: signature, Committer: signature, Message: message, TreeHash: tree}), tree
	}
	pack := func(hashes ...plumbing.Hash) []byte {
		var out bytes.Buffer
		if _, err := packfile.NewEncoder(&out, store, false).Encode(hashes, 0); err != nil {
			t.Fatalf("encode pack: %v", err)
		}
		return out.Bytes()
	}
	missing := blob("missing")
	gap, gap_tree := commit("gap", missing)
	kept := blob("kept")
	whole, whole_tree := commit("whole", kept)
	main := plumbing.NewBranchReferenceName("main")
	side := plumbing.NewBranchReferenceName("side")
	loose := plumbing.NewBranchReferenceName("loose")
	later := plumbing.NewBranchReferenceName("later")

	status := push_send_pack(t, user, "gap", pack(gap, gap_tree), &packp.Command{Name: main, Old: plumbing.ZeroHash, New: gap})
	if status[main.String()] != "missing necessary objects" {
		t.Errorf("THE POINT: a pack missing the blob its tree names was answered %q, want a refusal", status[main.String()])
	}
	if _, err := push_store(t, user, "gap").Reference(main); err == nil {
		t.Error("THE POINT: the branch was created on a commit whose tree the repository cannot read whole")
	}
	if push_store(t, user, "gap").HasEncodedObject(gap) == nil {
		t.Error("THE POINT: a refused push stored its objects, where a later push could name them")
	}

	// A push of no objects naming the commit refused above: what it reaches
	// is no more whole for having been pushed before.
	status = push_send(t, user, "gap", &packp.Command{Name: later, Old: plumbing.ZeroHash, New: gap})
	if status[later.String()] == "ok" {
		t.Error("THE POINT: a later push created a branch on the commit a refused push carried")
	}

	// A byte past the pack's checksum keeps it from being kept as it came,
	// so its objects are stored one by one: checked the same.
	status = push_send_pack(t, user, "gap", append(pack(gap, gap_tree), 0), &packp.Command{Name: loose, Old: plumbing.ZeroHash, New: gap})
	if status[loose.String()] != "missing necessary objects" {
		t.Errorf("THE POINT: a pack stored object by object missing a blob was answered %q, want a refusal", status[loose.String()])
	}

	// Each command on its own: the whole one goes ahead beside the refused one.
	status = push_send_pack(t, user, "gap", pack(gap, gap_tree, whole, whole_tree, kept),
		&packp.Command{Name: main, Old: plumbing.ZeroHash, New: gap},
		&packp.Command{Name: side, Old: plumbing.ZeroHash, New: whole})
	if status[main.String()] != "missing necessary objects" || status[side.String()] != "ok" {
		t.Errorf("THE POINT: a push of one whole branch and one with a gap was answered %q and %q, want the gap alone refused", status[side.String()], status[main.String()])
	}

	// The push above stored what it carried for the command it refused, and
	// no reference reaches it: held is not whole.
	status = push_send(t, user, "gap", &packp.Command{Name: later, Old: plumbing.ZeroHash, New: gap})
	if status[later.String()] == "ok" {
		t.Error("THE POINT: a later push created a branch on the commit a partly refused push stored")
	}

	status = push_send_pack(t, user, "gap", pack(gap, gap_tree, missing), &packp.Command{Name: main, Old: plumbing.ZeroHash, New: gap})
	if status[main.String()] != "ok" {
		t.Errorf("CONTROL: the whole pack was answered %q, want ok", status[main.String()])
	}
}

// TestPushTrustsOnlyWhatReferencesReach. The connectivity walk ended at any
// object the repository held, but a push stores objects no command names,
// so a commit with a gap could be stored beside a whole branch and a later
// push could put a branch on it. Only what the references reach is whole, as
// in git's rev-list --not --all; a tag's target is what it is, whatever type
// the tag declares; and a push building on a branch is still answered ok.
func TestPushTrustsOnlyWhatReferencesReach(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "trust"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	store := memory.NewStorage()
	blob := func(body string) plumbing.Hash {
		encoded := store.NewEncodedObject()
		encoded.SetType(plumbing.BlobObject)
		writer, _ := encoded.Writer()
		writer.Write([]byte(body))
		writer.Close()
		hash, err := store.SetEncodedObject(encoded)
		if err != nil {
			t.Fatalf("store blob: %v", err)
		}
		return hash
	}
	signature := object.Signature{Name: "Pusher", Email: "pusher@example.com", When: time.Unix(1700000000, 0)}
	commit := func(message string, content plumbing.Hash, parents ...plumbing.Hash) (plumbing.Hash, plumbing.Hash) {
		inner := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "b.txt", Mode: filemode.Regular, Hash: blob("shared")}}})
		tree := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{
			{Name: "a.txt", Mode: filemode.Regular, Hash: content},
			{Name: "d", Mode: filemode.Dir, Hash: inner},
		}})
		signature.When = signature.When.Add(time.Minute)
		return push_encode(t, store, &object.Commit{Author: signature, Committer: signature, Message: message, TreeHash: tree, ParentHashes: parents}), tree
	}
	pack := func(hashes ...plumbing.Hash) []byte {
		var out bytes.Buffer
		if _, err := packfile.NewEncoder(&out, store, false).Encode(hashes, 0); err != nil {
			t.Fatalf("encode pack: %v", err)
		}
		return out.Bytes()
	}
	inner := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "b.txt", Mode: filemode.Regular, Hash: blob("shared")}}})
	shared := blob("shared")
	missing := blob("missing")
	gap, gap_tree := commit("gap", missing)
	kept := blob("kept")
	whole, whole_tree := commit("whole", kept)
	main := plumbing.NewBranchReferenceName("main")
	evil := plumbing.NewBranchReferenceName("evil")
	tagged := plumbing.NewTagReferenceName("mislabelled")

	// A whole branch, carrying beside it a commit no command names whose blob
	// is missing.
	status := push_send_pack(t, user, "trust", pack(whole, whole_tree, inner, shared, kept, gap, gap_tree),
		&packp.Command{Name: main, Old: plumbing.ZeroHash, New: whole})
	if status[main.String()] != "ok" {
		t.Fatalf("CONTROL: the whole branch was answered %q, want ok", status[main.String()])
	}
	status = push_send(t, user, "trust", &packp.Command{Name: evil, Old: plumbing.ZeroHash, New: gap})
	if status[evil.String()] == "ok" {
		t.Error("THE POINT: a push of no objects put a branch on a stored commit no reference reached, whose blob is missing")
	}

	// A tag that calls the commit under it a blob.
	tag := push_encode(t, store, &object.Tag{Name: "mislabelled", Tagger: signature, Message: "m", TargetType: plumbing.BlobObject, Target: gap})
	status = push_send_pack(t, user, "trust", pack(tag, gap, gap_tree), &packp.Command{Name: tagged, Old: plumbing.ZeroHash, New: tag})
	if status[tagged.String()] == "ok" {
		t.Error("THE POINT: a tag declaring its target a blob carried a commit whose blob is missing past the walk")
	}

	// Building on the branch: the new commit's tree shares a subtree with its
	// parent's, which the references reach, and a branch on a commit they
	// reach needs no objects at all.
	next, next_tree := commit("next", blob("next"), whole)
	status = push_send_pack(t, user, "trust", pack(next, next_tree, blob("next")), &packp.Command{Name: main, Old: whole, New: next})
	if status[main.String()] != "ok" {
		t.Errorf("CONTROL: a commit building on the branch was answered %q, want ok", status[main.String()])
	}
	again := plumbing.NewBranchReferenceName("again")
	status = push_send(t, user, "trust", &packp.Command{Name: again, Old: plumbing.ZeroHash, New: whole})
	if status[again.String()] != "ok" {
		t.Errorf("CONTROL: a branch on a commit the references reach was answered %q, want ok", status[again.String()])
	}
}

// TestPushRefusesAFunnyReference: a push names references under refs/ alone,
// and well-formed, as git's receive-pack requires. Anything else is a file
// beside the repository's own, and CONFIG is the repository's config on a
// case-insensitive filesystem. A name one level under refs/ may only be
// deleted.
func TestPushRefusesAFunnyReference(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "funny"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "funny")
	hash := push_object(t, user, "funny", []byte("funny"))
	path := git_repo_path(user, test_app, "funny")
	config, err := os.ReadFile(filepath.Join(path, "config"))
	if err != nil {
		t.Fatalf("read config: %v", err)
	}

	// Names beginning as a lock file does, which are not one.
	fine := []plumbing.ReferenceName{"refs/heads/fine", "refs/heads/locked.lockx"}
	// main.LOCK is main's lock file on a case-insensitive filesystem, as are
	// the names it reads as main.lock once their trailing dot or ignorable
	// code point goes.
	funny := []plumbing.ReferenceName{"CONFIG", "info/refs", "refs/funny", "refs/heads/a..b", "refs/heads/main.LOCK", "refs/heads/x.lock./y", plumbing.ReferenceName("refs/heads/main.lo" + string(rune(0x200c)) + "ck")}
	var commands []*packp.Command
	for _, name := range append(append([]plumbing.ReferenceName{}, fine...), funny...) {
		commands = append(commands, &packp.Command{Name: name, Old: plumbing.ZeroHash, New: hash})
	}
	status := push_send(t, user, "funny", commands...)
	for _, name := range fine {
		if status[name.String()] != "ok" {
			t.Fatalf("CONTROL: a well-formed branch beside them, %s, was answered %q, want ok", name, status[name.String()])
		}
	}
	for _, name := range funny {
		if status[name.String()] != "funny refname" {
			t.Errorf("THE POINT: creating %s was answered %q, want funny refname", name, status[name.String()])
		}
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatalf("read the repository: %v", err)
	}
	for _, entry := range entries {
		if entry.Name() == "CONFIG" {
			t.Error("THE POINT: the push wrote a file called CONFIG beside the repository's config")
		}
	}
	if after, _ := os.ReadFile(filepath.Join(path, "config")); !bytes.Equal(after, config) {
		t.Errorf("the push changed the repository's config:\n%s", after)
	}

	// As git allows, a one-level name is deleted, here one not present.
	status = push_send_pack(t, user, "funny", nil, &packp.Command{Name: "refs/funny", Old: hash, New: plumbing.ZeroHash})
	if status["refs/funny"] != "reference does not exist" {
		t.Errorf("deleting refs/funny was answered %q, want reference does not exist", status["refs/funny"])
	}
}

// git_names_windows_set stands in for the system the server runs on for the
// rest of the test.
func git_names_windows_set(t *testing.T, windows bool) {
	held := git_names_windows
	git_names_windows = windows
	t.Cleanup(func() { git_names_windows = held })
}

// TestPushRefusesADeviceNameOnWindowsAlone: on Windows a file named for a
// device, with any extension, is the device, so a new reference may not be
// called one there; elsewhere it is a name like any other, as GitHub has it.
func TestPushRefusesADeviceNameOnWindowsAlone(t *testing.T) {
	devices := []plumbing.ReferenceName{"refs/heads/CON", "refs/tags/v1/nul.txt", "refs/heads/Com1.tar.gz", "refs/heads/aux./x", "refs/heads/lpt9", "refs/heads/team/Prn"}
	fine := []plumbing.ReferenceName{"refs/heads/console", "refs/heads/com10", "refs/heads/nullable"}
	for _, system := range []struct {
		name    string
		windows bool
	}{{"windows", true}, {"elsewhere", false}} {
		windows := system.windows
		t.Run(system.name, func(t *testing.T) {
			git_names_windows_set(t, windows)
			user, _ := create_git_test_env(t)
			if err := git_init(user, test_app, "devices"); err != nil {
				t.Fatalf("git_init: %v", err)
			}
			push_default(t, user, "devices")
			hash := push_object(t, user, "devices", []byte("devices"))
			var commands []*packp.Command
			for _, name := range append(append([]plumbing.ReferenceName{}, fine...), devices...) {
				commands = append(commands, &packp.Command{Name: name, Old: plumbing.ZeroHash, New: hash})
			}
			status := push_send(t, user, "devices", commands...)
			for _, name := range fine {
				if status[name.String()] != "ok" {
					t.Errorf("CONTROL: %s, named as a device begins, was answered %q, want ok", name, status[name.String()])
				}
			}
			want := "ok"
			if windows {
				want = "funny refname"
			}
			for _, name := range devices {
				if status[name.String()] != want {
					t.Errorf("THE POINT: creating %s was answered %q, want %q", name, status[name.String()], want)
				}
			}
		})
	}
}

// TestGitNamesAsciiFoldsAsTheWholeFold: a component in ASCII alone takes the
// short way (git_names_component), which must answer what the whole fold
// (git_names_unicode) does: every string of up to two ASCII bytes, and longer
// ones with what the fold strips.
func TestGitNamesAsciiFoldsAsTheWholeFold(t *testing.T) {
	names := []string{"", "Main.LOCK", "v1. ", "v1.. .", "Release-2.0_RC", "a b.", "...", "~^:?*[\\"}
	for first := 0; first < 0x80; first++ {
		names = append(names, string(rune(first)))
		for second := 0; second < 0x80; second++ {
			names = append(names, string([]byte{byte(first), byte(second)}))
		}
	}
	for _, name := range names {
		if short, whole := git_names_component(name), git_names_unicode(name); short != whole {
			t.Errorf("THE POINT: %q folds to %q the short way and %q the whole way", name, short, whole)
		}
	}
	if git_names_component("Ab") != "ab" || git_names_component("Aſ") != "as" {
		t.Error("CONTROL: the fold is not lowering at all")
	}
}

// TestPushRefusesACreateTakingAnotherReferencesPlace: a create whose name
// differs from a reference's only in case is that reference's file on a
// case-insensitive filesystem, where a collaborator's loose tag then stands in
// for the owner's packed one and is theirs; and a reference whose name is a
// folder of another's cannot be stored beside it, here or by a client fetching
// both. Each is refused as git refuses it, whether the other is packed, is
// loose or comes in the same push, and a name the push frees goes.
func TestPushRefusesACreateTakingAnotherReferencesPlace(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "taken"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	push_default(t, user, "taken")
	first := push_object(t, user, "taken", []byte("first"))
	second := push_object(t, user, "taken", []byte("second"))
	path := git_repo_path(user, test_app, "taken")
	// The owner's tags as git_tags_pack leaves them: packed, no loose file.
	packed := "# pack-refs with: peeled fully-peeled sorted \n" +
		first.String() + " refs/tags/café\n" +
		first.String() + " refs/tags/fix\n" +
		first.String() + " refs/tags/release\n" +
		first.String() + " refs/tags/v1.0\n" +
		first.String() + " refs/tags/w/x\n" +
		first.String() + " refs/tags/ασ\n"
	if err := os.WriteFile(filepath.Join(path, "packed-refs"), []byte(packed), 0644); err != nil {
		t.Fatalf("write packed-refs: %v", err)
	}
	loose := plumbing.NewBranchReferenceName("topic")
	if status := push_send(t, user, "taken", &packp.Command{Name: loose, Old: plumbing.ZeroHash, New: first}); status[loose.String()] != "ok" {
		t.Fatalf("CONTROL: the owner's branch was answered %q, want ok", status[loose.String()])
	}
	writers_mode(t, user, "taken", git_writers_creator)
	alice := &User{UID: "u2", Identity: &Entity{ID: writers_alice}}

	for _, test := range []struct {
		name  plumbing.ReferenceName
		other string
	}{
		{"refs/tags/V1.0", "refs/tags/v1.0"},
		{"refs/tags/café", "refs/tags/café"},
		{"refs/tags/v1.0/x", "refs/tags/v1.0"},
		{"refs/tags/V1.0/x", "refs/tags/v1.0"},
		{"refs/tags/w", "refs/tags/w/x"},
		{"refs/heads/Topic", "refs/heads/topic"},
		{"refs/heads/topic/x", "refs/heads/topic"},
		// Unicode's case folding: a final sigma, a long s and a ligature.
		{"refs/tags/ας", "refs/tags/ασ"},
		{"refs/tags/releaſe", "refs/tags/release"},
		{"refs/tags/ﬁx", "refs/tags/fix"},
		// NTFS compares by upper case: dotless i is I.
		{"refs/tags/fıx", "refs/tags/fix"},
		// HFS+ skips a zero-width non-joiner.
		{plumbing.ReferenceName("refs/tags/v1.0" + string(rune(0x200c))), "refs/tags/v1.0"},
		// Windows drops a component's trailing dots.
		{"refs/tags/w./x", "refs/tags/w/x"},
		{"refs/tags/v1.0./x", "refs/tags/v1.0"},
	} {
		want := "'" + test.other + "' exists; cannot create '" + test.name.String() + "'"
		status := writers_statuses(push_report_by(t, user, alice, "taken", push_pack(t), &packp.Command{Name: test.name, Old: plumbing.ZeroHash, New: second}))
		if status[test.name.String()] != want {
			t.Errorf("THE POINT: a collaborator's create of %s was answered %q, want %q", test.name, status[test.name.String()], want)
		}
		if creator := writers_creator(t, user, "taken", test.name); creator != "" {
			t.Errorf("the refused create of %s recorded %q as its creator", test.name, creator)
		}
	}
	reference, err := push_store(t, user, "taken").Reference(plumbing.NewTagReferenceName("v1.0"))
	if err != nil || reference.Hash() != first {
		t.Errorf("the owner's packed tag after the refused creates: %v %v", reference, err)
	}

	// Beside the owner's references, a name in another case's folder goes.
	beside := plumbing.ReferenceName("refs/tags/W/y")
	if status := writers_statuses(push_report_by(t, user, alice, "taken", push_pack(t), &packp.Command{Name: beside, Old: plumbing.ZeroHash, New: second})); status[beside.String()] != "ok" {
		t.Errorf("CONTROL: a collaborator's create of %s was answered %q, want ok", beside, status[beside.String()])
	}

	// The push's own creates count.
	status := push_send(t, user, "taken",
		&packp.Command{Name: "refs/tags/a", Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: "refs/tags/a/b", Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: "refs/tags/B", Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: "refs/tags/b", Old: plumbing.ZeroHash, New: first})
	if status["refs/tags/a"] != "ok" || status["refs/tags/B"] != "ok" {
		t.Fatalf("CONTROL: the push's first creates were answered %q", status)
	}
	if want := "'refs/tags/a' exists; cannot create 'refs/tags/a/b'"; status["refs/tags/a/b"] != want {
		t.Errorf("THE POINT: a create under a reference the same push made was answered %q, want %q", status["refs/tags/a/b"], want)
	}
	if want := "'refs/tags/B' exists; cannot create 'refs/tags/b'"; status["refs/tags/b"] != want {
		t.Errorf("THE POINT: a create differing in case from one the same push made was answered %q, want %q", status["refs/tags/b"], want)
	}

	// And its deletes free a name, the delete coming after a create.
	status = push_send(t, user, "taken",
		&packp.Command{Name: "refs/tags/c", Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: "refs/tags/v1.0", Old: first, New: plumbing.ZeroHash},
		&packp.Command{Name: "refs/tags/v1.0/x", Old: plumbing.ZeroHash, New: first})
	for _, name := range []string{"refs/tags/c", "refs/tags/v1.0", "refs/tags/v1.0/x"} {
		if status[name] != "ok" {
			t.Errorf("THE POINT: %s in a push freeing refs/tags/v1.0 was answered %q, want ok", name, status[name])
		}
	}
}

// TestPushRefusesATreeGitRefuses. A pushed tree was checked for what it
// reaches and never for what it says: an entry named "..", ".git" or "a/b",
// twice, or of a mode git does not know went in, to be served in archives and
// to clients as it was. Such a tree, anywhere under the new tip, refuses the
// command, as git's fsck refuses it.
func TestPushRefusesATreeGitRefuses(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "entries"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	store := memory.NewStorage()
	encoded := store.NewEncodedObject()
	encoded.SetType(plumbing.BlobObject)
	writer, _ := encoded.Writer()
	writer.Write([]byte("content"))
	writer.Close()
	content, err := store.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store blob: %v", err)
	}
	signature := object.Signature{Name: "Pusher", Email: "pusher@example.com", When: time.Unix(1700000000, 0)}
	file := func(name string) object.TreeEntry {
		return object.TreeEntry{Name: name, Mode: filemode.Regular, Hash: content}
	}
	push := func(branch string, nested bool, entries ...object.TreeEntry) string {
		t.Helper()
		tree := push_encode(t, store, push_raw_tree(entries))
		hashes := []plumbing.Hash{content, tree}
		for _, entry := range entries {
			if entry.Mode == filemode.Dir {
				hashes = append(hashes, entry.Hash)
			}
		}
		if nested {
			tree = push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "inner", Mode: filemode.Dir, Hash: tree}}})
			hashes = append(hashes, tree)
		}
		commit := push_encode(t, store, &object.Commit{Author: signature, Committer: signature, Message: branch, TreeHash: tree})
		var out bytes.Buffer
		if _, err := packfile.NewEncoder(&out, store, false).Encode(append(hashes, commit), 0); err != nil {
			t.Fatalf("encode pack: %v", err)
		}
		name := plumbing.NewBranchReferenceName(branch)
		return push_send_pack(t, user, "entries", out.Bytes(), &packp.Command{Name: name, Old: plumbing.ZeroHash, New: commit})[name.String()]
	}

	if got := push("main", false, file("a.txt")); got != "ok" {
		t.Fatalf("CONTROL: a tree of one ordinary file was answered %q", got)
	}
	cases := map[string][]object.TreeEntry{
		"dot dot":      {file("..")},
		"dot":          {file(".")},
		"empty":        {file("")},
		"slash":        {file("a/b")},
		"dot git":      {file(".git")},
		"case":         {file(".GIT")},
		"ntfs":         {file(".git. ")},
		"short":        {file("GIT~1")},
		"hfs":          {file(".g‌it")},
		"twice":        {file("a.txt"), file("a.txt")},
		"unknown mode": {{Name: "a.txt", Mode: filemode.FileMode(0100600), Hash: content}},
		// #97: git's fsck refuses entries out of its order, and a listing's
		// pages rely on it; a directory sorts as its name with "/" after it.
		"unsorted":           {file("b"), file("a")},
		"directory unsorted": {{Name: "a", Mode: filemode.Dir, Hash: push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{file("x")}})}, file("a.c")},
		"backslash dot dot":  {file(`..\x`)},
		"backslash dot git":  {file(`x\.git`)},
		"backslash only":     {file(`\`)},
		"ntfs stream":        {file(".git::$INDEX_ALLOCATION")},
	}
	for label, entries := range cases {
		if got := push("bad-"+strings.ReplaceAll(label, " ", "-"), false, entries...); got != "tree has an invalid entry" {
			t.Errorf("THE POINT: a tree with an entry that is %s was answered %q", label, got)
		}
	}
	if got := push("nested", true, file("..")); got != "tree has an invalid entry" {
		t.Errorf("THE POINT: a tree holding a directory with a \"..\" entry was answered %q", got)
	}
	if got := push("ordinary", true, file("b.txt"), object.TreeEntry{Name: "link", Mode: filemode.Symlink, Hash: content}); got != "ok" {
		t.Errorf("CONTROL: a nested tree of a file and a symlink was answered %q", got)
	}
	if got := push("backslash", false, file(`a\b`), file("é ü")); got != "ok" {
		t.Errorf("CONTROL: a tree of a name holding a backslash and one of letters and a space was answered %q", got)
	}
	// #98: git and its fsck take a name holding a control character, and
	// real histories hold them: the Finder's custom icon file is "Icon\r".
	if got := push("control", false, file("Icon\r"), file("a\x01b"), file("a\tb"), file("a\nb"), file("a\x7fb")); got != "ok" {
		t.Errorf("THE POINT: a tree of names holding control characters was answered %q", got)
	}
	if got := push("ordered", false, file("a.c"), object.TreeEntry{Name: "a", Mode: filemode.Dir, Hash: push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{file("x")}})}); got != "ok" {
		t.Errorf("CONTROL: a tree of a.c before the directory a, in git's order, was answered %q", got)
	}

	// #96: a tree an earlier push's pack held, which nothing it named
	// reached, is checked when a later push's commit names it without
	// carrying it.
	invalid := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{file("..")}})
	valid := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{file("c.txt")}})
	carrier := push_encode(t, store, &object.Commit{Author: signature, Committer: signature, Message: "carrier", TreeHash: valid})
	var out bytes.Buffer
	if _, err := packfile.NewEncoder(&out, store, false).Encode([]plumbing.Hash{content, valid, invalid, carrier}, 0); err != nil {
		t.Fatalf("encode pack: %v", err)
	}
	name := plumbing.NewBranchReferenceName("carrier")
	if got := push_send_pack(t, user, "entries", out.Bytes(), &packp.Command{Name: name, Old: plumbing.ZeroHash, New: carrier})[name.String()]; got != "ok" {
		t.Fatalf("CONTROL: the push carrying an unnamed tree was answered %q", got)
	}
	if push_store(t, user, "entries").HasEncodedObject(invalid) != nil {
		t.Fatal("CONTROL: the unnamed tree was not stored")
	}
	later := push_encode(t, store, &object.Commit{Author: signature, Committer: signature, Message: "later", TreeHash: invalid})
	out.Reset()
	if _, err := packfile.NewEncoder(&out, store, false).Encode([]plumbing.Hash{later}, 0); err != nil {
		t.Fatalf("encode pack: %v", err)
	}
	name = plumbing.NewBranchReferenceName("later")
	if got := push_send_pack(t, user, "entries", out.Bytes(), &packp.Command{Name: name, Old: plumbing.ZeroHash, New: later})[name.String()]; got != "tree has an invalid entry" {
		t.Errorf("THE POINT: a commit naming an invalid tree an earlier push left stored was answered %q", got)
	}
}

// TestArchiveWritesNoMemberOutsideItsFolder. A tree stored before pushes were
// checked may hold a ".." entry. The archive's walk refuses such an entry
// (go-git's tree walker checks each name), so no member lands outside the
// archive's folder.
func TestArchiveWritesNoMemberOutsideItsFolder(t *testing.T) {
	store := memory.NewStorage()
	encoded := store.NewEncodedObject()
	encoded.SetType(plumbing.BlobObject)
	writer, _ := encoded.Writer()
	writer.Write([]byte("planted"))
	writer.Close()
	content, err := store.SetEncodedObject(encoded)
	if err != nil {
		t.Fatalf("store blob: %v", err)
	}
	inner := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "..", Mode: filemode.Regular, Hash: content}}})
	root := push_encode(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "a.txt", Mode: filemode.Regular, Hash: content}, {Name: "dir", Mode: filemode.Dir, Hash: inner}}})
	tree, err := object.GetTree(store, root)
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	var archive bytes.Buffer
	git_archive_write_tar(&archive, store, tree, "project/", time.Unix(1700000000, 0))
	reader := tar.NewReader(&archive)
	for {
		header, err := reader.Next()
		if err != nil {
			break
		}
		for _, part := range strings.Split(header.Name, "/") {
			if part == ".." {
				t.Errorf("THE POINT: the archive holds the member %q", header.Name)
			}
		}
	}
}

// TestPushSettlesHeadOnTheDefaultBranch. A first push without main pointed
// HEAD at the first branch listed, alphabetically: `git push --all` of
// bugfix-1, develop and master made bugfix-1 the default branch that every
// clone checks out. master is taken, then the push's own first branch.
func TestPushSettlesHeadOnTheDefaultBranch(t *testing.T) {
	user, _ := create_git_test_env(t)
	head := func(repo string) string {
		t.Helper()
		reference, err := push_store(t, user, repo).Reference(plumbing.HEAD)
		if err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		return reference.Target().String()
	}
	create := func(repo string, names ...string) {
		t.Helper()
		if err := git_init(user, test_app, repo); err != nil {
			t.Fatalf("git_init: %v", err)
		}
		hash := push_object(t, user, repo, []byte("content of "+repo))
		var commands []*packp.Command
		for _, name := range names {
			commands = append(commands, &packp.Command{Name: plumbing.NewBranchReferenceName(name), Old: plumbing.ZeroHash, New: hash})
		}
		push_send(t, user, repo, commands...)
	}

	create("all", "bugfix-1", "develop", "master")
	if got := head("all"); got != "refs/heads/master" {
		t.Errorf("THE POINT: a push of bugfix-1, develop and master settled HEAD on %s, want master", got)
	}
	create("topics", "develop", "bugfix-1")
	if got := head("topics"); got != "refs/heads/develop" {
		t.Errorf("THE POINT: a push of develop then bugfix-1 settled HEAD on %s, want the push's first branch", got)
	}
	create("both", "develop", "main")
	if got := head("both"); got != "refs/heads/main" {
		t.Errorf("a push carrying main settled HEAD on %s, want main", got)
	}
}

// push_delta_size writes a delta's size as git does: seven bits a byte, the
// low bits first.
func push_delta_size(size uint64) []byte {
	var out []byte
	for size >= 0x80 {
		out = append(out, byte(size&0x7f)|0x80)
		size >>= 7
	}
	return append(out, byte(size))
}

// push_delta_pack builds a pack of a blob holding base and an offset delta
// against it whose content is delta, sizes and instructions as given.
func push_delta_pack(t *testing.T, base, delta []byte) []byte {
	t.Helper()
	var pack bytes.Buffer
	pack.Write([]byte{'P', 'A', 'C', 'K', 0, 0, 0, 2, 0, 0, 0, 2})
	compress := func(data []byte) {
		writer := zlib.NewWriter(&pack)
		writer.Write(data)
		writer.Close()
	}
	first := pack.Len()
	git_pack_entry(&pack, plumbing.BlobObject, int64(len(base)))
	compress(base)
	second := pack.Len()
	git_pack_entry(&pack, plumbing.OFSDeltaObject, int64(len(delta)))
	// The distance back to the base, as git writes it: big-endian, each
	// continued byte one less than its value.
	offset := uint64(second - first)
	encoded := []byte{byte(offset & 0x7f)}
	for offset >>= 7; offset > 0; offset >>= 7 {
		offset--
		encoded = append([]byte{byte(offset&0x7f) | 0x80}, encoded...)
	}
	pack.Write(encoded)
	compress(delta)
	sum := sha1.Sum(pack.Bytes())
	return append(pack.Bytes(), sum[:]...)
}

// TestPushRefusesAWholeObjectTooLargeToHold is #87: go-git's parse holds each
// pushed object whole, about three times over, so a blob of zeros a few
// megabytes on the wire could take gigabytes of the server's memory. An entry
// declaring 256 MiB is refused from its header.
func TestPushRefusesAWholeObjectTooLargeToHold(t *testing.T) {
	path, _ := repack_test_empty(t)
	staging := store_stage(t, path)
	_, err := git_receive(store_spool(t, staging, store_entry(256<<20)), staging, path, 1<<40)
	var refusal *git_refusal
	if !errors.As(err, &refusal) || !strings.Contains(err.Error(), "over the") {
		t.Errorf("THE POINT: an entry declaring 256 MiB gave %v, want a refusal from its header", err)
	}
}

// TestPushRefusesAPackOfTooManyEntries is #90: the parse keeps a record of
// every entry of a pushed pack, so the count its header declares is refused
// before any entry is read.
func TestPushRefusesAPackOfTooManyEntries(t *testing.T) {
	path, _ := repack_test_empty(t)
	var data bytes.Buffer
	data.WriteString("PACK")
	binary.Write(&data, binary.BigEndian, uint32(2))
	binary.Write(&data, binary.BigEndian, uint32(git_entries_maximum+1))
	sum := sha1.Sum(data.Bytes())
	data.Write(sum[:])
	staging := store_stage(t, path)
	_, err := git_index(store_spool(t, staging, data.Bytes()), path, git_meter{remaining: 1 << 40, metered: true})
	var refusal *git_refusal
	if !errors.As(err, &refusal) || !strings.Contains(err.Error(), "entries") {
		t.Errorf("THE POINT: a pack declaring %d entries gave %v, want a refusal", git_entries_maximum+1, err)
	}
}

// TestPushChargesEveryEntry is #90: an empty blob cost nothing on the meter,
// so a pack of millions of them, a few megabytes compressed, passed any
// account's room while its parse kept a record of each. Every entry is charged
// git_entry_cost as well as its size.
func TestPushChargesEveryEntry(t *testing.T) {
	path, _ := repack_test_empty(t)
	parts := make([]store_part, 100)
	for i := range parts {
		parts[i] = store_part{kind: plumbing.BlobObject, size: 0}
	}
	data := store_parts(parts...)
	index := func(remaining int64) error {
		t.Helper()
		staging := store_stage(t, path)
		_, err := git_index(store_spool(t, staging, data), path, git_meter{remaining: remaining, metered: true})
		return err
	}
	var refusal *git_refusal
	if err := index(100*git_entry_cost - 1); !errors.As(err, &refusal) {
		t.Errorf("THE POINT: 100 empty blobs against room for less than 100 entries gave %v, want a refusal", err)
	}
	if err := index(100 * git_entry_cost); errors.As(err, &refusal) {
		t.Errorf("CONTROL: 100 empty blobs against room for 100 entries were refused: %v", err)
	}
}

// push_reference_delta is a reference delta onto hash declaring a base of
// declared bytes, which makes one byte, "x", of none of it.
func push_reference_delta(hash plumbing.Hash, declared uint64) store_part {
	delta := append(append(push_delta_size(declared), push_delta_size(1)...), 0x01, 'x')
	return store_part{kind: plumbing.REFDeltaObject, size: int64(len(delta)), reference: hash, content: delta}
}

// TestPushRefusesADeltaOntoABaseOfAnotherSize is #91: the first pass bounded
// the base size a delta declares, never the size of the repository object it
// names, which both parses read whole before the delta failed to apply. A push
// of one reference delta of a few dozen bytes cost a large file's size in
// memory, twice over, every time. Refused before the base is read.
func TestPushRefusesADeltaOntoABaseOfAnotherSize(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "bases"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "bases")
	repo, err := git_open(user, test_app, "bases")
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	size := 16 << 20
	large := read_blob(t, repo, make([]byte, size))
	small := read_blob(t, repo, []byte("tiny"))
	git_close(repo.Storer)

	receive := func(data []byte) (uint64, error) {
		t.Helper()
		staging := store_stage(t, path)
		file := store_spool(t, staging, data)
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		_, err := git_receive(file, staging, path, 0)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc, err
	}
	var refusal *git_refusal
	allocated, err := receive(store_parts(push_reference_delta(large, 6)))
	if !errors.As(err, &refusal) || !strings.Contains(err.Error(), "repository holds") {
		t.Errorf("THE POINT: a delta declaring 6 bytes onto a %d byte blob gave %v, want a refusal", size, err)
	}
	if allocated > uint64(size/2) {
		t.Errorf("THE POINT: refusing a delta onto a %d byte blob allocated %d bytes: the base was read", size, allocated)
	}

	// The same delta in a pack with a fault that leaves it to be stored object
	// by object, whose parse reads the base whole as well: the base is checked
	// before any such fault is looked at. A pack the first pass cannot read
	// to its end, and a delta onto a base the repository cannot read, are
	// refused outright.
	delta := store_parts(push_reference_delta(large, 6))
	short := store_part{kind: plumbing.BlobObject, size: 100, content: []byte("hello\n")}
	whole := store_parts(push_reference_delta(large, 6), store_part{kind: plumbing.BlobObject, size: 6, content: []byte("hello\n")})
	// A base the repository holds as a file that cannot be read.
	broken := plumbing.NewHash("0123456789abcdef0123456789abcdef01234567")
	name := filepath.Join(path, "objects", broken.String()[:2], broken.String()[2:])
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("not an object"), 0444); err != nil {
		t.Fatal(err)
	}
	faults := []struct {
		name string
		data []byte
		want string
	}{
		{"beside an entry short of its size", store_parts(push_reference_delta(large, 6), short), "repository holds"},
		{"cut at its checksum", delta[:len(delta)-sha1.Size], "repository holds"},
		{"with bytes after its checksum", append(append([]byte{}, delta...), "trailing"...), "repository holds"},
		{"cut inside its last entry", whole[:len(whole)-sha1.Size-4], "cannot be read"},
		{"behind a header that is not a pack's", append([]byte("JUNK"), delta[4:]...), "cannot be read"},
		{"onto a base the repository cannot read", store_parts(push_reference_delta(broken, 6)), "repository cannot read"},
	}
	for _, fault := range faults {
		allocated, err := receive(fault.data)
		if !errors.As(err, &refusal) || !strings.Contains(err.Error(), fault.want) {
			t.Errorf("THE POINT: a delta declaring 6 bytes onto a %d byte blob, %s, gave %v, want a refusal", size, fault.name, err)
		}
		if allocated > uint64(size/2) {
			t.Errorf("THE POINT: a delta onto a %d byte blob, %s, allocated %d bytes: the base was read", size, fault.name, allocated)
		}
	}

	// A second delta naming the same base with another size than the first.
	_, err = receive(store_parts(push_reference_delta(small, 4), push_reference_delta(small, 3)))
	if !errors.As(err, &refusal) || !strings.Contains(err.Error(), "declaring it") {
		t.Errorf("THE POINT: two deltas declaring one base 4 and 3 bytes gave %v, want a refusal", err)
	}
}

// TestPushRefusesADeltaDeclaringAnEnormousObject. The first pass over a
// pushed pack charged whole objects and read nothing of a delta, and go-git's
// parse then built each delta's result in memory before saying its size: a
// pack of a few kilobytes of copy instructions made an object of tens of
// gigabytes and the server was killed. A delta's sizes are read in the first
// pass and the pack refused when they are over git_delta_maximum.
func TestPushRefusesADeltaDeclaringAnEnormousObject(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "deltas"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "deltas")
	base := []byte("sixteen bytes ok")
	// Copy the whole base from offset 0, then add one byte.
	copy_base := []byte{0x90, byte(len(base)), 0x01, '!'}
	index := func(declared uint64) error {
		delta := append(push_delta_size(uint64(len(base))), push_delta_size(declared)...)
		name := filepath.Join(t.TempDir(), git_push_pack)
		if err := os.WriteFile(name, push_delta_pack(t, base, append(delta, copy_base...)), 0644); err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(name, os.O_RDWR, 0644)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		_, err = git_index(file, path, git_meter{remaining: 1 << 40, metered: true})
		return err
	}

	if err := index(uint64(len(base)) + 1); err != nil {
		t.Fatalf("CONTROL: a delta copying its base and adding a byte was refused: %v", err)
	}
	err := index(uint64(git_delta_maximum) + 1)
	var refusal *git_refusal
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: a delta declaring %d bytes gave %v, want the push refused before it is resolved", git_delta_maximum+1, err)
	}
}
