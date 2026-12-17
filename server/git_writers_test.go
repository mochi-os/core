// Mochi server: who may write to a repository's branches and tags.
//
// A collaborator holds repository write. With the default writers setting,
// "access", that moves any reference; with "creator", a branch, a tag or any
// other reference moves only for the collaborator who created it and for the
// owner, however the move is asked for: a push, a merge, or a branch created
// or deleted. The default branch, and every reference with no recorded
// creator, is the owner's.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v5/storage"
	sl "go.starlark.net/starlark"
)

// writers_alice and writers_bob are two collaborators' identities: each holds
// repository write and nothing more.
var (
	writers_alice = read_id("writersalice")
	writers_bob   = read_id("writersbob")
)

// writers_env is read_env with two collaborators granted write, and a thread
// for each that calls the git builtins as that collaborator against the
// owner's repository.
func writers_env(t *testing.T, label string) (string, *User, *sl.Thread, *sl.Thread, *sl.Thread) {
	t.Helper()
	id, owner, _, thread := read_env(t, label)
	db := db_app_system(owner, test_app)
	if db == nil {
		t.Fatal("db_app_system returned nil")
	}
	defer db.close()
	collaborator := func(uid string, identity string) *sl.Thread {
		db.exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( ?, ?, ?, ?, ?, ? )",
			identity, "repository/"+id, "write", 1, read_identity, now())
		as := &sl.Thread{}
		as.SetLocal("user", &User{UID: uid, Identity: &Entity{ID: identity}})
		as.SetLocal("owner", owner)
		as.SetLocal("app", test_app)
		return as
	}
	return id, owner, thread, collaborator("u2", writers_alice), collaborator("u3", writers_bob)
}

// writers_string answers a builtin's string result.
func writers_string(t *testing.T, thread *sl.Thread, fn func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) string {
	t.Helper()
	value, err := read_call(t, thread, fn, args...)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	return string(value.(sl.String))
}

// writers_writable answers mochi.git.branch.writable.
func writers_writable(t *testing.T, thread *sl.Thread, args ...sl.Value) bool {
	t.Helper()
	value, err := read_call(t, thread, api_git_branch_writable, args...)
	if err != nil {
		t.Fatalf("branch.writable: %v", err)
	}
	return bool(value.(sl.Bool))
}

// writers_statuses answers a push report's status per reference.
func writers_statuses(report *packp.ReportStatus) map[string]string {
	found := map[string]string{}
	for _, status := range report.CommandStatuses {
		found[status.ReferenceName.String()] = status.Status
	}
	return found
}

// writers_creator reads a reference's creator record from the repository on
// disk.
func writers_creator(t *testing.T, user *User, repo string, reference plumbing.ReferenceName) string {
	t.Helper()
	store := git_kept(git_repo_path(user, test_app, repo))
	defer git_close(store)
	settings, err := store.Config()
	if err != nil {
		t.Fatalf("read the config: %v", err)
	}
	return git_creator(settings, reference)
}

// writers_mode sets a repository's writers setting straight on disk.
func writers_mode(t *testing.T, user *User, repo string, writers string) {
	t.Helper()
	store := git_kept(git_repo_path(user, test_app, repo))
	defer git_close(store)
	if err := git_writers_save(store, writers); err != nil {
		t.Fatalf("save writers: %v", err)
	}
}

// TestWritersSetIsTheOwnersAndValidated. The setting decides who may move
// another's branch, so only the owner may change it, and only to a value it
// names.
func TestWritersSetIsTheOwnersAndValidated(t *testing.T) {
	id, _, thread, alice, _ := writers_env(t, "writersset")
	if got := writers_string(t, thread, api_git_writers_get, sl.String(id)); got != "access" {
		t.Fatalf("a new repository's writers read %q, want access", got)
	}
	if _, err := read_call(t, alice, api_git_writers_set, sl.String(id), sl.String("creator")); err == nil {
		t.Error("a collaborator changed who writes to the branches")
	}
	if got := writers_string(t, thread, api_git_writers_get, sl.String(id)); got != "access" {
		t.Errorf("the refused change left writers as %q", got)
	}
	for _, bad := range []sl.Value{sl.String(""), sl.String("everyone"), sl.String("Creator"), sl.MakeInt(1)} {
		if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), bad); err == nil {
			t.Errorf("writers.set accepted %v", bad)
		}
	}
	if got := writers_string(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); got != "creator" {
		t.Errorf("writers.set answered %q", got)
	}
	if got := writers_string(t, alice, api_git_writers_get, sl.String(id)); got != "creator" {
		t.Errorf("writers read back as %q, want creator", got)
	}
	if got := writers_string(t, thread, api_git_writers_set, sl.String(id), sl.String("access")); got != "access" {
		t.Errorf("writers.set back to access answered %q", got)
	}
	if got := writers_string(t, thread, api_git_writers_get, sl.String(id)); got != "access" {
		t.Errorf("writers read back as %q, want access", got)
	}
}

// TestWritersBranchAPIs. With "creator", branch create and delete and a merge
// into a branch are each a way to change what a branch holds, so each is
// refused on another's branch, the default branch and an unrecorded one, and
// allowed on the caller's own. With "access" every one is allowed.
func TestWritersBranchAPIs(t *testing.T) {
	id, owner, thread, alice, bob := writers_env(t, "writersapis")
	repo, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	defer git_close(repo.Storer)
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	work := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("b")}), "work")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "feature", work)
	read_branch(t, repo, "old", base)

	// A merge into a branch the caller may not write to is answered, not
	// raised: {"success": false, "error": "errors.branch_protected"}.
	merge := func(as *sl.Thread, target string) error {
		value, err := read_call(t, as, api_git_merge_perform, sl.String(id), sl.String("feature"), sl.String(target),
			sl.String("merge"), sl.String("Name"), sl.String(""), sl.String("merge"))
		if err != nil {
			return err
		}
		if answer := read_dict(t, value); answer["success"] != true {
			return fmt.Errorf("merge answered %v", answer)
		}
		return nil
	}
	create := func(as *sl.Thread, name string) error {
		_, err := read_call(t, as, api_git_branch_create, sl.String(id), sl.String(name), sl.String("main"))
		return err
	}
	remove := func(as *sl.Thread, name string) error {
		_, err := read_call(t, as, api_git_branch_delete, sl.String(id), sl.String(name))
		return err
	}
	creator := func(name string) string {
		return writers_creator(t, owner, id, plumbing.NewBranchReferenceName(name))
	}

	// With the default, anyone with write may move any branch.
	if err := create(alice, "shared"); err != nil {
		t.Fatalf("a collaborator could not create a branch: %v", err)
	}
	if got := creator("shared"); got != writers_alice {
		t.Errorf("the creator of a collaborator's branch was recorded as %q", got)
	}
	if err := merge(bob, "shared"); err != nil {
		t.Errorf("with access writers a collaborator could not merge into another's branch: %v", err)
	}
	if err := merge(bob, "main"); err != nil {
		t.Errorf("with access writers a collaborator could not merge into the default branch: %v", err)
	}
	if err := remove(bob, "shared"); err != nil {
		t.Errorf("with access writers a collaborator could not delete another's branch: %v", err)
	}
	if got := creator("shared"); got != "" {
		t.Errorf("a deleted branch kept its creator record %q", got)
	}

	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	read_branch(t, repo, "main", base)
	if err := create(alice, "topic"); err != nil {
		t.Fatalf("a collaborator could not create a new branch: %v", err)
	}
	if got := writers_string(t, bob, api_git_branch_creator, sl.String(id), sl.String("topic")); got != writers_alice {
		t.Errorf("branch.creator answered %q, want the collaborator who made it", got)
	}

	if err := merge(bob, "topic"); err == nil {
		t.Error("a collaborator merged into another's branch")
	}
	if tip := read_resolve(t, repo, "topic"); *tip != base {
		t.Error("the refused merge moved the branch")
	}
	if err := create(bob, "topic"); err == nil {
		t.Error("a collaborator replaced another's branch by creating it again")
	}
	if err := remove(bob, "topic"); err == nil {
		t.Error("a collaborator deleted another's branch")
	}
	if err := merge(bob, "main"); err == nil {
		t.Error("a collaborator merged into the default branch")
	}
	if err := merge(alice, "old"); err == nil {
		t.Error("a collaborator merged into a branch with no recorded creator")
	}
	if err := create(alice, "main"); err == nil {
		t.Error("a collaborator replaced the default branch")
	}
	if _, err := read_call(t, alice, api_git_branch_default_set, sl.String(id), sl.String("topic")); err == nil {
		t.Error("a collaborator moved the default branch")
	}

	// The creator keeps their own branch, and the owner every branch.
	if err := merge(alice, "topic"); err != nil {
		t.Errorf("a collaborator could not merge into their own branch: %v", err)
	}
	if err := merge(thread, "old"); err != nil {
		t.Errorf("the owner could not merge into an unrecorded branch: %v", err)
	}
	if err := create(thread, "owned"); err != nil {
		t.Errorf("the owner could not create a branch: %v", err)
	}
	if got := creator("owned"); got != "" {
		t.Errorf("the owner's branch was recorded as %q's", got)
	}
	if err := merge(alice, "owned"); err == nil {
		t.Error("a collaborator merged into the owner's branch")
	}

	// The default branch is the owner's, whoever made it.
	if _, err := read_call(t, thread, api_git_branch_default_set, sl.String(id), sl.String("topic")); err != nil {
		t.Fatalf("branch.default.set: %v", err)
	}
	if err := merge(alice, "topic"); err == nil {
		t.Error("a collaborator merged into the default branch they had created")
	}
	if _, err := read_call(t, thread, api_git_branch_default_set, sl.String(id), sl.String("main")); err != nil {
		t.Fatalf("branch.default.set: %v", err)
	}

	// A deleted branch forgets its creator, so whoever makes it next holds it.
	if err := remove(alice, "topic"); err != nil {
		t.Errorf("a collaborator could not delete their own branch: %v", err)
	}
	if got := creator("topic"); got != "" {
		t.Errorf("a deleted branch kept its creator record %q", got)
	}
	if err := create(bob, "topic"); err != nil {
		t.Errorf("a collaborator could not create a branch another had deleted: %v", err)
	}
	if got := creator("topic"); got != writers_bob {
		t.Errorf("the recreated branch was recorded as %q's", got)
	}
	if err := merge(alice, "topic"); err == nil {
		t.Error("the branch's first creator could still write to it after another recreated it")
	}
}

// TestWritersMergeJudgesTheIdentityItIsFor. An event acting on a remote
// request runs as the owner, whose merges the writers setting never refuses,
// so the repositories app asked branch.writable for the sender and merged in a
// second call: a branch that changed hands between the two was merged into by
// a sender the setting refuses. merge.perform judges the identity it names,
// with the caller where the caller is not the owner, and the move judges it
// again under the push lock the move holds.
func TestWritersMergeJudgesTheIdentityItIsFor(t *testing.T) {
	id, owner, thread, alice, bob := writers_env(t, "writersmerge")
	repo, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	defer git_close(repo.Storer)
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	work := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("b")}), "work")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "feature", work)
	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	if _, err := read_call(t, alice, api_git_branch_create, sl.String(id), sl.String("topic"), sl.String("main")); err != nil {
		t.Fatalf("branch.create: %v", err)
	}

	merge := func(as *sl.Thread, identity ...string) map[string]any {
		t.Helper()
		args := []sl.Value{sl.String(id), sl.String("feature"), sl.String("topic"), sl.String("merge"), sl.String("Name"), sl.String(""), sl.String("merge")}
		for _, value := range identity {
			args = append(args, sl.String(value))
		}
		value, err := read_call(t, as, api_git_merge_perform, args...)
		if err != nil {
			t.Fatalf("merge for %v raised %v, want it answered", identity, err)
		}
		return read_dict(t, value)
	}
	refused := func(answer map[string]any, why string) {
		t.Helper()
		if answer["success"] != false || answer["error"] != "errors.branch_protected" {
			t.Errorf("THE POINT: %s answered %v, want errors.branch_protected", why, answer)
		}
		if tip := read_resolve(t, repo, "topic"); *tip != base {
			t.Errorf("THE POINT: %s moved the branch", why)
		}
	}

	refused(merge(thread, writers_bob), "the owner merging for another collaborator into the branch's creator's")
	refused(merge(thread, ""), "the owner merging for no one into a collaborator's branch")
	refused(merge(bob, writers_alice), "a collaborator naming the branch's creator")
	if _, err := read_call(t, thread, api_git_merge_perform, sl.String(id), sl.String("feature"), sl.String("topic"),
		sl.String("merge"), sl.String("Name"), sl.String(""), sl.String("merge"), sl.String("not an entity")); err == nil {
		t.Error("merge.perform accepted an identity that is not an entity id")
	}
	if answer := merge(thread, writers_alice); answer["success"] != true {
		t.Errorf("the owner merging for the branch's creator answered %v", answer)
	}
	read_branch(t, repo, "topic", base)
	if answer := merge(thread); answer["success"] != true {
		t.Errorf("the owner merging for itself answered %v", answer)
	}

	// The move judges again, under the owner's push lock that a branch's
	// deletion and creation hold: a branch deleted and made again by another
	// collaborator while the merge worked can hold the commit the merge read,
	// which the compare-and-set alone would take as unchanged.
	read_branch(t, repo, "topic", base)
	if err := git_creators_record(repo.Storer, map[plumbing.ReferenceName]string{plumbing.NewBranchReferenceName("topic"): writers_bob}); err != nil {
		t.Fatalf("record bob as topic's creator: %v", err)
	}
	if err := git_update_branch(repo, git_mover{owner: owner, identities: []string{writers_alice}}, "topic", base, work); !errors.Is(err, error_git_protected) {
		t.Errorf("THE POINT: the move for the branch's former creator answered %v, want error_git_protected", err)
	}
	if tip := read_resolve(t, repo, "topic"); *tip != base {
		t.Error("THE POINT: the move for the branch's former creator moved it")
	}
	if err := git_update_branch(repo, git_mover{owner: owner, identities: []string{writers_bob}}, "topic", base, work); err != nil {
		t.Errorf("the move for the branch's creator answered %v", err)
	}
	if tip := read_resolve(t, repo, "topic"); *tip != work {
		t.Error("the move for the branch's creator did not move it")
	}
}

// TestBranchCreateRefusesAnotherReferencesPlace. branch.create refuses a new
// branch as a push refuses one (TestPushRefusesACreateTakingAnotherReferencesPlace):
// one whose name differs from a packed branch's only in case, which on a
// case-insensitive filesystem stands in for it, and one sitting under a
// branch's name or holding one under its own.
func TestBranchCreateRefusesAnotherReferencesPlace(t *testing.T) {
	id, owner, thread, alice, _ := writers_env(t, "writerstaken")
	repo, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	defer git_close(repo.Storer)
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	read_branch(t, repo, "main", base)
	packed := "# pack-refs with: peeled fully-peeled sorted \n" + base.String() + " refs/heads/release\n" + base.String() + " refs/heads/team/one\n"
	if err := os.WriteFile(filepath.Join(git_repo_path(owner, test_app, id), "packed-refs"), []byte(packed), 0644); err != nil {
		t.Fatalf("write packed-refs: %v", err)
	}
	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	create := func(as *sl.Thread, name string) error {
		_, err := read_call(t, as, api_git_branch_create, sl.String(id), sl.String(name), sl.String("main"))
		return err
	}

	if err := create(alice, "fresh"); err != nil {
		t.Fatalf("CONTROL: a collaborator could not create a branch: %v", err)
	}
	for _, test := range []struct{ name, other string }{
		{"Release", "refs/heads/release"},
		{"release/next", "refs/heads/release"},
		{"team", "refs/heads/team/one"},
		{"Fresh", "refs/heads/fresh"},
		{"releaſe", "refs/heads/release"},
		{"release" + string(rune(0x200d)), "refs/heads/release"},
		{"release./next", "refs/heads/release"},
	} {
		want := fmt.Sprintf("%q exists; cannot create %q", test.other, "refs/heads/"+test.name)
		if err := create(alice, test.name); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("THE POINT: a collaborator's branch %q was answered %v, want %s", test.name, err, want)
		}
		if got := writers_creator(t, owner, id, plumbing.NewBranchReferenceName(test.name)); got != "" {
			t.Errorf("the refused branch %q recorded %q as its creator", test.name, got)
		}
	}
	if err := create(thread, "Release"); err == nil {
		t.Error("THE POINT: the owner's create of Release beside the packed release went through")
	}
	// main.LOCK is main's lock file on a case-insensitive filesystem,
	// wherever the server runs; on Windows a device's name, with any
	// extension, is the device.
	git_names_windows_set(t, true)
	for _, name := range []string{"main.LOCK", "x.Lock./y", "CON.txt", "team/Aux", "lpt¹"} {
		if err := create(thread, name); err == nil || !strings.Contains(err.Error(), "a lock file's or a device's name") {
			t.Errorf("THE POINT: the owner's branch %q on Windows was answered %v, want a lock file's or a device's name", name, err)
		}
	}
	for _, name := range []string{"unlock", "console", "com10"} {
		if err := create(thread, name); err != nil {
			t.Errorf("CONTROL: the owner could not create %s: %v", name, err)
		}
	}
	git_names_windows_set(t, false)
	if err := create(thread, "Main.Lock"); err == nil || !strings.Contains(err.Error(), "a lock file's or a device's name") {
		t.Errorf("THE POINT: the owner's branch Main.Lock elsewhere was answered %v, want a lock file's or a device's name", err)
	}
	for _, name := range []string{"CON.txt", "team/Aux", "lpt¹"} {
		if err := create(thread, name); err != nil {
			t.Errorf("THE POINT: the owner's branch %q elsewhere was answered %v, want it made, as GitHub allows", name, err)
		}
	}
}

// TestWritersWritable. mochi.git.branch.writable answers the rule for the
// caller, or for an identity an app names on a remote requester's behalf: the
// owner's own identities write everywhere.
func TestWritersWritable(t *testing.T) {
	id, owner, thread, alice, bob := writers_env(t, "writerscheck")
	repo, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	defer git_close(repo.Storer)
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	read_branch(t, repo, "main", base)
	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	if _, err := read_call(t, alice, api_git_branch_create, sl.String(id), sl.String("topic"), sl.String("main")); err != nil {
		t.Fatalf("branch.create: %v", err)
	}

	for _, test := range []struct {
		as       *sl.Thread
		branch   string
		identity string
		want     bool
	}{
		{alice, "topic", "", true},
		{bob, "topic", "", false},
		{bob, "main", "", false},
		{bob, "fresh", "", true},
		{thread, "topic", "", true},
		{thread, "topic", writers_alice, true},
		{thread, "topic", writers_bob, false},
		{thread, "main", writers_alice, false},
		{thread, "fresh", writers_bob, true},
		{thread, "topic", "", true},
	} {
		args := []sl.Value{sl.String(id), sl.String(test.branch)}
		if test.identity != "" {
			args = append(args, sl.String(test.identity))
		}
		if got := writers_writable(t, test.as, args...); got != test.want {
			t.Errorf("branch.writable %s as %q = %v, want %v", test.branch, test.identity, got, test.want)
		}
	}
	if _, err := read_call(t, thread, api_git_branch_writable, sl.String(id), sl.String("topic"), sl.String("not an entity")); err == nil {
		t.Error("branch.writable accepted an identity that is not an entity id")
	}
	if !git_writable(repo.Storer, owner, read_identity, plumbing.NewBranchReferenceName("main")) || !git_writable(repo.Storer, owner, read_identity, plumbing.NewBranchReferenceName("topic")) {
		t.Error("the owner's own identity was refused a branch")
	}

	// With "access" the branch rule passes everyone; write access is checked
	// apart.
	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("access")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	if !writers_writable(t, bob, sl.String(id), sl.String("topic")) || !writers_writable(t, bob, sl.String(id), sl.String("main")) {
		t.Error("with access writers branch.writable refused a collaborator")
	}
}

// TestWritersPush. A push is the plainest way to move a branch or a tag, and
// a force-push or a delete the most destructive: with "creator" each is
// refused on another's branch or tag and on the default branch, alongside an
// accepted command for the pusher's own in the same push. A tag, and any other
// reference, follows the rule a branch does.
func TestWritersPush(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "pushed"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	alice := &User{UID: "u2", Identity: &Entity{ID: writers_alice}}
	bob := &User{UID: "u3", Identity: &Entity{ID: writers_bob}}
	main := plumbing.NewBranchReferenceName("main")
	topic := plumbing.NewBranchReferenceName("topic")
	fresh := plumbing.NewBranchReferenceName("fresh")
	tag := plumbing.NewTagReferenceName("v1")
	first := push_object(t, user, "pushed", []byte("first"))
	second := push_object(t, user, "pushed", []byte("second"))
	push_send(t, user, "pushed", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: first})
	tip := func(name plumbing.ReferenceName) plumbing.Hash {
		reference, err := push_store(t, user, "pushed").Reference(name)
		if err != nil {
			return plumbing.ZeroHash
		}
		return reference.Hash()
	}

	// With the default, a collaborator moves another's branch and the default.
	got := writers_statuses(push_report_by(t, user, alice, "pushed", push_pack(t), &packp.Command{Name: topic, Old: plumbing.ZeroHash, New: first}))
	if got[topic.String()] != "ok" {
		t.Fatalf("a collaborator's new branch was answered %q", got[topic.String()])
	}
	if creator := writers_creator(t, user, "pushed", topic); creator != writers_alice {
		t.Errorf("a pushed branch's creator was recorded as %q", creator)
	}
	got = writers_statuses(push_report_by(t, user, bob, "pushed", push_pack(t),
		&packp.Command{Name: topic, Old: first, New: second},
		&packp.Command{Name: main, Old: first, New: second}))
	if got[topic.String()] != "ok" || got[main.String()] != "ok" {
		t.Errorf("with access writers a collaborator's updates were answered %q", got)
	}

	writers_mode(t, user, "pushed", git_writers_creator)
	got = writers_statuses(push_report_by(t, user, bob, "pushed", push_pack(t),
		&packp.Command{Name: topic, Old: second, New: first},
		&packp.Command{Name: main, Old: second, New: first},
		&packp.Command{Name: fresh, Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: tag, Old: plumbing.ZeroHash, New: first}))
	if got[topic.String()] != "protected branch" {
		t.Errorf("a collaborator's update of another's branch was answered %q", got[topic.String()])
	}
	if got[main.String()] != "protected branch" {
		t.Errorf("a collaborator's update of the default branch was answered %q", got[main.String()])
	}
	if got[fresh.String()] != "ok" {
		t.Errorf("a collaborator's new branch beside them was answered %q", got[fresh.String()])
	}
	if got[tag.String()] != "ok" {
		t.Errorf("a collaborator's new tag beside them was answered %q", got[tag.String()])
	}
	if tip(topic) != second || tip(main) != second {
		t.Error("the refused push moved a branch")
	}
	if creator := writers_creator(t, user, "pushed", fresh); creator != writers_bob {
		t.Errorf("the new branch's creator was recorded as %q", creator)
	}

	// A tag is its creator's as a branch is.
	if creator := writers_creator(t, user, "pushed", tag); creator != writers_bob {
		t.Errorf("the new tag's creator was recorded as %q", creator)
	}
	got = writers_statuses(push_report_by(t, user, alice, "pushed", push_pack(t), &packp.Command{Name: tag, Old: first, New: second}))
	if got[tag.String()] != "protected tag" {
		t.Errorf("a collaborator's move of another's tag was answered %q", got[tag.String()])
	}
	got = writers_statuses(push_report_by(t, user, alice, "pushed", nil, &packp.Command{Name: tag, Old: first, New: plumbing.ZeroHash}))
	if got[tag.String()] != "protected tag" {
		t.Errorf("a collaborator's delete of another's tag was answered %q", got[tag.String()])
	}
	if tip(tag) != first {
		t.Error("a refused push moved or removed the tag")
	}
	if got := writers_statuses(push_report_by(t, user, bob, "pushed", push_pack(t), &packp.Command{Name: tag, Old: first, New: second})); got[tag.String()] != "ok" {
		t.Errorf("a collaborator's move of their own tag was answered %q", got[tag.String()])
	}

	// The owner's tags, and every other reference with no recorded creator,
	// are the owner's.
	owned := plumbing.NewTagReferenceName("v0")
	notes := plumbing.ReferenceName("refs/notes/commits")
	got = writers_statuses(push_report_by(t, user, user, "pushed", push_pack(t),
		&packp.Command{Name: owned, Old: plumbing.ZeroHash, New: first},
		&packp.Command{Name: notes, Old: plumbing.ZeroHash, New: first}))
	if got[owned.String()] != "ok" || got[notes.String()] != "ok" {
		t.Fatalf("the owner's new tag and note were answered %q", got)
	}
	if creator := writers_creator(t, user, "pushed", owned); creator != "" {
		t.Errorf("the owner's tag was recorded as %q's", creator)
	}
	got = writers_statuses(push_report_by(t, user, alice, "pushed", push_pack(t),
		&packp.Command{Name: owned, Old: first, New: second},
		&packp.Command{Name: notes, Old: first, New: second}))
	if got[owned.String()] != "protected tag" {
		t.Errorf("a collaborator's move of the owner's tag was answered %q", got[owned.String()])
	}
	if got[notes.String()] != "protected reference" {
		t.Errorf("a collaborator's move of the owner's note was answered %q", got[notes.String()])
	}
	if tip(owned) != first || tip(notes) != first {
		t.Error("a refused push moved the owner's tag or note")
	}

	// The owner moves a collaborator's tag, and its creator deletes it, which
	// forgets the record.
	if got := writers_statuses(push_report_by(t, user, user, "pushed", push_pack(t), &packp.Command{Name: tag, Old: second, New: first})); got[tag.String()] != "ok" {
		t.Errorf("the owner's move of a collaborator's tag was answered %q", got[tag.String()])
	}
	if got := writers_statuses(push_report_by(t, user, bob, "pushed", nil, &packp.Command{Name: tag, Old: first, New: plumbing.ZeroHash})); got[tag.String()] != "ok" {
		t.Errorf("a collaborator's delete of their own tag was answered %q", got[tag.String()])
	}
	if creator := writers_creator(t, user, "pushed", tag); creator != "" {
		t.Errorf("a deleted tag kept its creator record %q", creator)
	}

	got = writers_statuses(push_report_by(t, user, bob, "pushed", nil, &packp.Command{Name: topic, Old: second, New: plumbing.ZeroHash}))
	if got[topic.String()] != "protected branch" {
		t.Errorf("a collaborator's delete of another's branch was answered %q", got[topic.String()])
	}
	if tip(topic) != second {
		t.Error("the refused delete removed the branch")
	}

	// The creator and the owner move it as before.
	if got := writers_statuses(push_report_by(t, user, alice, "pushed", push_pack(t), &packp.Command{Name: topic, Old: second, New: first})); got[topic.String()] != "ok" {
		t.Errorf("a collaborator's update of their own branch was answered %q", got[topic.String()])
	}
	if got := writers_statuses(push_report_by(t, user, user, "pushed", push_pack(t), &packp.Command{Name: fresh, Old: first, New: second})); got[fresh.String()] != "ok" {
		t.Errorf("the owner's update of a collaborator's branch was answered %q", got[fresh.String()])
	}
	if got := writers_statuses(push_report_by(t, user, alice, "pushed", nil, &packp.Command{Name: topic, Old: first, New: plumbing.ZeroHash})); got[topic.String()] != "ok" {
		t.Errorf("a collaborator's delete of their own branch was answered %q", got[topic.String()])
	}
	if creator := writers_creator(t, user, "pushed", topic); creator != "" {
		t.Errorf("a deleted branch kept its creator record %q", creator)
	}

	// Nor may a collaborator make the default branch of an empty repository.
	if err := git_init(user, test_app, "unborn"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	writers_mode(t, user, "unborn", git_writers_creator)
	hash := push_object(t, user, "unborn", []byte("first"))
	if got := writers_statuses(push_report_by(t, user, alice, "unborn", push_pack(t), &packp.Command{Name: main, Old: plumbing.ZeroHash, New: hash})); got[main.String()] != "protected branch" {
		t.Errorf("a collaborator's creation of the default branch was answered %q", got[main.String()])
	}
}

// TestWritersFailClosed. A push reads the setting from a store it never opens
// as a repository, so a config that cannot be parsed reaches the rule itself:
// it refuses everyone but the owner, holding a collaborator's push for the
// owner rather than letting it through unguarded.
func TestWritersFailClosed(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "closed"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	main := plumbing.NewBranchReferenceName("main")
	topic := plumbing.NewBranchReferenceName("topic")
	first := push_object(t, user, "closed", []byte("first"))
	push_send(t, user, "closed", &packp.Command{Name: main, Old: plumbing.ZeroHash, New: first})
	if err := os.WriteFile(filepath.Join(git_repo_path(user, test_app, "closed"), "config"), []byte("[core]\n\tbare = true\n[unclosed"), 0644); err != nil {
		t.Fatalf("write the config: %v", err)
	}
	alice := &User{UID: "u2", Identity: &Entity{ID: writers_alice}}
	report := push_report_by(t, user, alice, "closed", push_pack(t), &packp.Command{Name: topic, Old: plumbing.ZeroHash, New: first})
	if got := writers_statuses(report); got[topic.String()] != "protected branch" {
		t.Errorf("a collaborator's push with the settings unreadable was answered %q", got[topic.String()])
	}
	if len(report.CommandStatuses) != 1 {
		t.Errorf("the push was answered with %d statuses, want 1", len(report.CommandStatuses))
	}
}

// TestWritersCreatorRecords. A record is `<identity> <full name>` in the
// config, which go-git quotes and escapes, so any name a reference can hold
// reads back whole; a branch and a tag of one short name are told apart, and
// changing one reference's record leaves the others.
func TestWritersCreatorRecords(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "records"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	odd := plumbing.NewBranchReferenceName(`fix#1;"quoted"\path`)
	plain := plumbing.NewBranchReferenceName("plain")
	owned := plumbing.NewBranchReferenceName("owned")
	release := plumbing.NewTagReferenceName("plain")
	store := git_kept(git_repo_path(user, test_app, "records"))
	if err := git_creators_record(store, map[plumbing.ReferenceName]string{odd: writers_alice, plain: writers_bob, owned: "", release: writers_alice}); err != nil {
		t.Fatalf("record: %v", err)
	}
	git_close(store)
	if got := writers_creator(t, user, "records", odd); got != writers_alice {
		t.Errorf("an odd branch name read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", plain); got != writers_bob {
		t.Errorf("a plain branch read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", release); got != writers_alice {
		t.Errorf("a tag sharing a branch's short name read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", owned); got != "" {
		t.Errorf("a branch recorded for the owner read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", plumbing.NewBranchReferenceName("fix#1")); got != "" {
		t.Errorf("a name's prefix read back as %q's", got)
	}

	store = git_kept(git_repo_path(user, test_app, "records"))
	if err := git_creators_record(store, map[plumbing.ReferenceName]string{odd: "", release: ""}); err != nil {
		t.Fatalf("forget: %v", err)
	}
	git_close(store)
	if got := writers_creator(t, user, "records", odd); got != "" {
		t.Errorf("a forgotten branch read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", release); got != "" {
		t.Errorf("a forgotten tag read back as %q's", got)
	}
	if got := writers_creator(t, user, "records", plain); got != writers_bob {
		t.Errorf("forgetting a tag lost the branch of its short name: %q", got)
	}
}

// TestWritersDefaultBranch. With "access" anyone with write may push to the
// default branch, and so may choose it, as the released repositories app asks
// whenever a writer saves its settings; with "creator" it is the owner's alone.
// Without write, nobody but the owner may choose it.
func TestWritersDefaultBranch(t *testing.T) {
	id, owner, thread, alice, _ := writers_env(t, "writersdefault")
	repo, err := git_open(owner, test_app, id)
	if err != nil {
		t.Fatalf("git_open: %v", err)
	}
	defer git_close(repo.Storer)
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "topic", base)
	nobody := &sl.Thread{}
	nobody.SetLocal("user", &User{UID: "u4", Identity: &Entity{ID: read_id("writersnobody")}})
	nobody.SetLocal("owner", owner)
	nobody.SetLocal("app", test_app)
	head := func() plumbing.ReferenceName {
		t.Helper()
		reference, err := repo.Storer.Reference(plumbing.HEAD)
		if err != nil {
			t.Fatalf("read HEAD: %v", err)
		}
		return reference.Target()
	}
	set := func(as *sl.Thread, name string) error {
		_, err := read_call(t, as, api_git_branch_default_set, sl.String(id), sl.String(name))
		return err
	}
	topic := plumbing.NewBranchReferenceName("topic")

	if err := set(alice, "topic"); err != nil {
		t.Errorf("THE POINT: with access writers a collaborator could not set the default branch: %v", err)
	}
	if got := head(); got != topic {
		t.Errorf("the collaborator's default branch left HEAD on %s", got)
	}
	if err := set(nobody, "main"); err == nil {
		t.Error("an identity without write set the default branch")
	}

	if _, err := read_call(t, thread, api_git_writers_set, sl.String(id), sl.String("creator")); err != nil {
		t.Fatalf("writers.set: %v", err)
	}
	if err := set(alice, "main"); err == nil {
		t.Error("with creator writers a collaborator set the default branch")
	}
	if got := head(); got != topic {
		t.Errorf("the refused change moved HEAD to %s", got)
	}
	if err := set(thread, "main"); err != nil {
		t.Errorf("the owner could not set the default branch: %v", err)
	}
}

// TestGitConfigChangesKeepEachOther. A repack's mark, a push's creator records
// and the owner's writers setting each rewrite the whole config, the mark from
// a repack's goroutine that holds no push lock; run at once, none may undo
// another's change.
func TestGitConfigChangesKeepEachOther(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "config"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	path := git_repo_path(user, test_app, "config")
	topic := plumbing.NewBranchReferenceName("topic")
	change := func(apply func(storage.Storer) error) func() error {
		return func() error {
			store := git_kept(path)
			defer git_close(store)
			return apply(store)
		}
	}
	changes := []func() error{
		change(git_searched_mark),
		change(func(store storage.Storer) error { return git_writers_save(store, git_writers_creator) }),
		change(func(store storage.Storer) error {
			return git_creators_record(store, map[plumbing.ReferenceName]string{topic: writers_alice})
		}),
	}
	for round := 0; round < 100; round++ {
		store := git_kept(path)
		settings, err := store.Config()
		if err != nil {
			t.Fatalf("read the config: %v", err)
		}
		settings.Raw.RemoveSection("mochi")
		if err := git_config_save(store, settings); err != nil {
			t.Fatalf("reset the config: %v", err)
		}
		git_close(store)

		start := make(chan struct{})
		var group sync.WaitGroup
		for _, apply := range changes {
			group.Add(1)
			go func() {
				defer group.Done()
				<-start
				if err := apply(); err != nil {
					t.Errorf("a config change failed: %v", err)
				}
			}()
		}
		close(start)
		group.Wait()

		store = git_kept(path)
		settings, err = store.Config()
		git_close(store)
		if err != nil {
			t.Fatalf("read the config: %v", err)
		}
		if settings.Raw.Section("mochi").Option("deltas") != "paths" || git_writers(settings) != git_writers_creator || git_creator(settings, topic) != writers_alice {
			t.Fatalf("THE POINT: round %d lost a change: deltas %q, writers %q, creator %q", round, settings.Raw.Section("mochi").Option("deltas"), git_writers(settings), git_creator(settings, topic))
		}
	}
}

// TestWritersHeadSettle. The branch an empty repository's HEAD settles on
// becomes its default branch. With "access" any writer's first push may settle
// it, as before the setting existed; with "creator" the default branch is the
// owner's, so a collaborator's push must not choose it.
func TestWritersHeadSettle(t *testing.T) {
	user, _ := create_git_test_env(t)
	alice := &User{UID: "u2", Identity: &Entity{ID: writers_alice}}
	topic := plumbing.NewBranchReferenceName("topic")
	for _, test := range []struct {
		repo    string
		writers string
		want    plumbing.ReferenceName
	}{
		{"settled", git_writers_access, topic},
		{"unsettled", git_writers_creator, plumbing.NewBranchReferenceName("main")},
	} {
		if err := git_init(user, test_app, test.repo); err != nil {
			t.Fatalf("git_init: %v", err)
		}
		writers_mode(t, user, test.repo, test.writers)
		hash := push_object(t, user, test.repo, []byte("topic"))
		push_report_by(t, user, alice, test.repo, push_pack(t), &packp.Command{Name: topic, Old: plumbing.ZeroHash, New: hash})
		head, err := push_store(t, user, test.repo).Reference(plumbing.HEAD)
		if err != nil {
			t.Fatalf("read HEAD: %v", err)
		}
		if head.Target() != test.want {
			t.Errorf("with %s writers a collaborator's first push left HEAD on %s, want %s", test.writers, head.Target(), test.want)
		}
	}

	// #92: with "creator" writers a collaborator may create master, which is
	// not HEAD's target. The owner's push of a tag then leaves HEAD unborn, and
	// of develop settles it on develop, not on the collaborator's master.
	if err := git_init(user, test_app, "preferred"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	writers_mode(t, user, "preferred", git_writers_creator)
	hash := push_object(t, user, "preferred", []byte("theirs"))
	master := plumbing.NewBranchReferenceName("master")
	push_report_by(t, user, alice, "preferred", push_pack(t), &packp.Command{Name: master, Old: plumbing.ZeroHash, New: hash})
	if _, err := push_store(t, user, "preferred").Reference(master); err != nil {
		t.Fatalf("CONTROL: the collaborator's master was not created: %v", err)
	}
	push_report(t, user, "preferred", push_pack(t), &packp.Command{Name: plumbing.NewTagReferenceName("v1"), Old: plumbing.ZeroHash, New: hash})
	if head, err := push_store(t, user, "preferred").Reference(plumbing.HEAD); err != nil || head.Target() != plumbing.NewBranchReferenceName("main") {
		t.Errorf("THE POINT: the owner's push of a tag settled HEAD on %v, want it left unborn on main", head)
	}
	develop := plumbing.NewBranchReferenceName("develop")
	push_report(t, user, "preferred", push_pack(t), &packp.Command{Name: develop, Old: plumbing.ZeroHash, New: hash})
	if head, err := push_store(t, user, "preferred").Reference(plumbing.HEAD); err != nil || head.Target() != develop {
		t.Errorf("THE POINT: the owner's push of develop settled HEAD on %v, want develop and not the collaborator's master", head)
	}
}

// TestBranchCreateNeverMovesABranch. Creating a branch under a name that
// exists moved that branch to the new commit, the owner's call included, and
// the commits only it reached were pruned later. A source that named no ref
// and began with two hex digits - "develop", a short SHA - resolved to a
// made-up hash, written as the branch, which every clone then failed on.
func TestBranchCreateNeverMovesABranch(t *testing.T) {
	id, _, repo, thread := read_env(t, "branchcreate")
	base := read_commit(t, repo, nil, read_snapshot(t, repo, map[string]read_file{"a": read_text("a")}), "base")
	work := read_commit(t, repo, []plumbing.Hash{base}, read_snapshot(t, repo, map[string]read_file{"a": read_text("b")}), "work")
	read_branch(t, repo, "main", base)
	read_branch(t, repo, "release", work)
	create := func(name, source string) error {
		_, err := read_call(t, thread, api_git_branch_create, sl.String(id), sl.String(name), sl.String(source))
		return err
	}
	exists := func(name string) bool {
		_, err := repo.Storer.Reference(plumbing.NewBranchReferenceName(name))
		return err == nil
	}

	err := create("release", "main")
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.branch_exists" {
		t.Errorf("THE POINT: creating release over the existing one answered %v, want errors.branch_exists", err)
	}
	if tip := read_resolve(t, repo, "release"); *tip != work {
		t.Errorf("THE POINT: creating release again moved it from %s to %s", work, tip)
	}

	for _, source := range []string{"develop", "deadbeef", base.String()[:7], strings.Repeat("d", 40), base.String()[:39] + "z"} {
		if hash, err := git_resolve_ref(repo, source); err == nil {
			t.Errorf("THE POINT: %q, which is no ref and no object here, resolved to %s", source, hash)
		}
	}
	for _, source := range []string{"develop", "deadbeef", base.String()[:7], strings.Repeat("d", 40), read_blob(t, repo, []byte("a blob")).String()} {
		if err := create("made", source); err == nil {
			t.Errorf("THE POINT: a branch was created from %q, which names no commit", source)
		}
		if exists("made") {
			t.Fatalf("THE POINT: a branch made from %q is in the repository", source)
		}
	}

	if err := create("made", base.String()); err != nil {
		t.Errorf("CONTROL: a branch could not be created from a commit's full name: %v", err)
	}
	if err := create("other", "release"); err != nil {
		t.Errorf("CONTROL: a branch could not be created from a branch: %v", err)
	}
}

// writers_counted is a repository's storage counting the reads git_writable
// makes of the config and of single references.
type writers_counted struct {
	storage.Storer
	configs    int
	references int
}

func (s *writers_counted) Config() (*config.Config, error) {
	s.configs++
	return s.Storer.Config()
}

func (s *writers_counted) Reference(name plumbing.ReferenceName) (*plumbing.Reference, error) {
	s.references++
	return s.Storer.Reference(name)
}

// TestWritersJudgeAPushOnce is #99: a collaborator's push read and parsed the
// config, with a creator record for every reference collaborators made, and
// looked up HEAD and the reference, once for each command, under the owner's
// push lock: quadratic in a push of many references. They are read once for
// the push, and each command is judged as before.
func TestWritersJudgeAPushOnce(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "judged"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	writers_mode(t, user, "judged", git_writers_creator)
	path := git_repo_path(user, test_app, "judged")
	hash := push_object(t, user, "judged", []byte("judged"))
	store := git_kept(path)
	defer git_close(store)
	creators := map[plumbing.ReferenceName]string{}
	for i := 0; i < 2000; i++ {
		creators[plumbing.NewTagReferenceName(fmt.Sprintf("t%04d", i))] = writers_alice
	}
	mine, theirs, unrecorded := plumbing.NewTagReferenceName("t0001"), plumbing.NewTagReferenceName("bobs"), plumbing.NewTagReferenceName("owners")
	creators[theirs] = writers_bob
	if err := git_creators_record(store, creators); err != nil {
		t.Fatal(err)
	}
	for _, name := range []plumbing.ReferenceName{mine, theirs, unrecorded} {
		if err := store.SetReference(plumbing.NewHashReference(name, hash)); err != nil {
			t.Fatal(err)
		}
	}

	var commands []*packp.Command
	for i := 0; i < 2000; i++ {
		commands = append(commands, &packp.Command{Name: plumbing.NewTagReferenceName(fmt.Sprintf("new%04d", i)), Old: plumbing.ZeroHash, New: hash})
	}
	commands = append(commands,
		&packp.Command{Name: mine, Old: hash, New: plumbing.ZeroHash},
		&packp.Command{Name: theirs, Old: hash, New: plumbing.ZeroHash},
		&packp.Command{Name: unrecorded, Old: hash, New: plumbing.ZeroHash},
		&packp.Command{Name: plumbing.NewBranchReferenceName("main"), Old: plumbing.ZeroHash, New: hash})
	counted := &writers_counted{Storer: store}
	refused := git_unwritable_judged(counted, user, writers_alice, commands)
	if counted.configs != 1 || counted.references > 1 {
		t.Errorf("THE POINT: a push of %d commands read the config %d times and %d references, want once and HEAD alone", len(commands), counted.configs, counted.references)
	}
	want := map[plumbing.ReferenceName]string{theirs: "protected tag", unrecorded: "protected tag", plumbing.NewBranchReferenceName("main"): "protected branch"}
	if fmt.Sprint(refused) != fmt.Sprint(want) {
		t.Errorf("the push's commands were refused as %v, want %v", refused, want)
	}
	for _, command := range commands {
		_, refusing := refused[command.Name]
		if git_writable(store, user, writers_alice, command.Name) == refusing {
			t.Errorf("CONTROL: %s judged in a push (refused %v) as git_writable does not", command.Name, refusing)
		}
	}
}

// TestPushNamesAtMostSoManyReferences is #99: nothing bounded how many
// references a push names, each judged, applied and recorded under the
// owner's push lock.
func TestPushNamesAtMostSoManyReferences(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "bounded"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	saved := git_push_commands_maximum
	git_push_commands_maximum = 3
	t.Cleanup(func() { git_push_commands_maximum = saved })
	hash := push_object(t, user, "bounded", []byte("bounded"))
	command := func(name string) *packp.Command {
		return &packp.Command{Name: plumbing.NewBranchReferenceName(name), Old: plumbing.ZeroHash, New: hash}
	}
	if got := push_send(t, user, "bounded", command("a"), command("b"), command("c")); got["refs/heads/a"] != "ok" {
		t.Fatalf("CONTROL: a push of three references answered %v", got)
	}

	request := packp.NewReferenceUpdateRequest()
	request.Capabilities.Set(capability.ReportStatus)
	request.Commands = []*packp.Command{command("d"), command("e"), command("f"), command("g")}
	request.Packfile = io.NopCloser(bytes.NewReader(push_pack(t)))
	var body bytes.Buffer
	if err := request.Encode(&body); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest("POST", "/", nil)
	git_receive_pack(context, git_repo_path(user, test_app, "bounded"), io.NopCloser(&body), user, user, 1<<20)
	if recorder.Code != http.StatusBadRequest {
		t.Errorf("THE POINT: a push of four references over a bound of three answered %d: %s", recorder.Code, recorder.Body.String())
	}
	if _, err := push_store(t, user, "bounded").Reference(plumbing.NewBranchReferenceName("d")); err == nil {
		t.Error("THE POINT: a push over the bound moved a reference")
	}
}

// push_counted is a push's body counting the bytes read of it.
type push_counted struct {
	reader io.Reader
	read   int
}

func (c *push_counted) Read(p []byte) (int, error) {
	n, err := c.reader.Read(p)
	c.read += n
	return n, err
}

// TestPushRefusedAsCommandsAreRead: a push naming more references than a
// push may is refused once the line past the bound is reached, the rest of
// its command list left unread, where decoding it whole first held every
// command in memory, bounded only by the request's size.
func TestPushRefusedAsCommandsAreRead(t *testing.T) {
	user, _ := create_git_test_env(t)
	if err := git_init(user, test_app, "counted"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	saved := git_push_commands_maximum
	git_push_commands_maximum = 3
	t.Cleanup(func() { git_push_commands_maximum = saved })
	hash := push_object(t, user, "counted", []byte("counted"))
	send := func(names int) (*httptest.ResponseRecorder, int, int) {
		t.Helper()
		request := packp.NewReferenceUpdateRequest()
		request.Capabilities.Set(capability.ReportStatus)
		for i := range names {
			request.Commands = append(request.Commands, &packp.Command{Name: plumbing.NewBranchReferenceName(fmt.Sprintf("r%d", i)), Old: plumbing.ZeroHash, New: hash})
		}
		request.Packfile = io.NopCloser(bytes.NewReader(push_pack(t)))
		var body bytes.Buffer
		if err := request.Encode(&body); err != nil {
			t.Fatal(err)
		}
		size := body.Len()
		counted := &push_counted{reader: &body}
		recorder := httptest.NewRecorder()
		context, _ := gin.CreateTestContext(recorder)
		context.Request = httptest.NewRequest("POST", "/", nil)
		git_receive_pack(context, git_repo_path(user, test_app, "counted"), io.NopCloser(counted), user, user, 1<<20)
		return recorder, counted.read, size
	}
	if recorder, read, size := send(3); recorder.Code != http.StatusOK || read != size {
		t.Fatalf("CONTROL: a push of three references over a bound of three answered %d, read %d of %d bytes: %s", recorder.Code, read, size, recorder.Body.String())
	}
	recorder, read, size := send(1000)
	if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), "at most 3 references") {
		t.Errorf("THE POINT: a push of a thousand references over a bound of three answered %d: %s", recorder.Code, recorder.Body.String())
	}
	// Four lines (the bound and a shallow line's room) and the length of
	// the fifth, each line about a hundred bytes.
	if read > 1024 {
		t.Errorf("THE POINT: a push over the bound was read for %d of its %d bytes before it was refused", read, size)
	}
	if _, err := push_store(t, user, "counted").Reference(plumbing.NewBranchReferenceName("r3")); err == nil {
		t.Error("THE POINT: a push over the bound moved a reference")
	}
}
