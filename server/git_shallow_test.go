// Mochi server: git smart-HTTP shallow history.
//
// go-git's session refuses a shallow request and ignores the depth, so the walk
// that answers one is ours; without it `git clone --depth 1` fails outright
// rather than degrading to a full clone.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"core/third_party/pack"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/memory"
)

// git_work drives a working copy for the fixtures below. Dates are fixed so
// --shallow-since has something deterministic to cut on.
type git_work struct {
	t    *testing.T
	dir  string
	when time.Time
}

func git_work_open(t *testing.T, name string) *git_work {
	t.Helper()
	dir := t.TempDir()
	t.Cleanup(func() { os.RemoveAll(dir) })
	work := &git_work{t: t, dir: dir, when: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	work.run("init", "-b", "main")
	return work
}

func (w *git_work) run(args ...string) string {
	w.t.Helper()
	stamp := w.when.Format(time.RFC3339)
	cmd := exec.Command("git", args...)
	cmd.Dir = w.dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test User", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test User", "GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_AUTHOR_DATE="+stamp, "GIT_COMMITTER_DATE="+stamp,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		w.t.Fatalf("git %v: %s (%v)", args, out, err)
	}
	return strings.TrimSpace(string(out))
}

// commit adds one commit a day after the last, and returns its hash.
func (w *git_work) commit(name string) plumbing.Hash {
	w.t.Helper()
	w.when = w.when.AddDate(0, 0, 1)
	if err := os.WriteFile(filepath.Join(w.dir, name+".txt"), []byte(name), 0644); err != nil {
		w.t.Fatalf("write: %v", err)
	}
	w.run("add", ".")
	w.run("commit", "-m", name)
	return plumbing.NewHash(w.run("rev-parse", "HEAD"))
}

// git_shallow_repo builds a bare repository holding `commits` commits, an
// annotated tag on the second, and returns its path plus every commit hash
// oldest-first. The tag matters: a want can name a tag object rather than a
// commit, and the shallow walk has to peel it.
func git_shallow_repo(t *testing.T, user *User, repo_id string, commits int) (string, []plumbing.Hash) {
	t.Helper()
	if err := git_init(user, test_app, repo_id); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	repo_path := git_repo_path(user, test_app, repo_id)

	work := git_work_open(t, "git_shallow_work")
	var hashes []plumbing.Hash
	for i := 0; i < commits; i++ {
		hashes = append(hashes, work.commit("commit"+strconv.Itoa(i)))
		if i == 1 {
			work.run("tag", "-a", "v1", "-m", "release one")
		}
	}
	work.run("push", repo_path, "main")
	work.run("push", repo_path, "v1")
	return repo_path, hashes
}

// git_clone_depth returns the number of commits reachable in a clone, and
// whether git considers it shallow.
func git_clone_state(t *testing.T, dir string) (int, bool) {
	t.Helper()
	count, err := strconv.Atoi(strings.TrimSpace(git_run(t, dir, "-C", dir, "rev-list", "--count", "HEAD")))
	if err != nil {
		t.Fatalf("rev-list --count: %v", err)
	}
	shallow := strings.TrimSpace(git_run(t, dir, "-C", dir, "rev-parse", "--is-shallow-repository"))
	return count, shallow == "true"
}

func git_temporary(t *testing.T, name string) string {
	t.Helper()
	dir := t.TempDir()
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// TestGitCloneDepth — the regression. --depth used to fail outright; now each
// depth has to produce exactly that much history, and a valid repository.
func TestGitCloneDepth(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	repo_path, _ := git_shallow_repo(t, user, "depth", 8)
	server := git_negotiation_server(t, repo_path)

	full := git_temporary(t, "git_depth_full")
	git_run(t, "", "clone", "--quiet", server.URL, full)
	full_objects := git_client_objects(t, full)
	if count, shallow := git_clone_state(t, full); count != 8 || shallow {
		t.Fatalf("baseline clone has %d commits shallow=%v, want 8 and not shallow", count, shallow)
	}

	for _, version := range git_versions {
		for _, depth := range []int{1, 2, 5} {
			t.Run(fmt.Sprintf("protocol v%s depth %d", version, depth), func(t *testing.T) {
				dir := git_temporary(t, "git_depth")
				git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", strconv.Itoa(depth), server.URL, dir)...)

				count, shallow := git_clone_state(t, dir)
				if count != depth {
					t.Errorf("--depth %d produced %d commits, want %d", depth, count, depth)
				}
				if !shallow {
					t.Errorf("--depth %d produced a repository git does not consider shallow", depth)
				}
				if objects := git_client_objects(t, dir); objects >= full_objects {
					t.Errorf("--depth %d transferred %d objects against a full clone of %d: the depth bought nothing",
						depth, objects, full_objects)
				}
				git_run(t, dir, "-C", dir, "fsck", "--strict")
			})
		}
	}
}

// TestGitFetchInShallowClone — the follow-on case. A shallow clone that fetches
// later must be told only what it lacks, and the server must not assume it
// holds anything behind its own boundary.
func TestGitFetchInShallowClone(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			repo_path, _ := git_shallow_repo(t, user, "shallowfetch"+version, 6)
			server := git_negotiation_server(t, repo_path)

			dir := git_temporary(t, "git_shallow_fetch")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "1", server.URL, dir)...)
			if count, shallow := git_clone_state(t, dir); count != 1 || !shallow {
				t.Fatalf("clone --depth 1 gave %d commits shallow=%v", count, shallow)
			}

			// Two more commits land on the server.
			work := git_work_open(t, "git_shallow_more")
			work.run("remote", "add", "origin", repo_path)
			work.run("fetch", "--quiet", "origin", "main")
			work.run("checkout", "-q", "-b", "main", "origin/main")
			work.commit("seven")
			work.commit("eight")
			work.run("push", repo_path, "main")

			before := git_client_objects(t, dir)
			git_run(t, dir, git_protocol(version, "-C", dir, "fetch", "--quiet", "--depth", "1", "origin", "main")...)
			after := git_client_objects(t, dir)

			git_run(t, dir, "-C", dir, "fsck", "--strict")
			if _, shallow := git_clone_state(t, dir); !shallow {
				t.Error("a --depth 1 fetch un-shallowed the repository")
			}
			t.Logf("shallow fetch of two new commits transferred %d objects", after-before)
			if after-before > 12 {
				t.Errorf("a shallow fetch of two commits transferred %d objects: it is not honouring the boundary", after-before)
			}
		})
	}
}

// TestGitFetchUnshallow — `git fetch --unshallow` arrives as a depth of
// 2147483647 and has to produce the complete history plus an unshallow line for
// every commit that was previously a boundary.
func TestGitFetchUnshallow(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	repo_path, _ := git_shallow_repo(t, user, "unshallow", 6)
	server := git_negotiation_server(t, repo_path)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			dir := git_temporary(t, "git_unshallow")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "2", server.URL, dir)...)
			if count, shallow := git_clone_state(t, dir); count != 2 || !shallow {
				t.Fatalf("clone --depth 2 gave %d commits shallow=%v", count, shallow)
			}

			git_run(t, dir, git_protocol(version, "-C", dir, "fetch", "--quiet", "--unshallow")...)

			count, shallow := git_clone_state(t, dir)
			if count != 6 {
				t.Errorf("--unshallow left %d commits, want the whole history of 6", count)
			}
			if shallow {
				t.Error("--unshallow left the repository still marked shallow")
			}
			git_run(t, dir, "-C", dir, "fsck", "--strict")
		})
	}
}

// TestGitFetchDeepen — `git fetch --deepen=N` sends deepen-relative, so the
// depth counts from where the client's history stops rather than from the tip.
func TestGitFetchDeepen(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	repo_path, _ := git_shallow_repo(t, user, "deepen", 8)
	server := git_negotiation_server(t, repo_path)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			dir := git_temporary(t, "git_deepen")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "1", server.URL, dir)...)

			git_run(t, dir, git_protocol(version, "-C", dir, "fetch", "--quiet", "--deepen", "2")...)
			count, shallow := git_clone_state(t, dir)
			if count != 3 {
				t.Errorf("--deepen 2 from a depth of 1 left %d commits, want 3", count)
			}
			if !shallow {
				t.Error("--deepen 2 un-shallowed a repository with history still to go")
			}

			git_run(t, dir, git_protocol(version, "-C", dir, "fetch", "--quiet", "--deepen", "2")...)
			if count, _ := git_clone_state(t, dir); count != 5 {
				t.Errorf("a second --deepen 2 left %d commits, want 5", count)
			}
			git_run(t, dir, "-C", dir, "fsck", "--strict")
		})
	}
}

// TestGitCloneShallowSince — --shallow-since arrives as deepen-since, cutting on
// commit date rather than on a count.
func TestGitCloneShallowSince(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	// The fixture commits one a day from 2026-01-02.
	repo_path, _ := git_shallow_repo(t, user, "since", 8)
	server := git_negotiation_server(t, repo_path)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			dir := git_temporary(t, "git_since")
			// The cutoff carries an explicit time and zone: git's approxidate fills
			// anything unspecified from the current clock, so a bare date cuts at
			// today's time of day and the answer moves through the day.
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--shallow-since", "2026-01-07T00:00:00+0000", server.URL, dir)...)

			count, shallow := git_clone_state(t, dir)
			if !shallow {
				t.Error("--shallow-since produced a repository git does not consider shallow")
			}
			// Commits are dated 12:00Z on 2026-01-02 through 2026-01-09, so
			// the three from the 7th onwards survive the cut.
			if count != 3 {
				t.Errorf("--shallow-since 2026-01-07T00:00:00Z kept %d commits, want the 3 dated on or after it", count)
			}
			git_run(t, dir, "-C", dir, "fsck", "--strict")
		})
	}
}

// TestGitCloneShallowExclude — --shallow-exclude arrives as deepen-not naming a
// ref, and cuts where that ref's history begins.
func TestGitCloneShallowExclude(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	// The annotated tag v1 sits on the second of eight commits, so excluding
	// it leaves the six after it.
	repo_path, _ := git_shallow_repo(t, user, "exclude", 8)
	server := git_negotiation_server(t, repo_path)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			dir := git_temporary(t, "git_exclude")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--shallow-exclude", "v1", server.URL, dir)...)

			count, shallow := git_clone_state(t, dir)
			if !shallow {
				t.Error("--shallow-exclude produced a repository git does not consider shallow")
			}
			if count != 6 {
				t.Errorf("--shallow-exclude v1 kept %d commits, want the 6 after the tag", count)
			}
			git_run(t, dir, "-C", dir, "fsck", "--strict")
		})
	}
}

// TestGitDeepenNotIsBounded. Every deepen-not line was kept, and the history
// walked from each separately: a request body of a few compressed kilobytes
// naming one ref hundreds of thousands of times was hours of walking. A name
// given twice counts once, and more than git_exclusions_maximum different
// names refuse the request, in both protocols.
func TestGitDeepenNotIsBounded(t *testing.T) {
	want := strings.Repeat("a", 40)
	decoders := map[string]func(names []string) (*git_request, error){
		"0": func(names []string) (*git_request, error) {
			var body bytes.Buffer
			encoder := pktline.NewEncoder(&body)
			encoder.Encodef("want %s\n", want)
			for _, name := range names {
				encoder.Encodef("deepen-not %s\n", name)
			}
			encoder.Flush()
			return git_request_decode(&body)
		},
		"2": func(names []string) (*git_request, error) {
			arguments := []string{"want " + want}
			for _, name := range names {
				arguments = append(arguments, "deepen-not "+name)
			}
			return git_v2_fetch_request(arguments)
		},
	}
	var repeated, distinct []string
	for i := 0; i < 1000; i++ {
		repeated = append(repeated, "v1")
	}
	for i := 0; i <= git_exclusions_maximum; i++ {
		distinct = append(distinct, fmt.Sprintf("v%d", i))
	}
	for version, decode := range decoders {
		request, err := decode(repeated)
		if err != nil {
			t.Fatalf("protocol v%s: one name repeated: %v", version, err)
		}
		if len(request.exclude) != 1 {
			t.Errorf("THE POINT: protocol v%s kept one name given 1000 times as %d exclusions", version, len(request.exclude))
		}
		if _, err := decode(distinct[:git_exclusions_maximum]); err != nil {
			t.Errorf("protocol v%s refused %d names: %v", version, git_exclusions_maximum, err)
		}
		if _, err := decode(distinct); err == nil {
			t.Errorf("THE POINT: protocol v%s took %d different deepen-not names", version, len(distinct))
		}
	}
}

// TestGitExcludedWalksOnce. The history was walked from each deepen-not name
// on its own, so names reaching the same history read it once per name. It is
// walked once from all of them.
func TestGitExcludedWalksOnce(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	user, _ := create_git_test_env(t)
	repo_path, hashes := git_shallow_repo(t, user, "excludedonce", 8)
	repo, err := git.PlainOpen(repo_path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	counted, counter := read_counted(t, repo)
	names := []string{"main", "refs/heads/main", "heads/main", "v1", "refs/tags/v1", hashes[5].String()}
	excluded, err := git_excluded(context.Background(), counted.Storer, names)
	if err != nil {
		t.Fatalf("excluded: %v", err)
	}
	if len(excluded) != len(hashes) {
		t.Fatalf("CONTROL: %d commits excluded, want all %d", len(excluded), len(hashes))
	}
	if reads := counter.reads[plumbing.CommitObject]; reads > 2*len(hashes)+len(names) {
		t.Errorf("THE POINT: %d names over a history of %d commits read %d commits", len(names), len(hashes), reads)
	}
}

// TestGitSelectStopsWithItsClient. Of the walks a fetch makes, only the
// negotiation's took the request's context: a clone, and every shallow walk,
// went on to the end of the history after the client had gone.
func TestGitSelectStopsWithItsClient(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	user, _ := create_git_test_env(t)
	repo_path, hashes := git_shallow_repo(t, user, "stopping", 8)
	storage, err := (&git_loader{}).Load(&transport.Endpoint{Path: repo_path})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	tip := []plumbing.Hash{hashes[7]}
	requests := map[string]func() *git_request{
		"clone": func() *git_request {
			return &git_request{capabilities: capability.NewList(), wants: tip, done: true}
		},
		"shallow clone": func() *git_request {
			return &git_request{capabilities: capability.NewList(), wants: tip, depth: 3, done: true}
		},
		"clone excluding a tag": func() *git_request {
			return &git_request{capabilities: capability.NewList(), wants: tip, exclude: []string{"v1"}, done: true}
		},
	}
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	for name, request := range requests {
		if _, err := git_upload_pack_select(context.Background(), storage, request(), nil, true); err != nil {
			t.Fatalf("CONTROL: %s: %v", name, err)
		}
		if _, err := git_upload_pack_select(gone, storage, request(), nil, true); !errors.Is(err, context.Canceled) {
			t.Errorf("THE POINT: a %s whose client had gone answered %v, want its walk stopped", name, err)
		}
	}
}

// shallow_faulty is a store whose every read of an object panics.
type shallow_faulty struct {
	*memory.Storage
}

func (s shallow_faulty) EncodedObject(plumbing.ObjectType, plumbing.Hash) (plumbing.EncodedObject, error) {
	panic("a damaged store")
}

// TestGitPackEncoderPanicCostsOneFetch. The goroutine encoding a fetch's pack
// had no recover, and a recover sees only its own goroutine's panics: one
// panic in the encoder, which panics on states it does not expect, ended the
// server. It fails that fetch.
func TestGitPackEncoderPanicCostsOneFetch(t *testing.T) {
	store := memory.NewStorage()
	blob := store.NewEncodedObject()
	blob.SetType(plumbing.BlobObject)
	blob.SetSize(0)
	hash, err := store.SetEncodedObject(blob)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	var buffer bytes.Buffer
	err = git_upload_pack_send(context.Background(), &git_band{target: &buffer}, shallow_faulty{store}, &git_selection{objects: []plumbing.Hash{hash}})
	if err == nil {
		t.Error("THE POINT: a fetch whose encoder panicked was answered as sent")
	}
}

// TestGitHistoryBoundary — the walk itself, on a diamond, where the boundary is
// not simply "the oldest commit reached".
//
//	  D        depth 1: {D},       boundary {D}
//	 / \       depth 2: {D,B,C},   boundary {B,C}
//	B   C      depth 3: {D,B,C,A}, boundary {} - A is a root, and a root is
//	 \ /                            not shallow, it is complete.
//	  A
func TestGitHistoryBoundary(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	user, _ := create_git_test_env(t)

	if err := git_init(user, test_app, "diamond"); err != nil {
		t.Fatalf("git_init: %v", err)
	}
	repo_path := git_repo_path(user, test_app, "diamond")

	work := git_work_open(t, "git_diamond")
	a := work.commit("a")
	b := work.commit("b")
	work.run("checkout", "-q", "-b", "side", a.String())
	c := work.commit("c")
	work.run("checkout", "-q", "main")
	work.run("merge", "--no-ff", "-m", "d", "side")
	d := plumbing.NewHash(work.run("rev-parse", "HEAD"))
	work.run("push", repo_path, "main")

	storage, err := (&git_loader{}).Load(&transport.Endpoint{Path: repo_path})
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	for _, expected := range []struct {
		depth    int
		reached  []plumbing.Hash
		boundary []plumbing.Hash
	}{
		{1, []plumbing.Hash{d}, []plumbing.Hash{d}},
		{2, []plumbing.Hash{d, b, c}, []plumbing.Hash{b, c}},
		{3, []plumbing.Hash{d, b, c, a}, nil},
	} {
		reached, boundary, err := git_history(context.Background(), storage, []plumbing.Hash{d}, nil, git_depth_limit(expected.depth))
		if err != nil {
			t.Fatalf("depth %d: %v", expected.depth, err)
		}
		if !git_same_hashes(reached, expected.reached) {
			t.Errorf("depth %d reached %v, want %v", expected.depth, reached, expected.reached)
		}
		if !git_same_hashes(boundary, expected.boundary) {
			t.Errorf("depth %d boundary %v, want %v", expected.depth, boundary, expected.boundary)
		}
	}

	// A commit named as cut is a graft root: reached, but nothing behind it,
	// and shallow because its parents were withheld.
	reached, boundary, err := git_history(context.Background(), storage, []plumbing.Hash{d}, git_hash_set([]plumbing.Hash{b}), nil)
	if err != nil {
		t.Fatalf("cut walk: %v", err)
	}
	if !git_same_hashes(reached, []plumbing.Hash{d, b, c, a}) {
		t.Errorf("cutting at B reached %v; A is still reachable through C", reached)
	}
	if !git_same_hashes(boundary, nil) {
		t.Errorf("cutting at B gave boundary %v; A arrives through C, so nothing is missing", boundary)
	}
}

func git_same_hashes(got, want []plumbing.Hash) bool {
	if len(got) != len(want) {
		return false
	}
	seen := git_hash_set(got)
	for _, hash := range want {
		if !seen[hash] {
			return false
		}
	}
	return true
}

// shallow_received fetches in dir with args and answers how many objects
// arrived; the client must then pass a strict fsck and still be shallow.
func shallow_received(t *testing.T, dir string, args ...string) int {
	t.Helper()
	before := git_client_objects(t, dir)
	git_run(t, dir, args...)
	after := git_client_objects(t, dir)
	git_run(t, dir, "-C", dir, "fsck", "--strict")
	if _, shallow := git_clone_state(t, dir); !shallow {
		t.Error("a plain fetch un-shallowed the repository")
	}
	return after - before
}

// TestGitPlainFetchInShallowClone. A plain `git fetch` in a shallow clone
// declares the client's boundary and asks for no deepening. Every commit the
// wants reached was walked and sent: one new commit of a long history came
// with the whole history behind it. What is sent stops where the client's
// history begins, as git's own server stops it.
func TestGitPlainFetchInShallowClone(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	user, _ := create_git_test_env(t)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			repo_path, _ := git_shallow_repo(t, user, "plainfetch"+version, 12)
			server := git_negotiation_server(t, repo_path)
			dir := git_temporary(t, "git_plain_fetch")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "1", server.URL, dir)...)

			work := git_work_open(t, "git_plain_more")
			work.run("remote", "add", "origin", repo_path)
			work.run("fetch", "--quiet", "origin", "main")
			work.run("checkout", "-q", "-b", "main", "origin/main")
			work.commit("thirteen")
			work.commit("fourteen")
			work.run("push", repo_path, "main")

			received := shallow_received(t, dir, git_protocol(version, "-C", dir, "fetch", "--quiet", "origin", "main")...)
			// Two commits, their two folders and their two files.
			if received > 6 {
				t.Errorf("THE POINT: a plain fetch of two new commits in a depth-1 clone received %d objects: the history behind the client's boundary came too", received)
			}
		})
	}
}

// TestGitPlainShallowFetchOfAMergeMatchesGit. A side branch forked below the
// client's boundary and merged in reaches history the client does not hold,
// and that has to be sent: a pack cut at the boundary there would leave the
// client missing objects. What arrives is what git's own server sends.
func TestGitPlainShallowFetchOfAMergeMatchesGit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	user, _ := create_git_test_env(t)

	for _, version := range git_versions {
		t.Run("protocol v"+version, func(t *testing.T) {
			repo_path, hashes := git_shallow_repo(t, user, "plainmerge"+version, 8)
			server := git_negotiation_server(t, repo_path)

			work := git_work_open(t, "git_plain_side")
			work.run("remote", "add", "origin", repo_path)
			work.run("fetch", "--quiet", "origin", "main")
			work.run("checkout", "-q", "-b", "side", hashes[2].String())
			work.commit("side one")
			work.commit("side two")
			work.commit("side three")

			ours := git_temporary(t, "git_plain_ours")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "1", server.URL, ours)...)
			theirs := git_temporary(t, "git_plain_theirs")
			git_run(t, "", git_protocol(version, "clone", "--quiet", "--depth", "1", "file://"+repo_path, theirs)...)

			work.run("checkout", "-q", "-b", "main", "origin/main")
			work.run("merge", "--quiet", "--no-ff", "-m", "merge side", "side")
			work.run("push", repo_path, "main")

			mine := shallow_received(t, ours, git_protocol(version, "-C", ours, "fetch", "--quiet", "origin", "main")...)
			reference := shallow_received(t, theirs, git_protocol(version, "-C", theirs, "fetch", "--quiet", "origin", "main")...)
			for _, dir := range []string{ours, theirs} {
				git_run(t, dir, "-C", dir, "rev-parse", "--verify", "origin/main^2~2")
			}
			if mine != reference {
				t.Errorf("THE POINT: the fetch of a merged side branch received %d objects, git's own server sends %d", mine, reference)
			}
		})
	}
}

// TestGitPlainShallowFetchStopsAtTheBoundary. The commits a client declares
// shallow are where its history stops, as git's server takes them: a plain
// fetch walks no further back than one, though no commit the client offers
// reaches it.
func TestGitPlainShallowFetchStopsAtTheBoundary(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	user, _ := create_git_test_env(t)
	repo_path, hashes := git_shallow_repo(t, user, "plainboundary", 6)
	storage, err := (&git_loader{}).Load(&transport.Endpoint{Path: repo_path})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	selection, err := git_upload_pack_select(context.Background(), storage, &git_request{
		capabilities: capability.NewList(),
		wants:        []plumbing.Hash{hashes[5]},
		shallows:     []plumbing.Hash{hashes[3]},
		done:         true,
	}, nil, true)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	sent := git_hash_set(selection.objects)
	if !sent[hashes[4]] {
		t.Errorf("the commit between the want and the boundary was not sent")
	}
	for _, hash := range hashes[:3] {
		if sent[hash] {
			t.Errorf("THE POINT: %s, behind the client's declared boundary, was sent", hash)
		}
	}
}

// shallow_stored hands objects back as the stored deltas deltas names, as a
// repository's packs do.
type shallow_stored struct {
	*memory.Storage
	deltas map[plumbing.Hash]plumbing.EncodedObject
}

func (s *shallow_stored) DeltaObject(kind plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	if delta, found := s.deltas[hash]; found {
		return delta, nil
	}
	return s.EncodedObject(kind, hash)
}

// shallow_delta is a stored delta: its own bytes, and the object it rebuilds
// from its base.
type shallow_delta struct {
	plumbing.EncodedObject
	base   plumbing.Hash
	actual plumbing.Hash
	size   int64
}

func (d *shallow_delta) BaseHash() plumbing.Hash   { return d.base }
func (d *shallow_delta) ActualHash() plumbing.Hash { return d.actual }
func (d *shallow_delta) ActualSize() int64         { return d.size }

// shallow_object stores an object and answers it as stored.
func shallow_object(t *testing.T, store *shallow_stored, value interface {
	Encode(plumbing.EncodedObject) error
}) plumbing.EncodedObject {
	t.Helper()
	encoded := store.NewEncodedObject()
	if err := value.Encode(encoded); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetEncodedObject(encoded); err != nil {
		t.Fatal(err)
	}
	return encoded
}

// shallow_blob stores a file's contents.
func shallow_blob(t *testing.T, store *shallow_stored, contents string) plumbing.EncodedObject {
	t.Helper()
	blob := store.NewEncodedObject()
	blob.SetType(plumbing.BlobObject)
	writer, err := blob.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(writer, contents); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if _, err := store.SetEncodedObject(blob); err != nil {
		t.Fatal(err)
	}
	return blob
}

// TestGitShallowCloneSendsBaselessFilesWhole: a shallow clone sends nearly
// every file without the older version it is stored against, and each was
// searched for another base against a window of unrelated files, for most of
// the clone's time, finding almost nothing. Such a file goes whole now unless
// another version of it is in the pack; a fetch, whose other versions the
// search finds, still searches.
func TestGitShallowCloneSendsBaselessFilesWhole(t *testing.T) {
	store := &shallow_stored{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	old := shallow_blob(t, store, text+"old\n")
	current := shallow_blob(t, store, text+"current\n")
	copied := shallow_blob(t, store, text+"copied elsewhere\n")
	delta, err := pack.GetDelta(old, current)
	if err != nil {
		t.Fatal(err)
	}
	store.deltas[current.Hash()] = &shallow_delta{EncodedObject: delta, base: old.Hash(), actual: current.Hash(), size: current.Size()}

	signature := object.Signature{Name: "Test", Email: "test@example.com", When: time.Unix(1700000000, 0)}
	tree := shallow_object(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "file", Mode: filemode.Regular, Hash: old.Hash()}}})
	first := shallow_object(t, store, &object.Commit{Author: signature, Committer: signature, Message: "first\n", TreeHash: tree.Hash()}).Hash()
	tree = shallow_object(t, store, &object.Tree{Entries: []object.TreeEntry{{Name: "copy", Mode: filemode.Regular, Hash: copied.Hash()}, {Name: "file", Mode: filemode.Regular, Hash: current.Hash()}}})
	second := shallow_object(t, store, &object.Commit{Author: signature, Committer: signature, Message: "second\n", TreeHash: tree.Hash(), ParentHashes: []plumbing.Hash{first}}).Hash()
	if err := store.SetReference(plumbing.NewHashReference("refs/heads/main", second)); err != nil {
		t.Fatal(err)
	}

	deltas := func(request *git_request, known []plumbing.Hash) int {
		t.Helper()
		selection, err := git_upload_pack_select(context.Background(), store, request, known, true)
		if err != nil {
			t.Fatalf("select: %v", err)
		}
		var buffer bytes.Buffer
		if err := git_upload_pack_send(context.Background(), &git_band{target: &buffer}, store, selection); err != nil {
			t.Fatalf("send: %v", err)
		}
		_, deltas := store_count(t, buffer.Bytes())
		return deltas
	}
	if sent := deltas(&git_request{capabilities: capability.NewList(), wants: []plumbing.Hash{second}, depth: 1, done: true}, nil); sent != 0 {
		t.Errorf("THE POINT: a depth-1 clone searched a file whose stored base it does not send, and sent %d deltas", sent)
	}
	if sent := deltas(&git_request{capabilities: capability.NewList(), wants: []plumbing.Hash{second}, haves: []plumbing.Hash{first}, done: true}, []plumbing.Hash{first}); sent != 1 {
		t.Errorf("a fetch sent %d deltas, want 1: the file it sends without its stored base is still searched, and finds its copy", sent)
	}
}
