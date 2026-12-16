// Mochi server: following a publisher's tracks. Each check records the tracks
// the publisher names and the one it names the default; a server with no
// binding of its own runs the default track's version, and a binding to a
// track follows the track. An app installed from a peer the directory does not
// list records that peer, and is asked there again.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	sl "go.starlark.net/starlark"
)

// tracks_peer is a publisher no directory lists, named by its libp2p id.
const tracks_peer = "12D3KooWTracksPublisherPeerXXXXXXXXXXXXXXXXXXXXXXXX"

// tracks_request is one request a test publisher was asked.
type tracks_request struct {
	peer, event, version string
}

// tracks_publisher stands in for an app's publisher: it answers a version
// check with its tracks and a release request with the archive it holds.
type tracks_publisher struct {
	lock     sync.Mutex
	asked    []tracks_request
	tracks   map[string]string
	fallback string // the default track
	releases map[string][]byte
	refused  map[string]bool // peers that cannot be reached; "" is the directory
}

func tracks_publisher_install(t *testing.T) *tracks_publisher {
	t.Helper()
	p := &tracks_publisher{tracks: map[string]string{}, releases: map[string][]byte{}, refused: map[string]bool{}}
	saved := app_publisher_open
	app_publisher_open = func(id, peer, event string, request map[string]any) (*Stream, error) {
		p.lock.Lock()
		defer p.lock.Unlock()
		version, _ := request["version"].(string)
		p.asked = append(p.asked, tracks_request{peer, event, version})
		if p.refused[peer] {
			return nil, errors.New("unreachable")
		}
		var written bytes.Buffer
		w := stream_rw(nil, remote_buffer{&written})
		switch event {
		case "version":
			var entries []map[string]any
			for track, v := range p.tracks {
				entries = append(entries, map[string]any{"track": track, "version": v})
			}
			w.write(map[string]any{"status": "200"})
			w.write(map[string]any{"version": p.tracks[p.fallback], "track": p.fallback, "default_track": p.fallback, "tracks": entries})
		case "get":
			release, found := p.releases[version]
			if !found {
				w.write(map[string]any{"status": "404"})
				break
			}
			w.write(map[string]any{"status": "200", "size": uint64(len(release))})
			written.Write(release)
		}
		return stream_rw(io.NopCloser(bytes.NewReader(written.Bytes())), remote_buffer{&bytes.Buffer{}}), nil
	}
	t.Cleanup(func() { app_publisher_open = saved })
	return p
}

// release adds an installable archive of version to what the publisher holds.
func (p *tracks_publisher) release(t *testing.T, version string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "release.zip")
	package_install_zip(t, path, version, `"tracked"`)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	p.lock.Lock()
	p.releases[version] = data
	p.lock.Unlock()
}

// first is the first request for event the publisher was asked.
func (p *tracks_publisher) first(event string) *tracks_request {
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := range p.asked {
		if p.asked[i].event == event {
			return &p.asked[i]
		}
	}
	return nil
}

// tracks_setup is a routing environment with a cache to download into and a
// publisher answering production 2.4 as its default and development 2.6, with
// an entity id for the app.
func tracks_setup(t *testing.T) (*tracks_publisher, string) {
	t.Helper()
	create_test_routing_env(t)
	saved := cache_dir
	cache_dir = t.TempDir()
	t.Cleanup(func() { cache_dir = saved })
	p := tracks_publisher_install(t)
	p.tracks = map[string]string{"production": "2.4", "development": "2.6"}
	p.fallback = "production"
	p.release(t, "2.4")
	p.release(t, "2.6")
	return p, "1TracksAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXX"
}

// tracks_active is the version an app runs for a user.
func tracks_active(t *testing.T, id string, user *User) string {
	t.Helper()
	a := app_by_id(id)
	if a == nil {
		t.Fatalf("app %s is not installed", id)
	}
	av := a.active(user)
	if av == nil {
		t.Fatalf("app %s has no active version", id)
	}
	return av.Version
}

// The daily check installs every track's version, records the tracks and the
// default, and the server runs the default track's version, not the highest:
// a release published to the development track alone is not what production
// servers run.
func TestTracksTheServerRunsThePublishersDefaultTrack(t *testing.T) {
	_, id := tracks_setup(t)

	if !app_check_install(id) {
		t.Fatal("the check reported no answer from the publisher")
	}
	for _, v := range []string{"2.4", "2.6"} {
		if !app_has_version(id, v) {
			t.Errorf("THE POINT: version %s the publisher's tracks name was not installed", v)
		}
	}
	a := app_by_id(id)
	if got := a.tracks(); got["production"] != "2.4" || got["development"] != "2.6" || len(got) != 2 {
		t.Errorf("THE POINT: the tracks recorded are %v", got)
	}
	if track, version := a.published_record(); track != "production" || version != "2.4" {
		t.Errorf("THE POINT: the default recorded is %q %q, want production 2.4", track, version)
	}
	if got := tracks_active(t, id, nil); got != "2.4" {
		t.Errorf("THE POINT: the server runs %s, want 2.4, the default track's version, not the highest", got)
	}

	// An administrator's choice still decides.
	a.set_default_version("", "development", "")
	if got := tracks_active(t, id, nil); got != "2.6" {
		t.Errorf("with the server bound to the development track it runs %s, want 2.6", got)
	}
}

// The publisher moves its default track on: the next check records it, and a
// server with no binding follows.
func TestTracksTheServerFollowsTheDefaultTrackOn(t *testing.T) {
	p, id := tracks_setup(t)
	app_check_install(id)
	p.lock.Lock()
	p.tracks = map[string]string{"production": "2.6"}
	p.lock.Unlock()

	app_check_install(id)

	a := app_by_id(id)
	if got := a.tracks(); len(got) != 1 || got["production"] != "2.6" {
		t.Errorf("THE POINT: after the second check the tracks are %v, want production 2.6 alone", got)
	}
	if got := tracks_active(t, id, nil); got != "2.6" {
		t.Errorf("the server runs %s, want 2.6", got)
	}
}

// A default track whose version did not arrive gives way to the highest
// installed below it, not to a newer version another track names; an app no
// publisher has answered for runs its highest.
func TestTracksAMissingDefaultFallsBelowIt(t *testing.T) {
	create_test_routing_env(t)
	a := &App{id: "fallback-app", versions: map[string]*AppVersion{
		"2.3": {Version: "2.3"},
		"2.6": {Version: "2.6"},
	}}
	a.latest = a.versions["2.6"]
	apps["fallback-app"] = a
	if got := a.active(nil).Version; got != "2.6" {
		t.Errorf("with no answer recorded the app runs %s, want its highest", got)
	}

	app_published_record("fallback-app", map[string]string{"production": "2.4", "development": "2.6"}, "production", "2.4")

	if got := a.active(nil).Version; got != "2.3" {
		t.Errorf("THE POINT: with production 2.4 not installed the app runs %s, want 2.3", got)
	}
}

// A user's binding to a track follows the track as each check records it.
// While the track's new version has not arrived the user stays on the track's
// line, at the highest installed below it, not on another track; the version
// stored with the binding answers for a track the table does not know.
func TestTracksABindingToATrackFollowsIt(t *testing.T) {
	create_test_routing_env(t)
	a := &App{id: "bound-app", versions: map[string]*AppVersion{
		"4.110": {Version: "4.110"},
		"4.111": {Version: "4.111"},
		"5.0":   {Version: "5.0"},
		"5.0.1": {Version: "5.0.1"},
	}}
	a.latest = a.versions["5.0.1"]
	apps["bound-app"] = a
	user := &User{UID: "u1", Username: "user1@example.com"}
	user.set_app_version("bound-app", "4.110", "production")

	app_published_record("bound-app", map[string]string{"production": "4.111", "development": "5.0"}, "production", "4.111")
	if got := a.active(user).Version; got != "4.111" {
		t.Errorf("THE POINT: the user bound to production runs %s, want the track's 4.111", got)
	}

	// Chosen while development was at 5.0, then followed to 5.0.1.
	user.set_app_version("bound-app", "5.0", "development")
	app_published_record("bound-app", map[string]string{"production": "4.111", "development": "5.0.1"}, "production", "4.111")
	if got := a.active(user).Version; got != "5.0.1" {
		t.Errorf("the user bound to development runs %s, want the track's 5.0.1", got)
	}
	app_published_record("bound-app", map[string]string{"production": "4.111", "development": "5.1"}, "production", "4.111")
	if got := a.active(user).Version; got != "5.0.1" {
		t.Errorf("THE POINT: with development's 5.1 not installed the user bound to development runs %s, want 5.0.1, the highest on its own line", got)
	}

	user.set_app_version("bound-app", "4.110", "beta")
	if got := a.active(user).Version; got != "4.110" {
		t.Errorf("the user bound to a track no check recorded runs %s, want the stored 4.110", got)
	}
}

// An app installed from a publisher no directory lists records it, the
// release archive is not kept once installed, and the next check asks that
// publisher first.
func TestTracksAnAppInstalledByLinkIsAskedAgainThere(t *testing.T) {
	p, id := tracks_setup(t)

	if !app_download_version(id, "2.4", tracks_peer) {
		t.Fatal("the download from the named publisher failed")
	}
	a := app_by_id(id)
	if a == nil || a.versions["2.4"] == nil {
		t.Fatal("the version was not installed")
	}
	if got := a.versions["2.4"].Publisher.Peer; got != tracks_peer {
		t.Errorf("THE POINT: the installed version records publisher %q, want %q", got, tracks_peer)
	}
	if manifest, err := os.ReadFile(filepath.Join(a.versions["2.4"].base, "app.json")); err != nil || !strings.Contains(string(manifest), tracks_peer) {
		t.Errorf("THE POINT: the installed manifest does not record the publisher: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cache_dir, "tmp", "app_"+id+"_2.4.zip")); !os.IsNotExist(err) {
		t.Errorf("THE POINT: the release archive is still in the cache once installed: %v", err)
	}

	p.lock.Lock()
	p.asked = nil
	p.lock.Unlock()
	if !app_check_install(id) {
		t.Fatal("the check reported no answer")
	}
	if asked := p.first("version"); asked == nil || asked.peer != tracks_peer {
		t.Errorf("THE POINT: the check asked %+v first, want the recorded publisher", asked)
	}
	if asked := p.first("get"); asked == nil || asked.peer != tracks_peer || asked.version != "2.6" {
		t.Errorf("the download of 2.6 asked %+v, want the recorded publisher", asked)
	}
	if got := app_by_id(id).versions["2.6"].Publisher.Peer; got != tracks_peer {
		t.Errorf("the version the check installed records %q, want %q", got, tracks_peer)
	}

	// The recorded publisher gone, the directory is asked.
	p.lock.Lock()
	p.asked = nil
	p.refused[tracks_peer] = true
	p.lock.Unlock()
	if !app_check_install(id) {
		t.Error("with the recorded publisher unreachable the directory was not asked")
	}
	if asked := p.first("version"); asked == nil || asked.peer != tracks_peer {
		t.Errorf("the recorded publisher was not asked first: %+v", asked)
	}
}

// A publisher naming more tracks than tracks_maximum has the rest left out,
// since each distinct version is downloaded; its default track is kept
// wherever in the list it falls.
func TestTracksBounded(t *testing.T) {
	p, id := tracks_setup(t)
	p.lock.Lock()
	p.tracks = map[string]string{}
	for n := 0; n < 4*tracks_maximum; n++ {
		p.tracks["track"+strconv.Itoa(n)] = "1." + strconv.Itoa(n)
	}
	p.fallback = "track77"
	p.lock.Unlock()

	tracks, fallback, version, ok := app_check_version(id)
	if !ok || fallback != "track77" || version != "1.77" {
		t.Fatalf("CONTROL: the check answered %v %q %q", ok, fallback, version)
	}
	if len(tracks) > tracks_maximum+1 {
		t.Errorf("THE POINT: the check kept %d tracks, want at most %d", len(tracks), tracks_maximum+1)
	}
	if tracks["track77"] != "1.77" {
		t.Errorf("THE POINT: the default track was left out: %v", tracks["track77"])
	}
}

// tracks_refresh calls mochi.app.version.refresh as user, from an app holding
// apps/install.
func tracks_refresh(user *User, id string) (sl.Value, error) {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", user)
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	fn := sl.NewBuiltin("mochi.app.version.refresh", api_app_version_refresh)
	return api_app_version_refresh(thread, fn, sl.Tuple{sl.String(id)}, nil)
}

// tracks_refreshed calls mochi.app.version.refresh as an administrator and
// answers what it said: answered, installed and failed, as text.
func tracks_refreshed(t *testing.T, id string) (bool, string, string) {
	t.Helper()
	value, err := tracks_refresh(&User{UID: "u1", Username: "user1@example.com", Role: "administrator"}, id)
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	answer := read_dict(t, value)
	answered, _ := answer["answered"].(bool)
	return answered, fmt.Sprint(answer["installed"]), fmt.Sprint(answer["failed"])
}

// mochi.app.version.refresh brings an app up to date with its publisher and
// says whether the publisher answered and what it installed; it is gated as a
// download is.
func TestTracksRefresh(t *testing.T) {
	p, id := tracks_setup(t)
	administrator := &User{UID: "u1", Username: "user1@example.com", Role: "administrator"}

	if answered, installed, failed := tracks_refreshed(t, id); !answered || installed != "[2.4 2.6]" || failed != "[]" {
		t.Fatalf("THE POINT: the refresh answered %v, installed %s, failed %s; want the publisher's two versions installed", answered, installed, failed)
	}
	if !app_has_version(id, "2.4") || !app_has_version(id, "2.6") || app_by_id(id).tracks()["development"] != "2.6" {
		t.Error("THE POINT: the refresh did not install and record the publisher's tracks")
	}

	p.lock.Lock()
	p.refused[""] = true
	p.lock.Unlock()
	if answered, installed, failed := tracks_refreshed(t, id); answered || installed != "[]" || failed != "[]" {
		t.Errorf("with the publisher unreachable the refresh answered %v, installed %s, failed %s; want no answer", answered, installed, failed)
	}

	db_open("db/settings.db").exec("create table if not exists settings (name text primary key, value text not null)")
	setting_set("apps_install_user", "false")
	if _, err := tracks_refresh(&User{UID: "u2", Username: "user2@example.com", Role: "user"}, id); err == nil {
		t.Error("a user who may not install apps refreshed one")
	}
	if _, err := tracks_refresh(administrator, "not an id"); err == nil {
		t.Error("an id that is not an entity was accepted")
	}
}

// A refresh whose download failed answered True, as the publisher had answered,
// so the apps page reported the app upgraded while it ran the version before;
// and the check recorded the track naming the version it did not hold. The
// refresh says which versions failed, and a track is recorded only once its
// version is held: until then it keeps the version it named, and the default
// stays as it was.
func TestTracksRefreshSaysWhatFailed(t *testing.T) {
	p, id := tracks_setup(t)
	if !app_check_install(id) {
		t.Fatal("CONTROL: the first check had no answer")
	}

	// Each track moves on; the publisher holds development's release alone.
	p.lock.Lock()
	p.tracks = map[string]string{"production": "2.7", "development": "2.8", "beta": "2.9"}
	p.lock.Unlock()
	p.release(t, "2.8")

	answered, installed, failed := tracks_refreshed(t, id)
	if !answered || installed != "[2.8]" || failed != "[2.7 2.9]" {
		t.Errorf("THE POINT: the refresh answered %v, installed %s, failed %s; want 2.8 installed and 2.7 and 2.9 failed", answered, installed, failed)
	}
	a := app_by_id(id)
	if got := a.tracks(); len(got) != 2 || got["production"] != "2.4" || got["development"] != "2.8" {
		t.Errorf("THE POINT: the tracks recorded are %v, want production kept at 2.4 and development at 2.8, beta not recorded", got)
	}
	if track, version := a.published_record(); track != "production" || version != "2.4" {
		t.Errorf("THE POINT: the default recorded is %q %q, want production 2.4 kept while 2.7 is not held", track, version)
	}
	if got := tracks_active(t, id, nil); got != "2.4" {
		t.Errorf("the server runs %s, want 2.4", got)
	}

	// The releases arrive, and the next check records every track.
	p.release(t, "2.7")
	p.release(t, "2.9")
	if !app_check_install(id) {
		t.Fatal("the scheduled check had no answer")
	}
	if got := a.tracks(); len(got) != 3 || got["production"] != "2.7" || got["development"] != "2.8" || got["beta"] != "2.9" {
		t.Errorf("once the releases arrived the tracks recorded are %v", got)
	}
	if track, version := a.published_record(); track != "production" || version != "2.7" {
		t.Errorf("once the releases arrived the default recorded is %q %q, want production 2.7", track, version)
	}
}
