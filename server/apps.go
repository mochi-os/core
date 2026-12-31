// Mochi server: Apps
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tailscale/hujson"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

type App struct {
	id          string
	fingerprint string
	versions    map[string]*AppVersion
	latest      *AppVersion // Highest installed version (external apps)
	internal    *AppVersion // Single version for internal Go apps
	// development marks apps not installed from a publisher (the dev directory and
	// internal Go apps). Set at load; drives dev-precedence in service/path/class
	// selection. Never inferred from the id's shape.
	development bool
}

type AppAction struct {
	Function string `json:"function"`
	File     string `json:"file"`
	Files    string `json:"files"`
	Feature  string `json:"feature"`
	Cache    string `json:"cache"`
	Public   bool   `json:"public"`
	// Asset marks an action that serves bytes a page embeds - an attachment,
	// an avatar, a thumbnail - and so may be reached with the asset token a
	// page puts in such URLs. That token authenticates nothing else: it
	// travels in copied links, and an app's every action would otherwise be
	// one GET away for its half hour of life.
	Asset bool `json:"asset"`
	// Shared marks an asset action other apps' pages embed - a person's
	// avatar, shown by every app - and so may be read with another app's
	// token, as the user it names. Every other public action sets such a
	// token aside and answers anonymously: kept, any app's page holding an
	// attachment's id could read it as the user, private or not.
	Shared bool `json:"shared"`
	// Paged marks a caldav feature route whose app's dav/objects applies a
	// query's start and finish when it lists names alone (data false), so a
	// time-range query lists the range's names and reads their content a page
	// of names at a time. Without it the app is asked for every candidate's
	// content in one call, which an app that ignores the range when listing
	// names answers correctly.
	Paged bool `json:"paged"`
	// Site marks an action that publishes a website, exempting it from the
	// safe-serve policy (SVG sanitized, unsafe types forced to download). On a
	// domain route carrying a context it also runs on the owner's storage for
	// a signed-in caller (principal_storage). Declared, never inferred from the
	// request arriving on a domain route.
	Site bool `json:"site"`
	// Read marks an action that only reads, so a GET or HEAD may run it.
	// Every other action's function answers only a method that may change
	// state: a page builds request paths from data, and an id crafted to climb
	// out of an image's path would otherwise make the image's GET a call to a
	// writing action, its inputs chosen in the query string.
	Read      bool   `json:"read"`
	OpenGraph string `json:"opengraph"` // Starlark function to generate Open Graph meta tags

	name       string            `json:"-"`
	parameters map[string]string `json:"-"`
	filepath   string            `json:"-"` // For files routes: the file path suffix after the matched pattern
}

type AppEvent struct {
	Function          string       `json:"function"`
	Anonymous         bool         `json:"anonymous"`
	Apps              []any        `json:"apps,omitempty"`
	Services          []string     `json:"services,omitempty"`
	internal_function func(*Event) `json:"-"`
	// stream marks an internal stream protocol, which Event.route refuses
	// anywhere but an opened stream (event_stream).
	stream bool
}

// AppError is one entry in an app's `errors` block: the handler the
// framework calls when a core-originated failure event (the fixed
// catalogue in error_event.go) matches. Lean by design — unlike AppEvent
// it carries no access-control fields, because the sender is always core.
type AppError struct {
	Function string `json:"function"`
}

// AppFunction is one entry in an app's `functions` block. Another app may call
// it through mochi.service.call only when it holds Permission, or when Open
// says any app may; a function declaring neither answers its own app and
// core's engines alone.
type AppFunction struct {
	Function   string `json:"function"`
	Permission string `json:"permission,omitempty"`
	Open       bool   `json:"open,omitempty"`
}

// AppTheme is one theme entry in an app's `themes` array. Bundled themes live
// in apps/themes/app.json; any installed app may ship its own. IconMask,
// IconBackground and Icons drive icon packs no installed theme uses yet.
type AppTheme struct {
	ID             string            `json:"id"`
	Label          string            `json:"label"`
	Hue            float64           `json:"hue"`
	Chroma         float64           `json:"chroma"`
	HueBG          float64           `json:"hue_bg"`
	BorderRadius   string            `json:"border_radius"`
	Spacing        string            `json:"spacing"`
	FontSans       string            `json:"font_sans"`
	FontMono       string            `json:"font_mono"`
	IconMask       string            `json:"icon_mask"`
	IconBackground string            `json:"icon_background"`
	Overrides      map[string]string `json:"overrides"`
	Icons          map[string]string `json:"icons"`
}

type AppVersion struct {
	Version string   `json:"version"`
	Label   string   `json:"label"`
	Classes []string `json:"classes"`
	// Shared names classes this app invites other apps to create in. A subset of
	// Classes, honoured only by entity_class_shared's handler check, so it can
	// never open somebody else's class.
	Shared []string `json:"shared"`
	// Domains names the classes, of Classes, whose entities this app serves a
	// page for on a hosted domain's route: one whose pages need class-level
	// actions, which a domain route cannot reach, declares none
	// (mochi.domain.classes).
	Domains []string `json:"domains"`
	Paths   []string `json:"paths"`
	// declared keeps the paths the manifest asked for when app_resolve_paths
	// demotes the app to its fingerprint, so the icon list can still pair it
	// with the app now serving them.
	declared []string
	Services []string `json:"services"`
	Require  struct {
		Role string `json:"role"`
		// Function names a Starlark function in this app that decides whether
		// the app is offered to a given user. Role answers that from data core
		// holds; Function is for a gate core cannot evaluate - membership of a
		// list another service owns, say. See app_visible.
		Function string `json:"function"`
		Version  struct {
			Minimum string `json:"minimum"`
			Maximum string `json:"maximum"`
		} `json:"version"`
	} `json:"require"`
	Architecture struct {
		Engine  string `json:"engine"`
		Version int    `json:"version"`
	} `json:"architecture"`
	Execute  []string `json:"execute"`
	Database struct {
		Schema int    `json:"schema"`
		File   string `json:"file"`
		Create struct {
			Function string `json:"function"`
		} `json:"create"`
		Upgrade struct {
			Function string `json:"function"`
		} `json:"upgrade"`
		Downgrade struct {
			Function string `json:"function"`
		} `json:"downgrade"`
		create_function func(*DB) `json:"-"`
	} `json:"database"`
	Icon      string                 `json:"icon"`
	Icons     []Icon                 `json:"icons"`
	Actions   map[string]AppAction   `json:"actions"`
	Events    map[string]AppEvent    `json:"events"`
	Errors    map[string]AppError    `json:"errors"`
	Hooks     map[string]AppHook     `json:"hooks"` // the handlers core calls when data it holds, which the app's decisions rest on, changes (hook.go)
	Functions map[string]AppFunction `json:"functions"`
	// Commit.Function names a Starlark function called after any committed write
	// to this app's per-user DB. Handlers MUST be idempotent: commit_hook_drain
	// retries a row whose handler failed.
	Commit struct {
		Function string `json:"function"`
	} `json:"commit,omitempty"`
	Themes []AppTheme `json:"themes"`
	// ThemeIcons lets an app declare per-theme icon variants of itself,
	// keyed by namespaced theme id ("<app_id>:<theme_id>"). Counterpart
	// to AppTheme.Icons — see api_app_icons for the resolution priority.
	ThemeIcons map[string]string `json:"theme_icons"`
	Publisher  struct {
		Peer string `json:"peer,omitempty"`
	} `json:"publisher,omitempty"`
	// Limits raises one of core's per-app budgets for an app that serves many
	// users through one installation, such as a marketplace whose every
	// checkout and refund calls a payment API. URL is the app's outbound
	// mochi.url requests per minute; zero keeps core's default, and url_budget
	// bounds what may be asked.
	Limits struct {
		URL int `json:"url,omitempty"`
	} `json:"limits,omitempty"`

	app              *App                   `json:"-"`
	base             string                 `json:"-"`
	labels           atomic.Pointer[Labels] `json:"-"`
	starlark_once    sync.Once              `json:"-"`
	starlark_globals sl.StringDict          `json:"-"`
	starlark_failed  []string               `json:"-"`
	// A development server's compiled globals, kept while the files they were
	// compiled from are unchanged.
	starlark_compiled atomic.Pointer[starlark_compilation] `json:"-"`
	app_json_mtime    time.Time                            `json:"-"`
	// table is Actions ordered for find_action, set where the version loads
	// and replaced whole with Actions on a reload.
	table atomic.Pointer[action_table] `json:"-"`
}

// starlark_compilation is what one compile of a version's files gave, and the
// state of each file it read.
type starlark_compilation struct {
	files   []starlark_source
	globals sl.StringDict
	failed  []string
}

// starlark_source is a file as a compile found it: an edit changes its size or,
// once the file has settled, its modification time.
type starlark_source struct {
	path     string
	size     int64
	modified int64
}

type Icon struct {
	Action string `json:"action"`
	Label  string `json:"label"`
	File   string `json:"file"`
}

// Get the primary icon path for the app
func (av *AppVersion) icon() string {
	if av.Icon != "" {
		return av.Icon
	}
	for _, i := range av.Icons {
		if i.Action == "" {
			return i.File
		}
	}
	return ""
}

// Get the primary path for URL generation. Read under apps_lock: a version's
// paths change when a contest for one is settled (apps_paths_settle_locked).
func (a *App) url_path(user *User) string {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	if av := a.active_locked(user); av != nil && len(av.Paths) > 0 {
		return av.Paths[0]
	}
	return a.id
}

// default_version returns the system default version and track for this app
func (a *App) default_version() (version, track string) {
	db := db_apps()
	row, _ := db.row("select version, track from versions where app = ?", a.id)
	if row == nil {
		return "", ""
	}
	return row["version"].(string), row["track"].(string)
}

// set_default_version sets the system default version or track for this app
// admin should be passed when called from admin API, empty for system operations
func (a *App) set_default_version(version, track, admin string) {
	db := db_apps()
	if version == "" && track == "" {
		db.exec("delete from versions where app = ?", a.id)
	} else {
		db.exec("replace into versions (app, version, track) values (?, ?, ?)", a.id, version, track)
	}
	if admin != "" {
		audit_default_version_changed(admin, a.id, version, track)
	}
	resolution_invalidate() // system default version changed
}

// track returns the version for a named track, or empty string if not set
func (a *App) track(name string) string {
	db := db_apps()
	row, _ := db.row("select version from tracks where app = ? and track = ?", a.id, name)
	if row == nil {
		return ""
	}
	return row["version"].(string)
}

// set_track sets the version for a named track
// admin should be passed when called from admin API, empty for system operations
func (a *App) set_track(name, version, admin string) {
	db := db_apps()
	if version == "" {
		db.exec("delete from tracks where app = ? and track = ?", a.id, name)
	} else {
		db.exec("replace into tracks (app, track, version) values (?, ?, ?)", a.id, name, version)
	}
	if admin != "" {
		audit_default_track_changed(admin, a.id, name, version)
	}
	resolution_invalidate() // system track changed
}

// tracks returns all tracks for this app as a map of track name to version
func (a *App) tracks() map[string]string {
	db := db_apps()
	rows, _ := db.rows("select track, version from tracks where app = ?", a.id)
	result := make(map[string]string)
	for _, row := range rows {
		result[row["track"].(string)] = row["version"].(string)
	}
	return result
}

// published_record is what the app's publisher answered at the last check
// (app_published_record): the track it names the default and that track's
// version then, or "" for both when no check has recorded an answer.
func (a *App) published_record() (track, version string) {
	db := db_apps()
	row, _ := db.row("select track, version from published where app=?", a.id)
	if row == nil {
		return "", ""
	}
	return row_string(row, "track"), row_string(row, "version")
}

// track_version is the installed version a track naming version runs: that
// version, or while it has not arrived - its download is pending or failed -
// the highest installed below it, so the track's own line runs rather than a
// newer version another track names. Nil when none is at or below it.
// Must be called with apps_lock held.
func (a *App) track_version(version string) *AppVersion {
	if av, found := a.versions[version]; found {
		return av
	}
	var below *AppVersion
	for v, av := range a.versions {
		if !version_greater(v, version) && (below == nil || version_greater(v, below.Version)) {
			below = av
		}
	}
	return below
}

// published resolves the version an app runs when neither its user nor the
// server binds one: that of the track its publisher names the default
// (track_version), and true, or false when no check has recorded the
// publisher's answer.
// Must be called with apps_lock held.
func (a *App) published() (*AppVersion, bool) {
	track, version := a.published_record()
	if version == "" {
		return nil, false
	}
	if track != "" {
		if v := a.track(track); v != "" {
			version = v
		}
	}
	if av := a.track_version(version); av != nil {
		return av, true
	}
	return a.latest, true
}

// active resolves which version a user should see: the user's preference, then
// the system default, then the version of the track the publisher names its
// default, then the highest installed version. A track resolves to a version.
// For anonymous entity access, pass the entity owner as the user.
func (a *App) active(user *User) *AppVersion {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	return a.active_locked(user)
}

// active_locked is the internal version of active.
// Must be called with apps_lock held.
func (a *App) active_locked(user *User) *AppVersion {
	// Internal Go apps have a single version — free to resolve, never
	// cached.
	if a.internal != nil {
		return a.internal
	}

	// The resolution below runs uncached SQL (per-user preference, system
	// default, track lookup); on the per-event routing path that cost
	// dominates. Serve from the version cache when fresh.
	key := resolution_key{resolution_user_key(user), a.id}
	if av, ok := resolution_version_get(key); ok {
		return av
	}
	av := a.resolve_active_locked(user)
	resolution_version_put(key, av)
	return av
}

// resolve_active_locked resolves the active version from its inputs,
// without consulting the cache. Must be called with apps_lock held.
func (a *App) resolve_active_locked(user *User) *AppVersion {
	// 1. Check user's preference
	if user != nil {
		version, track := user.app_version(a.id)
		if av := a.resolve_version(version, track); av != nil {
			return av
		}
	}

	// 2. Check system default
	version, track := a.default_version()
	if av := a.resolve_version(version, track); av != nil {
		return av
	}

	// 3. The publisher's default track, as the last check recorded it
	if av, recorded := a.published(); recorded {
		return av
	}

	// 4. Fallback to highest installed version, for an app no publisher has
	// answered for
	return a.latest
}

// resolve_version resolves a version or track to an AppVersion. A track
// resolves to the version its row names (track_version), which each check
// records from the publisher (app_published_record), so a binding to a track
// follows it; the version stored beside the track answers for a track the
// table does not know.
// Must be called with apps_lock held.
func (a *App) resolve_version(version, track string) *AppVersion {
	if track != "" {
		if tv := a.track(track); tv != "" {
			if av := a.track_version(tv); av != nil {
				return av
			}
		}
	}

	if version == "" {
		return nil
	}

	// Look up the version in the versions map
	if av, found := a.versions[version]; found {
		return av
	}

	return nil
}

// Check if user meets the app's requirements
func (av *AppVersion) user_allowed(user *User) bool {
	if av.Require.Role == "" {
		return true
	}
	if user == nil {
		return false
	}
	return user.Role == av.Require.Role
}

// visibility_timeout bounds a require.function call. Far below the app
// default: this runs while a page waits to render, so a check that cannot
// answer quickly is more useful as a refusal than as a stall.
const visibility_timeout = 5 * time.Second

// app_visible answers whether this app is offered to this user, running the
// app's own require.function to decide. Kept apart from user_allowed - a pure
// test of the manifest - because this one calls into Starlark and so must
// never run with apps_lock held: the call reaches service and path
// resolution, which take that same non-reentrant lock.
//
// The call runs as the app being tested, not as whoever asked. Permission
// grants are per app, so running it as the caller would mean the home screen
// needed the union of every app's visibility dependencies just to draw an
// icon grid.
//
// Every failure denies. A gate that opens when its authority is unreachable
// is the leak it exists to close, and an app whose gate cannot be evaluated
// is not usable anyway.
func app_visible(av *AppVersion, user *User) bool {
	if av == nil {
		return false
	}
	if av.Require.Function == "" {
		return true
	}
	// No app means no Starlark to ask and no identity to cache under.
	if user == nil || av.app == nil {
		return false
	}

	key := resolution_key{resolution_user_key(user), av.app.id}
	if allowed, ok := resolution_visibility.get(key); ok {
		return allowed
	}

	s := av.starlark()
	if !s.has(av.Require.Function) {
		info("App %s declares require function %q but does not define it", av.app.id, av.Require.Function)
		return visibility_unanswered(key, av)
	}
	s.timeout = visibility_timeout
	s.set("app", av.app)
	s.set("user", user)
	// Storage, not owner: the subject of the question is the caller, and
	// setting owner to the caller is the ambient-ownership shape.
	s.set("storage", user)
	// Marks every call made below this one as part of a visibility check, so
	// the app listings refuse to run the checks again rather than recursing
	// back through this function.
	s.set("visibility", true)

	value, err := s.call(av.Require.Function, nil)
	if err != nil {
		info("App %s require function %q failed: %v", av.app.id, av.Require.Function, err)
		return visibility_unanswered(key, av)
	}

	allowed := value != nil && bool(value.Truth())
	resolution_visibility.put(key, allowed, visibility_cache_ttl)
	return allowed
}

// visibility_unanswered decides what to do when the app could not be asked -
// its authority was unreachable, the call timed out, the function is missing.
//
// A user the app has admitted before keeps that answer: the check is the only
// way into the app, so treating a blip as a refusal locks people out of the
// console exactly when something is wrong, and a stale yes offers an icon,
// not access - the app's own handlers still gate every action. Someone with
// no earlier answer is refused, so an outage cannot admit anybody new. Either
// way it is held only for the short failure window, so a recovered authority
// is asked again soon.
func visibility_unanswered(key resolution_key, av *AppVersion) bool {
	allowed, seen := resolution_visibility.previous(key)
	if seen && allowed {
		info("App %s require function %q unanswered, keeping the previous approval", av.app.id, av.Require.Function)
	}
	answer := seen && allowed
	resolution_visibility.put(key, answer, visibility_cache_failure)
	return answer
}

// visibility_checking reports whether this thread is already inside a
// require.function call. The app listings deny rather than recurse when it is.
func visibility_checking(t *sl.Thread) bool {
	checking, _ := t.Local("visibility").(bool)
	return checking
}

// app_listed is app_visible for the three builtins that enumerate apps. They
// can be reached from inside a require.function - directly, or through a
// service call made by one - and asking the question again there recurses
// until the concurrency pool starves. An app that has a gate but cannot have
// it evaluated is not listed.
func app_listed(t *sl.Thread, av *AppVersion, user *User) bool {
	if av.Require.Function == "" {
		return true
	}
	if visibility_checking(t) {
		return false
	}
	return app_visible(av, user)
}

const (
	app_version_minimum = 2
	app_version_maximum = 4
)

// version_greater returns true if version a is greater than version b
// Versions are compared numerically by splitting on "." (e.g., "1.11" > "1.9")
func version_greater(a, b string) bool {
	parts_a := strings.Split(a, ".")
	parts_b := strings.Split(b, ".")
	for i := 0; i < len(parts_a) || i < len(parts_b); i++ {
		var num_a, num_b int
		if i < len(parts_a) {
			num_a, _ = strconv.Atoi(parts_a[i])
		}
		if i < len(parts_b) {
			num_b, _ = strconv.Atoi(parts_b[i])
		}
		if num_a > num_b {
			return true
		}
		if num_a < num_b {
			return false
		}
	}
	return false
}

// DefaultApp defines a default app and its permissions
type DefaultApp struct {
	ID          string
	Name        string
	Permissions []struct{ Permission, Object string }
}

var (
	// Default apps to install. Login, Menu, and Home must be first three (bootstrap depends on it), then alphabetical.
	apps_default = []DefaultApp{
		{"1FLjnMyW4ozYZhNMqkXTWYgjcoHA7Wif3B3UeAe45chxWnuP1F", "Login", []struct{ Permission, Object string }{
			// The consent page's choice of a home feed (decision 42).
			{"feeds/read", ""},
			{"feeds/write", ""},
			{"oauth/consent", ""},
			{"user/authentication/read", ""},
			{"user/authentication/write", ""},
		}},
		{"121eB4VBoaHhBQuBpwoNN7BVtACiEBHzvRLx1FtoHkKgyLBZQdN", "Menu", []struct{ Permission, Object string }{
			// The bell's push setup reads and writes the user's connected
			// accounts (VAPID key, list, add, remove). Those notifications
			// service functions are gated on accounts/* rather than
			// notifications/send, which does not describe what they touch.
			{"accounts/read", ""},
			{"accounts/write", ""},
			{"apps/read", ""},
			{"notifications/read", ""},
			{"notifications/send", ""},
			{"notifications/write", ""},
			{"permissions/read", ""},
			{"permissions/write", ""},
		}},
		{"12YGtmNxgihPn2cmNSpKfpViFWtWH25xYT7o6xKnTXCA2deNvjH", "Home", []struct{ Permission, Object string }{
			// The post-restore banner: a.user.restore() names the sign-ins to
			// re-link, so it sits behind the sign-in settings' read grant.
			{"user/authentication/read", ""},
		}},
		{"16MQ3jNWhdy2TaVv55kwxCn6QC8CM1y5W6tmFNkwkkEUtitukV", "Air", []struct{ Permission, Object string }{
			{"camera", ""},
		}},
		{"12kqLEaEE9L3mh6modywUmo8TC3JGi3ypPZR2N2KqAMhB3VBFdL", "Apps", []struct{ Permission, Object string }{
			{"apps/install", ""},
			{"apps/read", ""},
			{"apps/write", ""},
			{"permissions/read", ""},
			{"permissions/write", ""},
			{"user/apps/read", ""},
			{"user/apps/write", ""},
		}},
		// The url grant for an ICS subscription is the user's, asked for per
		// address.
		{"129RSyiQd49veEysf7x3EjB94yGfUU14TvyB2Cw1tSaH81pFYGm", "Calendars", []struct{ Permission, Object string }{
			// The birthdays calendar reads contacts through the people service.
			{"contacts/read", ""},
			{"entity/read", ""},
			// The CalDAV credential a device holds is a token the app mints.
			{"tokens/create", ""},
			// A linked calendar syncs through a connected account: listing
			// them, starting a grant on one, and using it.
			{"accounts/read", ""},
			{"accounts/write", ""},
			{"accounts/calendar", ""},
		}},
		{"1PfwgL5rwmRW9HNqX1UNfjubHue7JsbZG8ft3C1fUzxfZT1e92", "Chat", []struct{ Permission, Object string }{
			{"account", "*"},
			// The user's accounts on other networks, which conversations
			// belong to (the federation plan, phase 22).
			{"accounts/read", ""},
			// Relaying a group's members to Matrix and its people from
			// there back (phase 24).
			{"bridge/write", ""},
			{"contacts/read", ""},
			// The user's identity, for a direct message the engine hands chat
			// with no action or event to carry it.
			{"entity/read", ""},
			{"friends/read", ""},
			{"microphone", ""},
			// Whether the user is online, shared with their contacts as the
			// user allows.
			{"presence/read", ""},
		}},
		{"12bMvfv6pVEAVLzBjJuS55oPaZDL3qzoUAtBWB8iK2arTk8GQkr", "Chess", []struct{ Permission, Object string }{
			{"friends/read", ""},
		}},
		{"1WhnggfLs2d1iXHJ5zVhYFhiSdZibh6UzaoYMH91ZoAXGzj8Cv", "CRM", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"entity/read", ""},
			{"groups/read", ""},
		}},
		{"12254aHfG39LqrizhydT6iYRCTAZqph1EtAkVTR7DcgXZKWqRrj", "Feeds", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"account", "*"},
			{"accounts/ai", ""},
			{"accounts/read", ""},
			// Blocking and muting a person on another network from their
			// comment writes the user's own blocks and mutes.
			{"accounts/write", ""},
			// The contacts with a handle on another network, offered as
			// people to follow.
			{"contacts/read", ""},
			{"entity/read", ""},
			{"groups/read", ""},
			{"interests/read", ""},
			{"interests/write", ""},
			{"tokens/create", ""},
		}},
		{"12PGVUZUrLqgfqp1ovH8ejfKpAQq6uXbrcCqtoxWHjcuxWDxZbt", "Forums", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"account", "*"},
			{"accounts/ai", ""},
			{"accounts/read", ""},
			// Importing a Lemmy account's settings writes its instance blocks
			// to the user's own block list.
			{"accounts/write", ""},
			{"entity/read", ""},
			{"groups/read", ""},
			{"interests/read", ""},
			{"interests/write", ""},
			{"tokens/create", ""},
			// The step-up withdrawing a forum's community or deleting the
			// forum asks before its hosted group account goes: which factors
			// to check, checking each, and spending the proof - not
			// user/sessions/write, which revokes the user's sessions.
			{"user/authentication/read", ""},
			{"user/authentication/sign", ""},
			{"user/reauthentication/write", ""},
			{"user/verification/write", ""},
		}},
		{"12NgqPUqEPpSvh3aNCbn1r5wxHRRzTb8mjb3p4LdYFWoXM6qvJG", "Go", []struct{ Permission, Object string }{
			{"friends/read", ""},
		}},
		{"17Qx3vcsBJ6RcMhshTKfVSBPigPZUAaA52KkpCi4ZYFaekSgrY", "Help", nil},
		{"12Erusc4s59DJjqmDZXwPQ15ny4RKrRKFJg2DfAmi2unDGaghgq", "Market", nil},
		{"12ZwHwqDLsdN5FMLcHhWBrDwwYojNZ67dWcZiaynNFcjuHPnx2P", "Notifications", []struct{ Permission, Object string }{
			{"accounts/notify", ""},
			{"accounts/read", ""},
			{"accounts/write", ""},
			{"entity/read", ""},
			{"tokens/create", ""},
		}},
		{"1gGcjxdhV2VjuEMLs7UZiQwMaY2jvx1ARbu8g9uqM5QeS2vFJV", "People", []struct{ Permission, Object string }{
			// Chat's reachable and directory functions, which list the
			// user's accounts on other networks.
			{"accounts/read", ""},
			{"entity/read", ""},
			{"groups/read", ""},
			{"groups/write", ""},
			// Contacts on XMPP beside friends, invited and accepted as they
			// are, through the user's hosted XMPP accounts (phase 25).
			{"roster/read", ""},
			{"roster/write", ""},
			// The CardDAV credential a device holds is a token the app mints.
			{"tokens/create", ""},
			{"user/identity/write", ""},
			{"users/read", ""},
		}},
		{"12cTM7noFHaHkdv3JyWw3Dq9eP8iBaQFveu6JTrvVuuEEH8F8Bg", "Projects", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"entity/read", ""},
			{"groups/read", ""},
			{"repositories/read", ""},
			{"repositories/write", ""},
		}},
		{"12nG95Lzt5SbKcmAqweB3vEWcz6oXUd7i9vf3nCXfBxuyqG9wJ3", "Publisher", []struct{ Permission, Object string }{
			{"apps/install", ""},
			{"apps/read", ""},
			{"apps/write", ""},
			{"entity/read", ""},
		}},
		{"1SWnPXg9xpT2Cxemw2aw8CLZCP5yDatQ6ebF9dHoMTXQNFKLuw", "Repositories", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"entity/read", ""},
			{"groups/read", ""},
			{"tokens/create", ""},
		}},
		{"1FEuUQ9D5usB16Rb5d2QruSbVr6AYqaLkcu3DLhpqCA49VF8Ky", "Settings", []struct{ Permission, Object string }{
			{"accounts/read", ""},
			{"accounts/write", ""},
			{"apps/read", ""},
			{"documents/read", ""},
			{"documents/write", ""},
			{"domains/read", ""},
			{"domains/write", ""},
			{"entity/read", ""},
			// A hosted account's home feed, chosen on the Networks page.
			{"feeds/read", ""},
			{"feeds/write", ""},
			{"preferences/write", ""},
			{"interests/read", ""},
			{"interests/write", ""},
			{"notifications/read", ""},
			{"notifications/send", ""},
			{"notifications/write", ""},
			{"permissions/read", ""},
			{"server/read", ""},
			{"server/update", ""},
			{"settings/write", ""},
			{"user/authentication/read", ""},
			{"user/authentication/sign", ""},
			{"user/authentication/write", ""},
			{"user/close", ""},
			{"user/export", ""},
			{"user/identity/write", ""},
			{"user/reauthentication/write", ""},
			{"user/sessions/read", ""},
			{"user/sessions/write", ""},
			{"user/verification/write", ""},
			{"users/read", ""},
			{"users/write", ""},
		}},
		{"12sE7AoAuAdWVsMxDPVY3PDM6YXhbwYfytGeDRD1TD49pKAuhno", "Themes", nil},
		{"12QcwPkeTpYmxjaYXtA56ff5jMzJYjMZCmV5RpQR1GosFPRXDtf", "Wikis", []struct{ Permission, Object string }{
			{"access/read", ""},
			{"entity/read", ""},
			{"entity/sign", ""},
			{"groups/read", ""},
			{"tokens/create", ""},
		}},
		// Words signs each snapshot it relays with its writer's key, so a
		// player's copy of a game of three or four takes a move only from
		// the player it names (lib/starlark/games.star).
		{"12s6o3pyRNvDY6UbpjgidgibnYBKoLhak5mUUM9ZGLDnv6tmETy", "Words", []struct{ Permission, Object string }{
			{"entity/sign", ""},
			{"friends/read", ""},
		}},
	}
	// apps_bootstrap_ready is set by apps_manager once the apps a first visit
	// needs are loaded (apps_bootstrapped), and read by every request.
	apps_bootstrap_ready atomic.Bool
	apps                 = map[string]*App{}
	apps_lock            = &sync.Mutex{}

	// apps_dev_failed holds the directories of the development apps that
	// failed to load, under apps_lock. Such an app is still the one under
	// development, and apps_pin_default_services must not bind its services
	// to a published copy: a binding outlives the failure that prompted it,
	// so a server once started with a core too old for its development apps
	// routed their services to stale published copies for good. Each pass
	// reads their manifests again, so one repaired since is taken at its
	// word, and while one cannot be read at all its services are unknown and
	// the pass pins nothing.
	apps_dev_failed []string

	// internal_services maps a core service name to its built-in handler.
	// Populated once at startup when an internal app calls service(), never
	// written afterwards, so app_for_service can resolve core traffic directly.
	internal_services = map[string]*App{}

	api_app_package = sls.FromStringDict(sl.String("mochi.app.package"), sl.StringDict{
		"check":   sl.NewBuiltin("mochi.app.package.check", api_app_package_check),
		"create":  sl.NewBuiltin("mochi.app.package.create", api_app_package_create),
		"get":     sl.NewBuiltin("mochi.app.package.get", api_app_package_get),
		"install": sl.NewBuiltin("mochi.app.package.install", api_app_package_install),
	})

	api_app_class = sls.FromStringDict(sl.String("mochi.app.class"), sl.StringDict{
		"get":    sl.NewBuiltin("mochi.app.class.get", api_app_class_get),
		"set":    sl.NewBuiltin("mochi.app.class.set", api_app_class_set),
		"delete": sl.NewBuiltin("mochi.app.class.delete", api_app_class_delete),
		"list":   sl.NewBuiltin("mochi.app.class.list", api_app_class_list),
	})

	api_app_service = sls.FromStringDict(sl.String("mochi.app.service"), sl.StringDict{
		"get":    sl.NewBuiltin("mochi.app.service.get", api_app_service_get),
		"set":    sl.NewBuiltin("mochi.app.service.set", api_app_service_set),
		"delete": sl.NewBuiltin("mochi.app.service.delete", api_app_service_delete),
		"list":   sl.NewBuiltin("mochi.app.service.list", api_app_service_list),
	})

	api_app_path = sls.FromStringDict(sl.String("mochi.app.path"), sl.StringDict{
		"get":    sl.NewBuiltin("mochi.app.path.get", api_app_path_get),
		"set":    sl.NewBuiltin("mochi.app.path.set", api_app_path_set),
		"delete": sl.NewBuiltin("mochi.app.path.delete", api_app_path_delete),
		"list":   sl.NewBuiltin("mochi.app.path.list", api_app_path_list),
	})

	api_app_version = sls.FromStringDict(sl.String("mochi.app.version"), sl.StringDict{
		"download": sl.NewBuiltin("mochi.app.version.download", api_app_version_download),
		"get":      sl.NewBuiltin("mochi.app.version.get", api_app_version_get),
		"list":     sl.NewBuiltin("mochi.app.version.list", api_app_version_list),
		"refresh":  sl.NewBuiltin("mochi.app.version.refresh", api_app_version_refresh),
		"set":      sl.NewBuiltin("mochi.app.version.set", api_app_version_set),
	})

	api_app_track = sls.FromStringDict(sl.String("mochi.app.track"), sl.StringDict{
		"list": sl.NewBuiltin("mochi.app.track.list", api_app_track_list),
		"set":  sl.NewBuiltin("mochi.app.track.set", api_app_track_set),
	})

	api_app_asset = sls.FromStringDict(sl.String("mochi.app.asset"), sl.StringDict{
		"contains": sl.NewBuiltin("mochi.app.asset.contains", api_app_asset_contains),
		"exists":   sl.NewBuiltin("mochi.app.asset.exists", api_app_asset_exists),
		"list":     sl.NewBuiltin("mochi.app.asset.list", api_app_asset_list),
		"read":     sl.NewBuiltin("mochi.app.asset.read", api_app_asset_read),
	})

	api_app = sls.FromStringDict(sl.String("mochi.app"), sl.StringDict{
		"asset":    api_app_asset,
		"class":    api_app_class,
		"cleanup":  sl.NewBuiltin("mochi.app.cleanup", api_app_cleanup),
		"get":      sl.NewBuiltin("mochi.app.get", api_app_get),
		"icons":    sl.NewBuiltin("mochi.app.icons", api_app_icons),
		"label":    sl.NewBuiltin("mochi.app.label", api_app_label),
		"language": sl.NewBuiltin("mochi.app.language", api_app_language),
		"list":     sl.NewBuiltin("mochi.app.list", api_app_list),
		"package":  api_app_package,
		"path":     api_app_path,
		"presets":  sl.NewBuiltin("mochi.app.presets", api_app_presets),
		"remove":   sl.NewBuiltin("mochi.app.remove", api_app_remove),
		"service":  api_app_service,
		"services": sl.NewBuiltin("mochi.app.services", api_app_services),
		"themes":   sl.NewBuiltin("mochi.app.themes", api_app_themes),
		"track":    api_app_track,
		"url":      sl.NewBuiltin("mochi.app.url", api_app_url),
		"address":  sl.NewBuiltin("mochi.app.address", api_app_address),
		"version":  api_app_version,
	})
)

// Get existing app, loading it into memory as new internal app if necessary.
// The lookup and the insert share one hold of apps_lock, so two callers
// registering the same id at once end with one App.
func app(id string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	a, found := apps[id]
	if !found {
		a = &App{id: id, fingerprint: fingerprint(id), versions: make(map[string]*AppVersion), development: true}
		a.internal = &AppVersion{}
		a.internal.app = a
		a.internal.Actions = make(map[string]AppAction)
		a.internal.Events = make(map[string]AppEvent)
		apps[id] = a
	}
	return a
}

// Get existing external app, or create a new one for loading Starlark apps.
// One hold of apps_lock covers the lookup and the insert: two installs of a
// new app at once otherwise each made an App, and the version loaded into the
// one the second insert replaced was lost from routing.
func app_external(id string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	a, found := apps[id]
	if !found {
		a = &App{id: id, fingerprint: fingerprint(id), versions: make(map[string]*AppVersion)}
		apps[id] = a
	}
	return a
}

// Get an app by id, fingerprint, or path
func app_by_any(user *User, s string) *App {
	if s == "" {
		return nil
	}

	// Check for id
	apps_lock.Lock()
	a, ok := apps[s]
	apps_lock.Unlock()
	if ok {
		return a
	}

	fp := fingerprint_no_hyphens(s)
	apps_lock.Lock()
	defer apps_lock.Unlock()
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil {
			continue
		}

		// Check for fingerprint, with or without hyphens
		if fingerprint_no_hyphens(a.fingerprint) == fp {
			return a
		}

		// Check for path
		for _, p := range av.Paths {
			if p == s {
				return a
			}
		}
	}

	return nil
}

// app_by_root is the app that handles the root path, resolved as any path is
// (app_for_path): the user's binding, the server's, then the first app that
// declares it. The root frame's token is minted through the same resolution
// (/_/token for the empty app), so the page and its token always name one app;
// this used to take whichever app declaring "" the map gave first.
func app_by_root(user *User) *App {
	return app_for_path(user, "")
}

// app_check_install is app_refresh for the scheduled checks: whether the
// publisher answered. A download that fails is tried again at the next check.
func app_check_install(id string) bool {
	return app_refresh(id).answered
}

// app_checked is what app_refresh did: whether the publisher answered, and the
// versions its tracks name that were downloaded and those whose download
// failed.
type app_checked struct {
	answered  bool
	installed []string
	failed    []string
}

// app_refresh brings an app up to date with its publisher: asks it for its
// tracks, downloads the version each names that is not installed, the default
// track's first, so switching track needs no download, and records what it
// answered (app_published_record), which the server's own version and every
// binding to a track then follow. A track is recorded only once the server
// holds its version: one whose download failed keeps the version it named
// before, and the default stays as recorded before while its version is not
// held, so nothing follows a version the server cannot run until a later check
// downloads it.
func app_refresh(id string) app_checked {
	if !valid(id, "entity") {
		debug("App %q ignoring install status", id)
		return app_checked{answered: true, installed: []string{}, failed: []string{}}
	}

	tracks, default_track, default_version, ok := app_check_version(id)
	if !ok {
		return app_checked{installed: []string{}, failed: []string{}}
	}

	checked := app_checked{answered: true, installed: []string{}, failed: []string{}}
	names := []string{}
	for _, version := range tracks {
		if version != default_version && !slices.Contains(names, version) {
			names = append(names, version)
		}
	}
	slices.SortFunc(names, version_order)
	for _, version := range append([]string{default_version}, names...) {
		if app_has_version(id, version) {
			continue
		}
		debug("App %q downloading version %q", id, version)
		if app_download_version(id, version) && app_has_version(id, version) {
			checked.installed = append(checked.installed, version)
		} else {
			checked.failed = append(checked.failed, version)
		}
	}

	db := db_apps()
	recorded := map[string]string{}
	for name, version := range tracks {
		if app_has_version(id, version) {
			recorded[name] = version
		} else if row, _ := db.row("select version from tracks where app=? and track=?", id, name); row != nil {
			recorded[name] = row_string(row, "version")
		}
	}
	if !app_has_version(id, default_version) {
		default_track, default_version = "", ""
		if row, _ := db.row("select track, version from published where app=?", id); row != nil {
			default_track, default_version = row_string(row, "track"), row_string(row, "version")
		}
	}
	app_published_record(id, recorded, default_track, default_version)
	return checked
}

// app_published_record records what an app's publisher answered at a check:
// the version each of its tracks names, in place of the tracks recorded before,
// and the track it names the default with that track's version. Each track is
// written before those it no longer names go, so a reader never finds one
// missing that the answer names.
func app_published_record(id string, tracks map[string]string, track, version string) {
	db := db_apps()
	for name, v := range tracks {
		db.exec("replace into tracks (app, track, version) values (?, ?, ?)", id, name, v)
	}
	rows, _ := db.rows("select track from tracks where app=?", id)
	for _, row := range rows {
		if name := row_string(row, "track"); tracks[name] == "" {
			db.exec("delete from tracks where app=? and track=?", id, name)
		}
	}
	db.exec("replace into published (app, track, version) values (?, ?, ?)", id, track, version)
	resolution_invalidate() // the publisher's tracks and default changed
}

// app_publisher_recorded is the publisher an app's installed versions record
// (app_install), the highest version's where several do, or "".
func app_publisher_recorded(id string) string {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	a := apps[id]
	if a == nil {
		return ""
	}
	highest, peer := "", ""
	for v, av := range a.versions {
		if av.Publisher.Peer != "" && (highest == "" || version_greater(v, highest)) {
			highest, peer = v, av.Publisher.Peer
		}
	}
	return peer
}

// app_publisher_open opens a request to an app's publisher: at peer, a libp2p
// id or a publisher entity, when one is named, and otherwise wherever the
// directory locates the app's entity, then the project's publisher. The stream
// handshake makes the answering host prove it holds the app's id, so where to
// ask never decides what may be served. A var so a test can stand in for the
// publisher.
var app_publisher_open = func(id, peer, event string, request map[string]any) (*Stream, error) {
	if peer != "" {
		target := peer
		if valid(target, "entity") {
			target = entity_peer(target, "server")
			if target == "" {
				return nil, fmt.Errorf("publisher entity %q not found in directory", peer)
			}
		}
		return stream_to_peer(context.Background(), target, "", id, "publisher", event, "", nil, request)
	}
	s, err := stream(context.Background(), "", id, "publisher", event, "", nil, request)
	if err != nil {
		// Cold-start fallback: a freshly installed server has no directory
		// yet, so it asks the project's publisher for the apps it needs.
		s, err = stream_to_peer(context.Background(), peer_default_publisher, "", id, "publisher", event, "", nil, request)
	}
	return s, err
}

// app_publisher_ask opens a request to an app's publisher, and answers the
// publisher an installed version should record. A peer the caller names is the
// only one asked. Otherwise the publisher the installed versions record is
// asked first - an app installed by link is listed nowhere else - then
// wherever the directory and the project's publisher say (app_publisher_open).
func app_publisher_ask(id, event string, request map[string]any, peer string) (*Stream, string, error) {
	if peer != "" {
		s, err := app_publisher_open(id, peer, event, request)
		return s, peer, err
	}
	recorded := app_publisher_recorded(id)
	if recorded != "" {
		if s, err := app_publisher_open(id, recorded, event, request); err == nil {
			return s, recorded, nil
		}
	}
	s, err := app_publisher_open(id, "", event, request)
	return s, recorded, err
}

// tracks_maximum is the most tracks a publisher's version answer may name.
const tracks_maximum = 32

// Check all track versions of an app on the remote server
// Returns: tracks map (track->version), default track name, default version, success
func app_check_version(id string) (map[string]string, string, string, bool) {
	// Empty content: no track lets the publisher use its default_track.
	s, _, err := app_publisher_ask(id, "version", map[string]any{}, "")
	if err != nil {
		return nil, "", "", false
	}
	defer s.close()

	resp, err := s.read_content()
	if err != nil {
		debug("%v", err)
		return nil, "", "", false
	}
	status, _ := resp["status"].(string)
	if status != "200" {
		return nil, "", "", false
	}

	v, err := s.read_content()
	if err != nil {
		debug("%v", err)
		return nil, "", "", false
	}

	// Parse default track and version (always present for backward compat)
	default_track, _ := v["default_track"].(string)
	default_version, _ := v["version"].(string)
	if !valid(default_version, "version") {
		return nil, "", "", false
	}
	if !valid(default_track, "constant") {
		default_track = ""
	}

	// Build tracks map from tracks array. Every distinct version a track names
	// is downloaded and each track recorded, so a publisher may name no more
	// than tracks_maximum of them; its default track is kept past the bound.
	tracks := make(map[string]string)
	if tracks_array, ok := v["tracks"].([]any); ok {
		for _, t := range tracks_array {
			track, version := app_track_entry(t)
			if !valid(track, "constant") || !valid(version, "version") {
				continue
			}
			if _, held := tracks[track]; !held && track != default_track && len(tracks) >= tracks_maximum {
				continue
			}
			tracks[track] = version
		}
	}

	return tracks, default_track, default_version, true
}

// app_track_entry reads one entry of a publisher's tracks array. A map nested
// in a CBOR segment decodes with interface keys, not string ones.
func app_track_entry(entry any) (track, version string) {
	switch m := entry.(type) {
	case map[any]any:
		track, _ = m["track"].(string)
		version, _ = m["version"].(string)
	case map[string]any:
		track, _ = m["track"].(string)
		version, _ = m["version"].(string)
	}
	return track, version
}

// Check if a specific version of an app is already installed
func app_has_version(id, version string) bool {
	apps_lock.Lock()
	a := apps[id]
	apps_lock.Unlock()
	if a == nil {
		return false
	}
	apps_lock.Lock()
	_, exists := a.versions[version]
	apps_lock.Unlock()
	return exists
}

// app_download_locks holds a mutex per release zip being downloaded.
var app_download_locks sync.Map

// app_download_offset is how much of a release an interrupted download left at
// partial, to ask the publisher for the rest: 0 when there is none.
func app_download_offset(partial string) int64 {
	information, err := os.Stat(partial)
	if err != nil || !information.Mode().IsRegular() {
		return 0
	}
	return information.Size()
}

// app_archive_maximum is the largest archive an app may come in: a download
// takes no more, and an install refuses one that is larger, so a publisher
// cannot accept a release no server could then fetch. A var so a test can
// lower it.
var app_archive_maximum int64 = 3 << 30

// app_download_receive writes a publisher's answer to a release request to
// zip, by way of zip.partial, as attachments are resumed: the answer echoes the
// offset it was asked for when it sends from there, and the body is then
// appended to what the partial holds; an answer that echoes nothing is the
// whole file, from an older publisher or one that could not resume, and starts
// the partial again. An echo of another offset is a body this partial cannot
// take, so the partial goes and the next attempt starts over. A body cut short
// is kept to resume from: a publisher whose send fails ends the stream as
// cleanly as one that finished, so the size it names for the whole release
// decides, where it names one. What the partial may hold is bounded by that
// size and by app_archive_maximum, and a body that would carry it past either
// is refused and the partial removed: a publisher answering with an endless
// body would otherwise fill the volume. A release named as larger than that is
// refused before any of it is read, or each check would fetch as much as the
// bound allows and throw it away. The result is checked as a whole when
// it is installed (app_install), so a resumed release is trusted no more than
// one downloaded in one go.
func app_download_receive(zip string, offset int64, response map[string]any, body io.Reader) bool {
	partial := zip + ".partial"
	size, sized := app_download_echo(response["size"])
	if sized && size > app_archive_maximum {
		info("App release %q refused: it is %d bytes, over the limit of %d", filepath.Base(zip), size, app_archive_maximum)
		_ = os.Remove(partial)
		return false
	}
	echoed, has := app_download_echo(response["offset"])
	if has && (offset <= 0 || echoed != offset) {
		_ = os.Remove(partial)
		return false
	}
	if err := os.MkdirAll(filepath.Dir(partial), 0755); err != nil {
		warn("Unable to create directory for %q: %v", partial, err)
		return false
	}
	flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	held := int64(0)
	if has {
		flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
		held = app_download_offset(partial)
	}
	limit := app_archive_maximum
	if sized && size < limit {
		limit = size
	}
	room := limit - held
	if room < 0 {
		_ = os.Remove(partial)
		return false
	}
	file, err := os.OpenFile(partial, flags, 0644)
	if err != nil {
		warn("Unable to open %q for writing: %v", partial, err)
		return false
	}
	written, err := io.Copy(file, io.LimitReader(body, room+1))
	if written > room {
		_ = file.Close()
		_ = os.Remove(partial)
		return false
	}
	if err != nil {
		_ = file.Close()
		return false
	}
	if err := file.Close(); err != nil {
		return false
	}
	if sized && app_download_offset(partial) < size {
		return false
	}
	if err := os.Rename(partial, zip); err != nil {
		_ = os.Remove(partial)
		return false
	}
	return true
}

// app_download_echo reads the offset an answer echoes, and whether it echoed
// one at all.
func app_download_echo(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case uint64:
		return int64(v), true
	case int:
		return int64(v), true
	case float64:
		return int64(v), true
	}
	return 0, false
}

// apps_contained reports whether path lies strictly below root, judged on the
// cleaned paths in the platform's own separator: a "/" appended to a cleaned
// root never matches on Windows, where Clean writes "\".
func apps_contained(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) && !filepath.IsAbs(relative)
}

// Download and install a specific version of an app, without activating it. An
// optional peer (libp2p id or entity id) names where to ask for an app the
// directory does not list; the stream handshake still proves the host holds id.
// Without one, the publisher the installed versions record is asked first
// (app_publisher_ask). The installed version records the publisher, so a later
// check or upgrade knows where to ask.
func app_download_version(id, version string, peer ...string) bool {
	debug("App %q downloading version %q", id, version)

	zip := fmt.Sprintf("%s/tmp/app_%s_%s.zip", cache_dir, id, version)
	// Defence in depth: version is validated by valid(..., "version"), but
	// this path is built with Sprintf, so confirm it stays under cache_dir/tmp.
	if !apps_contained(fmt.Sprintf("%s/tmp", cache_dir), zip) {
		return false
	}
	// One download of a version at a time: two would write one partial. One
	// that waited here for another finds the version installed by it.
	lock, _ := app_download_locks.LoadOrStore(zip, &sync.Mutex{})
	lock.(*sync.Mutex).Lock()
	defer lock.(*sync.Mutex).Unlock()
	if app_has_version(id, version) {
		return true
	}

	request := map[string]any{"version": version}
	// What an interrupted download left is asked for from where it ends
	// (app_download_receive).
	offset := app_download_offset(zip + ".partial")
	if offset > 0 {
		request["offset"] = offset
	}
	named := ""
	if len(peer) > 0 {
		named = peer[0]
	}
	s, publisher, err := app_publisher_ask(id, "get", request, named)
	if err != nil {
		debug("App %q download stream failed: %v", id, err)
		return false
	}
	defer s.close()

	response, err := s.read_content()
	if err != nil {
		return false
	}
	status, _ := response["status"].(string)
	if status != "200" {
		debug("App %q download failed with status %q", id, status)
		return false
	}

	if !app_download_receive(zip, offset, response, s.raw_reader()) {
		debug("App %q version %q not downloaded; %d bytes kept to resume from", id, version, app_download_offset(zip+".partial"))
		return false
	}

	// The archive is unpacked into the version's directory, so it goes either
	// way: kept, every release installed stayed in the cache for a week.
	av, err := app_install(id, version, zip, false, publisher)
	_ = os.Remove(zip)
	if err != nil {
		return false
	}

	a := app_external(id)
	a.load_version(av)
	debug("App %q version %q installed", id, version)
	return true
}

// app_for_service finds the best app for a service with user preferences.
// Resolution order:
// 1. User's binding (if user is not nil)
// 2. System binding (in apps.db)
// 3. Fallback: First app that declares this service (dev apps first, then by install time)
func app_for_service(user *User, service string) *App {
	// 0. Core internal services (replication, directory, peers) resolve
	// directly to their built-in handler, so a user-installed app cannot shadow
	// one by declaring its name, and core P2P skips the fallback scan.
	if a := internal_service_app(service); a != nil {
		return a
	}

	// The remaining steps hit the DB (per-user and system bindings) and
	// may scan every installed app (fallback); on the per-event routing
	// path that cost dominates. Serve from the service cache when fresh.
	key := resolution_key{resolution_user_key(user), service}
	if a, ok := resolution_services.get(key); ok {
		return a
	}
	a := app_for_service_resolve(user, service)
	// Only a positive resolution is cached. The service is peer-chosen on
	// every inbound frame, so caching misses lets one stream mint an entry per
	// frame in a map that only a configuration write clears.
	if a != nil {
		resolution_services.put(key, a)
	}
	return a
}

// app_for_service_resolve resolves the handler app from its inputs,
// without consulting the cache. See app_for_service for the order.
func app_for_service_resolve(user *User, service string) *App {
	// 1. Check user's binding
	if user != nil {
		if app_id := user.service_app(service); app_id != "" {
			if a := app_by_id(app_id); a != nil {
				return a
			}
		}
	}

	// 2. Check system binding
	if app_id := apps_service_get(service); app_id != "" {
		if a := app_by_id(app_id); a != nil {
			return a
		}
	}

	// 3. Fallback: First app that declares this service
	if a := app_for_service_fallback(user, service); a != nil {
		return a
	}

	// 4. Handle app entity ID as service (e.g. attachment sync from published apps)
	a := app_by_id(service)
	if a == nil {
		return nil
	}
	// If a published app was found, check if a dev app provides the same service
	if !a.development {
		av := a.active(user)
		if av != nil {
			for _, s := range av.Services {
				if dev := app_for_service_fallback(user, s); dev != nil && dev.development {
					debug("app_for_service: published app %q -> dev app %q for service %q", a.id, dev.id, s)
					return dev
				}
			}
		}
	}
	return a
}

// app_services returns the services this app is the active handler for
func app_services(a *App, user *User) []string {
	av := a.active(user)
	if av == nil {
		return nil
	}
	var result []string
	for _, s := range av.Services {
		if resolved := app_for_service(user, s); resolved != nil && resolved.id == a.id {
			result = append(result, s)
		}
	}
	return result
}

// internal_service_app returns the built-in app handling a core internal
// service, or nil. The map is written only at startup, so this locked read
// never nests with the locks app_for_service's other steps take.
func internal_service_app(service string) *App {
	apps_lock.Lock()
	a := internal_services[service]
	apps_lock.Unlock()
	return a
}

// app_for_service_fallback finds the first app that declares a service.
// Dev apps (non-entity IDs) take precedence, then ordered by install time.
func app_for_service_fallback(user *User, service string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()

	var candidates []*App
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil {
			continue
		}
		for _, s := range av.Services {
			if s == service {
				candidates = append(candidates, a)
				break
			}
		}
	}

	return app_select_best(candidates)
}

// app_login_path is the URL path the login app is served at, named by the
// login_app setting (default "login"). Resolving by path rather than app id
// keeps it the same on development and published installs (#414).
func app_login_path() string {
	return setting_effective("login_app")
}

// app_login resolves the app bound to the login role: the app serving
// app_login_path. This is the app the auth gates exempt (it owns the
// interstitial pages) and the landing served to unauthenticated users.
func app_login() *App {
	return app_for_path(nil, app_login_path())
}

// app_is_login reports whether a is the bound login app. The gates that
// exempt the login app (pending, account-closing,
// identity-required) redirect INTO its interstitial pages, so the login
// app must never be gated against itself — matching by the resolved app
// rather than an id literal is what keeps that from looping on a
// published install (ticket #414).
func app_is_login(a *App) bool {
	if a == nil {
		return false
	}
	l := app_login()
	return l != nil && l.id == a.id
}

// app_login_route is the absolute URL of one of the login app's
// interstitial pages (restore, closing, identity) — the
// targets the auth gates redirect a browser to. The page names are
// fixed conventions; only the login app's path varies.
func app_login_route(name string) string {
	return "/" + app_login_path() + "/" + name
}

// app_login_owns reports whether a request path, given as the segments routing
// reads (web_segments), is the login app's: its first segment is the login
// path, which is one segment (the apppath pattern). Judged on the escaped
// segments, as web_path routes, so "/login%2Fx" - routed to the root app with
// "login/x" as its first segment - is not exempted as the login app's.
func app_login_owns(segments []string) bool {
	p := app_login_path()
	if len(segments) == 0 {
		return p == ""
	}
	return segments[0] == p
}

// app_for_path finds the best app for a URL path with user preferences.
// Resolution order:
// 1. User's binding (if user is not nil)
// 2. System binding (in apps.db)
// 3. Fallback: First app that declares this path (dev apps first, then by install time)
func app_for_path(user *User, path string) *App {
	// The steps below hit the DB (per-user and system bindings) and may
	// scan every installed app (fallback); on the per-request routing path
	// that cost dominates. Serve from the path cache when fresh.
	key := resolution_key{resolution_user_key(user), path}
	if a, ok := resolution_paths.get(key); ok {
		return a
	}
	a := app_for_path_resolve(user, path)
	resolution_paths.put(key, a)
	return a
}

// app_for_path_resolve resolves the handler app from its inputs, without
// consulting the cache. See app_for_path for the order.
func app_for_path_resolve(user *User, path string) *App {
	// 1. Check user's binding
	if user != nil {
		if app_id := user.path_app(path); app_id != "" {
			if a := app_by_id(app_id); a != nil {
				return a
			}
		}
	}

	// 2. Check system binding
	if app_id := apps_path_get(path); app_id != "" {
		if a := app_by_id(app_id); a != nil {
			return a
		}
	}

	// 3. Fallback: First app that declares this path
	return app_for_path_fallback(user, path)
}

// app_for_path_fallback finds the first app that declares a path.
// Dev apps (non-entity IDs) take precedence, then ordered by install time.
func app_for_path_fallback(user *User, path string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()

	var candidates []*App
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil {
			continue
		}
		for _, p := range av.Paths {
			if p == path {
				candidates = append(candidates, a)
				break
			}
		}
	}

	return app_select_best(candidates)
}

// engine_functions names, for each manifest function a protocol engine hands
// to an app, the services whose apps take it; a key ending in "/" stands for
// every function under it. Core names the service, never the receiving app's
// manifest: any installed app can declare any function or service, and a
// user's data for a service belongs to the app they, or failing that the
// server, bind it to, where their P2P events for it go too (event_target). A
// function not named here goes to no app.
var engine_functions = map[string][]string{
	"activitypub/profile": {"people"},
	"activitypub/receive": {"feeds", "forums", "chat"},
	"atproto/featured":    {"feeds"},
	"atproto/skeleton":    {"feeds"},
	"atproto/written":     {"feeds"},
	"bridge/receive":      {"chat"},
	"direct/":             {"chat"},
	"lemmy/":              {"forums"},
	"linked/accept":       {"chat"},
	"linked/archive":      {"chat"},
	"linked/receive":      {"chat"},
	"mastodon/":           {"feeds"},
	"profile/accounts":    {"friends"},
	"profile/media":       {"people"},
	"xmpp/friends":        {"friends"},
	"xmpp/roster":         {"contacts"},
}

// engine_services are the services whose apps take a manifest function, by
// engine_functions: its own entry, else the entry for its first segment.
func engine_services(name string) []string {
	if services, found := engine_functions[name]; found {
		return services
	}
	if slash := strings.Index(name, "/"); slash > 0 {
		return engine_functions[name[:slash+1]]
	}
	return nil
}

// apps_for_function are the apps a protocol engine hands a manifest function
// to for a user: for each of the function's services, the app it resolves to
// (app_for_service), when that app declares the function, each app once.
// Declaring the function is not enough to be handed it, as an installed app
// is active for every user of the server.
func apps_for_function(user *User, name string) []*App {
	var found []*App
	for _, service := range engine_services(name) {
		a := app_for_service(user, service)
		if a == nil || slices.Contains(found, a) {
			continue
		}
		av := a.active(user)
		if av == nil {
			continue
		}
		if _, declared := av.Functions[name]; !declared {
			continue
		}
		found = append(found, a)
	}
	return found
}

// app_for_function is the app a protocol engine hands a manifest function of
// one service to for a user (apps_for_function), or nil.
func app_for_function(user *User, name string) *App {
	if found := apps_for_function(user, name); len(found) > 0 {
		return found[0]
	}
	return nil
}

// app_declares_class returns true if the app's active version declares the given class.
func app_declares_class(app *App, user *User, class string) bool {
	av := app.active(user)
	if av == nil {
		return false
	}
	for _, c := range av.Classes {
		if c == class {
			return true
		}
	}
	return false
}

// app_shares_class reports whether an app has opened a class to co-creation.
// Read from the app's own manifest, like app_declares_class - which is safe
// only because entity_class_shared requires it of the class's HANDLER as well,
// and the handler is resolved from bindings the app does not control.
func app_shares_class(app *App, user *User, class string) bool {
	av := app.active(user)
	if av == nil {
		return false
	}
	for _, c := range av.Shared {
		if c == class {
			return true
		}
	}
	return false
}

// class_app_for finds the best app for a class with user preferences.
// Resolution order:
// 1. User's binding (if user is not nil)
// 2. System binding (in apps.db)
// 3. Fallback: First app that declares this class (dev apps first, then by install time)
func class_app_for(user *User, class string) *App {
	// The steps below hit the DB (per-user and system bindings) and may
	// scan every installed app (fallback). Serve from the class cache when
	// fresh.
	key := resolution_key{resolution_user_key(user), class}
	if a, ok := resolution_classes.get(key); ok {
		return a
	}
	a := class_app_resolve(user, class)
	resolution_classes.put(key, a)
	return a
}

// class_app_resolve resolves the handler app from its inputs, without
// consulting the cache. See class_app_for for the order.
func class_app_resolve(user *User, class string) *App {
	// 1. Check user's binding
	if user != nil {
		if app_id := user.class_app(class); app_id != "" {
			if a := app_by_id(app_id); a != nil {
				return a
			}
		}
	}

	// 2. Check system binding
	if app_id := apps_class_get(class); app_id != "" {
		if a := app_by_id(app_id); a != nil {
			return a
		}
	}

	// 3. Fallback: First app that declares this class
	return class_app_fallback(user, class)
}

// class_app_fallback finds the first app that declares a class.
// Dev apps (non-entity IDs) take precedence, then ordered by install time.
func class_app_fallback(user *User, class string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()

	var candidates []*App
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil {
			continue
		}
		for _, c := range av.Classes {
			if c == class {
				candidates = append(candidates, a)
				break
			}
		}
	}

	return app_select_best(candidates)
}

// app_select_best selects the best app from candidates.
// Dev apps (non-entity IDs) take precedence, then ordered by install time.
func app_select_best(candidates []*App) *App {
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		return candidates[0]
	}

	// Separate dev apps from published apps
	var dev, published []*App
	for _, a := range candidates {
		if a.development {
			dev = append(dev, a)
		} else {
			published = append(published, a)
		}
	}

	// Dev apps take precedence
	if len(dev) > 0 {
		candidates = dev
	} else {
		candidates = published
	}

	// Earliest install time wins, ties settled on the id. Ties are the common case
	// - a default app set installs in one batch - and map order is randomised, but
	// entity_class_owned decides ownership from this answer.
	var best *App
	var best_time int64 = 0
	for _, a := range candidates {
		installed := apps_installed(a.id)
		switch {
		case best == nil:
		case installed > 0 && best_time == 0:
		case installed > 0 && installed < best_time:
		case installed == best_time && a.id < best.id:
		default:
			continue
		}
		best = a
		best_time = installed
	}

	// If no install time recorded, just return the first
	if best == nil && len(candidates) > 0 {
		best = candidates[0]
	}

	// Log warning if there are conflicts
	if len(candidates) > 1 {
		var ids []string
		for _, a := range candidates {
			ids = append(ids, a.id)
		}
		debug("App conflict: multiple apps claim same resource, using %q (others: %v)", best.id, ids)
	}

	return best
}

// Global binding functions for apps.db

// apps_class_get returns the app ID bound to a class, or empty string if not set
func apps_class_get(class string) string {
	db := db_apps()
	row, _ := db.row("select app from classes where class = ?", class)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// apps_class_set binds a class to an app ID.
func apps_class_set(class, app string) {
	db := db_apps()
	db.exec("replace into classes (class, app) values (?, ?)", class, app)
	resolution_invalidate() // system class binding changed
}

// apps_class_delete removes a class binding. Emits a system-set with
// empty value (the receiver treats empty as "removed").
func apps_class_delete(class string) {
	db := db_apps()
	db.exec("delete from classes where class = ?", class)
	resolution_invalidate() // system class binding removed
}

// apps_service_get returns the app ID bound to a service, or empty string if not set
func apps_service_get(service string) string {
	db := db_apps()
	row, _ := db.row("select app from services where service = ?", service)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// apps_service_set binds a service to an app ID. Emits system-set.
func apps_service_set(service, app string) {
	db := db_apps()
	db.exec("replace into services (service, app) values (?, ?)", service, app)
	resolution_invalidate() // system service binding changed
}

// apps_service_delete removes a service binding (empty-value op).
func apps_service_delete(service string) {
	db := db_apps()
	db.exec("delete from services where service = ?", service)
	resolution_invalidate() // system service binding removed
}

// apps_path_get returns the app ID bound to a path, or empty string if not set
func apps_path_get(path string) string {
	db := db_apps()
	row, _ := db.row("select app from paths where path = ?", path)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// apps_path_set binds a path to an app ID, which then holds it among the
// published apps declaring it (apps_paths_settle).
func apps_path_set(path, app string) {
	db := db_apps()
	db.exec("replace into paths (path, app) values (?, ?)", path, app)
	apps_paths_settle() // system path binding changed
}

// apps_path_delete removes a path binding; the app installed first among
// those declaring the path holds it again.
func apps_path_delete(path string) {
	db := db_apps()
	db.exec("delete from paths where path = ?", path)
	apps_paths_settle() // system path binding removed
}

// apps_record stamps an app's install timestamp, once - load_version runs on
// every startup load, not only on install, and app_select_best breaks path and
// class ties on the earliest install winning.
func apps_record(app string) {
	db := db_apps()
	db.exec("insert into apps (app, installed) values (?, ?) on conflict(app) do nothing", app, now())
}

// apps_installed returns the installation timestamp for an app, or 0 if not recorded
func apps_installed(app string) int64 {
	db := db_apps()
	row, _ := db.row("select installed from apps where app = ?", app)
	if row == nil {
		return 0
	}
	return row["installed"].(int64)
}

// Install an app from a zip file, but do not load it
func app_install(id string, version string, file string, check_only bool, peer ...string) (*AppVersion, error) {
	if version == "" {
		debug("App %q installing from %q", id, file)
	} else {
		debug("App %q installing version %q from %q", id, version, file)
	}
	if information, err := os.Stat(file); err == nil && information.Size() > app_archive_maximum {
		info("App archive refused: it is %d bytes, over the limit of %d", information.Size(), app_archive_maximum)
		return nil, fmt.Errorf("archive is %d bytes, over the limit of %d", information.Size(), app_archive_maximum)
	}
	if err := os.MkdirAll(filepath.Join(data_dir, "tmp"), 0755); err != nil {
		return nil, fmt.Errorf("unable to create tmp dir: %w", err)
	}
	tmp := filepath.Join(data_dir, "tmp", fmt.Sprintf("app_install_%s_%s", id, random_alphanumeric(8)))
	err := unzip(file, tmp, unzip_maximum_bytes)
	if err != nil {
		info("App unzip failed: %v", err)
		_ = os.RemoveAll(tmp)
		return nil, err
	}

	av, err := app_read(id, tmp)
	if err != nil {
		info("App read failed: %v", err)
		_ = os.RemoveAll(tmp)
		return nil, err
	}

	// .compressed holds the copies core makes of a version's files and sends
	// in their place. A package's own would reach brotli clients with bytes no
	// one inspected: only core writes there.
	if err := os.RemoveAll(filepath.Join(tmp, ".compressed")); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, err
	}
	// The install's own mark, which a package's copy must not stand in for.
	if err := app_version_mark(tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, err
	}

	if version != "" && version != av.Version {
		_ = os.RemoveAll(tmp)
		return nil, fmt.Errorf("Specified version does not match file version")
	}

	if check_only {
		debug("App %q not installing", id)
		_ = os.RemoveAll(tmp)
		return av, nil
	}

	// Store publisher peer ID if provided
	if len(peer) > 0 && peer[0] != "" {
		av.Publisher.Peer = peer[0]
		app_write_publisher(tmp, peer[0])
	}

	// Check if this is a new install or upgrade before modifying filesystem
	installed := apps_installed(id) > 0
	a := app_by_id(id)
	previous := ""
	if a != nil && a.latest != nil {
		previous = a.latest.Version
	}

	av.base = fmt.Sprintf("%s/apps/%s/%s", data_dir, id, av.Version)
	// Defence in depth: av.Version is validated by valid(..., "version"),
	// but these paths are built with Sprintf and no os.Root, so confirm the
	// resolved path stays under data_dir/apps before any RemoveAll/Rename.
	if !apps_contained(fmt.Sprintf("%s/apps", data_dir), av.base) {
		_ = os.RemoveAll(tmp)
		return nil, fmt.Errorf("refusing to install %q outside apps directory", av.Version)
	}
	// Held while the version directory is removed and replaced, so the copy
	// worker adds nothing to it meanwhile (see compressed_make).
	compressed_lock.Lock()
	defer compressed_lock.Unlock()
	if file_exists(av.base) {
		debug("App %q removing old copy of version %q in %q", id, av.Version, av.base)
		if err := os.RemoveAll(av.base); err != nil {
			_ = os.RemoveAll(tmp)
			return nil, fmt.Errorf("removing existing install at %s: %w", av.base, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(av.base), 0755); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, fmt.Errorf("creating parent dir for install at %s: %w", av.base, err)
	}
	if err := os.Rename(tmp, av.base); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, fmt.Errorf("moving install from %s to %s: %w", tmp, av.base, err)
	}

	// Audit log installation or upgrade
	if !installed {
		audit_app_installed(id, av.Version)
	} else if previous != "" && version_greater(av.Version, previous) {
		audit_app_upgraded(id, previous, av.Version)
	}

	debug("App %q version %q installed", id, av.Version)
	return av, nil
}

// Write publisher info to app.json, preserving existing content
func app_write_publisher(base string, peer string) {
	path := base + "/app.json"
	data, err := os.ReadFile(path)
	if err != nil {
		info("Failed to read app.json: %v", err)
		return
	}

	// Parse existing JSON
	standardized, err := hujson.Standardize(data)
	if err != nil {
		info("Failed to standardize app.json: %v", err)
		return
	}

	var manifest map[string]any
	err = json.Unmarshal(standardized, &manifest)
	if err != nil {
		info("Failed to parse app.json: %v", err)
		return
	}

	// Add or update publisher field
	manifest["publisher"] = map[string]string{"peer": peer}

	// Write back
	output, err := json.MarshalIndent(manifest, "", "\t")
	if err != nil {
		info("Failed to marshal app.json: %v", err)
		return
	}

	if err := file_write(path, output); err != nil {
		info("Failed to write app.json: %v", err)
		return
	}
	debug("Wrote publisher peer %q to %s", peer, path)
}

// apps_dir returns the directory installed apps live in.
func apps_dir() string {
	return filepath.Join(data_dir, "apps")
}

// apps_dir_create ensures <data_dir>/apps/ exists. Without it the listing in
// apps_manager warns - which emails the administrator - on every start until
// the first install. An existing directory keeps its own mode.
func apps_dir_create() error {
	return os.MkdirAll(apps_dir(), 0700)
}

// apps_bootstrap_retry is how long a first start waits before asking again for
// a bootstrap app that did not arrive.
const apps_bootstrap_retry = time.Minute

// apps_bootstrapped reports whether the apps a first visit needs are loaded:
// Login, Menu and Home, which apps_default names first - each where a visit
// reaches it, the login path, the menu and the root, so a development server
// whose checkouts serve them needs no published copy.
func apps_bootstrapped() bool {
	for _, a := range []*App{app_login(), app_for_path(nil, "menu"), app_by_root(nil)} {
		if a == nil || a.active(nil) == nil {
			return false
		}
	}
	return true
}

// Manage which apps and their versions are installed
func apps_manager() {
	time.Sleep(time.Second)

	// If we already have apps installed, skip the setup wait
	apps_root := apps_dir()
	if existing, err := file_list(apps_root); err == nil && len(existing) >= 2 {
		apps_bootstrap_ready.Store(true)
		debug("Apps already installed, skipping setup wait")
	}

	// A first start shows the setup page until the bootstrap apps are loaded,
	// so their installs are tried again until they are, not at the next pass
	// a day later.
	// Each pass below is guarded, so a panic in one app's check or one
	// sweep costs that pass and not the server.
	for !apps_bootstrap_ready.Load() {
		for _, app := range apps_default[:3] {
			guard("apps check", nil, func() { app_check_install(app.ID) })
		}
		if apps_bootstrapped() {
			apps_bootstrap_ready.Store(true)
			debug("Essential apps installed")
			break
		}
		time.Sleep(apps_bootstrap_retry)
	}

	for {
		todo := map[string]bool{}

		// Install default apps in priority order (Login, Menu and Home first)
		for _, app := range apps_default {
			todo[app.ID] = true
			guard("apps check", nil, func() { app_check_install(app.ID) })
		}

		// Check any other installed apps
		ids, err := file_list(apps_root)
		if err != nil {
			warn("Unable to list installed apps: %v", err)
		}
		for _, id := range ids {
			if !todo[id] {
				todo[id] = true
				guard("apps check", nil, func() { app_check_install(id) })
			}
		}

		// Pin each default app's declared services and paths to it so
		// resolution by name can't fall through to an imposter app claiming
		// the same service or path (see apps_pin_default_services and
		// apps_pin_default_paths).
		guard("apps services", nil, func() { apps_pin_default_services(apps_default) })
		guard("apps paths", nil, func() { apps_pin_default_paths(apps_default) })

		// Re-apply default apps' permission grants to already-set-up users (see
		// apps_seed_default_permissions).
		guard("apps permissions", nil, apps_seed_default_permissions)

		// Remove the versions nothing uses, keeping apps_versions_previous
		// below the highest for rollback: every installed update otherwise
		// stays on disk for good.
		guard("apps cleanup", nil, func() { apps_cleanup_unused_versions(apps_versions_previous) })

		// Wait out the poll. There was an early-wake channel here, signalled
		// by a replicated publisher-catalog write; replication went in July
		// 2026 and nothing has signalled it since.
		time.Sleep(24 * time.Hour)
	}
}

// apps_pin_default_services binds each default app's declared services to it,
// so a core service name cannot fall through the fallback to an imposter app.
// Never overwrites an existing binding, skips dev-provided services,
// idempotent.
func apps_pin_default_services(defaults []DefaultApp) {
	default_ids := map[string]bool{}
	for _, d := range defaults {
		default_ids[d.ID] = true
	}

	type binding struct{ service, app string }
	var candidates []binding
	dev := map[string]bool{}

	apps_lock.Lock()
	failed := slices.Clone(apps_dev_failed)
	apps_lock.Unlock()
	for _, base := range failed {
		services, _, read := app_manifest_declared(base)
		if !read {
			return
		}
		for _, s := range services {
			dev[s] = true
		}
	}

	apps_lock.Lock()
	for _, a := range apps {
		av := a.active_locked(nil)
		if av == nil {
			continue
		}
		if a.development {
			// Dev app: record its services so we never override it.
			for _, s := range av.Services {
				dev[s] = true
			}
			continue
		}
		if default_ids[a.id] {
			for _, s := range av.Services {
				candidates = append(candidates, binding{s, a.id})
			}
		}
	}
	apps_lock.Unlock()

	for _, c := range candidates {
		if dev[c.service] {
			continue // a dev app provides it; preserve dev precedence
		}
		if apps_service_get(c.service) != "" {
			continue // existing binding (admin override or earlier pin) - leave it
		}
		apps_service_set(c.service, c.app)
		debug("Pinned default service %q to app %q", c.service, c.app)
	}
}

// apps_pin_default_paths binds each default app's declared paths to it, as
// apps_pin_default_services binds its services, so a path such as `login`
// cannot be held by another app whatever the install times say: the binding
// decides who holds a contested path (apps_paths_settle_locked). Never
// overwrites an existing binding, skips a path a development app declares,
// loaded or not, and pins nothing while one's manifest cannot be read.
func apps_pin_default_paths(defaults []DefaultApp) {
	default_ids := map[string]bool{}
	for _, d := range defaults {
		default_ids[d.ID] = true
	}

	type binding struct{ path, app string }
	var candidates []binding
	dev := map[string]bool{}

	apps_lock.Lock()
	failed := slices.Clone(apps_dev_failed)
	apps_lock.Unlock()
	for _, base := range failed {
		_, paths, read := app_manifest_declared(base)
		if !read {
			return
		}
		for _, p := range paths {
			dev[p] = true
		}
	}

	apps_lock.Lock()
	for _, a := range apps {
		av := a.active_locked(nil)
		if av == nil {
			continue
		}
		if a.development {
			for _, p := range av.Paths {
				dev[p] = true
			}
			continue
		}
		if default_ids[a.id] {
			for _, p := range app_manifest_paths(av) {
				candidates = append(candidates, binding{p, a.id})
			}
		}
	}
	apps_lock.Unlock()

	for _, c := range candidates {
		if dev[c.path] || app_path_reserved(c.path) {
			continue
		}
		if apps_path_get(c.path) != "" {
			continue
		}
		apps_path_set(c.path, c.app)
		debug("Pinned default path %q to app %q", c.path, c.app)
	}
}

// apps_seed_default_permissions re-applies every default app's apps_default
// grants to each active user, covering what app_user_setup's same-host service
// call misses: a P2P-only service app, and a changed apps_default set.
func apps_seed_default_permissions() {
	db := db_open("db/users.db")
	if db == nil {
		return
	}
	rows, _ := db.rows("select uid from users where status='active' and suspended=0")
	for _, row := range rows {
		uid, _ := row["uid"].(string)
		if uid == "" {
			continue
		}
		u := user_by_uid(uid)
		if u == nil {
			continue
		}
		// One user's file that cannot be read or written costs that user's
		// pass, not every later user's and not the server.
		for _, app := range apps_default {
			guard("default permissions", nil, func() { app_user_setup(u, app.ID) })
		}
	}
}

// execute_present refuses an execute list naming a file that is not on disk.
// starlark() would otherwise warn and load the rest: an app whose own files
// load but whose shared library did not then fails much later, inside
// database_create, as a database error that never names the file. A
// development checkout links the shared library into lib/ with make vendor.
func execute_present(base string, files []string) error {
	for _, file := range files {
		if !file_exists(filepath.Join(base, file)) {
			return fmt.Errorf("App executable file %q missing in %q; a development checkout links the shared Starlark library with make vendor", file, base)
		}
	}
	return nil
}

// manifest_validate checks every field of a parsed app.json that the server
// later trusts as a name, a path or a function. Extracted so app_read and
// AppVersion.reload run the same checks.
func manifest_validate(av *AppVersion) error {
	if !valid(av.Version, "version") {
		return fmt.Errorf("App bad version %q", av.Version)
	}

	// Check server version requirements
	if av.Require.Version.Minimum != "" && version_compare(build_version, av.Require.Version.Minimum) < 0 {
		return fmt.Errorf("App requires server version >= %s (current: %s)", av.Require.Version.Minimum, build_version)
	}
	if av.Require.Version.Maximum != "" && version_compare(build_version, av.Require.Version.Maximum) > 0 {
		return fmt.Errorf("App requires server version <= %s (current: %s)", av.Require.Version.Maximum, build_version)
	}

	if !valid(av.Label, "constant") {
		return fmt.Errorf("App bad label %q", av.Label)
	}

	for _, class := range av.Classes {
		if !valid(class, "constant") {
			return fmt.Errorf("App bad class %q", class)
		}
	}

	for _, path := range av.Paths {
		if !valid(path, "apppath") {
			return fmt.Errorf("App bad path %q", path)
		}
		if app_path_reserved(path) {
			return fmt.Errorf("App path %q is reserved for a protocol engine or the home page", path)
		}
	}

	for _, service := range av.Services {
		if !valid(service, "constant") {
			return fmt.Errorf("App bad service %q", service)
		}
	}

	if av.Architecture.Engine != "starlark" {
		return fmt.Errorf("App bad engine %q version %d", av.Architecture.Engine, av.Architecture.Version)
	}
	if av.Architecture.Version < app_version_minimum {
		return fmt.Errorf("App is too old. Version %d is less than minimum version %d", av.Architecture.Version, app_version_minimum)
	}
	if av.Architecture.Version > app_version_maximum {
		return fmt.Errorf("App is too new. Version %d is greater than maximum version %d", av.Architecture.Version, app_version_maximum)
	}

	for _, file := range av.Execute {
		if !valid(file, "filepath") {
			return fmt.Errorf("App bad executable file %q", file)
		}
	}

	if av.Database.File != "" && !valid(av.Database.File, "filename") {
		return fmt.Errorf("App bad database file %q", av.Database.File)
	}

	if av.Database.Create.Function != "" && !valid(av.Database.Create.Function, "function") {
		return fmt.Errorf("App bad database create function %q", av.Database.Create.Function)
	}

	if av.Database.Upgrade.Function != "" && !valid(av.Database.Upgrade.Function, "function") {
		return fmt.Errorf("App bad database upgrade function %q", av.Database.Upgrade.Function)
	}

	if av.Database.Downgrade.Function != "" && !valid(av.Database.Downgrade.Function, "function") {
		return fmt.Errorf("App bad database downgrade function %q", av.Database.Downgrade.Function)
	}

	if av.Require.Function != "" && !valid(av.Require.Function, "function") {
		return fmt.Errorf("App bad require function %q", av.Require.Function)
	}

	if av.Icon != "" && !valid(av.Icon, "filepath") {
		return fmt.Errorf("App bad icon path %q", av.Icon)
	}

	for _, i := range av.Icons {
		if i.Action != "" && !valid(i.Action, "constant") {
			return fmt.Errorf("App bad icon action %q", i.Action)
		}

		if !valid(i.Label, "constant") {
			return fmt.Errorf("App bad icon label %q", i.Label)
		}

		if !valid(i.File, "filepath") {
			return fmt.Errorf("App bad icon file %q", i.File)
		}
	}

	for action, a := range av.Actions {
		if action != "" && !valid(action, "action") {
			return fmt.Errorf("App bad action %q", action)
		}

		if a.Function != "" && !valid(a.Function, "function") {
			return fmt.Errorf("App bad action function %q", a.Function)
		}

		if a.File != "" && !valid(a.File, "filepath") {
			return fmt.Errorf("App bad file path %q", a.File)
		}

		if a.Files != "" && !valid(a.Files, "filepath") {
			return fmt.Errorf("App bad files path %q", a.Files)
		}

		if a.OpenGraph != "" && !valid(a.OpenGraph, "function") {
			return fmt.Errorf("App bad opengraph function %q", a.OpenGraph)
		}

		if a.Cache != "" {
			switch a.Cache {
			case "immutable", "static", "revalidate", "none":
				// valid
			default:
				return fmt.Errorf("App bad cache policy %q for action %q", a.Cache, action)
			}
		}

	}

	for event, e := range av.Events {
		if !valid(event, "constant") {
			return fmt.Errorf("App bad event %q", event)
		}

		if !valid(e.Function, "function") {
			return fmt.Errorf("App bad event function %q", e.Function)
		}
	}

	for function, f := range av.Functions {
		if function != "" && !valid(function, "constant") {
			return fmt.Errorf("App bad function %q", function)
		}

		if !valid(f.Function, "function") {
			return fmt.Errorf("App bad function function %q", f.Function)
		}

		if f.Open && f.Permission != "" {
			return fmt.Errorf("App function %q is both open and gated by %q", function, f.Permission)
		}
	}

	return themes_validate(av)
}

// Read in an external app version from a directory
func app_read(id string, base string) (*AppVersion, error) {
	debug("App loading %q", base)

	// Load app manifest from app.json
	path := base + "/app.json"
	st, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("App %q in %q has no app.json file; ignoring", id, base)
	}
	if err != nil {
		return nil, fmt.Errorf("App unable to stat '%s/app.json': %v", base, err)
	}

	var av AppVersion
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("App unable to read '%s/app.json': %v", base, err)
	}
	data, err := hujson.Standardize(raw)
	if err != nil {
		return nil, fmt.Errorf("App bad app.json '%s/app.json': %v", base, err)
	}
	err = json.Unmarshal(data, &av)
	if err != nil {
		return nil, fmt.Errorf("App bad app.json '%s/app.json': %v", base, err)
	}

	av.base = base
	av.app_json_mtime = st.ModTime()
	error_catalogue_validate(&av, id)
	hook_catalogue_validate(&av, id)

	if err := manifest_validate(&av); err != nil {
		return nil, err
	}
	if err := execute_present(base, av.Execute); err != nil {
		return nil, err
	}
	av.table.Store(av.actions_index(av.Actions))

	return &av, nil
}

// Load all installed apps
func apps_start() {
	apps_removed_sweep()

	// Load development apps first (unversioned, constant IDs)
	if dev_apps_dir != "" {
		apps_load_dev()
	}

	// Load published apps (versioned, entity IDs)
	apps_load_published()
}

// Check if an app is already loaded
func app_exists(id string) bool {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	_, exists := apps[id]
	return exists
}

// Get an app by ID, returns nil if not found
func app_by_id(id string) *App {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	return apps[id]
}

// app_manifest_paths are the paths a version's manifest declares, whether it
// serves them or was demoted to its fingerprint (apps_paths_settle_locked).
// Must be called with apps_lock held, or on a version not yet registered.
func app_manifest_paths(av *AppVersion) []string {
	if av.declared != nil {
		return av.declared
	}
	return av.Paths
}

// apps_installed_all is every recorded install time (apps_record), by app.
func apps_installed_all() map[string]int64 {
	db := db_apps()
	rows, _ := db.rows("select app, installed from apps")
	installed := make(map[string]int64, len(rows))
	for _, row := range rows {
		installed[row_string(row, "app")] = row_int(row, "installed")
	}
	return installed
}

// apps_paths_bound is every system path binding, by path.
func apps_paths_bound() map[string]string {
	db := db_apps()
	rows, _ := db.rows("select path, app from paths")
	bound := make(map[string]string, len(rows))
	for _, row := range rows {
		bound[row_string(row, "path")] = row_string(row, "app")
	}
	return bound
}

// app_installed_before reports whether app a was installed before app b, as
// app_select_best orders them: a recorded install before none, the earlier
// before the later, and the lower id on a tie.
func app_installed_before(a, b *App, installed map[string]int64) bool {
	ta, tb := installed[a.id], installed[b.id]
	switch {
	case ta > 0 && tb == 0:
		return true
	case ta == 0 && tb > 0:
		return false
	case ta != tb:
		return ta < tb
	}
	return a.id < b.id
}

// apps_paths_settle_locked decides which published app serves each path more
// than one declares, and demotes every version of the others that declares it
// to its fingerprint, restoring a version whose contest has since gone its
// way. A path a development or internal app declares stays that app's; one the
// server binds (apps_path_set) to a published app declaring it is that app's,
// which is how a default app's paths are kept (apps_pin_default_paths);
// otherwise the app installed first holds it. Settled on the whole registry
// each time a version is registered or a binding changes, so neither the order
// the app directories are listed in at a start nor the order of installs since
// can hand a path, `login` included, to an app installed after its holder.
// Must be called with apps_lock held; installed and bound are
// apps_installed_all and apps_paths_bound, read before taking it.
func apps_paths_settle_locked(installed map[string]int64, bound map[string]string) {
	held := map[string]bool{}
	owner := map[string]*App{}
	for _, a := range apps {
		if a.internal != nil {
			for _, p := range a.internal.Paths {
				held[p] = true
			}
			continue
		}
		if a.development {
			for _, av := range a.versions {
				for _, p := range av.Paths {
					held[p] = true
				}
			}
			continue
		}
		for _, av := range a.versions {
			for _, p := range app_manifest_paths(av) {
				if current, found := owner[p]; !found || (current != a && app_installed_before(a, current, installed)) {
					owner[p] = a
				}
			}
		}
	}
	for path, id := range bound {
		a := apps[id]
		if a == nil || a.development || a.internal != nil {
			continue
		}
		for _, av := range a.versions {
			if slices.Contains(app_manifest_paths(av), path) {
				owner[path] = a
				break
			}
		}
	}

	for _, a := range apps {
		if a.development || a.internal != nil {
			continue
		}
		for _, av := range a.versions {
			paths := app_manifest_paths(av)
			kept := true
			for _, p := range paths {
				if held[p] || owner[p] != a {
					kept = false
					break
				}
			}
			if kept {
				av.Paths, av.declared = paths, nil
			} else {
				av.Paths, av.declared = []string{fingerprint(a.id)}, paths
			}
		}
	}
}

// apps_paths_settle is apps_paths_settle_locked for a caller not holding
// apps_lock.
func apps_paths_settle() {
	installed, bound := apps_installed_all(), apps_paths_bound()
	apps_lock.Lock()
	apps_paths_settle_locked(installed, bound)
	apps_lock.Unlock()
	resolution_invalidate() // paths an app serves changed
}

// app_manifest_declared answers the services and paths an app's app.json
// declares, read on their own so an app that fails to load for another reason
// (a core too old for it, an invalid field) still says what it provides, and
// whether the manifest could be read at all.
func app_manifest_declared(base string) ([]string, []string, bool) {
	raw, err := os.ReadFile(base + "/app.json")
	if err != nil {
		return nil, nil, false
	}
	data, err := hujson.Standardize(raw)
	if err != nil {
		return nil, nil, false
	}
	var manifest struct {
		Services []string `json:"services"`
		Paths    []string `json:"paths"`
	}
	if json.Unmarshal(data, &manifest) != nil {
		return nil, nil, false
	}
	return manifest.Services, manifest.Paths, true
}

// Load development apps from dev_apps_dir (unversioned)
func apps_load_dev() {
	ids, err := file_list(dev_apps_dir)
	if err != nil {
		debug("Dev apps directory unavailable: %v", err)
		return
	}
	for _, id := range ids {
		if strings.HasPrefix(id, ".") {
			continue
		}

		// Skip non-directories and directories without app.json
		base := dev_apps_dir + "/" + id
		if !file_is_directory(base) || !file_exists(base+"/app.json") {
			continue
		}

		// Dev apps must have constant IDs
		if !valid(id, "constant") {
			debug("Dev app skipping invalid ID %q (must be constant)", id)
			continue
		}

		// Read app.json directly (no version subdirectory)
		av, err := app_read(id, base)
		if err != nil {
			info("Dev app load error for %q: %v", id, err)
			apps_lock.Lock()
			apps_dev_failed = append(apps_dev_failed, base)
			apps_lock.Unlock()
			continue
		}

		a := app_external(id)
		a.development = true
		a.load_version(av)
		debug("Dev app loaded: %s", id)
	}
}

// Load published apps from data_dir/apps (versioned)
func apps_load_published() {
	apps_dir := filepath.Join(data_dir, "apps")
	ids, err := file_list(apps_dir)
	if err != nil {
		// Missing dir is the normal first-boot state — no apps installed yet.
		// Only surface the error if it's something else (permissions, IO).
		if !os.IsNotExist(err) {
			debug("Published apps directory unavailable: %v", err)
		}
		return
	}
	for _, id := range ids {
		if strings.HasPrefix(id, ".") {
			continue
		}

		// Skip non-directories
		if !file_is_directory(filepath.Join(apps_dir, id)) {
			continue
		}

		// Published apps must have entity IDs
		if !valid(id, "entity") {
			debug("Published app skipping invalid ID %q (must be entity)", id)
			continue
		}

		// Skip if already loaded as dev app
		if app_exists(id) {
			continue
		}

		app_dir := filepath.Join(apps_dir, id)
		versions, err := file_list(app_dir)
		if err != nil {
			debug("App %q: unable to list versions: %v", id, err)
			continue
		}
		if len(versions) == 0 {
			continue
		}
		a := app_external(id)

		for _, version := range versions {
			if strings.HasPrefix(version, ".") {
				continue
			}

			if !valid(version, "version") {
				debug("App skipping invalid version %q for app %q", version, id)
				continue
			}

			// Skip non-directories (stray files like a misplaced app.db
			// would otherwise reach app_read and fail noisily).
			if !file_is_directory(filepath.Join(app_dir, version)) {
				continue
			}

			av, err := app_read(id, filepath.Join(app_dir, version))
			if err != nil {
				info("App load error: %v", err)
				continue
			}

			// A contested path is settled on the whole registry as each
			// version is registered (load_version), so the order the
			// directories are listed in decides nothing.
			a.load_version(av)
		}
	}
}

// Register an event handler for an internal app
//
//lint:ignore U1000 the event half of the internal-app surface; the register half is used, and an internal app gaining an event handler should not have to re-add the mechanism
func (a *App) event(event string, f func(*Event)) {
	a.internal.Events[event] = AppEvent{internal_function: f}
}

// Register an anonymous event handler for an internal app
func (a *App) event_anonymous(event string, f func(*Event)) {
	a.internal.Events[event] = AppEvent{internal_function: f, Anonymous: true}
}

// event_stream registers an anonymous handler for an internal stream
// protocol: served only on a stream opened for it (Event.opened), never from
// pubsub or the message queue, where e.peer is a relay and e.stream is absent
// or a message's data.
func (a *App) event_stream(event string, f func(*Event)) {
	a.internal.Events[event] = AppEvent{internal_function: f, Anonymous: true, stream: true}
}

// Resolve an app label using the BCP 47 fallback chain and ICU MessageFormat.
// Optional args map contains named placeholders (e.g. {"count": 3, "name": "Alice"}).
// Existing call sites that pass no args resolve the raw label format unchanged.
func (a *App) label(u *User, av *AppVersion, key string, args ...map[string]any) string {
	language := "en"
	if u != nil {
		language = user_language(u)
	}

	var kwargs map[string]any
	if len(args) > 0 {
		kwargs = args[0]
	}
	return resolve_label(av, language, key, kwargs)
}

// Loads a new version into the versions map, updating a.latest if this is the
// highest version, and settles the paths it contests in the same hold of
// apps_lock (apps_paths_settle_locked), so no request finds it serving a path
// an app installed before it holds.
func (a *App) load_version(av *AppVersion) {
	if a == nil || av == nil {
		return
	}

	// Record the install timestamp. Only the first write lands, which matters
	// because this runs on every startup load, not only on install.
	apps_record(a.id)

	for i, file := range av.Execute {
		av.Execute[i] = av.base + "/" + file
	}

	av.labels.Store(labels_list(av.base + "/labels"))

	installed, bound := apps_installed_all(), apps_paths_bound()
	apps_lock.Lock()
	av.app = a
	a.versions[av.Version] = av

	latest := ""
	for v := range a.versions {
		if version_greater(v, latest) {
			latest = v
		}
	}
	if latest == av.Version {
		a.latest = av
	}
	apps_paths_settle_locked(installed, bound)
	apps_lock.Unlock()
	resolution_invalidate() // installed version set changed

	debug("App %q version %q loaded", a.id, av.Version)
}

// Register a service for an internal app
func (a *App) service(service string) {
	a.internal.Services = append(a.internal.Services, service)
	apps_lock.Lock()
	internal_services[service] = a
	apps_lock.Unlock()
}

// event returns the handler this version declares for an event name, falling
// back to the catch-all "" entry. The unlock is deferred: apps_lock is global
// and a panic while it is held stops the server routing anything.
func (av *AppVersion) event(name string) (AppEvent, bool) {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	ae, found := av.Events[name]
	if !found {
		ae, found = av.Events[""]
	}
	return ae, found
}

// provides reports whether this version declares a service. Under apps_lock,
// which a development reload replaces the list under.
func (av *AppVersion) provides(service string) bool {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	return slices.Contains(av.Services, service)
}

// action_route is one action as find_action tries it: the action with its
// name, and its pattern split once.
type action_route struct {
	action   AppAction
	segments []string
	// greedy is the position of the pattern's * segment, or -1.
	greedy int
	// special marks a files or feature route, matched by its prefix.
	special  bool
	literals int
}

// action_table is a version's actions in the order find_action tries them,
// and its catch-all page. Built when the version loads and never changed
// after, so a request reads it without a lock while a reload builds the next.
type action_table struct {
	routes []action_route
	page   *action_route
}

// action_segment ranks a pattern segment for the order routes are tried in: a
// literal, then a parameter, then a wildcard.
func action_segment(segment string) int {
	switch {
	case strings.HasPrefix(segment, ":"):
		return 1
	case strings.HasPrefix(segment, "*"):
		return 2
	}
	return 0
}

// action_rank compares two routes by their shape: files and feature routes
// first, then more segments, then more literals, then segment by segment a
// literal ahead of a parameter and a parameter ahead of a wildcard. Negative
// when a goes first, zero for routes of the same shape.
func action_rank(a *action_route, b *action_route) int {
	if a.special != b.special {
		if a.special {
			return -1
		}
		return 1
	}
	if len(a.segments) != len(b.segments) {
		return len(b.segments) - len(a.segments)
	}
	if a.literals != b.literals {
		return b.literals - a.literals
	}
	for i := range a.segments {
		if rank := action_segment(a.segments[i]) - action_segment(b.segments[i]); rank != 0 {
			return rank
		}
	}
	return 0
}

// action_order is the order routes are tried in, a total one: by shape, then
// by name.
func action_order(a *action_route, b *action_route) int {
	if rank := action_rank(a, b); rank != 0 {
		return rank
	}
	return strings.Compare(a.action.name, b.action.name)
}

// action_alike reports whether two routes of the same shape match exactly the
// same paths: the same literal at every place neither has a parameter or a
// wildcard. Only their names then order them.
func action_alike(a *action_route, b *action_route) bool {
	for i := range a.segments {
		if action_segment(a.segments[i]) == 0 && a.segments[i] != b.segments[i] {
			return false
		}
	}
	return true
}

// action_table_build orders a version's actions for find_action, and returns
// each pair of patterns that match the same paths, which only their names then
// order.
func action_table_build(actions map[string]AppAction) (*action_table, [][2]string) {
	table := &action_table{routes: make([]action_route, 0, len(actions))}
	for name, aa := range actions {
		aa.name = name
		route := action_route{action: aa, segments: strings.Split(name, "/"), greedy: -1, special: aa.Files != "" || aa.Feature != ""}
		for i, segment := range route.segments {
			switch action_segment(segment) {
			case 0:
				route.literals++
			case 2:
				if route.greedy < 0 {
					route.greedy = i
				}
			}
		}
		table.routes = append(table.routes, route)
	}
	slices.SortFunc(table.routes, func(a action_route, b action_route) int { return action_order(&a, &b) })
	var alike [][2]string
	for i := range table.routes {
		if table.routes[i].action.name == "" {
			table.page = &table.routes[i]
		}
		// Routes of one shape are adjacent, and only a literal can tell two
		// of them apart.
		for j := i + 1; j < len(table.routes) && action_rank(&table.routes[i], &table.routes[j]) == 0; j++ {
			if action_alike(&table.routes[i], &table.routes[j]) {
				alike = append(alike, [2]string{table.routes[i].action.name, table.routes[j].action.name})
			}
		}
	}
	return table, alike
}

// actions_index builds the version's action table from its actions, and warns
// of patterns no path can tell apart. Called where a version loads or reloads.
func (av *AppVersion) actions_index(actions map[string]AppAction) *action_table {
	table, alike := action_table_build(actions)
	for _, pair := range alike {
		warn("App in %q has actions %q and %q, which match the same paths; %q is tried first", av.base, pair[0], pair[1], pair[0])
	}
	return table
}

// A request's path is routed on its escaped segments (web_segments): each is
// unescaped and given back these two escapes alone, so a "/" a client encoded
// inside one segment - an id that holds one, such as a fediverse author's
// address - stays in it, and every "/" of the action string is a separator.
// A value a route binds, and the file path a files route serves, have them
// taken off again, so what an app reads is what the client meant.
var (
	action_escaper   = strings.NewReplacer("%", "%25", "/", "%2F")
	action_unescaper = strings.NewReplacer("%2F", "/", "%25", "%")
)

// action_escape keeps a segment's "/" from reading as a separator.
func action_escape(segment string) string {
	return action_escaper.Replace(segment)
}

// action_unescape is a bound value or path as the client meant it.
func action_unescape(value string) string {
	return action_unescaper.Replace(value)
}

// action_parameters fills the parameters a route's pattern names from the
// segments of a path it matches at those positions.
func action_parameters(parameters map[string]string, pattern []string, values []string) {
	for i, segment := range pattern {
		if action_segment(segment) == 1 {
			parameters[segment[1:]] = action_unescape(values[i])
		}
	}
}

// action_matches reports whether pattern segments match a path's segments at
// the same positions: a parameter takes any value but the - separator, and any
// other segment matches only itself.
func action_matches(pattern []string, values []string) bool {
	for i, segment := range pattern {
		if action_segment(segment) == 1 && values[i] != "-" {
			continue
		}
		if segment != values[i] {
			return false
		}
	}
	return true
}

// match reports whether the route answers a path, and if so the action with
// the parameters and file path the path gives it. name_segments is name split.
func (route *action_route) match(name string, name_segments []string) (*AppAction, bool) {
	matched := func(filepath string) *AppAction {
		aa := route.action
		aa.parameters = map[string]string{}
		aa.filepath = filepath
		return &aa
	}

	// Try exact match first
	if route.action.name == name {
		return matched(""), true
	}

	// Files/feature routes match a parent prefix, including parameterized
	// patterns like :wiki/-/assets. Only the prefix with exactly as many segments
	// as the pattern can match, so test that one depth.
	if route.special && len(route.segments) <= len(name_segments) {
		values := name_segments[:len(route.segments)]
		match := strings.Join(values, "/")

		// The file path suffix is what comes after the matched pattern,
		// decoded whole: a file is named as the decoded path names it.
		suffix := ""
		if len(match) < len(name) {
			suffix = action_unescape(name[len(match)+1:]) // +1 to skip the /
		}

		if route.action.name == match {
			return matched(suffix), true
		}
		if action_matches(route.segments, values) {
			aa := matched(suffix)
			action_parameters(aa.parameters, route.segments, values)
			return aa, true
		}
	}

	// Try dynamic match. Calculate suffix length (segments after greedy param)
	suffix := 0
	if route.greedy >= 0 {
		suffix = len(route.segments) - route.greedy - 1
		// Greedy: value must have at least (prefix + 1 + suffix) segments.
		// A DAV route's wildcard may also match nothing, so the route
		// answers at its own root: carddav/*path serves /carddav, which is
		// the URL a DAV client is given. Git's route keeps needing a segment.
		least := route.greedy + 1 + suffix
		if dav_served(route.action.Feature) {
			least = route.greedy + suffix
		}
		if len(name_segments) < least {
			return nil, false
		}
	} else if len(route.segments) != len(name_segments) {
		return nil, false
	}

	// Match prefix segments (before greedy param), then suffix segments (after
	// greedy param) from the end
	prefix := len(route.segments)
	if route.greedy >= 0 {
		prefix = route.greedy
	}
	if !action_matches(route.segments[:prefix], name_segments[:prefix]) {
		return nil, false
	}
	tail := name_segments[len(name_segments)-suffix:]
	if !action_matches(route.segments[len(route.segments)-suffix:], tail) {
		return nil, false
	}

	aa := matched("")
	action_parameters(aa.parameters, route.segments[:prefix], name_segments[:prefix])
	action_parameters(aa.parameters, route.segments[len(route.segments)-suffix:], tail)
	// Capture greedy parameter (everything between prefix and suffix)
	if route.greedy >= 0 {
		aa.parameters[route.segments[route.greedy][1:]] = action_unescape(strings.Join(name_segments[route.greedy:len(name_segments)-suffix], "/"))
	}
	return aa, true
}

// find_action resolves a path to one of the version's actions: an exact name,
// a file or feature route by its prefix, a pattern by its parameters, then the
// catch-all "" page, trying the routes in the order the version's action table
// holds them. The - segment separates an entity or class from its action, so a
// parameter never takes it as a value and a path holding it never falls to the
// page. The action answered is a copy, carrying its own parameters.
func (av *AppVersion) find_action(name string) *AppAction {
	table := av.table.Load()
	if table == nil {
		// A version app_read did not load - an internal app's, or one built
		// in place - is ordered for this call alone.
		apps_lock.Lock()
		table, _ = action_table_build(av.Actions)
		apps_lock.Unlock()
	}

	// Split the requested path once. Re-splitting per candidate and per prefix
	// made route matching quadratic in path segments, unbounded (no ReadTimeout)
	// and reachable before authorization from any caller.
	name_segments := strings.Split(name, "/")

	for i := range table.routes {
		if aa, ok := table.routes[i].match(name, name_segments); ok {
			return aa
		}
	}

	// Fall back to empty action name as catch-all: the app's page, for a path
	// that is one of its pages. A path holding the - separator asks for an
	// action (/<app>/<entity>/-/<action>, /<app>/-/<action>), and one no
	// action matches is a miss, never the page, or the client reads a web page
	// where it wanted data and cannot say why.
	if table.page != nil && !slices.Contains(name_segments, "-") {
		aa := table.page.action
		aa.parameters = map[string]string{}
		return &aa
	}

	info("App %q version %q has no action matching %q", av.app.id, av.Version, name)
	return nil
}

// Get a Starlark interpreter for an app version
func (av *AppVersion) starlark() *Starlark {
	if dev_reload {
		return av.starlark_development()
	}
	av.starlark_once.Do(func() {
		s := starlark(av.Execute)
		av.starlark_globals = s.globals
		// Kept with the globals: a caller asking for a definition that is
		// absent needs to know whether the file holding it loaded at all.
		av.starlark_failed = s.failed
	})
	return &Starlark{
		thread:  &sl.Thread{Name: "main"},
		globals: av.starlark_globals,
		failed:  av.starlark_failed,
	}
}

// starlark_settle is how old every file must be before a compile of it is
// kept. A file's modification time comes from the kernel's coarse clock, so two
// writes a millisecond apart can carry one time, and a file the size it was
// before reads as unchanged: the harness patches and restores app files that
// fast. A file older than this was last written before the clock last moved,
// so any later write gives it a newer time.
const starlark_settle = time.Second

// starlark_settle_maximum bounds how long a database open waits for a
// development app's files to settle.
const starlark_settle_maximum = 3 * starlark_settle

// starlark_development answers an interpreter on a development server, where
// an app's files are edited while it runs. The globals compiled from them are
// kept until a file changes, as production keeps them for the process: every
// call looks at each file, following lib/ symlinks to the shared library, and
// compiles again when the list or any file's size or modification time moved.
// The files are looked at before the compile reads them, so an edit landing
// during a compile is seen on the next call, and a compile is kept only once
// every file it read has settled.
func (av *AppVersion) starlark_development() *Starlark {
	files := av.Execute
	looked := time.Now()
	sources, complete := starlark_sources(files)
	if kept := av.starlark_compiled.Load(); complete && kept != nil && slices.Equal(kept.files, sources) {
		return &Starlark{thread: &sl.Thread{Name: "main"}, globals: kept.globals, failed: kept.failed}
	}
	s := starlark(files)
	if complete && starlark_settled(sources, looked) {
		av.starlark_compiled.Store(&starlark_compilation{files: sources, globals: s.globals, failed: s.failed})
	}
	return s
}

// starlark_settled reports whether every file was last written at least
// starlark_settle before looked.
func starlark_settled(sources []starlark_source, looked time.Time) bool {
	limit := looked.Add(-starlark_settle).UnixNano()
	for _, source := range sources {
		if source.modified > limit {
			return false
		}
	}
	return true
}

// settled reports whether a development app's manifest and Starlark files were
// all last written at least starlark_settle ago, so a schema they declare is
// migrated by the code that declares it.
func (av *AppVersion) settled() bool {
	files := append([]string{av.base + "/app.json"}, av.Execute...)
	sources, complete := starlark_sources(files)
	return complete && starlark_settled(sources, time.Now())
}

// settle waits until the app's files have settled, for at most
// starlark_settle_maximum: a file dated in the future, or a manifest gone,
// never settles, and the open then goes on as it did before the wait.
func (av *AppVersion) settle() {
	deadline := time.Now().Add(starlark_settle_maximum)
	for !av.settled() && time.Now().Before(deadline) {
		time.Sleep(starlark_settle / 10)
	}
}

// starlark_sources answers each file's state, and false when one cannot be
// read: a missing file is compiled again on every call, so its error is
// logged until it is put back.
func starlark_sources(files []string) ([]starlark_source, bool) {
	sources := make([]starlark_source, 0, len(files))
	for _, file := range files {
		stat, err := os.Stat(file)
		if err != nil {
			return nil, false
		}
		sources = append(sources, starlark_source{path: file, size: stat.Size(), modified: stat.ModTime().UnixNano()})
	}
	return sources, true
}

// Reload app.json and labels from disk (for development).
// Gated on app.json mtime so normal dev reload callers skip unchanged manifests.
func (av *AppVersion) reload() {
	if av.base == "" {
		return
	}
	path := av.base + "/app.json"
	st, err := os.Stat(path)
	if err != nil {
		info("App reload failed to stat %q: %v", path, err)
		return
	}
	mtime := st.ModTime()
	apps_lock.Lock()
	cached := av.app_json_mtime
	apps_lock.Unlock()
	if !cached.IsZero() && !mtime.After(cached) {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		info("App reload failed to read %q: %v", path, err)
		return
	}
	data, err := hujson.Standardize(raw)
	if err != nil {
		info("App reload failed to standardize %q: %v", path, err)
		return
	}

	var fresh AppVersion
	if err := json.Unmarshal(data, &fresh); err != nil {
		info("App reload failed to parse %q: %v", path, err)
		return
	}

	// Reload skips app_read, so its validation runs here. Ahead of the Execute
	// paths being made absolute below, because manifest_validate checks them as
	// relative filepaths, exactly as app_read does before its own conversion.
	if err := manifest_validate(&fresh); err != nil {
		info("App reload rejected %q: %v", path, err)
		return
	}
	if err := execute_present(av.base, fresh.Execute); err != nil {
		info("App reload rejected %q: %v", path, err)
		return
	}

	// Labels are listed again, and each catalogue read afresh when next asked.
	labels := labels_list(av.base + "/labels")
	table := av.actions_index(fresh.Actions)

	// Convert relative execute paths to absolute
	for i, file := range fresh.Execute {
		fresh.Execute[i] = av.base + "/" + file
	}

	// Update fields that are safe to reload.
	// Paths is excluded: it controls URL routing, and by the time reload()
	// runs the request has already been routed to this app by its current path.
	apps_lock.Lock()
	av.Label = fresh.Label
	av.Icons = fresh.Icons
	av.Actions = fresh.Actions
	av.table.Store(table)
	av.Events = fresh.Events
	av.Errors = fresh.Errors
	av.Hooks = fresh.Hooks
	av.Functions = fresh.Functions
	av.Database = fresh.Database
	av.Services = fresh.Services
	av.Classes = fresh.Classes
	av.Shared = fresh.Shared
	av.Domains = fresh.Domains
	av.Architecture = fresh.Architecture
	av.Require = fresh.Require
	av.Execute = fresh.Execute
	av.Themes = fresh.Themes
	av.ThemeIcons = fresh.ThemeIcons
	av.labels.Store(labels)
	av.app_json_mtime = mtime
	apps_lock.Unlock()
	resolution_invalidate() // declared services / version metadata changed
}

// app_default reports whether an app is one of apps_default, which the server
// installs and keeps itself and so never removes: by its id, and for a
// development app by its name, as apps_default_get matches one.
func app_default(a *App) bool {
	for _, d := range apps_default {
		if d.ID == a.id || a.development && strings.EqualFold(d.Name, a.id) {
			return true
		}
	}
	return false
}

// mochi.app.get(id) -> dict or None: Get details of an app: id, name, latest, icon, development, default (one of the apps the server installs itself, which cannot be removed), and publisher where its version records one. None for an id no app with a loaded version has.
func api_app_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid ID %q", id)
	}

	apps_lock.Lock()
	a, found := apps[id]
	apps_lock.Unlock()

	if found {
		user := principal_caller(t)
		av := a.active(user)
		// Registered with no version loaded: every version failed to read.
		if av == nil {
			return sl.None, nil
		}
		latest := av.Version
		if a.latest != nil {
			latest = a.latest.Version
		}
		result := map[string]any{
			"id":          a.id,
			"name":        a.label(user, av, av.Label),
			"latest":      latest,
			"icon":        av.icon(),
			"development": a.development,
			"default":     app_default(a),
		}
		if av.Publisher.Peer != "" {
			result["publisher"] = map[string]string{"peer": av.Publisher.Peer}
		}
		return sl_encode(result), nil
	}

	return sl.None, nil
}

// mochi.app.label(key, **kwargs) -> string: Resolve a label key from the calling
// app's labels/<lang>.conf using the BCP 47 fallback chain (variant -> parent -> en).
// kwargs are passed to ICU MessageFormat substitution (e.g. count=3, name="Alice").
// Returns the literal key if nothing resolves (developer bug).
func api_app_label(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <key: string>, **kwargs")
	}
	key, ok := sl.AsString(args[0])
	if !ok || key == "" {
		return sl_error(fn, "invalid key")
	}

	a := principal_app(t)
	if a == nil {
		return sl.String(""), nil
	}

	user := principal_caller(t)
	av := a.active(user)
	if av == nil || av.labels.Load() == nil {
		return sl.String(""), nil
	}

	margs, err := starlark_kwargs_to_map(kwargs)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	return sl.String(resolve_label(av, app_language(t), key, margs)), nil
}

// app_language is the language a call on t is answered in. Priority: the
// caller's preference, "auto" and an unset one falling to the last language
// their requests resolved (user_language) > the request handler's thread-local
// (an anonymous caller's cookie or Accept-Language) > "en". Deferred sends
// have a user but no request.
func app_language(t *sl.Thread) string {
	if user := principal_caller(t); user != nil {
		return user_language(user)
	}
	if l, ok := t.Local("language").(string); ok && l != "" {
		return l
	}
	return "en"
}

// mochi.app.language() -> string: The language the caller is answered in, as a
// lowercase BCP 47 tag: the one mochi.app.label resolves labels in. A preference
// of "auto", or none, resolves to the language the caller's browser asks for.
func api_app_language(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 || len(kwargs) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}
	return sl.String(app_language(t)), nil
}

// starlark_kwargs_to_map converts a Starlark kwargs tuple into a Go map[string]any
// suitable for ICU MessageFormat substitution. Numeric values become int64 or
// float64; strings become string; everything else is rendered via String().
func starlark_kwargs_to_map(kwargs []sl.Tuple) (map[string]any, error) {
	if len(kwargs) == 0 {
		return nil, nil
	}
	out := make(map[string]any, len(kwargs))
	for _, kv := range kwargs {
		k, ok := sl.AsString(kv[0])
		if !ok {
			continue
		}
		switch v := kv[1].(type) {
		case sl.String:
			out[k] = string(v)
		case sl.Int:
			if i, ok := v.Int64(); ok {
				out[k] = i
			} else {
				out[k] = v.String()
			}
		case sl.Float:
			out[k] = float64(v)
		case sl.Bool:
			out[k] = bool(v)
		default:
			out[k] = v.String()
		}
	}
	return out, nil
}

// mochi.app.icons(data=False) -> dict: Get available icons for home screen
// Returns {"icons": [...], "icon_mask": "...", "icon_background": "..."}
// A development app and the published app declaring the same path are one
// app; only the one that path opens is listed (see app_twinned). With data,
// each icon that is an SVG of at most app_icon_data_maximum bytes also
// carries it as a data: URL, so a page draws every icon from the one answer.
func api_app_icons(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var data bool
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "data?", &data); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)

	// Each icon keeps the version that produced it, so the require.function
	// gate can be applied after apps_lock is released - app_listed calls into
	// Starlark, which resolves services and paths under that same lock. The
	// path the icon's address begins with and the name it asks that path for
	// are kept too: the icon's data is read from the file that request would
	// be answered with, by whichever app the path opens for this user.
	type candidate struct {
		app    *App
		av     *AppVersion
		icon   map[string]any
		served *AppVersion
		route  string
		name   string
	}
	var candidates []candidate

	// Resolve the user's active theme for icon overrides
	theme_pref := user_preference_get(user, "theme", "")
	var active_theme *AppTheme
	var active_theme_id string
	var active_theme_app *App
	if theme_pref != "" {
		if parts := strings.SplitN(theme_pref, ":", 2); len(parts) == 2 {
			active_theme = app_theme_get(user, parts[0], parts[1])
			active_theme_id = theme_pref
			if active_theme != nil {
				apps_lock.Lock()
				active_theme_app = apps[parts[0]]
				apps_lock.Unlock()
			}
		}
	}

	apps_lock.Lock()
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil || !av.user_allowed(user) {
			continue
		}
		for _, i := range av.Icons {
			path := a.fingerprint
			if len(av.Paths) > 0 {
				path = av.Paths[0]
			}

			icon_file := i.File
			icon_path := path
			served, route, name := av, path, i.File
			if i.Action != "" {
				icon_path = path + "/" + i.Action
				name = i.Action + "/" + i.File
			}

			// Icon resolution priority:
			// 1. Theme's icon for this app
			// 2. App's icon for this theme
			// 3. App's default icon
			if active_theme != nil && active_theme.Icons != nil {
				if override, ok := active_theme.Icons[path]; ok && active_theme_app != nil {
					theme_av := active_theme_app.active_locked(user)
					if theme_av != nil && len(theme_av.Paths) > 0 {
						icon_path = theme_av.Paths[0] + "/icons"
						icon_file = override
						served, route, name = theme_av, theme_av.Paths[0], "icons/"+override
					}
				}
			}
			if icon_file == i.File && active_theme_id != "" && av.ThemeIcons != nil {
				if override, ok := av.ThemeIcons[active_theme_id]; ok {
					icon_path = path + "/images"
					icon_file = filepath.Base(override)
					served, name = av, "images/"+icon_file
				}
			}

			candidates = append(candidates, candidate{app: a, av: av, icon: map[string]any{"id": a.id, "path": icon_path, "name": a.label(user, av, i.Label), "file": icon_file, "link": path, "development": a.development}, served: served, route: route, name: name})
		}
	}
	apps_lock.Unlock()

	var listed []candidate
	shown := map[*App]bool{}
	for _, c := range candidates {
		if !app_listed(t, c.av, user) {
			continue
		}
		listed = append(listed, c)
		shown[c.app] = true
	}

	// app_for_path takes apps_lock, so twins are settled after it is released.
	icons := make([]map[string]any, 0, len(listed))
	for _, c := range listed {
		if app_twinned(c.app, c.av, user, shown) {
			continue
		}
		if data {
			served := c.served
			if routed := app_for_path(user, c.route); routed != nil {
				if av := routed.active(user); av != nil {
					served = av
				}
			}
			if value := app_icon_data(served, c.name); value != "" {
				c.icon["data"] = value
			}
		}
		icons = append(icons, c.icon)
	}

	text_sort(icons, "name")

	result := map[string]any{"icons": icons}
	if active_theme != nil {
		if active_theme.IconMask != "" {
			result["icon_mask"] = active_theme.IconMask
		}
		if active_theme.IconBackground != "" {
			result["icon_background"] = active_theme.IconBackground
		}
	}
	return sl_encode(result), nil
}

// The largest icon mochi.app.icons inlines; an app's icon is under 1 KB.
const app_icon_data_maximum = 16 * 1024

// app_icon_data returns the icon av answers at name as a data: URL, or ""
// for one that is not an SVG served from a files route, or is larger than
// app_icon_data_maximum, which the page then loads by its path. The file is
// the one web_action serves for that request, sanitised as it sanitises it,
// and is found by the version's own routes: no caller names it.
func app_icon_data(av *AppVersion, name string) string {
	if av == nil {
		return ""
	}
	// web_action serves an action's own file before its files directory, and
	// a feature route's path is no file at all.
	aa := av.find_action(name)
	if aa == nil || aa.File != "" || aa.Files == "" || !valid(aa.filepath, "filepath") {
		return ""
	}
	file := av.base + "/" + aa.Files + "/" + aa.filepath
	if !strings.HasSuffix(strings.ToLower(file), ".svg") {
		return ""
	}
	handle, err := os.Open(file)
	if err != nil {
		return ""
	}
	defer handle.Close()
	content, err := io.ReadAll(io.LimitReader(handle, app_icon_data_maximum+1))
	if err != nil || len(content) > app_icon_data_maximum {
		return ""
	}
	return "data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString(svg_sanitize(content))
}

// app_twinned reports whether an app's icon gives way to its twin: another
// listed app serving the path this one declares, where one of the pair is a
// development app. That pair is a development checkout and the app it was
// published as, and only the one the path opens is shown. Two published apps
// contesting a path are different apps, and both stay.
func app_twinned(a *App, av *AppVersion, user *User, shown map[*App]bool) bool {
	twin := app_twin(a, av, user)
	return twin != nil && shown[twin]
}

// app_twin is the app an app gives way to: the one opening the path this one
// declares, where one of the two is a development app, as a development
// checkout and the app it was published as are. Nil where this app opens its
// own path, declares none, or shares it only with other published apps.
// Takes apps_lock through app_for_path.
func app_twin(a *App, av *AppVersion, user *User) *App {
	apps_lock.Lock()
	paths := app_manifest_paths(av)
	apps_lock.Unlock()
	if len(paths) == 0 {
		return nil
	}
	serving := app_for_path(user, paths[0])
	if serving == nil || serving == a || !(serving.development || a.development) {
		return nil
	}
	return serving
}

// mochi.app.package.get(file) -> dict | None: Read app info from a .zip file without installing: version, label, name and paths. None for a file that is not a readable archive holding a readable app.json, which is the caller's input to refuse rather than a fault.
func api_app_package_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <file: string>")
	}

	file, ok := sl.AsString(args[0])
	if !ok || !valid(file, "filepath") {
		return sl_error(fn, "invalid file %q", file)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	a := principal_app(t)
	if a == nil {
		return sl_error(fn, "no app")
	}

	information := app_package_information(api_file_path(user, a, file))
	if information == nil {
		return sl.None, nil
	}
	return sl_encode(information), nil
}

// app_package_information reads a package's version, label, name and paths,
// or nil for a file that is not a readable archive holding a readable
// app.json.
func app_package_information(path string) map[string]any {
	// Read the two entries this needs straight out of the archive rather than
	// extracting the package: an app must not be able to have a bomb written to
	// disk for a metadata read.
	archive, err := zip.OpenReader(path)
	if err != nil {
		debug("App package %q: unable to open archive: %v", path, err)
		return nil
	}
	defer archive.Close()

	raw, err := zip_entry_read(&archive.Reader, "app.json", app_metadata_maximum)
	if err != nil {
		debug("App package %q: no readable app.json: %v", path, err)
		return nil
	}

	var av AppVersion
	data, err := hujson.Standardize(raw)
	if err == nil {
		err = json.Unmarshal(data, &av)
	}
	if err != nil {
		debug("App package %q: bad app.json: %v", path, err)
		return nil
	}

	// Read label from labels/en.conf
	name := av.Label
	if labels, err := zip_entry_read(&archive.Reader, "labels/en.conf", app_metadata_maximum); err == nil {
		s := bufio.NewScanner(bytes.NewReader(labels))
		for s.Scan() {
			parts := strings.SplitN(s.Text(), "=", 2)
			if len(parts) == 2 && strings.TrimSpace(parts[0]) == av.Label {
				name = strings.TrimSpace(parts[1])
				break
			}
		}
	}

	return map[string]any{
		"version": av.Version,
		"label":   av.Label,
		"name":    name,
		"paths":   av.Paths,
	}
}

// app_check reports why a package cannot be installed, or "" when it can: the
// unpack, read and manifest validation an install runs, with the unpacked tree
// discarded. A refusal is the package's fault, so it is answered as text for
// the calling app to turn into a bad request, where the install's error aborts
// the action as a server fault.
func app_check(file string) string {
	if _, err := app_install("", "", file, true); err != nil {
		return err.Error()
	}
	return ""
}

// mochi.app.package.check(file) -> string: Why a .zip file cannot be installed as an app, or "" when it can
// Runs the checks an install runs and installs nothing. Requires the apps/install permission, as the archive is unpacked to disk for the check.
func api_app_package_check(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/install"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <file: string>")
	}

	file, ok := sl.AsString(args[0])
	if !ok || !valid(file, "filepath") {
		return sl_error(fn, "invalid file %q", file)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	a := principal_app(t)
	if a == nil {
		return sl_error(fn, "no app")
	}

	return sl.String(app_check(api_file_path(user, a, file))), nil
}

// mochi.app.package.create(file) -> dict: Install an app new to this server from a .zip file under a private entity core creates for it, owned by the caller and named from the package. Returns id and version. Removing the app deletes the entity. Requires administrator role, or apps_install_user setting to be "true"
func api_app_package_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/install"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <file: string>")
	}

	file, ok := sl.AsString(args[0])
	if !ok || !valid(file, "filepath") {
		return sl_error(fn, "invalid file %q", file)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() && setting_effective("apps_install_user") != "true" {
		return sl_error(fn, "not administrator")
	}

	a := principal_app(t)
	if a == nil {
		return sl_error(fn, "no app")
	}

	path := api_file_path(user, a, file)
	information := app_package_information(path)
	if information == nil {
		return sl_error(fn, "file %q is not an app package", file)
	}
	name, _ := information["name"].(string)

	e, err := entity_create(user, "app", name, "private", "")
	if err != nil {
		return sl_error(fn, "unable to create the app's entity: %v", err)
	}

	av, err := app_install(e.ID, "", path, false, "")
	if err != nil {
		e.delete()
		return sl_error(fn, fmt.Sprintf("App install failed: '%v'", err))
	}

	db_apps().exec("replace into entities (app) values (?)", e.ID)
	app_external(e.ID).load_version(av)

	return sl_encode(map[string]any{"id": e.ID, "version": av.Version}), nil
}

// mochi.app.package.install(id, file, check_only?, peer?, version?) -> string: Install an app from a .zip file, returns version
// Pass version to require the package to declare that exact version.
// Requires administrator role, or apps_install_user setting to be "true"; a check-only call installs nothing and needs neither
func api_app_package_install(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Which APP may install, as distinct from which USER may - the check
	// below answers the second and cannot answer the first. Without this any
	// installed app could write code under any other app's entity id from a
	// file of its choosing, whatever the apps app's own rules say.
	if err := require_permission(t, fn, "apps/install"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 2 || len(args) > 5 {
		return sl_error(fn, "syntax: <app id: string>, <file: string>, [check only: boolean], [peer: string], [version: string]")
	}

	id, ok := sl.AsString(args[0])
	if !ok || (id != "" && !valid(id, "entity")) {
		return sl_error(fn, "invalid ID %q", id)
	}
	if id == "" {
		id, _, _ = entity_id()
		if id == "" {
			return sl_error(fn, "unable to allocate id")
		}
	}

	file, ok := sl.AsString(args[1])
	if !ok || !valid(file, "filepath") {
		return sl_error(fn, "invalid file %q", file)
	}

	check_only := false
	if len(args) > 2 {
		check_only = bool(args[2].Truth())
	}

	peer := ""
	if len(args) > 3 {
		peer, _ = sl.AsString(args[3])
	}

	// Expected version. When the caller asked a publisher for a specific
	// version, passing it here makes app_install reject a package whose
	// app.json declares a different one, so a publisher cannot answer a
	// request for version X with the bytes of version Y.
	version := ""
	if len(args) > 4 {
		version, _ = sl.AsString(args[4])
		if version != "" && !valid(version, "version") {
			return sl_error(fn, "invalid version %q", version)
		}
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	// The user gate is about installing. A check-only call extracts to a
	// temporary directory, validates the manifest and installs nothing, and it
	// is the only manifest validation an app can ask for: gating it on the
	// install setting stopped a non-administrator publishing at all once the
	// administrator switched apps_install_user off.
	if !check_only && !user.administrator() && setting_effective("apps_install_user") != "true" {
		return sl_error(fn, "not administrator")
	}

	a := principal_app(t)
	if a == nil {
		return sl_error(fn, "no app")
	}

	av, err := app_install(id, version, api_file_path(user, a, file), check_only, peer)
	if err != nil {
		return sl_error(fn, fmt.Sprintf("App install failed: '%v'", err))
	}

	if !check_only {
		// load_version settles the paths the package contests, as for a
		// download and the startup load, so a package installed after the
		// app holding a prefix - `login` included, which core exempts from
		// auth gates - is demoted to its fingerprint.
		na := app_external(id)
		na.load_version(av)
	}

	return sl_encode(av.Version), nil
}

// mochi.app.list() -> list: Get list of installed apps
func api_app_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)

	// As in api_app_icons: the require.function gate runs after the lock is
	// released, so each row carries the version it came from.
	type candidate struct {
		av  *AppVersion
		row map[string]any
	}
	var candidates []candidate

	apps_lock.Lock()
	for id, a := range apps {
		if !valid(id, "entity") && !valid(id, "constant") {
			continue
		}
		if a == nil || (a.latest == nil && a.internal == nil) {
			continue
		}
		av := a.active_locked(user)
		if av == nil || !av.user_allowed(user) {
			continue
		}
		// Skip internal service apps without a Label
		if av.Label == "" {
			continue
		}
		latest := av.Version
		if a.latest != nil {
			latest = a.latest.Version
		}
		result := map[string]any{
			"id":          a.id,
			"name":        a.label(user, av, av.Label),
			"active":      av.Version,
			"latest":      latest,
			"engine":      av.Architecture.Engine,
			"icon":        av.icon(),
			"classes":     av.Classes,
			"shared":      av.Shared,
			"services":    av.Services,
			"paths":       av.Paths,
			"development": a.development,
		}
		if len(av.Themes) > 0 {
			themes := make([]map[string]any, len(av.Themes))
			for i, t := range av.Themes {
				themes[i] = map[string]any{
					"id":     t.ID,
					"label":  a.label(user, av, t.Label),
					"hue":    t.Hue,
					"chroma": t.Chroma,
					"hue_bg": t.HueBG,
				}
			}
			result["themes"] = themes
		}
		candidates = append(candidates, candidate{av: av, row: result})
	}
	apps_lock.Unlock()

	results := make([]map[string]any, 0, len(candidates))
	for _, c := range candidates {
		if !app_listed(t, c.av, user) {
			continue
		}
		results = append(results, c.row)
	}

	text_sort(results, "name")

	return sl_encode(results), nil
}

// app_theme_get returns a theme definition from a specific app, or nil if not found
func app_theme_get(user *User, app_id, theme_id string) *AppTheme {
	apps_lock.Lock()
	defer apps_lock.Unlock()
	a := apps[app_id]
	if a == nil {
		return nil
	}
	av := a.active_locked(user)
	if av == nil {
		return nil
	}
	for i := range av.Themes {
		if av.Themes[i].ID == theme_id {
			return &av.Themes[i]
		}
	}
	return nil
}

// mochi.app.themes() -> list: Get flat list of all themes from all installed apps
func api_app_themes(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)
	var results []map[string]any

	// In dev, pick up theme edits in any app's app.json without requiring
	// the user to first hit that app's web route. reload() is mtime-gated,
	// so on an unchanged manifest this is one stat per app and nothing else.
	if dev_reload {
		apps_lock.Lock()
		to_reload := make([]*AppVersion, 0, len(apps))
		for _, a := range apps {
			if a.latest != nil {
				to_reload = append(to_reload, a.latest)
			}
		}
		apps_lock.Unlock()
		for _, av := range to_reload {
			av.reload()
		}
	}

	apps_lock.Lock()

	// Drop any theme whose definition is byte-for-byte identical to one already
	// seen; dev apps win the dedup so a developer's edits are not shadowed by a
	// published copy of the same app.
	type entry struct {
		app   *App
		av    *AppVersion
		theme AppTheme
	}
	entries := make([]entry, 0)
	gated := make([]*AppVersion, 0)
	for _, a := range apps {
		av := a.active_locked(user)
		if av == nil || !av.user_allowed(user) {
			continue
		}
		if len(av.Themes) == 0 {
			continue
		}
		if av.Require.Function != "" {
			gated = append(gated, av)
		}
		for _, theme := range av.Themes {
			entries = append(entries, entry{app: a, av: av, theme: theme})
		}
	}
	apps_lock.Unlock()

	// A gated app's themes are its own to offer, so they follow the same
	// require.function answer its icon does. Resolved with the lock released,
	// which app_listed needs, then retaken for the rest of the walk.
	if len(gated) > 0 {
		refused := make(map[*AppVersion]bool, len(gated))
		for _, av := range gated {
			if !app_listed(t, av, user) {
				refused[av] = true
			}
		}
		if len(refused) > 0 {
			kept := entries[:0]
			for _, e := range entries {
				if !refused[e.av] {
					kept = append(kept, e)
				}
			}
			entries = kept
		}
	}
	apps_lock.Lock()

	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].app.development && !entries[j].app.development
	})

	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		sig, _ := json.Marshal(e.theme)
		if seen[string(sig)] {
			continue
		}
		seen[string(sig)] = true

		a, av, theme := e.app, e.av, e.theme
		label := a.label(user, av, theme.Label)
		if label == "" {
			label = theme.Label
		}
		result := map[string]any{
			"id":          a.id + ":" + theme.ID,
			"app":         a.id,
			"label":       label,
			"hue":         theme.Hue,
			"chroma":      theme.Chroma,
			"hue_bg":      theme.HueBG,
			"development": a.development,
		}
		if theme.BorderRadius != "" {
			result["border_radius"] = theme.BorderRadius
		}
		if theme.Spacing != "" {
			result["spacing"] = theme.Spacing
		}
		if theme.FontSans != "" {
			result["font_sans"] = theme.FontSans
		}
		if theme.FontMono != "" {
			result["font_mono"] = theme.FontMono
		}
		if theme.IconMask != "" {
			result["icon_mask"] = theme.IconMask
		}
		if theme.IconBackground != "" {
			result["icon_background"] = theme.IconBackground
		}
		if len(theme.Overrides) > 0 {
			result["overrides"] = theme.Overrides
		}
		results = append(results, result)
	}
	apps_lock.Unlock()

	text_sort(results, "label")

	return sl_encode(results), nil
}

// mochi.app.presets() -> dict: The per-density CSS-var bundles referenced by a
// theme's spacing or the user's density override, one entry per density
// ("compact", "comfortable", "spacious").
func api_app_presets(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	result := map[string]any{}
	for _, density := range []string{"compact", "comfortable", "spacious"} {
		vars := style_preset_vars(density)
		bundle := make(map[string]any, len(vars))
		for k, v := range vars {
			bundle[k] = v
		}
		result[density] = bundle
	}
	return sl_encode(result), nil
}

// mochi.app.class.get(class) -> string | None: Get the app bound to a class. Requires apps/read, as mochi.app.class.list does
func api_app_class_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <class: string>")
	}
	class, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid class")
	}
	app_id := apps_class_get(class)
	if app_id == "" {
		return sl.None, nil
	}
	return sl.String(app_id), nil
}

// mochi.app.class.set(class, app_id) -> bool: Bind a class to an app (admin only)
func api_app_class_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 2 {
		return sl_error(fn, "syntax: <class: string>, <app_id: string>")
	}
	class, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid class")
	}
	app_id, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	apps_class_set(class, app_id)
	audit_default_routing_changed(user.Username, "class", class, app_id)
	return sl.True, nil
}

// mochi.app.class.delete(class) -> bool: Remove a class binding (admin only)
func api_app_class_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <class: string>")
	}
	class, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid class")
	}
	apps_class_delete(class)
	audit_default_routing_changed(user.Username, "class", class, "")
	return sl.True, nil
}

// mochi.app.class.list() -> dict: List all class bindings
func api_app_class_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	db := db_apps()
	rows, _ := db.rows("select class, app from classes")
	result := make(map[string]string)
	for _, row := range rows {
		result[row["class"].(string)] = row["app"].(string)
	}
	return sl_encode(result), nil
}

// mochi.app.service.get(service) -> string | None: Get the app bound to a service. Requires apps/read, as mochi.app.service.list does
func api_app_service_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <service: string>")
	}
	service, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid service")
	}
	app_id := apps_service_get(service)
	if app_id == "" {
		return sl.None, nil
	}
	return sl.String(app_id), nil
}

// mochi.app.service.set(service, app_id) -> bool: Bind a service to an app (admin only)
func api_app_service_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 2 {
		return sl_error(fn, "syntax: <service: string>, <app_id: string>")
	}
	service, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid service")
	}
	app_id, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	apps_service_set(service, app_id)
	audit_default_routing_changed(user.Username, "service", service, app_id)
	return sl.True, nil
}

// mochi.app.service.delete(service) -> bool: Remove a service binding (admin only)
func api_app_service_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <service: string>")
	}
	service, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid service")
	}
	apps_service_delete(service)
	audit_default_routing_changed(user.Username, "service", service, "")
	return sl.True, nil
}

// mochi.app.service.list() -> dict: List all service bindings
func api_app_service_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	db := db_apps()
	rows, _ := db.rows("select service, app from services")
	result := make(map[string]string)
	for _, row := range rows {
		result[row["service"].(string)] = row["app"].(string)
	}
	return sl_encode(result), nil
}

// mochi.app.url() -> string: The calling app's URL path prefix - its first
// declared path, or its id when it declares none. This begins every route the
// app serves (/<prefix>/<entity>/-/action).
func api_app_url(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	user := principal_caller(t)
	return sl.String(app.url_path(user)), nil
}

// mochi.app.address(domain, entity="") -> string: The address the calling app answers at
// on a domain this server serves, which a link to one of its pages there is
// built on: the server's address on the domain (mochi.server.url's, the public
// URL the owner set where it names the domain) and the app's own path, where
// no route takes that path; the server's address and the route's path - none
// for a route over the whole domain - where a route to the app takes it, or,
// given an entity (an id or fingerprint), a route to that entity, beneath
// which /<fingerprint>/... reaches the entity's pages; empty where a route
// sends the path elsewhere (another app, another entity, a redirect), or the
// server does not serve the domain. A port given with the domain is set aside
func api_app_address(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var domain, entity string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "domain", &domain, "entity?", &entity); err != nil {
		return sl_error(fn, "%v", err)
	}
	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	return sl.String(app_address(app, principal_caller(t), domain, entity)), nil
}

// app_address is the address an app answers at on a domain
// (mochi.app.address), as a request reaches the app's own path there
// (domain_serving): the app's path is read as the domain's owner - the owner
// of the route over its whole - has it, else as the caller has it, and a
// route's target is resolved as web_path resolves an "app" or "entity"
// route's. An "entity" route answers only for the entity given, "" for none,
// and only where it serves that entity with the app. Of the domains with no
// row of the server's, only the host of the public URL the owner set
// (server_public_setting) answers: a request there reaches the app's own
// path, as mochi.server.url() names it. A port given with the domain is
// set aside: the address is the domain's, as the server answers it.
func app_address(a *App, caller *User, domain string, entity string) string {
	if host, _, err := net.SplitHostPort(domain); err == nil {
		domain = host
	} else if strings.HasPrefix(domain, "[") && strings.HasSuffix(domain, "]") {
		domain = domain[1 : len(domain)-1]
	}
	domain = domain_normalise(domain)
	if domain == "" || (!domain_served(domain) && server_public_setting(domain) == "") {
		return ""
	}
	user := caller
	if root := route_root(domain); root != nil && root.Owner != "" {
		if owner := user_by_uid(root.Owner); owner != nil {
			user = owner
		}
	}
	path := a.url_path(user)
	base := server_public_url(domain)
	match := domain_serving(domain, &url.URL{Path: "/" + path + "/x"})
	if match == nil {
		return base + "/" + path
	}
	prefix := strings.TrimRight(match.route.Path, "/")
	switch match.route.Method {
	case "app":
		if target := app_by_any(user, match.route.Target); target != nil && target.id == a.id {
			return base + prefix
		}
	case "entity":
		if entity == "" {
			return ""
		}
		routed, given := entity_by_any(match.route.Target), entity_by_any(entity)
		if routed == nil || given == nil || routed.ID != given.ID {
			return ""
		}
		if owner := user_owning_entity(routed.ID); owner != nil {
			if served := class_app_for(owner, routed.Class); served != nil && served.id == a.id {
				return base + prefix
			}
		}
	}
	return ""
}

// service_address is the address on a domain (app_address) of the app a
// user's service resolves to (app_for_service), which core builds a link to
// one of the service's pages there on; empty where no app gives the service
// or it does not answer on the domain.
func service_address(user *User, service string, domain string) string {
	a := app_for_service(user, service)
	if a == nil {
		return ""
	}
	return app_address(a, user, domain, "")
}

// app_link is where a link to a page here, written as a path from a host's
// root as a notification or a redirect names one (/forums/<fingerprint>),
// leads on a domain: the path as it stands where no route there takes it,
// which a request reaches as web_path reaches an unrouted path; else the
// address there (app_address) of the app the path's first segment names, as
// web_path resolves an unrouted path's (web_path_app), with the rest of the
// path after it. Empty where the link is not such a path, or a route takes
// it and no app its first segment names answers on the domain.
func app_link(user *User, domain string, link string) string {
	address, err := url.Parse(link)
	if err != nil || address.Scheme != "" || address.Host != "" || !strings.HasPrefix(address.Path, "/") {
		return ""
	}
	if domain_serving(domain, &url.URL{Path: address.Path, RawPath: address.RawPath}) == nil {
		return link
	}
	path, tail := link, ""
	if i := strings.IndexAny(link, "?#"); i >= 0 {
		path, tail = link[:i], link[i:]
	}
	first, rest, nested := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	segment, err := url.PathUnescape(first)
	if err != nil {
		return ""
	}
	a := web_path_app(user, segment)
	if a == nil {
		return ""
	}
	base := app_address(a, user, domain, "")
	if base == "" {
		return ""
	}
	if nested {
		base += "/" + rest
	}
	return base + tail
}

// mochi.app.services() -> list: The services the calling app is the active
// handler for. P2P frames route by service, not by URL path prefix - the two
// differ for some apps (paths ["comptroller"], services ["market"]).
func api_app_services(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}
	user := principal_caller(t)
	if user == nil {
		user = principal_owner(t)
	}
	return sl_encode(app_services(app, user)), nil
}

// mochi.app.path.get(path) -> string | None: Get the app bound to a path. Requires apps/read, as mochi.app.path.list does
func api_app_path_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <path: string>")
	}
	path, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid path")
	}
	app_id := apps_path_get(path)
	if app_id == "" {
		return sl.None, nil
	}
	return sl.String(app_id), nil
}

// mochi.app.path.set(path, app_id) -> bool: Bind a path to an app (admin only)
func api_app_path_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 2 {
		return sl_error(fn, "syntax: <path: string>, <app_id: string>")
	}
	path, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid path")
	}
	app_id, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	if app_path_reserved(path) {
		return sl_error(fn, "path %q is reserved for a protocol engine or the home page", path)
	}
	apps_path_set(path, app_id)
	audit_default_routing_changed(user.Username, "path", path, app_id)
	return sl.True, nil
}

// mochi.app.path.delete(path) -> bool: Remove a path binding (admin only)
func api_app_path_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <path: string>")
	}
	path, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid path")
	}
	apps_path_delete(path)
	audit_default_routing_changed(user.Username, "path", path, "")
	return sl.True, nil
}

// mochi.app.path.list() -> dict: List all path bindings
func api_app_path_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	db := db_apps()
	rows, _ := db.rows("select path, app from paths")
	result := make(map[string]string)
	for _, row := range rows {
		result[row["path"].(string)] = row["app"].(string)
	}
	return sl_encode(result), nil
}

// mochi.app.version.get(app_id) -> dict | None: Get the default version/track for an app
func api_app_version_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <app_id: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	a := app_by_id(app_id)
	if a == nil {
		return sl.None, nil
	}
	version, track := a.default_version()
	if version == "" && track == "" {
		return sl.None, nil
	}
	return sl_encode(map[string]string{"version": version, "track": track}), nil
}

// mochi.app.version.set(app_id, version, track) -> bool: Set the default version/track for an app (admin only)
func api_app_version_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) < 1 || len(args) > 3 {
		return sl_error(fn, "syntax: <app_id: string>, [version: string], [track: string]")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	a := app_by_id(app_id)
	if a == nil {
		return sl_error(fn, "app not found")
	}
	version := ""
	track := ""
	if len(args) > 1 && args[1] != sl.None {
		version, _ = sl.AsString(args[1])
	}
	if len(args) > 2 && args[2] != sl.None {
		track, _ = sl.AsString(args[2])
	}
	a.set_default_version(version, track, user.Username)
	return sl.True, nil
}

// mochi.app.version.download(app_id, version, peer?) -> bool: Download a specific version from publisher
// Pass peer (a libp2p id or a publisher entity id) for an app the directory
// does not list. It selects where to ask, not what may be served: the stream
// handshake requires the answering host to prove it holds app_id.
func api_app_version_download(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Same permission as mochi.app.package.install: this reaches the same
	// app_install, so gating only that one leaves it bypassable here - the
	// handshake bounds what may be served, not which version gets installed.
	if err := require_permission(t, fn, "apps/install"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() && setting_effective("apps_install_user") != "true" {
		return sl_error(fn, "not allowed to install apps")
	}
	if len(args) < 2 || len(args) > 3 {
		return sl_error(fn, "syntax: <app_id: string>, <version: string>, [peer: string]")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok || !valid(app_id, "entity") {
		return sl_error(fn, "invalid app_id")
	}
	version, ok := sl.AsString(args[1])
	if !ok || !valid(version, "version") {
		return sl_error(fn, "invalid version")
	}
	peer := ""
	if len(args) > 2 {
		peer, _ = sl.AsString(args[2])
		if peer != "" && !valid(peer, "entity") && !valid(peer, "peer") {
			return sl_error(fn, "invalid peer %q", peer)
		}
	}

	// Check if already installed
	if app_has_version(app_id, version) {
		return sl.True, nil
	}

	// Download from publisher
	if !app_download_version(app_id, version, peer) {
		return sl.False, nil
	}
	return sl.True, nil
}

// mochi.app.version.refresh(app_id) -> dict: Bring an app up to date with its publisher: ask it, at the publisher the installed versions record and then wherever the directory says, for its tracks, download the version each names, and record each track whose version the server then holds and its default track, which a binding to a track and a server with no binding of its own then follow. Answers {"answered": whether the publisher answered, "installed": the versions downloaded, "failed": the versions whose download failed, tried again at the next check}. Requires the apps/install permission, and the administrator role unless the apps_install_user setting is "true", as mochi.app.version.download does
func api_app_version_refresh(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Gated as mochi.app.version.download, which reaches the same downloads.
	if err := require_permission(t, fn, "apps/install"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() && setting_effective("apps_install_user") != "true" {
		return sl_error(fn, "not allowed to install apps")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <app_id: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok || !valid(app_id, "entity") {
		return sl_error(fn, "invalid app_id")
	}

	// A dict, where a bool answered before: one is truthy, so an app reading
	// the bool takes every answer as the publisher having answered.
	checked := app_refresh(app_id)
	return sl_encode(map[string]any{"answered": checked.answered, "installed": checked.installed, "failed": checked.failed}), nil
}

// mochi.app.track.set(app_id, track, version) -> bool: Set the version for a track (admin only)
func api_app_track_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 3 {
		return sl_error(fn, "syntax: <app_id: string>, <track: string>, <version: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	track, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid track")
	}
	version, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid version")
	}
	a := app_by_id(app_id)
	if a == nil {
		return sl_error(fn, "app not found")
	}
	a.set_track(track, version, user.Username)
	return sl.True, nil
}

// mochi.app.track.list(app_id) -> dict: List all tracks for an app
func api_app_track_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <app_id: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}
	a := app_by_id(app_id)
	if a == nil {
		return sl_encode(map[string]string{}), nil
	}
	return sl_encode(a.tracks()), nil
}

// mochi.app.version.list(app_id) -> list: List all installed versions of an app
func api_app_version_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <app_id: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid app_id")
	}

	// For published apps (entity IDs), scan the disk for installed versions
	if valid(app_id, "entity") {
		dir := fmt.Sprintf("%s/apps/%s", data_dir, app_id)
		entries, err := file_list(dir)
		if err != nil {
			return sl_encode([]string{}), nil
		}
		var versions []string
		for _, v := range entries {
			if valid(v, "version") {
				versions = append(versions, v)
			}
		}
		slices.SortFunc(versions, version_order)
		return sl_encode(versions), nil
	}

	// For dev apps, use the in-memory versions map
	a := app_by_id(app_id)
	if a == nil {
		return sl_encode([]string{}), nil
	}
	apps_lock.Lock()
	var versions []string
	for v := range a.versions {
		versions = append(versions, v)
	}
	apps_lock.Unlock()
	slices.SortFunc(versions, version_order)
	return sl_encode(versions), nil
}

// version_order orders versions lowest first, numerically as version_greater
// compares them, so 0.9 comes before 0.10; two it holds equal, such as 1.0 and
// 1.0.0, are ordered as text.
func version_order(a, b string) int {
	switch {
	case version_greater(a, b):
		return 1
	case version_greater(b, a):
		return -1
	}
	return strings.Compare(a, b)
}

// mochi.app.cleanup() -> int: Remove unused app versions (admin only)
func api_app_cleanup(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	u := principal_caller(t)
	if u == nil || !u.administrator() {
		return sl_error(fn, "not administrator")
	}
	removed := apps_cleanup_unused_versions(0)
	return sl.MakeInt(removed), nil
}

// mochi.app.remove(app_id) -> bool: Remove an installed app: unregister every version, clear the server's and every user's version, track, class, service and path bindings naming it, delete the entity mochi.app.package.create made for it, and delete its directory once requests already running in it have finished. True when removed, False for an id no installed app has. Refuses a default app and a development app. Requires the administrator role and the apps/write permission
func api_app_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil || !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <app_id: string>")
	}
	app_id, ok := sl.AsString(args[0])
	if !ok || app_id == "" {
		return sl_error(fn, "invalid app_id")
	}

	a := app_by_id(app_id)
	if a == nil {
		return sl.False, nil
	}
	if app_default(a) {
		return sl_error(fn, "app %q is a default app and cannot be removed", app_id)
	}
	if a.development {
		return sl_error(fn, "app %q is a development app and cannot be removed", app_id)
	}
	if !app_remove(a) {
		return sl.False, nil
	}
	audit_app_removed(user.Username, app_id)
	return sl.True, nil
}

// app_remove unregisters a published app and every version of it, moves its
// directory into apps_removed at once, so a restart does not load it again,
// clears the rows naming it in apps.db and in each user's bindings, deletes the
// entity mochi.app.package.create made for it, and settles the paths it held
// on the apps left. The moved files are deleted after apps_removal_delay, as
// an unused version's are. An entity core did not make - a publisher's own
// app, an install before the entities table - is left to its owner. False
// when the app was no longer registered.
func app_remove(a *App) bool {
	apps_lock.Lock()
	if apps[a.id] != a {
		apps_lock.Unlock()
		return false
	}
	delete(apps, a.id)
	versions := make([]string, 0, len(a.versions))
	for v := range a.versions {
		versions = append(versions, v)
	}
	apps_lock.Unlock()
	// Once the app is out of the registry, the paths it held go back to the
	// apps behind it and cached resolutions are dropped, whatever fails below.
	defer apps_paths_settle()

	if valid(a.id, "entity") {
		dirs := app_version_directories(a.id, versions)
		if area := app_directory_remove(filepath.Join(data_dir, "apps", a.id), dirs); area != "" {
			time.AfterFunc(apps_removal_delay(), func() {
				if err := os.RemoveAll(area); err != nil {
					warn("Failed to delete removed app directory %s: %v", area, err)
				}
			})
		}
	}

	db := db_apps()
	made, _ := db.exists("select app from entities where app=?", a.id)
	for _, table := range []string{"versions", "tracks", "published", "classes", "services", "paths", "apps", "entities"} {
		if err := db.exec_e("delete from "+table+" where app=?", a.id); err != nil {
			warn("App %q removed, but its %s rows could not be deleted: %v", a.id, table, err)
		}
	}
	if made {
		var e Entity
		if db_open("db/users.db").scan(&e, "select * from entities where id=?", a.id) {
			e.delete()
		}
	}

	// Each user's bindings to the app go, and so do the permissions they
	// granted it and its setup record, revokes included: the same id
	// installed again starts from its default grants and asks for the rest.
	// One user's file that cannot be opened or written costs that user's rows
	// alone.
	users := db_open("db/users.db")
	rows, err := users.rows("select uid from users")
	if err != nil {
		warn("App %q removed, but the users whose bindings and permissions it held could not be read: %v", a.id, err)
	}
	for _, row := range rows {
		uid := row_string(row, "uid")
		if uid == "" || !file_exists(filepath.Join(data_dir, "users", uid, "user.db")) {
			continue
		}
		bindings := db_user(&User{UID: uid}, "user")
		if bindings == nil {
			warn("App %q removed, but user %q's bindings and permissions for it could not be opened", a.id, uid)
			continue
		}
		for _, table := range []string{"versions", "classes", "services", "paths", "permissions", "apps"} {
			if err := bindings.exec_e("delete from "+table+" where app=?", a.id); err != nil {
				warn("App %q removed, but user %q's %s rows for it could not be deleted: %v", a.id, uid, table, err)
			}
		}
		bindings.close()
	}
	return true
}

// apps_removed is the directory under apps/ holding removed apps' files until
// their grace has passed. The loader and the daily pass take only entity ids
// from apps/, and its leading dot is none, so a removal survives a restart;
// apps_start empties it.
func apps_removed() string {
	return filepath.Join(apps_dir(), ".removed")
}

// app_directory_remove moves a removed app's directory, at path, into a fresh
// directory under apps_removed, and answers that directory, or "" when there
// was nothing to move. It runs under compressed_lock, where an install puts a
// version's directory in place. While every version directory in path is one
// the removal recorded - still the same directory, holding the same install's
// mark - the whole of path moves in one rename. Otherwise an install has come
// since: only the recorded ones move, and path stays with the new install.
func app_directory_remove(path string, dirs []app_version_directory) string {
	compressed_lock.Lock()
	defer compressed_lock.Unlock()
	entries, err := os.ReadDir(path)
	if err != nil {
		return ""
	}

	recorded := func(directory string) bool {
		for _, dir := range dirs {
			if filepath.Clean(dir.path) != directory {
				continue
			}
			current, err := os.Stat(directory)
			return err == nil && os.SameFile(current, dir.information) && app_version_marked(directory) == dir.mark
		}
		return false
	}
	whole := true
	for _, entry := range entries {
		if entry.IsDir() && !recorded(filepath.Join(path, entry.Name())) {
			whole = false
			break
		}
	}

	area := filepath.Join(apps_removed(), uid())
	target := filepath.Join(area, filepath.Base(path))
	if whole {
		err = os.MkdirAll(area, 0o700)
		if err == nil {
			err = os.Rename(path, target)
		}
	} else if err = os.MkdirAll(target, 0o700); err == nil {
		for _, dir := range dirs {
			if !recorded(filepath.Clean(dir.path)) {
				continue
			}
			if failure := os.Rename(dir.path, filepath.Join(target, filepath.Base(dir.path))); failure != nil {
				err = failure
			}
		}
	}
	if err != nil {
		warn("Failed to move removed app directory %s: %v", path, err)
	}
	return area
}

// apps_removed_sweep deletes what removals left in apps_removed: at a start no
// request is running in a removed app, so its grace is over.
func apps_removed_sweep() {
	if err := os.RemoveAll(apps_removed()); err != nil {
		warn("Failed to delete removed app directories %s: %v", apps_removed(), err)
	}
}

// apps_versions_previous is how many versions below the highest the daily pass
// keeps for rollback, besides every version a default, a track or a user's
// binding names. A rollback past them downloads the version again.
const apps_versions_previous = 1

// apps_removal_grace is how long a removed version's directory stays on disk,
// when set; unset, the longer action timeout and five minutes. A request that
// resolved the version before its removal still loads its files - another
// Starlark file, a label catalogue, an asset - for up to that long. A var so a
// test can shorten it.
var apps_removal_grace time.Duration

// apps_cleanup_unused_versions removes app versions not referenced by system
// defaults, user bindings or tracks, other than the highest (the fallback) and
// the previous versions below it, and returns how many it removed. Each is
// unregistered at once and its directory deleted after apps_removal_grace.
func apps_cleanup_unused_versions(previous int) int {
	removed := 0

	apps_lock.Lock()
	app_ids := make([]string, 0, len(apps))
	for id := range apps {
		app_ids = append(app_ids, id)
	}
	apps_lock.Unlock()

	for _, app_id := range app_ids {
		a := app_by_id(app_id)
		if a == nil {
			continue
		}

		// Collect versions in use for this app. Only versions registered
		// before the scan are removed: one installed while it runs is not
		// in the bindings and tracks it read.
		in_use := make(map[string]bool)
		known := make(map[string]bool)
		apps_lock.Lock()
		for v := range a.versions {
			known[v] = true
		}
		// The version the server runs by its publisher's default track; the
		// tracks' own versions are kept below.
		if av, recorded := a.published(); recorded && av != nil {
			in_use[av.Version] = true
		}
		apps_lock.Unlock()
		if _, version := a.published_record(); version != "" {
			in_use[version] = true
		}

		// Highest version is always kept as fallback. Numerically: as strings
		// "0.9" sorts above "0.10", and the one that lost was a.latest.
		apps_lock.Lock()
		var highest string
		for v := range a.versions {
			if highest == "" || version_greater(v, highest) {
				highest = v
			}
		}
		apps_lock.Unlock()
		if highest != "" {
			in_use[highest] = true
		}

		// And the previous versions below it, newest first, for rollback.
		if previous > 0 {
			apps_lock.Lock()
			versions := make([]string, 0, len(a.versions))
			for v := range a.versions {
				versions = append(versions, v)
			}
			apps_lock.Unlock()
			sort.Slice(versions, func(i, j int) bool { return version_greater(versions[i], versions[j]) })
			for i := 1; i < len(versions) && i <= previous; i++ {
				in_use[versions[i]] = true
			}
		}

		// What a binding names is kept, and what it runs: while a track's
		// version has not arrived it runs the highest installed below it
		// (track_version), which the resolver reaches through the same helper.
		bound := func(version, track string) {
			if version != "" {
				in_use[version] = true
			}
			named := ""
			if track != "" {
				named = a.track(track)
			}
			if named != "" {
				in_use[named] = true
			}
			apps_lock.Lock()
			if named != "" {
				if av := a.track_version(named); av != nil {
					in_use[av.Version] = true
				}
			}
			if av := a.resolve_version(version, track); av != nil {
				in_use[av.Version] = true
			}
			apps_lock.Unlock()
		}

		// The server's own binding
		bound(a.default_version())

		// Every track of this app, whoever is bound to it
		for _, v := range a.tracks() {
			in_use[v] = true
			apps_lock.Lock()
			if av := a.track_version(v); av != nil {
				in_use[av.Version] = true
			}
			apps_lock.Unlock()
		}

		// Every user's binding, a suspended or inactive user's included: the
		// version they are bound to is there when they come back.
		db := db_open("db/users.db")
		rows, err := db.rows("select uid from users")
		if err != nil {
			warn("Apps cleanup skipping %q: the users bound to its versions could not be read: %v", app_id, err)
			continue
		}
		for _, row := range rows {
			user_id := row_string(row, "uid")
			if user_id == "" || !file_exists(filepath.Join(data_dir, "users", user_id, "user.db")) {
				continue
			}
			bindings := db_user(&User{UID: user_id}, "user")
			if bindings == nil {
				warn("Apps cleanup skipping %q: user %q's bindings could not be opened", app_id, user_id)
				in_use = nil
				break
			}
			binding, err := bindings.row("select version, track from versions where app=?", app_id)
			bindings.close()
			if err != nil {
				warn("Apps cleanup skipping %q: user %q's bindings could not be read: %v", app_id, user_id, err)
				in_use = nil
				break
			}
			if binding != nil {
				bound(row_string(binding, "version"), row_string(binding, "track"))
			}
		}
		if in_use == nil {
			continue
		}

		// Remove versions not in use
		apps_lock.Lock()
		var to_delete []string
		for v := range a.versions {
			if known[v] && !in_use[v] {
				delete(a.versions, v)
				to_delete = append(to_delete, v)
				removed++
			}
		}
		if len(to_delete) > 0 {
			// a.latest may name a version just removed, and resolve_active_locked
			// falls back to it: recompute from the survivors.
			a.latest = nil
			for v, av := range a.versions {
				if a.latest == nil || version_greater(v, a.latest.Version) {
					a.latest = av
				}
			}
		}
		apps_lock.Unlock()
		if len(to_delete) > 0 {
			resolution_invalidate()
		}

		// Delete version directories from disk (only for published apps),
		// once a request that resolved one before its removal has finished:
		// a call may queue, compute and then serve a file for up to the file
		// timeout. Each is named by the directory it was, so one reinstalled
		// in the meantime - a new directory renamed into the same path - is
		// left alone.
		if valid(app_id, "entity") && len(to_delete) > 0 {
			dirs := app_version_directories(app_id, to_delete)
			time.AfterFunc(apps_removal_delay(), func() { apps_versions_delete(dirs) })
		}
	}

	return removed
}

// apps_removal_delay is how long an unregistered version's directory stays on
// disk (apps_removal_grace).
func apps_removal_delay() time.Duration {
	if apps_removal_grace > 0 {
		return apps_removal_grace
	}
	return max(starlark_default_timeout, starlark_file_timeout) + 5*time.Minute
}

// app_version_directories are the directories of an app's versions as they
// are now, for apps_versions_delete once they are unregistered.
func app_version_directories(id string, versions []string) []app_version_directory {
	var dirs []app_version_directory
	for _, v := range versions {
		path := fmt.Sprintf("%s/apps/%s/%s", data_dir, id, v)
		if information, err := os.Stat(path); err == nil {
			dirs = append(dirs, app_version_directory{path: path, information: information, mark: app_version_marked(path)})
		}
	}
	return dirs
}

// app_version_directory is an unregistered version's directory as it was when
// it was unregistered: the directory, and the mark its install left in it.
type app_version_directory struct {
	path        string
	information os.FileInfo
	mark        string
}

// app_version_marker is the file in a version's directory naming the install
// that made it. A directory removed and another made at the same path can be
// given the freed inode, so the inode alone does not say which install a
// directory is; the mark does.
const app_version_marker = ".install"

// app_version_mark writes a new install's mark into the directory that will
// become its version's, in place of any the package carried.
func app_version_mark(directory string) error {
	return os.WriteFile(filepath.Join(directory, app_version_marker), []byte(uid()), 0o644)
}

// app_version_marked reads the mark of the install that made a version's
// directory: "" for one installed before installs were marked.
func app_version_marked(directory string) string {
	data, err := os.ReadFile(filepath.Join(directory, app_version_marker))
	if err != nil {
		return ""
	}
	return string(data)
}

// apps_versions_delete removes the directories of app versions already
// unregistered, each only while it is still the directory that was: the same
// directory holding the same install's mark. Under compressed_lock, which
// app_install holds to replace a version's directory.
func apps_versions_delete(dirs []app_version_directory) {
	for _, dir := range dirs {
		compressed_lock.Lock()
		current, err := os.Stat(dir.path)
		if err == nil && os.SameFile(current, dir.information) && app_version_marked(dir.path) == dir.mark {
			err = os.RemoveAll(dir.path)
			if err != nil {
				warn("Failed to delete app version directory %s: %v", dir.path, err)
			} else {
				info("Deleted unused app version directory %s", dir.path)
			}
		}
		compressed_lock.Unlock()
	}
}

// Compare two semantic version strings (e.g., "0.2", "0.3.1")
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
// Comparison uses the precision of the shorter version:
// "0.2" means "any 0.2.x", so version_compare("0.2.37", "0.2") returns 0.
// "0.2.0" means exactly 0.2.0, so version_compare("0.2.37", "0.2.0") returns 1.
func version_compare(a, b string) int {
	parts_a := strings.Split(a, ".")
	parts_b := strings.Split(b, ".")

	// Compare only up to the segment count of the shorter version
	minimum := len(parts_a)
	if len(parts_b) < minimum {
		minimum = len(parts_b)
	}

	for i := 0; i < minimum; i++ {
		num_a, _ := strconv.Atoi(parts_a[i])
		num_b, _ := strconv.Atoi(parts_b[i])
		if num_a > num_b {
			return 1
		}
		if num_a < num_b {
			return -1
		}
	}
	return 0
}

// mochi.app.asset.exists(path) -> bool: Check if a file exists in the app's directory
func api_app_asset_exists(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <path: string>")
	}

	path, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "path must be a string")
	}
	if !valid(path, "filepath") {
		return sl.False, nil
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	user := principal_caller(t)
	root, err := app_asset_root(app, user)
	if err != nil {
		return sl.False, nil
	}
	defer root.Close()

	if _, err := root.Stat(path); err != nil {
		return sl.False, nil
	}
	return sl.True, nil
}

// mochi.app.asset.list(path) -> list: List files in an app directory
func api_app_asset_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <path: string>")
	}

	path, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "path must be a string")
	}
	if !valid(path, "filepath") {
		return sl.NewList(nil), nil
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	user := principal_caller(t)
	root, err := app_asset_root(app, user)
	if err != nil {
		return sl_encode([]string{}), nil
	}
	defer root.Close()

	information, err := root.Stat(path)
	if err != nil || !information.IsDir() {
		return sl_encode([]string{}), nil
	}

	directory, err := root.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return sl_encode([]string{}), nil
	}
	defer directory.Close()

	found, err := directory.ReadDir(-1)
	if err != nil {
		return sl_error(fn, "unable to list directory: %v", err)
	}
	entries := []string{}
	for _, entry := range found {
		entries = append(entries, entry.Name())
	}
	return sl_encode(entries), nil
}

// mochi.app.asset.read(path) -> bytes: Read a file from the app's directory
func api_app_asset_read(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <path: string>")
	}

	path, ok := sl.AsString(args[0])
	if !ok || !valid(path, "filepath") {
		return sl_error(fn, "invalid path")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	user := principal_caller(t)
	root, err := app_asset_root(app, user)
	if err != nil {
		return sl_error(fn, "no active app version")
	}
	defer root.Close()

	f, err := root.Open(path)
	if err != nil {
		return sl_error(fn, "file not found")
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		return sl_error(fn, "unable to read file: %v", err)
	}
	return sl.Bytes(data), nil
}

// mochi.app.asset.contains(path, line) -> bool: Whether a file in the app's directory holds line as a whole line. The file's lines must be sorted bytewise; it is searched in place, never read whole
func api_app_asset_contains(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <path: string>, <line: string>")
	}

	path, ok := sl.AsString(args[0])
	if !ok || !valid(path, "filepath") {
		return sl_error(fn, "invalid path")
	}
	line, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "line must be a string")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	user := principal_caller(t)
	root, err := app_asset_root(app, user)
	if err != nil {
		return sl_error(fn, "no active app version")
	}
	defer root.Close()

	f, err := root.Open(path)
	if err != nil {
		return sl_error(fn, "file not found")
	}
	defer f.Close()

	information, err := f.Stat()
	if err != nil || information.IsDir() {
		return sl_error(fn, "file not found")
	}

	found, err := asset_sorted_contains(f, information.Size(), line)
	if err != nil {
		return sl_error(fn, "unable to read file: %v", err)
	}
	return sl.Bool(found), nil
}

// asset_sorted_contains reports whether the file, whose lines are sorted
// bytewise as stored, holds target as a whole line. Lines end in "\n", the
// last one optionally; every other byte is part of its line, a "\r" included,
// so a file sorted with "\r\n" endings holds "apple\r", not "apple". It is a
// binary search over byte offsets. Each probe scans for the next line start
// only inside the range still in play, and reads no more of that line than
// the target's length and one byte, which decides the comparison: one very
// long line costs about one pass over it, not one per probe.
func asset_sorted_contains(file io.ReaderAt, size int64, target string) (bool, error) {
	if strings.Contains(target, "\n") {
		return false, nil
	}
	want := []byte(target)

	// The target's line, if present, starts at an offset in [low, high).
	// Every line starts before the end of the file: a final "\n" ends the
	// last line rather than starting an empty one.
	low, high := int64(0), size
	for low < high {
		middle := low + (high-low)/2

		// The first line starting at or after middle, if one starts before
		// high.
		start := middle
		if middle > 0 {
			newline, err := asset_newline(file, middle-1, high)
			if err != nil {
				return false, err
			}
			start = newline + 1
		}
		if start >= high {
			high = middle
			continue
		}

		head, err := asset_head(file, start, size, len(want)+1)
		if err != nil {
			return false, err
		}
		switch bytes.Compare(head, want) {
		case 0:
			return true, nil
		case -1:
			// The target sorts after this line, so it starts after it.
			low = start + 1
		default:
			// Nothing starts between middle and this line's start.
			high = middle
		}
	}
	return false, nil
}

// asset_newline answers the offset of the first "\n" at or after offset and
// before limit, or limit when there is none.
func asset_newline(file io.ReaderAt, offset, limit int64) (int64, error) {
	chunk := make([]byte, 256)
	for position := offset; position < limit; {
		length := min(int64(len(chunk)), limit-position)
		n, err := file.ReadAt(chunk[:length], position)
		if index := bytes.IndexByte(chunk[:n], '\n'); index >= 0 {
			return position + int64(index), nil
		}
		position += int64(n)
		if err != nil && err != io.EOF {
			return 0, err
		}
		if n == 0 {
			// The file is shorter than its size said: it ends here.
			return limit, nil
		}
	}
	return limit, nil
}

// asset_head reads the line starting at offset, up to its "\n" or the end of
// the file, but no more than length bytes of it. A line that long is longer
// than any target the caller compares it with, so its first length bytes
// order it as the whole line would.
func asset_head(file io.ReaderAt, offset, size int64, length int) ([]byte, error) {
	head := make([]byte, min(int64(length), size-offset))
	n, err := file.ReadAt(head, offset)
	if err != nil && err != io.EOF {
		return nil, err
	}
	head = head[:n]
	if index := bytes.IndexByte(head, '\n'); index >= 0 {
		head = head[:index]
	}
	return head, nil
}
