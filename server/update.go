// Mochi server: Update check
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Daily HTTPS poll of packages.mochi-os.org/<platform>/versions.json. A newer
// release on the running track notifies every administrator.

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	update_initial_lag      = 5 * time.Minute
	update_interval         = 24 * time.Hour
	update_timeout          = 30 * time.Second
	update_install_timeout  = 10 * time.Minute
	update_install_pre_wait = 5 // seconds before msiexec runs, lets the service exit cleanly

	// Ceilings on what a manifest can make us read. The manifest is a few
	// hundred bytes and the MSI is tens of megabytes; these bound the damage
	// if the package host is compromised or simply wrong, since a download
	// that fills the data volume takes the server down with it.
	update_manifest_maximum = 1 << 20   // 1 MiB
	update_artifact_maximum = 256 << 20 // 256 MiB

	// A manifest older than this is reported to the administrator: nothing
	// re-signs a manifest between releases, so age alone does not prove a
	// replay, but past this the server cannot tell whether it is current. One
	// generated further ahead than the skew allowance is refused, since it
	// would raise the replay watermark past every real manifest to come.
	update_manifest_stale = 60 * 24 * time.Hour
	update_manifest_skew  = 24 * time.Hour
)

// update_tracks are the release tracks a server can follow: production, the
// two-part public releases built for every platform, and development, the
// three-part builds between them, published as .deb packages only.
var update_tracks = []string{"production", "development"}

// update_track is the track this server follows, [update] track in
// mochi.conf. Unset means production; a name that is not a track is reported
// and treated as production, so a typo never silences the daily check.
func update_track() string {
	track := ini_string("update", "track", "")
	if track == "" {
		return "production"
	}
	for _, known := range update_tracks {
		if track == known {
			return track
		}
	}
	warn("Server update: %q is not a release track, following production", track)
	return "production"
}

// update_install_lock guards against concurrent install attempts (e.g. an
// admin clicking the button twice).
var update_install_lock sync.Mutex

// update_manifest_public_key is the release-signing public key, ed25519, base64
// of its 32 raw bytes; the private half lives only on the release machine
// (core/local/update-signing.key). Pinned rather than fetched: the manifest's
// digests come from the same host as the artifacts they describe.
const update_manifest_public_key = "e8W9tRQLNhmcqDAxIYSuKyXGPSThMC90FWSQMCktMAA="

// update_versions is the per-platform versions.json. Generated is when the
// release wrote it and Platform the subtree it was written for; both are
// checked by update_manifest_fresh before anything else is read. Releases is
// keyed by version string and carries the integrity data the self-installer
// verifies before it hands an artifact to the system installer.
type update_versions struct {
	Generated int64                     `json:"generated"`
	Platform  string                    `json:"platform"`
	Tracks    map[string]string         `json:"tracks"`
	Releases  map[string]update_release `json:"releases"`
}

// update_release describes one downloadable artifact. File is relative to the
// platform directory, so the manifest names the exact file rather than the
// self-installer guessing it.
type update_release struct {
	File   string `json:"file"`
	Size   int64  `json:"size"`
	Sha256 string `json:"sha256"`
}

// update_base is the platform's directory on the package host, without a
// trailing slash. Empty when the running build has no known package subtree.
func update_base() string {
	path := update_url_path()
	if path == "" {
		return ""
	}
	return "https://packages.mochi-os.org/" + path
}

// update_fetch retrieves one URL, bounded, returning its body.
func update_fetch(url string, maximum int64) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), update_timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %v", err)
	}
	resp, err := vendor_client(0).Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch %s: status %d", url, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maximum))
	if err != nil {
		return nil, fmt.Errorf("read %s: %v", url, err)
	}
	return body, nil
}

// update_manifest_verify checks the detached signature over the manifest bytes
// against the pinned public key. A malformed pinned key is a build mistake, so
// it fails closed rather than skipping.
func update_manifest_verify(manifest, signature []byte) error {
	key, err := base64.StdEncoding.DecodeString(update_manifest_public_key)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return fmt.Errorf("update manifest key is not a valid ed25519 public key")
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(signature)))
	if err != nil {
		return fmt.Errorf("manifest signature is not valid base64: %v", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(key), manifest, sig) {
		return fmt.Errorf("manifest signature does not verify against the release key")
	}
	return nil
}

// update_manifest fetches the running platform's versions.json, verifies its
// signature, and parses it. Nothing in the manifest is trusted until the
// signature checks: the digests it carries only bind the artifacts to the
// manifest, and the signature is what binds the manifest to us.
func update_manifest() (*update_versions, error) {
	base := update_base()
	if base == "" {
		return nil, fmt.Errorf("no URL path for build_platform=%q", build_platform)
	}

	body, err := update_fetch(base+"/versions.json", update_manifest_maximum)
	if err != nil {
		return nil, err
	}
	signature, err := update_fetch(base+"/versions.json.sig", update_manifest_maximum)
	if err != nil {
		return nil, fmt.Errorf("signature: %v", err)
	}
	if err := update_manifest_verify(body, signature); err != nil {
		return nil, err
	}

	var v update_versions
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, fmt.Errorf("parse manifest: %v", err)
	}
	accepted, _ := strconv.ParseInt(setting_get("update_generated", "0"), 10, 64)
	stale, err := update_manifest_fresh(&v, update_url_path(), time.Now(), accepted)
	if err != nil {
		return nil, err
	}
	if v.Generated > accepted {
		setting_set("update_generated", strconv.FormatInt(v.Generated, 10))
	}
	if stale {
		warn("Server update: the %s manifest was generated on %s and nothing newer has been published since; this server cannot tell whether %s is current", update_url_path(), time.Unix(v.Generated, 0).UTC().Format("2006-01-02"), build_version)
	}
	return &v, nil
}

// update_manifest_fresh decides whether a verified manifest may be trusted for
// what it says. The signature binds the bytes to the release key; this binds
// them to now. A manifest with no generation time, for another platform,
// generated after tomorrow, or older than the last one this server accepted
// is refused, so a host that can only replay old signed manifests cannot hold
// the server on a release it has already moved past. Age beyond
// update_manifest_stale is returned rather than refused: nothing re-signs a
// manifest between releases, so an old one is reported, not rejected.
func update_manifest_fresh(v *update_versions, platform string, now time.Time, accepted int64) (bool, error) {
	if v.Generated <= 0 {
		return false, fmt.Errorf("manifest carries no generation time")
	}
	if v.Platform != platform {
		return false, fmt.Errorf("manifest is for platform %q, not %q", v.Platform, platform)
	}
	generated := time.Unix(v.Generated, 0)
	if generated.After(now.Add(update_manifest_skew)) {
		return false, fmt.Errorf("manifest generated %s is in the future", generated.UTC().Format(time.RFC3339))
	}
	if v.Generated < accepted {
		return false, fmt.Errorf("manifest generated %s is older than the last accepted, %s", generated.UTC().Format(time.RFC3339), time.Unix(accepted, 0).UTC().Format(time.RFC3339))
	}
	return now.Sub(generated) > update_manifest_stale, nil
}

// update_manager polls packages.mochi-os.org once a day and notifies admins
// when a newer version is available on the configured track. Also clears any
// stale update_pending / update_notified state left over from a previous
// install attempt — see update_install_clear_on_match for the success path.
func update_manager() {
	update_install_clear_on_match()

	if build_version == "" || build_platform == "" {
		debug("Server update: skipped (build_version=%q build_platform=%q)", build_version, build_platform)
		return
	}
	if !ini_bool("update", "check", true) {
		info("Server update: daily check disabled by config")
		return
	}
	info("Server update: following the %s track", update_track())

	// Each check is guarded, so a panic in one costs that check and not the
	// server.
	time.Sleep(update_initial_lag)
	guard("update check", nil, update_check)
	for range time.Tick(update_interval) {
		guard("update check", nil, update_check)
	}
}

// update_install_clear_on_match runs at startup. update_notified or
// update_pending at build_version means the install succeeded; a stale pending
// is cleared too, so an "Installing…" indicator cannot outlive a crash.
func update_install_clear_on_match() {
	notified := setting_get("update_notified", "")
	if notified != "" && !version_greater(notified, build_version) {
		setting_set("update_notified", "")
	}
	pending := setting_get("update_pending", "")
	if pending != "" {
		setting_set("update_pending", "")
	}
}

// update_check fetches the per-platform versions.json, compares the
// production track to build_version, and dispatches notifications when newer.
func update_check() {
	v, err := update_manifest()
	if err != nil {
		info("Server update: %v", err)
		return
	}

	track := update_track()
	latest, ok := v.Tracks[track]
	if !ok || latest == "" {
		info("Server update: no %q track in the %s manifest", track, build_platform)
		return
	}

	setting_set("update_checked", strconv.FormatInt(time.Now().Unix(), 10))
	update_offer(latest)
}

// update_offer tells the administrators about a release newer than the running
// build, once per release. Releases are ordered by every part, a missing part
// counting as zero: production releases are two-part and development builds
// three-part, so 2.1.1 follows 2.1 rather than matching it.
func update_offer(latest string) {
	if !version_greater(latest, build_version) {
		debug("Server update: running %s, latest %s, nothing to do", build_version, latest)
		return
	}

	notified := setting_get("update_notified", "")
	if notified != "" && !version_greater(latest, notified) {
		debug("Server update: already notified about %s (running %s)", notified, build_version)
		return
	}

	info("Server update: new version %s available (running %s)", latest, build_version)
	update_notify_admins(latest)
	setting_set("update_notified", latest)
}

// update_url_path maps the running build to the packages.mochi-os.org subtree
// that holds its versions.json. Linux releases ship as both deb and rpm from
// the same binary so the format is detected at runtime.
func update_url_path() string {
	switch build_platform {
	case "linux":
		switch update_linux_format() {
		case "deb":
			return "apt"
		case "rpm":
			return "rpm"
		}
		return ""
	case "macos":
		return "macos"
	case "windows":
		return "windows"
	case "docker":
		return "docker"
	}
	return ""
}

// update_platform_full returns the build platform with format / arch
// disambiguators that the UI uses to render platform-specific upgrade
// instructions. One of: "linux-deb", "linux-rpm", "macos-arm64",
// "macos-amd64", "windows", "docker", or "" for dev / unknown.
func update_platform_full() string {
	switch build_platform {
	case "linux":
		return "linux-" + update_linux_format()
	case "macos":
		return "macos-" + runtime.GOARCH
	case "windows", "docker":
		return build_platform
	}
	return ""
}

// update_linux_format returns "deb" or "rpm" based on which package manager
// owns this host. Falls back to "deb" if neither marker is found — most
// development hosts are Debian-family.
func update_linux_format() string {
	if file_exists("/etc/debian_version") {
		return "deb"
	}
	if file_exists("/etc/redhat-release") || file_exists("/etc/fedora-release") || file_exists("/etc/centos-release") {
		return "rpm"
	}
	return "deb"
}

// update_install_start begins an unattended self-install of the named version
// on Windows: writes update_pending and runs update_install_run in a goroutine.
// Errors if the platform cannot self-install or no upgrade is available.
func update_install_start(version string) error {
	if version == "" {
		return fmt.Errorf("no version to install")
	}
	// Before the setting write below: this string becomes a filename under
	// data_dir/tmp and a quoted argument on the cmd.exe line that runs msiexec, so
	// a quote is command injection and a "../" is traversal.
	if !valid(version, "version") {
		return fmt.Errorf("invalid version %q", version)
	}
	if !version_greater(version, build_version) {
		return fmt.Errorf("requested version %q is not newer than %q", version, build_version)
	}
	if runtime.GOOS != "windows" || build_platform != "windows" {
		return fmt.Errorf("self-install not supported on %s", build_platform)
	}
	if !update_install_lock.TryLock() {
		return fmt.Errorf("install already in progress")
	}
	setting_set("update_pending", version)
	go func() {
		defer update_install_lock.Unlock()
		guard("update install", func() { setting_set("update_pending", "") }, func() { update_install_attempt(version) })
	}()
	return nil
}

// update_install_attempt runs the install of version, and on a failure takes
// the pending mark off, so no "Installing" indicator outlives it.
func update_install_attempt(version string) {
	if err := update_install_run(version); err != nil {
		warn("Server update: install %s failed: %v", version, err)
		setting_set("update_pending", "")
	}
}

// update_install_run downloads the new MSI and hands it to a detached msiexec,
// returning once msiexec is launched; the SCM then stops this service (WiX
// MajorUpgrade). The pre-wait and shutdown_request make sure we exit first.
func update_install_run(version string) error {
	// Re-read the manifest rather than trusting the daily check's cached
	// version: it names the exact artifact for this version and carries the
	// digest we verify below, and it may have moved on since the last poll.
	v, err := update_manifest()
	if err != nil {
		return fmt.Errorf("manifest: %v", err)
	}
	release, ok := v.Releases[version]
	if !ok {
		return fmt.Errorf("manifest has no release entry for %q", version)
	}
	if release.File == "" || release.Sha256 == "" || release.Size <= 0 {
		return fmt.Errorf("manifest entry for %q is incomplete", version)
	}
	if strings.ContainsAny(release.File, "/\\") {
		return fmt.Errorf("manifest entry for %q names a path, not a file: %q", version, release.File)
	}

	url := update_base() + "/" + release.File
	dir := filepath.Join(data_dir, "tmp")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %v", dir, err)
	}
	path := filepath.Join(dir, "mochi-server-"+version+".msi")

	info("Server update: downloading %s to %s", url, path)
	if err := update_install_download(url, path, release); err != nil {
		return fmt.Errorf("download: %v", err)
	}

	// Write the MSI install log alongside the .msi so a failed upgrade
	// leaves a forensic trail on disk that survives the service exit.
	// %ProgramData%\Mochi\data\tmp\mochi-server-<version>.msi.log
	msi_log := path + ".log"

	info("Server update: launching msiexec for %s (log: %s)", path, msi_log)
	if err := update_install_launch(path, msi_log, release); err != nil {
		return err
	}

	info("Server update: shutting down for self-install")
	select {
	case shutdown_request <- 0:
	default:
	}
	return nil
}

// update_install_launch is the hand-over to msiexec. Nothing can hold the
// artifact open across it - this service must exit before msiexec runs - so
// the directory it sits in is locked down again and the file re-hashed
// immediately before the spawn, and what msiexec reads a few seconds later is
// what was verified.
func update_install_launch(path, msi_log string, release update_release) error {
	// The directory is in the data directory, locked since this start: a
	// first lock of it neither clears it, which would take the installer about
	// to run, nor replaces what the running server holds open in it.
	protected, err := directories_secure(filepath.Dir(path), directories_within)
	if err != nil {
		return fmt.Errorf("secure %s: %v", filepath.Dir(path), err)
	}
	// Any account could replace the file before msiexec, running as SYSTEM,
	// reads it.
	if !protected {
		return fmt.Errorf("secure %s: its volume keeps no access control lists, so the installer cannot be protected until msiexec reads it", filepath.Dir(path))
	}
	if err := update_install_verify(path, release); err != nil {
		return fmt.Errorf("verify %s: %v", path, err)
	}
	if err := update_install_spawn(path, msi_log); err != nil {
		return fmt.Errorf("spawn msiexec: %v", err)
	}
	return nil
}

// update_install_verify checks that the file at path is exactly the artifact
// the manifest describes: same length, same digest.
func update_install_verify(path string, release update_release) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	digest := sha256.New()
	size, err := io.Copy(digest, f)
	if err != nil {
		return err
	}
	if size != release.Size {
		return fmt.Errorf("size %d does not match manifest size %d", size, release.Size)
	}
	if sum := hex.EncodeToString(digest.Sum(nil)); !strings.EqualFold(sum, release.Sha256) {
		return fmt.Errorf("sha256 %s does not match manifest sha256 %s", sum, release.Sha256)
	}
	return nil
}

// update_install_command is the detached command line that installs the
// downloaded MSI once this service has exited: a settle wait, msiexec, then
// an unconditional start of the service. After a successful upgrade the new
// service is already running and the start is refused harmlessly; after a
// rolled-back one it brings the old binary back instead of leaving the
// server stopped. The service control manager never restarts it on its own:
// the MSI declares no failure actions, which wixl cannot express.
func update_install_command(msi, log string) string {
	return `cmd /c ping -n ` + strconv.Itoa(update_install_pre_wait+1) +
		` 127.0.0.1 > NUL & msiexec /i "` + msi +
		`" /quiet /norestart /l*v "` + log + `" & sc start mochi-server`
}

// update_install_download streams a URL to disk and publishes it only if it is
// exactly the artifact the manifest described. msiexec runs the file as
// LocalSystem with no verification of its own, so the digest is the whole gate.
func update_install_download(url, dest string, release update_release) error {
	if release.Size > update_artifact_maximum {
		return fmt.Errorf("manifest size %d exceeds maximum %d", release.Size, update_artifact_maximum)
	}

	ctx, cancel := context.WithTimeout(context.Background(), update_install_timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}
	resp, err := vendor_client(0).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}

	tmp := dest + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	// Remove the partial on every failure path, including the verification
	// failures below — a rejected artifact must not survive on disk where a
	// later attempt might mistake it for a good download.
	complete := false
	defer func() {
		if !complete {
			os.Remove(tmp)
		}
	}()

	// One byte past the declared size, so a body that is longer than the
	// manifest claims is detected rather than silently truncated to a
	// plausible-looking file.
	digest := sha256.New()
	written, err := io.Copy(io.MultiWriter(f, digest), io.LimitReader(resp.Body, release.Size+1))
	if err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if written != release.Size {
		return fmt.Errorf("size %d does not match manifest size %d", written, release.Size)
	}
	if sum := hex.EncodeToString(digest.Sum(nil)); !strings.EqualFold(sum, release.Sha256) {
		return fmt.Errorf("sha256 %s does not match manifest sha256 %s", sum, release.Sha256)
	}

	if err := os.Rename(tmp, dest); err != nil {
		return err
	}
	complete = true
	return nil
}

// update_notify_admins sends one notification per administrator. app="" makes
// the sender read as "Mochi server"; title and body resolve per recipient
// against core labels.
func update_notify_admins(latest string) {
	db := db_open("db/users.db")
	rows, err := db.rows("select uid, username from users where role = ?", "administrator")
	if err != nil {
		warn("Server update: list admins: %v", err)
		return
	}
	if len(rows) == 0 {
		info("Server update: no administrators to notify")
		return
	}

	link := "/settings/system/status"

	for _, row := range rows {
		id, _ := row["uid"].(string)
		if id == "" {
			continue
		}
		user := user_by_uid(id)
		if user == nil {
			continue
		}
		lang := user_language(user)
		title := resolve_core_label(lang, "update.notification.title", map[string]any{"version": latest})
		body := resolve_core_label(lang, "update.notification.body", map[string]any{"current": build_version})
		topic_label := resolve_core_label(lang, "update.notification.topic", nil)

		args := Map{
			"topic":  "upgrade/available",
			"object": "",
			"title":  title,
			"body":   body,
			"url":    link,
			"label":  topic_label,
			"count":  int64(1),
		}
		if err := service_call_as_server(id, "notifications", "send", args); err != nil {
			info("Server update: notify user %q: %v", id, err)
		}
	}
}
