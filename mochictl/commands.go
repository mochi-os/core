// mochictl: subcommand implementations.
// Copyright (c) 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Each subcommand is a function value in the `commands` map in main.go, and
// every server-talking one uses the UDS admin client - `health` included, since
// a TLS-only deploy rejects a 127.0.0.1 handshake on SNI mismatch.

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"core/common/adminclient"
	"core/common/paths"
)

// http_error formats a non-2xx admin-socket response: the JSON `message`
// (translated by respond_error), then the `error` code, then the raw body. The
// HTTP status is dropped - use -v.
func http_error(status int, body []byte) error {
	trimmed := strings.TrimSpace(string(body))
	if len(trimmed) == 0 {
		return fmt.Errorf("HTTP %d", status)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
		if m, ok := parsed["message"].(string); ok && m != "" {
			return fmt.Errorf("%s", m)
		}
		if e, ok := parsed["error"].(string); ok && e != "" {
			return fmt.Errorf("%s", e)
		}
	}
	return fmt.Errorf("%s", trimmed)
}

// commands_build returns the dispatch table. Built once at the top of execute,
// and by the test that holds the shipped shell completions to it.
func commands_build() map[string]command {
	return map[string]command{
		"health": {
			help: "Check server health (UDS probe to /_/admin/health)",
			run:  cmd_health,
		},
		"status": {
			help: "Show uptime, version, peers, apps",
			run: func(args []string) error {
				return get_dump("/_/admin/status",
					"status", "version", "uptime",
					"peers_connected", "peers_known", "apps")
			},
		},
		"version": {
			help: "Show server and CLI versions",
			run:  cmd_version,
		},
		"config show": {
			help: "Show effective config (file + env, secrets redacted)",
			run: func(args []string) error {
				return get_dump("/_/admin/config")
			},
		},
		"identity": {
			help: "Show server peer ID and data dir",
			run: func(args []string) error {
				return get_dump("/_/admin/identity")
			},
		},
		"backup": {
			help: "Stream a tar.gz backup to stdout or a file path",
			run:  cmd_backup,
		},
		"snapshot": {
			help: "Write *.db.backup siblings of every live DB in the data dir",
			run: func(args []string) error {
				return post_silent("/_/admin/snapshot")
			},
		},
		"vacuum": {
			help: "Reclaim free pages from every open DB now (the periodic pass, on demand)",
			run: func(args []string) error {
				return post_dump("/_/admin/vacuum",
					"databases_reclaimed", "bytes_reclaimed", "duration_ms")
			},
		},
		"rsync-filter": {
			help: "Print rsync filter rules for backing up the data dir",
			run:  cmd_rsync_filter,
		},
		"restore": {
			help: "Walk a directory and rename *.db.backup (or legacy *.db.snap) to *.db (server stopped)",
			run:  cmd_restore,
		},
		"stop": {
			help: "Graceful shutdown; supervisor decides whether to restart",
			run: func(args []string) error {
				return post_action("/_/admin/stop", "Stopping server")
			},
		},
		"start": {
			help: "Start the server via systemctl (native installs only)",
			run:  cmd_start,
		},
		"restart": {
			help: "Graceful shutdown with restart-hint exit code",
			run: func(args []string) error {
				return post_action("/_/admin/restart", "Restarting server")
			},
		},
		"broadcast lag": {
			help: "Per-(user, app, peer, key) broadcast subscriber lag (received_last vs owner _log.max when this host owns the stream)",
			run:  cmd_broadcast_lag,
		},
		"worlds": {
			help: "World servers known to this host (local pushes + gossip)",
			run:  cmd_worlds,
		},
		"pipelining status": {
			help: "/mochi/2 transport state: open Senders + inflight, per-host worker pool.",
			run:  cmd_pipelining_status,
		},
		"pubsub status": {
			help: "Per-topic GossipSub mesh peer count + published/received counters during the /mochi/2 migration.",
			run:  cmd_pubsub_status,
		},
		"administrator add": {
			help: "Give the user with the given username the administrator role",
			run:  cmd_administrator_add,
		},
		"check starlark": {
			help: "Parse every .star file under <path> using the server's go.starlark.net parser. Non-zero exit + file:line:col on the first parse error. Use in deploy.sh before zipping the bundle.",
			run:  cmd_check_starlark,
		},
	}
}

// get_dump issues a GET to the given admin path and renders the response
// body in the format selected by global flags. Optional `order` controls
// the top-level field ordering for human and tab-separated output. Non-2xx
// status codes return an error so the CLI exits non-zero.
func get_dump(path string, order ...string) error {
	resp, err := client().Get(path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	return render(body, order...)
}

// post_action is for lifecycle endpoints whose body is just `{"status":
// "..."}`. Silent on success; prints `message` with -v, and defers to post_dump
// under -t or -j so scripts get the raw response.
func post_action(path, message string) error {
	if flag_tabs || flag_json {
		return post_dump(path)
	}
	resp, err := client().Post(path, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	if flag_verbose {
		fmt.Println(message)
	}
	return nil
}

// post_silent POSTs and prints the body only under -v, -t or -j. Cron-run
// maintenance commands otherwise report through the exit code alone.
func post_silent(path string, order ...string) error {
	if flag_verbose || flag_tabs || flag_json {
		return post_dump(path, order...)
	}
	resp, err := client().Post(path, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	return nil
}

// post_dump is the POST equivalent of get_dump.
func post_dump(path string, order ...string) error {
	resp, err := client().Post(path, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	return render(body, order...)
}

// cmd_health probes /_/admin/health over the UDS. Used by Docker HEALTHCHECK
// (which runs inside the container and has socket access) and by operators
// running mochictl on the host. Mirrors the field set returned by the public
// /_/health route so external monitors and HEALTHCHECK see the same shape.
func cmd_health(args []string) error {
	resp, err := client().Get("/_/admin/health")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	// Status first. Rendering an error body through the health formatter puts
	// it on stdout looking like a health report - and under -j it parses as
	// one - leaving the exit code as the only thing that says otherwise.
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	return render(body, "status", "version", "uptime", "database", "network", "apps")
}

// cmd_version queries the server for its build, then renders alongside the
// mochictl version. Output respects the global format flags. Field order:
// server version, schema version, mochictl version.
func cmd_version(args []string) error {
	order := []string{"server_version", "schema_version", "mochictl_version"}

	resp, err := client().Get("/_/admin/version")
	if err != nil {
		// Server unreachable. Print the client version anyway, but return an error:
		// exiting 0 here makes a dead server look healthy to anything using this as a
		// liveness probe.
		out, _ := json.Marshal(map[string]string{"mochictl_version": build_version})
		if err := render(out, order...); err != nil {
			return err
		}
		return fmt.Errorf("server unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	// An error body rendered through the version formatter would print as a
	// version and exit 0, as cmd_health explains for its own formatter.
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}

	// Decode the server response so we can attach the mochictl version.
	var server map[string]any
	if err := json.Unmarshal(body, &server); err != nil {
		return render(body, order...)
	}
	server["mochictl_version"] = build_version
	out, _ := json.Marshal(server)
	return render(out, order...)
}

// cmd_backup streams the admin tarball to either a file path or stdout.
//
//	mochictl backup                 -> ./mochi-backup_YYYYMMDD_HHMMSS.tar.gz
//	mochictl backup -               -> stdout
//	mochictl backup /path/to/file   -> /path/to/file
//
// Backups can take many minutes on a large data dir, so we use a no-timeout
// client (0 disables http.Client.Timeout). The user can ctrl-C if needed.
func cmd_backup(args []string) error {
	resp, err := client(0).Get("/_/admin/backup")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return http_error(resp.StatusCode, body)
	}

	var out io.Writer
	var path string
	auto := false
	switch {
	case len(args) == 0:
		// mochi-backup_YYYYMMDD_HHMMSS.tar.gz — sortable, shell-safe.
		path = fmt.Sprintf("mochi-backup_%s.tar.gz", time.Now().Format("20060102_150405"))
		auto = true
	case args[0] == "-":
		// Stream to stdout — no path, no confirmation message.
		out = os.Stdout
	default:
		path = args[0]
	}

	if out == nil {
		if err := backup_write(path, resp.Body); err != nil {
			return err
		}
	} else if _, err := io.Copy(out, resp.Body); err != nil {
		return err
	}
	// Auto-named path: print so the user knows where the file landed.
	// Explicit path: silent on success unless -v.
	if path != "" && (auto || flag_verbose) {
		fmt.Fprintf(os.Stderr, "mochictl: wrote %s\n", path)
	}
	return nil
}

// rsync_database_names are the names of a live database, its sidecars and an
// in-flight snapshot, which a backup leaves out where databases live; the
// *.db.backup siblings are what it keeps of them.
var rsync_database_names = []string{"*.db", "*.db-wal", "*.db-shm", "*.db-journal", "*.backup.tmp", "*.snap.tmp"}

// rsync_filter_rules is the canonical filter set for backing up the data dir
// with rsync: the runtime directory, and the live databases, sidecars and
// snapshot temps in each directory paths.Databases names. Elsewhere - an app's
// files above all - every file is kept, whatever it is called. The rules are
// anchored at the data directory, so rsync is given it as its source with a
// trailing slash.
func rsync_filter_rules() []string {
	rules := []string{"- /run/"}
	for _, directory := range paths.Databases {
		for _, name := range rsync_database_names {
			rules = append(rules, "- /"+directory+"/"+name)
		}
	}
	return rules
}

// cmd_rsync_filter prints the filter rules to stdout, one per line. Suitable
// for piping into `rsync --filter='merge <(mochictl rsync-filter)'`.
func cmd_rsync_filter(args []string) error {
	for _, line := range rsync_filter_rules() {
		fmt.Println(line)
	}
	return nil
}

// backup_write streams the archive to path through a private partial that is
// renamed into place only once every byte has arrived and been synced, so a
// stream that fails part way leaves no plausible-looking archive behind. The
// destination is never a symbolic link: run as root from cron, following one
// would truncate whatever file another account had pointed it at.
func backup_write(path string, body io.Reader) error {
	if information, err := os.Lstat(path); err == nil && information.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s is a symbolic link; refusing to write through it", path)
	}
	partial := path + ".part"
	// A partial left by a killed run is unlinked, never reused, and the
	// exclusive create refuses anything planted at the name in between. 0600
	// from the first byte: the archive holds every account's entity private
	// keys, the live session secrets and the libp2p host identity.
	if err := os.Remove(partial); err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(partial, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete {
			f.Close()
			os.Remove(partial)
		}
	}()
	if _, err := io.Copy(f, body); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(partial, path); err != nil {
		return err
	}
	complete = true
	return nil
}

// server_is_live reports whether a server is running against the data directory
// about to be restored, and which admin transport answered.
//
// Restore renames snapshot files over live databases. Doing that under a
// running server corrupts them: the server holds open handles and a WAL, and
// SQLite has no idea the file beneath it was swapped. So this checks two
// transports - the one the loaded mochi.conf (or -s) names, and the one
// belonging to the named tree, which is a different instance whenever the
// caller restores a directory the configuration does not describe.
//
// It fails closed. adminclient.Live counts a refused-but-present listener as
// live, so a socket this caller may not open still stops the restore.
func server_is_live(root string) (bool, string) {
	configured := socket
	if configured == "" {
		configured = admin_socket_default()
	}
	for _, path := range []string{configured, admin_socket_within(root)} {
		if path != "" && adminclient.Live(path) {
			return true, path
		}
	}
	return false, ""
}

// cmd_restore walks the given data directory and renames every *.db.backup (and
// legacy *.db.snap) file in a directory that holds databases (paths.Databases)
// to its sibling with the suffix stripped, then removes any legacy
// db/replication.db. A file elsewhere - in an app's files, say - is a user's,
// whatever it is called, and is left as it is. Run with the server stopped,
// after rsync brings a backup to the destination.
func cmd_restore(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("restore <dir>: directory argument required")
	}
	root := args[0]
	if running, where := server_is_live(root); running {
		return fmt.Errorf("refusing to restore while the server is running (%s answers); stop it with `mochictl stop` first", where)
	}
	count := 0
	sidecars := 0
	var superseded []string
	restored := map[string]bool{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		var live string
		switch {
		case strings.HasSuffix(name, ".db.backup"):
			live = strings.TrimSuffix(p, ".backup")
		case strings.HasSuffix(name, ".db.snap"):
			live = strings.TrimSuffix(p, ".snap")
		default:
			return nil
		}
		if directory, err := filepath.Rel(root, filepath.Dir(p)); err != nil || !paths.Database(directory) {
			return nil
		}
		// A legacy .snap (the suffix was retired for .backup) is older than a
		// .backup of the same database by definition, and a backup copy synced
		// without deletion keeps both. The .backup is the one restored, in
		// either visiting order: the .snap is left where it is and reported,
		// never renamed over it.
		if strings.HasSuffix(name, ".db.snap") {
			if _, err := os.Stat(live + ".backup"); err == nil || restored[live] {
				superseded = append(superseded, p)
				return nil
			}
		}
		restored[live] = true
		if err := os.Rename(p, live); err != nil {
			return fmt.Errorf("rename %s -> %s: %w", p, live, err)
		}
		count++
		// A crashed server leaves the live database's WAL and shared-memory
		// files behind, and SQLite replays that WAL onto whatever file now
		// carries the database's name: frames written against the old pages
		// corrupt the restored copy. A clean stop removes them; a crash does
		// not, and a crash is when a restore happens.
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if err := os.Remove(live + suffix); err == nil {
				sidecars++
			} else if !os.IsNotExist(err) {
				return fmt.Errorf("remove %s: %w", live+suffix, err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// Remove any legacy replication.db left by a pre-removal backup (and its
	// WAL / SHM siblings); the server no longer uses it.
	replication_path := filepath.Join(root, "db", "replication.db")
	for _, suffix := range []string{"", "-wal", "-shm"} {
		path := replication_path + suffix
		if _, err := os.Stat(path); err == nil {
			if err := os.Remove(path); err != nil {
				return fmt.Errorf("remove legacy replication state %s: %w", path, err)
			}
		}
	}

	fmt.Printf("Renamed %d snapshot file(s) under %s\n", count, root)
	if sidecars > 0 {
		fmt.Printf("Removed %d stale WAL/SHM file(s) beside them\n", sidecars)
	}
	for _, p := range superseded {
		fmt.Printf("Left %s in place: the .backup beside it is newer and was restored\n", p)
	}
	return nil
}

// cmd_administrator_add gives a user the administrator role: the way back for
// a server left with no administrator, which nothing in the web interface can
// promote anyone from. The server records it in the audit log.
func cmd_administrator_add(args []string) error {
	if len(args) != 1 || strings.TrimSpace(args[0]) == "" {
		return fmt.Errorf("administrator add <username>: one username required")
	}
	return post_dump("/_/admin/administrator?user="+url.QueryEscape(args[0]), "user", "role", "changed")
}

// cmd_start shells to systemctl to start the mochi-server unit. Errors if
// systemd isn't detected (e.g. running inside Docker or with no init system).
func cmd_start(args []string) error {
	return supervisor_start()
}

// cmd_worlds renders the world-server listings this host holds: its own
// co-located worlds and everything learned over gossip. The age column is
// what an operator actually debugs with — "is my listing propagating".
func cmd_worlds(args []string) error {
	resp, err := client().Get("/_/admin/worlds")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return http_error(resp.StatusCode, body)
	}
	if flag_json || flag_tabs {
		return render(body)
	}
	var parsed struct {
		Peer   string `json:"peer"`
		Worlds []struct {
			Peer     string `json:"peer"`
			World    string `json:"world"`
			Name     string `json:"name"`
			Address  string `json:"address"`
			Version  int64  `json:"version"`
			Services string `json:"services"`
			Seen     int64  `json:"seen"`
		} `json:"worlds"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return err
	}
	if len(parsed.Worlds) == 0 {
		fmt.Println("No world servers known")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tADDRESS\tVERSION\tSERVICES\tAGE\tPEER")
	for _, row := range parsed.Worlds {
		var services []struct {
			Service string `json:"service"`
			Players int64  `json:"players"`
		}
		_ = json.Unmarshal([]byte(row.Services), &services)
		parts := make([]string, 0, len(services))
		for _, s := range services {
			parts = append(parts, fmt.Sprintf("%s:%d", s.Service, s.Players))
		}
		peer := row.Peer
		if peer == parsed.Peer {
			peer = "(this host)"
		} else if len(peer) > 12 {
			peer = peer[:12] + "…"
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\t%s\n",
			row.Name, row.Address, row.Version, strings.Join(parts, " "),
			humanise_duration(time.Now().Unix()-row.Seen), peer)
	}
	return w.Flush()
}
