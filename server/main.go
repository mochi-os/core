// Mochi server: Main
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf16"

	// The zone database travels with the binary: a calendar object names its
	// zone by IANA name, and a host with no tzdata package could otherwise
	// expand no recurrence.
	_ "time/tzdata"

	"core/common/paths"
)

type Map map[string]any

var (
	build_version    string
	build_platform   string
	cache_dir        string
	config_file      string
	data_dir         string
	dev_apps_dir     string
	dev_reload       bool
	web_cache        bool
	web_compress     string
	web_gzip_level   int
	web_brotli_level int
	email_host       string
	email_port       int
	email_tls        bool

	server_started_at time.Time
)

func main() {
	// Before anything is opened, the service's run included: on Windows, a
	// junction an account other than an administrator made is not followed,
	// and what the server creates is owned by an owner its checks trust.
	directories_guard()
	directories_assign()
	server_started_at = time.Now()
	if windows_service_run() {
		// Ran as a Windows service via the SCM. service_windows.go drove
		// main_serve() to completion already.
		return
	}
	code := main_serve()
	if code != 0 {
		os.Exit(code)
	}
}

// server_arguments parses a command line into the configuration path. Reporting
// the version is mochictl's job, so there is no -version flag. Its own FlagSet
// with ContinueOnError: flag.CommandLine's ExitOnError would kill a test
// process.
func server_arguments(arguments []string, default_config string, output io.Writer) (config string, err error) {
	set := flag.NewFlagSet("mochi-server", flag.ContinueOnError)
	set.SetOutput(output)
	set.StringVar(&config, "f", default_config, "Configuration file")
	if err = set.Parse(arguments); err != nil {
		return config, err
	}
	// The flag package stops at the first non-flag argument and reports no error,
	// so `mochi-server version` would silently start a server.
	if set.NArg() > 0 {
		err = fmt.Errorf("unexpected argument %q: mochi-server takes no positional arguments", set.Arg(0))
		fmt.Fprintln(output, err)
		set.Usage()
	}
	return config, err
}

// main_failure logs a failure that stops the server before
// windows_service_redirect_logs has given a Windows service a log file, and
// writes it to the Windows event log too, the only place such a service's
// operator can read it. Before the data directory is secured the warning is
// not e-mailed (data_secured), so a failure there opens nothing in it.
func main_failure(format string, values ...any) {
	warn(format, values...)
	windows_service_event(main_event(fmt.Sprintf(format, values...), values))
}

// main_event_limit is the most one event log string carries here, in UTF-16
// units, under ReportEvent's 31,839 characters, a part's number included.
const main_event_limit = 30000

// main_event is message, a failure, as the event log is given it: past
// main_event_limit, a refusal naming what the server moved out that it also
// wrote to a file (directories_report) is named by that file, so the event
// stays short however many entries were moved.
func main_event(message string, values []any) string {
	if len(utf16.Encode([]rune(message))) <= main_event_limit {
		return message
	}
	for _, value := range values {
		var report *directories_report
		if failure, ok := value.(error); ok && errors.As(failure, &report) && report.file != "" {
			message = strings.Replace(message, strings.TrimSuffix(report.text, "."), report.brief(), 1)
		}
	}
	return message
}

// main_event_parts splits message into the events it is written as, each
// within limit UTF-16 units, numbered when there is more than one, and broken
// after a "; ", which ends each thing a refusal names, where one falls in
// the second half of a part.
func main_event_parts(message string, limit int) []string {
	text := []rune(message)
	if len(utf16.Encode(text)) <= limit {
		return []string{message}
	}
	// Room for "(part 99 of 99) " before each.
	room := limit - 20
	pieces := []string{}
	for len(text) > 0 {
		end, units := 0, 0
		for end < len(text) && units+utf16.RuneLen(text[end]) <= room {
			units += utf16.RuneLen(text[end])
			end++
		}
		end = max(end, 1)
		if end < len(text) {
			for at := end - 2; at > end/2; at-- {
				if text[at] == ';' && text[at+1] == ' ' {
					end = at + 2
					break
				}
			}
		}
		pieces = append(pieces, string(text[:end]))
		text = text[end:]
	}
	for i := range pieces {
		pieces[i] = fmt.Sprintf("(part %d of %d) %s", i+1, len(pieces), pieces[i])
	}
	return pieces
}

// data_secured is set once directories_secure has passed the data directory.
// Until then nothing may open anything in it by name: on Windows any local
// account may have planted an entry there that the lock refuses or replaces.
// The settings, which live there, read as their defaults until it is set, and
// warn e-mails no one, since the mail names the host from the settings.
var data_secured atomic.Bool

// main_serve runs the full server lifecycle and returns the exit code. A
// Windows service asked to stop while the data or cache directory is being
// locked ends the lock at a step its next start finishes, and main_serve then
// returns 0 (directories_stopped).
func main_serve() int {
	// Platform-aware default paths, shared with mochictl
	default_config := paths.Config()
	default_cache := paths.Cache()
	default_data := paths.Data()

	config, err := server_arguments(os.Args[1:], default_config, os.Stderr)
	if err != nil {
		// server_arguments has already written the error and the usage. Exit 2 is the
		// conventional flag-parse status.
		windows_service_event(err.Error())
		return 2
	}
	config_file = config

	// Announced only once the arguments are known good, so a rejected invocation
	// leaves no start record without a matching shutdown.
	if build_platform != "" {
		info("Mochi %s starting on %s", build_version, build_platform)
	} else {
		info("Mochi %s starting", build_version)
	}

	// The Windows installer ships only mochi.conf.default, which an upgrade may
	// replace at will, and the server makes the live file from it when there is
	// none. Any local account may create either file while it is missing, so
	// the way to their directory is checked before anything in it is opened,
	// and each file before it is read. Only at the installer's path, however
	// spelled: a file named with -f is otherwise the operator's to provide.
	if runtime.GOOS == "windows" && ini_installed(config_file, default_config) {
		if err := ini_create(config_file, ini_folder, ini_check); err != nil {
			main_failure("Unable to create configuration file %s: %v", config_file, err)
			return 1
		}
		if err := ini_check(config_file); err != nil {
			main_failure("Unable to read configuration file: %v", err)
			return 1
		}
	}
	err = ini_load(config_file)
	if err != nil {
		main_failure("Unable to read configuration file: %v", err)
		return 1
	}

	cache_dir = ini_string("directories", "cache", default_cache)
	data_dir = ini_string("directories", "data", default_data)
	url_configure()
	qid_configure()
	ai_configure()
	limits_configure()
	if err := directories_ensure(); err != nil {
		main_failure("directories.ensure failed: %v", err)
		return 1
	}
	// On Windows, Ctrl+C in a console while the directories are locked ends
	// the lock at its next step, as a service's stop does, and a second one
	// ends the process at once; elsewhere signals are left as they are.
	watched := directories_watch()
	protected, err := directories_secure(data_dir, directories_replace)
	if errors.Is(err, directories_stopped) {
		info("%v", err)
		return 0
	}
	if err != nil {
		main_failure("Unable to secure the data directory: %v", directories_hint(err))
		return 1
	}
	data_secured.Store(true)
	// The cache holds what apps fetch and what uploads spool to, which a link
	// planted there would carry wherever it points, so it is secured as the data
	// directory is, before anything writes there. A first lock clears it.
	cached, err := directories_secure(cache_dir, directories_clear)
	if errors.Is(err, directories_stopped) {
		info("%v", err)
		return 0
	}
	if err != nil {
		main_failure("Unable to secure the cache directory: %v", directories_hint(err))
		return 1
	}
	// The directories are locked: signals go back to what they were, and one
	// taken while they were being locked stops the start here.
	if watched() {
		info("The server was asked to stop while it locked its directories, so it stops before serving")
		return 0
	}

	// Redirect stdout/stderr to a file when running as a Windows service -
	// the SCM doesn't expose a console, so log.Print would otherwise vanish.
	// No-op on other platforms and in interactive mode. The file is in the data
	// directory, so not before directories_secure has checked and locked it: a
	// link planted there would carry the log's writes wherever it points.
	windows_service_redirect_logs()
	if !protected {
		warn("The data directory %s is on a volume without access control lists, such as FAT or exFAT, so its data cannot be protected from other accounts on this computer; move it to an NTFS volume", data_dir)
	}
	if !cached {
		warn("The cache directory %s is on a volume without access control lists, such as FAT or exFAT, so its data cannot be protected from other accounts on this computer; move it to an NTFS volume", cache_dir)
	}

	if err := run_dir_create(); err != nil {
		warn("Unable to create runtime state directory %s: %v", run_dir(), err)
	}
	if err := apps_dir_create(); err != nil {
		warn("Unable to create app directory %s: %v", apps_dir(), err)
	}
	temporary_configure()
	// Build the API table and register built-in apps and hooks before anything can
	// evaluate a script, route an event, or open a stream. log.go and streams.go
	// keep their init()s: they must precede package-level variables.
	api_init()
	events_init()
	directory_init()
	world_init()
	peers_init()
	senders_init()
	// Confirm the data directory is writable: on Windows %ProgramData%\Mochi\data
	// is SYSTEM-owned, so an interactive non-admin run cannot write there. Bail
	// here rather than panicking inside setting_set.
	if err := data_dir_writable_check(); err != nil {
		warn("Data directory %q is not writable: %v.", data_dir, err)
		switch runtime.GOOS {
		case "windows":
			warn("On Windows, either let the auto-installed mochi-server service handle it (Services.msc → 'Mochi Server') or run mochi-server.exe from an elevated (Run as administrator) command prompt.")
		case "darwin":
			warn("On macOS, run mochi-server as the _mochi account (sudo -u _mochi), never as root, whose files the daemon cannot use. To give back files a run as root left, stop every process of _mochi, then run: find %s -xdev \\( -type d -o -type f -links 1 \\) -exec chown -h _mochi:_mochi {} +", "'"+strings.ReplaceAll(data_dir, "'", `'\''`)+"'")
		default:
			warn("Run mochi-server as a user with write permission on the data directory, or adjust the directory's ownership.")
		}
		return 1
	}

	// Load [email] before audit_init so any warn() emitted during early
	// startup (e.g. audit_init failing on a host with no syslog) can reach
	// the admin via email_send.
	email_host = ini_string("email", "host", "127.0.0.1")
	email_port = ini_int("email", "port", 25)
	email_tls = ini_bool("email", "tls", true)

	audit_init()
	audit_server_start(build_version)

	dev_apps_dir = ini_string("development", "apps", "")
	dev_reload = ini_bool("development", "reload", false)
	development_values = ini_bool("development", "values", dev_apps_dir != "")
	networks_development = ini_bool("development", "networks", false)
	// A development server whose Matrix client interface takes registrations,
	// for a test suite that registers its people (clients.go).
	clients_registration = ini_bool("development", "registration", false)
	net_isolated = ini_bool("development", "isolated", false)
	// A reference fleet on this machine: its identity directory and relay in
	// place of the public ones, and the address the relay reaches this
	// server at (atproto.go).
	bluesky_plc = ini_string("development", "plc", bluesky_plc)
	bluesky_relay = ini_string("development", "relay", bluesky_relay)
	bluesky_appview = ini_string("development", "appview", bluesky_appview)
	bluesky_appview_did = ini_string("development", "appview_did", bluesky_appview_did)
	atproto_endpoint_override = ini_string("development", "endpoint", "")
	web_cache = ini_bool("web", "cache", true)
	web_compress = ini_string("web", "compress", "auto")
	web_gzip_level = ini_int("web", "gzip", 6)
	web_brotli_level = ini_int("web", "brotli", 4)
	switch web_compress {
	case "none", "gzip", "br", "auto":
	default:
		warn("Invalid web.compress value %q; disabling compression", web_compress)
		web_compress = "none"
	}
	if web_gzip_level < 1 || web_gzip_level > 9 {
		warn("Invalid web.gzip level %d; using default (6)", web_gzip_level)
		web_gzip_level = 6
	}
	if web_brotli_level < 0 || web_brotli_level > 11 {
		warn("Invalid web.brotli level %d; using default (4)", web_brotli_level)
		web_brotli_level = 4
	}

	load_core_labels()
	starlark_configure()
	cache_configure()
	db_start()
	// Before anything can claim a row: those a previous run left sending have
	// no holder now.
	queue_restore()
	// A file [files] domains names that the server moved out, as not its own,
	// stops the start, naming it; any other failure leaves the domains
	// without their certificates.
	if err := domains_load_certs(); err != nil {
		var report *directories_report
		if errors.As(err, &report) {
			main_failure("Unable to load domain certificates: %v", err)
			return 1
		}
		warn("Failed to load domain certificates: %v", err)
	}
	domains_init_acme()
	apps_start()
	// A Windows service asked to stop once its directories were locked stops
	// here, before it listens on any port or serves anything.
	if directories_stopping.Load() {
		info("The server was asked to stop while it started, so it stops before serving")
		return 0
	}
	net_start()
	setting_set("server_started", itoa(int(now())))
	web_cookie_start()
	if err := admin_start(); err != nil {
		warn("admin listener disabled: %v", err)
	}
	if err := world_start(); err != nil {
		warn("World listener failed to start: %v", err)
	}
	go cache_manager()
	go compressed_manager()
	go closure_manager()
	go entities_manager()
	go directory_manager()
	go directory_withdrawals_manager()
	go directory_cleanup_manager()
	go peers_manager()
	go peer_reconnect_manager()
	go peers_publish()
	go queue_manager()
	go delivery_manager()
	go atproto_manager()
	go federation_manager()
	go websub_manager()
	go webmention_manager()
	xmpp_start()
	actors_rebuild()
	go inbound_manager()
	go linked_manager()
	go push_manager()
	go queue_ack_batcher()
	go self_loop_drain()
	go ratelimit_manager()
	go broadcast_manager()
	go restore_cleanup_orphans()
	go restore_resume()
	go users_orphans()
	go sessions_manager()
	go tokens_manager()
	go update_manager()
	go web_start()
	go apps_manager()
	go schedule_start()

	// Wait for a shutdown trigger: os.Interrupt, SIGTERM, or shutdown_request
	// (mochictl stop / restart, carrying the exit code). SIGHUP is registered only
	// so its default action does not terminate the process.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, append([]os.Signal{os.Interrupt}, extra_signals()...)...)

	exit_code := 0
loop:
	for {
		select {
		case s := <-sig:
			if is_ignorable_signal(s) {
				info("Signal %v received, ignoring (restart for config changes)", s)
				continue
			}
			info("Shutdown signal %v received, stopping gracefully...", s)
			break loop
		case code := <-shutdown_request:
			info("Operator-initiated shutdown (exit code %d)", code)
			exit_code = code
			break loop
		}
	}

	audit_server_stop()

	// Cap the whole drain and close under a deadline: libp2p's host Close can
	// block indefinitely on a busy public host, and systemd SIGKILLs at 90s.
	// SQLite is crash-safe, so a forced exit loses no committed data.
	const shutdown_grace = 30 * time.Second
	done := make(chan struct{})
	go func() {
		queue_drain(10 * time.Second) // outbound queue (bounded)
		peers_shutdown()              // bye to connected peers (bounded)
		// relay_shutdown and net_me.Close are both unbounded libp2p teardowns and on
		// a busy public host never quiesce. Give them a brief window, then move on -
		// peers already got goodbye and the OS reclaims sockets.
		netdone := make(chan struct{})
		go func() {
			relay_shutdown() // stop the circuit-relay service
			if net_me != nil {
				net_me.Close() // close the libp2p host
			}
			close(netdone)
		}()
		select {
		case <-netdone:
		case <-time.After(2 * time.Second):
			info("libp2p teardown did not quiesce within 2s; proceeding to exit")
		}
		audit_close()
		close(done)
	}()

	select {
	case <-done:
		info("Shutdown complete")
	case <-time.After(shutdown_grace):
		// Backstop: reaching here means the drain itself overran. info, not warn -
		// the forced exit is the designed fallback, not operator-actionable.
		info("Shutdown exceeded %s; forcing exit", shutdown_grace)
		os.Exit(exit_code)
	}
	return exit_code
}
