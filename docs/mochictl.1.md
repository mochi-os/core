% MOCHICTL(1) Mochi | Mochi Server Admin/Ops CLI
% Mochisoft OÜ
% 2026

# NAME

mochictl - Mochi server admin/ops CLI

# SYNOPSIS

**mochictl** [*global flags*] *subcommand* [*subcommand args*]

**mochictl** **status** | **version** | **health** | **identity** | **config show** | **rsync-filter**

**mochictl** **snapshot** | **backup** [*path*] | **restore** *dir*

**mochictl** **stop** | **start** | **restart**

**mochictl** **administrator add** *username*

# DESCRIPTION

**mochictl** is the operator's control tool for a running **mochi-server**(8).
It connects to the server's admin listener — a Unix domain socket at
*<data_dir>*/run/admin.sock — and is authenticated by Unix peer credentials.
There is no token, network port, or password; the kernel's `SO_PEERCRED`
mechanism authorises the calling process by its UID/GID.

The connecting user must be **root**, the **mochi** user the server runs as,
or a member of the **mochi** group. Operators who need to invoke **mochictl**
from a non-privileged shell can join the mochi group with
`usermod -aG mochi <user>` (and start a new login session for it to take
effect).

Subcommands fall into four groups:

**Inspection** — *status*, *version*, *health*, *identity*, *worlds*, *config show*,
*rsync-filter*. Read-only. Output goes to stdout in one of three formats
(see **OPTIONS**).

**Maintenance** — *snapshot*, *backup*, *restore*. Drive backup workflows.
*snapshot* writes transactionally-consistent SQLite copies (`*.db.backup`)
alongside each live database; *backup* streams a tar.gz of the entire data
directory; *restore* renames `*.db.backup` to `*.db` after a directory has
been rsync'd into place. Files left over from before the 2026-05-27 rename
under the previous `*.db.snap` suffix are still recognised by *restore*
and by the snapshot reap pass.

**Lifecycle** — *stop*, *restart*, *start*. *stop* exits the server with
exit code 0 (supervisor will not restart). *restart* exits with code 75
(EX_TEMPFAIL) so a supervisor configured with `Restart=on-failure` brings
the server back. *start* shells out to `systemctl start mochi-server` on
native installs; not applicable inside Docker containers.

**Accounts** — *administrator add*. Gives a user the administrator role, for
a server left with no administrator.

Every state-changing subcommand (*snapshot*, *stop*, *restart*,
*administrator add*) writes one audit row to syslog (LOG_DAEMON);
*administrator add* also records the promotion (LOG_AUTH). Read-only
subcommands do not.

# OPTIONS

Global flags can appear before or after the subcommand name; both
`mochictl -t status` and `mochictl status -t` work.

**-f** *path*
:   Path to *mochi.conf*. Defaults to */etc/mochi/mochi.conf*. **mochictl**
    reads only the *[directories] data* setting from this file (to find the
    admin socket); all other server config is irrelevant to **mochictl**.

**-s** *path*
:   Override the admin UDS socket path. Defaults to
    *<data_dir>*/run/admin.sock derived from the config file. Useful
    for multi-instance setups or when probing a non-standard data dir.

**-t**
:   Tab-separated `key<TAB>value` output, with nested objects flattened to
    `section.key`. Designed for `awk`/`cut`/shell scripting.

**-j**
:   Pretty-printed JSON output. Designed for `jq` and structured tooling.

**-v**
:   Verbose. Show output for subcommands that are silent by default
    (*snapshot*, *stop*, *restart*, and *backup* with an explicit path).
    Without **-v** these commands signal success only via exit code 0.

**-h**, **--help**
:   Print a list of subcommands and global flags.

# SUBCOMMANDS

**status**
:   Server liveness summary: status, version, uptime, peer counts, app count.

**version**
:   Server build version, schema version, and **mochictl** build version.

**health**
:   Liveness probe: status, uptime, database, network, and whether the
    system apps have loaded (apps). Exit code 0 if all subsystems are
    healthy, 1 otherwise; apps does not affect it. Used by Docker `HEALTHCHECK` and
    Kubernetes liveness probes.

**identity**
:   Server libp2p peer ID and the resolved data directory.

**worlds**
:   World-server listings this host holds: its own co-located
    **mochi-world**(8) servers and everything learned over pubsub. One row
    per listing - name, address, version, per-service player counts, and
    the age of the last refresh (listings expire 45 minutes after their
    world stops refreshing). The first place to look when a listing is
    missing from a join page.

**config show**
:   Effective configuration after merging the file and `MOCHI_*` env-var
    overrides. Sensitive values (anything matching */password*, */secret*,
    */key*, */token*) are replaced with `***redacted***`.

**rsync-filter**
:   Print the canonical rsync exclude rules for backing up *<data_dir>*.
    Excludes live `*.db`, WAL/SHM siblings, in-flight `*.backup.tmp` and
    `*.snap.tmp` files in the directories that hold databases, and the
    runtime state directory; users' files are kept whatever they are
    called. The rules are anchored at the data directory, so pass it to
    rsync as the source with a trailing slash, as in the example below.
    Pipe into a temp file with `mochictl rsync-filter > rules` and pass to
    rsync as `--filter='. rules'`.

**snapshot**
:   Write `*.db.backup` siblings of every live database in the data
    directory, using SQLite's online-backup API for transactional
    consistency. Silent on success — pass **-v** for bytes-written,
    database count, and elapsed time.

**backup** [*path*]
:   Stream a tar.gz of the data directory (live DBs replaced with their
    snapshots) to *path*, or to a timestamped file
    `mochi-backup_YYYYMMDD_HHMMSS.tar.gz` in the current directory if no
    path is given, or to stdout if *path* is `-`. Refreshes snapshots
    automatically; no separate **snapshot** call needed.

**restore** *dir*
:   Walk the data directory *dir* and rename every `*.db.backup` (and
    legacy `*.db.snap`) in a directory that holds databases to its
    corresponding `*.db`, overwriting any live database file. Users' files
    are left as they are.
    Refuses to run while the admin socket is live (the server must be
    stopped first).

**stop**
:   Graceful shutdown. Server exits 0; the supervisor decides whether to
    restart based on its policy. Silent on success unless **-v**.

**restart**
:   Graceful shutdown with exit code 75 so a supervisor configured with
    `Restart=on-failure` (systemd) or `--restart=on-failure` (Docker)
    brings the server back. Silent on success unless **-v**.

**start**
:   Start a stopped server via `systemctl start mochi-server`. Native
    installs only; inside Docker, use `docker start` on the container.

**administrator add** *username*
:   Give the user signed in as *username* (their email address) the
    administrator role. Prints the user, the role, and whether anything
    changed. Refused for an account still being restored from a backup.

# EXAMPLES

Watch readiness:

    mochictl status

Cron-friendly backup pipeline:

    #!/bin/sh
    set -e
    rules=$(mktemp)
    trap 'rm -f "$rules"' EXIT
    mochictl snapshot
    mochictl rsync-filter > "$rules"
    rsync -a --numeric-ids -M--fake-super --delete --delete-excluded \
        --filter=". $rules" \
        /var/lib/mochi/ backup@host:/var/lib/backup/mochi/

Disaster-recovery restore on a fresh server:

    systemctl stop mochi-server
    rsync -a --numeric-ids -M--fake-super --no-D --chmod=ug-s \
        backup@host:/var/lib/backup/mochi/ /var/lib/mochi/
    old=$(stat -c %u /var/lib/mochi)
    [ "$old" = "$(id -u mochi)" ] ||
        find /var/lib/mochi -xdev -user "$old" -exec chown -h mochi:mochi {} +
    mochictl restore /var/lib/mochi
    systemctl start mochi-server

Both copies keep the files' owners: `--numeric-ids` keeps them as
numbers, and `-M--fake-super` has the backup account, which is not root,
store them in extended attributes. Only the backup end takes
`--fake-super`: on the server it would read owners and modes from
attributes the server's account can set. The restore reads them back from
attributes the backup account can set, so `--no-D` and `--chmod=ug-s`
refuse the devices and set-ID files a data directory never holds. The
packages give the server's account
any free user ID, so on a new server it may differ from the original's;
the **find** then gives the server's account the files the original
account owned, and only those. A file another account owned, which a hard
link inside the data directory may have stood for, comes back as that
account's, never the server's. Stop **mochi-world** too if it runs on the
same machine.

Scripted JSON consumer:

    if ! mochictl -j health | jq -e '.status == "ok"' >/dev/null; then
        page-oncall "mochi degraded"
    fi

# FILES

*/etc/mochi/mochi.conf*
:   Server configuration; **mochictl** reads only *[directories] data*.

*<data_dir>/run/admin.sock*
:   Unix domain socket used for all admin requests. Created by
    **mochi-server**(8) at startup, removed at shutdown.

*<data_dir>/db/*.db.backup*, *<data_dir>/users/<id>/<app>/db/*.db.backup*
:   Snapshot files written by **mochictl snapshot** and consumed by
    **mochictl restore**. Legacy `*.db.snap` files from before the
    2026-05-27 rename are still recognised by *restore* until the next
    snapshot run overwrites them.

# DIAGNOSTICS

**mochictl** prints errors to stderr and exits non-zero. Exit codes:

**0**
:   Success.

**1**
:   Server unreachable, permission denied, or non-2xx response from the
    admin endpoint.

# SEE ALSO

**mochi-server**(8), **systemctl**(1), **rsync**(1)
