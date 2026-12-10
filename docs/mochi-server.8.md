% MOCHI-SERVER(8) Mochi | Mochi Server
% Mochisoft OÜ
% 2026

# NAME

mochi-server - Mochi distributed app platform server

# SYNOPSIS

**mochi-server** [**-f** *config_file*]

# DESCRIPTION

**mochi-server** is the Mochi server daemon: a libp2p-based distributed
app platform. Each instance is one node in a global mesh of independent
servers, hosting one or more user accounts and the apps they install (feeds,
forums, wiki, chat, etc.).

The server maintains:

- An ed25519 libp2p identity (one per data directory) that is the node's
  permanent address in the mesh.
- One or more user accounts, each with their own per-app SQLite databases
  and on-disk files (attachments, app state, etc.).
- A web frontend on configurable HTTP/HTTPS ports.
- A transport between servers on a libp2p port (default 1443, TCP and
  QUIC/UDP).
- An admin Unix domain socket at *<data_dir>*/run/admin.sock for
  **mochictl**(1).
- A world-status Unix domain socket at *<data_dir>*/run/world.sock (mode
  0660, group **mochi-world**) where a co-located **mochi-world**(8) server
  pushes its public listing - name, address, per-service player counts. The
  server announces listings to the network over pubsub; they age out 45
  minutes after the world stops refreshing. The server admits root, the
  **mochi** user, and members of the **mochi** and **mochi-world** groups, but
  the data directory lets only root and the **mochi** user and group reach the
  socket; on Windows the equivalent named pipe \\.\pipe\mochi-world admits
  LocalSystem and Administrators. Inspect known listings with **mochictl
  worlds**.

  The **mochi-world** package creates that group and adds the **mochi**
  account to it, because the socket is created by this server and a process
  may only set a file's group to one it belongs to. Group membership is read
  at process start, so a freshly installed pair takes the group on this
  server's next restart; until then the world server reaches the socket as
  its owner. The world server runs as the **mochi** user, so it connects
  either way. *<data_dir>*/run is mode 0751, and each socket in it is gated
  by its own mode and group.

By default, **mochi-server** runs as the dedicated **mochi** user (created
by the deb/rpm package before it installs). Inside Docker, it starts as root, creates and
chowns its data directories, then drops to uid/gid 1000 before serving
any request — see *directories.ensure* in **CONFIGURATION**.

# OPTIONS

**-f** *config_file*
:   Path to *mochi.conf*. Defaults to */etc/mochi/mochi.conf*.

# CONFIGURATION

The configuration file is INI-shaped, with one section per subsystem.
A minimal native-install config is shipped at */etc/mochi/mochi.conf*;
a Docker-tuned version is baked into the official image.

Common sections:

**[directories]** — *data*, *cache*, *ensure*, *uid*, *gid*. *ensure = true*
makes the server mkdir + chown the data and cache directories at startup
and drop privileges to *uid:gid* before serving traffic. Used by Docker;
deb/rpm installs leave it false and rely on systemd to start as the mochi
user directly.

**[web]** — *ports* (comma-separated), *listen*, *compress*, *cache*,
*gzip*, *brotli*. Each entry in *ports* binds a listener on the *listen*
address. Port 443 serves HTTPS, using auto-provisioned ACME certificates
for the domains managed through the Domains UI and for any other name the
server is reached by that resolves to this machine, which is then
registered as a domain; port 80 then answers certificate validation and
redirects to HTTPS. Every other port serves plain HTTP. HTTPS is served on
443 only.

**[p2p]** — *port* for the libp2p TCP+QUIC listener.

**[email]** — *host*, *port*, *tls*, *from*, *admin*. SMTP relay for
outbound mail (login codes, admin alerts). Set *tls = false* when relaying
to a localhost or LAN-private postfix whose certificate isn't in any
public CA chain.

**[development]** — *apps*, *reload*. Dev-only knobs for serving apps from
a working directory without going through the publisher pipeline.

Every key may be overridden by an environment variable of the form
**MOCHI\_<SECTION>\_<KEY>**, uppercased. Example: *[email] host = albatross*
becomes *MOCHI_EMAIL_HOST=albatross*. Env vars take precedence over the
file. Sensitive keys (anything whose name contains *password*, *secret*,
*key*, or *token*) are redacted from **mochictl config show** output.

# SIGNALS

**SIGTERM**, **SIGINT**
:   Graceful shutdown. Drains in-flight HTTP requests and notifies
    connected peers, then exits 0.

**SIGHUP**
:   Logged and ignored. Mochi has no on-the-fly reload; restart the
    service to pick up config changes.

# EXIT STATUS

**0**
:   Clean shutdown (SIGTERM/SIGINT or **mochictl stop**).

**75** (EX_TEMPFAIL)
:   Restart hint, emitted by **mochictl restart**. A supervisor configured
    with **Restart=on-failure** (systemd) or **--restart=on-failure**
    (Docker) treats this as a failure and brings the service back; **stop**
    (exit 0) leaves the service stopped.

**non-zero (other)**
:   Startup failure: bad config, port collision, data-dir permission error,
    failed schema migration. Inspect **journalctl -u mochi-server** or
    container logs.

# FILES

*/etc/mochi/mochi.conf*
:   Server configuration.

*/var/lib/mochi/*
:   Default data directory. Per-user app databases under
    *users/<id>/<app>/db/*, libp2p identity at *p2p/private.key*,
    installed app code under *apps/<entity-id>/*, runtime UDS at
    *run/admin.sock*. Treat as essential for backups; **mochictl**(1)
    shows a backup and restore that keep the files' owners. The packages
    give the server's account only the
    directory itself, never what is inside, and never a directory replaced
    with a symbolic link. Files a server run as root wrote are given back
    by hand, with every process of the account, such as **mochi-world**,
    stopped (*\_mochi:\_mochi* on macOS):

            find /var/lib/mochi -xdev \( -type d -o -type f -links 1 \) \
                -exec chown -h mochi:mochi {} +

    It follows no link and skips a file with a second name, which may be
    another account's file; **chown -R** would change it.

    To keep the data elsewhere, set *data* in **mochi.conf**(5) to a
    directory the server's account owns, mode 0710, rather than replacing
    this one with a symbolic link. No package touches a configured
    directory, while the rpm package gives the directory a link here leads
    to back to root, mode 0755, on every upgrade.

*/var/cache/mochi/*
:   Cache directory. Safe to delete; will be recreated. To keep it
    elsewhere, set *cache* in **mochi.conf**(5) to a directory the server's
    account owns, mode 0700, rather than replacing this one with a symbolic
    link, for the same reason.

*/usr/lib/systemd/system/mochi-server.service*
:   systemd unit shipped by the deb/rpm packages. Override it with a drop-in
    under */etc/systemd/system/mochi-server.service.d/*, which an upgrade
    leaves alone.

*/usr/sbin/mochi-server*
:   Server binary (deb/rpm). Inside the Docker image: same path.

*/usr/local/sbin/mochi-server*
:   Server binary (macOS .pkg).

# SEE ALSO

**mochictl**(1), **systemctl**(1)

Online docs: <https://docs.mochi-os.org/>
