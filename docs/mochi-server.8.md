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
- A world-status Unix domain socket, *world.sock*, in the world directory
  (**[directories]** *world* in **mochi.conf**(5): */run/mochi* under
  systemd, */var/lib/mochi-run* on macOS, else *<data_dir>*/run) (mode
  0660, group **mochi-world**) where a co-located **mochi-world**(8) server
  pushes its public listing - name, address, per-service player counts. The
  server announces listings to the network over pubsub; they age out 45
  minutes after the world stops refreshing. Members of the **mochi-world**
  group, the **mochi** user, and root may connect; on Windows the equivalent
  named pipe \\.\pipe\mochi-world admits LocalSystem and Administrators.
  Inspect known listings with **mochictl worlds**.

  The **mochi-world** package creates that group, runs the world server as
  its own **mochi-world** account in it, and adds the **mochi** account to
  it, because the socket is created by this server and a process may only
  set a file's group to one it belongs to. Group membership is read at
  process start, so a freshly installed pair takes the group on this
  server's next restart; until then the world server cannot reach the
  socket. The world directory is mode 0710 in that group, which reaches the
  socket and the certificates' copies by their names and lists nothing. The
  data directory is mode 0710 and never opened to other accounts; a start
  closes one an earlier package left 0711, and the log says so. With no world
  directory of its own the socket is in *<data_dir>*/run, mode 0751, which
  that account cannot reach, and the log says so where the account exists.
  Each socket is gated by its own mode and group, and the admin socket
  refuses that account.

- Copies of the certificates this server obtains for the names **[web]**
  *share* keeps for a world server on the same machine (**mochi.conf**(5)),
  none by default: names this server serves nothing on, under which it
  answers the certificate authority alone, and whose certificates it loads a
  minute after start and each day so they are renewed. They are obtained and
  renewed in a cache of their own, *<data_dir>*/certificates_shared, so this
  server's own certificates never share a key with them, and kept at
  *certificates/<domain>*.pem in the world directory
  (*<domain>*+rsa.pem for the RSA certificate served to clients without
  ECDSA): the private key and chain in one file, as **[tls]** *certificate*
  and *key* in *world.conf* both name it, mode 0640 in the **mochi-world**
  group, in a directory mode 0710 in that group. Each is replaced whole when
  the certificate is renewed. At start, each day, and within a minute of the
  **mochi-world** account's being made or removed, one that is missing is
  made, and the copy of a domain no longer named, of a certificate no longer
  held, and of one that has expired is removed; with no such account none is
  kept. While this server is not in the **mochi-world** group none is made,
  and with no such group at start those left are removed; the group is
  looked up once, at start. Windows keeps none: a world server there uses
  its own ACME client or a pair the operator supplies.

By default, **mochi-server** runs as the dedicated **mochi** user (created
by the deb/rpm postinst). Inside Docker, it starts as root, creates and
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

**[directories]** — *data*, *cache*, *world*, *ensure*, *uid*, *gid*. *ensure = true*
makes the server mkdir + chown the data and cache directories at startup
and drop privileges to *uid:gid* before serving traffic. Used by Docker;
deb/rpm installs leave it false and rely on systemd to start as the mochi
user directly.

**[web]** — *ports* (comma-separated), *listen*, *domain*, *compress*,
*cache*, *gzip*, *brotli*. Each entry in *ports* binds a listener on the
*listen* address. Port 443 serves HTTPS, using auto-provisioned ACME
certificates for the domains managed through the Domains UI, and port 80
then answers certificate validation and redirects to HTTPS; every other
port serves plain HTTP. HTTPS is served on 443 only.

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
    *run/admin.sock*. Mode 0710, never open to other accounts. Treat as
    essential for backups; *run/* is remade at each start and needs none.

*/run/mochi/*
:   World directory (**[directories]** *world*), the systemd unit's
    *RuntimeDirectory*, kept across restarts until the machine restarts:
    *world.sock*, and the certificates **[web]** *share* keeps copied under
    *certificates/*. Mode 0710, group **mochi-world**. */var/lib/mochi-run/*
    on macOS. Needs no backup.

*/var/cache/mochi/*
:   Cache directory. Safe to delete; will be recreated.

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
