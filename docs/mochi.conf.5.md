% MOCHI.CONF(5) Mochi | Mochi server configuration
% Mochisoft OÜ
% 2026

# NAME

mochi.conf - configuration file for **mochi-server**(8)

# SYNOPSIS

*/etc/mochi/mochi.conf*

# DESCRIPTION

The configuration file is INI-shaped: square-bracketed sections, `key = value`
pairs within each section. Comments begin with `#` or `;` and run to end of
line. Whitespace around the `=` is ignored.

Every key may also be set through an environment variable named
**MOCHI\_<SECTION>\_<KEY>**, uppercased. Environment values take precedence
over file values; both override the built-in defaults. This is the primary
way to configure Mochi inside Docker.

Sensitive values (any key whose name contains *password*, *secret*, *key*,
or *token*) are masked as `***redacted***` in **mochictl config show**
output, so the effective configuration is safe to copy into bug reports.

# SECTIONS

## [directories]

**cache** = *path*
:   Cache directory. Defaults to */var/cache/mochi*. Safe to delete; will
    be recreated. On Windows the server empties it the first time it
    locks it.

**data** = *path*
:   Data directory. Defaults to */var/lib/mochi*. Holds peer identity,
    the ACME account key and issued TLS certificates, SQLite databases,
    attachments, and installed app code. Treat as essential for backups.
    On Windows it defaults to *%ProgramData%\Mochi\data*, and the server
    refuses one that is a junction or link: name the directory it leads to
    here instead, and a volume mounted in a folder by its
    *\\\\?\\Volume{...}\\* path. It refuses the root of a volume or a share,
    for the data and the cache directory alike. The server keeps an empty
    file, *.keep*, in it on Windows, and in the cache directory; leave it
    there.

**ensure** = **true** | **false**
:   When **true**, the server starts as root, creates and chowns the
    cache and data directories, then drops privileges to *uid*/*gid*
    before serving any request. Used by the Docker image; deb/rpm
    installs leave it **false** and rely on systemd to start as the
    *mochi* user. Defaults to **false**.

**uid** = *integer*
:   Numeric user ID to drop to when *ensure* is true. Defaults to **1000**.

**gid** = *integer*
:   Numeric group ID to drop to when *ensure* is true. Defaults to **1000**.

## [web]

**ports** = *port*[,*port*...]
:   Comma-separated list of ports to bind. Port **443** serves HTTPS, with
    certificates provisioned automatically for the domains registered
    through the Domains UI, when at least one domain is registered as the
    server starts; without one it is skipped. Every other port serves plain
    HTTP. HTTPS is served on 443 only, the one port certificate validation
    reaches. While it is served, port **80** answers certificate validation
    and redirects every other request to HTTPS, whether or not it is
    listed, and is never also a plain listener. When unset, *port* is used.

**port** = *port*
:   The one port to bind when *ports* is not set. Defaults to **80**. **0**
    serves no web listener at all.

**listen** = *address*
:   Bind address for every listener, HTTPS and port 80 included, e.g.
    *127.0.0.1* to limit to loopback. Defaults to all interfaces.

**domain** = *name*
:   The server's own host name. It is registered as a verified domain at
    startup, so HTTPS can be served for it on first boot; it names the
    server in absolute links such as the sitemap's; and it is the domain
    hosted accounts take their handles under. Empty or **localhost**
    means none. Defaults to empty.

**acme** = *url*
:   ACME directory to obtain certificates from. Defaults to empty, meaning
    Let's Encrypt's production service. Set it to a staging directory to
    exercise issuance and renewal without consuming the production rate
    limits, which are low enough that a failing test can leave a domain
    unable to obtain a working certificate for days. Certificates from a
    non-default authority are cached separately, under a directory named
    for that authority, because they are signed by a root browsers do not
    trust and must never be served in place of real ones. A server using
    one says so in its log at every start.

**connections** = *integer*
:   Maximum connections accepted at once, across every listener. Past it
    further connections wait in the kernel's backlog rather than being
    accepted, so they consume no file descriptor here. Not a throughput
    limit: HTTP/2 carries a browser's whole session over one connection,
    so the default of **32768** is far above normal use and exists to
    bound what a flood can occupy. **0** disables the limit. Raising it
    much beyond the default needs *LimitNOFILE* raised to match, and
    enough memory for the buffers each connection holds.

**requests** = *integer*
:   Requests one address may make per minute before the server answers
    429. Defaults to 1000, which suits production; a development
    instance driven by automated test suites from one address needs
    more.

**compress** = **auto** | **gzip** | **br** | **none**
:   Response compression. **auto** picks per-request based on the
    client's `Accept-Encoding` header. Defaults to **auto**.

**gzip** = *integer*
:   Gzip compression level (1-9). Defaults to **6**.

**brotli** = *integer*
:   Brotli compression level (0-11). Defaults to **4**.

**cache** = **true** | **false**
:   Whether to enable HTTP response caching for static assets.
    Defaults to **true**.

**debug** = **true** | **false**
:   Enable Gin's debug mode (verbose route registration logs).
    Defaults to **false**.

## [p2p]

**port** = *integer*
:   libp2p listen port — TCP and QUIC over UDP. Defaults to **1443**.
    Without inbound reachability on this port the server can still
    initiate connections but cannot serve as a peer for others.

## [relay]

Whether the server relays at all is the *relay* server setting (default
**true**), changed through the settings interface: when it is enabled and the
server has found itself publicly reachable, the relay service starts and is
announced to NAT-restricted peers. The keys below tune the running service.

**reservations** = *integer*
:   Maximum relay reservations held at once. Defaults to **2048**.

**data** = *bytes*
:   Per-connection cap on relayed transfer volume. Unset or **0** leaves the
    connection unbounded, so relayed file sharing is never truncated below
    what the application itself allows. Setting *data* or *duration* enables
    the per-connection limit.

**duration** = *seconds*
:   Per-connection cap on relayed transfer time. Unset or **0** leaves the
    connection unbounded.

## [xmpp]

The listeners of the XMPP engine, which serves hosted XMPP accounts. They open
only on a server offering the other networks. A listener whose address or port
is already taken marks XMPP unavailable on the Status page, and is tried again
each minute; the server goes on without it.

**address** = *address*
:   The address the listeners take. Defaults to every address.

**client** = *integer*
:   The port clients connect to, securing the stream with STARTTLS.
    Defaults to **5222**; **0** turns it off.

**direct** = *integer*
:   The port clients connect to in TLS from the start (XEP-0368).
    Defaults to **5223**; **0** turns it off.

**server** = *integer*
:   The port other servers connect to. Defaults to **5269**; **0** turns
    it off, and the accounts can then be reached by no other server.

## [email]

The sender address for outbound mail (login codes, admin alerts) is not
configured here: it is the *email_from* server setting, changed through the
settings interface by an administrator. It defaults to
**mochi-server@localhost**, which receiving filters reject as
unauthenticatable - set it to an address at a domain whose SPF record covers
the sending host, or the mail will be filed as spam.

**host** = *hostname*
:   SMTP relay host. Defaults to **127.0.0.1**.

**port** = *integer*
:   SMTP relay port. Defaults to **25**.

**tls** = **true** | **false**
:   When **true** (default), mail to a relay on another machine is sent
    only over STARTTLS, with the relay's certificate verified against the
    system trust store; a relay that offers no STARTTLS, or presents a
    certificate that does not verify, is refused and the mail is not sent.
    A relay on the loopback interface (**localhost** or a loopback
    address) uses STARTTLS when it offers it and plain SMTP when it does
    not. Set to **false** to send plain SMTP to any relay, for one on a
    private network whose certificate no public authority signs.

**admin** = *address*
:   Email address that receives **warn()**-level alerts. If empty (the
    default), no admin alerts are emailed.

## [files]

**domains** = *path*
:   Path to a file of certificates installed by hand, a section per
    domain naming its **certificate** and **key** files. A domain listed
    there is answered with that certificate rather than one from the
    certificate authority, by the web server and the XMPP listeners.
    Defaults to empty. On Windows the server refuses this file, and each
    certificate and key it names, as it refuses *mochi.conf* (see FILES). It
    also refuses a key that any account but SYSTEM, the Administrators group,
    the account the server runs as and the account the Mochi service runs as
    may read, and one on a volume that keeps no access control lists. Every
    local account may read what is in *%ProgramData%\Mochi* itself, so keep
    the keys in the data directory, or in a directory only SYSTEM and the
    Administrators group may read. Copy a key there rather than moving it: a
    moved file keeps the permissions it had, until **icacls** "*path*"
    **/reset** gives it those of its new directory.

## [starlark]

**concurrency** = *integer*
:   Maximum number of Starlark interpreters that may run concurrently.
    Defaults to **1000**.

**timeout** = *integer*
:   Maximum wall-clock seconds any single Starlark invocation may run
    before being aborted. Defaults to **300**.

**file_timeout** = *integer*
:   Maximum wall-clock seconds an invocation that is streaming a file to
    the client may continue after **timeout** has passed. Such an
    invocation has finished its Starlark work and is only sending bytes,
    so aborting it at **timeout** would truncate large downloads on slow
    connections. Values below **timeout** are raised to it. Defaults to
    **900**.

## [development]

**apps** = *path*
:   Path to a directory of unpublished apps loaded directly from the
    filesystem (typically *~/mochi/apps* during development). Empty by
    default; production installs leave it unset and load apps only
    from the publisher pipeline.

**reload** = **true** | **false**
:   When **true**, dev apps reload on file change without a server
    restart. Defaults to **false**.

**private** = **true** | **false**
:   When **true**, outbound requests made on behalf of apps (URL
    fetches, RSS feeds, link previews) may reach loopback, private and
    link-local addresses, so a development instance can fetch fixtures
    served on the same machine. Never set this on a production server:
    it lets any app-supplied URL reach the server's own network. Defaults
    to **false**.

**plc** = *url*
:   The did:plc identity directory hosted Bluesky accounts are registered
    with, in place of *https://plc.directory*: a reference directory on
    this machine. An identity made in one directory is unknown to every
    other, so this is only for a development instance.

**relay** = *url*
:   The relay told of this server's Bluesky repositories, in place of
    *https://bsky.network*: a reference relay on this machine.

**endpoint** = *url*
:   The address published as this server's Bluesky repository endpoint,
    in place of https on each account's domain, such as
    *http://localhost:8081* for a reference relay on this machine, which
    reaches no other loopback address. Never set this on a production
    server.

**appview** = *url*
:   The Bluesky index hosted Bluesky accounts read their timelines,
    notifications and the network's methods from, in place of
    *https://api.bsky.app*. Requests carry a token signed by the
    account's key for the index named by **appview_did**.

**appview_did** = *did*
:   The identifier of the index **appview** names, in place of
    *did:web:api.bsky.app*; the token's audience.

## [update]

**check** = **true** | **false**
:   When **true** (default), the server polls
    *https://packages.mochi-os.org/<platform>/versions.json* once every
    24 hours and notifies all administrator users when a newer release
    is published on the track this server follows. Set to **false** to
    disable the daily poll entirely.

**track** = **production** | **development**
:   The release track this server follows. **production** (default) is
    the public releases, two-part versions such as 2.1, built for every
    platform. **development** is the three-part builds between them,
    such as 2.0.1, published as .deb packages only in the *development*
    suite of the apt repository; a server following it also carries that
    suite in its apt sources, beside *stable*. Any other value is
    reported at startup and treated as **production**.

    The manifest is signed with the release key and carries its
    generation time. One older than the last manifest this server
    accepted is refused; one more than 60 days old is reported to the
    administrator, since the server can no longer tell whether it is
    current.

    Released builds (`make release` from the Mochi source tree) include
    a build-time `build_platform` tag for *linux*, *windows*, *macos*
    or *docker*; the daily check only runs when both that tag and a
    `build_version` are present, so source builds stay quiet.

# ENVIRONMENT OVERRIDES

Every key has an environment-variable counterpart of the form
**MOCHI\_<SECTION>\_<KEY>**, uppercased. Examples:

| File entry              | Environment variable |
|-------------------------|----------------------|
| *[directories] data*    | **MOCHI_DIRECTORIES_DATA** |
| *[web] ports*           | **MOCHI_WEB_PORTS** |
| *[email] tls*           | **MOCHI_EMAIL_TLS** |
| *[p2p] port*            | **MOCHI_P2P_PORT** |

Comma-separated lists (such as *web.ports*) carry the same comma-separated
form in the env var: *MOCHI_WEB_PORTS=80,443*.

Empty environment values (*MOCHI_FOO_BAR=*) are treated as explicit
overrides to empty string, not as fall-through to the file value. This
matches standard environment-variable conventions.

Unparseable integer or boolean overrides log a warning and fall back to
the file value, so a typo doesn't silently change behaviour.

# EXAMPLES

Minimal native install, public HTTPS:

    [web]
    ports = 80, 443

    [email]
    admin = ops@example.com

Docker-style config baked into the image:

    [directories]
    data   = /var/lib/mochi
    cache  = /var/cache/mochi
    ensure = true
    uid    = 1000
    gid    = 1000

    [web]
    ports = 8080

    [p2p]
    port = 1443

Local-relay config (host postfix on loopback with snake-oil cert):

    [email]
    host = 127.0.0.1
    port = 25
    tls  = false
    admin = ops@example.com

# FILES

*/etc/mochi/mochi.conf*
:   Default location read by **mochi-server**(8) and **mochictl**(1)
    when neither has been pointed elsewhere with **-f**.

*%ProgramData%\Mochi\mochi.conf*
:   Default location on Windows. The installer ships
    *%ProgramData%\Mochi\mochi.conf.default*, which every upgrade may
    replace, and never installs *mochi.conf* itself: **mochi-server**(8)
    creates it from the default when no file is there, and no upgrade or
    removal changes it after that. Any local account may create either file
    while it is missing, so at each start the server refuses to start if
    *mochi.conf*, or the default when it is about to copy it, is a junction
    or link, is not a regular file, has other names (hard links), or is
    owned by an account other than SYSTEM, TrustedInstaller, the
    Administrators group, the account the Mochi service runs as, the
    account the server runs as when it runs neither as LocalSystem nor
    elevated, and the owner the server's process gives what it creates,
    naming the file and its owner. A user in the Administrators group is
    not otherwise trusted as an owner. Remove the file, or make the
    Administrators group its owner from an elevated command prompt with
    **icacls** "*path*" **/setowner \*S-1-5-32-544**, and start the server
    again. A configuration named with **-f** elsewhere is not checked.

# SEE ALSO

**mochi-server**(8), **mochictl**(1), **mochi**(7)
