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
    locks it, and refuses a cache directory that is or holds the data
    directory or the directory *mochi.conf* is in.

**data** = *path*
:   Data directory. Defaults to */var/lib/mochi*. Holds peer identity,
    the ACME account key and issued TLS certificates, SQLite databases,
    attachments, and installed app code. Treat as essential for backups.
    On Windows it defaults to *%ProgramData%\Mochi\data*, and the server
    refuses one reached through a junction or link: name the directory it
    leads to here instead, and a volume mounted in a folder by its
    *\\\\?\\Volume{...}\\* path. A junction or link at the path itself is
    refused naming no command, since whoever made it may replace it with
    another: remove the link itself, after which the server makes the
    directory again. For the data and the cache directory alike, it
    refuses the root of a volume or a share; the Windows directory or one in
    it, *%ProgramData%* itself, the directory user profiles are made in, a
    user's profile, the Public profile, and Mochi's directory in Program
    Files or one in it; and a directory whose permissions, set by an earlier
    lock or an administrator, let another account delete it or change its
    permissions or owner, naming the **icacls** command that removes that
    account's entries. The first time it locks a directory, it puts a new
    directory in its place, *name*~new-*random*, made locked, carries the
    data directory's contents into it as new files, and deletes the old one
    once it is renamed *name*~old-*random*; an interrupted start, or a stop
    of the service or Ctrl+C in a console, is finished by the next start,
    run as the same account. Leave both alone. A file
    the server refuses while it does so keeps the permissions it had before,
    so the refusal recurs at every start until it is put right. An entry
    in either directory that is not the server's, one that keeps the server
    out, that another account owns, or that is a junction or link, is moved
    out by the server itself,
    whole and as it is, a rename that follows no junction or link, into a
    directory of its own in *name*~removed-*random*, which the server makes
    beside the data or cache directory, locked as it is made so no other
    account can make anything in it. That start is refused, naming each
    entry moved, where it went and who made it; the next start goes ahead,
    and names any move a start stopped before naming. Delete what was
    moved with the directory made for it, **cmd /c rmdir /s /q**
    "*place*", or copy back what you put there yourself from an elevated
    command prompt, which makes the Administrators group its owner, then
    delete *name*~removed-*random*. Of a directory, make it again from an
    elevated command prompt and copy back into it only the files you
    recognise, never the directory itself: it would take the permissions
    of where it is copied to, and could carry a junction another account
    put in it. A data or cache directory another account made is moved
    there the same way, but only when it holds nothing, or nothing but
    names only Mochi writes there (*.keep*, and in the data directory
    *p2p*, *pictrs*, *audit.log*), or is at its default path; so is one
    that keeps out a
    server run as SYSTEM or elevated, which every lock grants full
    control, at its default path alone. Any other may be another account's
    own directory named by mistake, and is refused as it is: set the
    setting to a directory of its own. The next start makes a new one; to
    keep what a moved one held, start Mochi, stop it, then copy back into
    the new directory only the files you recognise. A directory on the
    way to it that another account made is refused: rename it aside, make
    it again from an elevated command prompt, move back into it the
    directories the server keeps there, and copy back only files you
    recognise. Below the directory itself, the server judges permissions
    during a first lock and during a re-lock, which a change to the
    directory's own permissions brings about, never at an ordinary start.
    An entry the server's accounts own is never moved for its permissions.
    A first lock carries it into a new one, which takes the lock's
    permissions; a re-lock refuses one that grants another account rights
    of its own, as Explorer's "Continue" does for an administrator's own
    account on a folder, naming the command that removes the entry,
    **icacls** "*path*" **/remove:g** \**SID* **/l**, and a file another
    account may change, naming **icacls** "*path*" **/reset /l**, both to
    be run elevated; a path no command can name safely is named alone. A
    file with other names (hard links) is refused where it is at every
    lock, the first included, and never moved or copied: delete it, from
    an elevated **cmd** or in Explorer, never PowerShell, which runs what a
    name holds in double quotes, unless it is a file Mochi made, in which
    case replace it with a copy of itself. One another account owns is
    moved out. The
    server keeps an empty file, *.keep*, in it on Windows, and in the cache
    directory; leave it there.

**world** = *path*
:   World directory: the world socket, *world.sock*, and the copies of the
    certificates **[web]** *share* keeps, outside the data directory, which
    no other account may enter. Defaults to the runtime directory the
    service manager gives the server: */run/mochi* from the systemd unit's
    *RuntimeDirectory*, kept across restarts until the machine restarts, and
    */var/lib/mochi-run* on macOS. With neither, *<data>/run*, which a
    **mochi-world**(8) server under an account of its own cannot reach; the
    log says so where that account exists. The server makes it mode 0710 in
    the **mochi-world** group (**\_mochi-world** on macOS) where that group
    exists, so the group reaches what it holds by name and lists nothing.
    One that is the data directory, lies in it or holds it is refused, the
    log says so, and *<data>/run* is used. Only the copies the server made
    are ever removed from its *certificates* directory. Not used on Windows.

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

**share** = *domain*[,*domain*...]
:   Names kept for a **mochi-world**(8) server on the same machine, which
    runs under an account of its own and cannot read this server's
    certificates, such as *world.example.org*, with DNS pointing at this
    machine. This server obtains each name's certificate in a cache of
    their own, *<data>/certificates_shared* (*certificates/<authority>_shared*
    for another **acme** authority), so its own certificates never share a
    key with them, renews it, and copies it, private key included, to
    *certificates/<domain>.pem* in the world directory (**[directories]**
    *world*): */run/mochi/certificates/<domain>.pem* on Linux and
    */var/lib/mochi-run/certificates/<domain>.pem* on macOS, readable by the
    **mochi-world** group (**\_mochi-world** on macOS). Under such a name it
    answers the certificate authority's TLS-ALPN-01 challenge and nothing
    else: no page of it is served there, a request naming it is answered 421
    (refused on port 80, which redirects none to HTTPS), and no sign-in cookie
    is ever set for it. Each name is
    judged at start and kept for the whole run. A name this server serves -
    its **[web]** *domain*, a domain it holds, a name under a wildcard it
    holds, the host of a handle reserved under one, a name a certificate in
    **[files]** *domains* covers - is not shared, and the log says so: a
    browser sends a name's sign-in cookies to every port of it, so a world
    server holding its key could collect them. While a name is kept, a
    domain for it or a wildcard over it, and a handle whose host it is, are
    refused. Sharing a name this server served before hands the world server
    the session cookies browsers keep for it, for the same reason; where this
    server's own certificate cache still holds a certificate for the name,
    the log warns of it at each start. The authority's challenge is answered
    on port 443, served only while a domain is registered and 443 is one of
    *ports*, so without both no name's certificate is obtained, and the log
    says so at start. None is shared on Windows, and a name of one label is
    never shared. A name taken off the list loses its copy at the next
    start, but the world server may keep the certificate it was given until
    it expires, so until then the name is still refused as a domain or a
    handle's host, this server answers no handshake or request for it, and
    the log warns of it at each start where it would serve it, naming each
    cache that holds it. A certificate no browser accepts, such as a staging
    authority's, withholds nothing. Removing the name's two entries,
    *<name>* and *<name>+rsa*, from every cache that holds them
    (*<data>/certificates_shared* and any *certificates/<authority>_shared*)
    lifts that. Defaults to empty,
    sharing none.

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
    **/reset /l** gives it those of its new directory. One of your own with
    other names (hard links) is refused: replace it with a copy of itself
    made in its directory. One of your own that another account may change,
    or with no access control list, is moved out as *mochi.conf* is, and a
    copy of it made beside it, to be copied into the data directory under a
    name free there, the setting pointed at that copy. One of these files
    that is not the server's is moved out as *mochi.conf* is, and the start
    refused, only where another account could have put it; elsewhere it is
    refused as it is, naming its owner. Copy back one you put there
    yourself into the data directory, under a name free there, and point
    the setting that named it at the copy, never back over the path it was
    moved from. A directory on the way to one that another account owns,
    such as a user's profile, is refused: keep the file in a directory only
    SYSTEM, the Administrators group and the server's accounts own.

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
    or link, is not a regular file, has other names (hard links), lets
    another account change it, or is owned by an account other than SYSTEM,
    TrustedInstaller, the Administrators group, the account the Mochi
    service runs as, and the account the server runs as when it runs
    neither as LocalSystem nor elevated. A user in the Administrators group
    is not trusted as an owner; an elevated server makes the Administrators
    group the owner of what it creates, whatever the policy for
    administrators' objects says. One those accounts own that another
    account may change, that has no access control list, or that has other
    names (hard links), is moved out by the server into a directory of its
    own in *mochi.conf*~removed-*random*, locked, as a file not the
    server's is, and that start refused, since a file kept keeps every
    handle another account opened to write to it. The server also makes a
    copy of it there, its name with *-checked* after it, when it is a
    regular file, which no other account can change: check that copy, then
    copy it back with
    **copy** from an elevated **cmd**, a new file of one name, deleting or
    renaming nothing at the installer's path. Any other is never
    taken as the server's: where another account could have put it, its
    directory letting such an account make a file, the server moves it,
    through the directory holding it, into a directory of its own in
    *mochi.conf*~removed-*random*, which it makes beside it, locked, and
    refuses that start, naming the file, where it went and who made it. The
    next start makes *mochi.conf* again from the default; copy back into
    it, from an elevated command prompt, the settings you recognise.
    Elsewhere it may be another account's own, and is refused as it is,
    naming its owner: from an elevated command prompt, rename it aside with
    **ren**, copy it back with **copy**, which makes the Administrators group
    the copy's owner, and check what the copy holds. A configuration named
    with **-f** elsewhere is not checked.

# SEE ALSO

**mochi-server**(8), **mochictl**(1), **mochi**(7)
