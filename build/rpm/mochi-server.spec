Name:           mochi-server
Version:        %{_version}
Release:        1%{?dist}
Summary:        The distributed app platform
License:        AGPL-3.0-only WITH Mochi-Application-Interface-Exception
URL:            https://mochi-os.org

%description
Mochi is a distributed app platform. This package contains the server.

%install
mkdir -p %{buildroot}/usr/bin
mkdir -p %{buildroot}/usr/sbin
mkdir -p %{buildroot}/etc/mochi
mkdir -p %{buildroot}/var/cache/mochi
mkdir -p %{buildroot}/var/lib/mochi
mkdir -p %{buildroot}/usr/lib/systemd/system
mkdir -p %{buildroot}/usr/share/man/man1
mkdir -p %{buildroot}/usr/share/man/man5
mkdir -p %{buildroot}/usr/share/man/man7
mkdir -p %{buildroot}/usr/share/man/man8
mkdir -p %{buildroot}/usr/share/bash-completion/completions
mkdir -p %{buildroot}/usr/share/zsh/site-functions
cp %{_sourcedir}/mochi-server %{buildroot}/usr/sbin/
cp %{_sourcedir}/mochictl %{buildroot}/usr/bin/
cp %{_sourcedir}/mochi.conf %{buildroot}/etc/mochi/
cp %{_sourcedir}/mochi-server.service %{buildroot}/usr/lib/systemd/system/
cp %{_sourcedir}/mochictl.1     %{buildroot}/usr/share/man/man1/
cp %{_sourcedir}/mochi.conf.5   %{buildroot}/usr/share/man/man5/
cp %{_sourcedir}/mochi.7        %{buildroot}/usr/share/man/man7/
cp %{_sourcedir}/mochi-server.8 %{buildroot}/usr/share/man/man8/
cp %{_sourcedir}/mochictl.bash %{buildroot}/usr/share/bash-completion/completions/mochictl
cp %{_sourcedir}/_mochictl %{buildroot}/usr/share/zsh/site-functions/_mochictl

%files
%attr(755, root, root) /usr/sbin/mochi-server
%attr(755, root, root) /usr/bin/mochictl
%config(noreplace) /etc/mochi/mochi.conf
%dir /var/cache/mochi
%dir /var/lib/mochi
/usr/lib/systemd/system/mochi-server.service
/usr/share/man/man1/mochictl.1*
/usr/share/man/man5/mochi.conf.5*
/usr/share/man/man7/mochi.7*
/usr/share/man/man8/mochi-server.8*
/usr/share/bash-completion/completions/mochictl
/usr/share/zsh/site-functions/_mochictl

%pre
if ! getent group mochi >/dev/null; then
    groupadd --system mochi
fi
if ! getent passwd mochi >/dev/null; then
    useradd --system --no-create-home --home-dir /var/lib/mochi --shell /usr/sbin/nologin --gid mochi --comment "Mochi server" mochi
fi

%post
chown -R mochi:mochi /var/lib/mochi
chown -R mochi:mochi /var/cache/mochi

# Files created since UMask=0077 are already private; an install predating it
# keeps its old modes. go-rwx preserves the owner's bits, leaves git's
# read-only loose objects readable, and is idempotent.
chmod -R go-rwx /var/lib/mochi /var/cache/mochi

# The recursive chmod leaves the data directory 0700, which would stop a member
# of the mochi group from reaching the sockets under run/. Group members need
# traverse only; the server sets the mode of run/ itself. Other accounts get
# nothing, so an upgrade closes a data directory an earlier package left 0711:
# a world server under its own account reaches its socket and certificates in
# /run/mochi, the unit's RuntimeDirectory.
chmod 0710 /var/lib/mochi

# Earlier units granted the bind capability by writing it onto the binary; the
# unit now grants it to the process, so clear the file capability.
setcap -r /usr/sbin/mochi-server 2>/dev/null || true

# The world package's drop-in granting a standalone world server the bind
# capability for [acme] is for a machine without a Mochi server, and goes now
# there is one; the world package's own scripts remove it only at its next
# upgrade. It is known by its first line; any other file there, or a link, is
# the operator's and is left.
override=/etc/systemd/system/mochi-world.service.d/acme.conf
if [ -f "$override" ] && [ ! -L "$override" ]; then
    case "$(head -n 1 "$override")" in
        "# Made by the mochi-world package "*)
            rm -f "$override"
            rmdir /etc/systemd/system/mochi-world.service.d 2>/dev/null
            ;;
    esac
fi

systemctl daemon-reload
# A world server started under that grant may hold the capability, and drops it
# only as it starts beside a Mochi server: restart it before this server starts,
# so it cannot take this server's ports. Its bounding set says whether it was
# started with the grant: systemd sets it before the server runs, and the
# server, given no CAP_SETPCAP, can never lower it, though it can clear the
# other sets of any of its threads and keep the capability on another, or keep
# a socket it bound. A status that cannot be read counts as started with it.
world=$(systemctl show mochi-world -p MainPID --value 2>/dev/null)
if [ -n "$world" ] && [ "$world" != 0 ]; then
    bounded=0x400
    if [ -r "/proc/$world/status" ]; then
        bounded=0
        while read -r name value; do
            [ "$name" != CapBnd: ] || bounded=0x$value
        done < "/proc/$world/status"
    fi
    if [ $(( bounded & 0x400 )) -ne 0 ]; then
        echo "mochi-server: restarting mochi-world, which was started able to bind ports below 1024, so that it gives that up beside this server (a mochi-world from before it had an account of its own keeps it until upgraded); a [lobby] or [transport] port below 1024 in its world.conf can no longer be bound" >&2
        systemctl try-restart mochi-world >/dev/null 2>&1 || true
    fi
fi
# enable as well: WantedBy=multi-user.target only takes effect once the .wants
# symlink exists, so without this the server does not come back after a reboot.
systemctl enable mochi-server >/dev/null 2>&1 || true
# A fresh install ($1 = 1) starts the server; an upgrade restarts it from
# %postun, once the new binary is in place.
if [ $1 -eq 1 ]; then
    systemctl start mochi-server >/dev/null 2>&1 || true
fi

%preun
if [ $1 -eq 0 ]; then
    systemctl stop mochi-server 2>/dev/null || true
    systemctl disable mochi-server 2>/dev/null || true
fi

%postun
systemctl daemon-reload
if [ $1 -ge 1 ]; then
    systemctl try-restart mochi-server >/dev/null 2>&1 || true
fi
