Name:           mochi-server
Version:        %{_version}
Release:        1%{?dist}
Summary:        The distributed app platform
License:        AGPL-3.0-only WITH Mochi-Application-Interface-Exception
URL:            https://mochi-os.org
# World 2.3 ran under an account of its own, which reaches neither this
# server's world socket nor its certificates.
Conflicts:      mochi-world = 2.3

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
# The data and cache directories are the mochi account's, and only the
# directories themselves are given to it: root never changes owners or modes
# inside a tree that account can write, where a hard link can lead it to any
# file on the filesystem. What the server writes there is already its own, and
# private since UMask=0077; a file restored there as root is the operator's to
# chown. Members of the mochi group get traverse only, to reach the sockets
# under run/, whose mode the server sets itself. rpm has given both directories
# back to root by now, so this runs on every upgrade. %files keeps them root's:
# naming another owner there makes rpm 4.19 and later require a package that
# provides the account, which none does, and makes rpm give the account
# whatever directory a symbolic link in their place leads to. A directory the
# operator replaced with a symbolic link is never given to the account here
# either: chown and chmod follow a link given by name, and the account may
# control where it leads.
if [ ! -L /var/lib/mochi ]; then
    chown mochi:mochi /var/lib/mochi
    chmod 0710 /var/lib/mochi
fi
if [ ! -L /var/cache/mochi ]; then
    chown mochi:mochi /var/cache/mochi
    chmod 0700 /var/cache/mochi
fi

# Earlier units granted the bind capability by writing it onto the binary; the
# unit now grants it to the process, so clear the file capability.
setcap -r /usr/sbin/mochi-server 2>/dev/null || true

systemctl daemon-reload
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
