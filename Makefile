# Makefile for Mochi
# Copyright © 2026 Mochisoft OÜ
# SPDX-License-Identifier: AGPL-3.0-only
# This file is part of Mochi, licensed under the GNU AGPL v3 with the
# Mochi Application Interface Exception - see license.txt and license-exception.md.

version = 2.0.26

# Matrix's Olm and Megolm in pure Go (mautrix-go's goolm), for every build,
# test and check: without the tag the library links the C libolm, which a
# build with cgo off cannot.
export GOFLAGS += -tags=goolm

# Release track. production is the public release: a two-part version such as
# 2.1, built for every platform and published to the stable apt suite.
# development is a build between two releases: a three-part version such as
# 2.0.1, built as .deb packages only and published to the development apt
# suite, which only servers that opt in carry. both is a production release
# also published to the development suite, so a server on the development
# track is not left behind; it is the default.
# `make release track=development`; `make deploy track=development`.
track ?= both
ifeq ($(track),production)
suite = stable
pool = main
release_build = deb rpm msi pkg docker
publish =
else ifeq ($(track),both)
suite = stable
pool = main
release_build = deb rpm msi pkg docker
publish =
else ifeq ($(track),development)
suite = development
pool = development
release_build = deb
publish = apt/
else
$(error track must be production, development or both, not "$(track)")
endif

# Generation time stamped into every published manifest, read once so the
# manifests of one publish step agree.
generated := $(shell date +%s)

# Build outputs land in ~/mochi/bin/ (one level up from core/), so source
# directories never collide with binary names.
bin = ../bin

# Parallel jobs for the release build phase. The independent packaging
# branches (deb / rpm / msi / pkg / docker) build concurrently; override with
# `make release JOBS=N`.
JOBS ?= $(shell nproc)

# Per-phase timing lines (`>>> ...`) are also appended here and printed as a
# consolidated summary at the end of `release`, so the breakdown survives the
# thousands of lines of build/buildx output that otherwise bury and truncate it.
# Inside the checkout, not /tmp: a fixed name in a world-writable directory
# can be a symlink someone else planted.
timing = local/release-timing.txt

# The release key that signs every versions.json, kept outside the checkout so
# that no build script run in the build sandbox, which binds the checkout, can
# read it. `make release key=<path>` names another.
key = $(HOME)/.config/mochi/update-signing.key

# Release staging root. Every package is built under one private directory
# made for this invocation, never under a fixed name in /tmp, where any local
# account could pre-create the name and plant files that dpkg-deb would pack
# and gpg would sign. `release` makes the root once and hands it to its
# sub-makes as STAGE; a package target run on its own makes its own. The root
# is made the first time a recipe expands it: the package rules are named
# deb-amd64, msi, pkg-arm64 and so on rather than by their output path, so no
# rule header expands it at parse time and a build that stages nothing makes
# no root.
ifdef STAGE
stage := $(STAGE)
else
stage = $(eval stage := $(shell mktemp -d /tmp/mochi-release.XXXXXX))$(stage)
endif

# Linux build paths
build_linux_amd64 = $(stage)/mochi-server_$(version)_linux_amd64
build_linux_arm64 = $(stage)/mochi-server_$(version)_linux_arm64
build_linux_armhf = $(stage)/mochi-server_$(version)_linux_armhf
deb_amd64 = $(build_linux_amd64).deb
deb_arm64 = $(build_linux_arm64).deb
deb_armhf = $(build_linux_armhf).deb
rpm_x86_64 = $(stage)/mochi-server-$(version)-1.x86_64.rpm
rpm_aarch64 = $(stage)/mochi-server-$(version)-1.aarch64.rpm
rpm_armv7hl = $(stage)/mochi-server-$(version)-1.armv7hl.rpm
# Per-arch rpmbuild trees so the three rpm targets can build concurrently
# under `make -j` without clobbering a shared _topdir.
rpmbuild_x86_64  = $(stage)/rpmbuild-x86_64
rpmbuild_aarch64 = $(stage)/rpmbuild-aarch64
rpmbuild_armv7hl = $(stage)/rpmbuild-armv7hl

# macOS build paths
build_darwin_amd64 = $(stage)/mochi-server_$(version)_darwin_amd64
build_darwin_arm64 = $(stage)/mochi-server_$(version)_darwin_arm64
pkg_amd64 = $(stage)/mochi-server_$(version)_darwin_amd64.pkg
pkg_arm64 = $(stage)/mochi-server_$(version)_darwin_arm64.pkg

# Windows build paths
build_windows = $(stage)/mochi-server_$(version)_windows_amd64
msi = $(build_windows).msi

# Build flags. build_platform tags the package binaries so update_manager polls
# the right packages.mochi-os.org/<path>/versions.json. $(bin)/mochi-server is
# the source build the dev instances run: it carries no platform, so it never
# polls and never announces a package it is not. -s -w drops the symbol table
# and DWARF instead of strip.
ldflags_local   = -s -w -X main.build_version=$(version)
ldflags_linux   = -s -w -X main.build_version=$(version) -X main.build_platform=linux
ldflags_windows = -s -w -X main.build_version=$(version) -X main.build_platform=windows
ldflags_macos   = -s -w -X main.build_version=$(version) -X main.build_platform=macos
ldflags_docker  = -s -w -X main.build_version=$(version) -X main.build_platform=docker
ldflags_mochictl = -s -w -X main.build_version=$(version)

# Source prerequisites for the Go build targets. go.mod / go.sum and this
# Makefile are listed so a dependency, toolchain or build-flag change rebuilds
# on an incremental `make`.
# Simply-expanded (:=) so the find runs once at parse time.
# Only paths made of plain characters are listed: make reads a ';' in an
# expanded list of prerequisites as the start of a recipe, so a file a build
# named `x;command;#.go` would have make run that command, outside the build
# sandbox; whitespace would split a name.
plain = ! -path '*[!A-Za-z0-9._/@+,$$~-]*'
go_sources_server   := $(shell LC_ALL=C find server -name '*.go' $(plain)) $(shell LC_ALL=C find common -name '*.go' $(plain)) go.mod go.sum Makefile
go_sources_mochictl := $(shell LC_ALL=C find mochictl -name '*.go' $(plain)) $(shell LC_ALL=C find common -name '*.go' $(plain)) go.mod go.sum Makefile

all: $(bin)/mochi-server $(bin)/mochictl

clean:
	rm -f $(bin)/mochi-server $(bin)/mochi-server.exe $(bin)/mochi-server-linux-amd64 $(bin)/mochi-server-linux-arm64 $(bin)/mochi-server-linux-arm $(bin)/mochi-server-darwin-amd64 $(bin)/mochi-server-darwin-arm64 $(bin)/mochi-server-docker-amd64 $(bin)/mochi-server-docker-arm64
	rm -f $(bin)/mochictl $(bin)/mochictl.exe $(bin)/mochictl-linux-arm64 $(bin)/mochictl-linux-arm $(bin)/mochictl-darwin-amd64 $(bin)/mochictl-darwin-arm64 $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	rm -rf build/docker/bin

# Order-only prerequisite: create $(bin) but don't trigger rebuilds when its
# mtime changes.
$(bin):
	mkdir -p $(bin)

# --------------------------------------------------------------------------
# Native Linux amd64 binaries. SQLite is pure-Go (ncruces/go-sqlite3 on wazero),
# so every target below is a plain GOOS/GOARCH build with CGO_ENABLED=0.
# --------------------------------------------------------------------------

$(bin)/mochi-server: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 go build -v -ldflags "$(ldflags_local)" -o $(bin)/mochi-server ./server

# Phony alias for the historical name.
mochi-server: $(bin)/mochi-server

# The amd64 package binary: the same build carrying the platform tag the deb
# and rpm need for update polling.
$(bin)/mochi-server-linux-amd64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -v -ldflags "$(ldflags_linux)" -o $(bin)/mochi-server-linux-amd64 ./server

mochi-server-linux-amd64: $(bin)/mochi-server-linux-amd64

$(bin)/mochictl: $(go_sources_mochictl) | $(bin)
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl ./mochictl

mochictl: $(bin)/mochictl

# Windows mochictl: the server's admin listener is supported on windows via a
# named pipe (LocalSystem/Administrators security descriptor).
$(bin)/mochictl.exe: $(go_sources_mochictl) | $(bin)
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl.exe ./mochictl

mochictl.exe: $(bin)/mochictl.exe

# macOS mochictl: the server's admin UDS listener is supported on darwin
# (LOCAL_PEERCRED peer auth), so ship mochictl in the .pkg too.
$(bin)/mochictl-darwin-amd64: $(go_sources_mochictl) | $(bin)
	GOOS=darwin GOARCH=amd64 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl-darwin-amd64 ./mochictl

mochictl-darwin-amd64: $(bin)/mochictl-darwin-amd64

$(bin)/mochictl-darwin-arm64: $(go_sources_mochictl) | $(bin)
	GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl-darwin-arm64 ./mochictl

mochictl-darwin-arm64: $(bin)/mochictl-darwin-arm64

# Man page: docs/mochictl.1.md -> $(bin)/mochictl.1 via pandoc.
# Requires: apt install pandoc
# raw_html is disabled so <placeholder> text renders literally instead of
# being dropped as an unknown HTML tag.
$(bin)/mochictl.1: docs/mochictl.1.md | $(bin)
	pandoc -s -f markdown-raw_html -t man docs/mochictl.1.md -o $(bin)/mochictl.1

mochictl.1: $(bin)/mochictl.1

# mochi-server(8) man page — same pandoc-to-roff flow, but section 8.
$(bin)/mochi-server.8: docs/mochi-server.8.md | $(bin)
	pandoc -s -f markdown-raw_html -t man docs/mochi-server.8.md -o $(bin)/mochi-server.8

mochi-server.8: $(bin)/mochi-server.8

# mochi.conf(5) — file-format reference for /etc/mochi/mochi.conf.
$(bin)/mochi.conf.5: docs/mochi.conf.5.md | $(bin)
	pandoc -s -f markdown-raw_html -t man docs/mochi.conf.5.md -o $(bin)/mochi.conf.5

mochi.conf.5: $(bin)/mochi.conf.5

# mochi(7) — high-level overview of the project: peers, entities, apps.
$(bin)/mochi.7: docs/mochi.7.md | $(bin)
	pandoc -s -f markdown-raw_html -t man docs/mochi.7.md -o $(bin)/mochi.7

mochi.7: $(bin)/mochi.7

# Install the four man pages for the invoking user. Deliberately not a
# prerequisite of anything: the package rules need only the roff files under
# $(bin), and a build must not write outside the tree.
man-install: $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	mkdir -p $(HOME)/.local/share/man/man1 $(HOME)/.local/share/man/man5 $(HOME)/.local/share/man/man7 $(HOME)/.local/share/man/man8
	cp $(bin)/mochictl.1 $(HOME)/.local/share/man/man1/
	cp $(bin)/mochi-server.8 $(HOME)/.local/share/man/man8/
	cp $(bin)/mochi.conf.5 $(HOME)/.local/share/man/man5/
	cp $(bin)/mochi.7 $(HOME)/.local/share/man/man7/

# --------------------------------------------------------------------------
# Linux ARM cross-compile binaries
# --------------------------------------------------------------------------

$(bin)/mochi-server-linux-arm64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -v -ldflags "$(ldflags_linux)" -o $(bin)/mochi-server-linux-arm64 ./server

mochi-server-linux-arm64: $(bin)/mochi-server-linux-arm64

$(bin)/mochi-server-linux-arm: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -v -ldflags "$(ldflags_linux)" -o $(bin)/mochi-server-linux-arm ./server

mochi-server-linux-arm: $(bin)/mochi-server-linux-arm

$(bin)/mochictl-linux-arm64: $(go_sources_mochictl) | $(bin)
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl-linux-arm64 ./mochictl

mochictl-linux-arm64: $(bin)/mochictl-linux-arm64

$(bin)/mochictl-linux-arm: $(go_sources_mochictl) | $(bin)
	GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=0 go build -v -ldflags "$(ldflags_mochictl)" -o $(bin)/mochictl-linux-arm ./mochictl

mochictl-linux-arm: $(bin)/mochictl-linux-arm

linux-amd64: $(bin)/mochi-server-linux-amd64

linux-arm64: $(bin)/mochi-server-linux-arm64

linux-arm: $(bin)/mochi-server-linux-arm

linux-arm-all: $(bin)/mochi-server-linux-arm64 $(bin)/mochi-server-linux-arm

# --------------------------------------------------------------------------
# .deb packages
# --------------------------------------------------------------------------

# AMD64 .deb package
deb-amd64: $(bin)/mochi-server-linux-amd64 $(bin)/mochictl $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	mkdir $(build_linux_amd64)
	mkdir -p $(build_linux_amd64)/usr/bin $(build_linux_amd64)/usr/sbin $(build_linux_amd64)/var/cache/mochi $(build_linux_amd64)/var/lib/mochi
	chmod 0755 $(build_linux_amd64) $(build_linux_amd64)/usr $(build_linux_amd64)/usr/bin $(build_linux_amd64)/usr/sbin $(build_linux_amd64)/var
	chmod 0750 $(build_linux_amd64)/var/cache/mochi $(build_linux_amd64)/var/lib/mochi
	cp -av build/deb/* $(build_linux_amd64)
	sed 's/_VERSION_/$(version)/' build/deb/DEBIAN/control > $(build_linux_amd64)/DEBIAN/control
	cp -av install/* $(build_linux_amd64)
	cp -av $(bin)/mochi-server-linux-amd64 $(build_linux_amd64)/usr/sbin/mochi-server
	cp -av $(bin)/mochictl $(build_linux_amd64)/usr/bin
	mkdir -p $(build_linux_amd64)/usr/share/man/man1 $(build_linux_amd64)/usr/share/man/man5 $(build_linux_amd64)/usr/share/man/man7 $(build_linux_amd64)/usr/share/man/man8
	cp $(bin)/mochictl.1     $(build_linux_amd64)/usr/share/man/man1/
	cp $(bin)/mochi.conf.5   $(build_linux_amd64)/usr/share/man/man5/
	cp $(bin)/mochi.7        $(build_linux_amd64)/usr/share/man/man7/
	cp $(bin)/mochi-server.8 $(build_linux_amd64)/usr/share/man/man8/
	dpkg-deb -Zxz -z9 --build --root-owner-group $(build_linux_amd64)
	rm -rf $(build_linux_amd64)
	ls -l $(deb_amd64)

# ARM64 .deb package
deb-arm64: $(bin)/mochi-server-linux-arm64 $(bin)/mochictl-linux-arm64 $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	mkdir $(build_linux_arm64)
	mkdir -p $(build_linux_arm64)/usr/bin $(build_linux_arm64)/usr/sbin $(build_linux_arm64)/var/cache/mochi $(build_linux_arm64)/var/lib/mochi
	chmod 0755 $(build_linux_arm64) $(build_linux_arm64)/usr $(build_linux_arm64)/usr/bin $(build_linux_arm64)/usr/sbin $(build_linux_arm64)/var
	chmod 0750 $(build_linux_arm64)/var/cache/mochi $(build_linux_arm64)/var/lib/mochi
	cp -av build/deb/* $(build_linux_arm64)
	sed -e 's/_VERSION_/$(version)/' -e 's/Architecture: amd64/Architecture: arm64/' build/deb/DEBIAN/control > $(build_linux_arm64)/DEBIAN/control
	cp -av install/* $(build_linux_arm64)
	cp -av $(bin)/mochi-server-linux-arm64 $(build_linux_arm64)/usr/sbin/mochi-server
	cp -av $(bin)/mochictl-linux-arm64 $(build_linux_arm64)/usr/bin/mochictl
	mkdir -p $(build_linux_arm64)/usr/share/man/man1 $(build_linux_arm64)/usr/share/man/man5 $(build_linux_arm64)/usr/share/man/man7 $(build_linux_arm64)/usr/share/man/man8
	cp $(bin)/mochictl.1     $(build_linux_arm64)/usr/share/man/man1/
	cp $(bin)/mochi.conf.5   $(build_linux_arm64)/usr/share/man/man5/
	cp $(bin)/mochi.7        $(build_linux_arm64)/usr/share/man/man7/
	cp $(bin)/mochi-server.8 $(build_linux_arm64)/usr/share/man/man8/
	dpkg-deb -Zxz -z9 --build --root-owner-group $(build_linux_arm64)
	rm -rf $(build_linux_arm64)
	ls -l $(deb_arm64)

# ARMHF .deb package
deb-armhf: $(bin)/mochi-server-linux-arm $(bin)/mochictl-linux-arm $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	mkdir $(build_linux_armhf)
	mkdir -p $(build_linux_armhf)/usr/bin $(build_linux_armhf)/usr/sbin $(build_linux_armhf)/var/cache/mochi $(build_linux_armhf)/var/lib/mochi
	chmod 0755 $(build_linux_armhf) $(build_linux_armhf)/usr $(build_linux_armhf)/usr/bin $(build_linux_armhf)/usr/sbin $(build_linux_armhf)/var
	chmod 0750 $(build_linux_armhf)/var/cache/mochi $(build_linux_armhf)/var/lib/mochi
	cp -av build/deb/* $(build_linux_armhf)
	sed -e 's/_VERSION_/$(version)/' -e 's/Architecture: amd64/Architecture: armhf/' build/deb/DEBIAN/control > $(build_linux_armhf)/DEBIAN/control
	cp -av install/* $(build_linux_armhf)
	cp -av $(bin)/mochi-server-linux-arm $(build_linux_armhf)/usr/sbin/mochi-server
	cp -av $(bin)/mochictl-linux-arm $(build_linux_armhf)/usr/bin/mochictl
	mkdir -p $(build_linux_armhf)/usr/share/man/man1 $(build_linux_armhf)/usr/share/man/man5 $(build_linux_armhf)/usr/share/man/man7 $(build_linux_armhf)/usr/share/man/man8
	cp $(bin)/mochictl.1     $(build_linux_armhf)/usr/share/man/man1/
	cp $(bin)/mochi.conf.5   $(build_linux_armhf)/usr/share/man/man5/
	cp $(bin)/mochi.7        $(build_linux_armhf)/usr/share/man/man7/
	cp $(bin)/mochi-server.8 $(build_linux_armhf)/usr/share/man/man8/
	dpkg-deb -Zxz -z9 --build --root-owner-group $(build_linux_armhf)
	rm -rf $(build_linux_armhf)
	ls -l $(deb_armhf)

deb: deb-amd64 deb-arm64 deb-armhf

# --------------------------------------------------------------------------
# .rpm packages
# --------------------------------------------------------------------------

# x86_64 .rpm package
# Requires: apt install rpm
rpm-x86_64: $(bin)/mochi-server-linux-amd64 $(bin)/mochictl $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	rm -rf $(rpmbuild_x86_64)
	mkdir -p $(rpmbuild_x86_64)/SOURCES $(rpmbuild_x86_64)/SPECS $(rpmbuild_x86_64)/BUILD $(rpmbuild_x86_64)/RPMS $(rpmbuild_x86_64)/SRPMS
	cp $(bin)/mochi-server-linux-amd64 $(rpmbuild_x86_64)/SOURCES/mochi-server
	cp $(bin)/mochictl $(rpmbuild_x86_64)/SOURCES/
	cp $(bin)/mochictl.1 $(rpmbuild_x86_64)/SOURCES/
	cp $(bin)/mochi-server.8 $(rpmbuild_x86_64)/SOURCES/
	cp $(bin)/mochi.conf.5 $(rpmbuild_x86_64)/SOURCES/
	cp $(bin)/mochi.7 $(rpmbuild_x86_64)/SOURCES/
	cp install/usr/share/bash-completion/completions/mochictl $(rpmbuild_x86_64)/SOURCES/mochictl.bash
	cp install/usr/share/zsh/site-functions/_mochictl $(rpmbuild_x86_64)/SOURCES/_mochictl
	cp install/etc/mochi/mochi.conf $(rpmbuild_x86_64)/SOURCES/
	cp install/usr/lib/systemd/system/mochi-server.service $(rpmbuild_x86_64)/SOURCES/
	rpmbuild -bb --define "_topdir $(rpmbuild_x86_64)" --define "_version $(version)" --target x86_64 build/rpm/mochi-server.spec
	cp $(rpmbuild_x86_64)/RPMS/x86_64/mochi-server-$(version)-1.x86_64.rpm $(rpm_x86_64)
	rm -rf $(rpmbuild_x86_64)
	ls -l $(rpm_x86_64)

# aarch64 .rpm package
rpm-aarch64: $(bin)/mochi-server-linux-arm64 $(bin)/mochictl-linux-arm64 $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	rm -rf $(rpmbuild_aarch64)
	mkdir -p $(rpmbuild_aarch64)/SOURCES $(rpmbuild_aarch64)/SPECS $(rpmbuild_aarch64)/BUILD $(rpmbuild_aarch64)/RPMS $(rpmbuild_aarch64)/SRPMS
	cp $(bin)/mochi-server-linux-arm64 $(rpmbuild_aarch64)/SOURCES/mochi-server
	cp $(bin)/mochictl-linux-arm64 $(rpmbuild_aarch64)/SOURCES/mochictl
	cp $(bin)/mochictl.1 $(rpmbuild_aarch64)/SOURCES/
	cp $(bin)/mochi-server.8 $(rpmbuild_aarch64)/SOURCES/
	cp $(bin)/mochi.conf.5 $(rpmbuild_aarch64)/SOURCES/
	cp $(bin)/mochi.7 $(rpmbuild_aarch64)/SOURCES/
	cp install/usr/share/bash-completion/completions/mochictl $(rpmbuild_aarch64)/SOURCES/mochictl.bash
	cp install/usr/share/zsh/site-functions/_mochictl $(rpmbuild_aarch64)/SOURCES/_mochictl
	cp install/etc/mochi/mochi.conf $(rpmbuild_aarch64)/SOURCES/
	cp install/usr/lib/systemd/system/mochi-server.service $(rpmbuild_aarch64)/SOURCES/
	rpmbuild -bb --define "_topdir $(rpmbuild_aarch64)" --define "_version $(version)" --target aarch64 build/rpm/mochi-server.spec
	cp $(rpmbuild_aarch64)/RPMS/aarch64/mochi-server-$(version)-1.aarch64.rpm $(rpm_aarch64)
	rm -rf $(rpmbuild_aarch64)
	ls -l $(rpm_aarch64)

# armv7hl .rpm package
rpm-armv7hl: $(bin)/mochi-server-linux-arm $(bin)/mochictl-linux-arm $(bin)/mochictl.1 $(bin)/mochi-server.8 $(bin)/mochi.conf.5 $(bin)/mochi.7
	rm -rf $(rpmbuild_armv7hl)
	mkdir -p $(rpmbuild_armv7hl)/SOURCES $(rpmbuild_armv7hl)/SPECS $(rpmbuild_armv7hl)/BUILD $(rpmbuild_armv7hl)/RPMS $(rpmbuild_armv7hl)/SRPMS
	cp $(bin)/mochi-server-linux-arm $(rpmbuild_armv7hl)/SOURCES/mochi-server
	cp $(bin)/mochictl-linux-arm $(rpmbuild_armv7hl)/SOURCES/mochictl
	cp $(bin)/mochictl.1 $(rpmbuild_armv7hl)/SOURCES/
	cp $(bin)/mochi-server.8 $(rpmbuild_armv7hl)/SOURCES/
	cp $(bin)/mochi.conf.5 $(rpmbuild_armv7hl)/SOURCES/
	cp $(bin)/mochi.7 $(rpmbuild_armv7hl)/SOURCES/
	cp install/usr/share/bash-completion/completions/mochictl $(rpmbuild_armv7hl)/SOURCES/mochictl.bash
	cp install/usr/share/zsh/site-functions/_mochictl $(rpmbuild_armv7hl)/SOURCES/_mochictl
	cp install/etc/mochi/mochi.conf $(rpmbuild_armv7hl)/SOURCES/
	cp install/usr/lib/systemd/system/mochi-server.service $(rpmbuild_armv7hl)/SOURCES/
	rpmbuild -bb --define "_topdir $(rpmbuild_armv7hl)" --define "_version $(version)" --target armv7hl build/rpm/mochi-server.spec
	cp $(rpmbuild_armv7hl)/RPMS/armv7hl/mochi-server-$(version)-1.armv7hl.rpm $(rpm_armv7hl)
	rm -rf $(rpmbuild_armv7hl)
	ls -l $(rpm_armv7hl)

rpm: rpm-x86_64 rpm-aarch64 rpm-armv7hl

# --------------------------------------------------------------------------
# Windows
# --------------------------------------------------------------------------

# Windows executable (cross-compile from Linux)
$(bin)/mochi-server.exe: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -v -ldflags "$(ldflags_windows)" -o $(bin)/mochi-server.exe ./server

mochi-server.exe: $(bin)/mochi-server.exe

# Windows MSI installer (requires wixl from msitools package on Linux, or WiX on Windows)
# FileVersion is the release version in the four parts Windows Installer
# compares an executable's by: build/msi/mochi.wxs states it for each one.
msi: $(bin)/mochi-server.exe $(bin)/mochictl.exe
	mkdir $(build_windows)
	cp $(bin)/mochi-server.exe $(build_windows)/
	cp $(bin)/mochictl.exe $(build_windows)/
	cp build/msi/mochi.conf $(build_windows)/
	wixl -v --ext ui -a x64 -D Version=$(version) -D FileVersion=$(shell printf '%s.0.0.0' '$(version)' | cut -d. -f1-4) -D SourceDir=$(build_windows) -o $(msi) build/msi/mochi.wxs
	rm -rf $(build_windows)
	ls -l $(msi)

windows: $(bin)/mochi-server.exe

# --------------------------------------------------------------------------
# macOS
# --------------------------------------------------------------------------

$(bin)/mochi-server-darwin-amd64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build -v -ldflags "$(ldflags_macos)" -o $(bin)/mochi-server-darwin-amd64 ./server

mochi-server-darwin-amd64: $(bin)/mochi-server-darwin-amd64

$(bin)/mochi-server-darwin-arm64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -v -ldflags "$(ldflags_macos)" -o $(bin)/mochi-server-darwin-arm64 ./server

mochi-server-darwin-arm64: $(bin)/mochi-server-darwin-arm64

# macOS .pkg installers
# Requires: bomutils (/opt/bomutils), xar
pkg-amd64: $(bin)/mochi-server-darwin-amd64 $(bin)/mochictl-darwin-amd64
	PATH="/opt/bomutils/bin:$$PATH" ./build/scripts/build-pkg build/pkg $(version) amd64 $(pkg_amd64) $(bin)/mochi-server-darwin-amd64 $(bin)/mochictl-darwin-amd64

pkg-arm64: $(bin)/mochi-server-darwin-arm64 $(bin)/mochictl-darwin-arm64
	PATH="/opt/bomutils/bin:$$PATH" ./build/scripts/build-pkg build/pkg $(version) arm64 $(pkg_arm64) $(bin)/mochi-server-darwin-arm64 $(bin)/mochictl-darwin-arm64

pkg: pkg-amd64 pkg-arm64

macos: $(bin)/mochi-server-darwin-amd64 $(bin)/mochi-server-darwin-arm64

# --------------------------------------------------------------------------
# Docker
# --------------------------------------------------------------------------

docker_image = ghcr.io/mochi-os/mochi-server
docker_minor = $(word 1,$(subst ., ,$(version))).$(word 2,$(subst ., ,$(version)))

# Docker-tagged server binaries: the linux builds with -X
# main.build_platform=docker, so a containerised server polls the docker
# versions.json. mochictl carries no platform tag, so the linux binaries are
# reused as-is.
$(bin)/mochi-server-docker-amd64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -v -ldflags "$(ldflags_docker)" -o $(bin)/mochi-server-docker-amd64 ./server

$(bin)/mochi-server-docker-arm64: $(go_sources_server) | $(bin)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -v -ldflags "$(ldflags_docker)" -o $(bin)/mochi-server-docker-arm64 ./server

# Stage the pre-built static binaries into the Docker build context, named by
# GOARCH so the Dockerfile COPYs the right one per TARGETARCH. Reusing the
# host's warm Go cache here replaces two full in-container compiles per build.
docker-stage: $(bin)/mochi-server-docker-amd64 $(bin)/mochi-server-docker-arm64 $(bin)/mochictl $(bin)/mochictl-linux-arm64
	rm -rf build/docker/bin
	mkdir -p build/docker/bin
	cp $(bin)/mochi-server-docker-amd64 build/docker/bin/mochi-server-amd64
	cp $(bin)/mochi-server-docker-arm64 build/docker/bin/mochi-server-arm64
	cp $(bin)/mochictl                  build/docker/bin/mochictl-amd64
	cp $(bin)/mochictl-linux-arm64      build/docker/bin/mochictl-arm64

# Build for the host arch only — fast iteration during development. Tags as
# :dev so it can't be confused with a real release.
docker-local: docker-stage
	docker build -t $(docker_image):dev .

# Scanner versions, in one place: the scan targets below use them, and the
# Security workflow runs those targets rather than its own commands, so a CI
# scan and a local one cannot differ. The Trivy image is pinned by digest as
# well as version, so a replaced tag cannot change what runs. Bump them here.
govulncheck = golang.org/x/vuln/cmd/govulncheck@v1.8.0
trivy = aquasec/trivy:0.70.0@sha256:be1190afcb28352bfddc4ddeb71470835d16462af68d310f9f4bca710961a41e

# Reachability-aware vulnerability scan: builds the call graph, so a finding
# here is a real exposure. The govulncheck job in .github/workflows/security.yml
# runs this target.
vulnerability-scan:
	go run $(govulncheck) ./...

# Advisory scan of the module graph. Complements vulnerability-scan: no
# reachability analysis, but it sees every module and catches advisories the
# Go vulnerability database has not picked up. Mirrors the dependencies job
# in .github/workflows/security.yml. The vendored gomatrixserverlib's own
# go.mod states its minimum versions, not what core builds with, which core's
# go.mod decides; it is skipped. So is .review, where review worktrees of
# older commits keep the go.mod they were checked out with.
dependency-scan:
	docker run --rm -v $(CURDIR):/src:ro \
	    -v $(HOME)/.cache/trivy:/root/.cache/trivy \
	    -v $(CURDIR)/.trivyignore:/.trivyignore:ro \
	    $(trivy) fs \
	    --scanners vuln --severity HIGH,CRITICAL \
	    --exit-code 1 --no-progress --timeout 10m \
	    --skip-dirs /src/third_party \
	    --skip-dirs /src/.review \
	    --ignorefile /.trivyignore /src

# Report whether the base image tag has moved past the digest the Dockerfile
# pins. Run when cutting a release; if it differs, bump the digest deliberately.
base-digest:
	@ref=$$(sed -n 's/^FROM \([^ ]*\).*/\1/p' Dockerfile | head -1); \
	image=$${ref%%@*}; pinned=$${ref#*@}; repo=$${image%%:*}; tag=$${image##*:}; \
	path=$${repo#gcr.io/}; \
	current=$$(curl -sI -H "Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json" \
	    "https://gcr.io/v2/$$path/manifests/$$tag" | tr -d '\r' | awk 'tolower($$1)=="docker-content-digest:"{print $$2}'); \
	if [ -z "$$current" ]; then echo "base-digest: could not reach the registry"; exit 1; fi; \
	if [ "$$pinned" = "$$current" ]; then echo "base-digest: $$image is current ($$current)"; \
	else echo "base-digest: $$image has MOVED"; echo "  pinned:  $$pinned"; echo "  current: $$current"; fi

# Trivy against the locally-built image; fails on any HIGH or CRITICAL. A manual
# pre-release check, deliberately not wired into `make release` - Trivy flags
# transitive deps that do not affect us. First run downloads a ~50 MB database.
# The image is saved to a file and scanned from it: mounting the Docker socket
# instead would hand the scanner root on this machine, which runs this nightly
# and holds the release keys.
docker-scan: docker-local
	@scan=$$(mktemp -d); trap 'rm -rf "$$scan"' EXIT; \
	docker save -o "$$scan/image.tar" $(docker_image):dev && \
	docker run --rm \
	    -v "$$scan":/scan:ro \
	    -v $(HOME)/.cache/trivy:/root/.cache/trivy \
	    -v $(CURDIR)/.trivyignore:/.trivyignore:ro \
	    $(trivy) image --input /scan/image.tar \
	    --severity HIGH,CRITICAL --exit-code 1 --no-progress \
	    --timeout 15m \
	    --ignorefile /.trivyignore

# Multi-arch build + push to GHCR under the release's own tags, X.Y.Z and X.Y
# (one tag for a two-part production version). Nothing follows those until the
# release is published, so a build pushes no other tag: latest and production,
# which users pull, move in release-publish-docker once the publish has
# finished. Requires a multi-arch buildx builder and docker login ghcr.io with a
# PAT scoped to write:packages.
docker: docker-stage
	@t=$$(date +%s); docker buildx build \
	    --platform linux/amd64,linux/arm64 \
	    --sbom=false --provenance=false \
	    --tag $(docker_image):$(version) \
	    --tag $(docker_image):$(docker_minor) \
	    --push \
	    . && echo ">>> docker build+push: $$(($$(date +%s)-t))s" | tee -a $(timing)
	@# The containerd image store keeps a local copy of every pushed image, one
	@# per release, and nothing here runs it: GHCR holds the release.
	@-docker image rm $(sort $(addprefix $(docker_image):,$(version) $(docker_minor))) > /dev/null

# Point latest and production at the image the build pushed, in the registry
# and without rebuilding it. The last step of a published production release,
# so a release that fails or is never published moves neither tag.
release-publish-docker:
	@t=$$(date +%s); docker buildx imagetools create \
	    --tag $(docker_image):latest \
	    --tag $(docker_image):production \
	    $(docker_image):$(version) && echo ">>> docker tags latest, production -> $(version): $$(($$(date +%s)-t))s" | tee -a $(timing)

# Reclaim disk from repeated image builds: release tags an interrupted `docker`
# target left behind (GHCR holds those), dangling :dev images and the build
# cache of both builders. daemon.json caps the default builder at 5GB but does
# not govern the buildx one. :dev is kept for docker-local and docker-scan.
docker-clean:
	-docker image ls $(docker_image) --format '{{.Tag}}' | grep -vxE 'dev|<none>' | sed 's|^|$(docker_image):|' | xargs -r docker image rm
	docker image prune -f
	docker builder prune -af
	-docker buildx prune -af

# --------------------------------------------------------------------------
# Release
# --------------------------------------------------------------------------

# `release` runs a parallel build phase then a serial publish phase, each as its
# own sub-make so -j applies only to the parallel-safe build. Each phase prints
# its wall-clock as `>>> phase ...: Ns`. An EXIT trap fires release-clean
# whether the run finishes or fails, and it also runs up front to clear earlier
# strays. It does not run `clean`: the version lives in this Makefile, which
# every binary depends on, so a bump rebuilds them anyway - and `clean` deleted
# the development mochi-server and mochictl the dev instances and deploy.sh
# run from $(bin), leaving `systemctl --user restart mochi1` with nothing to
# start.
release:
	@$(MAKE) --no-print-directory release-check
	@$(MAKE) --no-print-directory release-publish-check
	@$(MAKE) --no-print-directory release-publish-prune early=1
	@: > $(timing)
	@$(MAKE) --no-print-directory release-tree
	@trap '$(MAKE) release-clean' EXIT; \
	t=$$(date +%s); $(MAKE) release-clean STAGE=$(stage) || exit 1; echo ">>> phase clean: $$(($$(date +%s)-t))s" | tee -a $(timing); \
	t=$$(date +%s); $(MAKE) -j$(JOBS) release-build STAGE=$(stage) || exit 1; echo ">>> phase build (incl docker push): $$(($$(date +%s)-t))s" | tee -a $(timing); \
	t=$$(date +%s); $(MAKE) release-publish STAGE=$(stage) || exit 1; echo ">>> phase publish (reindex + rsync): $$(($$(date +%s)-t))s" | tee -a $(timing); \
	echo; echo "=== release $(version) timing summary ==="; cat $(timing)

# Record what the release is built from: `make release` builds the WORKING TREE,
# so uncommitted changes ship. `git stash create` names that tree as a real
# commit object; it is unreferenced, so it is pinned under
# refs/releases/<version> or the next gc reclaims it. Empty output means the
# tree is clean at HEAD. Also warns about modified files other than the version
# bump, which would ship undescribed.
release-tree:
	@head=$$(git rev-parse --short=12 HEAD 2>/dev/null) || { echo ">>> tree: not a git checkout" | tee -a $(timing); exit 0; }; \
	tree=$$(git stash create 2>/dev/null); \
	if [ -z "$$tree" ]; then \
	    git update-ref refs/releases/$(version) HEAD; \
	    echo ">>> tree: clean at $$head (refs/releases/$(version))" | tee -a $(timing); \
	else \
	    git update-ref refs/releases/$(version) $$tree; \
	    echo ">>> tree: dirty, built from $$(git rev-parse --short=12 $$tree) (HEAD $$head; git show refs/releases/$(version) for what shipped)" | tee -a $(timing); \
	fi; \
	foreign=$$(git status --porcelain --untracked-files=no | grep -v '^.M Makefile$$' | grep -v '^M. Makefile$$' | grep -v '^MM Makefile$$'); \
	if [ -n "$$foreign" ]; then \
	    echo ">>> WARNING: uncommitted changes beyond the version bump will ship with no commit describing them:" | tee -a $(timing); \
	    echo "$$foreign" | sed 's/^/>>>     /' | tee -a $(timing); \
	fi

# Remove every release staging root except the one named by STAGE, which the
# running release is about to use; the exit trap calls this with STAGE unset,
# so the current root goes too. The fixed names are what earlier releases left
# behind. $(timing) is kept: the post-release report reads it after this runs.
release-clean:
	-for root in /tmp/mochi-release.*; do [ "$$root" = "$(STAGE)" ] || rm -rf "$$root"; done
	-rm -rf /tmp/mochi-server_* /tmp/mochi-server-*.rpm /tmp/mochi-rpmbuild-*

# A production release is two-part (2.1) and a development build three-part
# (2.0.1), so a build cannot be published to the wrong track by its number.
release-check:
	@case "$(track)" in \
	production|both) echo "$(version)" | grep -qE '^[0-9]+\.[0-9]+$$' || { echo ">>> a production release is two-part, such as 2.1; $(version) is a development build" >&2; exit 1; };; \
	development) echo "$(version)" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$$' || { echo ">>> a development build is three-part, such as 2.0.1; $(version) is a production release" >&2; exit 1; };; \
	esac

# Parallel-safe: each rpm target has its own _topdir, each deb its own staging
# dir, pkg uses mktemp, and docker stages pre-built binaries, so -j has no
# shared-state races. A development build packages .deb only.
release-build: $(release_build)

# Publish on the release track: the shared trees checked against the server,
# the apt suites, then, for a production release, every other platform, then
# the signatures and the upload, and last, for a production release, the
# docker tags users pull.
release-publish: release-publish-check release-publish-apt $(if $(filter production both,$(track)),release-publish-platforms) release-publish-sign release-publish-rsync $(if $(filter production both,$(track)),release-publish-docker)

# The package server's tree. A variable so the tests can point the check below
# at a local directory.
remote = root@yuzu.mochi-os.org:/srv/packages

# The trees the upload carries that this release does not write all of: the
# apt pool and the rpm packages, which a world release also writes into, beside
# core's installers, and world's manifest. A development release uploads the apt
# tree alone and writes only its own suite there, with the manifest, the client
# files and the key every release rewrites, so the whole tree is compared but
# for those; a production release that is not also
# published to the development suite uploads that suite without writing it.
# android/ is not among them: the Android release publishes it, and the upload
# leaves it out.
shared = $(if $(publish),apt,apt/pool/main rpm/Packages windows macos world$(if $(filter production,$(track)), apt/pool/development apt/dists/development))

# The upload sends the tree whole and prunes with --delete-after, the apt
# reindex scans all of apt/pool/main and the rpm reindex signs every rpm in
# rpm/Packages the release key has not signed yet (rpmsign --addsign leaves one
# it already signed byte for byte as it was), so whatever else the shared trees
# hold goes out with core's packages. Before either runs, every file there that this release does not
# write must match the server: a world release, or a core release on another
# track, that stopped after writing its packages and index here would otherwise
# be published by this one, signed, and a tree missing world's files would
# prune them from the server. The dry run lists what an
# upload with --delete would change there, directories aside, judging files by
# their content: a server tree that lost its times is not a changed one. A
# refusal listing only files the server lacks is worded apart, since bringing
# this tree back to an emptied server's copy would empty it too. `release`
# runs it before the build as well, so a refusal comes before the docker image
# is pushed. world's Makefile has the same check with the roles reversed. What
# the upload would delete outside these trees is judged just before it, by
# release-publish-prune.
release-publish-check:
	@refused=; drift=; for tree in $(shared); do \
	    case $$tree in \
	    apt) set -- --exclude=/pool/development/ --exclude=/dists/development/ --exclude=/versions.json --exclude=/versions.json.sig \
	        --exclude=/mochi.list --exclude=/mochi.sources --exclude=/mochi.gpg;; \
	    apt/pool/main) set -- --exclude='mochi-server_*.deb';; \
	    rpm/Packages) set -- --exclude='mochi-server-*.rpm';; \
	    windows) set -- --exclude='mochi-server-*.msi' --exclude=mochi-server.msi --exclude=versions.json --exclude=versions.json.sig;; \
	    macos) set -- --exclude='mochi-server-*.pkg' --exclude=versions.json --exclude=versions.json.sig;; \
	    *) set --;; \
	    esac; \
	    listing=$$(rsync -n -ii -rl -c --delete "$$@" ../packages/$$tree/ $(remote)/$$tree/) || { echo ">>> could not compare ../packages/$$tree/ with $(remote)/$$tree/" >&2; exit 1; }; \
	    changed=$$(printf '%s\n' "$$listing" | grep -E '^(\*deleting|.[^d])' | grep -vE '^\.[fL] {9} '); \
	    if [ -n "$$changed" ]; then \
	        echo ">>> refusing to publish: files in ../packages/$$tree/ that this release does not write differ from $(remote)/$$tree/:" >&2; \
	        printf '%s\n' "$$changed" | sed 's/^/>>>     /' >&2; \
	        refused=1; \
	        if printf '%s\n' "$$listing" | grep -qE '^(\*deleting|.[fL][^+])'; then drift=1; \
	        else echo ">>>     the server holds none of the files compared here: bringing this tree back to its copy would empty this one" >&2; fi; \
	    fi; \
	done; \
	[ -z "$$refused" ] || [ -n "$$drift" ] || { echo ">>> finish the release they belong to, or, if the server's tree was lost, restore it from this one, then release core" >&2; exit 1; }; \
	[ -z "$$refused" ] || { echo ">>> finish the release they belong to, or bring this tree back to the server's copy, then release core" >&2; exit 1; }

release-publish-apt:
	# Not tagged here. This runs before the version bump is committed, so the
	# tag landed on whatever HEAD happened to be - the commit declaring the
	# PREVIOUS version - and -f meant a rebuild silently moved an existing tag.
	# claude/scripts/commit.sh tags the commit that records the version.
	$(MAKE) --no-print-directory release-publish-suite suite=$(suite) pool=$(pool)
ifeq ($(track),both)
	$(MAKE) --no-print-directory release-publish-suite suite=development pool=development
endif
	./build/scripts/apt-manifest ../packages/apt/versions.json $(generated) $(track) $(version)
	# Client-side files and the binary keyring from source, like mochi.repo
	# below: a tree wipe or a key rotation would otherwise leave the apt channel
	# stale with nothing to diff.
	cp build/apt/mochi.list build/apt/mochi.sources ../packages/apt/
	gpg --export `cat local/gpg.txt | tr -d '\n'` > ../packages/apt/mochi.gpg

# One apt suite: its pool holds this release's packages, and its Release base
# is written from source so a tree wipe cannot leave a suite without one.
release-publish-suite:
	mkdir -p ../packages/apt/pool/$(pool) ../packages/apt/dists/$(suite)/main/binary-amd64 ../packages/apt/dists/$(suite)/main/binary-arm64 ../packages/apt/dists/$(suite)/main/binary-armhf
	rm -f ../packages/apt/pool/$(pool)/mochi-server_*.deb
	cp $(deb_amd64) $(deb_arm64) $(deb_armhf) ../packages/apt/pool/$(pool)
	printf 'Origin: Mochi repository\nLabel: Mochi\nSuite: %s\nCodename: %s\nVersion: 1.0\nArchitectures: amd64 arm64 armhf\nComponents: main\nDescription: Mochi software repository\n' '$(suite)' '$(suite)' > ../packages/apt/dists/$(suite)/Release.base
	@t=$$(date +%s); ./build/scripts/apt-repository-update ../packages/apt `cat local/gpg.txt | tr -d '\n'` $(suite) $(pool) && echo ">>> apt reindex $(suite) (scan + gpg sign): $$(($$(date +%s)-t))s" | tee -a $(timing)

release-publish-platforms:
	rm -f ../packages/rpm/Packages/mochi-server-*.rpm
	cp $(rpm_x86_64) $(rpm_aarch64) $(rpm_armv7hl) ../packages/rpm/Packages
	# Publish the repo definition from source, not from the untracked packages
	# tree. It carries gpgcheck=1 / repo_gpgcheck=1 / gpgkey, and a tree wipe
	# reverting those turns verification off with no error and no diff.
	cp build/rpm/mochi.repo ../packages/rpm/mochi.repo
	@t=$$(date +%s); ./build/scripts/rpm-repository-update ../packages/rpm `cat local/gpg.txt | tr -d '\n'` && echo ">>> rpm reindex (createrepo): $$(($$(date +%s)-t))s" | tee -a $(timing)
	echo '{"generated": $(generated), "platform": "rpm", "tracks": {"production": "$(version)"}}' > ../packages/rpm/versions.json
	# Two names: a stable one for humans and a version-stamped one the self-updater
	# fetches, since this rsync is not atomic and the stable path is overwritten in
	# place. The stable name is a relative symlink to the stamped file in the same
	# directory - a.write.file opens through os.Root and refuses a link that leaves
	# the served directory. See the passes of the rsync below.
	rm -f ../packages/windows/mochi-server-*.msi
	gpg --armor --export `cat local/gpg.txt | tr -d '\n'` > ../packages/mochi.asc
	cp $(msi) ../packages/windows/mochi-server-$(version).msi
	ln -sfn mochi-server-$(version).msi ../packages/windows/mochi-server.msi
	@sha=`sha256sum $(msi) | cut -d' ' -f1`; size=`wc -c < $(msi) | tr -d ' '`; \
	  printf '{"generated": %s, "platform": "windows", "tracks": {"production": "%s"}, "releases": {"%s": {"file": "mochi-server-%s.msi", "size": %s, "sha256": "%s"}}}\n' \
	  '$(generated)' '$(version)' '$(version)' '$(version)' "$$size" "$$sha" > ../packages/windows/versions.json
	cp $(pkg_amd64) ../packages/macos/mochi-server-amd64.pkg
	cp $(pkg_arm64) ../packages/macos/mochi-server-arm64.pkg
	# Each package's size and digest, as the Windows manifest gives the
	# installer's: keyed by version and architecture, a version having a
	# package for each.
	@releases=; for architecture in amd64 arm64; do \
	    file=mochi-server-$$architecture.pkg; \
	    size=$$(stat -c %s ../packages/macos/$$file) && sha=$$(sha256sum ../packages/macos/$$file) || exit 1; \
	    releases="$$releases$${releases:+, }\"$(version)-$$architecture\": {\"file\": \"$$file\", \"size\": $$size, \"sha256\": \"$${sha%% *}\"}"; \
	done; \
	printf '{"generated": %s, "platform": "macos", "tracks": {"production": "%s"}, "releases": {%s}}\n' \
	    '$(generated)' '$(version)' "$$releases" > ../packages/macos/versions.json
	mkdir -p ../packages/docker
	echo '{"generated": $(generated), "platform": "docker", "tracks": {"production": "$(version)"}}' > ../packages/docker/versions.json
	# Checksums of every installer and package this release publishes, signed
	# with the release key mochi.asc publishes, beside them: the installers
	# carry no signature of their own (Authenticode, Developer ID) until the
	# certificates are bought. Written after the rpm reindex, which signs the
	# rpms and so changes their bytes.
	cd ../packages && sha256sum windows/mochi-server-$(version).msi macos/mochi-server-amd64.pkg macos/mochi-server-arm64.pkg \
	    $(addprefix rpm/Packages/,$(notdir $(rpm_x86_64) $(rpm_aarch64) $(rpm_armv7hl))) \
	    $(addprefix apt/pool/$(pool)/,$(notdir $(deb_amd64) $(deb_arm64) $(deb_armhf))) > SHA256SUMS
	gpg --batch --yes --armor --detach-sign --local-user `cat local/gpg.txt | tr -d '\n'` -o ../packages/SHA256SUMS.asc ../packages/SHA256SUMS

release-publish-sign:
	# Sign every versions.json with the release key: the server verifies this
	# detached ed25519 signature against a pinned public key before trusting the
	# manifest. Done after every manifest is written and before the rsync, so
	# none is ever published unsigned; the script checks each signature against
	# that pinned key before it replaces the old one. The Android manifest is not
	# core's: the Android release signs it through this script.
	./build/scripts/sign-manifest $(key) $(foreach platform,apt rpm windows macos docker,../packages/$(platform)/versions.json)

# Publish to yuzu by name, not the packages.mochi-os.org alias, so the target
# is deterministic. rsync creates the stable-name symlinks in its generator
# pass, before the version-stamped files they point at arrive, so a single pass
# leaves every download URL broken for the whole upload. Pass one deletes
# nothing, so the previous build keeps the links resolving; the last pass
# repoints them and prunes with --delete-after. The apt index waits for pass one
# to finish: rsync sends in sorted order, dists/ before pool/, so in one pass
# every suite's index named packages still on their way, and an install during
# the upload fetched files that were not there. Inside a suite it sorts
# InRelease and Release ahead of main/, so pass two sends the Packages files
# alone and the signed index that hashes them goes up last. A development
# publish uploads the apt tree alone, the only part it changed.
# release-publish-check has already refused a shared tree whose files other
# than core's differ from the server's. android/ is the Android release's to
# publish and prune, so no pass carries it, and an excluded directory is safe
# from --delete-after.
index = $(if $(publish),/dists/,/apt/dists/)
release-publish-rsync:
	@$(MAKE) --no-print-directory release-publish-prune
	@t0=$$(date +%s); \
	rsync -av --exclude=/windows/mochi-server.msi --exclude=/android/ --exclude=$(index) \
	    ../packages/$(publish) $(remote)/$(publish) || exit 1; \
	rsync -av --exclude=InRelease --exclude=Release ../packages/apt/dists/ $(remote)/apt/dists/ || exit 1; \
	rsync -av --delete-after --exclude=/android/ ../packages/$(publish) $(remote)/$(publish) || exit 1; \
	echo ">>> rsync local->yuzu: $$(($$(date +%s)-t0))s" | tee -a $(timing)

# What the upload's last pass would delete from the server, judged first thing
# in release-publish-rsync, when every step has written its files and the tree
# is the one it sends; the passes before it only add files. The release means
# to delete only what it replaced (replaced, below): its own superseded
# packages in the pools it writes and its superseded installer, and the rpm
# metadata createrepo writes under new names. Anything else there, at any
# depth, is another product's or another release's, and refuses the upload:
# a link here over a directory there counts, since the last pass replaces it.
# android/ is the Android release's, and no pass carries it. `release` runs it
# before the build as well, with early=1, so a refusal comes before the docker
# image is pushed and the tree rewritten; the tree then may not yet hold what
# the release writes (written, below), which the upload would not delete.
replaced = $(if $(publish),/pool/development/mochi-server_*.deb,/apt/pool/main/mochi-server_*.deb \
    $(if $(filter both,$(track)),/apt/pool/development/mochi-server_*.deb) /rpm/Packages/mochi-server-*.rpm \
    /windows/mochi-server-*.msi /rpm/repodata/)
# Each names a file, never a directory: a directory excluded whole would let
# a stray file the server holds in it pass the early run, and be refused only
# by the late one, after the image is pushed. indexed is what an apt suite's
# reindex (release-publish-suite) writes under its dists/<suite>/.
indexed = Release.base Release InRelease $(foreach architecture,amd64 arm64 armhf,main/binary-$(architecture)/Packages main/binary-$(architecture)/Packages.gz)
written = $(if $(publish),$(addprefix /dists/development/,$(indexed)) /versions.json /versions.json.sig /mochi.list /mochi.sources /mochi.gpg,/mochi.asc /SHA256SUMS /SHA256SUMS.asc \
    /docker/versions.json /docker/versions.json.sig $(foreach platform,apt rpm windows macos,/$(platform)/versions.json /$(platform)/versions.json.sig) \
    $(addprefix /apt/dists/stable/,$(indexed)) $(if $(filter both,$(track)),$(addprefix /apt/dists/development/,$(indexed))) \
    /apt/mochi.list /apt/mochi.sources /apt/mochi.gpg /rpm/mochi.repo /windows/mochi-server.msi \
    /macos/mochi-server-amd64.pkg /macos/mochi-server-arm64.pkg)
# The directories the release's index and manifests go into, made here before
# the comparison: rsync lists a nested directory this tree lacks as a deletion,
# even when everything the server holds in it is excluded, so a wiped suite
# would refuse a release that only rewrites it.
suites = $(if $(publish),development,stable $(if $(filter both,$(track)),development))
prepared = $(if $(publish),,docker) $(foreach suite,$(suites),$(foreach architecture,amd64 arm64 armhf,apt/dists/$(suite)/main/binary-$(architecture)))
release-publish-prune:
	@mkdir -p $(addprefix ../packages/,$(prepared))
	@listing=$$(rsync -n -ii -rl --delete --exclude=/android/ $(foreach pattern,$(replaced) $(if $(early),$(written)),--exclude='$(pattern)') \
	    ../packages/$(publish) $(remote)/$(publish)) || { echo ">>> could not compare ../packages/$(publish) with $(remote)/$(publish)" >&2; exit 1; }; \
	deleted=$$(printf '%s\n' "$$listing" | grep '^\*deleting'); \
	[ -z "$$deleted" ] || { \
	    echo ">>> refusing to publish: the upload would delete from $(remote)/$(publish) what this release did not replace:" >&2; \
	    printf '%s\n' "$$deleted" | sed 's/^/>>>     /' >&2; \
	    echo ">>> bring them into ../packages/$(publish), or remove them from the server if they are meant to go, then publish again" >&2; exit 1; }

# Install the published version on yuzu (verified). Separate from `release`
# (which only publishes packages) so deploying stays an explicit step. The
# track names the apt suite installed from. Pass apt flags via
# `make deploy DEPLOY_FLAGS=--reinstall` to redeploy an identical version.
deploy:
	./build/scripts/deploy $(version) -t $(suite) $(DEPLOY_FLAGS)

format:
	go fmt server/*.go

run: $(bin)/mochi-server
	$(bin)/mochi-server

# test is the fast pass (CGO disabled, no race detector); test-race adds the
# race detector, needs cgo, and is roughly 8x slower. Run test-race before
# committing a change to shared mutable state. The timeout is per package and
# is there to catch a hang: core/server alone takes about four minutes.
test:
	CGO_ENABLED=0 go test -count=1 -timeout 600s ./...

test-race:
	CGO_ENABLED=1 go test -race -count=1 -timeout 600s ./...

# test-networks runs the other networks' tests alone: the engines, linked
# accounts, the handle registry, keys, delivery, permissions and the
# certificate policy, named by the files that hold them.
networks_files = activitypub api_text_fediverse api_text_plain appview archive atproto bluesky clients communities conferences conversations delivery encryption engines federation following handles keyring keys lemmy_server linked links management mastodon_server mastodon media moderation network_login networks objects occupancy omemo_interop omemo presence quote ratchet relays routing signin stanzas transports uploads url_card webmention websub xmpp xrpc
networks_tests = ${shell grep -ho '^func Test[A-Za-z0-9_]*' $(networks_files:%=server/%_test.go) | sed 's/^func //' | paste -sd'|' -}

test-networks:
	CGO_ENABLED=0 go test -count=1 -timeout 300s -run '^($(networks_tests)|TestPermissionAccount[A-Za-z]*|TestDomainHostPolicyWildcard)$$' ./server/

# test-load runs the federation plan's load tests (phase 38): a post to 500
# follower servers, a burst of 500 activities at one account, joining a
# room of 2,000 members and the Bluesky relay budget's hour of writes, each
# logging what it measured. Slow, so skipped elsewhere.
test-load:
	MOCHI_LOAD=1 CGO_ENABLED=0 go test -count=1 -timeout 1800s -v -run '^TestLoad(Fediverse|Matrix|Bluesky)' ./server/

-include local/Makefile
