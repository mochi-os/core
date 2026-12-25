// Mochi server: resuming an interrupted release download
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// download_cut is a body that ends in an error after its bytes, as a stream
// that breaks part way does.
type download_cut struct {
	data io.Reader
}

func (c download_cut) Read(p []byte) (int, error) {
	n, err := c.data.Read(p)
	if err == io.EOF {
		return n, errors.New("stream broken")
	}
	return n, err
}

func download_read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

// A download cut part way keeps what arrived; the next attempt asks for the
// rest, and with the offset echoed appends only the tail.
func TestDownloadResumesFromWhatArrived(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "tmp", "app_x_1.0.zip")
	release := "0123456789abcdef"

	if app_download_receive(zip, 0, map[string]any{"status": "200"}, download_cut{strings.NewReader(release[:6])}) {
		t.Fatal("a broken body was reported complete")
	}
	offset := app_download_offset(zip + ".partial")
	if offset != 6 {
		t.Fatalf("THE POINT: the interrupted download kept %d bytes to resume from, want 6", offset)
	}
	if !app_download_receive(zip, offset, map[string]any{"status": "200", "offset": uint64(offset)}, strings.NewReader(release[6:])) {
		t.Fatal("the resumed download failed")
	}
	if got := download_read(t, zip); got != release {
		t.Errorf("THE POINT: the resumed release is %q, want %q", got, release)
	}
	if _, err := os.Stat(zip + ".partial"); !os.IsNotExist(err) {
		t.Error("the partial is still there after it became the release")
	}
}

// An answer that echoes no offset is the whole file - an older publisher, or
// one that could not resume - and replaces what the partial held.
func TestDownloadStartsAgainWithoutTheEcho(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	if err := os.WriteFile(zip+".partial", []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	if !app_download_receive(zip, 5, map[string]any{"status": "200"}, strings.NewReader("whole release")) {
		t.Fatal("the download failed")
	}
	if got := download_read(t, zip); got != "whole release" {
		t.Errorf("THE POINT: with no echo the release is %q, want the whole file alone", got)
	}
}

// An echo of an offset other than the one asked for is a body this partial
// cannot take: nothing is installed and the partial goes, so the next attempt
// starts over.
func TestDownloadRefusesAnotherOffset(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	if err := os.WriteFile(zip+".partial", []byte("01234"), 0o644); err != nil {
		t.Fatal(err)
	}
	if app_download_receive(zip, 5, map[string]any{"status": "200", "offset": int64(3)}, strings.NewReader("3456789")) {
		t.Error("THE POINT: a body sent from another offset was accepted")
	}
	if _, err := os.Stat(zip); !os.IsNotExist(err) {
		t.Error("a release was written from a mismatched body")
	}
	if app_download_offset(zip+".partial") != 0 {
		t.Error("the partial survived a mismatched answer, so the next attempt would resume a broken file")
	}
}

// download_counted is a body of zeros that counts what is read of it, up to
// length bytes, standing in for one that never ends.
type download_counted struct {
	read   int64
	length int64
}

func (c *download_counted) Read(p []byte) (int, error) {
	if c.read >= c.length {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > c.length-c.read {
		n = c.length - c.read
	}
	clear(p[:n])
	c.read += n
	return int(n), nil
}

// A body longer than the size the answer names is not read past it: the copy
// stops one byte over, the partial goes and nothing is installed.
func TestDownloadReadsNoMoreThanTheNamedSize(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	body := &download_counted{length: 1 << 20}
	if app_download_receive(zip, 0, map[string]any{"status": "200", "size": uint64(16)}, body) {
		t.Fatal("a body longer than the named size was taken")
	}
	if body.read > 17 {
		t.Errorf("THE POINT: %d bytes were read of a body the answer said was 16", body.read)
	}
	if app_download_offset(zip+".partial") != 0 {
		t.Error("the partial of an overlong body was kept")
	}
}

// An answer naming no size is bounded by app_archive_maximum, counting what
// the partial already holds.
func TestDownloadIsBoundedWithoutANamedSize(t *testing.T) {
	archive_bound(t, 64)

	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	body := &download_counted{length: 1 << 20}
	if app_download_receive(zip, 0, map[string]any{"status": "200"}, body) {
		t.Error("THE POINT: a body past the largest release was taken")
	}
	if body.read > 65 {
		t.Errorf("THE POINT: %d bytes were read of a body with no size named, past the bound of 64", body.read)
	}
	if app_download_offset(zip+".partial") != 0 || download_exists(zip) {
		t.Error("an overlong body left a partial or a release")
	}

	// A resumed download counts what its partial holds.
	if err := os.WriteFile(zip+".partial", make([]byte, 40), 0o644); err != nil {
		t.Fatal(err)
	}
	if app_download_receive(zip, 40, map[string]any{"status": "200", "offset": uint64(40)}, &download_counted{length: 30}) {
		t.Error("THE POINT: a resumed body carrying the partial past the bound was taken")
	}
	if app_download_offset(zip+".partial") != 0 {
		t.Error("the partial carried past the bound was kept")
	}

	// Within the bound a release is taken.
	if !app_download_receive(zip, 0, map[string]any{"status": "200"}, &download_counted{length: 64}) {
		t.Error("a release of exactly the bound was refused")
	}
}

// archive_bound lowers app_archive_maximum for one test.
func archive_bound(t *testing.T, bytes int64) {
	t.Helper()
	saved := app_archive_maximum
	app_archive_maximum = bytes
	t.Cleanup(func() { app_archive_maximum = saved })
}

// A release the answer names as larger than app_archive_maximum is refused
// before any of its body is read, and the log says why: read up to the bound
// and thrown away, it was fetched again at every check with nothing to show.
func TestDownloadRefusesAnOversizedReleaseUnread(t *testing.T) {
	archive_bound(t, 64)
	logged := log_captured(t)
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	if err := os.WriteFile(zip+".partial", make([]byte, 40), 0o644); err != nil {
		t.Fatal(err)
	}

	body := &download_counted{length: 65}
	if app_download_receive(zip, 40, map[string]any{"status": "200", "offset": uint64(40), "size": uint64(65)}, body) {
		t.Fatal("a release past the bound was taken")
	}
	if body.read != 0 {
		t.Errorf("THE POINT: %d bytes were read of a release named as too large to install", body.read)
	}
	if app_download_offset(zip+".partial") != 0 {
		t.Error("the partial of a release that can never be installed was kept")
	}
	if text := strings.Join(logged.copied(), "\n"); !strings.Contains(text, "app_x_1.0.zip") || !strings.Contains(text, "limit of 64") {
		t.Errorf("THE POINT: the log does not name the release and the limit: %q", text)
	}

	// One of exactly the bound is not too large.
	if !app_download_receive(zip, 0, map[string]any{"status": "200", "size": uint64(64)}, &download_counted{length: 64}) {
		t.Error("a release named as exactly the bound was refused")
	}
}

// Air's release is about 710 MB zipped with its aircraft models: one that size
// is a download to resume, not one to refuse.
func TestDownloadTakesAReleaseOfHundredsOfMegabytes(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	if app_download_receive(zip, 0, map[string]any{"status": "200", "size": uint64(710 << 20)}, strings.NewReader("begun")) {
		t.Fatal("five bytes were taken for the whole release")
	}
	if kept := app_download_offset(zip + ".partial"); kept != 5 {
		t.Errorf("THE POINT: a 710 MB release was refused: %d bytes kept to resume from, want 5", kept)
	}
}

func download_exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// A body shorter than the size the publisher named is kept to resume from,
// not installed: a publisher whose send fails ends the stream cleanly. One
// longer than it is thrown away.
func TestDownloadKeepsAShortBodyToResume(t *testing.T) {
	zip := filepath.Join(t.TempDir(), "app_x_1.0.zip")
	if app_download_receive(zip, 0, map[string]any{"status": "200", "size": uint64(16)}, strings.NewReader("0123456")) {
		t.Fatal("THE POINT: a body of 7 of 16 bytes ending cleanly was taken for the whole release")
	}
	if app_download_offset(zip+".partial") != 7 {
		t.Errorf("the short body was not kept to resume from: %d bytes", app_download_offset(zip+".partial"))
	}
	if !app_download_receive(zip, 7, map[string]any{"status": "200", "offset": uint64(7), "size": uint64(16)}, strings.NewReader("789abcdef")) {
		t.Fatal("the rest of the release was not taken")
	}
	if got := download_read(t, zip); got != "0123456789abcdef" {
		t.Errorf("the release is %q", got)
	}
	long := filepath.Join(t.TempDir(), "app_y_1.0.zip")
	if app_download_receive(long, 0, map[string]any{"status": "200", "size": uint64(4)}, strings.NewReader("too long")) {
		t.Error("a body longer than the named size was taken")
	}
	if app_download_offset(long+".partial") != 0 {
		t.Error("a body longer than the named size was kept")
	}
}
