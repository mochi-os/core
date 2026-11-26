// Mochi server: Webmention entry tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/url"
	"strings"
	"testing"

	xhtml "golang.org/x/net/html"
)

// TestWebmentionEntryKeepsWebAddresses: the author's address and photo and
// the entry's own address are kept only where they are web addresses, from
// an h-card's u-url, its href and its u-photo, a plain author's href and the
// entry's u-url alike; a script or data address is left out, as one the page
// does not give.
func TestWebmentionEntryKeepsWebAddresses(t *testing.T) {
	source := "https://source.example/post"
	base, _ := url.Parse(source)
	entry := func(page string) (Map, map[string]any) {
		t.Helper()
		document, err := xhtml.Parse(strings.NewReader(page))
		if err != nil {
			t.Fatal(err)
		}
		out := webmention_entry(document, base, source, "https://example.com/target")
		author, _ := out["author"].(map[string]any)
		return out, author
	}

	out, author := entry(`<div class="h-entry"><div class="p-author h-card"><a class="u-url p-name" href="/alice">Alice</a><img class="u-photo" src="/alice.png"></div><a class="u-url" href="/post#one">here</a><p class="e-content">hi</p></div>`)
	if author["url"] != "https://source.example/alice" || author["photo"] != "https://source.example/alice.png" || out["url"] != "https://source.example/post#one" {
		t.Fatalf("CONTROL: web addresses were not kept: %v %v", author, out["url"])
	}

	out, author = entry(`<div class="h-entry"><div class="p-author h-card"><a class="u-url p-name" href="javascript:alert(1)">Mallory</a><img class="u-photo" src="data:image/svg+xml,&lt;svg/&gt;"></div><a class="u-url" href="javascript:alert(2)">here</a><p class="e-content">hi</p></div>`)
	if author["url"] != "" {
		t.Errorf("THE POINT: an h-card's u-url gave the author %q", author["url"])
	}
	if author["photo"] != "" {
		t.Errorf("THE POINT: an h-card's u-photo gave the author %q", author["photo"])
	}
	if out["url"] != source {
		t.Errorf("THE POINT: the entry's u-url gave it %q", out["url"])
	}
	if author["name"] != "Mallory" || out["content"] != "hi" {
		t.Errorf("the rest of the entry was lost: %v", out)
	}

	_, author = entry(`<div class="h-entry"><a class="p-author h-card" href="javascript:alert(3)">Mallory</a><p class="e-content">hi</p></div>`)
	if author["url"] != "" {
		t.Errorf("THE POINT: an h-card's href gave the author %q", author["url"])
	}

	_, author = entry(`<div class="h-entry"><a class="p-author" href="data:text/html,hi">Mallory</a><p class="e-content">hi</p></div>`)
	if author["url"] != "" {
		t.Errorf("THE POINT: a plain author's href gave the author %q", author["url"])
	}
}

// TestWebmentionEntryOwnProperties: the entry's address and text are its
// own, read past what a plain author (no h-card) holds before them: the
// author's u-url is not the entry's address, nor does it hide the entry's own
// that follows, and the author's p-name is not the entry's text.
func TestWebmentionEntryOwnProperties(t *testing.T) {
	source := "https://source.example/post"
	base, _ := url.Parse(source)
	entry := func(page string) Map {
		t.Helper()
		document, err := xhtml.Parse(strings.NewReader(page))
		if err != nil {
			t.Fatal(err)
		}
		return webmention_entry(document, base, source, "https://example.com/target")
	}

	out := entry(`<div class="h-entry"><span class="p-author h-card"><a class="u-url p-name" href="/alice">Alice</a></span><span class="p-name">Liked it</span><a class="u-url" href="/post#two">here</a></div>`)
	if out["url"] != "https://source.example/post#two" || out["content"] != "Liked it" {
		t.Fatalf("CONTROL: an entry with an h-card author = %v", out)
	}

	out = entry(`<div class="h-entry"><span class="p-author"><a class="u-url p-name" href="/alice">Alice</a></span><span class="p-name">Liked it</span><a class="u-url" href="/post#two">here</a></div>`)
	if out["url"] != "https://source.example/post#two" {
		t.Errorf("THE POINT: the entry's address behind a plain author's = %q", out["url"])
	}
	if out["content"] != "Liked it" {
		t.Errorf("THE POINT: the entry's text behind a plain author's name = %q", out["content"])
	}
	if author, _ := out["author"].(map[string]any); author["name"] != "Alice" {
		t.Errorf("the plain author = %v", author)
	}
}
