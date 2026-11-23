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
