// Mochi server: SVG sanitization
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
)

var (
	// Match dangerous elements and their content (case-insensitive, dotall)
	svg_re_dangerous = regexp.MustCompile(`(?is)<\s*(script|foreignObject|iframe|embed|object)\b[^>]*>.*?</\s*(script|foreignObject|iframe|embed|object)\s*>`)
	// Match self-closing dangerous elements. Use [^>]*? (not [^/]*) so a "/" in
	// an attribute value (e.g. href="https://…") doesn't end the match early
	// and let the element survive.
	svg_re_dangerous_sc = regexp.MustCompile(`(?i)<\s*(script|foreignObject|iframe|embed|object)\b[^>]*?/\s*>`)
	// Match on* event handler attributes (onclick, onload, onerror, etc.)
	svg_re_on_attribute = regexp.MustCompile(`(?i)\s+on\w+\s*=\s*("[^"]*"|'[^']*'|[^\s>]*)`)
	// Match javascript: in href/xlink:href attributes
	svg_re_js_href    = regexp.MustCompile(`(?i)((?:xlink:)?href\s*=\s*")javascript:[^"]*"`)
	svg_re_js_href_sq = regexp.MustCompile(`(?i)((?:xlink:)?href\s*=\s*')javascript:[^']*'`)
)

// svg_content_policy is the Content-Security-Policy served alongside every SVG
// this server renders inline. svg_sanitize is best-effort and bypassable, so
// this is the actual guarantee: scripts, plugins, frames and network fetches
// are all blocked. Inline styles and data: images stay allowed so ordinary
// self-contained SVGs still render.
const svg_content_policy = "default-src 'none'; style-src 'unsafe-inline'; img-src data:"

// content_type_inline reports whether a content type may be rendered inline in
// this server's origin. SVG is excluded deliberately - it is an executable
// document format, and callers that want to serve one must go through the
// sanitize-and-CSP path rather than handing the bytes straight to the browser.
// So is every other XML type, whatever its top-level type: a browser opens a
// type ending in +xml that it has no viewer for as an XML document, which runs
// script in the XHTML namespace.
func content_type_inline(content_type string) bool {
	content_type = content_type_base(content_type)
	if strings.HasSuffix(content_type, "+xml") {
		return false
	}
	if strings.HasPrefix(content_type, "image/") ||
		strings.HasPrefix(content_type, "video/") ||
		strings.HasPrefix(content_type, "audio/") {
		return true
	}
	return content_type == "application/pdf"
}

// content_policy is the Content-Security-Policy sent with user-supplied bytes
// served from this server's origin: a sandbox that allows nothing, so a file
// that does become a document has an opaque origin and runs no script. The one
// fetch it allows is media from this server's origin: a video or audio file
// opened by its URL is shown in a document whose player loads that URL again.
const content_policy = "sandbox; default-src 'none'; media-src 'self'"

// content_headers sets what every response carrying user-supplied bytes from
// this server's origin needs, whoever stored them and whatever type they
// named: no sniffing, content_policy, and a download for any type
// content_type_inline refuses. A protocol that names a stricter inline list
// passes it as inline, and a type the list leaves out downloads too; no list
// can admit a type content_type_inline refuses. name, when given, is the file
// name the disposition suggests.
func content_headers(c *gin.Context, kind string, name string, inline []string) {
	base := content_type_base(kind)
	disposition := "attachment"
	if content_type_inline(base) && (inline == nil || slices.Contains(inline, base)) {
		disposition = "inline"
	}
	if name != "" {
		disposition += "; filename*=utf-8''" + url.PathEscape(name)
	}
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Content-Security-Policy", content_policy)
	c.Header("Content-Disposition", disposition)
}

// content_type_base strips parameters and casing from a content type, so
// "IMAGE/SVG+XML; charset=utf-8" compares equal to "image/svg+xml".
func content_type_base(content_type string) string {
	base, _, _ := strings.Cut(content_type, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

// svg_sanitize removes dangerous elements and attributes from SVG content.
// Uses regex-based stripping to preserve the original formatting exactly.
func svg_sanitize(data []byte) []byte {
	s := string(data)
	s = svg_re_dangerous.ReplaceAllString(s, "")
	s = svg_re_dangerous_sc.ReplaceAllString(s, "")
	s = svg_re_on_attribute.ReplaceAllString(s, "")
	s = svg_re_js_href.ReplaceAllStringFunc(s, func(m string) string {
		// Replace javascript: URL with empty href
		if i := strings.Index(m, "\""); i >= 0 {
			return m[:i+1] + "\""
		}
		return m
	})
	s = svg_re_js_href_sq.ReplaceAllStringFunc(s, func(m string) string {
		if i := strings.Index(m, "'"); i >= 0 {
			return m[:i+1] + "'"
		}
		return m
	})
	return []byte(s)
}
