// Mochi server: RSS/Atom feed fetching API
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/mmcdole/gofeed"
	ext "github.com/mmcdole/gofeed/extensions"
	sl "go.starlark.net/starlark"
	"golang.org/x/net/html"
)

// rss_maximum bounds one feed document. Separate from url_response_size_maximum
// so changing what a general outbound fetch may return does not silently change
// this. Real feeds are small - tens of kilobytes, the longest podcast feeds a
// few megabytes. The document is held, parsed into a second structure and copied
// into Starlark values, so whoever serves a subscribed URL makes the server
// hold several times this per poll. A body that reaches it is a failed fetch.
const rss_maximum = 10 * 1024 * 1024

// mochi.rss.fetch(url, headers?) -> dict: Fetch and parse an RSS or Atom feed
func api_rss_fetch(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <url: string>, [headers: dictionary]")
	}

	// Rate limit by app ID
	app, _ := t.Local("app").(*App)
	if !url_admit(t) {
		return sl_error(fn, rate_limit_refuse(rate_limit_url, app.id, "requests per minute"))
	}

	url, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid URL")
	}

	// Check url permission for external URLs
	if err := require_permission_url(t, fn, url); err != nil {
		return sl_error(fn, "%v", err)
	}

	var headers map[string]string
	if len(args) > 1 {
		headers = sl_decode_strings(args[1])
	}
	if headers == nil {
		headers = map[string]string{}
	}

	// Set default User-Agent unless overridden
	if _, found := headers["User-Agent"]; !found {
		headers["User-Agent"] = "Mochi/1.0"
	}

	empty := map[string]any{
		"status":  0,
		"headers": map[string]string{},
		"title":   "",
		"ttl":     0,
		"items":   []any{},
	}

	// Fetch the feed. Pass the calling action's context so an abandoned RSS
	// fetch is cancelled at the compute timeout like any other outbound call,
	// rather than relying on the fixed request timeout alone.
	r, err := url_request(starlark_context(t), "GET", url, nil, headers, nil,
		permission_url_domains(t, app)...)
	if err != nil {
		return sl_encode(empty), nil
	}
	defer r.Body.Close()

	resp_headers := header_to_map(r.Header)
	empty["status"] = r.StatusCode
	empty["headers"] = resp_headers

	// Non-2xx status: return status with empty items
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		return sl_encode(empty), nil
	}

	// A 2xx whose feed is not read is a failed fetch: status 0 and no
	// headers, so the caller backs off and records no validators. Answered
	// with its status and validators, the caller kept the ETag of a feed it
	// never read, and the next conditional fetch answered 304 for content
	// never stored.
	failed := func() (sl.Value, error) {
		empty["status"] = 0
		empty["headers"] = map[string]string{}
		return sl_encode(empty), nil
	}

	// Read body. One byte past the bound tells a feed that ends at it from one
	// that goes on; a longer one is a failed fetch, never a truncated document
	// parsed as if it were whole.
	body, err := io.ReadAll(io.LimitReader(r.Body, rss_maximum+1))
	if err != nil || len(body) > rss_maximum {
		return failed()
	}

	// Parse with gofeed. From a reader over the bytes already held, not
	// string(body): a Go string is immutable, so the conversion copies the
	// whole document, and this did it twice - once here and once for the TTL -
	// leaving three copies of the same feed live at the cap.
	parser := gofeed.NewParser()
	feed, err := parser.Parse(bytes.NewReader(body))
	if err != nil {
		return failed()
	}

	// Extract TTL from RSS feeds (gofeed's unified Feed struct doesn't expose it)
	ttl := rss_extract_ttl(body)

	// Build items list
	items := make([]any, 0, len(feed.Items))
	for _, item := range feed.Items {
		// Prefer content over description
		description := item.Content
		if description == "" {
			description = item.Description
		}

		// GUID falls back to link
		guid := item.GUID
		if guid == "" {
			guid = item.Link
		}

		// Published timestamp: prefer Published, fall back to Updated
		var published int64
		if item.PublishedParsed != nil {
			published = item.PublishedParsed.Unix()
		} else if item.UpdatedParsed != nil {
			published = item.UpdatedParsed.Unix()
		}

		cats := make([]any, 0, len(item.Categories))
		for _, c := range item.Categories {
			cats = append(cats, c)
		}

		// Extract image URL, preferring explicit publisher choices and falling
		// back to the first usable image embedded in the item body. The feed
		// XML is already downloaded, so none of this costs an extra request.
		image := rss_image_from_media(item.Extensions)
		if image == "" {
			for _, enc := range item.Enclosures {
				if strings.HasPrefix(enc.Type, "image/") {
					image = enc.URL
					break
				}
			}
		}
		if image == "" && item.Image != nil {
			image = item.Image.URL
		}
		if image == "" {
			image = rss_image_from_html(description)
		}
		if image != "" {
			image = rss_resolve_url(item.Link, image)
		}

		items = append(items, map[string]any{
			"title":       item.Title,
			"description": description,
			"link":        item.Link,
			"guid":        guid,
			"published":   published,
			"categories":  cats,
			"image":       image,
		})
	}

	hub, self := rss_hub(r.Request.URL, r.Header, body)
	result := map[string]any{
		"status":  r.StatusCode,
		"headers": resp_headers,
		"title":   feed.Title,
		"link":    feed.Link,
		"ttl":     ttl,
		"items":   items,
		"hub":     hub,
		"self":    self,
	}

	return sl_encode(result), nil
}

// rss_link_element is a link element of a feed's channel, Atom's or one an
// RSS feed borrows from Atom; rss_link_attribute one of its attributes.
var rss_link_element = regexp.MustCompile(`(?is)<(?:[a-z0-9]+:)?link\b[^>]*>`)
var rss_link_attribute = regexp.MustCompile(`(?is)\b(rel|href)\s*=\s*("[^"]*"|'[^']*')`)

// rss_hub reads the WebSub hub a feed names and the address it names itself
// by: from the response's Link headers first, as the protocol has a
// subscriber look, then from the channel's own link elements, before the
// first item, resolved against the feed's address. Either may be "".
func rss_hub(page *url.URL, headers http.Header, body []byte) (string, string) {
	var hub, self string
	for _, value := range headers.Values("Link") {
		for _, link := range link_values(value) {
			if hub == "" && link.relation("hub") {
				hub = webmention_resolve(page, link.href)
			}
			if self == "" && link.relation("self") {
				self = webmention_resolve(page, link.href)
			}
		}
	}
	if hub != "" && self != "" {
		return hub, self
	}
	header := body
	if m := rss_first_item.FindIndex(body); m != nil {
		header = body[:m[0]]
	}
	for _, element := range rss_link_element.FindAll(header, -1) {
		var rel, href string
		for _, a := range rss_link_attribute.FindAllSubmatch(element, -1) {
			value := html.UnescapeString(string(a[2][1 : len(a[2])-1]))
			if strings.EqualFold(string(a[1]), "rel") {
				rel = value
			} else {
				href = value
			}
		}
		if href == "" {
			continue
		}
		if hub == "" && webmention_has(rel, "hub") {
			hub = webmention_resolve(page, href)
		}
		if self == "" && webmention_has(rel, "self") {
			self = webmention_resolve(page, href)
		}
	}
	return hub, self
}

// rss_extract_ttl parses TTL from RSS XML using the RSS-specific parser
// rss_ttl_element matches the channel's <ttl> and captures its digits. Applied
// only to the part of the document before the first item, so a <ttl> quoted
// inside an entry's content cannot be mistaken for the feed's own.
var rss_ttl_element = regexp.MustCompile(`(?is)<ttl[^>]*>\s*([0-9]+)\s*</ttl>`)
var rss_first_item = regexp.MustCompile(`(?is)<(item|entry)[\s>]`)

// rss_extract_ttl reads the channel's TTL in minutes, or 0 when there is none.
// gofeed's unified Feed does not expose ttl; scanning the channel header avoids
// a second full parse of the document for one integer.
func rss_extract_ttl(body []byte) int {
	header := body
	if at := rss_first_item.FindIndex(body); at != nil {
		header = body[:at[0]]
	}
	match := rss_ttl_element.FindSubmatch(header)
	if match == nil {
		return 0
	}
	// No negative check: the capture is [0-9]+, so Atoi returns either a
	// non-negative value or an error - a digit string too large for an int
	// fails with ErrRange rather than wrapping.
	ttl, err := strconv.Atoi(string(match[1]))
	if err != nil {
		return 0
	}
	return ttl
}

// rss_image_from_media extracts an image URL from Media RSS extension elements
// (media:thumbnail, media:content, media:group). gofeed parses these into the
// generic extension map rather than item.Image, so they are otherwise lost.
func rss_image_from_media(extensions ext.Extensions) string {
	media, found := extensions["media"]
	if !found {
		return ""
	}

	// media:thumbnail is the publisher's explicit preview choice.
	if url := rss_extension_url(media["thumbnail"]); url != "" {
		return url
	}

	// media:content carrying an image.
	if url := rss_content_image(media["content"]); url != "" {
		return url
	}

	// media:group wraps thumbnail/content elements as children.
	for _, group := range media["group"] {
		if url := rss_extension_url(group.Children["thumbnail"]); url != "" {
			return url
		}
		if url := rss_content_image(group.Children["content"]); url != "" {
			return url
		}
	}

	return ""
}

// rss_extension_url returns the "url" attribute of the first extension element.
func rss_extension_url(elements []ext.Extension) string {
	for _, e := range elements {
		if url := e.Attrs["url"]; url != "" {
			return url
		}
	}
	return ""
}

// rss_content_image returns the URL of the first media:content element that is
// an image. media:content can also describe video or audio, so only elements
// declaring an image medium or type are accepted.
func rss_content_image(elements []ext.Extension) string {
	for _, e := range elements {
		url := e.Attrs["url"]
		if url == "" {
			continue
		}
		if e.Attrs["medium"] == "image" || strings.HasPrefix(e.Attrs["type"], "image/") {
			return url
		}
	}
	return ""
}

// rss_image_from_html returns the source of the first usable <img> in a feed
// item's HTML body. data: URIs and images declared 1-2px (tracking pixels and
// spacers) are skipped. The returned URL may be relative; callers resolve it.
func rss_image_from_html(body string) string {
	if body == "" {
		return ""
	}

	tokenizer := html.NewTokenizer(strings.NewReader(body))
	for {
		token := tokenizer.Next()
		if token == html.ErrorToken {
			return ""
		}
		if token != html.StartTagToken && token != html.SelfClosingTagToken {
			continue
		}

		name, has_attribute := tokenizer.TagName()
		if string(name) != "img" || !has_attribute {
			continue
		}

		var source, width, height string
		for {
			key, value, more := tokenizer.TagAttr()
			switch string(key) {
			case "src":
				source = string(value)
			case "width":
				width = string(value)
			case "height":
				height = string(value)
			}
			if !more {
				break
			}
		}

		if source == "" || strings.HasPrefix(source, "data:") {
			continue
		}
		if rss_tiny(width) || rss_tiny(height) {
			continue
		}

		return source
	}
}

// rss_tiny reports whether a declared image dimension marks a tracking pixel or
// spacer (1-2px). An absent or non-numeric dimension is not considered tiny.
func rss_tiny(dimension string) bool {
	pixels, err := strconv.Atoi(strings.TrimSpace(dimension))
	if err != nil {
		return false
	}
	return pixels > 0 && pixels <= 2
}

// rss_resolve_url resolves a possibly-relative image URL against the item link.
// An unparseable base or reference falls back to the reference unchanged.
func rss_resolve_url(base, reference string) string {
	b, err := url.Parse(base)
	if err != nil {
		return reference
	}
	r, err := url.Parse(reference)
	if err != nil {
		return reference
	}
	return b.ResolveReference(r).String()
}
