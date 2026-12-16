// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests that every route serving user-supplied bytes from the server's origin
// sends them sandboxed, unsniffed, and as a download unless content_type_inline
// admits the type they were stored under.

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// content_headers_sent answers the headers content_headers sets for a type.
func content_headers_sent(kind string, name string, inline []string) http.Header {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	content_headers(c, kind, name, inline)
	return w.Header()
}

// content_served checks one route's answer: the sandbox and nosniff always, and
// the disposition named.
func content_served(t *testing.T, route string, header http.Header, disposition string) {
	t.Helper()
	if policy := header.Get("Content-Security-Policy"); policy != content_policy {
		t.Errorf("%s: Content-Security-Policy = %q, want %q", route, policy, content_policy)
	}
	if sniff := header.Get("X-Content-Type-Options"); sniff != "nosniff" {
		t.Errorf("%s: X-Content-Type-Options = %q, want nosniff", route, sniff)
	}
	if got, _, _ := strings.Cut(header.Get("Content-Disposition"), ";"); got != disposition {
		t.Errorf("%s: Content-Disposition = %q, want %s", route, header.Get("Content-Disposition"), disposition)
	}
}

// TestContentHeaders: the one rule every user-bytes route shares.
func TestContentHeaders(t *testing.T) {
	for _, kind := range []string{"text/html", "image/svg+xml", "IMAGE/SVG+XML; charset=utf-8", "application/xml", "image/x-thing+xml", "application/xhtml+xml", "application/octet-stream", ""} {
		content_served(t, kind, content_headers_sent(kind, "", nil), "attachment")
	}
	for _, kind := range []string{"image/png", "image/jpeg; charset=binary", "video/mp4", "audio/mpeg"} {
		content_served(t, kind, content_headers_sent(kind, "", nil), "inline")
	}
	// A PDF downloads, under the sandbox still: the browsers' viewers do not
	// show one in a sandboxed document, whatever list a route passes.
	for _, inline := range [][]string{nil, {"application/pdf"}} {
		content_served(t, "a PDF", content_headers_sent("Application/PDF", "", inline), "attachment")
	}
	if disposition := content_headers_sent("text/html", "page one.html", nil).Get("Content-Disposition"); disposition != "attachment; filename*=utf-8''page%20one.html" {
		t.Errorf("a named download's disposition = %q", disposition)
	}
	// A stricter list narrows what renders, and cannot widen it.
	content_served(t, "a type the list leaves out", content_headers_sent("application/pdf", "", []string{"image/png"}), "attachment")
	content_served(t, "a type the list names", content_headers_sent("image/png", "", []string{"image/png"}), "inline")
	content_served(t, "SVG a list names", content_headers_sent("image/svg+xml", "", []string{"image/svg+xml"}), "attachment")
}

// TestContentHeadersNeverActivityPub: the type a file goes as is set with the
// other headers, so the body's writer keeps it, and is never an ActivityPub
// document's, whoever stored the file under it: a Bluesky blob or any other
// file served as one could pass for an actor or a key on its host.
func TestContentHeadersNeverActivityPub(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, kind := range []string{"application/activity+json", "application/ld+json; profile=\"https://www.w3.org/ns/activitystreams\"", "APPLICATION/ACTIVITY+JSON"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		content_headers(c, kind, "", nil)
		c.Data(http.StatusOK, kind, []byte(`{"type":"Person"}`))
		if sent := w.Header().Get("Content-Type"); sent != "application/octet-stream" {
			t.Errorf("THE POINT: a file kept as %q went as %q", kind, sent)
		}
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	content_headers(c, "image/png", "", nil)
	c.Data(http.StatusOK, "image/png", []byte("png"))
	if sent := w.Header().Get("Content-Type"); sent != "image/png" {
		t.Errorf("an image went as %q", sent)
	}
}

// TestContentPolicyDirectives pins what the policy allows: nothing but media
// from this origin, so a video opened by its URL still plays in the document
// that shows it, and that document stays sandboxed.
func TestContentPolicyDirectives(t *testing.T) {
	directives := map[string]bool{}
	for _, directive := range strings.Split(content_headers_sent("video/mp4", "", nil).Get("Content-Security-Policy"), ";") {
		directives[strings.TrimSpace(directive)] = true
	}
	want := []string{"sandbox", "default-src 'none'", "media-src 'self'"}
	for _, directive := range want {
		if !directives[directive] {
			t.Errorf("the policy lacks %q", directive)
		}
	}
	if len(directives) != len(want) {
		t.Errorf("the policy holds %d directives, want only %q", len(directives), want)
	}
}

// TestContentTypeInlineRefusesXML: an XML type under any top-level type opens
// as a document, so none renders inline, parameters or casing aside.
func TestContentTypeInlineRefusesXML(t *testing.T) {
	for _, kind := range []string{"image/x-thing+xml", "video/x-thing+xml", "audio/x-thing+xml", "image/svg+xml; charset=utf-8", "Image/Svg+Xml"} {
		if content_type_inline(kind) {
			t.Errorf("content_type_inline(%q) = true, want false", kind)
		}
	}
	if !content_type_inline("IMAGE/PNG; charset=binary") {
		t.Error("content_type_inline refused a PNG named with parameters and in capitals")
	}
}

// TestMediaServedSandboxed: a hosted fediverse account's file is served under
// the type the uploading app named, so an SVG or a page downloads, sandboxed.
func TestMediaServedSandboxed(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	for kind, disposition := range map[string]string{"image/svg+xml": "attachment", "text/html": "attachment", "image/png": "inline"} {
		upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String("f1"), sl.Bytes("<svg><script>alert(1)</script></svg>"), sl.String(kind)}, nil))
		address, _ := upload["url"].(string)
		w := activitypub_request(t, httptest.NewRequest("GET", address, nil))
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != kind {
			t.Fatalf("%s: served = %d %q", kind, w.Code, w.Header().Get("Content-Type"))
		}
		content_served(t, "media "+kind, w.Header(), disposition)
	}
}

// TestXMPPUploadServedSandboxed: an XMPP upload keeps its stricter inline list,
// and a type outside it downloads, sandboxed.
func TestXMPPUploadServedSandboxed(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	for kind, disposition := range map[string]string{"image/svg+xml": "attachment", "application/pdf": "attachment", "image/png": "inline"} {
		stored, err := xmpp_upload_store(alice, "x1", "example.com", []byte("<svg/>"), kind, "file")
		if err != nil {
			t.Fatal(err)
		}
		address, _ := stored["url"].(string)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", address, nil)
		c.Request.Host = "example.com"
		xmpp_upload_serve(c)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: served = %d", kind, w.Code)
		}
		content_served(t, "XMPP upload "+kind, w.Header(), disposition)
		if !strings.Contains(w.Header().Get("Content-Disposition"), "filename*=utf-8''file") {
			t.Errorf("XMPP upload %s: the name was not kept: %q", kind, w.Header().Get("Content-Disposition"))
		}
	}
}

// TestMatrixContentServedSandboxed: a Matrix download renders only what both
// the specification's list and content_type_inline admit; SVG, which the old
// prefix rule showed, downloads.
func TestMatrixContentServedSandboxed(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	saved := cache_dir
	cache_dir = t.TempDir()
	defer func() { cache_dir = saved }()
	cli := clients_client(t, alice, "m1", "@alice:example.com", "")
	for kind, disposition := range map[string]string{"image/svg+xml": "attachment", "application/pdf": "attachment", "image/png": "inline"} {
		own := decoded(t)(api_account_upload(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.Bytes("<svg><script>alert(1)</script></svg>"), sl.String(kind)}, nil))
		address, _ := own["url"].(string)
		request := httptest.NewRequest("GET", "http://example.com/_matrix/client/v1/media/download/example.com/"+strings.TrimPrefix(address, "mxc://example.com/"), http.NoBody)
		request.Header.Set("Authorization", "Bearer "+cli.AccessToken)
		response, err := clients_transport{}.RoundTrip(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("%s: served = %d", kind, response.StatusCode)
		}
		content_served(t, "Matrix "+kind, response.Header, disposition)
	}
}

// TestLemmyPictrsServedSandboxed: a pictrs image is served sandboxed, and a
// stored type that is not one content_type_inline admits downloads.
func TestLemmyPictrsServedSandboxed(t *testing.T) {
	alice, _, _, _ := create_lemmy_test_env(t)
	for kind, disposition := range map[string]string{"image/svg+xml": "attachment", "image/png": "inline"} {
		name := random_alphanumeric(24)
		if err := media_keep(alice, name, []byte("<svg/>")); err != nil {
			t.Fatal(err)
		}
		networks_database().exec("insert into pictrs (file, user, token, type, created) values (?, ?, ?, ?, ?)", name, alice.UID, "token", kind, now())
		w, _ := lemmy_client_request(t, "", "GET", "/pictrs/image/"+name, nil)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != kind {
			t.Fatalf("%s: served = %d %q", kind, w.Code, w.Header().Get("Content-Type"))
		}
		content_served(t, "pictrs "+kind, w.Header(), disposition)
	}
}

// TestAtprotoBlobServedSandboxed: a blob is answered under the type its
// uploader named, so an HTML or SVG blob downloads, sandboxed.
func TestAtprotoBlobServedSandboxed(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	for kind, disposition := range map[string]string{"image/svg+xml": "attachment", "text/html": "attachment", "image/png": "inline"} {
		upload, err := api_account_upload(thread, fn, sl.Tuple{sl.String("b1"), sl.Bytes("<html><script>alert('" + kind + "')</script></html>"), sl.String(kind)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := sl_decode_map(upload)["id"].(string)
		w := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getBlob?did="+did+"&cid="+id)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != kind {
			t.Fatalf("%s: served = %d %q", kind, w.Code, w.Header().Get("Content-Type"))
		}
		content_served(t, "getBlob "+kind, w.Header(), disposition)
	}
}
