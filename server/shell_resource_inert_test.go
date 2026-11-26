// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests that the resource-route guard fails closed: a response on a
// resource-exempt path is sandboxed unless what it sends cannot become a
// document, and an untyped body is judged as the type the browser will get.

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// resource_guard_sent runs the guard, and the compression middleware after it
// as web.go registers them, around handler, and returns the headers as they
// were sent rather than as the handler's map holds them afterwards.
func resource_guard_sent(t *testing.T, path string, handler gin.HandlerFunc) http.Header {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	router := gin.New()
	router.Use(web_resource_guard)
	router.Use(web_compress_middleware)
	router.GET("/*any", handler)
	request := httptest.NewRequest("GET", path, nil)
	request.Header.Set("Accept-Encoding", "gzip")
	router.ServeHTTP(w, request)
	return w.Result().Header
}

// TestResourceGuardSandboxesAnUntypedBody: a.print sets no type, so net/http
// would type the page by sniffing after the guard had judged an empty header.
func TestResourceGuardSandboxesAnUntypedBody(t *testing.T) {
	sent := resource_guard_sent(t, "/evil/git/page", func(c *gin.Context) {
		c.Writer.WriteString("<html><script>fetch('/_/token',{method:'POST'})</script></html>")
	})
	if kind := content_type_base(sent.Get("Content-Type")); kind != "text/html" {
		t.Errorf("Content-Type = %q, want the sniffed text/html set by the guard", sent.Get("Content-Type"))
	}
	if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
		t.Errorf("Content-Security-Policy = %q, want %q: an untyped HTML body on a resource path ran in the server's origin", policy, shell_resource_policy)
	}
}

// TestResourceGuardTypesAnUntypedImage: the sniffed type is the one sent and
// judged, so untyped image bytes stay an unsandboxed image.
func TestResourceGuardTypesAnUntypedImage(t *testing.T) {
	png := "\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
	sent := resource_guard_sent(t, "/repo/-/attachments/file", func(c *gin.Context) {
		c.Writer.WriteString(png)
	})
	if kind := sent.Get("Content-Type"); kind != "image/png" {
		t.Errorf("Content-Type = %q, want image/png", kind)
	}
	if policy := sent.Get("Content-Security-Policy"); policy != "" {
		t.Errorf("Content-Security-Policy = %q, want none for an image", policy)
	}
}

// TestResourceGuardSandboxesXML: any XML document runs script in the XHTML
// namespace, whatever its top-level type.
func TestResourceGuardSandboxesXML(t *testing.T) {
	body := `<x:script xmlns:x="http://www.w3.org/1999/xhtml">fetch('/_/token',{method:'POST'})</x:script>`
	for _, kind := range []string{"application/xml", "text/xml", "application/rss+xml", "application/atom+xml", "image/x-thing+xml", "IMAGE/SVG+XML; charset=utf-8", "video/x-thing+xml"} {
		sent := resource_guard_sent(t, "/evil/git/feed", func(c *gin.Context) {
			c.Header("Content-Type", kind)
			c.Writer.WriteString(body)
		})
		if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
			t.Errorf("%s: Content-Security-Policy = %q, want %q", kind, policy, shell_resource_policy)
		}
	}
}

// TestResourceGuardSandboxesUnknownTypes: the exemptions are an allowlist, so
// a type the guard has never heard of is sandboxed.
func TestResourceGuardSandboxesUnknownTypes(t *testing.T) {
	for _, kind := range []string{"text/plain", "application/json", "multipart/x-mixed-replace; boundary=x", "application/x-git-evil", "application/x-unknown"} {
		sent := resource_guard_sent(t, "/evil/git/page", func(c *gin.Context) {
			c.Header("Content-Type", kind)
			c.Writer.WriteString("payload")
		})
		if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
			t.Errorf("%s: Content-Security-Policy = %q, want %q", kind, policy, shell_resource_policy)
		}
	}
}

// TestResourceGuardSandboxesAListOfTypes: a browser takes the last valid type
// of a list, so a list led by an inert type is judged as the page ending it.
func TestResourceGuardSandboxesAListOfTypes(t *testing.T) {
	for _, kind := range []string{"image/png, text/html", "image/png;x, text/html", "application/octet-stream, text/html", "application/octet-stream;x, text/html", "application/x-git-upload-pack-result, text/html", "application/x-git-upload-pack-result;x, text/html"} {
		sent := resource_guard_sent(t, "/evil/git/page", func(c *gin.Context) {
			c.Header("Content-Type", kind)
			c.Writer.WriteString("<html><script>fetch('/_/token',{method:'POST'})</script></html>")
		})
		if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
			t.Errorf("%s: Content-Security-Policy = %q, want %q", kind, policy, shell_resource_policy)
		}
	}
}

// TestResourceGuardSandboxesAnUntypedEncodedBody: an encoded body cannot be
// sniffed, and a browser sniffs it once decoded, so it stays untyped and is
// sandboxed.
func TestResourceGuardSandboxesAnUntypedEncodedBody(t *testing.T) {
	sent := resource_guard_sent(t, "/evil/git/page", func(c *gin.Context) {
		c.Header("Content-Encoding", "gzip")
		c.Writer.WriteString("\x1f\x8b\x08\x00\x00\x00\x00\x00")
	})
	if kind := sent.Get("Content-Type"); kind != "" {
		t.Errorf("Content-Type = %q, want none: the guard typed bytes it cannot read", kind)
	}
	if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
		t.Errorf("Content-Security-Policy = %q, want %q", policy, shell_resource_policy)
	}
}

// TestResourceGuardLeavesADownloadAlone: a response the browser saves never
// becomes a document.
func TestResourceGuardLeavesADownloadAlone(t *testing.T) {
	sent := resource_guard_sent(t, "/repo/-/attachments/page", func(c *gin.Context) {
		c.Header("Content-Type", "text/html")
		c.Header("Content-Disposition", `Attachment; filename="page.html"`)
		c.Writer.WriteString("<html></html>")
	})
	if policy := sent.Get("Content-Security-Policy"); policy != "" {
		t.Errorf("Content-Security-Policy = %q, want none for a download", policy)
	}
}

// TestResourceGuardLeavesInertTypesAlone: inline media, opaque bytes and git's
// protocol keep their unsandboxed answers; a PDF under a sandbox does not render.
func TestResourceGuardLeavesInertTypesAlone(t *testing.T) {
	for _, kind := range []string{"image/png", "image/jpeg; charset=binary", "video/mp4", "audio/mpeg", "application/pdf", "application/octet-stream", "application/x-git-upload-pack-advertisement", "application/x-git-receive-pack-result"} {
		sent := resource_guard_sent(t, "/repo/git/info/refs", func(c *gin.Context) {
			c.Header("Content-Type", kind)
			c.Writer.WriteString("bytes")
		})
		if policy := sent.Get("Content-Security-Policy"); policy != "" {
			t.Errorf("%s: Content-Security-Policy = %q, want none", kind, policy)
		}
	}
}

// TestResourceGuardLeavesBodilessStatusesAlone: a 304 carries no type, and its
// headers would join the cached response's, sandboxing a PDF that was not.
func TestResourceGuardLeavesBodilessStatusesAlone(t *testing.T) {
	for _, status := range []int{http.StatusNotModified, http.StatusNoContent} {
		sent := resource_guard_sent(t, "/repo/-/attachments/file", func(c *gin.Context) {
			c.Status(status)
			c.Writer.WriteHeaderNow()
		})
		if policy := sent.Get("Content-Security-Policy"); policy != "" {
			t.Errorf("status %d: Content-Security-Policy = %q, want none", status, policy)
		}
	}
}

// TestResourceGuardJudgesAFlush: a flush sends the header block before any
// body, so it is judged there.
func TestResourceGuardJudgesAFlush(t *testing.T) {
	sent := resource_guard_sent(t, "/evil/git/page", func(c *gin.Context) {
		c.Header("Content-Type", "text/html")
		c.Writer.Flush()
		c.Writer.WriteString("<html></html>")
	})
	if policy := sent.Get("Content-Security-Policy"); policy != shell_resource_policy {
		t.Errorf("Content-Security-Policy = %q, want %q: the header block went out on the flush unjudged", policy, shell_resource_policy)
	}
}

// TestResourceGuardKeepsTheResponsePolicy: the sandbox is added beside a policy
// the response already carries, never in place of it.
func TestResourceGuardKeepsTheResponsePolicy(t *testing.T) {
	sent := resource_guard_sent(t, "/evil/git/logo", func(c *gin.Context) {
		c.Header("Content-Type", "image/svg+xml")
		c.Header("Content-Security-Policy", svg_content_policy)
		c.Writer.WriteString("<svg/>")
	})
	policies := sent.Values("Content-Security-Policy")
	if len(policies) != 2 || policies[0] != svg_content_policy || policies[1] != shell_resource_policy {
		t.Errorf("Content-Security-Policy = %q, want %q then %q", policies, svg_content_policy, shell_resource_policy)
	}
}
