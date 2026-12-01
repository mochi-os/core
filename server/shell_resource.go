// Mochi server: resource-route response guard
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The shell exempts attachment and git URLs so they reach the browser as
// top-level responses, and an app's one-shot redirector (/-/redirect), whose
// 302 to a server-vetted off-origin URL the sandboxed iframe cannot follow.
// Apps author their own paths and can name an action to match. The guard fixes
// the consequence: a resource-route response gets a sandbox CSP unless what it
// sends cannot become a document, whatever the headers say.

package main

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// shell_resource_policy is the sandbox with no allow-* tokens: opaque origin,
// no script execution, no form submission. Matches what the shell's iframe
// withholds, which is what the exemption skipped.
const shell_resource_policy = "sandbox"

// shell_redirect_policy is the sandbox a page on a /-/redirect path gets: the
// same, but a form may be submitted. A redirector that asks before it sends
// the browser on, as the Comptroller's Stripe consent page does, confirms
// with a POST so that no link can do it, and a bare sandbox drops the
// submission silently. Without script a form only goes when someone presses
// it, as a link does, and from the opaque origin it posts cross-site, so no
// SameSite cookie goes with it.
const shell_redirect_policy = "sandbox allow-forms"

// shell_redirect_path reports whether a path is an app's redirector or the
// action a page of it submits its form to, whose answer may be that page
// shown again.
func shell_redirect_path(path string) bool {
	return strings.HasSuffix(path, "/-/redirect") || strings.HasSuffix(path, "/-/redirect/confirm")
}

// shell_resource_policy_for is the sandbox a resource path's documents get.
func shell_resource_policy_for(path string) string {
	if shell_redirect_path(path) {
		return shell_redirect_policy
	}
	return shell_resource_policy
}

// shell_resource_path reports whether a path takes the resource exemption. Used
// by both shell_wrap_candidate and the guard below, so the exemption and its
// mitigation cannot drift apart.
func shell_resource_path(path string) bool {
	return strings.Contains(path, "/-/attachments/") || strings.Contains(path, "/git/") || shell_redirect_path(path)
}

// shell_resource_protocol is git's own smart-protocol types, which git answers
// on its /git/ paths and no browser renders.
var shell_resource_protocol = map[string]bool{
	"application/x-git-upload-pack-advertisement":  true,
	"application/x-git-upload-pack-result":         true,
	"application/x-git-receive-pack-advertisement": true,
	"application/x-git-receive-pack-result":        true,
}

// shell_resource_inert reports whether a response cannot become a document
// that runs script in the response's own origin: a download, the media
// content_type_inline renders, opaque bytes, or git's protocol. Every other
// type, an empty one included, can: HTML, SVG, any XML type through elements in
// the XHTML namespace, and whatever a browser makes of a type it does not know.
func shell_resource_inert(header http.Header) bool {
	disposition, _, _ := strings.Cut(header.Get("Content-Disposition"), ";")
	if strings.EqualFold(strings.TrimSpace(disposition), "attachment") {
		return true
	}
	base := content_type_base(header.Get("Content-Type"))
	return content_type_inline(base) || base == "application/octet-stream" || shell_resource_protocol[base]
}

// web_resource_guard wraps the writer for requests on a resource-exempt path so
// the response's own content type decides whether it needs sandboxing.
func web_resource_guard(c *gin.Context) {
	if !shell_resource_path(c.Request.URL.Path) {
		c.Next()
		return
	}
	c.Writer = &resource_writer{ResponseWriter: c.Writer, policy: shell_resource_policy_for(c.Request.URL.Path)}
	c.Next()
}

// resource_writer applies the policy when the header block is actually sent -
// WriteHeaderNow, Flush and the first Write. NOT on WriteHeader: gin only
// records the status there, and c.Redirect sets Content-Type after
// c.Status(302).
type resource_writer struct {
	gin.ResponseWriter
	applied bool
	policy  string
}

// Unwrap hands the ResponseController the writer underneath - see the same
// method on compress_writer. Both wrappers embed the gin.ResponseWriter
// interface, which does not declare Unwrap, so neither exposed one.
func (w *resource_writer) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// apply judges the response as it will be sent. A body written with no type is
// typed here as net/http would type it, from its first bytes, so the type
// judged is the type the browser gets; an encoded one cannot be read that way
// and stays untyped, so it is sandboxed. A status that carries no body is left
// alone: there is nothing to render, and a 304's headers would join the cached
// response's.
func (w *resource_writer) apply(data []byte) {
	if w.applied {
		return
	}
	w.applied = true
	status := w.Status()
	if status < http.StatusOK || status == http.StatusNoContent || status == http.StatusNotModified {
		return
	}
	header := w.Header()
	if header.Get("Content-Type") == "" && header.Get("Content-Encoding") == "" && len(data) > 0 {
		header.Set("Content-Type", http.DetectContentType(data))
	}
	if !shell_resource_inert(header) {
		policy := w.policy
		if policy == "" {
			policy = shell_resource_policy
		}
		header.Add("Content-Security-Policy", policy)
	}
}

func (w *resource_writer) WriteHeader(code int) {
	w.ResponseWriter.WriteHeader(code)
}

func (w *resource_writer) WriteHeaderNow() {
	w.apply(nil)
	w.ResponseWriter.WriteHeaderNow()
}

func (w *resource_writer) Flush() {
	w.apply(nil)
	w.ResponseWriter.Flush()
}

func (w *resource_writer) Write(data []byte) (int, error) {
	w.apply(data)
	return w.ResponseWriter.Write(data)
}

func (w *resource_writer) WriteString(s string) (int, error) {
	if !w.applied {
		w.apply([]byte(s))
	}
	return w.ResponseWriter.WriteString(s)
}
