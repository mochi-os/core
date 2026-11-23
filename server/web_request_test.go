// Mochi server: the inputs a route gives an action, and the headers a TLS
// request is answered with
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// What the route matched is what the action reads: a JSON body key named
// after a path parameter does not replace it. Core judges an entity-bound
// token against the identifier in the URL, so a body that repointed the
// parameter reached the action as an entity the token was never checked for.
func TestPathParametersWinOverBodyKeys(t *testing.T) {
	load_core_labels()
	app := request_app(t, "def action_item(a):\n    return {\"item\": a.input(\"item\"), \"other\": a.input(\"other\")}\n", map[string]AppAction{
		"-/item/:item": {Function: "action_item", Public: true},
	})
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/requesttest/-/item/routed", strings.NewReader(`{"item":"replaced","other":"kept"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("Accept", "application/json")
	web_action(c, app, "-/item/routed", nil, routing_class)

	body := w.Body.String()
	if w.Code != http.StatusOK || !strings.Contains(body, `"other":"kept"`) {
		t.Fatalf("the action did not run with its body: %d %s", w.Code, body)
	}
	if !strings.Contains(body, `"item":"routed"`) {
		t.Errorf("THE POINT: a.input(\"item\") answered the body's value, not the path's: %s", body)
	}
}

// A response to a request that arrived over TLS tells the browser to keep to
// TLS for a year, for this host alone; one over plain HTTP does not, as a
// browser would ignore it there.
func TestTransportSecurityOnTlsResponses(t *testing.T) {
	gin.SetMode(gin.TestMode)
	answer := func(secure bool) string {
		engine := gin.New()
		engine.Use(web_security_headers)
		engine.GET("/", func(c *gin.Context) { c.Status(http.StatusOK) })
		request := httptest.NewRequest("GET", "/", nil)
		if secure {
			request.TLS = &tls.ConnectionState{}
		}
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		return recorder.Header().Get("Strict-Transport-Security")
	}
	if got := answer(true); got != "max-age=31536000" {
		t.Errorf("THE POINT: a TLS response carried Strict-Transport-Security %q, want max-age=31536000 and no more", got)
	}
	if got := answer(false); got != "" {
		t.Errorf("a plain HTTP response carried Strict-Transport-Security %q", got)
	}
}
