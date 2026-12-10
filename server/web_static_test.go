package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// web_static_context builds a request context for the static-file helpers,
// with the client's validator when etag is set.
func web_static_context(t *testing.T, etag string) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/asset.js", nil)
	if etag != "" {
		c.Request.Header.Set("If-None-Match", etag)
	}
	return c, w
}

// A conditional hit is answered by the helper itself, and the caller is told
// so: the 304 is already on the wire and the body must not be produced.
func TestWebCacheStaticAnswersTheConditionalRequest(t *testing.T) {
	saved := web_cache
	web_cache = true
	defer func() { web_cache = saved }()
	file := filepath.Join(t.TempDir(), "asset.js")
	if err := os.WriteFile(file, []byte("console.log(1)"), 0o644); err != nil {
		t.Fatal(err)
	}

	c, w := web_static_context(t, "")
	if web_cache_static(c, file, "revalidate") {
		t.Fatal("a request without If-None-Match was reported as answered")
	}
	etag := w.Header().Get("ETag")
	if etag == "" {
		t.Fatal("no ETag on the first answer, so the test proves nothing")
	}
	if c.IsAborted() {
		t.Fatal("the first request was aborted")
	}

	c, w = web_static_context(t, etag)
	if !web_cache_static(c, file, "revalidate") {
		t.Fatal("a matching If-None-Match was not reported as answered")
	}
	if w.Code != http.StatusNotModified {
		t.Errorf("conditional hit answered %d, want 304", w.Code)
	}

	// The auto-detected html policy takes the same path.
	page := filepath.Join(t.TempDir(), "index.html")
	if err := os.WriteFile(page, []byte("<html></html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	c, w = web_static_context(t, "")
	web_cache_static(c, page, "")
	etag = w.Header().Get("ETag")
	c, w = web_static_context(t, etag)
	if !web_cache_static(c, page, "") || w.Code != http.StatusNotModified {
		t.Errorf("html conditional hit: answered=%v code=%d", w.Code == http.StatusNotModified, w.Code)
	}

	// A policy with no validator never answers.
	c, _ = web_static_context(t, etag)
	if web_cache_static(c, file, "immutable") {
		t.Error("the immutable policy reported a conditional answer")
	}
}

// Every content-hashed file under assets/ is kept for a year, whatever its
// type: fonts, models, sounds and images are as immutable as the scripts.
// Unhashed names, and hashed names outside assets/, still revalidate.
func TestWebCacheStaticHashedAssetsAreImmutable(t *testing.T) {
	saved := web_cache
	web_cache = true
	defer func() { web_cache = saved }()
	for path, want := range map[string]string{
		"/v/web/dist/assets/index-D6Js8WGc.js":                                     "public, max-age=31536000, immutable",
		"/v/web/dist/assets/index-DCQOSfUw.css":                                    "public, max-age=31536000, immutable",
		"/v/web/dist/assets/atkinson-hyperlegible-latin-400-italic-D-qjh7ci.woff2": "public, max-age=31536000, immutable",
		"/v/web/dist/assets/nimitz-C0JczneU.glb":                                   "public, max-age=31536000, immutable",
		"/v/web/dist/assets/flight-CGAAYRr6.wasm":                                  "public, max-age=31536000, immutable",
		"/v/web/dist/assets/moon-night-C_zo9zQa.png":                               "public, max-age=31536000, immutable",
		"/v/web/dist/assets/engine-Ab12Cd34.mp3":                                   "public, max-age=31536000, immutable",
		"/v/web/dist/assets/logo.png":                                              "public, max-age=300",
		"/v/web/dist/favicon-Ab12Cd34.png":                                         "public, max-age=300",
	} {
		c, w := web_static_context(t, "")
		web_cache_static(c, path, "")
		if got := w.Header().Get("Cache-Control"); got != want {
			t.Errorf("%s: Cache-Control %q, want %q", path, got, want)
		}
	}
}

// static_function_source returns one top-level function's text from a Go source file.
func static_function_source(t *testing.T, text, signature string) string {
	t.Helper()
	a := strings.Index(text, signature)
	if a < 0 {
		t.Fatalf("%q not found", signature)
	}
	b := strings.Index(text[a:], "\n}\n")
	if b < 0 {
		t.Fatalf("end of %q not found", signature)
	}
	return text[a : a+b]
}

// Every caller stops once the helper has answered. Pinned at source level:
// the callers sit inside web_action, which a unit test does not drive. The
// Open Graph page path is not a caller: it bakes the requester's theme into
// the page, so no file validator may answer for it (web_opengraph_theme_test).
func TestStaticCallersStopAfterAConditionalAnswer(t *testing.T) {
	source, err := os.ReadFile("web.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	calls := strings.Count(text, "web_cache_static(c, file, aa.Cache)")
	guarded := strings.Count(text, "if web_cache_static(c, file, aa.Cache) {")
	if calls != 2 || guarded != calls {
		t.Errorf("web.go: %d web_cache_static callers, %d guarded; want 2 and 2", calls, guarded)
	}
	if strings.Contains(static_function_source(t, text, "func web_serve_file_with_opengraph("), "web_cache_static(") {
		t.Error("web_serve_file_with_opengraph answers a file validator for a page that varies by requester")
	}
}

// robots.txt and the sitemap name the server by a domain of its own, never by
// a Host header naming one it does not serve: the matched hosted domain
// first, then the host the request came by where the server serves it, and
// no absolute URL at all otherwise. A [web] domain in the configuration is
// ignored.
func TestSiteHostNeverEchoesTheRequestHost(t *testing.T) {
	gin.SetMode(gin.TestMode)
	test_data_directory(t)
	setup_domains_test_schema().exec("insert into domains (domain, verified, created, updated) values ('served.example', 1, 1, 1), ('unverified.example', 0, 1, 1)")
	t.Setenv("MOCHI_WEB_DOMAIN", "configured.example")
	host := "attacker.example"
	request := func(domain string) (*gin.Context, *httptest.ResponseRecorder) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/robots.txt", nil)
		c.Request.Host = host
		if domain != "" {
			c.Set("domain_route", &route{Domain: domain})
		}
		return c, w
	}

	c, w := request("")
	web_robots(c)
	if body := w.Body.String(); strings.Contains(body, "Sitemap") || strings.Contains(body, "attacker.example") {
		t.Errorf("robots.txt with nothing configured: %q", body)
	}
	c, w = request("")
	web_sitemap(c)
	if body := w.Body.String(); strings.Contains(body, "attacker.example") || !strings.Contains(body, "<urlset") {
		t.Errorf("sitemap with nothing configured: %q", body)
	}

	c, w = request("hosted.example")
	web_robots(c)
	if body := w.Body.String(); !strings.Contains(body, "Sitemap: https://hosted.example/sitemap.xml") {
		t.Errorf("robots.txt on a hosted domain: %q", body)
	}

	host = "Served.Example:8443"
	c, w = request("")
	web_robots(c)
	if body := w.Body.String(); !strings.Contains(body, "Sitemap: https://served.example/sitemap.xml") {
		t.Errorf("THE POINT: robots.txt asked by a served domain: %q", body)
	}
	c, w = request("")
	web_sitemap(c)
	if body := w.Body.String(); !strings.Contains(body, "<loc>https://served.example/</loc>") {
		t.Errorf("THE POINT: sitemap asked by a served domain: %q", body)
	}
	c, w = request("hosted.example")
	web_robots(c)
	if body := w.Body.String(); !strings.Contains(body, "https://hosted.example/") {
		t.Errorf("the matched domain should win over the request's host: %q", body)
	}

	for _, host = range []string{"unverified.example", "localhost", "configured.example"} {
		c, w = request("")
		web_robots(c)
		if body := w.Body.String(); strings.Contains(body, "Sitemap") {
			t.Errorf("THE POINT: %s is no domain the server serves, yet robots.txt names it: %q", host, body)
		}
	}
}
