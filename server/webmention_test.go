// Mochi server: Webmention tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	xhtml "golang.org/x/net/html"
)

// create_webmention_test_env is the WebSub environment with a feed entity of
// alice's whose class the test app handles.
func create_webmention_test_env(t *testing.T) (*User, *App, *websub_calls) {
	t.Helper()
	alice, a, calls := create_websub_test_env(t)
	db_open("db/users.db").exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values ('wmfeed1', 'private', 'wmfp00001', ?, '', 'wmfeed', 'Notes', 'public', '', 0)", alice.UID)
	networks_database().exec("delete from webmentions")
	return alice, a, calls
}

// A webmention_pages serves the pages a test names, by path, and records the
// mentions its endpoint is sent.
type webmention_pages struct {
	server   *httptest.Server
	lock     sync.Mutex
	pages    map[string]webmention_page
	mentions []url.Values
	status   int
}

type webmention_page struct {
	status  int
	kind    string
	headers map[string]string
	body    string
}

func create_webmention_pages(t *testing.T) *webmention_pages {
	p := &webmention_pages{pages: map[string]webmention_page{}, status: http.StatusAccepted}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.lock.Lock()
		defer p.lock.Unlock()
		if r.Method == http.MethodPost {
			r.ParseForm()
			r.PostForm.Set("endpoint", r.URL.Path)
			p.mentions = append(p.mentions, r.PostForm)
			w.WriteHeader(p.status)
			return
		}
		page, found := p.pages[r.URL.Path]
		if !found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		for k, v := range page.headers {
			w.Header().Add(k, strings.ReplaceAll(v, "{base}", p.server.URL))
		}
		kind := page.kind
		if kind == "" {
			kind = "text/html; charset=utf-8"
		}
		w.Header().Set("Content-Type", kind)
		if page.status != 0 {
			w.WriteHeader(page.status)
		}
		io.WriteString(w, strings.ReplaceAll(page.body, "{base}", p.server.URL))
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *webmention_pages) set(path string, page webmention_page) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.pages[path] = page
}

func (p *webmention_pages) received() []url.Values {
	p.lock.Lock()
	defer p.lock.Unlock()
	return append([]url.Values{}, p.mentions...)
}

// webmention_mention sends a mention to alice's feed's endpoint.
func webmention_mention(source string, target string) int {
	return websub_request("POST", "/webmention/wmfeed1", url.Values{"source": {source}, "target": {target}}, nil, "").Code
}

// TestWebmentionReceive: a mention of a page here is accepted and checked
// afterwards; a source that links to the target arrives with its h-entry's
// author, text, address, time and kind; one that no longer links, or is gone,
// arrives as a deletion; one that cannot be reached waits and is tried again;
// a mention of a page elsewhere, of a page by itself, or for no entity, is
// refused, as is every mention with the networks off.
func TestWebmentionReceive(t *testing.T) {
	_, _, calls := create_webmention_test_env(t)
	blog := create_webmention_pages(t)
	// Every source here is on one host and sent from one address, more of
	// them in a minute than a sender's share (TestWebmentionSourceIsAStrangers).
	saved_unverified := network_unverified
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	t.Cleanup(func() { network_unverified = saved_unverified })
	target := "https://example.com/feeds/wmfp00001/post1"
	blog.set("/reply", webmention_page{body: `<html><head><title>A reply</title></head><body>
<article class="h-entry">
  <p class="p-author h-card"><a class="u-url p-name" href="/about">Carol</a><img class="u-photo" src="/carol.jpg"></p>
  <p>In reply to <a class="u-in-reply-to" href="` + target + `#top">the post</a></p>
  <div class="e-content">I   agree
  entirely.</div>
  <a class="u-url" href="{base}/reply"><time class="dt-published" datetime="2026-10-20T12:00:00Z">today</time></a>
</article></body></html>`})
	source := blog.server.URL + "/reply"
	if code := webmention_mention(source, target); code != http.StatusAccepted {
		t.Fatalf("THE POINT: the mention = %d", code)
	}
	if calls.count("webmention/receive") != 0 {
		t.Fatal("THE POINT: the mention was believed before it was checked")
	}
	webmention_work()
	got := calls.last("webmention/receive")
	if got == nil {
		t.Fatal("THE POINT: the checked mention never reached the app")
	}
	if domain, given := got[app_call_domain]; given {
		t.Errorf("THE POINT: the mention for an entity no domain routes to was handed over for the domain %v, the target's, which its sender chose", domain)
	}
	for k, v := range got {
		if sl_encode(v) == nil {
			t.Errorf("THE POINT: the mention's %s (%T) cannot reach the app's Starlark", k, v)
		}
	}
	author, _ := got["author"].(map[string]any)
	if got["source"] != source || got["target"] != target || got["entity"] != "wmfeed1" || got["deleted"] != false || got["kind"] != "reply" || got["content"] != "I agree entirely." || got["url"] != source || got["published"] != int64(1792497600) {
		t.Errorf("THE POINT: the mention = %v", got)
	}
	if author["name"] != "Carol" || author["url"] != blog.server.URL+"/about" || author["photo"] != blog.server.URL+"/carol.jpg" {
		t.Errorf("THE POINT: the author = %v", author)
	}
	if held, _ := networks_database().exists("select 1 from webmentions"); held {
		t.Error("THE POINT: a checked mention stayed queued")
	}

	blog.set("/like", webmention_page{body: `<div class="h-entry"><a class="u-like-of" href="` + target + `">liked</a></div>`})
	webmention_mention(blog.server.URL+"/like", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["kind"] != "like" || got["author"].(map[string]any)["name"] != "127.0.0.1" {
		t.Errorf("THE POINT: a like with no author = %v", got)
	}

	blog.set("/plain", webmention_page{body: `<html><head><title>Notes on things</title></head><body><p>See <a href="` + target + `">this</a>.</p></body></html>`})
	webmention_mention(blog.server.URL+"/plain", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["kind"] != "mention" || got["content"] != "Notes on things" || got["deleted"] != false {
		t.Errorf("THE POINT: a page with no h-entry = %v", got)
	}

	blog.set("/reply", webmention_page{body: `<div class="h-entry"><div class="e-content">Changed my mind.</div></div>`})
	webmention_mention(source, target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["deleted"] != true || got["source"] != source {
		t.Errorf("THE POINT: a source that no longer links = %v", got)
	}
	blog.set("/reply", webmention_page{status: http.StatusGone})
	gone := calls.count("webmention/receive")
	webmention_mention(source, target)
	webmention_work()
	if got := calls.last("webmention/receive"); calls.count("webmention/receive") != gone+1 || got["deleted"] != true {
		t.Errorf("THE POINT: a source that is gone = %v", got)
	}

	blog.set("/plain-author", webmention_page{body: `<div class="h-entry"><span class="p-author"><a class="u-url" href="/dave">Dave</a></span><p>See <a href="` + target + `">this</a></p></div>`})
	webmention_mention(blog.server.URL+"/plain-author", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["url"] != blog.server.URL+"/plain-author" || got["author"].(map[string]any)["name"] != "Dave" {
		t.Errorf("THE POINT: an author's own address was taken for the entry's: %v", got)
	}

	// A source that redirects is read where it ends, and the app is told
	// that address (final), so it judges what the page claims on the page
	// read; one that did not redirect is told none, as an app that predates
	// the field takes it.
	if _, given := calls.last("webmention/receive")["final"]; given {
		t.Error("THE POINT (final): a mention whose source did not redirect was told a final address")
	}
	blog.set("/jump", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": "{base}/landed"}})
	blog.set("/landed", webmention_page{body: `<div class="h-entry"><span class="p-author"><a class="u-url" href="/erin">Erin</a></span><p>See <a href="` + target + `">this</a></p></div>`})
	webmention_mention(blog.server.URL+"/jump", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/jump" || got["final"] != blog.server.URL+"/landed" || got["author"].(map[string]any)["name"] != "Erin" {
		t.Errorf("THE POINT (final): a source that redirected = %v", got)
	}
	if got := calls.last("webmention/receive"); got["url"] != blog.server.URL+"/landed" {
		t.Errorf("THE POINT (entry): an entry naming no address of its own was given the source's, not the page read's: %v", got["url"])
	}
	blog.set("/café", webmention_page{body: `<div class="h-entry"><p>See <a href="` + target + `">this</a></p></div>`})
	webmention_mention(blog.server.URL+"/café", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/café" || got["deleted"] != false {
		t.Fatalf("CONTROL (encoded): a source Go writes in its own encoding = %v", got)
	} else if final, given := got["final"]; given {
		t.Errorf("THE POINT (encoded): a source that did not redirect was told a final address, %v, for being written in another encoding", final)
	}
	blog.set("/moved", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": "{base}/vanished"}})
	webmention_mention(blog.server.URL+"/moved", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/moved" || got["deleted"] != true || got["final"] != blog.server.URL+"/vanished" {
		t.Errorf("THE POINT (deletion): a deletion read where the source redirected did not name the page that is gone: %v", got)
	}
	far := calls.count("webmention/receive")
	blog.set("/far", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": "{base}/" + strings.Repeat("a", 2100)}})
	webmention_mention(blog.server.URL+"/far", target)
	webmention_work()
	if calls.count("webmention/receive") != far {
		t.Errorf("THE POINT (long): a redirect to an address longer than any core hands an app was handed over: %v", calls.last("webmention/receive")["final"])
	}
	elsewhere := strings.Replace(blog.server.URL, "127.0.0.1", "localhost", 1)
	blog.set("/hop", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": elsewhere + "/titled"}})
	blog.set("/titled", webmention_page{body: `<html><head><title>Elsewhere</title></head><body><p>See <a href="` + target + `">this</a>.</p></body></html>`})
	webmention_mention(blog.server.URL+"/hop", target)
	webmention_work()
	if got := calls.last("webmention/receive"); got["final"] != elsewhere+"/titled" || got["content"] != "Elsewhere" {
		t.Fatalf("CONTROL (host): a source redirecting to another host = %v", got)
	} else if got["author"].(map[string]any)["name"] != "localhost" {
		t.Errorf("THE POINT (host): a page naming no author was given the source's host, not the page read's: %v", got["author"])
	}

	before := calls.count("webmention/receive")
	blog.set("/down", webmention_page{status: http.StatusServiceUnavailable})
	webmention_mention(blog.server.URL+"/down", target)
	webmention_work()
	row, _ := networks_database().row("select attempts, next from webmentions where source=?", blog.server.URL+"/down")
	if calls.count("webmention/receive") != before || row == nil || row_int(row, "attempts") != 1 || row_int(row, "next") <= now() {
		t.Errorf("THE POINT: a source that could not be reached = %v, %d calls", row, calls.count("webmention/receive")-before)
	}

	if code := webmention_mention(source, "https://elsewhere.example/post"); code != http.StatusBadRequest {
		t.Errorf("THE POINT: a mention of a page elsewhere = %d", code)
	}
	if code := webmention_mention(target+"#a", target); code != http.StatusBadRequest {
		t.Errorf("THE POINT: a page mentioning itself = %d", code)
	}
	for _, itself := range []string{"https://EXAMPLE.com/feeds/wmfp00001/post1", "https://example.com:443/feeds/wmfp00001/post1", target + "/", "HTTPS://example.com/feeds/wmfp00001/post1"} {
		if code := webmention_mention(itself, target); code != http.StatusBadRequest {
			t.Errorf("THE POINT (spelling): a page mentioning itself as %q = %d", itself, code)
		}
	}
	if code := websub_request("POST", "/webmention/nobody", url.Values{"source": {source}, "target": {target}}, nil, "").Code; code != http.StatusNotFound {
		t.Errorf("THE POINT: a mention for no entity = %d", code)
	}
	if code := websub_request("GET", "/webmention/wmfeed1", nil, nil, "").Code; code != http.StatusMethodNotAllowed {
		t.Errorf("a GET of the endpoint = %d", code)
	}
}

// TestWebmentionSend: a page here names the pages it links to; each target's
// endpoint is found in its Link header, else its first webmention link or
// anchor, resolved against it (an empty one the page itself), and told; a
// target with no endpoint is told nothing; an endpoint that fails waits and
// is tried again; a source not on this server is refused.
func TestWebmentionSend(t *testing.T) {
	alice, a, _ := create_webmention_test_env(t)
	thread := create_test_thread(alice, a)
	sites := create_webmention_pages(t)
	sites.set("/headed", webmention_page{headers: map[string]string{"Link": `</endpoint/one>; rel="webmention"`}, body: `<html></html>`})
	sites.set("/linked", webmention_page{body: `<html><head><link rel="stylesheet" href="/s.css"><link rel="webmention" href="/endpoint/two"></head><body><a rel="webmention" href="/wrong">x</a></body></html>`})
	sites.set("/anchored", webmention_page{body: `<html><body><a rel="nofollow webmention" href="">here</a></body></html>`})
	sites.set("/silent", webmention_page{body: `<html><body>no endpoint</body></html>`})
	source := "https://example.com/feeds/wmfp00001/post1"
	targets := sl.NewList([]sl.Value{sl.String(sites.server.URL + "/headed"), sl.String(sites.server.URL + "/linked"), sl.String(sites.server.URL + "/anchored"), sl.String(sites.server.URL + "/silent"), sl.String(sites.server.URL + "/headed#again"), sl.String(source)})
	value, err := api_webmention_send(thread, sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String(source), targets}, nil)
	if err != nil || value != sl.MakeInt(4) {
		t.Fatalf("THE POINT: queued %v %v, not each page once", value, err)
	}
	webmention_work()
	told := map[string]string{}
	for _, m := range sites.received() {
		if m.Get("source") != source {
			t.Errorf("THE POINT: a mention named %q as its source", m.Get("source"))
		}
		told[m.Get("target")] = m.Get("endpoint")
	}
	for page, endpoint := range map[string]string{"/headed": "/endpoint/one", "/linked": "/endpoint/two", "/anchored": "/anchored"} {
		if told[sites.server.URL+page] != endpoint {
			t.Errorf("THE POINT: %s was not told at %s; told %v", page, endpoint, told)
		}
	}
	if len(told) != 3 {
		t.Errorf("THE POINT: the page with no endpoint was told: %v", told)
	}

	sites.lock.Lock()
	sites.status = http.StatusInternalServerError
	sites.lock.Unlock()
	api_webmention_send(thread, sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String(source), sl.NewList([]sl.Value{sl.String(sites.server.URL + "/headed")})}, nil)
	webmention_work()
	if row, _ := networks_database().row("select attempts from webmentions where direction='sent'"); row == nil || row_int(row, "attempts") != 1 {
		t.Errorf("THE POINT: a mention its endpoint failed was not kept to try again: %v", row)
	}

	if _, err := api_webmention_send(thread, sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String("https://elsewhere.example/page"), targets}, nil); err == nil {
		t.Error("THE POINT: a mention was sent for a page elsewhere")
	}
}

// TestWebmentionEndpoint: an entity's endpoint is under the address of the
// domain the request came by, for its owner's app alone; asked with no
// request, and no public URL set, there is none.
func TestWebmentionEndpoint(t *testing.T) {
	alice, a, _ := create_webmention_test_env(t)
	thread := create_test_thread(alice, a)
	if value, err := api_webmention_endpoint(thread, sl.NewBuiltin("mochi.webmention.endpoint", nil), sl.Tuple{sl.String("wmfp00001")}, nil); err != nil || value != sl.String("") {
		t.Errorf("THE POINT: the endpoint with no request = %v %v", value, err)
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "https://example.com/feeds/", nil)
	thread.SetLocal("action", &Action{web: c})
	value, err := api_webmention_endpoint(thread, sl.NewBuiltin("mochi.webmention.endpoint", nil), sl.Tuple{sl.String("wmfp00001")}, nil)
	if err != nil || value != sl.String("https://example.com/webmention/wmfeed1") {
		t.Errorf("THE POINT: the endpoint = %v %v", value, err)
	}
	if value, err := api_webmention_endpoint(create_test_thread(&User{UID: "u-bob"}, a), sl.NewBuiltin("mochi.webmention.endpoint", nil), sl.Tuple{sl.String("wmfeed1")}, nil); err != nil || value != sl.String("") {
		t.Errorf("THE POINT: another user was given alice's endpoint: %v %v", value, err)
	}
	if _, err := api_webmention_endpoint(create_test_thread(alice, apps["bare1"]), sl.NewBuiltin("mochi.webmention.endpoint", nil), sl.Tuple{sl.String("wmfeed1")}, nil); err == nil {
		t.Error("THE POINT: an app with nowhere for mentions to go was given an endpoint")
	}
}

// TestOpengraphEntry: a page's entry is an h-entry with its author, its text
// sanitised, and its address and time; the links a page declares go out as
// Link headers too.
func TestOpengraphEntry(t *testing.T) {
	entry := opengraph_entry(map[string]any{"content": `<p>See <a href="https://blog.example/">this</a></p><script>alert(1)</script>`, "author": "Alice & co", "url": "https://example.com/feeds/x/p1", "published": int64(1792497600)})
	for _, want := range []string{`<article class="h-entry">`, `<span class="p-name">Alice &amp; co</span>`, `<a href="https://blog.example/"`, `<a class="u-url" href="https://example.com/feeds/x/p1">`, `datetime="2026-10-20T12:00:00Z"`} {
		if !strings.Contains(entry, want) {
			t.Errorf("THE POINT: the entry lacks %s: %s", want, entry)
		}
	}
	if strings.Contains(entry, "<script") {
		t.Errorf("THE POINT: the entry carries a script: %s", entry)
	}
	if opengraph_entry(map[string]any{"author": "x"}) != "" {
		t.Error("an entry with no text was drawn")
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	opengraph_headers(c, []any{map[string]any{"rel": "webmention", "href": "https://example.com/webmention/e1"}, map[string]any{"rel": "me", "href": "javascript:alert(1)"}})
	if got := w.Header().Values("Link"); len(got) != 1 || got[0] != `<https://example.com/webmention/e1>; rel="webmention"` {
		t.Errorf("THE POINT: the Link headers = %v", got)
	}
}

// TestOpengraphPlace: a page's entry goes beside the app's root, hidden, and
// the root stays empty - an app mounts only into an empty root, so an entry
// inside it kept a feed post's page from starting. Core's own Webmention
// receiver still reads the entry where it now sits.
func TestOpengraphPlace(t *testing.T) {
	page := `<html><head><title>Notes</title></head><body><div id="root"></div><script src="./assets/index.js"></script></body></html>`
	entry := opengraph_entry(map[string]any{"content": `<p>See <a href="https://blog.example/">this</a></p>`, "author": "Alice", "url": "https://example.com/feeds/x/p1"})
	got := opengraph_place(page, entry)
	if !strings.Contains(got, `<div id="root"></div>`) {
		t.Fatalf("THE POINT: the app's root is not empty: %s", got)
	}
	if !strings.Contains(got, `<div hidden>`+entry+`</div><div id="root"></div>`) {
		t.Errorf("the entry is not hidden beside the root: %s", got)
	}
	document, err := xhtml.Parse(strings.NewReader(got))
	if err != nil {
		t.Fatal(err)
	}
	base, _ := url.Parse("https://example.com/feeds/x/p1")
	read := webmention_entry(document, base, "https://example.com/feeds/x/p1", "https://blog.example/")
	if read["content"] != "See this" || read["author"].(map[string]any)["name"] != "Alice" {
		t.Errorf("the receiver no longer reads the entry: %v", read)
	}
	if opengraph_place(page, "") != page {
		t.Error("a page with no entry was changed")
	}
}

// TestLinkValues: a Link header's links, each with its relations.
func TestLinkValues(t *testing.T) {
	links := link_values(`<https://a.example/>; rel="hub", <https://b.example/x?y=1;z>; rel="self alternate"; type="application/rss+xml"`)
	if len(links) != 2 || links[0].href != "https://a.example/" || !links[0].relation("hub") || links[1].href != "https://b.example/x?y=1;z" || !links[1].relation("self") || !links[1].relation("alternate") {
		t.Errorf("THE POINT: the links = %+v", links)
	}
}

// TestTextLinks: the addresses a text links to, written as links or bare, in
// order and each once, and nothing that is not a web address.
func TestTextLinks(t *testing.T) {
	got := text_links("See [the post](https://blog.example/a) and https://other.example/b, then [again](https://blog.example/a) and [mail](mailto:x@example.com) and [here](/relative).")
	if len(got) != 2 || got[0] != "https://blog.example/a" || got[1] != "https://other.example/b" {
		t.Errorf("THE POINT: the links = %v", got)
	}
}

// TestWebmentionResent: a mention sent again while it is being checked stays
// queued, to be checked afresh, rather than going with the check before it.
func TestWebmentionResent(t *testing.T) {
	_, _, calls := create_webmention_test_env(t)
	target := "https://example.com/feeds/wmfp00001/post1"
	release := make(chan struct{})
	held := make(chan struct{}, 1)
	blog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		held <- struct{}{}
		<-release
		io.WriteString(w, `<a href="`+target+`">x</a>`)
	}))
	t.Cleanup(blog.Close)
	webmention_mention(blog.URL+"/page", target)
	done := make(chan struct{})
	go func() {
		webmention_work()
		close(done)
	}()
	<-held
	webmention_mention(blog.URL+"/page", target)
	close(release)
	<-done
	if calls.count("webmention/receive") != 1 {
		t.Fatalf("the first check reached the app %d times", calls.count("webmention/receive"))
	}
	if row, _ := networks_database().row("select attempts, next from webmentions where source=?", blog.URL+"/page"); row == nil || row_int(row, "next") > now() {
		t.Errorf("THE POINT: the mention sent again during its check went with it: %v", row)
	}
}

// TestWebmentionSourceIsAStrangers is #30: a received mention's source is its
// sender's choice, so it is fetched as a stranger's request, on the budget
// for the requests strangers cause and the share of the address the mention
// came from, never on the budget the server's own requests to the host draw
// on; one the sender's share holds back waits to be tried again, while
// another address's is fetched. A source that links to the target gives back
// nothing it took: a link says nothing of who sent the mention, and gave any
// page linking here a way to have its host fetched without end from one
// address. A mention held back was never fetched, so it waits for the share
// spending none of its attempts: a relay's burst of mentions, whose sources
// share a host, is fetched as the share allows rather than given up.
func TestWebmentionSourceIsAStrangers(t *testing.T) {
	_, _, calls := create_webmention_test_env(t)
	blog := create_webmention_pages(t)
	target := "https://example.com/feeds/wmfp00001/post1"
	for _, path := range []string{"/one", "/two"} {
		blog.set(path, webmention_page{body: `<p>Nothing here.</p>`})
	}
	for _, path := range []string{"/three", "/four", "/five"} {
		blog.set(path, webmention_page{body: `<p>See <a href="` + target + `">this</a>.</p>`})
	}
	saved_host, saved_provoked, saved_share, saved_unverified := rate_limit_host, rate_limit_provoked, network_share, network_unverified
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	network_share = 1
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() {
		rate_limit_host, rate_limit_provoked, network_share, network_unverified = saved_host, saved_provoked, saved_share, saved_unverified
	})
	address, _ := url.Parse(blog.server.URL)
	if !rate_limit_host.allow(url_host(address.Hostname())) {
		t.Fatal("CONTROL: the server's own budget for the host was spent before the test spent it")
	}
	mention := func(from string, path string) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/webmention/wmfeed1", strings.NewReader(url.Values{"source": {blog.server.URL + path}, "target": {target}}.Encode()))
		c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		c.Request.Host = "example.com"
		c.Request.RemoteAddr = from + ":1234"
		webmention_route(c)
		if w.Code != http.StatusAccepted {
			t.Fatalf("CONTROL: the mention of %s from %s = %d", path, from, w.Code)
		}
	}
	mention("192.0.2.1", "/one")
	mention("192.0.2.1", "/two")
	mention("192.0.2.2", "/three")
	mention("192.0.2.3", "/four")
	mention("192.0.2.3", "/five")
	webmention_work()

	sources := map[string]bool{}
	calls.lock.Lock()
	for i, function := range calls.calls {
		if source, _ := calls.args[i]["source"].(string); function == "webmention/receive" {
			sources[strings.TrimPrefix(source, blog.server.URL)] = true
		}
	}
	calls.lock.Unlock()
	if !sources["/three"] || (sources["/one"] == sources["/two"]) {
		t.Errorf("THE POINT: the sources checked with the server's own budget for their host spent were %v, want one of the first address's and the second's", sources)
	}
	if sources["/four"] == sources["/five"] {
		t.Errorf("THE POINT: the sources checked were %v, want one of the third address's, whose sources link to the target but verify nothing", sources)
	}
	waiting, _ := networks_database().rows("select source, address, attempts, next from webmentions order by address")
	if len(waiting) != 2 || row_string(waiting[0], "address") != "192.0.2.1" || row_string(waiting[1], "address") != "192.0.2.3" {
		t.Fatalf("THE POINT: the mentions past their senders' shares were kept as %v, want one each of the first and third addresses' waiting to be tried again", waiting)
	}
	for _, row := range waiting {
		if attempts := row_int(row, "attempts"); attempts != 0 {
			t.Errorf("THE POINT: the mention of %s the share held back spent %d attempt(s), want none", row_string(row, "source"), attempts)
		}
		if next := row_int(row, "next"); next <= now() || next > now()+int64(network_unverified.window)+1 {
			t.Errorf("the mention of %s the share held back is due at %d, want once the share has room, within %d s of %d", row_string(row, "source"), next, network_unverified.window+1, now())
		}
	}
}

// TestWebmentionWaitingIsBoundedPerAddress: a mention the sender's share holds
// back waits without end, so the mentions one address may have waiting are
// bounded, an IPv6 address counting by its /64; past it a mention is refused
// for its sender to send again later, but a mention already waiting may be
// sent again, and another address's is taken.
func TestWebmentionWaitingIsBoundedPerAddress(t *testing.T) {
	create_webmention_test_env(t)
	target := "https://example.com/feeds/wmfp00001/post1"
	saved_waiting, saved_limit := webmention_waiting_maximum, rate_limit_webmention
	webmention_waiting_maximum = 2
	rate_limit_webmention = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	t.Cleanup(func() { webmention_waiting_maximum, rate_limit_webmention = saved_waiting, saved_limit })
	mention := func(from string, source string) int {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/webmention/wmfeed1", strings.NewReader(url.Values{"source": {"https://blog.example.net/" + source}, "target": {target}}.Encode()))
		c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		c.Request.Host = "example.com"
		c.Request.RemoteAddr = from
		webmention_route(c)
		return w.Code
	}
	for _, source := range []string{"one", "two"} {
		if code := mention("[2001:db8::1]:1234", source); code != http.StatusAccepted {
			t.Fatalf("CONTROL: the mention of %s = %d", source, code)
		}
	}
	if code := mention("[2001:db8::2]:1234", "three"); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a mention past its /64's waiting mentions = %d, want %d", code, http.StatusTooManyRequests)
	}
	if code := mention("[2001:db8::2]:1234", "two"); code != http.StatusAccepted {
		t.Errorf("a mention already waiting, sent again, = %d, want %d", code, http.StatusAccepted)
	}
	if code := mention("192.0.2.9:1234", "three"); code != http.StatusAccepted {
		t.Errorf("another address's mention = %d, want %d", code, http.StatusAccepted)
	}
	if n := networks_database().integer("select count(*) from webmentions where direction='received'"); n != 3 {
		t.Errorf("%d mentions waiting, want 3", n)
	}
}

// TestWebmentionDomainIsTheEntitys: a received mention is handed to the app
// for the entity's own domain, one the server serves with a route serving
// the entity - the target's where it is one of them - whichever served
// domain its sender put the target on; a route on a domain not served, or
// serving another entity, is not the entity's.
func TestWebmentionDomainIsTheEntitys(t *testing.T) {
	create_webmention_test_env(t)
	domains := db_open("db/domains.db")
	domains.exec("insert into domains (domain, verified, created, updated) values ('notes.example', 1, 1, 1), ('second.example', 1, 1, 1), ('other.example', 1, 1, 1), ('unserved.example', 0, 1, 1)")
	domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values ('unserved.example', '/', 'entity', 'wmfeed1', 'u-alice', 1, 1), ('other.example', '/', 'entity', 'somebody', 'u-root', 2, 2), ('notes.example', '/', 'entity', 'wmfp00001', 'u-alice', 3, 3), ('second.example', '/', 'entity', 'wmfeed1', 'u-alice', 4, 4)")
	for target, want := range map[string]string{
		"https://notes.example/post1":     "notes.example",
		"https://second.example/post1":    "second.example",
		"https://other.example/post1":     "notes.example",
		"https://unserved.example/post1":  "notes.example",
		"https://example.com/feeds/post1": "notes.example",
	} {
		if got := webmention_domain("wmfeed1", target); got != want {
			t.Errorf("THE POINT: a mention of %s is handed over for %q, want %q", target, got, want)
		}
	}
	if got := webmention_domain("nobody", "https://notes.example/post1"); got != "" {
		t.Errorf("a mention for no entity is handed over for %q", got)
	}
	domains.exec("delete from routes where domain in ('notes.example', 'second.example')")
	if got := webmention_domain("wmfeed1", "https://other.example/post1"); got != "" {
		t.Errorf("THE POINT: a mention for an entity no served domain routes to is handed over for %q", got)
	}
}

// TestWebmentionSendWaitsForOwnLimits: a mention whose endpoint discovery or
// post this server's own budget for the host refuses waits until the budget
// has room, spending none of its attempts: the target was never asked.
func TestWebmentionSendWaitsForOwnLimits(t *testing.T) {
	alice, a, _ := create_webmention_test_env(t)
	sites := create_webmention_pages(t)
	sites.set("/headed", webmention_page{headers: map[string]string{"Link": `</endpoint>; rel="webmention"`}, body: `<html></html>`})
	saved := rate_limit_host
	t.Cleanup(func() { rate_limit_host = saved })
	address, _ := url.Parse(sites.server.URL)
	host := url_host(address.Hostname())
	thread := create_test_thread(alice, a)
	for _, refused := range []string{"discovery", "post"} {
		networks_database().exec("delete from webmentions")
		// The budget allows one request a minute: spent beforehand, the
		// discovery is refused; left, the discovery spends it and the post is
		// refused.
		rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
		if refused == "discovery" && !rate_limit_host.allow(host) {
			t.Fatal("CONTROL: the budget for the host was spent before the test spent it")
		}
		api_webmention_send(thread, sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String("https://example.com/feeds/wmfp00001/post1"), sl.NewList([]sl.Value{sl.String(sites.server.URL + "/headed")})}, nil)
		webmention_work()
		if len(sites.received()) != 0 {
			t.Fatalf("CONTROL: with the %s refused, the endpoint was told", refused)
		}
		row, _ := networks_database().row("select attempts, next from webmentions where direction='sent'")
		if row == nil {
			t.Fatalf("THE POINT: the mention whose %s the server's own budget refused was dropped", refused)
		}
		if attempts := row_int(row, "attempts"); attempts != 0 {
			t.Errorf("THE POINT: the mention whose %s the server's own budget refused spent %d attempt(s), want none", refused, attempts)
		}
		if next := row_int(row, "next"); next <= now() || next > now()+rate_limit_host.window+1 {
			t.Errorf("the mention whose %s was refused is due at %d, want once the budget has room, within %d s of %d", refused, next, rate_limit_host.window+1, now())
		}
	}
}

// TestWebmentionDelay: a mention to send waits webmention_delay, so the page
// the app has just changed is in place when the target fetches it.
func TestWebmentionDelay(t *testing.T) {
	alice, a, _ := create_webmention_test_env(t)
	sites := create_webmention_pages(t)
	sites.set("/headed", webmention_page{headers: map[string]string{"Link": `</endpoint>; rel="webmention"`}, body: `<html></html>`})
	webmention_delay = 2 * time.Second
	api_webmention_send(create_test_thread(alice, a), sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String("https://example.com/feeds/wmfp00001/post1"), sl.NewList([]sl.Value{sl.String(sites.server.URL + "/headed")})}, nil)
	webmention_work()
	if len(sites.received()) != 0 {
		t.Fatal("THE POINT: a mention went out before the delay")
	}
	time.Sleep(2100 * time.Millisecond)
	webmention_work()
	if len(sites.received()) != 1 {
		t.Errorf("THE POINT: the mention did not go out after the delay: %d", len(sites.received()))
	}
}

// webmention_hostile is a page of the most a fetch reads, beginning with
// lead and filled with text broken by stray end tags, each of which the parser
// joins onto the text before it.
func webmention_hostile(lead string) string {
	return lead + strings.Repeat("a</x>", (webmention_page_maximum-len(lead))/5)
}

// webmention_allocated answers the bytes the heap hands out while run runs.
func webmention_allocated(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestWebmentionHostile: a source or target page built so that parsing it
// copies its text once per piece costs no more to read than its size, both
// checking a mention received and finding the endpoint to send one to.
func TestWebmentionHostile(t *testing.T) {
	alice, a, calls := create_webmention_test_env(t)
	sites := create_webmention_pages(t)
	target := "https://example.com/feeds/wmfp00001/post1"
	sites.set("/source", webmention_page{body: webmention_hostile(`<a href="` + target + `">x</a>`)})
	sites.set("/target", webmention_page{body: webmention_hostile(`<link rel="webmention" href="/endpoint">`)})
	const limit = 64 << 20

	webmention_mention(sites.server.URL+"/source", target)
	if grown := webmention_allocated(webmention_work); grown > limit {
		t.Errorf("THE POINT: checking a hostile source allocated %d bytes for a page of %d", grown, webmention_page_maximum)
	}
	if got := calls.last("webmention/receive"); got["deleted"] != false {
		t.Errorf("the hostile source's mention did not arrive: %v", got)
	}

	api_webmention_send(create_test_thread(alice, a), sl.NewBuiltin("mochi.webmention.send", nil), sl.Tuple{sl.String(target), sl.NewList([]sl.Value{sl.String(sites.server.URL + "/target")})}, nil)
	if grown := webmention_allocated(webmention_work); grown > limit {
		t.Errorf("THE POINT: finding a hostile target's endpoint allocated %d bytes for a page of %d", grown, webmention_page_maximum)
	}
	if told := sites.received(); len(told) != 1 || told[0].Get("endpoint") != "/endpoint" {
		t.Errorf("the hostile target was not told at its endpoint: %v", told)
	}
}

// TestWebmentionSourceLeadingToTarget: a source that redirects to the target
// itself is told as a deletion, so the post's own page, whose entry names
// itself, does not come back as a mention of the post under its own author's
// name, and what the address said of the post before goes. The mention is
// queued as the endpoint queues one, its target on the test's own host.
func TestWebmentionSourceLeadingToTarget(t *testing.T) {
	alice, a, calls := create_webmention_test_env(t)
	blog := create_webmention_pages(t)
	target := blog.server.URL + "/post1"
	blog.set("/post1", webmention_page{body: `<html><body><article class="h-entry">
  <p class="p-author h-card"><a class="u-url p-name" href="/alice">Alice</a></p>
  <div class="e-content">The post, linking <a class="u-url" href="{base}/post1">itself</a>.</div>
</article></body></html>`})
	queue := func(path string) {
		networks_database().exec("insert into webmentions (direction, source, target, user, app, entity, attempts, next, created, address) values ('received', ?, ?, ?, ?, 'wmfeed1', 0, ?, ?, '127.0.0.1')", blog.server.URL+path, target, alice.UID, a.id, now(), now())
		webmention_work()
	}
	blog.set("/reply", webmention_page{body: `<div class="h-entry"><span class="p-author"><a class="u-url" href="/carol">Carol</a></span><p>See <a href="` + target + `">this</a></p></div>`})
	queue("/reply")
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/reply" || got["deleted"] != false {
		t.Fatalf("CONTROL: a page linking the target = %v", got)
	}
	blog.set("/short", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": "{base}/post1"}})
	queue("/short")
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/short" || got["deleted"] != true || got["final"] != target {
		t.Errorf("THE POINT: a source leading to the target itself was not told as a deletion: %v", got)
	}
	// The post's own page at an address the comparison of addresses does not
	// take for the target's: its entry names the target as its own.
	queue("/post1?x")
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/post1?x" || got["deleted"] != true {
		t.Errorf("THE POINT (entry): the post's own page under a query was not told as a deletion: %v", got)
	}
	// A source leading to the target written with a closing slash, whose
	// entry names another address of its own: only the comparison of the
	// address read with the target's catches it.
	blog.set("/post1/", webmention_page{body: `<html><body><article class="h-entry">
  <div class="e-content">The post, at <a class="u-url" href="{base}/canonical">its other address</a>, linking <a href="{base}/post1">here</a>.</div>
</article></body></html>`})
	blog.set("/slash", webmention_page{status: http.StatusFound, headers: map[string]string{"Location": "{base}/post1/"}})
	queue("/slash")
	if got := calls.last("webmention/receive"); got["source"] != blog.server.URL+"/slash" || got["deleted"] != true {
		t.Errorf("THE POINT (spelling): a source leading to the target with a closing slash was not told as a deletion: %v", got)
	}
}

// TestWebmentionSame: two addresses name the same page whatever the case of
// their scheme and host, a default port named or not, a closing slash or a
// fragment; a query or another path tells them apart.
func TestWebmentionSame(t *testing.T) {
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{"https://example.com/post", "https://example.com/post", true},
		{"https://EXAMPLE.com/post", "https://example.com/post", true},
		{"HTTPS://example.com/post", "https://example.com/post", true},
		{"https://example.com:443/post", "https://example.com/post", true},
		{"http://example.com:80/post", "http://example.com/post", true},
		{"https://example.com/post/", "https://example.com/post", true},
		{"https://example.com/post#reply", "https://example.com/post", true},
		{"https://example.com", "https://example.com/", true},
		{"https://example.com/post?x", "https://example.com/post", false},
		{"https://example.com:8443/post", "https://example.com/post", false},
		{"http://example.com/post", "https://example.com/post", false},
		{"https://example.com/Post", "https://example.com/post", false},
		{"https://example.com/other", "https://example.com/post", false},
	} {
		if got := webmention_same(c.a, c.b); got != c.same {
			t.Errorf("webmention_same(%q, %q) = %v, want %v", c.a, c.b, got, c.same)
		}
	}
}
