// Tests for the Wikidata QID rate-limiter (#35).
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// TestQidRateWaitSkipsDuringBackoff: while a 429 backoff window is active,
// qid_rate_wait returns false immediately so callers skip the request rather
// than block a Starlark handler past the 90s watchdog (#35); once the window
// has elapsed it returns true.
func TestQidRateWaitSkipsDuringBackoff(t *testing.T) {
	orig_until := qid_backoff_until
	orig_last := qid_rate_last
	defer func() { qid_backoff_until = orig_until; qid_rate_last = orig_last }()

	// Active backoff window: must return false without blocking.
	qid_backoff_until = time.Now().Add(time.Hour)
	start := time.Now()
	if qid_rate_wait() {
		t.Error("qid_rate_wait returned true during an active backoff window")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("qid_rate_wait blocked %v during backoff; it must return immediately", elapsed)
	}

	// No active backoff: proceeds (true). Pre-age qid_rate_last so the
	// 1-request/second spacing doesn't add a real sleep.
	qid_backoff_until = time.Now().Add(-time.Hour)
	qid_rate_last = time.Now().Add(-time.Hour)
	if !qid_rate_wait() {
		t.Error("qid_rate_wait returned false with no active backoff window")
	}
}

// qid_cache_setup gives a test the external.db cache tables and a clean slate.
func qid_cache_setup(t *testing.T) {
	t.Helper()
	setup_replication_test(t)
	db_create()
	db := qid_db()
	db.exec("delete from qids")
	db.exec("delete from qid_searches")
}

// qid_cache_store writes one label row with an explicit age, so a test can
// describe a row on either side of the TTL without waiting for it.
func qid_cache_store(t *testing.T, qid, lang, label string, age time.Duration) {
	t.Helper()
	qid_db().exec("replace into qids (qid, lang, label, fetched) values (?, ?, ?, ?)",
		qid, lang, label, time.Now().Add(-age).Unix())
}

// qid_offline puts the 429 backoff window in the future for the duration of a
// test, so qid_rate_wait refuses and qid_fetch_labels returns without touching
// the network. A cache miss then yields an empty label rather than a live
// request, which is what lets these tests drive the real lookup path.
func qid_offline(t *testing.T) {
	t.Helper()
	previous := qid_backoff_until
	qid_backoff_until = time.Now().Add(time.Hour)
	t.Cleanup(func() { qid_backoff_until = previous })
}

// qid_lookup_one calls the production API the way an app does and returns the
// label. Deliberately not a re-implementation of the cache query: an earlier
// version of this test read the row itself with the TTL applied, so it passed
// against a lookup path that had no TTL at all.
func qid_lookup_one(t *testing.T, qid, lang string) string {
	t.Helper()
	value, err := api_qid_lookup(&sl.Thread{}, sl.NewBuiltin("mochi.qid.lookup", api_qid_lookup),
		sl.Tuple{sl.String(qid), sl.String(lang)}, nil)
	if err != nil {
		t.Fatalf("mochi.qid.lookup(%q): %v", qid, err)
	}
	label, _ := sl.AsString(value)
	return label
}

// TestQidLookupCacheHasATtl: the single-QID read must filter on `fetched`, or a
// cached label is served until the daily prune happens to delete it.
func TestQidLookupCacheHasATtl(t *testing.T) {
	qid_cache_setup(t)
	qid_offline(t)

	qid_cache_store(t, "Q42", "en", "Douglas Adams", qid_lookup_ttl/2)
	if label := qid_lookup_one(t, "Q42", "en"); label != "Douglas Adams" {
		t.Errorf("a row half a TTL old returned %q, want it served from cache: labels are stable and every miss costs a paced round trip", label)
	}

	qid_cache_store(t, "Q43", "en", "Stale", qid_lookup_ttl+time.Hour)
	if label := qid_lookup_one(t, "Q43", "en"); label != "" {
		t.Errorf("a row past the TTL returned %q, so it was still served; without the fetched predicate the cache never expires by policy, only by prune", label)
	}
}

// TestQidLookupBatchCacheHasATtl covers the other read. The batch path is a
// separate query built by hand, so it needs the predicate separately - and a
// single-QID test would never notice its absence.
func TestQidLookupBatchCacheHasATtl(t *testing.T) {
	qid_cache_setup(t)
	qid_offline(t)

	qid_cache_store(t, "Q1", "en", "Fresh", qid_lookup_ttl/2)
	qid_cache_store(t, "Q2", "en", "Stale", qid_lookup_ttl+time.Hour)

	value, err := api_qid_lookup(&sl.Thread{}, sl.NewBuiltin("mochi.qid.lookup", api_qid_lookup),
		sl.Tuple{sl.NewList([]sl.Value{sl.String("Q1"), sl.String("Q2")}), sl.String("en")}, nil)
	if err != nil {
		t.Fatalf("mochi.qid.lookup(batch): %v", err)
	}
	labels, ok := value.(*sl.Dict)
	if !ok {
		t.Fatalf("batch lookup returned %T, want a dict", value)
	}
	get := func(qid string) string {
		v, found, err := labels.Get(sl.String(qid))
		if err != nil || !found {
			return ""
		}
		s, _ := sl.AsString(v)
		return s
	}
	if get("Q1") != "Fresh" {
		t.Errorf("the batch path returned %q for a row inside its TTL, want Fresh", get("Q1"))
	}
	if got := get("Q2"); got != "" {
		t.Errorf("the batch path returned %q for a row past its TTL; the predicate is missing from the IN query", got)
	}
}

// TestQidPrunesEachTableAtItsOwnTtl: each table is pruned at the TTL that
// governs its reads, so a pruned row is exactly one that would no longer have
// been served.
func TestQidPrunesEachTableAtItsOwnTtl(t *testing.T) {
	qid_cache_setup(t)
	db := qid_db()

	qid_cache_store(t, "Q1", "en", "Fresh label", qid_lookup_ttl/2)
	qid_cache_store(t, "Q2", "en", "Expired label", qid_lookup_ttl+time.Hour)

	fresh := time.Now().Add(-qid_search_ttl / 2).Unix()
	stale := time.Now().Add(-qid_search_ttl - time.Hour).Unix()
	// Searches with results: an empty one is kept only its hour
	// (TestQidPrunesEmptySearchesAtTheirOwnTtl).
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('fresh', 'en', '[{\"qid\":\"Q1\"}]', ?)", fresh)
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('stale', 'en', '[{\"qid\":\"Q1\"}]', ?)", stale)

	qid_prune()

	if have, _ := db.exists("select 1 from qids where qid='Q1'"); !have {
		t.Error("the prune deleted a label row inside its TTL, so a lookup that would have been served now costs a round trip")
	}
	if have, _ := db.exists("select 1 from qids where qid='Q2'"); have {
		t.Error("the prune kept a label row past its TTL; nothing will read it again, so it is pure growth in a database every app shares")
	}
	if have, _ := db.exists("select 1 from qid_searches where query='fresh'"); !have {
		t.Error("the prune deleted a search row inside its TTL")
	}
	if have, _ := db.exists("select 1 from qid_searches where query='stale'"); have {
		t.Error("a search row past its 7-day TTL survived the prune; it stopped being served long before it stopped taking up space")
	}
}

// TestQidLabelsOutliveSearches states the relationship the two constants are
// chosen for, rather than leaving it to whoever next edits one of them. A
// Wikidata label belongs to one entity and rarely changes; a search is a
// ranking over the whole corpus and moves as entities are added.
func TestQidLabelsOutliveSearches(t *testing.T) {
	if qid_lookup_ttl <= qid_search_ttl {
		t.Errorf("qid_lookup_ttl (%v) is not longer than qid_search_ttl (%v)", qid_lookup_ttl, qid_search_ttl)
	}
	if qid_search_empty_ttl >= qid_search_ttl {
		t.Errorf("qid_search_empty_ttl (%v) is not shorter than qid_search_ttl (%v); an empty result is retried sooner so a transient glitch does not lock out a term that really has a match", qid_search_empty_ttl, qid_search_ttl)
	}
}

// qid_search_one calls mochi.qid.search the way an app does, with Wikidata's
// pacing out of the way, and answers its value.
func qid_search_one(t *testing.T, query string) sl.Value {
	t.Helper()
	qid_rate_last = time.Now().Add(-time.Hour)
	value, err := api_qid_search(&sl.Thread{}, sl.NewBuiltin("mochi.qid.search", api_qid_search),
		sl.Tuple{sl.String(query), sl.String("en")}, nil)
	if err != nil {
		t.Fatalf("mochi.qid.search(%q): %v", query, err)
	}
	return value
}

// qid_wikidata stands in for Wikidata, answering every request with status
// and body, for the length of a test.
func qid_wikidata(t *testing.T, status int, body string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
	previous := qid_endpoint
	qid_endpoint = server.URL
	t.Cleanup(func() { qid_endpoint = previous; server.Close() })
}

// TestQidSearchTellsNoAnswerFromNoMatch: a search Wikidata did not answer is
// None and is not cached, so a caller holding a term back for it asks again;
// only Wikidata's own answer, or its refusal of the request itself, is a list.
// A feed's categories were lost for good when a backoff read as "no match".
func TestQidSearchTellsNoAnswerFromNoMatch(t *testing.T) {
	qid_cache_setup(t)
	previous_until, previous_last, previous_current := qid_backoff_until, qid_rate_last, qid_backoff_cur
	t.Cleanup(func() {
		qid_backoff_until, qid_rate_last, qid_backoff_cur = previous_until, previous_last, previous_current
	})
	cached := func(query string) bool {
		have, _ := qid_db().exists("select 1 from qid_searches where query=?", query)
		return have
	}

	backing := func() bool { return time.Now().Before(qid_backoff_until) }

	// busy: Wikidata as a whole is overloaded, rate limiting or out of reach,
	// so every caller backs off. Otherwise the failure may be this query's
	// alone, and backing everyone off for it would let one query block all.
	unanswered := []struct {
		why    string
		status int
		body   string
		busy   bool
	}{
		{"an overloaded server", 503, "Service Unavailable", true},
		{"a gateway failing", 502, "Bad Gateway", true},
		{"a gateway timing out", 504, "Gateway Timeout", true},
		{"a server error", 500, "Internal Server Error", false},
		{"a timeout at the front end", 408, "", false},
		{"a block", 403, "Forbidden", false},
		{"a page that is not the API's", 200, "<html>maintenance</html>", false},
		{"an answer with neither a search nor an error", 200, `{"searchinfo":{}}`, false},
		{"the API rate-limiting", 200, `{"error":{"code":"ratelimited"}}`, true},
		{"the API lagging", 200, `{"error":{"code":"maxlag"}}`, true},
		{"the API read-only", 200, `{"error":{"code":"readonly"}}`, true},
		{"the search cluster too busy", 200, `{"error":{"code":"cirrussearch-too-busy-error"}}`, true},
		{"the search cluster failing", 200, `{"error":{"code":"cirrussearch-backend-error"}}`, false},
		{"an internal API error", 200, `{"error":{"code":"internal_api_error_DBQueryError"}}`, false},
		{"an API error not known to be the request's", 200, `{"error":{"code":"something-new"}}`, false},
		{"the action refused", 200, `{"error":{"code":"badvalue","info":"Unrecognized value for parameter \"action\": wbsearchentities."}}`, false},
		{"the format refused", 200, `{"error":{"code":"badvalue","info":"Unrecognized value for parameter \"format\": json."}}`, false},
		{"the limit refused", 200, `{"error":{"code":"badinteger","info":"Invalid value \"10\" for integer parameter \"limit\"."}}`, false},
		{"an action Wikidata does not know", 200, `{"error":{"code":"unknown_action","info":"Unrecognized value for parameter \"action\": wbsearchentities."}}`, false},
		{"a format Wikidata does not know", 200, `{"error":{"code":"unknown_format"}}`, false},
	}
	for _, c := range unanswered {
		qid_backoff_until = time.Now().Add(-time.Hour)
		qid_wikidata(t, c.status, c.body)
		query := "unanswered " + c.why
		if value := qid_search_one(t, query); value != sl.None {
			t.Errorf("%s answered %v, want None: the term may still have a match", c.why, value)
		}
		if cached(query) {
			t.Errorf("%s was cached, so the term reads as no match for an hour", c.why)
		}
		if backing() != c.busy {
			t.Errorf("%s left a backoff %v, want %v", c.why, backing(), c.busy)
		}
	}

	// A 429 starts a backoff, during which nothing is asked at all.
	qid_backoff_until = time.Now().Add(-time.Hour)
	qid_wikidata(t, 429, "")
	if value := qid_search_one(t, "rate limited"); value != sl.None {
		t.Errorf("a 429 answered %v, want None", value)
	}
	if value := qid_search_one(t, "during the backoff"); value != sl.None {
		t.Errorf("a search during the backoff answered %v, want None", value)
	}
	if cached("rate limited") || cached("during the backoff") {
		t.Error("a search Wikidata was not asked or refused for its rate was cached")
	}

	// A 429 whose body cannot be read backs off all the same.
	qid_backoff_until = time.Now().Add(-time.Hour)
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte("cut"))
	}))
	previous := qid_endpoint
	qid_endpoint = cut.URL
	if value := qid_search_one(t, "rate limited and cut"); value != sl.None {
		t.Errorf("a cut 429 answered %v, want None", value)
	}
	if !backing() {
		t.Error("a 429 whose body could not be read started no backoff, so every caller asks again at once")
	}
	qid_endpoint = previous
	cut.Close()

	// Asking a server that is not there: so would any other request fail.
	qid_backoff_until = time.Now().Add(-time.Hour)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	qid_endpoint = gone.URL
	if value := qid_search_one(t, "nobody there"); value != sl.None {
		t.Errorf("a failed request answered %v, want None", value)
	}
	if !backing() {
		t.Error("a request that could not reach Wikidata started no backoff")
	}
	qid_endpoint = previous

	answered := []struct {
		why    string
		status int
		body   string
		count  int
	}{
		{"no match", 200, `{"search":[]}`, 0},
		{"a match", 200, `{"search":[{"id":"Q388","label":"Linux","description":"kernel"}]}`, 1},
		{"the query refused", 200, `{"error":{"code":"paramempty","info":"The \"search\" parameter must be set."}}`, 0},
		{"the query refused as a value", 200, `{"error":{"code":"badvalue","info":"Unrecognized value for parameter \"search\"."}}`, 0},
		{"a request Wikidata refuses", 400, "Bad Request", 0},
		{"a request too long", 414, "URI Too Long", 0},
	}
	for _, c := range answered {
		qid_backoff_until = time.Now().Add(-time.Hour)
		qid_wikidata(t, c.status, c.body)
		query := "answered " + c.why
		value := qid_search_one(t, query)
		// A list reaches Starlark as a tuple, as every encoded slice does.
		list, ok := value.(sl.Indexable)
		if !ok {
			t.Errorf("%s answered %v, want a list", c.why, value)
			continue
		}
		if list.Len() != c.count {
			t.Errorf("%s answered %d entities, want %d", c.why, list.Len(), c.count)
		}
		if !cached(query) {
			t.Errorf("%s was not cached, so it is asked again on every call", c.why)
		}
	}
}

// qid_search_in is qid_search_one in a language of the caller's choosing.
func qid_search_in(t *testing.T, query, lang string) sl.Value {
	t.Helper()
	qid_rate_last = time.Now().Add(-time.Hour)
	value, err := api_qid_search(&sl.Thread{}, sl.NewBuiltin("mochi.qid.search", api_qid_search),
		sl.Tuple{sl.String(query), sl.String(lang)}, nil)
	if err != nil {
		t.Fatalf("mochi.qid.search(%q, %q): %v", query, lang, err)
	}
	return value
}

// TestQidSearchAsksARegionalLanguageInItsBase: Wikidata refuses es-ar, fr-ca
// and nl-be as languages (it carries pt-br), so a user on one of them found
// nothing for any term. A refused regional variant is asked in its base
// language; a refused language with no base is a refusal like any other.
func TestQidSearchAsksARegionalLanguageInItsBase(t *testing.T) {
	qid_cache_setup(t)
	previous_until, previous_last, previous_refused := qid_backoff_until, qid_rate_last, qid_refused_languages
	t.Cleanup(func() {
		qid_backoff_until, qid_rate_last, qid_refused_languages = previous_until, previous_last, previous_refused
	})
	qid_refused_languages = map[string]bool{}
	qid_backoff_until = time.Now().Add(-time.Hour)

	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		language := r.URL.Query().Get("language")
		asked = append(asked, language)
		if language == "es" {
			w.Write([]byte(`{"search":[{"id":"Q388","label":"Linux","description":"núcleo"}]}`))
			return
		}
		w.Write([]byte(`{"error":{"code":"badvalue","info":"Unrecognized value for parameter \"language\": ` + language + `."}}`))
	}))
	previous := qid_endpoint
	qid_endpoint = server.URL
	t.Cleanup(func() { qid_endpoint = previous; server.Close() })

	value := qid_search_in(t, "Linux", "es-ar")
	list, ok := value.(sl.Indexable)
	if !ok || list.Len() != 1 {
		t.Fatalf("a search in es-ar answered %v (asked %v), want the match Wikidata has in es", value, asked)
	}
	if len(asked) != 2 || asked[0] != "es-ar" || asked[1] != "es" {
		t.Errorf("asked %v, want es-ar and then es", asked)
	}
	if have, _ := qid_db().exists("select 1 from qid_searches where query='Linux' and lang='es-ar' and results!='[]'"); !have {
		t.Error("the answer in es was not kept for es-ar, so every search asks twice")
	}

	// Another term in es-ar asks es at once: Wikidata is not asked for es-ar
	// again only to refuse it.
	asked = nil
	if value := qid_search_in(t, "Python", "es-ar"); value == sl.None {
		t.Errorf("a second search in es-ar answered None")
	}
	if len(asked) != 1 || asked[0] != "es" {
		t.Errorf("a second search in es-ar asked %v, want es alone", asked)
	}

	asked = nil
	value = qid_search_in(t, "Linux", "zz")
	if list, ok := value.(sl.Indexable); !ok || list.Len() != 0 {
		t.Errorf("a search in a language Wikidata refuses outright answered %v, want no match", value)
	}
	if len(asked) != 1 {
		t.Errorf("a language with no base was asked %v, want once", asked)
	}
}

// TestQidSearchAsksNothingLongerThanALabel: no Wikidata label is longer than
// 250 characters, so a longer query matches nothing and is neither asked nor
// kept; a query of any length could otherwise fill the shared cache.
func TestQidSearchAsksNothingLongerThanALabel(t *testing.T) {
	qid_cache_setup(t)
	previous_until, previous_last := qid_backoff_until, qid_rate_last
	t.Cleanup(func() { qid_backoff_until, qid_rate_last = previous_until, previous_last })
	qid_backoff_until = time.Now().Add(-time.Hour)

	asked := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		w.Write([]byte(`{"search":[]}`))
	}))
	previous := qid_endpoint
	qid_endpoint = server.URL
	t.Cleanup(func() { qid_endpoint = previous; server.Close() })

	long := strings.Repeat("é", qid_query_maximum+1)
	if value := qid_search_in(t, long, "en"); value == sl.None {
		t.Error("a query longer than any label answered None, so a caller waits on it")
	}
	if asked != 0 {
		t.Errorf("a query longer than any label was asked %d times", asked)
	}
	if have, _ := qid_db().exists("select 1 from qid_searches where query=?", long); have {
		t.Error("a query longer than any label was kept")
	}
	if qid_search_in(t, strings.Repeat("é", qid_query_maximum), "en"); asked != 1 {
		t.Errorf("a query as long as a label may be was asked %d times, want once", asked)
	}
}

// TestQidPrunesEmptySearchesAtTheirOwnTtl: an empty search is served for an
// hour, so it is kept no longer; a search with results keeps its week.
func TestQidPrunesEmptySearchesAtTheirOwnTtl(t *testing.T) {
	qid_cache_setup(t)
	db := qid_db()
	stale := time.Now().Add(-qid_search_empty_ttl - time.Minute).Unix()
	fresh := time.Now().Add(-qid_search_empty_ttl / 2).Unix()
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('stale empty', 'en', '[]', ?)", stale)
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('fresh empty', 'en', '[]', ?)", fresh)
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('stale full', 'en', '[{\"qid\":\"Q1\"}]', ?)", stale)

	qid_prune()

	if have, _ := db.exists("select 1 from qid_searches where query='stale empty'"); have {
		t.Error("an empty search past its hour survived the prune, though nothing will read it again")
	}
	if have, _ := db.exists("select 1 from qid_searches where query='fresh empty'"); !have {
		t.Error("the prune deleted an empty search inside its hour")
	}
	if have, _ := db.exists("select 1 from qid_searches where query='stale full'"); !have {
		t.Error("the prune deleted a search with results inside its week")
	}
}

// TestQidLookupAsksForTheLabelsItCanUse: the languages are a list, which
// Wikidata reads joined with "|" (joined with "," it is one value it does not
// know, and it answers every language's label), and a regional variant falls
// back to its base language before English.
func TestQidLookupAsksForTheLabelsItCanUse(t *testing.T) {
	qid_cache_setup(t)
	previous_until, previous_last := qid_backoff_until, qid_rate_last
	t.Cleanup(func() { qid_backoff_until, qid_rate_last = previous_until, previous_last })
	qid_backoff_until = time.Now().Add(-time.Hour)
	qid_rate_last = time.Now().Add(-time.Hour)

	var asked string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = r.URL.Query().Get("languages")
		w.Write([]byte(`{"entities":{"Q183":{"labels":{"es":{"value":"Alemania"},"en":{"value":"Germany"}}}}}`))
	}))
	previous := qid_endpoint
	qid_endpoint = server.URL
	t.Cleanup(func() { qid_endpoint = previous; server.Close() })

	if label := qid_lookup_one(t, "Q183", "es-ar"); label != "Alemania" {
		t.Errorf("a lookup in es-ar answered %q, want the es label", label)
	}
	if asked != "es-ar|es|en" {
		t.Errorf("asked for languages %q, want es-ar|es|en", asked)
	}
	cases := map[string][]string{"en": {"en"}, "de": {"de", "en"}, "en-us": {"en-us", "en"}, "pt-br": {"pt-br", "pt", "en"}}
	for lang, want := range cases {
		if got := strings.Join(qid_languages(lang), "|"); got != strings.Join(want, "|") {
			t.Errorf("qid_languages(%q) = %s, want %s", lang, got, strings.Join(want, "|"))
		}
	}
}

// TestQidBackoffHonoursRetryAfterUpToItsLongest: a Retry-After is honoured,
// but no longer than the longest backoff: a day's would outlast the patience
// of what waits on Wikidata, and give it all up as no match.
func TestQidBackoffHonoursRetryAfterUpToItsLongest(t *testing.T) {
	qid_cache_setup(t)
	previous_until, previous_last, previous_current := qid_backoff_until, qid_rate_last, qid_backoff_cur
	t.Cleanup(func() {
		qid_backoff_until, qid_rate_last, qid_backoff_cur = previous_until, previous_last, previous_current
	})
	retry := ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", retry)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	previous := qid_endpoint
	qid_endpoint = server.URL
	t.Cleanup(func() { qid_endpoint = previous; server.Close() })

	cases := []struct {
		retry string
		want  time.Duration
	}{
		{"120", 120 * time.Second},
		{"86400", qid_backoff_maximum},
		{"9223372036854775807", qid_backoff_maximum},
	}
	for _, c := range cases {
		retry = c.retry
		qid_backoff_until = time.Now().Add(-time.Hour)
		qid_backoff_cur = qid_backoff_base
		before := time.Now()
		qid_search_one(t, "retry after "+c.retry)
		got := qid_backoff_until.Sub(before)
		if got < c.want-5*time.Second || got > c.want+5*time.Second {
			t.Errorf("a Retry-After of %s backed off for %v, want %v", c.retry, got, c.want)
		}
	}
}
