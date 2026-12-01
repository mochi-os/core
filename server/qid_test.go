// Tests for the Wikidata QID rate-limiter (#35).
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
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
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('fresh', 'en', '[]', ?)", fresh)
	db.exec("replace into qid_searches (query, lang, results, fetched) values ('stale', 'en', '[]', ?)", stale)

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

	unanswered := []struct {
		why    string
		status int
		body   string
	}{
		{"a server error", 503, "Service Unavailable"},
		{"a timeout at the front end", 408, ""},
		{"a block", 403, "Forbidden"},
		{"a page that is not the API's", 200, "<html>maintenance</html>"},
		{"an answer with neither a search nor an error", 200, `{"searchinfo":{}}`},
		{"the API rate-limiting", 200, `{"error":{"code":"ratelimited"}}`},
		{"the API lagging", 200, `{"error":{"code":"maxlag"}}`},
		{"the API read-only", 200, `{"error":{"code":"readonly"}}`},
		{"an internal API error", 200, `{"error":{"code":"internal_api_error_DBQueryError"}}`},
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

	// Asking a server that is not there.
	qid_backoff_until = time.Now().Add(-time.Hour)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	previous := qid_endpoint
	qid_endpoint = gone.URL
	if value := qid_search_one(t, "nobody there"); value != sl.None {
		t.Errorf("a failed request answered %v, want None", value)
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
		{"a parameter Wikidata refuses", 200, `{"error":{"code":"badvalue"}}`, 0},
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
