// Mochi server: Wikidata QID lookup and search API
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.
//
// Provides mochi.qid.lookup() and mochi.qid.search() for Starlark apps to resolve
// Wikidata QIDs to labels and search for entities. Results are cached in external.db
// (shared across all apps) to avoid repeated Wikidata API calls.

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

const (
	// How long a cached row is served. Each table prunes at its own value, so a
	// row is deleted exactly when it stops being served. Labels outlast searches:
	// a label rarely changes, a ranking moves, and every miss is a paced round
	// trip.
	qid_lookup_ttl       = 30 * 24 * time.Hour
	qid_search_ttl       = 7 * 24 * time.Hour
	qid_search_empty_ttl = time.Hour
	qid_backoff_base     = 60 * time.Second
	qid_backoff_maximum  = 30 * time.Minute
	// Wikimedia's User-Agent policy throttles/blocks generic or missing UAs
	// hard (the cause of the 429 storm in #35); a descriptive UA with a
	// contact URL gets far higher limits.
	qid_user_agent = "Mochi/1.0 (+https://mochi-os.org)"
)

var api_qid = sls.FromStringDict(sl.String("mochi.qid"), sl.StringDict{
	"lookup": sl.NewBuiltin("mochi.qid.lookup", api_qid_lookup),
	"search": sl.NewBuiltin("mochi.qid.search", api_qid_search),
})

var (
	qid_regex = regexp.MustCompile(`^Q[0-9]+$`)
	// A language tag, not free text: lang is half the cache primary key in both
	// tables, so an unvalidated value lets an app mint unbounded rows in a
	// database every other app shares.
	qid_language_regex = regexp.MustCompile(`^[a-z]{2,3}(-[A-Za-z0-9]{2,8})*$`)
	// qid_endpoint is the whole of the outbound surface: both requests are
	// built from it, no app input reaches it, and that is what makes a url:
	// grant unnecessary here - the grant answers which host an app may reach,
	// and core has already answered it.
	qid_endpoint      = "https://www.wikidata.org/w/api.php"
	qid_rate_lock     sync.Mutex
	qid_rate_last     time.Time
	qid_backoff_lock  sync.Mutex
	qid_backoff_until time.Time
	qid_backoff_cur   = qid_backoff_base
	qid_prune_last    int64
)

// qid_db opens external.db and creates the qids and qid_searches tables on first use
func qid_db() *DB {
	return db_open("db/external.db")
}

// qid_rate_wait paces Wikidata requests at 1/second and reports whether the
// caller may proceed. False means a 429 backoff is active: return cached or
// empty rather than blocking, since a Starlark handler cannot sleep out 40-50s
// (#35).
func qid_rate_wait() bool {
	qid_backoff_lock.Lock()
	active := time.Now().Before(qid_backoff_until)
	qid_backoff_lock.Unlock()
	if active {
		return false
	}
	qid_rate_lock.Lock()
	defer qid_rate_lock.Unlock()
	elapsed := time.Since(qid_rate_last)
	if elapsed < time.Second {
		time.Sleep(time.Second - elapsed)
	}
	qid_rate_last = time.Now()
	return true
}

// qid_handle_429 records a 429 response and sets an exponential backoff window.
// Respects the Retry-After header if present.
func qid_handle_429(resp *http.Response, context string) {
	qid_backoff_lock.Lock()
	defer qid_backoff_lock.Unlock()
	wait := qid_backoff_cur
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(ra)); err == nil && secs > 0 {
			wait = time.Duration(secs) * time.Second
		}
	}
	qid_backoff_until = time.Now().Add(wait)
	qid_backoff_cur *= 2
	if qid_backoff_cur > qid_backoff_maximum {
		qid_backoff_cur = qid_backoff_maximum
	}
	info("mochi.qid: Wikidata 429 on %s, backing off for %v", context, wait)
}

// qid_request_ok is called after a successful Wikidata response to decay backoff
func qid_request_ok() {
	qid_backoff_lock.Lock()
	qid_backoff_cur = qid_backoff_base
	qid_backoff_lock.Unlock()
}

// mochi.qid.lookup(qid, lang) -> string|dict: Look up Wikidata QID labels with caching
func api_qid_lookup(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <qid: string|list>, <lang: string>")
	}

	lang, ok := sl.AsString(args[1])
	if !ok || !qid_language_regex.MatchString(lang) {
		return sl_error(fn, "invalid language")
	}

	// Detect single vs batch
	single := false
	var qids []string

	switch v := args[0].(type) {
	case sl.String:
		single = true
		qids = []string{string(v)}
	case *sl.List:
		for i := 0; i < v.Len(); i++ {
			s, ok := sl.AsString(v.Index(i))
			if !ok {
				return sl_error(fn, "invalid QID at index %d", i)
			}
			qids = append(qids, s)
		}
	case sl.Tuple:
		for i, item := range v {
			s, ok := sl.AsString(item)
			if !ok {
				return sl_error(fn, "invalid QID at index %d", i)
			}
			qids = append(qids, s)
		}
	default:
		return sl_error(fn, "qid must be a string or list")
	}

	// Validate QID format
	for _, qid := range qids {
		if !qid_regex.MatchString(qid) {
			return sl_error(fn, "invalid QID format: %q", qid)
		}
	}

	if len(qids) == 0 {
		if single {
			return sl.String(""), nil
		}
		return sl_encode(map[string]any{}), nil
	}

	db := qid_db()
	lookup_cutoff := time.Now().Add(-qid_lookup_ttl).Unix()
	labels := make(map[string]string)
	var misses []string

	// Batch cache lookup
	if len(qids) == 1 {
		row, err := db.row("select label from qids where qid=? and lang=? and fetched >= ?", qids[0], lang, lookup_cutoff)
		if err == nil && row != nil {
			label, _ := row["label"].(string)
			labels[qids[0]] = label
		} else {
			misses = append(misses, qids[0])
		}
	} else {
		placeholders := make([]string, len(qids))
		args := make([]any, 0, len(qids)+1)
		for i, qid := range qids {
			placeholders[i] = "?"
			args = append(args, qid)
		}
		args = append(args, lang, lookup_cutoff)
		rows, err := db.rows("select qid, label from qids where qid in ("+strings.Join(placeholders, ",")+") and lang=? and fetched >= ?", args...)
		cached := make(map[string]string)
		if err == nil {
			for _, row := range rows {
				qid, _ := row["qid"].(string)
				label, _ := row["label"].(string)
				cached[qid] = label
			}
		}
		for _, qid := range qids {
			if label, ok := cached[qid]; ok {
				labels[qid] = label
			} else {
				misses = append(misses, qid)
			}
		}
	}

	// Fetch missing labels from Wikidata
	if len(misses) > 0 {
		fetched := qid_fetch_labels(misses, lang)
		now := time.Now().Unix()
		for qid, label := range fetched {
			labels[qid] = label
			db.exec("replace into qids (qid, lang, label, fetched) values (?, ?, ?, ?)", qid, lang, label, now)
		}
	}

	if single {
		label := labels[qids[0]]
		return sl.String(label), nil
	}

	result := make(map[string]any)
	for qid, label := range labels {
		result[qid] = label
	}
	return sl_encode(result), nil
}

// qid_fetch_labels fetches labels from Wikidata for a list of QIDs
func qid_fetch_labels(qids []string, lang string) map[string]string {
	result := make(map[string]string)

	// Batch into groups of 50
	for i := 0; i < len(qids); i += 50 {
		end := i + 50
		if end > len(qids) {
			end = len(qids)
		}
		batch := qids[i:end]

		if !qid_rate_wait() {
			// Active 429 backoff; stop fetching rather than block the caller.
			// Return the labels gathered so far (best-effort, #35).
			break
		}

		// Build Wikidata API URL
		ids := strings.Join(batch, "|")
		languages := lang
		if lang != "en" {
			languages = lang + ",en"
		}

		u := fmt.Sprintf("%s?action=wbgetentities&ids=%s&languages=%s&props=labels&format=json",
			qid_endpoint, url.QueryEscape(ids), url.QueryEscape(languages))

		req, err := http.NewRequest("GET", u, nil)
		if err != nil {
			continue
		}
		req.Header.Set("User-Agent", qid_user_agent)

		client := &http.Client{Timeout: 10 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == 429 {
			qid_handle_429(resp, "wbgetentities")
			continue
		}
		if resp.StatusCode != 200 {
			info("mochi.qid: wbgetentities returned %d", resp.StatusCode)
			continue
		}
		qid_request_ok()

		var data map[string]any
		if json.Unmarshal(body, &data) != nil {
			continue
		}

		entities, ok := data["entities"].(map[string]any)
		if !ok {
			continue
		}

		for _, qid := range batch {
			entity, ok := entities[qid].(map[string]any)
			if !ok {
				result[qid] = qid
				continue
			}

			labels, ok := entity["labels"].(map[string]any)
			if !ok {
				result[qid] = qid
				continue
			}

			// Try requested language first, then English, then QID itself
			if lang_object, ok := labels[lang].(map[string]any); ok {
				if val, ok := lang_object["value"].(string); ok {
					result[qid] = val
					continue
				}
			}
			if lang != "en" {
				if en_object, ok := labels["en"].(map[string]any); ok {
					if val, ok := en_object["value"].(string); ok {
						result[qid] = val
						continue
					}
				}
			}
			result[qid] = qid
		}
	}

	return result
}

// mochi.qid.search(query, lang) -> list|None: Search Wikidata for entities.
// None means Wikidata was not asked or did not answer (a rate-limit backoff, a
// failed request, an answer that is not a search): the term may still have a
// match, so a caller retries it later rather than taking it for none. An empty
// list is Wikidata's own answer that nothing matches.
func api_qid_search(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <query: string>, <lang: string>")
	}

	query, ok := sl.AsString(args[0])
	if !ok || query == "" {
		return sl_error(fn, "invalid query")
	}

	lang, ok := sl.AsString(args[1])
	if !ok || !qid_language_regex.MatchString(lang) {
		return sl_error(fn, "invalid language")
	}

	db := qid_db()
	now_time := time.Now()
	cutoff_full := now_time.Add(-qid_search_ttl).Unix()
	cutoff_empty := now_time.Add(-qid_search_empty_ttl).Unix()

	// Serve from cache if fresh. Empty results use a shorter TTL so a transient
	// Wikidata glitch doesn't lock out a term that really does have a match.
	if row, err := db.row("select results, fetched from qid_searches where query=? and lang=?", query, lang); err == nil && row != nil {
		fetched, _ := row["fetched"].(int64)
		results_json, _ := row["results"].(string)
		var cached []map[string]any
		if results_json != "" && json.Unmarshal([]byte(results_json), &cached) == nil {
			if cached == nil {
				cached = []map[string]any{}
			}
			cutoff := cutoff_full
			if len(cached) == 0 {
				cutoff = cutoff_empty
			}
			if fetched >= cutoff {
				return sl_encode(cached), nil
			}
		}
	}

	// From here a search Wikidata does not answer is None and is not cached,
	// so a later call asks again.
	if !qid_rate_wait() {
		// A 429 backoff: skip rather than block the caller (#35).
		return sl.None, nil
	}

	u := fmt.Sprintf("%s?action=wbsearchentities&search=%s&language=%s&limit=10&format=json",
		qid_endpoint, url.QueryEscape(query), url.QueryEscape(lang))

	req, err := http.NewRequest("GET", u, nil)
	if err != nil {
		return sl.None, nil
	}
	req.Header.Set("User-Agent", qid_user_agent)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		info("mochi.qid: wbsearchentities request failed: %v", err)
		return sl.None, nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		info("mochi.qid: wbsearchentities answer not read: %v", err)
		return sl.None, nil
	}

	if resp.StatusCode == 429 {
		qid_handle_429(resp, "wbsearchentities")
		return sl.None, nil
	}
	search, answered := qid_search_answer(resp.StatusCode, body)
	if !answered {
		info("mochi.qid: wbsearchentities did not answer %q (status %d)", query, resp.StatusCode)
		return sl.None, nil
	}
	if resp.StatusCode == 200 {
		qid_request_ok()
	}

	now := time.Now().Unix()
	results := []map[string]any{}

	for _, item := range search {
		entry, ok := item.(map[string]any)
		if !ok {
			continue
		}

		qid, _ := entry["id"].(string)
		label, _ := entry["label"].(string)
		description, _ := entry["description"].(string)

		if qid == "" {
			continue
		}

		results = append(results, map[string]any{
			"qid":         qid,
			"label":       label,
			"description": description,
		})

		// Cache the QID label for future lookups
		if label != "" {
			db.exec("replace into qids (qid, lang, label, fetched) values (?, ?, ?, ?)", qid, lang, label, now)
		}
	}

	// Cache the result set. Empty results use a short TTL on read so transient
	// Wikidata issues clear quickly, while genuine "no match" terms don't re-query constantly.
	if results_json, err := json.Marshal(results); err == nil {
		db.exec("replace into qid_searches (query, lang, results, fetched) values (?, ?, ?, ?)", query, lang, string(results_json), now)
	}

	return sl_encode(results), nil
}

// qid_search_answer reads what wbsearchentities answered: its entities, and
// whether Wikidata answered the search at all. A request Wikidata refuses as
// such (a malformed or oversized request, an API error naming a parameter)
// answers no entities, as it would every time. Anything else that is not a
// search - a server error, a block, a timeout, a page that is not the API's,
// an API error raised because Wikidata is busy - is no answer: the same
// request may yet succeed.
func qid_search_answer(status int, body []byte) ([]any, bool) {
	switch status {
	case http.StatusOK:
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusRequestURITooLong:
		return nil, true
	default:
		return nil, false
	}
	var data map[string]any
	if json.Unmarshal(body, &data) != nil {
		return nil, false
	}
	if search, ok := data["search"].([]any); ok {
		return search, true
	}
	failure, _ := data["error"].(map[string]any)
	code, _ := failure["code"].(string)
	switch {
	case code == "", code == "ratelimited", code == "maxlag", code == "readonly", strings.HasPrefix(code, "internal_api_error"):
		return nil, false
	}
	return nil, true
}

// qid_prune drops cache rows older than the retention window. external.db is
// opened by every app and keyed on app-supplied values, so without this the two
// tables only ever grow - nothing else deletes from them.
func qid_prune() {
	db := qid_db()
	if db == nil {
		return
	}
	moment := time.Now()
	db.exec("delete from qids where fetched < ?", moment.Add(-qid_lookup_ttl).Unix())
	db.exec("delete from qid_searches where fetched < ?", moment.Add(-qid_search_ttl).Unix())
}

// qid_prune_due runs the cache prune at most once a day from db_manager's
// minute loop.
func qid_prune_due(now int64) {
	if now-qid_prune_last < 24*60*60 {
		return
	}
	qid_prune_last = now
	qid_prune()
}
