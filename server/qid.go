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
	"unicode/utf8"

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
	// The longest search worth asking, in characters: no Wikidata label is
	// longer.
	qid_query_maximum = 250
	// How many refused regional languages are remembered.
	qid_refused_maximum = 64
	// Wikimedia's User-Agent policy throttles/blocks generic or missing UAs
	// hard (the cause of the 429 storm in #35); a descriptive UA with a
	// contact URL gets far higher limits.
	qid_user_agent = "Mochi/1.0 (+https://mochi-os.org)"
)

// qid_public is Wikidata's API, which every server asks.
const qid_public = "https://www.wikidata.org/w/api.php"

// qid_configure reads the stand-in a development server asks in Wikidata's
// place, [development] wikidata, so a test run serves the answers itself and
// asks the public service nothing; a server that sets nothing asks Wikidata.
// Called once at startup, after the configuration file is loaded.
func qid_configure() {
	qid_endpoint = qid_public
	if address := ini_string("development", "wikidata", ""); address != "" {
		qid_endpoint = address
	}
}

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
	// and core has already answered it. Wikidata's unless a development
	// server names a stand-in (qid_configure).
	qid_endpoint      = qid_public
	qid_rate_lock     sync.Mutex
	qid_rate_last     time.Time
	qid_backoff_lock  sync.Mutex
	qid_backoff_until time.Time
	qid_backoff_cur   = qid_backoff_base
	qid_prune_last    int64
	// The regional languages Wikidata has refused, so a search in one asks its
	// base language at once rather than being refused first every time. Kept
	// to a few: a language is a tag an app chooses.
	qid_refused_lock      sync.Mutex
	qid_refused_languages = map[string]bool{}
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

// qid_backoff sets an exponential backoff window after Wikidata said it is
// rate limiting or overloaded, or could not be reached: while it lasts, every
// caller is answered at once rather than asking again. retry is a Retry-After
// header's value, honoured when it is a number of seconds.
func qid_backoff(retry string, context string) {
	qid_backoff_lock.Lock()
	defer qid_backoff_lock.Unlock()
	wait := qid_backoff_cur
	if secs, err := strconv.Atoi(strings.TrimSpace(retry)); err == nil && secs > 0 {
		// Honoured up to the longest backoff: a longer one would outlast the
		// patience of what waits on Wikidata, and give it all up as no match.
		wait = qid_backoff_maximum
		if secs < int(qid_backoff_maximum/time.Second) {
			wait = time.Duration(secs) * time.Second
		}
	}
	qid_backoff_until = time.Now().Add(wait)
	qid_backoff_cur *= 2
	if qid_backoff_cur > qid_backoff_maximum {
		qid_backoff_cur = qid_backoff_maximum
	}
	info("mochi.qid: Wikidata busy or out of reach on %s, backing off for %v", context, wait)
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

		// Build Wikidata API URL. Values of a list are joined with "|": one
		// joined with "," is a single value Wikidata does not know, and it then
		// answers every language's label.
		ids := strings.Join(batch, "|")
		wanted := qid_languages(lang)

		u := fmt.Sprintf("%s?action=wbgetentities&ids=%s&languages=%s&props=labels&format=json",
			qid_endpoint, url.QueryEscape(ids), url.QueryEscape(strings.Join(wanted, "|")))

		req, err := http.NewRequest("GET", u, nil)
		if err != nil {
			continue
		}
		req.Header.Set("User-Agent", qid_user_agent)

		client := vendor_client(10 * time.Second)
		resp, err := client.Do(req)
		if err != nil {
			continue
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == 429 {
			qid_backoff(resp.Header.Get("Retry-After"), "wbgetentities")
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

			// The label in the most wanted language that has one, else the QID
			result[qid] = qid
			for _, language := range wanted {
				if object, ok := labels[language].(map[string]any); ok {
					if val, ok := object["value"].(string); ok {
						result[qid] = val
						break
					}
				}
			}
		}
	}

	return result
}

// qid_languages is the languages a label is taken in, most wanted first: the
// language asked, its base language when it is a regional variant (Wikidata
// carries pt-br but not es-ar), and English.
func qid_languages(lang string) []string {
	wanted := []string{lang}
	if base, _, regional := strings.Cut(lang, "-"); regional && base != "en" {
		wanted = append(wanted, base)
	}
	if lang != "en" {
		wanted = append(wanted, "en")
	}
	return wanted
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

	// No label is that long, so nothing matches: nothing is asked or kept.
	if utf8.RuneCountInString(query) > qid_query_maximum {
		return sl_encode([]map[string]any{}), nil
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

	// A regional variant Wikidata does not carry is asked in its base
	// language.
	base, _, regional := strings.Cut(lang, "-")
	asked := lang
	if regional && qid_language_refused(lang) {
		asked = base
	}
	search, outcome := qid_search_ask(query, asked)
	if outcome == qid_language && regional && asked == lang {
		qid_language_refuse(lang)
		search, outcome = qid_search_ask(query, base)
	}
	switch outcome {
	case qid_unanswered, qid_busy:
		// Not cached, so a later call asks again.
		return sl.None, nil
	case qid_found:
	default:
		// The request refused as such: nothing will ever match it.
		search = nil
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

// qid_language_refused reports whether Wikidata has refused a language.
func qid_language_refused(lang string) bool {
	qid_refused_lock.Lock()
	defer qid_refused_lock.Unlock()
	return qid_refused_languages[lang]
}

// qid_language_refuse remembers that Wikidata refused a language.
func qid_language_refuse(lang string) {
	qid_refused_lock.Lock()
	defer qid_refused_lock.Unlock()
	if len(qid_refused_languages) < qid_refused_maximum {
		qid_refused_languages[lang] = true
	}
}

// What a wbsearchentities request came to.
const (
	qid_found      = iota // a search: its entities, perhaps none
	qid_refused           // the request refused as such: nothing will match it
	qid_language          // the language refused, as a regional variant Wikidata does not carry is
	qid_unanswered        // no answer: the same request may yet succeed
	qid_busy              // no answer, Wikidata overloaded or out of reach: every caller backs off
)

// qid_search_ask asks Wikidata for a search, paced and within any backoff,
// and answers its entities and what the request came to.
func qid_search_ask(query, language string) ([]any, int) {
	if !qid_rate_wait() {
		// A backoff: skip rather than block the caller (#35).
		return nil, qid_unanswered
	}

	u := fmt.Sprintf("%s?action=wbsearchentities&search=%s&language=%s&limit=10&format=json",
		qid_endpoint, url.QueryEscape(query), url.QueryEscape(language))
	req, err := http.NewRequest("GET", u, nil)
	if err != nil {
		return nil, qid_unanswered
	}
	req.Header.Set("User-Agent", qid_user_agent)

	client := vendor_client(10 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		// Out of reach, or too slow: so would any other request be.
		info("mochi.qid: wbsearchentities request failed: %v", err)
		qid_backoff("", "wbsearchentities")
		return nil, qid_busy
	}
	defer resp.Body.Close()

	// The status decides a backoff even when the body cannot be read.
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		info("mochi.qid: wbsearchentities answer not read: %v", err)
		body = nil
	}
	search, outcome := qid_search_answer(resp.StatusCode, body)
	switch outcome {
	case qid_found:
		qid_request_ok()
	case qid_busy:
		qid_backoff(resp.Header.Get("Retry-After"), "wbsearchentities")
	case qid_unanswered:
		info("mochi.qid: wbsearchentities did not answer %q (status %d)", query, resp.StatusCode)
	}
	return search, outcome
}

// qid_search_answer reads what wbsearchentities answered: its entities, and
// what the request came to.
//   - A request Wikidata refuses as such (a malformed or oversized request,
//     an API error naming the query) answers no entities, as it would every
//     time. The query and the language are the only values a request carries
//     that are not core's own, so a refusal of any other parameter is
//     Wikidata's fault, and no answer.
//   - Rate limiting, overload and gateway failures are Wikidata's as a whole,
//     and back every caller off.
//   - Anything else that is not a search is no answer for this request
//     alone: a server error or an API error one query can raise, a block, a
//     page that is not the API's.
//
// A code not known to be about the request is no answer: taking an outage for
// "no match" loses what waits on it, where taking a refusal for an outage only
// asks again.
func qid_search_answer(status int, body []byte) ([]any, int) {
	switch status {
	case http.StatusOK:
	case http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout:
		return nil, qid_busy
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusRequestURITooLong:
		return nil, qid_refused
	default:
		return nil, qid_unanswered
	}
	var data map[string]any
	if json.Unmarshal(body, &data) != nil {
		return nil, qid_unanswered
	}
	if search, ok := data["search"].([]any); ok {
		return search, qid_found
	}
	failure, _ := data["error"].(map[string]any)
	code, _ := failure["code"].(string)
	detail, _ := failure["info"].(string)
	switch {
	case code == "badvalue" && strings.Contains(detail, `"language"`):
		return nil, qid_language
	case code == "badvalue", code == "missingparam", code == "paramempty", code == "toomanyvalues",
		code == "baddatatype", code == "badinteger":
		if strings.Contains(detail, `"search"`) {
			return nil, qid_refused
		}
		return nil, qid_unanswered
	case code == "ratelimited", code == "maxlag", code == "readonly", code == "cirrussearch-too-busy-error":
		return nil, qid_busy
	}
	return nil, qid_unanswered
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
	db.exec_bg("qid prune", "delete from qids where fetched < ?", moment.Add(-qid_lookup_ttl).Unix())
	db.exec_bg("qid prune", "delete from qid_searches where fetched < ?", moment.Add(-qid_search_ttl).Unix())
	// An empty search is served for a shorter time, and kept no longer.
	db.exec_bg("qid prune", "delete from qid_searches where results='[]' and fetched < ?", moment.Add(-qid_search_empty_ttl).Unix())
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
