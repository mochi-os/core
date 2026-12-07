// Mochi server: Label resolution and ICU MessageFormat
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bufio"
	"embed"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gin-gonic/gin"
	"github.com/gotnospirit/messageformat"
)

// core_labels_fs embeds core server's own translatable strings. Compiled
// into the binary so the labels travel with the executable.
//
//go:embed labels/*.conf
var core_labels_fs embed.FS

// core_labels holds core server's own translatable strings, keyed by
// BCP 47 tag. Loaded once at startup from the embedded labels FS. Used by
// respond_error() for HTTP error responses returned by core itself.
var core_labels = map[string]map[string]string{}

// Regional variants whose nearest translated catalog isn't reached by the
// default subtag-stripping fallback; the resolver then walks the target's own
// parents. Not the web lingui.config fallbackLocales map - that one also
// decides which locales the tooling skips filling, so the two are not expected
// to agree.
var variant_redirects = map[string]string{
	"en-ph": "en-us",   // Philippine English follows US conventions
	"zh-hk": "zh-hant", // Hong Kong uses Traditional Chinese
	"yue":   "zh-hant", // Written Cantonese uses Traditional Chinese
	"es-ar": "es-419",  // Argentine Spanish resolves to Latin American Spanish
	// nn is a full locale, not an overlay - nn.conf is complete everywhere. nb is
	// only its degradation target, and "nn" has no subtag to strip.
	"nn": "nb",
}

// language_fallbacks returns the resolution chain for a BCP 47 language tag.
// `en` is always the final fallback. Intermediate parents (e.g. `zh` between
// `zh-hant` and `en`) are returned even if their catalog isn't installed; the
// resolver skips uninstalled entries at lookup time.
//
// Examples:
//
//	"en-us"      -> ["en-us", "en"]
//	"en-gb"      -> ["en-gb", "en"]
//	"en-ph"      -> ["en-ph", "en-us", "en"]
//	"zh-hant-hk" -> ["zh-hant-hk", "zh-hant", "zh", "en"]
//	"pt-br"      -> ["pt-br", "pt", "en"]
//	"fr"         -> ["fr", "en"]
//	"en"         -> ["en"]
func language_fallbacks(lang string) []string {
	lang = strings.ToLower(strings.TrimSpace(lang))
	if lang == "" || lang == "en" {
		return []string{"en"}
	}

	chain := []string{lang}

	if redirect, ok := variant_redirects[lang]; ok {
		// Explicit redirect (e.g. en-ph -> en-us). Walk the redirect's parents.
		chain = append(chain, redirect)
		for parent := strip_subtag(redirect); parent != "" && parent != "en"; parent = strip_subtag(parent) {
			chain = append(chain, parent)
		}
	} else {
		// Generic: strip subtags one by one until we reach the bare language.
		for parent := strip_subtag(lang); parent != "" && parent != "en"; parent = strip_subtag(parent) {
			chain = append(chain, parent)
		}
	}

	chain = append(chain, "en")
	return chain
}

// strip_subtag removes the final hyphen-separated subtag.
// "zh-hant-hk" -> "zh-hant" -> "zh" -> ""
func strip_subtag(lang string) string {
	i := strings.LastIndex(lang, "-")
	if i < 0 {
		return ""
	}
	return lang[:i]
}

// plural_locale extracts the language portion of a BCP 47 tag for plural-rule
// lookup. The makeplural library is keyed by 2-3 letter language codes only,
// so "en-gb" becomes "en", "zh-hant" becomes "zh", etc.
func plural_locale(lang string) string {
	lang = strings.ToLower(lang)
	if i := strings.Index(lang, "-"); i > 0 {
		return lang[:i]
	}
	return lang
}

// format_message applies ICU MessageFormat substitution to a label format
// string. If args is nil/empty or the format has no placeholders, returns the
// format unchanged. Errors are logged and the unformatted format string is
// returned (so a broken label degrades gracefully to source text).
func format_message(format, locale string, args map[string]any) string {
	if format == "" || len(args) == 0 {
		return format
	}

	parser, err := messageformat.NewWithCulture(plural_locale(locale))
	if err != nil {
		// Locale not in makeplural's table; fall back to English plural rules.
		parser, err = messageformat.New()
		if err != nil {
			info("MessageFormat init failed: %v", err)
			return format
		}
	}

	mf, err := parser.Parse(format)
	if err != nil {
		info("MessageFormat parse failed for %q: %v", format, err)
		return format
	}

	result, err := mf.FormatMap(normalize_args(args))
	if err != nil {
		info("MessageFormat format failed for %q: %v", format, err)
		return format
	}
	return result
}

// normalize_args coerces numeric types into the int/float64/string trio that
// the messageformat library accepts for plural and select keys. int64 values
// from Starlark and other Go callers are converted to int when they fit.
func normalize_args(args map[string]any) map[string]any {
	out := make(map[string]any, len(args))
	for k, v := range args {
		switch n := v.(type) {
		case int8:
			out[k] = int(n)
		case int16:
			out[k] = int(n)
		case int32:
			out[k] = int(n)
		case int64:
			out[k] = int(n)
		case uint:
			out[k] = int(n)
		case uint8:
			out[k] = int(n)
		case uint16:
			out[k] = int(n)
		case uint32:
			out[k] = int(n)
		case uint64:
			out[k] = int(n)
		case float32:
			out[k] = float64(n)
		default:
			out[k] = v
		}
	}
	return out
}

// parse_accept_language parses an HTTP Accept-Language header into a list of
// BCP 47 language tags ordered by preference (highest q first). Tags are
// lowercased; the wildcard "*" is dropped. Returns nil for an empty header.
func parse_accept_language(header string) []string {
	if header == "" {
		return nil
	}
	type entry struct {
		tag string
		q   float64
	}
	var entries []entry
	for _, raw := range strings.Split(header, ",") {
		parts := strings.SplitN(strings.TrimSpace(raw), ";", 2)
		tag := strings.ToLower(strings.TrimSpace(parts[0]))
		if tag == "" || tag == "*" {
			continue
		}
		q := 1.0
		if len(parts) > 1 {
			qstr := strings.TrimSpace(parts[1])
			if strings.HasPrefix(qstr, "q=") {
				if v, err := strconv.ParseFloat(qstr[2:], 64); err == nil {
					q = v
				}
			}
		}
		entries = append(entries, entry{tag, q})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].q > entries[j].q
	})
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.tag
	}
	return out
}

// request_language resolves the language for a request. Priority:
//  1. The user's stored `language` preference (logged-in users only).
//  2. The `mochi_language` cookie set by the anonymous LanguagePicker.
//  3. The best-priority Accept-Language tag from the browser.
//  4. "en".
//
// Persists the resolved tag as `last_language` when it came from fallback, so
// async senders with no gin.Context can read it via user_language(u).
func request_language(c *gin.Context, u *User) string {
	pref := ""
	if u != nil {
		// "auto" is the explicit "detect from browser" option in the settings
		// picker — treated as if no preference were set, falling through to
		// the cookie / Accept-Language chain below.
		// Validated on the way out, not just on the way in: the write paths
		// check the tag, but a preference stored before a validator changed
		// keeps whatever it was given, and this read is consulted ahead of the
		// cookie on every request. An unusable stored tag falls through to the
		// cookie / Accept-Language chain rather than reaching the resolver.
		pref = strings.ToLower(user_preference_get(u, "language", ""))
		if pref != "" && pref != "auto" && valid(pref, "locale") {
			return pref
		}
	}
	resolved := "en"
	if c != nil {
		if cookie, err := c.Cookie("mochi_language"); err == nil && cookie != "" {
			tag := strings.ToLower(cookie)
			if valid(tag, "locale") {
				resolved = tag
			}
		}
		if resolved == "en" {
			tags := parse_accept_language(c.GetHeader("Accept-Language"))
			if pick := negotiate_language(tags); pick != "" {
				resolved = pick
			}
		}
	}
	// Persist last_language for async senders. Only writes when the value
	// actually changes — `user_preference_set` is a per-user-DB write, not
	// free, so don't pay it on every request.
	if u != nil {
		if last := strings.ToLower(user_preference_get(u, "last_language", "")); last != resolved {
			user_preference_set(u, "last_language", resolved)
		}
	}
	return resolved
}

// language_cookie brings mochi_language into step with the language a request
// resolved to. The cookie is consulted only when there is no user (a public
// page, or this user after signing out), so its whole job is carrying the
// choice out of the session — which makes the server the one writer that needs
// no cooperation from an app.
//
// The shell used to write it, from the `language-set` message any app in the
// frame may send. That put an origin-wide cookie write behind a postMessage,
// the capability a.cookie.* was removed to close. Writing only on a change
// keeps an unchanged language free of a Set-Cookie.
func language_cookie(c *gin.Context, language string) {
	if c == nil || language == "" {
		return
	}
	if current, err := c.Cookie("mochi_language"); err == nil && current == language {
		return
	}
	web_cookie_script(c, "mochi_language", language)
}

// user_language resolves a language for an async caller that has no
// gin.Context — email/push notification composers, queued jobs. Priority:
//  1. The user's stored `language` preference (skips the "auto" sentinel).
//  2. The `last_language` preference, populated by request_language on each
//     authenticated request that fell through to cookie / Accept-Language.
//  3. "en".
//
// Both preferences are validated on the way out, as request_language does: a
// value stored before a validator changed keeps whatever it was given, and
// a.user.preference.set writes any string with no shape check, so an unusable
// tag would otherwise reach language_fallbacks - which builds one chain entry
// per subtag, rebuilt for every label resolved.
func user_language(u *User) string {
	if u == nil {
		return "en"
	}
	if lang := strings.ToLower(user_preference_get(u, "language", "")); lang != "" && lang != "auto" && valid(lang, "locale") {
		return lang
	}
	if last := strings.ToLower(user_preference_get(u, "last_language", "")); last != "" && valid(last, "locale") {
		return last
	}
	return "en"
}

// negotiate_language picks the best installed catalog for a list of q-sorted
// Accept-Language tags, walking language_fallbacks for each: `pt-br` lands on
// `pt` if only `pt` is installed. Returns "" if no tag resolves.
func negotiate_language(tags []string) string {
	if len(tags) == 0 {
		return ""
	}
	installed := installed_languages().set
	for _, tag := range tags {
		for _, candidate := range language_fallbacks(tag) {
			if _, ok := installed[candidate]; ok {
				return candidate
			}
		}
	}
	return ""
}

// Languages is the set of language tags installed across core and every app
// version, as a sorted list and as a set.
type Languages struct {
	generation uint64
	list       []string
	set        map[string]struct{}
}

var languages_installed atomic.Pointer[Languages]

// installed_languages returns the union of BCP 47 tags across core_labels and
// every app version's catalogues, so dropping a labels/<lang>.conf file is what
// adds a language. Every action from a browser asks for it, so it is kept, and
// rebuilt only once resolution_generation has moved: every change to the
// installed versions, a dev reload's included, bumps it. Callers must not
// modify what it returns.
func installed_languages() *Languages {
	generation := resolution_generation.Load()
	if cached := languages_installed.Load(); cached != nil && cached.generation == generation {
		return cached
	}
	set := map[string]struct{}{}
	for tag := range core_labels {
		set[tag] = struct{}{}
	}
	apps_lock.Lock()
	for _, a := range apps {
		for _, av := range a.versions {
			if labels := av.labels.Load(); labels != nil {
				for _, tag := range labels.languages {
					set[tag] = struct{}{}
				}
			}
		}
	}
	apps_lock.Unlock()
	list := make([]string, 0, len(set))
	for tag := range set {
		list = append(list, tag)
	}
	sort.Strings(list)
	result := &Languages{generation: generation, list: list, set: set}
	languages_installed.Store(result)
	return result
}

// Labels is one app version's label catalogues. The languages are listed when
// the version loads, and each catalogue is read the first time it is asked
// for: an install keeps every version it has run, and only the ones in use
// are ever asked, so the rest hold none of their catalogues in memory.
type Labels struct {
	directory string
	// The tags with a catalogue, sorted, and each one's file. Fixed once
	// listed, so read without the lock.
	languages []string
	files     map[string]string
	lock      sync.Mutex
	loaded    map[string]map[string]string
}

// labels_list lists the catalogues in an app version's labels directory,
// reading none of them.
func labels_list(directory string) *Labels {
	labels := &Labels{directory: directory, languages: []string{}, files: map[string]string{}, loaded: map[string]map[string]string{}}
	files, err := file_list(directory)
	if err != nil {
		debug("App %q has no labels dir", directory)
	}
	for _, file := range files {
		language := strings.TrimSuffix(file, ".conf")
		if !valid(language, "locale") {
			continue
		}
		if _, listed := labels.files[language]; !listed {
			labels.languages = append(labels.languages, language)
		}
		labels.files[language] = file
	}
	sort.Strings(labels.languages)
	return labels
}

// get returns one language's catalogue, reading its file the first time; nil
// when the version has no catalogue for the tag. Only a listed tag reaches the
// disk, so a tag from a request never names a path.
func (l *Labels) get(language string) map[string]string {
	l.lock.Lock()
	defer l.lock.Unlock()
	if catalogue, ok := l.loaded[language]; ok {
		return catalogue
	}
	file, ok := l.files[language]
	if !ok {
		return nil
	}
	catalogue := labels_read(l.directory + "/" + file)
	l.loaded[language] = catalogue
	return catalogue
}

// labels_read parses one catalogue: a "key = value" per line. A file that
// cannot be read gives an empty catalogue, so its labels fall through to the
// next language; that includes a version removed while a request held it.
func labels_read(path string) map[string]string {
	catalogue := map[string]string{}
	f, err := os.Open(path)
	if err != nil {
		info("App unable to read labels file %q: %v", path, err)
		return catalogue
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		parts := strings.SplitN(s.Text(), "=", 2)
		if len(parts) == 2 {
			catalogue[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}
	return catalogue
}

// web_languages handles GET /_/languages — returns the union of installed
// language tags across all apps. Public; no auth required so anonymous and
// pre-login pages can populate their pickers.
func web_languages(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"languages": installed_languages().list})
}

// web_serve_labels handles /<app>/-/labels (installed tags) and
// /<app>/-/labels/<tag> (the {key: format} map). For tooling, not the SPA.
func web_serve_labels(c *gin.Context, av *AppVersion, suffix string) bool {
	var labels *Labels
	if av != nil {
		labels = av.labels.Load()
	}
	if labels == nil {
		respond_error(c, http.StatusNotFound, "labels_not_loaded", "errors.labels_not_loaded", nil)
		return true
	}
	suffix = strings.TrimPrefix(suffix, "/")
	if suffix == "" {
		c.JSON(http.StatusOK, gin.H{"languages": labels.languages})
		return true
	}
	tag := strings.ToLower(suffix)
	if !valid(tag, "locale") {
		respond_error(c, http.StatusBadRequest, "invalid_language_tag", "errors.invalid_language_tag", nil)
		return true
	}
	catalogue := labels.get(tag)
	if catalogue == nil {
		respond_error(c, http.StatusNotFound, "language_not_installed", "errors.language_not_installed", nil)
		return true
	}
	c.JSON(http.StatusOK, catalogue)
	return true
}

// resolve_label walks the fallback chain and returns the first matching label,
// substituted with args via MessageFormat. Returns the literal key if nothing
// resolves (developer bug — log it).
func resolve_label(av *AppVersion, language, key string, args map[string]any) string {
	if av == nil {
		return key
	}
	labels := av.labels.Load()
	if labels == nil {
		return key
	}

	for _, tag := range language_fallbacks(language) {
		catalogue := labels.get(tag)
		if catalogue == nil {
			continue
		}
		format := catalogue[key]
		if format == "" {
			continue
		}
		return format_message(format, tag, args)
	}

	info("App label %q in language %q not set", key, language)
	return key
}

// language_right is the languages written right to left, by their bare tag.
var language_right = map[string]bool{"ar": true, "ckb": true, "fa": true, "he": true, "ps": true, "sd": true, "ur": true, "yi": true}

// language_direction is the dir attribute a page in language takes: "rtl" or
// "ltr", judged on the bare language, so a regional tag reads as its parent:
// ckb (Sorani) is right to left and ku (Kurmanji, written in Latin) is not.
// The shell's init carries it, so no client keeps a list of its own. The
// developer pseudo-locale en-x-pseudo-rtl is English laid out right to left.
func language_direction(language string) string {
	if strings.ToLower(language) == "en-x-pseudo-rtl" {
		return "rtl"
	}
	bare, _, _ := strings.Cut(strings.ToLower(language), "-")
	if language_right[bare] {
		return "rtl"
	}
	return "ltr"
}

// resolve_core_label walks the fallback chain across core_labels and returns
// the first matching label, substituted with args. Returns the literal key
// if nothing resolves.
func resolve_core_label(language, key string, args map[string]any) string {
	for _, tag := range language_fallbacks(language) {
		labels := core_labels[tag]
		if labels == nil {
			continue
		}
		format := labels[key]
		if format == "" {
			continue
		}
		return format_message(format, tag, args)
	}
	info("Core label %q in language %q not set", key, language)
	return key
}

// load_core_labels populates the core_labels map from the embedded labels FS.
// Called once at startup.
func load_core_labels() {
	entries, err := fs.ReadDir(core_labels_fs, "labels")
	if err != nil {
		// No labels embedded — core falls back to literal keys.
		return
	}
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".conf") {
			continue
		}
		tag := strings.ToLower(strings.TrimSuffix(ent.Name(), ".conf"))
		if !valid(tag, "locale") {
			info("Core labels: skipping %q (invalid locale tag)", ent.Name())
			continue
		}
		data, err := fs.ReadFile(core_labels_fs, "labels/"+ent.Name())
		if err != nil {
			info("Core labels: cannot read %q: %v", ent.Name(), err)
			continue
		}
		cfg, err := ini_parse(data)
		if err != nil {
			info("Core labels: cannot parse %q: %v", ent.Name(), err)
			continue
		}
		section := cfg.Section("labels")
		if section == nil {
			continue
		}
		entry := map[string]string{}
		for _, key := range section.KeyStrings() {
			entry[key] = section.Key(key).Value()
		}
		core_labels[tag] = entry
	}
}

// respond_text answers with a translated plain-text message, for routes a
// browser reaches by navigation rather than by fetch.
func respond_text(c *gin.Context, status int, key string, args map[string]any) {
	c.String(status, resolve_core_label(request_language(c, web_user(c)), key, args))
	c.Abort()
}

// respond_error sends an HTTP error response with a translated `message` field
// and a stable machine-readable `code` field. The label key resolves through
// the language preference of the user the request is known to run as
// (web_user), or Accept-Language for anonymous requests, with the standard
// fallback chain.
//
//	respond_error(c, 404, "not_found", "errors.not_found", nil)
//	respond_error(c, 400, "invalid_email", "errors.invalid_email",
//	    map[string]any{"email": email})
func respond_error(c *gin.Context, status int, code, key string, args map[string]any) {
	lang := request_language(c, web_user(c))
	message := resolve_core_label(lang, key, args)
	c.JSON(status, gin.H{"error": code, "message": message})
	c.Abort()
}

// Refusal is a builtin's refusal of what it was asked, for a reason the user or
// the server's owner can act on: a handle that is not theirs, a DNS record
// missing, another server saying no. An action that aborts on one answers its
// status and its label in the reader's language, as a.error.label does, not a
// server fault that mails the administrator (web_action_error). Names are
// arguments given as label keys, put in the reader's language as well: a
// network's own name.
type Refusal struct {
	Status int
	Key    string
	Args   map[string]any
	Names  map[string]string
}

// refuse makes a refusal with its status, label and arguments.
func refuse(status int, key string, args map[string]any) *Refusal {
	return &Refusal{Status: status, Key: key, Args: args}
}

// named adds an argument given as a label key.
func (r *Refusal) named(argument string, key string) *Refusal {
	if r.Names == nil {
		r.Names = map[string]string{}
	}
	r.Names[argument] = key
	return r
}

// arguments are the refusal's arguments, its names in language.
func (r *Refusal) arguments(language string) map[string]any {
	out := map[string]any{}
	for name, value := range r.Args {
		out[name] = value
	}
	for name, key := range r.Names {
		out[name] = resolve_core_label(language, key, nil)
	}
	return out
}

// Error is the refusal in English, for the log and for the Starlark error an
// app sees.
func (r *Refusal) Error() string {
	return resolve_core_label("en", r.Key, r.arguments("en"))
}

// refusal_reason is what went wrong underneath an error: a refusal's own
// reason where it gives one, so a refusal built on another does not repeat its
// framing, else the error's text.
func refusal_reason(err error) string {
	var refusal *Refusal
	if errors.As(err, &refusal) {
		if reason, ok := refusal.Args["reason"].(string); ok {
			return reason
		}
	}
	return err.Error()
}
