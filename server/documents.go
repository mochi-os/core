// Mochi server: Documents
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Operator-customisable Markdown documents (server rules, terms and
// conditions, privacy notice). Bundled defaults live in core/server/documents/
// and are embedded into the binary; operator overrides are stored in
// db/settings.db.documents keyed by (name, language). The resolver walks the
// language fallback chain labels use (override then bundled at each step,
// ending at en) and renders the {{operator.*}} placeholders at read time.

package main

import (
	"embed"
	"fmt"
	"sort"
	"strings"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

//go:embed documents/*.md
var documents_fs embed.FS

// document_names is the v1 allowlist of valid document names.
var document_names = []string{"rules", "terms", "privacy"}

// document_get returns the body that would be served for (name, language).
// Applies the language fallback chain and template interpolation.
func document_get(name, language string) string {
	if !document_name_valid(name) {
		return ""
	}
	body := document_lookup(name, language)
	if body == "" {
		return ""
	}
	return document_render(body, language)
}

// document_name_valid checks whether name is one of the allowlisted documents.
func document_name_valid(name string) bool {
	for _, n := range document_names {
		if n == name {
			return true
		}
	}
	return false
}

// document_lookup returns the raw (un-rendered) body for the first language
// of language_fallbacks(language) that has one, trying the operator override
// then the bundled default at each step, so a regional variant (de-ch, es-ar,
// nn) reads its parent's document as it reads its parent's labels. Returns ""
// if nothing is found (which shouldn't happen - bundled en is always shipped).
func document_lookup(name, language string) string {
	for _, candidate := range language_fallbacks(language) {
		if body := document_override(name, candidate); body != "" {
			return body
		}
		if body := document_bundled(name, candidate); body != "" {
			return body
		}
	}
	return ""
}

// document_override reads an operator override from db/settings.db. Returns
// "" if no row exists for (name, language).
func document_override(name, language string) string {
	db := db_open("db/settings.db")
	row, err := db.row("select body from documents where name=? and language=?", name, language)
	if err != nil || row == nil {
		return ""
	}
	if v, ok := row["body"].(string); ok {
		return v
	}
	return ""
}

// document_bundled reads the embedded default for (name, language). Returns
// "" if no file exists for that pair.
func document_bundled(name, language string) string {
	if language == "" {
		language = "en"
	}
	data, err := documents_fs.ReadFile("documents/" + name + "." + language + ".md")
	if err != nil {
		return ""
	}
	return string(data)
}

// document_render substitutes {{operator.*}} placeholders from system settings.
// An unset setting renders as the localised `document.not_configured` label.
// Literal replacement, so the markdown shows operators the syntax they edit.
func document_render(body, language string) string {
	replacements := []struct {
		placeholder string
		value       string
	}{
		{"{{operator.name}}", document_setting("operator_name", language)},
		{"{{operator.email}}", document_setting("operator_email", language)},
		{"{{operator.jurisdiction}}", document_setting("operator_jurisdiction", language)},
	}
	for _, r := range replacements {
		body = strings.ReplaceAll(body, r.placeholder, r.value)
	}
	return body
}

// document_setting reads an operator-info setting and returns the
// localised "not configured" sentinel if empty.
func document_setting(name, language string) string {
	v := setting_get(name, "")
	if v == "" {
		return resolve_core_label(language, "document.not_configured", nil)
	}
	return v
}

// document_language normalises a document language key to the lowercase BCP
// 47 form document_lookup reads back, and refuses anything else: an override
// stored under `EN` or `en_GB` would be reported as saved and never served.
func document_language(language string) (string, bool) {
	language = strings.ToLower(strings.TrimSpace(language))
	if !valid(language, "locale") {
		return "", false
	}
	return language, true
}

// document_set writes an operator override into the documents table, keyed on
// (name, language).
func document_set(name, language, body string) error {
	if !document_name_valid(name) {
		return fmt.Errorf("unknown document name %q", name)
	}
	language, ok := document_language(language)
	if !ok {
		return fmt.Errorf("invalid language")
	}
	updated := now()
	db := db_open("db/settings.db")
	db.exec("replace into documents ( name, language, body, updated ) values ( ?, ?, ?, ? )",
		name, language, body, updated)
	return nil
}

// document_languages returns the sorted list of languages we ship bundled
// defaults for. Derived from the embedded FS (filenames are
// `<name>.<language>.md`).
func document_languages() []string {
	entries, err := documents_fs.ReadDir("documents")
	if err != nil {
		return nil
	}
	seen := map[string]bool{}
	for _, e := range entries {
		parts := strings.Split(e.Name(), ".")
		if len(parts) != 3 || parts[2] != "md" {
			continue
		}
		seen[parts[1]] = true
	}
	out := make([]string, 0, len(seen))
	for lang := range seen {
		out = append(out, lang)
	}
	sort.Strings(out)
	return out
}

// document_index lists every (name, language) pair we ship a bundled body
// for, and nothing else. The editor needs the pairs to populate its language
// picker but only ever displays one of them, so the bodies do not belong in
// this response: carrying them made it two orders of magnitude larger than
// the page it feeds, and re-read on every window focus.
func document_index() []map[string]any {
	languages := document_languages()
	out := []map[string]any{}
	for _, name := range document_names {
		for _, language := range languages {
			if document_bundled(name, language) == "" {
				continue
			}
			out = append(out, map[string]any{
				"name":     name,
				"language": language,
			})
		}
	}
	return out
}

// document_source returns the editable state of one document: the operator's
// override if there is one (else the bundled body it would replace), the
// bundled default to diff and revert against, and when the override was
// written. Unlike document_get the body is NOT rendered - the editor edits
// the source, so interpolating placeholders here would write them back
// resolved. Returns nil when the pair has no bundled default.
func document_source(name, language string) map[string]any {
	if !document_name_valid(name) || language == "" {
		return nil
	}
	bundled := document_bundled(name, language)
	if bundled == "" {
		return nil
	}
	body := document_override(name, language)
	if body == "" {
		body = bundled
	}
	return map[string]any{
		"name":     name,
		"language": language,
		"body":     body,
		"default":  bundled,
		"updated":  document_updated(name, language),
	}
}

// document_updated returns the unix timestamp of the operator's last edit
// for (name, language), or 0 if no override exists.
func document_updated(name, language string) int64 {
	db := db_open("db/settings.db")
	row, err := db.row("select updated from documents where name=? and language=?", name, language)
	if err != nil || row == nil {
		return 0
	}
	switch v := row["updated"].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	}
	return 0
}

// === Starlark API ===

var api_document = sls.FromStringDict(sl.String("mochi.document"), sl.StringDict{
	"get":    sl.NewBuiltin("mochi.document.get", api_document_get),
	"list":   sl.NewBuiltin("mochi.document.list", api_document_list),
	"set":    sl.NewBuiltin("mochi.document.set", api_document_set),
	"source": sl.NewBuiltin("mochi.document.source", api_document_source),
})

// mochi.document.get(name, language=None) -> string: Get the rendered body of a document.
// Public - no authentication. Applies the fallback chain (override → bundled,
// then language → en) and renders placeholders. Language defaults to the
// request locale.
func api_document_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <name: string>, [language: string]")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid document name")
	}
	if !document_name_valid(name) {
		return sl_error(fn, "unknown document %q", name)
	}
	language := ""
	if len(args) == 2 {
		if l, ok := sl.AsString(args[1]); ok {
			language = l
		}
	}
	if language == "" {
		if l, ok := t.Local("language").(string); ok {
			language = l
		}
	}
	return sl.String(document_get(name, language)), nil
}

// mochi.document.set(name, language, body) -> bool: Write an operator override (admin only).
// Audited via audit_settings_changed.
func api_document_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "documents/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 3 {
		return sl_error(fn, "syntax: <name: string>, <language: string>, <body: string>")
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid document name")
	}
	language, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid language")
	}
	if language, ok = document_language(language); !ok {
		return sl_error(fn, "invalid language")
	}
	body, ok := sl.AsString(args[2])
	if !ok {
		return sl_error(fn, "invalid body")
	}
	if err := document_set(name, language, body); err != nil {
		return sl_error(fn, "%v", err)
	}
	audit_settings_changed(user.Username, "document/"+name+"/"+language, fmt.Sprintf("%d bytes", len(body)))
	return sl.True, nil
}

// mochi.document.list() -> list: Returns one {name, language} entry per
// (name × language) pair a bundled default exists for. Bodies are not
// included - fetch the one being edited with mochi.document.source. Admin only.
func api_document_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "documents/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	return sl_encode(document_index()), nil
}

// mochi.document.source(name, language) -> dict: Get one document's editable
// state - the current body, the bundled default, and the override timestamp.
// Admin only. The body is raw, not rendered: this is what the editor edits.
func api_document_source(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "documents/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <name: string>, <language: string>")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid document name")
	}
	language, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid document language")
	}
	if language, ok = document_language(language); !ok {
		return sl_error(fn, "invalid document language")
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}
	document := document_source(name, language)
	if document == nil {
		return sl.None, nil
	}
	return sl_encode(document), nil
}
