// Mochi server: SQLite online-backup helper
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Wraps the ncruces driver's online-backup API. Page-copying preserves byte
// offsets across snapshots, so rsync delta stays tight. Ships in core, so every
// platform.

package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"core/common/paths"

	sqlitedrv "github.com/ncruces/go-sqlite3/driver"
)

// database_directory reports whether the files directly in a directory, given
// relative to the data directory, may be databases: db/, users/<uid>/,
// users/<uid>/<app>/ and users/<uid>/<app>/db/ (paths.Databases, which
// mochictl's restore and rsync rules share).
func database_directory(relative string) bool {
	return paths.Database(relative)
}

// database_user_directory is database_directory for a directory given relative
// to one account's, users/<uid>/, which is how a bundle is laid out: the
// account's own directory, an app's, and an app's db/. A path that climbs out
// of the account is none of them.
func database_user_directory(relative string) bool {
	relative = filepath.ToSlash(filepath.Clean(relative))
	if relative == ".." || strings.HasPrefix(relative, "../") || filepath.IsAbs(relative) || strings.HasPrefix(relative, "/") {
		return false
	}
	return paths.Database("users/account/" + relative)
}

// database_sidecar reports whether a file name is a SQLite sidecar: a
// write-ahead log, its shared memory or a rollback journal.
func database_sidecar(name string) bool {
	return strings.HasSuffix(name, "-wal") || strings.HasSuffix(name, "-shm") || strings.HasSuffix(name, "-journal")
}

// database_magic reports whether a file begins as a SQLite database does.
func database_magic(path string) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	header := make([]byte, 16)
	if _, err := io.ReadFull(file, header); err != nil {
		return false
	}
	return bytes.Equal(header, []byte("SQLite format 3\x00"))
}

// database_schema_plain checks that a SQLite file's schema holds tables and
// indexes alone: no view, no trigger and no virtual table. A view named for a
// table core reads runs its author's query on every read, and a trigger runs
// on core's writes; apps are denied both on their own databases
// (db_authorise_starlark), so a file arriving whole from outside must not bring
// them either. Read with trusted_schema off, so nothing in the schema runs a
// function with side effects while it is looked at.
func database_schema_plain(path string) error {
	database, err := sql.Open("sqlite3", db_source_read(path)+"&_pragma=trusted_schema(0)&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer database.Close()
	var other string
	err = database.QueryRow("select type||' '||name from sqlite_master where type not in ('table', 'index') limit 1").Scan(&other)
	if err == nil {
		return fmt.Errorf("the schema holds %s", other)
	}
	if err != sql.ErrNoRows {
		return err
	}
	// A virtual table is a table in sqlite_master; table_list says what it is,
	// and names the tables its module keeps for it as shadow tables.
	err = database.QueryRow("select type||' '||name from pragma_table_list where schema='main' and type!='table' limit 1").Scan(&other)
	if err == nil {
		return fmt.Errorf("the schema holds %s", other)
	}
	if err != sql.ErrNoRows {
		return err
	}
	return database_schema_computes(database)
}

// database_default_literal matches a column default that is a literal: NULL,
// a boolean, a current-time keyword, a number, a string or a blob.
var database_default_literal = regexp.MustCompile(`(?i)^(null|true|false|current_time|current_date|current_timestamp|[+-]?(\d+(\.\d*)?|\.\d+)(e[+-]?\d+)?|0x[0-9a-f]+|'([^']|'')*'|x'[0-9a-f]*')$`)

// database_check_clause and database_where find a CHECK constraint and a
// WHERE in schema text that database_sql_bare has emptied of quoted text and
// comments.
var (
	database_check_clause = regexp.MustCompile(`(?i)\bcheck\s*\(`)
	database_where        = regexp.MustCompile(`(?i)\bwhere\b`)
)

// database_schema_computes refuses a table or index that computes on core's
// reads and writes: a generated column, a default that is not a literal, an
// expression index, or a CHECK constraint or partial index's condition that
// is not a plain comparison (database_condition_plain). Built-in functions
// alone can make one read or write allocate a gigabyte (zeroblob), and
// operators alone (a tree of ||, a LIKE against a long pattern) cost as much,
// so what is known to compute nothing is accepted rather than what computes
// looked for. The schemas core and the apps lay hold only such conditions
// (feeds' and forums' single-row settings, `check ( id = 1 )`, and partial
// indexes such as `where owner=1`, or one comparing a name with the empty
// string).
func database_schema_computes(database *sql.DB) error {
	rows, err := database.Query("select m.name, x.name, x.hidden, coalesce(x.dflt_value, '') from sqlite_master m join pragma_table_xinfo(m.name) x where m.type='table'")
	if err != nil {
		return err
	}
	var problem string
	for rows.Next() {
		var table, column, fallback string
		var hidden int
		if err := rows.Scan(&table, &column, &hidden, &fallback); err != nil {
			rows.Close()
			return err
		}
		if hidden == 2 || hidden == 3 {
			problem = "generated column " + table + "." + column
			break
		}
		if fallback != "" && !database_default_literal.MatchString(strings.TrimSpace(fallback)) {
			problem = "computed default on " + table + "." + column
			break
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if problem != "" {
		return fmt.Errorf("the schema holds a %s", problem)
	}

	var index string
	err = database.QueryRow("select i.name from sqlite_master i join pragma_index_xinfo(i.name) x where i.type='index' and x.cid=-2 limit 1").Scan(&index)
	if err == nil {
		return fmt.Errorf("the schema holds an expression index %s", index)
	}
	if err != sql.ErrNoRows {
		return err
	}

	rows, err = database.Query("select type, name, coalesce(sql, '') from sqlite_master where type in ('table', 'index')")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, name, text string
		if err := rows.Scan(&kind, &name, &text); err != nil {
			return err
		}
		// The clauses are found in the bare text, which keeps every offset,
		// and judged in the text itself, quoted names included.
		bare := database_sql_bare(text)
		if kind == "table" {
			for _, clause := range database_check_clause.FindAllStringIndex(bare, -1) {
				inside := database_sql_bracketed(bare, clause[1]-1)
				if !database_condition_plain(text[clause[1] : clause[1]+len(inside)]) {
					return fmt.Errorf("the schema holds a check constraint on %s that is not a plain comparison", name)
				}
			}
			continue
		}
		where := database_where.FindStringIndex(bare)
		if where != nil && !database_condition_plain(text[where[1]:]) {
			return fmt.Errorf("the schema holds index %s whose condition is not a plain comparison", name)
		}
	}
	return rows.Err()
}

// database_condition_maximum bounds a CHECK constraint or partial index
// condition from outside the server; those core and the apps lay are a few
// dozen bytes.
const database_condition_maximum = 1000

// database_number matches a numeric literal at the start of SQL text.
var database_number = regexp.MustCompile(`(?i)^(0x[0-9a-f]+|(\d+(\.\d*)?|\.\d+)(e[+-]?\d+)?)`)

// database_token is one token of a condition: its kind ("name", "literal",
// "keyword", "operator", "sign", or the bracket or comma itself) and text.
type database_token struct {
	kind string
	text string
}

// database_condition_plain reports whether SQL condition text computes
// nothing: comparisons of a column, bare or quoted, with a literal (=, ==,
// !=, <>, <, <=, >, >=, is [not], [not] in a bracketed list of literals),
// joined by and, or and not and grouped by brackets, within
// database_condition_maximum. Anything else is refused, a function called by
// any name and every other operator among it.
func database_condition_plain(text string) bool {
	if len(text) > database_condition_maximum {
		return false
	}
	tokens, ok := database_condition_tokens(text)
	if !ok {
		return false
	}
	parser := &database_condition{tokens: tokens}
	return parser.disjunction() && parser.at == len(tokens)
}

// database_condition_tokens splits condition text into tokens, setting
// whitespace and comments aside. A character no plain comparison holds
// answers false.
func database_condition_tokens(text string) ([]database_token, bool) {
	var tokens []database_token
	quoted := func(start int, end byte) int {
		for j := start + 1; j < len(text); j++ {
			if text[j] == end {
				if end != ']' && j+1 < len(text) && text[j+1] == end {
					j++
					continue
				}
				return j + 1
			}
		}
		return -1
	}
	word := func(c byte) bool {
		return c == '_' || c == '$' || c >= 0x80 || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
	}
	for i := 0; i < len(text); {
		c := text[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			i++
		case strings.HasPrefix(text[i:], "--"):
			for i < len(text) && text[i] != '\n' {
				i++
			}
		case strings.HasPrefix(text[i:], "/*"):
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return nil, false
			}
			i += end + 4
		case c == '\'' || ((c == 'x' || c == 'X') && i+1 < len(text) && text[i+1] == '\''):
			start := i
			if c != '\'' {
				i++
			}
			end := quoted(i, '\'')
			if end < 0 {
				return nil, false
			}
			tokens = append(tokens, database_token{"literal", text[start:end]})
			i = end
		case c == '"' || c == '`' || c == '[':
			closing := c
			if c == '[' {
				closing = ']'
			}
			end := quoted(i, closing)
			if end < 0 {
				return nil, false
			}
			tokens = append(tokens, database_token{"name", text[i:end]})
			i = end
		case (c >= '0' && c <= '9') || (c == '.' && i+1 < len(text) && text[i+1] >= '0' && text[i+1] <= '9'):
			number := database_number.FindString(text[i:])
			if number == "" || (i+len(number) < len(text) && word(text[i+len(number)])) {
				return nil, false
			}
			tokens = append(tokens, database_token{"literal", number})
			i += len(number)
		case word(c):
			end := i
			for end < len(text) && word(text[end]) {
				end++
			}
			switch lower := strings.ToLower(text[i:end]); lower {
			case "and", "or", "not", "in", "is":
				tokens = append(tokens, database_token{"keyword", lower})
			case "null", "true", "false":
				tokens = append(tokens, database_token{"literal", lower})
			default:
				tokens = append(tokens, database_token{"name", text[i:end]})
			}
			i = end
		default:
			found := false
			for _, symbol := range []string{"==", "!=", "<>", "<=", ">=", "=", "<", ">", "(", ")", ",", "-", "+"} {
				if strings.HasPrefix(text[i:], symbol) {
					kind := symbol
					switch symbol {
					case "-", "+":
						kind = "sign"
					case "(", ")", ",":
					default:
						kind = "operator"
					}
					tokens = append(tokens, database_token{kind, symbol})
					i += len(symbol)
					found = true
					break
				}
			}
			if !found {
				return nil, false
			}
		}
	}
	return tokens, true
}

// database_condition parses a condition's tokens by the grammar
// database_condition_plain accepts.
type database_condition struct {
	tokens []database_token
	at     int
}

// take consumes the next token if it is of kind and, when text is not empty,
// reads text.
func (p *database_condition) take(kind, text string) bool {
	if p.at < len(p.tokens) && p.tokens[p.at].kind == kind && (text == "" || p.tokens[p.at].text == text) {
		p.at++
		return true
	}
	return false
}

// disjunction is conjunctions joined by or.
func (p *database_condition) disjunction() bool {
	if !p.conjunction() {
		return false
	}
	for p.take("keyword", "or") {
		if !p.conjunction() {
			return false
		}
	}
	return true
}

// conjunction is negations joined by and.
func (p *database_condition) conjunction() bool {
	if !p.negation() {
		return false
	}
	for p.take("keyword", "and") {
		if !p.negation() {
			return false
		}
	}
	return true
}

// negation is a comparison or a bracketed disjunction, after any number of
// nots.
func (p *database_condition) negation() bool {
	for p.take("keyword", "not") {
	}
	if p.take("(", "") {
		return p.disjunction() && p.take(")", "")
	}
	return p.comparison()
}

// comparison is a column compared with a literal, tested with is [not]
// against one, or found [not] in a bracketed list of them.
func (p *database_condition) comparison() bool {
	if !p.take("name", "") {
		return false
	}
	if p.take("operator", "") {
		return p.literal()
	}
	if p.take("keyword", "is") {
		p.take("keyword", "not")
		return p.literal()
	}
	p.take("keyword", "not")
	if !p.take("keyword", "in") || !p.take("(", "") {
		return false
	}
	for {
		if !p.literal() {
			return false
		}
		if p.take(")", "") {
			return true
		}
		if !p.take(",", "") {
			return false
		}
	}
}

// literal is a literal, a number after one sign included.
func (p *database_condition) literal() bool {
	p.take("sign", "")
	return p.take("literal", "")
}

// database_sql_bracketed returns the text inside the bracket that opens at
// start in bare SQL text, up to its matching close or the end of the text.
func database_sql_bracketed(bare string, start int) string {
	depth := 0
	for i := start; i < len(bare); i++ {
		switch bare[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return bare[start+1 : i]
			}
		}
	}
	return bare[start+1:]
}

// database_sql_bare replaces the quoted strings, quoted names and comments in
// SQL text with spaces, so a keyword search sees only the statement's own
// words: a column named "check" or a comment between CHECK and its bracket
// changes nothing.
func database_sql_bare(text string) string {
	out := []byte(text)
	for i := 0; i < len(out); i++ {
		switch c := out[i]; {
		case c == '\'' || c == '"' || c == '`' || c == '[':
			end := c
			if c == '[' {
				end = ']'
			}
			j := i + 1
			for j < len(out) {
				if out[j] == end {
					if end != ']' && j+1 < len(out) && out[j+1] == end {
						j += 2
						continue
					}
					break
				}
				j++
			}
			for k := i; k <= j && k < len(out); k++ {
				out[k] = ' '
			}
			i = j
		case c == '-' && i+1 < len(out) && out[i+1] == '-':
			j := i
			for j < len(out) && out[j] != '\n' {
				out[j] = ' '
				j++
			}
			i = j
		case c == '/' && i+1 < len(out) && out[i+1] == '*':
			j := i
			for j < len(out) && !(out[j] == '*' && j+1 < len(out) && out[j+1] == '/') {
				out[j] = ' '
				j++
			}
			for k := j; k < j+2 && k < len(out); k++ {
				out[k] = ' '
			}
			i = j + 1
		}
	}
	return string(out)
}

// db_quick_check runs PRAGMA quick_check read-only and returns the result and
// whether it reached a verdict. ran=false is transient (open or lock), NOT
// corruption. A malformed DB makes quick_check itself error; that error text is
// the verdict, so it maps to ran=true.
func db_quick_check(path string) (result string, ran bool) {
	return db_quick_check_source(db_source_read(path) + "&_pragma=busy_timeout(5000)")
}

// db_quick_check_foreign is db_quick_check for a database from outside the
// server (a restore bundle's), run so that nothing its schema wrote executes:
// no CHECK constraint is evaluated on its rows (a read-only open does not
// parse them either), and no function its schema names runs unless SQLite
// holds it harmless.
func db_quick_check_foreign(path string) (result string, ran bool) {
	return db_quick_check_source(db_source_read(path) + "&_pragma=busy_timeout(5000)&_pragma=ignore_check_constraints(1)&_pragma=trusted_schema(0)")
}

// db_quick_check_source is db_quick_check over the database source names.
func db_quick_check_source(source string) (result string, ran bool) {
	d, err := sql.Open("sqlite3", source)
	if err != nil {
		return "", false
	}
	defer d.Close()
	var r string
	if err := d.QueryRow("PRAGMA quick_check(1)").Scan(&r); err != nil {
		message := err.Error()
		if strings.Contains(message, "malformed") || strings.Contains(message, "not a database") || strings.Contains(message, "corrupt") {
			return message, true
		}
		return "", false
	}
	return r, true
}

// snapshot_copy_db copies source to destination using SQLite's online
// backup API. Returns the size of the resulting file.
func snapshot_copy_db(source, destination string) (int64, error) {
	database, err := sql.Open("sqlite3", db_source_read(source)+"&_pragma=busy_timeout(5000)")
	if err != nil {
		return 0, fmt.Errorf("open source %s: %w", source, err)
	}
	defer database.Close()

	_ = os.Remove(destination)

	ctx := context.Background()
	source_connection, err := database.Conn(ctx)
	if err != nil {
		return 0, fmt.Errorf("source conn: %w", err)
	}
	defer source_connection.Close()

	raw_error := source_connection.Raw(func(driver any) error {
		dc, ok := driver.(sqlitedrv.Conn)
		if !ok {
			return fmt.Errorf("driver conn does not implement sqlitedrv.Conn")
		}
		return dc.Raw().Backup("main", destination)
	})
	if raw_error != nil {
		return 0, fmt.Errorf("backup: %w", raw_error)
	}

	information, err := os.Stat(destination)
	if err != nil {
		return 0, err
	}
	return information.Size(), nil
}
