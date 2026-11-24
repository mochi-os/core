// Mochi server: audit lines hold their values, whatever the values hold
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// A value of letters, digits and @._:+-/ is written as it is; anything else
// is quoted, so a space, an equals sign or a newline from an anonymous
// request cannot begin a field or a line of its own; and a value is cut to a
// few hundred bytes, at a character boundary.
func TestAuditValue(t *testing.T) {
	for _, value := range []string{"alice@example.com", "203.0.113.9", "2001:db8::1", "user_not_found", "a+b-c/d.e", "Zz09", ""} {
		if got := audit_value(value); got != value {
			t.Errorf("audit_value(%q) = %q, want it as it is", value, got)
		}
	}
	for _, value := range []string{
		"a ip=203.0.113.9 reason=suspended",
		"x\n2026-11-17 10:00:00.000000 [AUTH] login user=admin@example.org ip=10.0.0.5",
		"a\rb", `quote"d`, "tab\there", "é", "a=b",
	} {
		got := audit_value(value)
		if got != strconv.Quote(value) {
			t.Errorf("THE POINT: audit_value(%q) = %q, want it quoted", value, got)
		}
		if strings.ContainsAny(got, "\n\r") || strings.Count(got, " ") > strings.Count(value, " ") {
			t.Errorf("THE POINT: audit_value(%q) = %q still ends a line or adds a field", value, got)
		}
	}

	long := audit_value(strings.Repeat("a", 1000))
	if len(long) != audit_maximum {
		t.Errorf("THE POINT: a 1000-byte value was written as %d bytes, want %d", len(long), audit_maximum)
	}
	wide, err := strconv.Unquote(audit_value(strings.Repeat("é", 300)))
	if err != nil || len(wide) > audit_maximum || !utf8.ValidString(wide) {
		t.Errorf("a long multibyte value was cut to %d bytes, valid %v, %v; want at most %d whole characters", len(wide), utf8.ValidString(wide), err, audit_maximum)
	}
}

// audit_writers are the functions that write a line already made, and those
// that open and close the trail: every other audit_ function makes a line.
var audit_writers = map[string]bool{
	"audit_init": true, "audit_close": true, "audit_syslog_available": true, "audit_write": true,
	"audit_log_auth": true, "audit_log_daemon": true, "audit_log_ops": true,
}

// Every field of every audit line, on both platforms, is written through
// audit_value: each %s of a line's format takes an audit_value call, and no
// line is written but one made by fmt.Sprintf or a literal. Parsed rather
// than compiled, since the Windows file is built only there.
func TestEveryAuditFieldIsWrittenThroughAuditValue(t *testing.T) {
	for _, file := range []string{"audit_unix.go", "audit_windows.go"} {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		lines := 0
		for _, declaration := range parsed.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || !strings.HasPrefix(function.Name.Name, "audit_") || audit_writers[function.Name.Name] {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				name := audit_call_name(call)
				if name != "audit_log_auth" && name != "audit_log_daemon" && name != "audit_log_ops" && name != "audit_write" {
					return true
				}
				message := call.Args[len(call.Args)-1]
				if _, literal := message.(*ast.BasicLit); literal {
					return true
				}
				made, ok := message.(*ast.CallExpr)
				if !ok || audit_call_name(made) != "fmt.Sprintf" {
					t.Errorf("THE POINT: %s %s writes a line it did not make with fmt.Sprintf", file, function.Name.Name)
					return true
				}
				lines++
				format, _ := strconv.Unquote(made.Args[0].(*ast.BasicLit).Value)
				for i, verb := range audit_verbs(format) {
					if i+1 >= len(made.Args) {
						t.Errorf("%s %s has more verbs than values", file, function.Name.Name)
						break
					}
					if verb != 's' {
						continue
					}
					value, ok := made.Args[i+1].(*ast.CallExpr)
					if !ok || audit_call_name(value) != "audit_value" {
						t.Errorf("THE POINT: %s %s writes field %d of %q without audit_value", file, function.Name.Name, i+1, format)
					}
				}
				return true
			})
		}
		if lines < 30 {
			t.Errorf("%s: only %d audit lines found; this test is reading the wrong file", file, lines)
		}
	}
}

// audit_call_name is the name a call is made by: "f" or "package.f".
func audit_call_name(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		if base, ok := fun.X.(*ast.Ident); ok {
			return base.Name + "." + fun.Sel.Name
		}
	}
	return ""
}

// audit_verbs are a format's verbs in order, %% left out.
func audit_verbs(format string) []byte {
	var verbs []byte
	for i := 0; i+1 < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		i++
		if format[i] != '%' {
			verbs = append(verbs, format[i])
		}
	}
	return verbs
}
