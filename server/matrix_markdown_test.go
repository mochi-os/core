// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// Matrix HTML (formatted_body) read as chat's Markdown subset.
func TestMatrixMarkdown(t *testing.T) {
	cases := []struct{ name, html, want string }{
		{"bold", "<strong>bold from matrix</strong>", "**bold from matrix**"},
		{"b", "<b>x</b>", "**x**"},
		{"italic", "<em>it</em>", "_it_"},
		{"i", "<i>it</i>", "_it_"},
		{"struck", "<del>gone</del> <s>s</s> <strike>k</strike>", "~~gone~~ ~~s~~ ~~k~~"},
		{"code", "run <code>a*b_c</code> now", "run `a*b_c` now"},
		{"code with a backtick", "<code>a`b</code>", "``a`b``"},
		{"code starting with a backtick", "<code>`a</code>", "`` `a ``"},
		{"literal markers", "2*3*4 and snake_case ~x~ [y] a\\b `c`", "2\\*3\\*4 and snake\\_case \\~x\\~ \\[y\\] a\\\\b \\`c\\`"},
		{"mention token typed", "@[Name]", "@\\[Name\\]"},
		{"link", `<a href="https://x.com">link</a>`, "[link](https://x.com)"},
		{"link with parentheses and a space", `<a href="https://en.wikipedia.org/wiki/A_(b) c">w</a>`, "[w](https://en.wikipedia.org/wiki/A_%28b%29%20c)"},
		{"mailto", `<a href="mailto:a@b.c">mail</a>`, "[mail](mailto:a@b.c)"},
		{"pill", `<a href="https://matrix.to/#/@alice:example.org">Alice</a>: hi`, "[Alice](https://matrix.to/#/@alice:example.org): hi"},
		{"javascript link", `<a href="javascript:alert(1)">x</a>`, "x"},
		{"relative link", `<a href="/x">x</a>`, "x"},
		{"empty link", `<a href="https://x.com"> </a>`, ""},
		{"bold link", `<a href="https://x.com"><b>bold</b> link</a>`, "[**bold** link](https://x.com)"},
		{"nested marks", "<b>a <i>b</i> c</b>", "**a _b_ c**"},
		{"adjacent bold", "<b>a</b><b>b</b>", "**ab**"},
		{"space moved outside", "a<b> b </b>c", "a **b** c"},
		{"bold inside a word", "un<b>believ</b>able", "un**believ**able"},
		{"italic ending in an underscore", "<em>a_</em> b", "_a_\\_ b"},
		{"italic ending in underscores", "<em>a__</em>", "_a_\\_\\_"},
		{"italic of underscores alone", "<em>__</em>", "\\_\\_"},
		{"bold then italic ending in an underscore", "<b>a.</b><i>b_</i>", "**a.**_b_\\_"},
		{"italic ending in an underscore then bold", "<i>x_</i><b>.y</b>", "_x_\\_**.y**"},
		{"link with a no-break space", "<a href=\"https://x.com/a\u00a0b\">l</a>", "[l](https://x.com/a%C2%A0b)"},
		{"italic ending in an asterisk", "<em>a*</em> b", "_a\\*_ b"},
		{"italic inside a word dropped", "un<em>believ</em>able", "unbelievable"},
		{"struck inside a word", "un<del>believ</del>able", "un~~believ~~able"},
		{"line break", "a<br>b", "a\nb"},
		{"line break and new line", "a<br />\nb", "a\nb"},
		{"two line breaks", "a<br><br>b", "a\n\nb"},
		{"white space collapsed", "  a \n\t b  ", "a b"},
		{"paragraphs", "<p>a</p>\n<p>b</p>", "a\n\nb"},
		{"heading is text", "<h1>Title</h1><p>text</p>", "Title\n\ntext"},
		{"quote", "<blockquote>\n<p>q</p>\n</blockquote>\n<p>after</p>", "> q\n\nafter"},
		{"quote of two paragraphs", "<blockquote><p>a</p><p>b</p></blockquote>", "> a\n>\n> b"},
		{"nested quote", "<blockquote>a<blockquote>b</blockquote></blockquote>", "> a\n>\n> > b"},
		{"bullets", "<ul>\n<li>one</li>\n<li><strong>two</strong></li>\n</ul>", "- one\n- **two**"},
		{"numbered", `<ol start="3"><li>a</li><li>b</li></ol>`, "3. a\n4. b"},
		{"numbered from one", "<ol><li>a</li><li>b</li></ol>", "1. a\n2. b"},
		{"nested list flattens", "<ul><li>a<ul><li>b</li></ul></li><li>c</li></ul>", "- a\n- b\n- c"},
		{"item paragraphs join", "<ul><li><p>a</p><p>b</p></li></ul>", "- a b"},
		{"empty item", "<ul><li></li><li>a</li></ul>", "- a"},
		{"list after text", "intro<ul><li>a</li></ul>outro", "intro\n\n- a\n\noutro"},
		{"code block", "<pre><code class=\"language-go\">a := 1\nb := *a\n</code></pre>", "```\na := 1\nb := *a\n```"},
		{"code block keeps space", "<pre><code>  x  y</code></pre>", "```\n  x  y\n```"},
		{"code block holding a fence", "<pre><code>a\n```\nb</code></pre>", "`a`\n```` ``` ````\n`b`"},
		{"text that would start a list", "- x", "\\- x"},
		{"text that would start a numbered list", "1. x", "1\\. x"},
		{"text that would start a quote", "&gt; x", "\\> x"},
		{"emoticon stays", "&gt;_&lt;", ">\\_<"},
		{"entities", "a &amp; b &lt;c&gt;", "a & b <c>"},
		{"reply fallback", "<mx-reply><blockquote><a href=\"https://matrix.to/#/!r/$e\">In reply to</a> <b>quoted</b></blockquote></mx-reply>answer", "answer"},
		{"reply fallback alone", "<mx-reply><blockquote>q</blockquote></mx-reply>", ""},
		{"unknown elements are text", `<span data-mx-color="#f00">red</span> <font>f</font> <u>u</u> <sup>2</sup>`, "red f u 2"},
		{"image is its description", `<img src="mxc://a/b" alt=":cat:"> hi`, ":cat: hi"},
		{"script dropped", "<script>alert(1)</script>ok", "ok"},
		{"table cells", "<table><tr><td>a</td><td>b</td></tr><tr><td>c</td></tr></table>", "a b\n\nc"},
		{"empty", "", ""},
		{"only space", " <p> </p> ", ""},
	}
	for _, c := range cases {
		if got := matrix_markdown(c.html); got != c.want {
			t.Errorf("%s: matrix_markdown(%q) = %q, want %q", c.name, c.html, got, c.want)
		}
	}
}

// A quote deeper than the reader follows is left as its text, and hostile
// nesting and length finish quickly.
func TestMatrixMarkdownHostile(t *testing.T) {
	deep := strings.Repeat("<blockquote>", 12) + "x" + strings.Repeat("</blockquote>", 12)
	if got, want := matrix_markdown(deep), strings.Repeat("> ", 8)+"x"; got != want {
		t.Errorf("deep quote = %q, want %q", got, want)
	}
	inputs := []string{
		strings.Repeat("<blockquote>", 20000),
		strings.Repeat("<b><i><del><a href=\"https://x.com\"><code>", 5000),
		strings.Repeat("<ul><li>", 10000),
		strings.Repeat("*_~`[]\\", 10000),
		strings.Repeat("a<br>", 20000),
		strings.Repeat("<p>a</p>", 20000),
	}
	for _, input := range inputs {
		start := time.Now()
		matrix_markdown(input)
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Errorf("%d bytes took %v", len(input), elapsed)
		}
	}
}

// A message and an edit that came with HTML reach the app with its Markdown
// beside the plain body; one without HTML, or with another format, does not.
func TestMatrixTimelineMarkdown(t *testing.T) {
	state := &matrix_state{user: "@me:example.org", direct: map[string]bool{}, names: map[string]string{}}
	read := func(content map[string]any) map[string]any {
		return state.timeline("!r:example.org", &matrix_event{Type: "m.room.message", Sender: "@a:example.org", ID: "$e", Content: content})
	}
	html := func(content map[string]any, formatted string) map[string]any {
		content["format"] = "org.matrix.custom.html"
		content["formatted_body"] = formatted
		return content
	}

	m := read(html(map[string]any{"msgtype": "m.text", "body": "**bold**"}, "<strong>bold</strong>"))
	if m["body"] != "**bold**" || m["markdown"] != "**bold**" {
		t.Errorf("formatted message = %v", m)
	}
	m = read(map[string]any{"msgtype": "m.text", "body": "**bold**"})
	if _, ok := m["markdown"]; ok || m["body"] != "**bold**" {
		t.Errorf("plain message = %v", m)
	}
	m = read(map[string]any{"msgtype": "m.text", "body": "x", "format": "other", "formatted_body": "<b>x</b>"})
	if _, ok := m["markdown"]; ok {
		t.Errorf("other format = %v", m)
	}
	m = read(html(map[string]any{"msgtype": "m.text", "body": "> <@b:example.org> q\n\nanswer", "m.relates_to": map[string]any{"m.in_reply_to": map[string]any{"event_id": "$q"}}}, "<mx-reply><blockquote>q</blockquote></mx-reply><em>answer</em>"))
	if m["body"] != "answer" || m["markdown"] != "_answer_" || m["reply"] != "$q" {
		t.Errorf("reply = %v", m)
	}
	m = read(html(map[string]any{"msgtype": "m.emote", "body": "waves"}, "<b>waves</b>"))
	if m["body"] != "* waves" || m["markdown"] != "\\* **waves**" {
		t.Errorf("emote = %v", m)
	}
	m = read(html(map[string]any{"msgtype": "m.text", "body": "x"}, "<mx-reply>q</mx-reply>"))
	if _, ok := m["markdown"]; ok {
		t.Errorf("nothing left = %v", m)
	}

	edit := read(map[string]any{"msgtype": "m.text", "body": "* new", "m.relates_to": map[string]any{"rel_type": "m.replace", "event_id": "$old"}, "m.new_content": html(map[string]any{"msgtype": "m.text", "body": "new"}, "<i>new</i>")})
	if edit["kind"] != "edit" || edit["body"] != "new" || edit["markdown"] != "_new_" {
		t.Errorf("edit = %v", edit)
	}
	edit = read(map[string]any{"msgtype": "m.text", "body": "* new", "m.relates_to": map[string]any{"rel_type": "m.replace", "event_id": "$old"}, "m.new_content": map[string]any{"msgtype": "m.text", "body": "new"}})
	if _, ok := edit["markdown"]; ok {
		t.Errorf("plain edit = %v", edit)
	}
}

// An app's html goes as Matrix's formatted body beside the plain text, in a
// message, a caption and both halves of an edit; without it the content is
// as it always was.
func TestMatrixContentFormatted(t *testing.T) {
	plain, err := matrix_content(map[string]any{"content": "hi"})
	if err != nil || !reflect.DeepEqual(plain, map[string]any{"msgtype": "m.text", "body": "hi"}) {
		t.Fatalf("plain = %v, %v", plain, err)
	}
	content, err := matrix_content(map[string]any{"content": "bold", "html": "<strong>bold</strong>", "reply": "$q"})
	if err != nil {
		t.Fatal(err)
	}
	if content["body"] != "bold" || content["format"] != "org.matrix.custom.html" || content["formatted_body"] != "<strong>bold</strong>" || content["m.relates_to"] == nil {
		t.Errorf("formatted = %v", content)
	}
	file := map[string]any{"url": "mxc://a/b", "name": "a.png", "type": "image/png"}
	caption, err := matrix_content(map[string]any{"content": "look", "html": "<b>look</b>", "file": file})
	if err != nil || caption["formatted_body"] != "<b>look</b>" || caption["body"] != "look" {
		t.Errorf("caption = %v, %v", caption, err)
	}
	bare, err := matrix_content(map[string]any{"html": "<b>x</b>", "file": file})
	if err != nil || bare["format"] != nil {
		t.Errorf("file alone = %v, %v", bare, err)
	}

	edit := matrix_edit("$e", map[string]any{"content": "new", "html": "<i>new</i>"})
	updated, _ := edit["m.new_content"].(map[string]any)
	if edit["body"] != "* new" || edit["formatted_body"] != "* <i>new</i>" || edit["format"] != "org.matrix.custom.html" || updated["body"] != "new" || updated["formatted_body"] != "<i>new</i>" || updated["format"] != "org.matrix.custom.html" {
		t.Errorf("edit = %v", edit)
	}
	want := map[string]any{
		"msgtype":       "m.text",
		"body":          "* new",
		"m.new_content": map[string]any{"msgtype": "m.text", "body": "new"},
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": "$e"},
	}
	if got := matrix_edit("$e", map[string]any{"content": "new"}); !reflect.DeepEqual(got, want) {
		t.Errorf("plain edit = %v", got)
	}
}
