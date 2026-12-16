// Mochi server: Tests for quoting posts on other networks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// TestQuoteActivityPub: a status is read as its object, with the content
// warning first and the text from its HTML, the first image attachment, the
// time it was published and the author resolved; a Lemmy page carries its
// title and its image property; an actor document is not a post.
func TestQuoteActivityPub(t *testing.T) {
	d := resolve_test_install(t, map[string]string{
		"https://mastodon.social/@alice/1":    `{"id":"https://mastodon.social/users/alice/statuses/1","type":"Note","summary":"<p>Spoilers</p>","content":"<p>Hello <b>world</b></p><p>Second</p>","attributedTo":"https://mastodon.social/users/alice","url":"https://mastodon.social/@alice/1","published":"2026-10-01T12:00:00Z","attachment":[{"type":"Document","mediaType":"video/mp4","url":"https://files.example/a.mp4"},{"type":"Document","mediaType":"image/png","url":"https://files.example/a.png"}]}`,
		"https://mastodon.social/users/alice": `{"id":"https://mastodon.social/users/alice","type":"Person","preferredUsername":"alice","name":"Alice","url":"https://mastodon.social/@alice","icon":{"type":"Image","url":"https://files.example/alice.png"}}`,
		"https://lemmy.world/post/7":          `{"id":"https://lemmy.world/post/7","type":"Page","name":"A title","content":"<p>Body</p>","attributedTo":{"type":"Person","id":"https://lemmy.world/u/bob"},"image":{"type":"Image","url":"https://lemmy.world/pictrs/7.png"},"published":"2026-10-02T00:00:00Z"}`,
	})
	quote, err := quote_activitypub(context.Background(), nil, "https://mastodon.social/@alice/1", true)
	if err != nil {
		t.Fatal(err)
	}
	if quote["text"] != "Spoilers\n\nHello world\nSecond" || quote["image"] != "https://files.example/a.png" || quote["created"] != int64(1790856000) || quote["id"] != "https://mastodon.social/users/alice/statuses/1" || quote["url"] != "https://mastodon.social/@alice/1" {
		t.Errorf("quote = %+v", quote)
	}
	author, _ := quote["author"].(map[string]any)
	if author["name"] != "Alice" || author["address"] != "@alice@mastodon.social" || author["avatar"] != "https://files.example/alice.png" || author["url"] != "https://mastodon.social/@alice" {
		t.Errorf("author = %+v", author)
	}
	if d.fetches != 2 {
		t.Errorf("fetches = %d, want the object and the actor", d.fetches)
	}

	quote, err = quote_activitypub(context.Background(), nil, "https://lemmy.world/post/7", true)
	if err != nil {
		t.Fatal(err)
	}
	if quote["text"] != "A title\n\nBody" || quote["image"] != "https://lemmy.world/pictrs/7.png" {
		t.Errorf("page quote = %+v", quote)
	}
	// The author did not resolve: the identifier stands in.
	if author, _ := quote["author"].(map[string]any); author["id"] != "https://lemmy.world/u/bob" || author["name"] != "" {
		t.Errorf("unresolved author = %+v", author)
	}

	if _, err := quote_activitypub(context.Background(), nil, "https://mastodon.social/users/alice", true); err == nil {
		t.Error("an actor document quoted as a post")
	}
}

// TestQuoteObjectHostMustMatch: an object whose id names another host is read
// from that host, once, which must serve it under its own id; a host that does
// not is refused, and the original is not followed further.
func TestQuoteObjectHostMustMatch(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	d := resolve_test_install(t, map[string]string{
		"https://lemmy.world/post/9":     `{"id":"https://programming.dev/post/4","type":"Page","name":"Shown on another instance","content":"<p>stale copy</p>"}`,
		"https://programming.dev/post/4": `{"id":"https://programming.dev/post/4","type":"Page","name":"The original","content":"<p>Body</p>"}`,
		"https://evil.example/1":         `{"id":"https://mastodon.social/users/alice/statuses/1","type":"Note","content":"x"}`,
		"https://evil.example/2":         `{"id":"https://relay.example/x","type":"Note","content":"x"}`,
		"https://relay.example/x":        `{"id":"https://elsewhere.example/y","type":"Note","content":"x"}`,
	})
	quote, err := quote_fetch(context.Background(), alice, "https://lemmy.world/post/9")
	if err != nil {
		t.Fatal(err)
	}
	if quote["text"] != "The original\n\nBody" || quote["id"] != "https://programming.dev/post/4" || d.fetches != 2 {
		t.Errorf("quote = %+v, fetches %d", quote, d.fetches)
	}
	if _, err := quote_fetch(context.Background(), alice, "https://evil.example/1"); err == nil {
		t.Error("an object whose claimed host does not serve it was accepted")
	}
	if _, err := quote_fetch(context.Background(), alice, "https://evil.example/2"); err == nil {
		t.Error("a chain of claimed ids was followed past the first")
	}
}

// TestQuoteDeadline: mochi.url.quote gives up on a host that does not answer
// once quote_deadline has passed, answering None, rather than holding its
// caller for as long as each request's own timeout allows.
func TestQuoteDeadline(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	resolve_test_install(t, nil)
	saved := quote_deadline
	quote_deadline = 100 * time.Millisecond
	t.Cleanup(func() { quote_deadline = saved })
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return []byte(`{"id":"https://slow.example/1","type":"Note","content":"<p>Late</p>"}`), nil
		}
	}
	thread := create_test_thread(alice, create_external_app("app1"))
	begun := time.Now()
	value, err := api_url_quote(thread, sl.NewBuiltin("mochi.url.quote", api_url_quote), sl.Tuple{sl.String("https://slow.example/1")}, nil)
	if err != nil || value != sl.None {
		t.Errorf("THE POINT: a host that does not answer quotes nothing: %v, %v", value, err)
	}
	if took := time.Since(begun); took > 2*time.Second {
		t.Errorf("THE POINT: the caller held %v by a host that does not answer, past the deadline", took)
	}
}

// TestQuoteBluesky: a post link on the Bluesky app resolves the handle, reads
// the record from the data server and shows its first image as a blob.
func TestQuoteBluesky(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	d := resolve_test_install(t, map[string]string{
		"https://bob.bsky.social/.well-known/atproto-did": did,
		"https://plc.directory/" + did:                    `{"alsoKnownAs":["at://bob.bsky.social"],"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":"https://pds.example"}]}`,
		"https://pds.example/xrpc/com.atproto.repo.getRecord?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.actor.profile&rkey=self": `{"value":{"displayName":"Bob"}}`,
		"https://pds.example/xrpc/com.atproto.repo.getRecord?repo=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.feed.post&rkey=3abc":     `{"uri":"at://` + did + `/app.bsky.feed.post/3abc","cid":"bafypost","value":{"text":"Hi there","createdAt":"2026-10-03T00:00:00Z","embed":{"$type":"app.bsky.embed.images","images":[{"alt":"A cat","image":{"ref":{"$link":"bafyimage"}}}]}}}`,
	})
	saved := bluesky_lookup
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return nil, context.Canceled }
	t.Cleanup(func() { bluesky_lookup = saved })

	quote, err := quote_fetch(context.Background(), alice, "https://bsky.app/profile/bob.bsky.social/post/3abc")
	if err != nil {
		t.Fatal(err)
	}
	if quote["network"] != "bluesky" || quote["text"] != "Hi there" || quote["id"] != "at://"+did+"/app.bsky.feed.post/3abc" || quote["url"] != "https://bsky.app/profile/bob.bsky.social/post/3abc" || quote["created"] != int64(1790985600) {
		t.Errorf("quote = %+v", quote)
	}
	if quote["image"] != "https://pds.example/xrpc/com.atproto.sync.getBlob?did=did%3Aplc%3Aewvi7nxzyoun6zhxrhs64oiz&cid=bafyimage" {
		t.Errorf("image = %v", quote["image"])
	}
	if author, _ := quote["author"].(map[string]any); author["name"] != "Bob" || author["address"] != "@bob.bsky.social" || author["id"] != did {
		t.Errorf("author = %+v", author)
	}
	if d.fetches != 4 {
		t.Errorf("fetches = %d, want the handle, the identity, the profile and the record", d.fetches)
	}

	// Through the API, with the network off, the answer is None.
	thread := create_test_thread(alice, create_external_app("app1"))
	fn := sl.NewBuiltin("mochi.url.quote", api_url_quote)
	value, err := api_url_quote(thread, fn, sl.Tuple{sl.String("https://bsky.app/profile/bob.bsky.social/post/3abc")}, nil)
	if err != nil || value == sl.None {
		t.Errorf("quote through the API = %v, %v", value, err)
	}
	setting_set("bluesky", "false")
	value, err = api_url_quote(thread, fn, sl.Tuple{sl.String("https://bsky.app/profile/bob.bsky.social/post/3abc")}, nil)
	if err != nil || value != sl.None {
		t.Errorf("quote with Bluesky off = %v, %v", value, err)
	}
	setting_set("bluesky", "true")
	value, err = api_url_quote(thread, fn, sl.Tuple{sl.String("https://example.com/page")}, nil)
	if err != nil || value != sl.None {
		t.Errorf("quote of an unanswered page = %v, %v", value, err)
	}
}

// TestQuotePicture: mochi.url.picture fetches only a picture the quoted post
// itself names - its image or its author's avatar, read as mochi.url.quote
// reads the post - under the post's network, and answers a raster image of at
// most the cap; a post with no such picture, an SVG, a page or an over-size
// picture answers None without anything served.
func TestQuotePicture(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	status := func(id string, image string) string {
		attachment := ""
		if image != "" {
			attachment = `,"attachment":[{"type":"Document","mediaType":"image/png","url":"` + image + `"}]`
		}
		return `{"id":"https://mastodon.social/users/alice/statuses/` + id + `","type":"Note","content":"<p>Hello</p>","attributedTo":"https://mastodon.social/users/alice"` + attachment + `}`
	}
	resolve_test_install(t, map[string]string{
		"https://mastodon.social/@alice/1":    status("1", "https://files.example/a.png"),
		"https://mastodon.social/@alice/2":    status("2", ""),
		"https://mastodon.social/@alice/3":    status("3", "https://files.example/drawing.svg"),
		"https://mastodon.social/@alice/4":    status("4", "https://files.example/big.png"),
		"https://mastodon.social/@alice/5":    status("5", "https://files.example/page.html"),
		"https://mastodon.social/users/alice": `{"id":"https://mastodon.social/users/alice","type":"Person","preferredUsername":"alice","name":"Alice","url":"https://mastodon.social/@alice","icon":{"type":"Image","url":"https://files.example/alice.jpg"}}`,
	})
	png := []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
	jpeg := []byte("\xff\xd8\xff\xe0\x00\x10JFIF\x00")
	pictures := map[string][]byte{
		"https://files.example/a.png":       png,
		"https://files.example/alice.jpg":   jpeg,
		"https://files.example/drawing.svg": []byte(`<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`),
		"https://files.example/big.png":     append(append([]byte{}, png...), make([]byte, quote_picture_maximum)...),
		"https://files.example/page.html":   []byte("<!DOCTYPE html><html><script>alert(1)</script></html>"),
	}
	var asked []string
	var networks []string
	saved := quote_picture_fetch
	quote_picture_fetch = func(ctx context.Context, user *User, network string, address string) ([]byte, error) {
		asked = append(asked, address)
		networks = append(networks, network)
		body, ok := pictures[address]
		if !ok {
			return nil, fmt.Errorf("no picture at %s", address)
		}
		return body, nil
	}
	t.Cleanup(func() { quote_picture_fetch = saved })

	thread := create_test_thread(alice, create_external_app("app1"))
	fn := sl.NewBuiltin("mochi.url.picture", api_url_picture)
	picture := func(link, kind string) (sl.Value, error) {
		return api_url_picture(thread, fn, sl.Tuple{sl.String(link), sl.String(kind)}, nil)
	}
	field := func(value sl.Value, key string) sl.Value {
		dict, ok := value.(*sl.Dict)
		if !ok {
			return nil
		}
		v, _, _ := dict.Get(sl.String(key))
		return v
	}

	value, err := picture("https://mastodon.social/@alice/1", "image")
	if err != nil || field(value, "type") != sl.String("image/png") || field(value, "body") != sl.Bytes(png) {
		t.Errorf("post image = %v, %v", value, err)
	}
	if len(asked) != 1 || asked[0] != "https://files.example/a.png" || networks[0] != "fediverse" {
		t.Errorf("asked %v on %v, want the post's own image on the fediverse", asked, networks)
	}
	value, err = picture("https://mastodon.social/@alice/1", "avatar")
	if err != nil || field(value, "type") != sl.String("image/jpeg") || field(value, "body") != sl.Bytes(jpeg) {
		t.Errorf("author avatar = %v, %v", value, err)
	}
	if len(asked) != 2 || asked[1] != "https://files.example/alice.jpg" {
		t.Errorf("asked %v, want the author's avatar", asked)
	}

	// A post with no image asks for nothing.
	if value, err := picture("https://mastodon.social/@alice/2", "image"); err != nil || value != sl.None || len(asked) != 2 {
		t.Errorf("post with no image = %v, %v, asked %v", value, err, asked)
	}
	// What the post names is served only when it is a raster image within the cap.
	for _, link := range []string{"https://mastodon.social/@alice/3", "https://mastodon.social/@alice/4", "https://mastodon.social/@alice/5"} {
		if value, err := picture(link, "image"); err != nil || value != sl.None {
			t.Errorf("%s = type %v, %v, want None", link, field(value, "type"), err)
		}
	}
	// A link that is not a post, and a picture that is neither kind.
	if value, err := picture("https://example.com/page", "image"); err != nil || value != sl.None {
		t.Errorf("an unanswered page = %v, %v", value, err)
	}
	if _, err := picture("https://mastodon.social/@alice/1", "banner"); err == nil {
		t.Error("a picture kind other than image or avatar was accepted")
	}
}

// TestAccountPicture: mochi.account.picture fetches the avatar a person's own
// profile names, under the person's network, and answers a raster image of at
// most the cap; a person with no avatar, an SVG or an http avatar, and a person
// the user's policy refuses, answer None without anything fetched or served.
func TestAccountPicture(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	actor := func(name string, icon string) string {
		document := `{"id":"https://mastodon.social/users/` + name + `","type":"Person","preferredUsername":"` + name + `","name":"` + name + `","inbox":"https://mastodon.social/users/` + name + `/inbox"`
		if icon != "" {
			document += `,"icon":{"type":"Image","url":"` + icon + `"}`
		}
		return document + `}`
	}
	resolve_test_install(t, map[string]string{
		"https://mastodon.social/users/alice": actor("alice", "https://files.example/alice.jpg"),
		"https://mastodon.social/users/bob":   actor("bob", ""),
		"https://mastodon.social/users/carol": actor("carol", "https://files.example/carol.svg"),
		"https://mastodon.social/users/dave":  actor("dave", "http://files.example/dave.jpg"),
		"https://mastodon.social/users/erin":  actor("erin", "https://files.example/big.png"),
	})
	png := []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
	jpeg := []byte("\xff\xd8\xff\xe0\x00\x10JFIF\x00")
	pictures := map[string][]byte{
		"https://files.example/alice.jpg": jpeg,
		"https://files.example/carol.svg": []byte(`<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`),
		"http://files.example/dave.jpg":   jpeg,
		"https://files.example/big.png":   append(append([]byte{}, png...), make([]byte, quote_picture_maximum)...),
	}
	var asked []string
	var networks []string
	saved := quote_picture_fetch
	quote_picture_fetch = func(ctx context.Context, user *User, network string, address string) ([]byte, error) {
		asked = append(asked, address)
		networks = append(networks, network)
		body, ok := pictures[address]
		if !ok {
			return nil, fmt.Errorf("no picture at %s", address)
		}
		return body, nil
	}
	t.Cleanup(func() { quote_picture_fetch = saved })

	thread := create_test_thread(alice, create_external_app("app1"))
	fn := sl.NewBuiltin("mochi.account.picture", api_account_picture)
	picture := func(identifier string) (sl.Value, error) {
		return api_account_picture(thread, fn, sl.Tuple{sl.String(identifier)}, nil)
	}
	field := func(value sl.Value, key string) sl.Value {
		dict, ok := value.(*sl.Dict)
		if !ok {
			return nil
		}
		v, _, _ := dict.Get(sl.String(key))
		return v
	}

	value, err := picture("https://mastodon.social/users/alice")
	if err != nil || field(value, "type") != sl.String("image/jpeg") || field(value, "body") != sl.Bytes(jpeg) {
		t.Errorf("avatar = %v, %v", value, err)
	}
	if len(asked) != 1 || asked[0] != "https://files.example/alice.jpg" || networks[0] != "fediverse" {
		t.Errorf("asked %v on %v, want the person's own avatar on the fediverse", asked, networks)
	}

	// A person with no avatar asks for nothing, and an http avatar is not fetched.
	for _, person := range []string{"https://mastodon.social/users/bob", "https://mastodon.social/users/dave"} {
		if value, err := picture(person); err != nil || value != sl.None || len(asked) != 1 {
			t.Errorf("%s = %v, %v, asked %v", person, value, err, asked)
		}
	}
	// What the profile names is served only when it is a raster image within the cap.
	for _, person := range []string{"https://mastodon.social/users/carol", "https://mastodon.social/users/erin"} {
		if value, err := picture(person); err != nil || value != sl.None {
			t.Errorf("%s = type %v, %v, want None", person, field(value, "type"), err)
		}
	}
	// A person the user's policy refuses is not looked up, nor their avatar fetched.
	before := len(asked)
	block_add(db_user(alice, "user"), "mastodon.social")
	if value, err := picture("https://mastodon.social/users/alice"); err != nil || value != sl.None || len(asked) != before {
		t.Errorf("a blocked person's avatar = %v, %v, asked %v", value, err, asked[before:])
	}
	block_remove(db_user(alice, "user"), "mastodon.social")
	if _, err := api_account_picture(thread, fn, sl.Tuple{}, nil); err == nil {
		t.Error("a call naming no person was accepted")
	}
}

// TestQuotePictureType: the raster types a browser shows are named by their
// bytes, an ISO media file by its brand, and anything else is refused.
func TestQuotePictureType(t *testing.T) {
	ftyp := func(brands ...string) []byte {
		box := []byte{0, 0, 0, byte(8 + 4*len(brands) + 4)}
		box = append(box, "ftyp"...)
		box = append(box, brands[0]...)
		box = append(box, 0, 0, 0, 0)
		for _, brand := range brands[1:] {
			box = append(box, brand...)
		}
		return append(box, make([]byte, 32)...)
	}
	cases := []struct {
		body []byte
		want string
	}{
		{[]byte("\x89PNG\r\n\x1a\n\x00\x00"), "image/png"},
		{[]byte("\xff\xd8\xff\xe0\x00\x10JFIF"), "image/jpeg"},
		{[]byte("GIF89a\x01\x00\x01\x00"), "image/gif"},
		{[]byte("RIFF\x00\x00\x00\x00WEBPVP8 "), "image/webp"},
		{ftyp("avif", "mif1", "miaf"), "image/avif"},
		{ftyp("mif1", "heic"), "image/heif"},
		{ftyp("isom", "mp42"), ""},
		{[]byte(`<svg xmlns="http://www.w3.org/2000/svg"></svg>`), ""},
		{[]byte("<!DOCTYPE html><html></html>"), ""},
		{[]byte("%PDF-1.7"), ""},
	}
	for _, c := range cases {
		if got := quote_picture_type(c.body); got != c.want {
			t.Errorf("quote_picture_type(%q) = %q, want %q", c.body[:min(len(c.body), 16)], got, c.want)
		}
	}
}

// A quote keeps a picture whose address is https, and one whose address is
// http only where development allows private addresses, as it keeps the link
// itself; the readers other callers use stay https only.
func TestQuoteImageAddresses(t *testing.T) {
	saved := url_allow_private
	t.Cleanup(func() { url_allow_private = saved })
	image := func(address string) any { return map[string]any{"type": "Image", "url": address} }
	attachment := func(address string) any {
		return []any{map[string]any{"type": "Document", "mediaType": "image/png", "url": address}}
	}
	for _, allow := range []bool{false, true} {
		url_allow_private = allow
		cases := []struct {
			name   string
			image  any
			attach any
			want   string
		}{
			{"https image", image("https://files.example/a.png"), nil, "https://files.example/a.png"},
			{"https attachment", nil, attachment("https://files.example/b.png"), "https://files.example/b.png"},
			{"http image", image("http://127.0.0.1:9/a.png"), nil, map[bool]string{false: "", true: "http://127.0.0.1:9/a.png"}[allow]},
			{"http attachment", nil, attachment("http://127.0.0.1:9/b.png"), map[bool]string{false: "", true: "http://127.0.0.1:9/b.png"}[allow]},
			{"script", image("javascript:alert(1)"), attachment("data:image/png;base64,AA"), ""},
		}
		for _, c := range cases {
			if got := quote_image(c.image, c.attach); got != c.want {
				t.Errorf("private=%v %s: quote_image = %q, want %q", allow, c.name, got, c.want)
			}
		}
		if got := resolve_icon(image("http://127.0.0.1:9/a.png")); got != "" {
			t.Errorf("private=%v: resolve_icon kept an http address: %q", allow, got)
		}
		if got := resolve_first_url("http://127.0.0.1:9/a"); got != "" {
			t.Errorf("private=%v: resolve_first_url kept an http address: %q", allow, got)
		}
	}
}
