// Mochi server: Utilities
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/btcsuite/btcutil/base58"
	cbor "github.com/fxamacker/cbor/v2"
	md "github.com/gomarkdown/markdown"
	md_html "github.com/gomarkdown/markdown/html"
	md_parser "github.com/gomarkdown/markdown/parser"
	"github.com/google/uuid"
	"github.com/microcosm-cc/bluemonday"
	"golang.org/x/net/idna"
	"golang.org/x/text/unicode/norm"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	rd "runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	alphanumeric = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	// Unambiguous characters: excludes 0, 1, O, I, o, i, l
	unambiguous = "23456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghjkmnpqrstuvwxyz"
)

var (
	locks         = map[string]*sync.Mutex{}
	locks_lock    sync.Mutex
	match_hyphens = regexp.MustCompile(`-`)
	// Every control character except carriage return and line feed, which are
	// admitted on purpose: valid() applies this to every input and the "text" type
	// is multi-line. Validators needing no newline exclude it themselves.
	match_non_controls = regexp.MustCompile("^[\\P{Cc}\\r\\n]*$")
	// The "text" type also admits tab: text pasted or imported from elsewhere
	// holds tabs, and a post refused for one is lost to every subscriber.
	match_text     = regexp.MustCompile("^[\\P{Cc}\\t\\r\\n]*$")
	regex_cache    = map[string]*regexp.Regexp{}
	regex_cache_mu sync.Mutex
)

func string_in_slice(s string, slice []string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

func atoi(s string, def int64) int64 {
	i, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return int64(i)
}

// Convert any value to string, handling complex types
func any_to_string(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case nil:
		return ""
	case bool:
		if v {
			return "true"
		}
		return "false"
	case float64:
		// JSON numbers are always float64
		if v == float64(int64(v)) {
			return fmt.Sprintf("%d", int64(v))
		}
		return fmt.Sprintf("%g", v)
	case int, int64, uint, uint64:
		return fmt.Sprintf("%d", v)
	default:
		// For arrays/objects, serialize back to JSON string
		if bytes, err := json.Marshal(v); err == nil {
			return string(bytes)
		}
		return fmt.Sprintf("%v", v)
	}
}

// base58_decode decodes in, answering def when it does not decode. The value is
// never logged, only its length: entity_sign passes a private key, and
// entity_verify a signature and an entity id that peers and apps choose, at any
// length. A caller that knows what the value is adds its own context.
func base58_decode(in string, def string) []byte {
	out, _, err := base58.CheckDecode(in)
	if err != nil {
		info("Base58 decoding error for a value of %d bytes: %s", len(in), err)
		return []byte(def)
	}
	return out
}

func base58_encode(in []byte) string {
	return base58.CheckEncode(in, 0)
}

func cbor_encode(in any) []byte {
	return must(cbor.Marshal(in))
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func fingerprint(in string) string {
	hash := sha256.Sum256([]byte(in))

	// Encode using unambiguous characters (55 chars)
	out := make([]byte, 9)
	for i := range out {
		out[i] = unambiguous[int(hash[i])%len(unambiguous)]
	}
	return string(out)
}

// fingerprint_hyphens adds hyphens to a fingerprint for display (e.g., "abc-def-ghi").
func fingerprint_hyphens(in string) string {
	if len(in) < 9 {
		return in
	}
	return in[:3] + "-" + in[3:6] + "-" + in[6:]
}

func fingerprint_no_hyphens(in string) string {
	return strings.ReplaceAll(in, "-", "")
}

func itoa(in int) string {
	return strconv.Itoa(in)
}

func i64toa(in int64) string {
	return strconv.FormatInt(in, 10)
}

func json_encode(in any) string {
	return string(must(json.Marshal(in)))
}

func lock(key string) *sync.Mutex {
	locks_lock.Lock()
	defer locks_lock.Unlock()

	_, found := locks[key]
	if !found {
		locks[key] = &sync.Mutex{}
	}

	return locks[key]
}

// Escape special characters for SQL LIKE patterns
func like_escape(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "%", "\\%")
	s = strings.ReplaceAll(s, "_", "\\_")
	return s
}

var markdown_policy = func() *bluemonday.Policy {
	p := bluemonday.UGCPolicy()
	p.AllowAttrs("target").Matching(regexp.MustCompile(`^_blank$`)).OnElements("a")
	return p
}()

func markdown(in []byte) []byte {
	extensions := md_parser.CommonExtensions | md_parser.NoEmptyLineBeforeBlock
	p := md_parser.NewWithExtensions(extensions)
	r := md_html.NewRenderer(md_html.RendererOptions{Flags: md_html.CommonFlags | md_html.HrefTargetBlank})
	return markdown_policy.SanitizeBytes(md.ToHTML(in, p, r))
}

func must[T any](v T, errors ...error) T {
	if len(errors) == 0 {
		switch e := any(v).(type) {
		case error:
			if e == nil {
				return v
			}
		default:
			return v
		}
		panic(v)
	}
	err := errors[0]
	if err != nil {
		panic(err)
	}
	return v
}

func now() int64 {
	return time.Now().Unix()
}

func random_alphanumeric(length int) string {
	out := make([]rune, length)
	l := big.NewInt(int64(len(alphanumeric)))
	for i := range out {
		index := must(rand.Int(rand.Reader, l))
		out[i] = rune(alphanumeric[index.Int64()])
	}
	return string(out)
}

// Generate a random string using unambiguous characters (no 0, 1, O, I, o, i, l)
func random_unambiguous(length int) string {
	out := make([]rune, length)
	l := big.NewInt(int64(len(unambiguous)))
	for i := range out {
		index := must(rand.Int(rand.Reader, l))
		out[i] = rune(unambiguous[index.Int64()])
	}
	return string(out)
}

// Create directories recursively within an os.Root (compatible with Go < 1.24)
func root_mkdir_all(root *os.Root, path string) error {
	path = filepath.Clean(path)
	parts := strings.Split(path, string(os.PathSeparator))

	current := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if current != "" {
			current = current + string(os.PathSeparator) + part
		} else {
			current = part
		}

		err := root.Mkdir(current, 0755)
		if err != nil && !os.IsExist(err) {
			information, stat_error := root.Stat(current)
			if stat_error == nil && !information.IsDir() {
				return fmt.Errorf("path %q is a file", current)
			}
			if stat_error != nil && !os.IsExist(err) {
				return err
			}
		}
	}
	return nil
}

// user_timezone is the zone the user's clocks read in: the timezone
// preference, or, when that is "auto" or unset, the zone the user's device
// last reported through the shell (last_timezone), else UTC. A zone the
// runtime cannot load is the user's own input, not a server fault: it falls
// back to UTC with a debug line, no warn and no administrator email.
func user_timezone(u *User) *time.Location {
	if u == nil {
		return time.UTC
	}
	timezone := user_preference_get(u, "timezone", "")
	if timezone == "" || timezone == "auto" {
		timezone = user_preference_get(u, "last_timezone", "")
	}
	if timezone == "" {
		return time.UTC
	}
	l, err := time.LoadLocation(timezone)
	if err != nil {
		debug("Invalid time zone %q for user %q: %v", timezone, u.UID, err)
		return time.UTC
	}
	return l
}

func time_local(u *User, t int64) string {
	return time.Unix(t, 0).In(user_timezone(u)).Format(time.DateTime)
}

func uid() string {
	u := must(uuid.NewV7())
	return match_hyphens.ReplaceAllLiteralString(u.String(), "")
}

// Extraction bounds for an app package: real packages expand 1.3x to 3x, a bomb
// thousands. The byte cap stops one entry decompressing to petabytes; the entry
// cap stops millions of tiny files exhausting inodes. The archive itself has a
// smaller bound of its own, app_archive_maximum.
const (
	unzip_maximum_bytes   = 4 << 30
	unzip_maximum_entries = 10_000
)

// app_metadata_maximum bounds a single metadata entry read out of a package.
// app.json and labels/en.conf are small; a package whose app.json alone runs
// to megabytes is not one to describe to a caller.
const app_metadata_maximum = 1 << 20

// zip_entry_read returns one named entry's bytes without extracting anything
// to disk, refusing an entry that decompresses past `maximum`. For callers
// that want a file or two out of an archive rather than all of it: nothing is
// written, so a bomb has nowhere to land.
func zip_entry_read(r *zip.Reader, name string, maximum int64) ([]byte, error) {
	for _, f := range r.File {
		if f.Name != name {
			continue
		}
		in, err := f.Open()
		if err != nil {
			return nil, err
		}
		defer in.Close()
		// +1 so an entry that exactly fills the budget reads as an overflow
		// rather than passing on the boundary.
		out, err := io.ReadAll(io.LimitReader(in, maximum+1))
		if err != nil {
			return nil, err
		}
		if int64(len(out)) > maximum {
			return nil, fmt.Errorf("%q is larger than the limit of %d bytes", name, maximum)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%q not found in archive", name)
}

// unzip extracts `file` into `destination`, refusing an archive that expands
// past `maximum` bytes or unzip_maximum_entries files. Traversal is prevented
// by os.Root; these bounds are about volume.
func unzip(file string, destination string, maximum int64) error {
	r, err := zip.OpenReader(file)
	if err != nil {
		return err
	}
	defer r.Close()

	if len(r.File) > unzip_maximum_entries {
		return fmt.Errorf("archive has too many entries: %d (limit %d)", len(r.File), unzip_maximum_entries)
	}

	// Create destination if it doesn't exist
	if err := os.MkdirAll(destination, 0755); err != nil {
		return fmt.Errorf("unable to create destination: %v", err)
	}

	// Use os.Root for traversal-resistant file extraction
	root, err := os.OpenRoot(destination)
	if err != nil {
		return fmt.Errorf("unable to open destination: %v", err)
	}
	defer root.Close()

	var total int64
	for _, f := range r.File {
		if f.FileInfo().IsDir() {
			// Create directory within root (os.Root automatically prevents traversal)
			if err := root_mkdir_all(root, f.Name); err != nil {
				return err
			}
			continue
		}

		// Create parent directories if needed
		dir := filepath.Dir(f.Name)
		if dir != "." && dir != "" {
			if err := root_mkdir_all(root, dir); err != nil {
				return err
			}
		}

		// Create file within root (os.Root automatically prevents traversal),
		// at a fixed mode rather than the archive's: the header's permission
		// bits would carry through minus the umask, and os.Root refuses setuid,
		// setgid and sticky outright, so one such entry aborted the install.
		d, err := root.OpenFile(f.Name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}

		fa, err := f.Open()
		if err != nil {
			d.Close()
			return err
		}

		// Bound the RUNNING TOTAL rather than trust the header: a bomb can
		// declare a small uncompressed size and still expand without limit.
		// +1 so a copy that exactly fills the budget is still detected as an
		// overflow rather than passing on the boundary.
		written, err := io.Copy(d, io.LimitReader(fa, maximum-total+1))

		d.Close()
		fa.Close()

		if err != nil {
			return err
		}
		total += written
		if total > maximum {
			return fmt.Errorf("archive expands past the limit of %d bytes", maximum)
		}
	}

	return nil
}

// url_is_cloud_metadata reports whether address names a cloud metadata
// service (SSRF protection), by its host as dialled: in any case, with a
// trailing dot, full-width dots or percent-encoding, and an IPv4 address in
// IPv6 form too. The addresses are those the dial refuses
// (url_metadata_addresses). One that cannot be parsed is judged by its text.
func url_is_cloud_metadata(address string) bool {
	parsed, err := url.Parse(address)
	if err != nil {
		text := strings.ToLower(address)
		for _, metadata := range url_metadata_addresses {
			if strings.Contains(text, metadata.String()) {
				return true
			}
		}
		return strings.Contains(text, "metadata.google.internal")
	}
	host := url_host(parsed.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		return url_metadata_address(ip)
	}
	return host == "metadata.google.internal"
}

// url_metadata_address reports whether ip is one of url_metadata_addresses, an
// IPv4 one in IPv6 form too.
func url_metadata_address(ip net.IP) bool {
	for _, metadata := range url_metadata_addresses {
		if ip.Equal(metadata) {
			return true
		}
	}
	return false
}

// url_metadata_addresses are the cloud metadata and credential services'
// addresses: the one every major provider answers on and AWS's IPv6 one, the
// AWS ECS task credentials endpoint, EKS Pod Identity's in IPv4 and IPv6,
// Alibaba Cloud's and Tencent Cloud's.
var url_metadata_addresses = []net.IP{
	net.IPv4(169, 254, 169, 254), net.ParseIP("fd00:ec2::254"),
	net.IPv4(169, 254, 170, 2),
	net.IPv4(169, 254, 170, 23), net.ParseIP("fd00:ec2::23"),
	net.IPv4(100, 100, 100, 200),
	net.IPv4(169, 254, 0, 23),
}

// url_allow_private permits outbound requests to loopback, private and
// link-local addresses. Off by default: mochi.url.*, RSS and link previews all
// take an app-supplied URL. Tests serving from httptest set it; a development
// instance sets [development] private so a test harness can serve fixtures
// from the same machine.
var url_allow_private = false

// url_configure reads the development override for the outbound address
// guard. Called once at startup, after the configuration file is loaded.
func url_configure() {
	url_allow_private = ini_bool("development", "private", false)
}

// url_address_allowed reports whether a resolved dial address may be reached.
// Called from the dialer after DNS, so it also covers inward-resolving
// hostnames, alternate IP forms, rebinding and redirects into internal ranges.
func url_address_allowed(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("blocked outbound request to unresolvable address %q", address)
	}
	// An address in a NAT64 prefix reaches the IPv4 address it embeds, so it
	// is judged as that address: on an IPv6-only host behind DNS64 that is how
	// every IPv4-only site is reached, and a private or metadata address is
	// reached the same way.
	if embedded, ok := url_nat64(ip); ok {
		if len(embedded) == 0 {
			return fmt.Errorf("blocked outbound request to %s, which reaches no IPv4 address", ip)
		}
		for _, inner := range embedded {
			if err := url_address_allowed(inner.String()); err != nil {
				return fmt.Errorf("blocked outbound request to %s, which reaches %s: %w", ip, inner, err)
			}
		}
		return nil
	}
	// A cloud metadata service hands out the machine's credentials, which no
	// development server needs either, so its addresses are refused whatever
	// name led to them and whatever url_allow_private allows.
	if url_metadata_address(ip) {
		return fmt.Errorf("blocked outbound request to cloud metadata address %s", ip)
	}
	if url_allow_private {
		return nil
	}
	// IsPrivate covers RFC 1918 and RFC 4193 unique-local; IsLinkLocalUnicast
	// covers 169.254.0.0/16 (so the cloud metadata service, whatever hostname
	// or notation reaches it) and fe80::/10. Each of these handles the
	// IPv4-in-IPv6 form, so ::ffff:169.254.169.254 is caught too.
	switch {
	case ip.IsLoopback(), ip.IsPrivate(), ip.IsUnspecified(),
		ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast(),
		ip.IsInterfaceLocalMulticast(), ip.IsMulticast():
		return fmt.Errorf("blocked outbound request to non-public address %s", ip)
	}
	// The standard library's helpers stop at the well-known private ranges.
	// Carrier-grade NAT is the one that matters: providers and mesh VPNs put
	// internal services on 100.64.0.0/10.
	for _, block := range url_blocked_networks {
		if block.Contains(ip) {
			return fmt.Errorf("blocked outbound request to non-public address %s", ip)
		}
	}
	return nil
}

// Special-purpose ranges (IANA IPv4/IPv6 special-purpose address registries)
// that net.IP's classification helpers do not cover. IPv4 entries also match
// their IPv4-in-IPv6 form, because net.IP stores a parsed ::ffff:a.b.c.d as
// the 4-byte address.
var url_blocked_networks = func() []*net.IPNet {
	blocks := []*net.IPNet{}
	for _, cidr := range []string{
		"0.0.0.0/8",       // RFC 6890 "this network", which some stacks route to the host itself
		"100.64.0.0/10",   // RFC 6598 carrier-grade NAT / shared address space
		"192.0.0.0/24",    // RFC 6890 IETF protocol assignments
		"192.0.2.0/24",    // RFC 5737 documentation (TEST-NET-1)
		"198.18.0.0/15",   // RFC 2544 benchmarking
		"198.51.100.0/24", // RFC 5737 documentation (TEST-NET-2)
		"203.0.113.0/24",  // RFC 5737 documentation (TEST-NET-3)
		"240.0.0.0/4",     // RFC 1112 reserved, includes 255.255.255.255
		"100::/64",        // RFC 6666 discard-only
		"2001:db8::/32",   // RFC 3849 documentation
	} {
		_, block, err := net.ParseCIDR(cidr)
		if err != nil {
			panic("url_blocked_networks: bad CIDR " + cidr)
		}
		blocks = append(blocks, block)
	}
	return blocks
}()

// The NAT64 prefixes: the well-known one (RFC 6052), always a /96, and the
// local-use one (RFC 8215), within which a network chooses its own prefix of
// 48 to 96 bits.
var (
	url_nat64_known = &net.IPNet{IP: net.ParseIP("64:ff9b::"), Mask: net.CIDRMask(96, 128)}
	url_nat64_local = &net.IPNet{IP: net.ParseIP("64:ff9b:1::"), Mask: net.CIDRMask(48, 128)}
)

// url_nat64 answers the IPv4 addresses an address in a NAT64 prefix reaches,
// and whether it is in one. The well-known prefix carries the address in its
// last four bytes. Within the local-use prefix the layout follows the length
// the network chose (RFC 6052 section 2.2: 48, 56, 64 or 96 bits, skipping
// the reserved octet), which the address does not say, so each layout's
// address is answered and all must be allowed. A layout reading as 0.0.0.0/8
// is not the one in use - no translator maps to that block, and a prefix
// padded with zeros reads as it in every shorter layout - and is left out.
func url_nat64(ip net.IP) ([]net.IP, bool) {
	if ip.To4() != nil {
		return nil, false
	}
	b := ip.To16()
	switch {
	case url_nat64_known.Contains(ip):
		return []net.IP{net.IPv4(b[12], b[13], b[14], b[15])}, true
	case url_nat64_local.Contains(ip):
		var embedded []net.IP
		for _, candidate := range []net.IP{
			net.IPv4(b[6], b[7], b[9], b[10]),
			net.IPv4(b[7], b[9], b[10], b[11]),
			net.IPv4(b[9], b[10], b[11], b[12]),
			net.IPv4(b[12], b[13], b[14], b[15]),
		} {
			if candidate.To4()[0] != 0 {
				embedded = append(embedded, candidate)
			}
		}
		return embedded, true
	}
	return nil, false
}

// url_dialer dials with the address guard. Its Control hook runs per
// connection, so the check applies to the initial request and to every
// redirect hop on the same client.
var url_dialer = &net.Dialer{
	Timeout:   10 * time.Second,
	KeepAlive: 30 * time.Second,
	Control: func(network string, address string, _ syscall.RawConn) error {
		return url_address_allowed(address)
	},
}

// url_lookup and url_connect are the resolver and the guarded dial under
// url_dial; variables so tests can give their own.
var url_lookup = net.DefaultResolver.LookupHost
var url_connect = url_dialer.DialContext

// url_dial reaches a host of this server's own at the addresses others reach
// it at. The machine's own lookup of its name may answer loopback, from the
// hosts file - Debian and Ubuntu map the machine's name to 127.0.1.1 - which
// the guard refuses, and the server could not then talk to itself: look up an
// account it hosts, deliver to a community here. Only that answer is
// replaced; every other host, and a host of its own the lookup gives no
// loopback answer for, is dialled as named, and every address still passes
// the guard.
func url_dial(ctx context.Context, network string, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil || net.ParseIP(host) != nil || !url_own(host) {
		return url_connect(ctx, network, address)
	}
	found, err := url_lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	loopback := slices.ContainsFunc(found, func(answer string) bool {
		ip := net.ParseIP(answer)
		return ip != nil && ip.IsLoopback()
	})
	if !loopback {
		return url_connect(ctx, network, address)
	}
	failure := fmt.Errorf("no address for %s", host)
	for _, ip := range domain_addresses(found) {
		connection, err := url_connect(ctx, network, net.JoinHostPort(ip, port))
		if err == nil {
			return connection, nil
		}
		failure = err
	}
	return nil, failure
}

// url_own says whether a host is one this server answers for: a verified
// domain of its own, or a name under one that it serves, such as a hosted
// Bluesky account's handle.
func url_own(host string) bool {
	d := domain_certified(strings.TrimSuffix(strings.ToLower(host), "."))
	return d != nil && d.Verified == 1
}

// url_host writes a host name as the transport dials it, for comparing it
// with a granted or recorded one: lower case, without the one trailing dot a
// fully qualified name may carry, and a name holding anything but ASCII in
// the IDNA form the transport looks it up by. Lowercasing alone is not that
// form: Go lowercases U+0130 to a plain i, so gİthub.com would read as
// github.com while the transport dials xn--github-qyd.com. An ASCII host is
// dialled as written, so an IP literal or an underscore, which IDNA refuses,
// keeps working. "" for a name IDNA refuses, which matches nothing.
func url_host(host string) string {
	if strings.IndexFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) >= 0 {
		ascii, err := idna.Lookup.ToASCII(host)
		if err != nil {
			return ""
		}
		host = ascii
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if strings.HasSuffix(host, ".") {
		return ""
	}
	return host
}

// url_escaped is a URL's path as its sender escaped it, for splitting into
// parts that are each unescaped afterwards, so an escaped slash stays inside
// its part. EscapedPath() is not that: it answers RawPath only when RawPath is
// the escaping it would choose itself, and otherwise escapes the decoded path
// afresh, so a path holding a character the sender left as it was ("|", "^",
// "{") loses every "%2F" in it to a separator.
func url_escaped(address *url.URL) string {
	if address.RawPath != "" {
		if decoded, err := url.PathUnescape(address.RawPath); err == nil && decoded == address.Path {
			return address.RawPath
		}
	}
	return address.EscapedPath()
}

// url_kept is the URL with its path held as its sender escaped it
// (url_escaped), every byte Go will not keep in an escaped path ("|", "^",
// "{", a space, non-ASCII) percent-encoded, so EscapedPath() answers it and
// String(), ResolveReference and every request Go builds from the URL keep its
// "%2F" inside the segment it was in.
func url_kept(address *url.URL) *url.URL {
	escaped := url_escaped(address)
	var path strings.Builder
	for i := 0; i < len(escaped); i++ {
		c := escaped[i]
		if c == '%' || url_path_byte(c) {
			path.WriteByte(c)
		} else {
			fmt.Fprintf(&path, "%%%02X", c)
		}
	}
	kept := *address
	kept.RawPath = path.String()
	return &kept
}

// url_path_byte reports whether Go keeps a byte as it is in an escaped path:
// the unreserved characters, the sub-delimiters, ":", "@", "/" and the
// brackets.
func url_path_byte(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return strings.IndexByte("-._~!$&'()*+,;=:@[]/", c) >= 0
}

// request_target is the target a request travelled with, path and query: as
// its sender wrote it for a request this server received, and as Go's
// transport writes it for one this server sends (which builds no opaque URL).
// A signature covers it, and the routes split the received form, so both must
// read the same text.
func request_target(r *http.Request) string {
	target := request_path(r)
	if r.URL.ForceQuery || r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	return target
}

// request_path is request_target's path.
func request_path(r *http.Request) string {
	path := r.URL.EscapedPath()
	if r.RequestURI != "" {
		path = url_escaped(r.URL)
	}
	if path == "" {
		return "/"
	}
	return path
}

// url_transport is the shared outbound transport for every app-driven HTTP
// request.
var url_transport = &http.Transport{
	// No proxy, deliberately: with one configured the guard's Control hook sees
	// the proxy's address rather than the destination, so HTTP_PROXY in the
	// environment would silently void the guard.
	Proxy:                 nil,
	DialContext:           url_dial,
	MaxIdleConns:          100,
	IdleConnTimeout:       90 * time.Second,
	TLSHandshakeTimeout:   10 * time.Second,
	ExpectContinueTimeout: 1 * time.Second,
	// A response's headers are read whole before the body's own limits
	// apply; Go's default lets the far side send 10 MiB of them.
	MaxResponseHeaderBytes: url_header_maximum,
}

// url_header_maximum bounds the response headers url_transport and
// vendor_transport read.
const url_header_maximum = 64 << 10

// vendor_transport is the outbound transport for the services core itself
// calls at fixed or administrator-set addresses - the AI providers, Firebase,
// Google, Pushbullet, Wikidata, sign-in providers, the update server, the
// certificate authority - which no stranger chooses. It is Go's default
// transport, the environment's proxy included, with url_transport's bound on
// response headers; url_transport's private-address guard would refuse a
// development stand-in on loopback and means nothing for a fixed host. A test
// swaps it to answer in place of the vendor.
var vendor_transport http.RoundTripper = vendor_transport_new()

// vendor_transport_new makes vendor_transport.
func vendor_transport_new() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxResponseHeaderBytes = url_header_maximum
	return transport
}

// vendor_client is a client on vendor_transport whose requests end after
// timeout, or, at zero, with their context.
func vendor_client(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: vendor_transport}
}

// url_timeout_maximum caps an app-supplied request timeout. A Starlark call is
// already bounded by the compute timeout through the context below, so this
// only stops an app naming an absurd value; it is set above the default
// compute timeout so it never trims a legitimate request inside that window.
const url_timeout_maximum = 300 * time.Second

// url_timeout selects the request timeout from options: the app's value when it
// is a positive integer, the 30s default otherwise, clamped to url_timeout_maximum.
// Separated so the clamp can be asserted directly.
func url_timeout(options map[string]string) time.Duration {
	timeout := 30 * time.Second
	if seconds, err := strconv.Atoi(options["timeout"]); err == nil && seconds > 0 {
		timeout = time.Duration(seconds) * time.Second
	}
	if timeout > url_timeout_maximum {
		timeout = url_timeout_maximum
	}
	return timeout
}

// Make an HTTP request to a URL. ctx cancels when the calling Starlark action
// ends, so an abandoned action does not leave a request running with no
// concurrency slot; non-Starlark callers pass context.Background().
func url_request(ctx context.Context, method string, url string, options map[string]string, headers map[string]string, body any, allowed_domains ...string) (*http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if url_is_cloud_metadata(url) {
		return nil, fmt.Errorf("access to cloud metadata service is blocked")
	}

	if method == "" {
		method = "GET"
	}

	var br io.Reader
	if body != nil {
		switch b := body.(type) {
		case string:
			br = strings.NewReader(b)

		case []byte:
			br = bytes.NewReader(b)

		default:
			br = strings.NewReader(json_encode(b))
			if headers == nil {
				headers = map[string]string{}
			}
			_, found := headers["Content-Type"]
			if !found {
				headers["Content-Type"] = "application/json"
			}
		}
	}

	r, err := http.NewRequestWithContext(ctx, strings.ToUpper(method), url, br)
	if err != nil {
		return nil, err
	}

	for k, v := range headers {
		r.Header.Set(k, v)
	}

	c := &http.Client{Timeout: url_timeout(options), Transport: url_transport}

	// Redirects are checked for every caller, not only those that passed allowed
	// domains. The dialer already refuses non-public destinations per hop; these
	// add the metadata-name, hop-count and granted-domain limits.
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if url_is_cloud_metadata(req.URL.String()) {
			return fmt.Errorf("redirect to cloud metadata service is blocked")
		}
		if len(via) >= 10 {
			return fmt.Errorf("too many redirects")
		}
		if len(allowed_domains) == 0 {
			return nil
		}
		redirect_host := url_host(req.URL.Hostname())
		for _, domain := range allowed_domains {
			if domain_matches(domain, redirect_host) {
				return nil
			}
		}
		return &url_redirect_refused{host: redirect_host}
	}

	return c.Do(r)
}

// url_redirect_refused is a redirect url_request did not follow because no
// granted url permission covers the host it leads to.
type url_redirect_refused struct {
	host string
}

func (e *url_redirect_refused) Error() string {
	return fmt.Sprintf("redirect to %s not allowed by granted url permissions", e.host)
}

// display_format reports whether a character is one a "display" name may not
// hold: a format (Cf) character other than the zero-width non-joiner and
// joiner (valid).
func display_format(character rune) bool {
	return character != 0x200c && character != 0x200d && unicode.Is(unicode.Cf, character)
}

// display_strip takes out of a name the format characters a "display" name
// may not hold, for a name written before they were refused (a restored
// bundle's), which an honest one may hold as a mark, a soft hyphen or a word
// joiner.
func display_strip(s string) string {
	return strings.Map(func(character rune) rune {
		if display_format(character) {
			return -1
		}
		return character
	}, s)
}

// valid checks s against a named validator type, or against match itself as a
// regex when the name is not one. Patterns here are compile-time constants, so
// the process-global cache is bounded; app-chosen patterns use valid_with.
func valid(s string, match string) bool {
	return valid_with(s, match, func(pattern string) *regexp.Regexp { return regex_cached(pattern) })
}

// valid_with is valid with the compile step supplied by the caller, so a caller
// holding untrusted patterns can cache them somewhere that is bounded and does
// not outlive it. Returning nil means the pattern would not compile, which is
// not a match.
func valid_with(s string, match string, compile func(string) *regexp.Regexp) bool {
	//debug("Validating %q (%+v) as %s", s, s, match)
	if match == "text" {
		return len(s) <= 1000000 && match_text.MatchString(s)
	}
	if !match_non_controls.MatchString(s) {
		return false
	}

	switch match {
	case "action":
		match = "^[0-9a-zA-Z/\\-:_*.]{1,100}$"
	case "apppath":
		match = "^[0-9a-zA-Z-]{0,100}$"
	case "author":
		// A Mochi identity, or a person's own identifier on another network
		// (resolve.go), stored as it is.
		return author_valid(s)
	case "constant":
		match = "^[0-9a-zA-Z/\\-\\._]{1,100}$"
	case "email":
		return email_valid(s)
	case "entity":
		match = "^[\\w]{49,51}$"
	case "peer":
		// A libp2p peer id in base58btc: "12D3KooW..." (52 chars) for the
		// ed25519 keys Mochi issues, "Qm..." (46) for older RSA hosts. The
		// alphabet excludes 0, O, I and l. Bounded either side rather than
		// fixed, since the length follows the key type.
		match = "^[1-9A-HJ-NP-Za-km-z]{44,64}$"
	case "filename":
		match = "^[0-9a-zA-Z _~()-][0-9a-zA-Z _~().-]{0,254}$"
	case "filepath":
		return path_valid(s)
	case "fingerprint":
		match = "^[0-9a-zA-Z]{9}$"
	case "function":
		match = "^[0-9a-zA-Z_]{1,100}$"
	case "id":
		match = "^[0-9a-z]{32}$"
	case "integer":
		match = "^(-)?\\d{1,12}$"
	case "numeric":
		match = "^(-)?\\d+(\\.\\d+)?$"
	case "json":
		match = "^[0-9a-zA-Z{}:\"]{1,1000}$"
	case "display":
		// A name rendered to people other than whoever chose it: an entity's
		// name where it is written (entities.go) and where every other server
		// receives its directory row (entry_store), so a name accepted here is
		// one the network accepts. The global filter excludes Cc but not Cf, so
		// bidirectional overrides would pass and no HTML escaping helps - the
		// effect is in the text layer, not the markup. Cf is refused except the
		// zero-width non-joiner and joiner, which are ordinary Persian and Indic
		// orthography and join every composite emoji.
		if strings.ContainsFunc(s, display_format) {
			return false
		}
		match = "^[^<>\r\n]{1,1000}$"
	case "line":
		match = "^[^\r\n]{1,1000}$"
	case "locale":
		// BCP 47 language tag, lowercase form (canonical-case normalised in memory).
		// Accepts: en, en-gb, zh-hant, zh-hant-hk, pt-br, pt-419, en-x-pseudo, en-x-pseudo-rtl.
		// Rejects: uppercase variants, underscores, irregular grandfathered tags.
		// Standard subtags are 2-8 chars; the private-use "-x-" extension allows 1-8 char subtags.
		// The subtag counts are bounded, not open: language_fallbacks builds one
		// chain entry per subtag and resolve_label rebuilds that chain for every
		// label it resolves, so an unbounded repetition let a shape-valid tag of
		// a few thousand subtags cost that many allocations and map lookups per
		// label. Four is well clear of the deepest tag in use (one subtag).
		match = "^[a-z]{2,3}(-[a-z0-9]{2,8}){0,4}(-x(-[a-z0-9]{1,8}){1,4})?$"
	case "name":
		match = "^[^<>\r\n]{1,1000}$"
	case "natural":
		match = "^\\d{1,9}$"
	case "parampath":
		match = "^[0-9a-zA-Z/:_-]{1,200}$"
	case "path":
		match = "^[0-9a-zA-Z-/]{0,1000}$"
	case "positive":
		// Unlike "natural", excludes zero — that is the only thing this type
		// offers over it. RE2 has no lookahead, so requiring a non-zero first
		// digit is how that is expressed, which also rejects "007".
		match = "^[1-9][0-9]{0,8}$"
	case "privacy":
		match = "^(public|private)$"
	case "timezone":
		// An IANA zone name the runtime can load. LoadLocation answers UTC
		// for "" and the process zone for "Local", so both are refused: a
		// stored zone must name a real one.
		if s == "" || s == "Local" || len(s) > 100 {
			return false
		}
		_, err := time.LoadLocation(s)
		return err == nil
	case "url":
		if len(s) > 10000 {
			return false
		}
		match = "^[\\w\\-\\/:%@.+?&;=~]*$"
	case "version":
		// Reject traversal sequences: a version becomes a path component
		// under data_dir/apps, so ".." must never pass.
		if strings.Contains(s, "..") {
			return false
		}
		// First char alphanumeric, and the hyphen last so it is a literal: as a range
		// endpoint ".-_" spans 0x2E-0x5F and matches "/", "\\" and ":".
		match = "^[0-9a-zA-Z][0-9a-zA-Z._-]{0,19}$"
	}

	compiled := compile(match)
	if compiled == nil {
		return false
	}
	return compiled.MatchString(s)
}

// The ASCII punctuation allowed in a path component. Everything that can act -
// shell expansion, redirection, wildcards, header injection - is ASCII, so
// ASCII is an exact list while non-ASCII is judged by category.
const path_punctuation = " !#%&'()+,-.=@[]_~"

// Windows reserves these device names case-insensitively, with or without an
// extension: creating "CON.txt" opens the console, not a file.
var path_devices = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

func path_ascii(r rune) bool {
	if (r >= '0' && r <= '9') || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') {
		return true
	}
	return strings.ContainsRune(path_punctuation, r)
}

// path_valid reports whether s is a relative path safe on every platform an
// attachment can reach - names travel over P2P, so the rule is the
// Linux/Windows/macOS intersection. os.Root, not this, is the traversal
// defence.
func path_valid(s string) bool {
	if s == "" || len(s) > 4096 || !utf8.ValidString(s) {
		return false
	}
	// One canonical form. APFS compares names decomposed, ext4 stores bytes as
	// given, so "café" composed and decomposed are one file on macOS and two on
	// Linux; only NFC input keeps one logical name one name everywhere.
	if norm.NFC.String(s) != s {
		return false
	}
	// fs.ValidPath refuses a rooted path, an empty component and any "." or
	// ".." segment; filepath.IsLocal refuses anything escaping the directory
	// it is joined to.
	if !fs.ValidPath(s) || !filepath.IsLocal(s) {
		return false
	}
	for _, component := range strings.Split(s, "/") {
		if !path_component_valid(component) {
			return false
		}
	}
	return true
}

func path_component_valid(component string) bool {
	// 255 bytes is the component limit on ext4 and APFS; NTFS counts UTF-16
	// units, and 255 bytes always fits.
	if component == "" || len(component) > 255 {
		return false
	}
	first, _ := utf8.DecodeRuneInString(component)
	// A leading dot hides the file on every component, not just the first
	// ("apt/.git/config"); a leading hyphen reads as a flag, a tilde as a home
	// directory, and a leading combining mark renders onto the separator.
	if strings.ContainsRune(".-~ ", first) || unicode.In(first, unicode.M) {
		return false
	}
	// Windows silently strips a trailing space or dot, so the name that comes
	// back from the filesystem is not the name that went in.
	if strings.HasSuffix(component, " ") || strings.HasSuffix(component, ".") {
		return false
	}
	stem, _, _ := strings.Cut(component, ".")
	if path_devices[strings.ToLower(stem)] {
		return false
	}
	for _, r := range component {
		if r < utf8.RuneSelf {
			if !path_ascii(r) {
				return false
			}
			continue
		}
		// Letters, marks, digits, punctuation and symbols of every script. Excluded
		// by absence: controls, format characters (bidi overrides), private use,
		// unassigned, and every separator but the ASCII space.
		if !unicode.In(r, unicode.L, unicode.M, unicode.N, unicode.P, unicode.S) {
			return false
		}
	}
	// The confusable guard: a character whose compatibility form is forbidden
	// ASCII is standing in for it visually - the fullwidth solidus renders as
	// "/", the fullwidth colon as ":". Folding legitimate names is harmless
	// here because this only rejects when the fold lands on the forbidden set.
	for _, r := range norm.NFKC.String(component) {
		if r < utf8.RuneSelf && !path_ascii(r) {
			return false
		}
	}
	return true
}

// path_clean reduces a client-supplied name to one path_valid accepts, so the
// upload boundary repairs instead of refusing. Identity for any legitimate
// name; idempotent, and its output always passes path_valid.
func path_clean(name string, maximum int) string {
	if maximum < 16 || maximum > 255 {
		maximum = 255
	}
	// The last component of whatever path shape arrived; some browsers send a
	// full client-side path.
	if index := strings.LastIndexAny(name, "/\\"); index >= 0 {
		name = name[index+1:]
	}
	if !utf8.ValidString(name) {
		name = strings.ToValidUTF8(name, "_")
	}
	name = norm.NFC.String(name)

	var builder strings.Builder
	for _, r := range name {
		switch {
		case r < utf8.RuneSelf:
			if path_ascii(r) {
				builder.WriteRune(r)
			} else if !unicode.IsControl(r) {
				// Visible but forbidden punctuation leaves a scar; a control
				// character is invisible and is simply dropped.
				builder.WriteRune('_')
			}
		case unicode.In(r, unicode.Zs, unicode.Zl, unicode.Zp):
			builder.WriteRune(' ')
		case !unicode.In(r, unicode.L, unicode.M, unicode.N, unicode.P, unicode.S):
			// Format characters, private use, unassigned: dropped.
		case path_confusable(r):
			builder.WriteRune('_')
		default:
			builder.WriteRune(r)
		}
	}
	// Dropping a character can leave a base and a combining mark adjacent that
	// NFC would compose, so normalise again before judging the result.
	name = norm.NFC.String(builder.String())
	name = path_clean_trim(name)
	for iteration := 0; iteration < 4; iteration++ {
		if stem, _, _ := strings.Cut(name, "."); path_devices[strings.ToLower(stem)] {
			name = "_" + name
		}
		if len(name) <= maximum {
			break
		}
		name = path_clean_trim(path_truncate(name, maximum))
	}
	if name == "" {
		return "file"
	}
	return name
}

func path_confusable(r rune) bool {
	for _, folded := range norm.NFKC.String(string(r)) {
		if folded < utf8.RuneSelf && !path_ascii(folded) {
			return true
		}
	}
	return false
}

func path_clean_trim(name string) string {
	for name != "" {
		r, size := utf8.DecodeRuneInString(name)
		if strings.ContainsRune(".-~ ", r) || unicode.In(r, unicode.M) {
			name = name[size:]
			continue
		}
		break
	}
	for strings.HasSuffix(name, " ") || strings.HasSuffix(name, ".") {
		name = name[:len(name)-1]
	}
	return name
}

// text_cut shortens text to at most maximum bytes, ending on a character
// boundary: a character the cut would split is left out whole.
func text_cut(text string, maximum int) string {
	if len(text) <= maximum {
		return text
	}
	if maximum <= 0 {
		return ""
	}
	cut := maximum
	for back := 0; cut > 0 && back < utf8.UTFMax-1 && !utf8.RuneStart(text[cut]); back++ {
		cut--
	}
	return text[:cut]
}

// path_truncate shortens name to at most maximum bytes on a rune boundary,
// keeping the extension when there is a plausible one - the extension decides
// the content type on the way back out.
func path_truncate(name string, maximum int) string {
	extension := path.Ext(name)
	if len(extension) > 16 || len(extension) >= maximum {
		extension = ""
	}
	stem := name[:len(name)-len(extension)]
	for len(stem)+len(extension) > maximum && stem != "" {
		_, size := utf8.DecodeLastRuneInString(stem)
		stem = stem[:len(stem)-size]
	}
	return stem + extension
}

func regex_cached(pattern string) *regexp.Regexp {
	regex_cache_mu.Lock()
	defer regex_cache_mu.Unlock()
	if re, ok := regex_cache[pattern]; ok {
		return re
	}
	re := regexp.MustCompile(pattern)
	regex_cache[pattern] = re
	return re
}

// path_scrub removes the server's data_dir root and the per-user path segment
// from a message bound for an HTTP client. The app-relative remainder is kept,
// so the message still names which database or file failed.
func path_scrub(message string) string {
	if data_dir == "" {
		return message
	}
	root := data_dir + "/"
	for {
		i := strings.Index(message, root)
		if i < 0 {
			return message
		}
		rest := message[i+len(root):]
		if strings.HasPrefix(rest, "users/") {
			if j := strings.Index(rest[len("users/"):], "/"); j >= 0 {
				rest = rest[len("users/")+j+1:]
			}
		}
		message = message[:i] + rest
	}
}

// guard runs f, containing any panic rather than letting it take the process
// down. recover() only sees panics on its OWN goroutine, so every remote-fed
// entry point needs its own guard, not one around the dispatch they share.
func guard(name string, after func(), f func()) {
	defer func() {
		fault := recover()
		if fault == nil {
			return
		}
		warn("Panic in %s: %v\n\n%s", name, fault, string(rd.Stack()))
		if after != nil {
			defer func() { _ = recover() }()
			after()
		}
	}()
	f()
}
