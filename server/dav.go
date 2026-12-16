// Mochi server: CardDAV and CalDAV served on behalf of apps
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/emersion/go-ical"
	"github.com/emersion/go-vcard"
	"github.com/emersion/go-webdav"
	"github.com/emersion/go-webdav/caldav"
	"github.com/emersion/go-webdav/carddav"
	"github.com/gin-gonic/gin"
)

// A manifest action declaring a DAV feature ("carddav/*path", "caldav/*path")
// hands its requests to the go-webdav server. The server's backend is the app's
// own dav/* functions, called as the server the way a scheduled event is: the
// app never sees HTTP, XML, vCard or iCalendar syntax. Cards travel as property
// lists and calendar objects as iCalendar text; this file converts at the
// boundary.
//
// The route is class-level and public, so core resolves no entity and binds an
// anonymous request to no account - its first storage call would answer 401.
// The handler authenticates before touching anything, refuses every
// unauthenticated request, and takes the owner from the credential alone.
//
// Paths follow the shape the library expects under the route prefix:
//
//	<prefix>/                                  root: names the principal
//	<prefix>/<principal>/                      the identity's fingerprint
//	<prefix>/<principal>/books/                home set (calendars/ for CalDAV)
//	<prefix>/<principal>/books/<slug>/         one collection
//	<prefix>/<principal>/books/<slug>/<name>.vcf  one object (.ics for CalDAV)
//
// Collection and object names are the app's slugs: a client creates both at a
// name of its own choosing and expects to find them there afterwards.

// dav_body_maximum caps a vCard or iCalendar body a client PUTs. Cards carry
// photos, so the general request cap is too small; nothing legitimate is larger.
const dav_body_maximum = 2 << 20

// dav_realm is the Basic challenge. The username is ignored; the password is a
// token minted by the app with the dav scope.
const dav_realm = `Basic realm="Mochi"`

// dav_feature describes what a feature serves: the home-set segment under the
// principal and the object suffix.
type dav_feature struct {
	home   string
	suffix string
}

var dav_features = map[string]dav_feature{
	"carddav": {"books", ".vcf"},
	"caldav":  {"calendars", ".ics"},
}

// dav_served reports whether a manifest feature is one this file handles.
func dav_served(feature string) bool {
	_, ok := dav_features[feature]
	return ok
}

// dav_name_re bounds the collection and object names a client may choose.
// Names arrive percent-decoded, so this is the character set of the name
// itself, and it is what a UUID, a fingerprint or a contact id needs.
var dav_name_re = regexp.MustCompile(`^[A-Za-z0-9._~@+=-]{1,128}$`)

func dav_name_valid(name string) bool {
	return dav_name_re.MatchString(name)
}

// Resource kinds along a request path.
const (
	dav_kind_root = iota
	dav_kind_principal
	dav_kind_home
	dav_kind_collection
	dav_kind_object
)

// dav_caller runs one of the app's dav/* functions and returns its decoded
// result. The server calls Starlark; tests substitute a map.
type dav_caller func(function string, args Map) (any, error)

// dav_call is how a request's backend calls the app. A var so tests can stand
// in for the app behind the whole handler.
var dav_call = app_call_as_server

// dav_backend implements the carddav and caldav Backend interfaces for one
// request: one authenticated identity, one app, one route prefix.
type dav_backend struct {
	feature   string
	prefix    string // the request path up to and including the feature segment, no trailing slash
	principal string // the identity's fingerprint: the DAV principal segment
	call      dav_caller
	// The request's preconditions, which the library passes to PUT but not
	// to DELETE.
	match webdav.ConditionalMatch
	none  webdav.ConditionalMatch
	// calls counts the app calls this request has made; see dav_calls_maximum.
	calls int
	// data says the answer carries each object's content: the request is a
	// GET, or a PROPFIND or REPORT naming address-data or calendar-data or
	// asking for every property. Without it a listing asks the app for etags
	// alone, costing it no card at all, and a query or report keeps nothing
	// of what it reads but names and etags.
	data bool
	// wanted holds the object names a report's hrefs ask for, by collection,
	// each once in the order named, until they are asked of the app; the
	// library asks for them in that order, and they are fetched dav_page
	// names per call. answers keeps what was fetched until the library asks
	// for it, and missing the collections the app holds none of.
	wanted  map[string][]string
	answers map[string]map[string]dav_answer
	missing map[string]bool
	// retained counts the bytes of object content this request holds for its
	// answer; see dav_retained_maximum.
	retained int
	// zone is the zone of the account the request acts for, in which a query
	// reads floating times and dates as its listing does; nil for UTC.
	zone func() *time.Location
	// paged says the route declares its app lists a time range's names
	// (AppAction.Paged), so a ranged calendar-query reads the range a page
	// at a time.
	paged bool
}

// dav_calls_maximum bounds the app calls one request may make. A report's
// hrefs are fetched one call per page of names in each collection; this
// refuses a body naming hundreds of different collections. A listing makes
// one call per collection and, carrying content, one per page of it, as does
// a query without a time range, and one with a range on a paged route; those
// pages are not counted (see each), since they read one collection the names
// call already listed, as many as it holds, and a collection of 50,000
// objects would otherwise be refused where one call read it whole.
const dav_calls_maximum = 500

// dav_hrefs_maximum bounds the hrefs one report may name. Clients ask in
// batches of tens to a few hundred.
const dav_hrefs_maximum = 1000

// dav_retained_maximum bounds the object content one answer carries. The
// library builds the whole multistatus in memory before writing it, so an
// answer that would hold more is refused with 507 and the client asks for
// less at a time. Content is held as the text it is served as, each object
// decoded only while it is read, and is charged as it is read for the
// answer, so a request stops asking the app for more once it is full. A
// report's hrefs past that point each answer 507 in its multistatus.
const dav_retained_maximum = 64 << 20

var dav_full = webdav.NewHTTPError(http.StatusInsufficientStorage, errors.New("answer too large"))

// The app is asked for object content this many objects per call, by name:
// a listing's, a query's without a time range or on a paged route, and a
// report's hrefs'. A query keeps only the matches, and an addressbook-query
// stops at dav_matches_maximum of them, as the protocol lets a server do.
const dav_page = 100
const dav_matches_maximum = 1000

// dav_collection is what dav/collections returns per collection.
type dav_collection struct {
	slug        string
	name        string
	description string
	readonly    bool
	components  []string
	version     string // the app's change token, "" for a collection it keeps none for
}

// dav_object is what dav/objects returns per object: a property list for a
// card, iCalendar text for a calendar object. Once read for an answer, the
// stored form gives way to text, the content as the answer carries it.
type dav_object struct {
	name    string
	etag    string
	updated time.Time
	card    any
	ics     string
	text    []byte
}

// dav_answer is what a report's href is answered with, fetched before the
// library asks for it: the object, or why there is none.
type dav_answer struct {
	object *dav_object
	err    error
}

var dav_not_found = webdav.NewHTTPError(http.StatusNotFound, errors.New("not found"))

// dav_http_handler serves one request on a DAV feature route. The credential
// is read here and nowhere else: web_action's app-token gate does not run on
// a public route, so the user it resolved - from a cookie, a query token or
// any app's JWT - is never trusted.
func dav_http_handler(c *gin.Context, a *App, aa *AppAction) bool {
	return dav_serve(c, a, aa, dav_prefix(c.Request.URL.Path, aa.name))
}

// dav_serve answers a DAV request for an app's feature route with the tree
// under a prefix: the route's own, or the discovery path's on a domain whose
// routes take the app's (web_well_known_dav). An empty prefix is not found.
func dav_serve(c *gin.Context, a *App, aa *AppAction, prefix string) bool {
	user := dav_authenticate(c, a, aa)
	if user == nil {
		// A client may probe the capabilities before it has a credential to
		// offer; the answer names the protocol and nothing of anyone's.
		if c.Request.Method == http.MethodOptions {
			dav_options_anonymous(c, aa.Feature)
			return true
		}
		c.Header("WWW-Authenticate", dav_realm)
		c.String(http.StatusUnauthorized, "Authentication required") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}
	if user_pending(user) {
		c.String(http.StatusServiceUnavailable, "Account is being restored") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}
	identity := user.identity()
	if identity == nil {
		c.String(http.StatusForbidden, "No identity") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}
	// The route is public, so web_action skipped the app's own requirements
	// (require.role, require.function). A token minted before the app stopped
	// being offered to this account must stop working with it.
	av := a.active(user)
	if av == nil || !av.user_allowed(user) || !app_visible(av, user) {
		c.String(http.StatusForbidden, "Forbidden") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}
	if prefix == "" {
		c.String(http.StatusNotFound, "Not found") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}

	b := &dav_backend{
		feature:   aa.Feature,
		prefix:    prefix,
		principal: identity.Fingerprint,
		match:     webdav.ConditionalMatch(c.GetHeader("If-Match")),
		none:      webdav.ConditionalMatch(c.GetHeader("If-None-Match")),
		call: func(function string, args Map) (any, error) {
			// The app's functions take the identity they act for, as the
			// friends service always has.
			args["identity"] = identity.ID
			return dav_call(user, a, function, args)
		},
		zone:  func() *time.Location { return user_timezone(user) },
		paged: aa.Paged,
	}
	var handler http.Handler
	switch aa.Feature {
	case "carddav":
		handler = &carddav.Handler{Backend: b, Prefix: prefix}
	case "caldav":
		handler = &caldav.Handler{Backend: b, Prefix: prefix}
	default:
		c.String(http.StatusNotFound, "Not found") // i18n-ok: DAV protocol, read by the client not a person
		return true
	}
	dav_body_allow(c)
	// The router reached web_path through NoRoute, which pre-sets 404; a GET
	// the library answers with a body alone would carry it. Recorded, not
	// written: the library's own status still wins.
	c.Writer.WriteHeader(http.StatusOK)
	dav_body_settle(c.Request)
	if status := b.survey(c.Request); status != 0 {
		c.String(status, http.StatusText(status))
		return true
	}
	dav_mkcalendar(aa.Feature, c.Request)
	handler.ServeHTTP(c.Writer, c.Request)
	debug("DAV %s %s %s -> %d user=%s agent=%q", aa.Feature, c.Request.Method, c.Request.URL.Path, c.Writer.Status(), user.UID, c.GetHeader("User-Agent"))
	return true
}

// dav_body_allow gives a PUT the DAV ceiling in place of web_body_limit's
// general cap: a card carries its photo inline. The XML bodies of PROPFIND and
// REPORT are small and keep the general cap.
func dav_body_allow(c *gin.Context) {
	if c.Request.Method == http.MethodPut {
		c.Request.Body = http.MaxBytesReader(c.Writer, web_body_original(c), dav_body_maximum)
	}
}

// dav_body_settle makes an empty request body read as empty. The library
// asks by reading zero bytes and expecting end of file, and web_body_limit's
// wrapper answers a zero-length read with no error at all, so a PROPFIND with
// no body - which means all properties, and which clients send - was refused
// as carrying an unsupported one.
func dav_body_settle(r *http.Request) {
	if r.Body == nil || r.Body == http.NoBody {
		r.Body = http.NoBody
		return
	}
	reader := bufio.NewReader(r.Body)
	if _, err := reader.Peek(1); err == io.EOF {
		r.Body.Close()
		r.Body = http.NoBody
		return
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{reader, r.Body}
}

// survey reads a PROPFIND or REPORT body before the library does, to learn
// what the answer will need: whether it carries content, as every other
// request's does, and which objects a report's hrefs name. The body is put
// back for the library. It is XML under the general request cap; a body that
// does not parse is left for the library to refuse. Returns a status to
// answer with instead, or 0.
func (b *dav_backend) survey(r *http.Request) int {
	if r.Method != "PROPFIND" && r.Method != "REPORT" {
		b.data = true
		return 0
	}
	if r.Body == nil || r.Body == http.NoBody {
		// An empty PROPFIND asks for every property.
		b.data = true
		return 0
	}
	body, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		return http.StatusRequestEntityTooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	decoder := xml.NewDecoder(bytes.NewReader(body))
	inside := false
	var text strings.Builder
	hrefs := 0
	named := map[string]bool{}
	for {
		token, err := decoder.Token()
		if err != nil {
			return 0
		}
		switch element := token.(type) {
		case xml.StartElement:
			switch element.Name.Local {
			case "address-data", "calendar-data", "allprop":
				b.data = true
			case "href":
				inside = element.Name.Space == "DAV:"
				text.Reset()
			}
		case xml.CharData:
			if inside {
				text.Write(element)
			}
		case xml.EndElement:
			if !inside || element.Name.Local != "href" {
				continue
			}
			inside = false
			hrefs++
			if hrefs > dav_hrefs_maximum {
				return http.StatusRequestEntityTooLarge
			}
			target, err := url.Parse(strings.TrimSpace(text.String()))
			if err != nil {
				continue
			}
			kind, collection, name, err := b.parse(target.Path)
			if err != nil || kind != dav_kind_object || named[collection+"/"+name] {
				continue
			}
			named[collection+"/"+name] = true
			if b.wanted == nil {
				b.wanted = map[string][]string{}
			}
			b.wanted[collection] = append(b.wanted[collection], name)
		}
	}
}

// retain accounts for object content kept for the answer.
func (b *dav_backend) retain(size int) error {
	b.retained += size
	if b.retained > dav_retained_maximum {
		return dav_full
	}
	return nil
}

// dav_options_anonymous answers an OPTIONS probe with the capabilities the
// library would report for a collection, without a backend call.
func dav_options_anonymous(c *gin.Context, feature string) {
	capability := "addressbook"
	allow := "OPTIONS, PROPFIND, REPORT, DELETE, MKCOL"
	if feature == "caldav" {
		capability = "calendar-access"
		allow += ", MKCALENDAR"
	}
	c.Header("DAV", "1, 3, "+capability)
	c.Header("Allow", allow)
	c.Status(http.StatusOK)
}

// dav_mkcalendar turns a MKCALENDAR request into the MKCOL the library
// serves. Every calendar client creates a calendar with MKCALENDAR (RFC
// 4791), which the library does not know; its MKCOL reads the same display
// name and answers with the same statuses (201, 405 when the collection
// exists, 403 away from the home set). The description a client sends is
// dropped, as the library's MKCOL drops it. A body over dav_mkcalendar_maximum
// is treated as empty: a display name needs a few hundred bytes.
func dav_mkcalendar(feature string, r *http.Request) {
	if feature != "caldav" || r.Method != "MKCALENDAR" {
		return
	}
	name := ""
	if r.Body != nil {
		body, _ := io.ReadAll(io.LimitReader(r.Body, dav_mkcalendar_maximum+1))
		r.Body.Close()
		if len(body) <= dav_mkcalendar_maximum {
			decoder := xml.NewDecoder(bytes.NewReader(body))
			for {
				token, err := decoder.Token()
				if err != nil {
					break
				}
				if start, ok := token.(xml.StartElement); ok && start.Name.Local == "displayname" {
					var text string
					if decoder.DecodeElement(&text, &start) == nil {
						name = text
					}
					break
				}
			}
		}
	}
	var escaped bytes.Buffer
	xml.EscapeText(&escaped, []byte(name))
	mkcol := `<?xml version="1.0" encoding="utf-8"?><D:mkcol xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:set><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>` + escaped.String() + `</D:displayname></D:prop></D:set></D:mkcol>`
	r.Method = "MKCOL"
	r.Body = io.NopCloser(strings.NewReader(mkcol))
	r.ContentLength = int64(len(mkcol))
	r.Header.Set("Content-Type", "application/xml; charset=utf-8")
}

const dav_mkcalendar_maximum = 65536

// dav_authenticate resolves the caller from the Authorization header alone: a
// Basic password or a Bearer value that is a mochi- token minted by this app
// with the dav scope, bound to this route or unbound. Nothing else counts. A
// token in the URL is refused because a DAV client never needs one and a URL
// is logged and copied; a JWT because it is any app's; a session cookie
// because no DAV client has one and a browser that does is the one party that
// must not be able to write here.
func dav_authenticate(c *gin.Context, a *App, aa *AppAction) *User {
	if c.Query("token") != "" {
		return nil
	}
	if _, password, ok := c.Request.BasicAuth(); ok {
		return dav_token_user(password, a, aa)
	}
	header := c.GetHeader("Authorization")
	if strings.HasPrefix(header, "Bearer ") {
		return dav_token_user(strings.TrimPrefix(header, "Bearer "), a, aa)
	}
	return nil
}

// dav_token_user validates a token the way git_authenticate does: this app's
// token with the dav scope, bound to this route if bound at all, or another
// app's device credential (dav_token_shared), and an active account. A phone
// holds one password for contacts and calendars, whichever app minted it.
// user_by_uid filters only suspended accounts, and a closing account is gone
// on every other surface.
func dav_token_user(secret string, a *App, aa *AppAction) *User {
	token := token_validate(secret)
	if token == nil {
		return nil
	}
	if token.App == a.id {
		if !token_has_scope(token, "dav") || !token_allows(token, aa.name, "", "") {
			return nil
		}
	} else if !dav_token_shared(token) {
		return nil
	}
	user := user_by_uid(token.User)
	if user == nil || user.Status != "active" {
		return nil
	}
	return user
}

// dav_token_shared reports whether a token another app minted is a device
// credential, which opens every DAV route of its user: it names the dav scope
// itself, rather than holding every scope, and is bound to a DAV route of its
// own app, which keeps it off that app's other actions.
func dav_token_shared(token *Token) bool {
	if !slices.Contains(token.Scopes, "dav") || token.Action == "" {
		return false
	}
	app := app_by_id(token.App)
	if app == nil {
		return false
	}
	version := app.internal
	if version == nil {
		version = app.latest
	}
	if version == nil {
		return false
	}
	for _, route := range dav_actions(version).routes {
		if route.action.name == token.Action {
			return route.action.Feature == "carddav" || route.action.Feature == "caldav"
		}
	}
	return false
}

// dav_actions is a version's action table as find_action reads it: the one
// its load built, which a reload replaces whole, or for a version app_read did
// not load one built now under apps_lock. Never the actions map itself, which a
// development reload replaces while a request may be reading it.
func dav_actions(av *AppVersion) *action_table {
	if table := av.table.Load(); table != nil {
		return table
	}
	apps_lock.Lock()
	defer apps_lock.Unlock()
	table, _ := action_table_build(av.Actions)
	return table
}

// dav_route_literal returns the literal segments of a feature route before its
// wildcard ("carddav" for "carddav/*path"), or "" when a segment is a
// parameter: such a route needs an entity and has no fixed root.
func dav_route_literal(name string) string {
	segments := strings.Split(name, "/")
	if len(segments) < 2 || !strings.HasPrefix(segments[len(segments)-1], "*") {
		return ""
	}
	for _, s := range segments[:len(segments)-1] {
		if s == "" || strings.HasPrefix(s, ":") || strings.HasPrefix(s, "*") {
			return ""
		}
	}
	return strings.Join(segments[:len(segments)-1], "/")
}

// dav_prefix finds the route prefix inside the request path: everything up to
// and including the feature's literal segment. The app may be mounted at its
// path or at a domain's root, so the prefix is read from the request rather
// than assembled.
func dav_prefix(request string, name string) string {
	literal := dav_route_literal(name)
	if literal == "" {
		return ""
	}
	marker := "/" + literal
	if strings.HasSuffix(request, marker) {
		return request
	}
	if i := strings.Index(request, marker+"/"); i >= 0 {
		return request[:i+len(marker)]
	}
	return ""
}

// dav_root returns the plain root of the installed app serving a feature
// (dav_app): "/people/carddav/". Empty when no app declares it.
func dav_root(feature string) string {
	_, _, root := dav_app(feature)
	return root
}

// dav_app returns the installed app serving a feature, derived from
// manifests, with its feature route and the route's plain root:
// "/people/carddav/". Nil and empty when no app declares it. Only an app
// that is the server's own choice for the path it is mounted at counts, so an
// app merely installed cannot capture discovery; among those, development
// apps win, then the lowest id, so the answer is stable.
func dav_app(feature string) (*App, *AppAction, string) {
	apps_lock.Lock()
	list := make([]*App, 0, len(apps))
	for _, a := range apps {
		list = append(list, a)
	}
	apps_lock.Unlock()
	sort.Slice(list, func(i, j int) bool {
		if list[i].development != list[j].development {
			return list[i].development
		}
		return list[i].id < list[j].id
	})
	for _, a := range list {
		av := a.active(nil)
		if av == nil || app_for_path(nil, a.url_path(nil)) != a {
			continue
		}
		for _, route := range dav_actions(av).routes {
			if route.action.Feature != feature {
				continue
			}
			if literal := dav_route_literal(route.action.name); literal != "" {
				aa := route.action
				return a, &aa, "/" + a.url_path(nil) + "/" + literal + "/"
			}
		}
	}
	return nil, nil, ""
}

// web_well_known_dav answers /.well-known/carddav and /.well-known/caldav with
// a redirect to the root of whichever installed app serves the feature. 308
// keeps the client's method, which is PROPFIND as often as GET. On a domain
// whose routes take that root, as a site at the domain's own root does, the
// app's tree is out of the client's reach there: it is sent instead to the
// same tree served under the discovery path itself, which engines answer
// before any route, so no other domain need be named.
func web_well_known_dav(c *gin.Context) {
	feature, _, tree := strings.Cut(strings.TrimPrefix(c.Request.URL.Path, "/.well-known/"), "/")
	a, aa, root := dav_app(feature)
	if root == "" {
		c.String(http.StatusNotFound, "Not found") // i18n-ok: DAV protocol, read by the client not a person
		return
	}
	if tree {
		dav_serve(c, a, aa, "/.well-known/"+feature)
		return
	}
	if domain_match(c.Request.Host, &url.URL{Path: root}) != nil {
		root = "/.well-known/" + feature + "/"
	}
	c.Redirect(http.StatusPermanentRedirect, root)
}

// dav_engine is the DAV engine's registration: the two discovery paths, each
// taking the tree served under it too (web_well_known_dav). The protocol
// routes themselves (carddav/*path, caldav/*path) are app routes with a
// feature, dispatched by web_action, and need no prefix here.
func dav_engine() *engine {
	return &engine{
		name:     "dav",
		prefixes: []string{"/.well-known/carddav", "/.well-known/caldav"},
		handler: func(c *gin.Context) bool {
			web_well_known_dav(c)
			return true
		},
	}
}

// === Paths ===

func (b *dav_backend) principal_path() string {
	return b.prefix + "/" + b.principal + "/"
}

func (b *dav_backend) home_path() string {
	return b.principal_path() + dav_features[b.feature].home + "/"
}

func (b *dav_backend) collection_path(slug string) string {
	return b.home_path() + slug + "/"
}

func (b *dav_backend) object_path(slug string, name string) string {
	return b.collection_path(slug) + name + dav_features[b.feature].suffix
}

// parse resolves a request path to its kind and the collection and object it
// names. A path under another principal is not found: the credential names
// one identity and nothing else is served here.
func (b *dav_backend) parse(request string) (kind int, collection string, object string, err error) {
	p := path.Clean(request)
	if p != b.prefix && !strings.HasPrefix(p, b.prefix+"/") {
		return 0, "", "", dav_not_found
	}
	rest := strings.Trim(strings.TrimPrefix(p, b.prefix), "/")
	if rest == "" {
		return dav_kind_root, "", "", nil
	}
	segments := strings.Split(rest, "/")
	if segments[0] != b.principal {
		return 0, "", "", dav_not_found
	}
	if len(segments) == 1 {
		return dav_kind_principal, "", "", nil
	}
	feature := dav_features[b.feature]
	if segments[1] != feature.home {
		return 0, "", "", dav_not_found
	}
	if len(segments) == 2 {
		return dav_kind_home, "", "", nil
	}
	collection = segments[2]
	if !dav_name_valid(collection) {
		return 0, "", "", dav_not_found
	}
	if len(segments) == 3 {
		return dav_kind_collection, collection, "", nil
	}
	if len(segments) > 4 {
		return 0, "", "", dav_not_found
	}
	object = strings.TrimSuffix(segments[3], feature.suffix)
	if object == segments[3] || !dav_name_valid(object) {
		return 0, "", "", dav_not_found
	}
	return dav_kind_object, collection, object, nil
}

// === Calls into the app ===

// dav_error maps an app's error code to the HTTP status a DAV client acts on.
func dav_error(code string) error {
	switch code {
	case "not_found":
		return dav_not_found
	case "conflict":
		return webdav.NewHTTPError(http.StatusPreconditionFailed, errors.New("precondition failed"))
	case "forbidden", "readonly":
		return webdav.NewHTTPError(http.StatusForbidden, errors.New("forbidden"))
	case "exists":
		return webdav.NewHTTPError(http.StatusMethodNotAllowed, errors.New("already exists"))
	case "duplicate":
		return webdav.NewHTTPError(http.StatusConflict, errors.New("another object in the collection has this uid"))
	case "too_large":
		return webdav.NewHTTPError(http.StatusRequestEntityTooLarge, errors.New("too large"))
	case "full":
		return webdav.NewHTTPError(http.StatusInsufficientStorage, errors.New("collection full"))
	case "invalid":
		return webdav.NewHTTPError(http.StatusBadRequest, errors.New("invalid"))
	case "unreachable":
		// A write to a linked collection reaches another server first; when
		// that server cannot be reached the client is told to try later.
		return webdav.NewHTTPError(http.StatusBadGateway, errors.New("the calendar's server could not be reached"))
	}
	return webdav.NewHTTPError(http.StatusInternalServerError, errors.New("server error"))
}

// invoke runs an app function and turns its {"error": code} answer into the
// matching HTTP error. A failure inside the app goes to the log with its
// detail and to the client as a bare 500.
func (b *dav_backend) invoke(function string, args Map) (any, error) {
	b.calls++
	if b.calls > dav_calls_maximum {
		return nil, webdav.NewHTTPError(http.StatusServiceUnavailable, errors.New("too many operations in one request"))
	}
	return b.run(function, args)
}

// run is invoke without the count against dav_calls_maximum, for the pages
// of one collection each reads.
func (b *dav_backend) run(function string, args Map) (any, error) {
	result, err := b.call(function, args)
	if err != nil {
		info("DAV %s: %v", function, path_scrub(err.Error()))
		return nil, dav_error("")
	}
	if m, ok := result.(map[string]any); ok {
		if code := dav_string(m["error"]); code != "" {
			return nil, dav_error(code)
		}
	}
	return result, nil
}

func dav_string(v any) string {
	s, _ := v.(string)
	return s
}

func dav_bool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case int:
		return x != 0
	}
	return false
}

func dav_int64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// dav_version answers a collection's version as the tag a client compares:
// a number as written, or a string as it is, and "" for none.
func dav_version(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return ""
}

func dav_strings(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		if s := dav_string(item); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// collections lists the app's collections, or the one named.
func (b *dav_backend) collections(slug string) ([]dav_collection, error) {
	args := Map{}
	if slug != "" {
		args["collection"] = slug
	}
	result, err := b.invoke("dav/collections", args)
	if err != nil {
		return nil, err
	}
	list, _ := result.([]any)
	out := make([]dav_collection, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		c := dav_collection{
			slug:        dav_string(m["slug"]),
			name:        dav_string(m["name"]),
			description: dav_string(m["description"]),
			readonly:    dav_bool(m["readonly"]),
			components:  dav_strings(m["components"]),
			version:     dav_version(m["version"]),
		}
		if !dav_name_valid(c.slug) {
			continue
		}
		out = append(out, c)
	}
	return out, nil
}

func (b *dav_backend) collection(slug string) (*dav_collection, error) {
	list, err := b.collections(slug)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if list[i].slug == slug {
			return &list[i], nil
		}
	}
	return nil, dav_not_found
}

// objects lists a collection's objects, or the ones named. extra carries a
// query's time range, so a calendar app can answer with a superset from its
// shadow columns rather than every object it holds, or a page (offset,
// limit). data asks for each object's content; without it the app answers
// names, etags and times alone.
func (b *dav_backend) objects(collection string, names []string, extra Map, data bool) ([]dav_object, error) {
	return b.read(collection, names, extra, data, true)
}

// read is objects, the call counted against dav_calls_maximum or not.
func (b *dav_backend) read(collection string, names []string, extra Map, data bool, counted bool) ([]dav_object, error) {
	args := Map{"collection": collection, "data": data}
	if names != nil {
		args["names"] = names
	}
	for k, v := range extra {
		args[k] = v
	}
	invoke := b.run
	if counted {
		invoke = b.invoke
	}
	result, err := invoke("dav/objects", args)
	if err != nil {
		return nil, err
	}
	list, _ := result.([]any)
	out := make([]dav_object, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		o := dav_object{
			name: dav_string(m["name"]),
			etag: dav_string(m["etag"]),
			card: m["card"],
			ics:  dav_string(m["ics"]),
		}
		if updated := dav_int64(m["updated"]); updated > 0 {
			o.updated = time.Unix(updated, 0)
		}
		if !dav_name_valid(o.name) {
			continue
		}
		out = append(out, o)
	}
	return out, nil
}

// dav_conditions reduces If-Match and If-None-Match to what the app checks:
// match is the etag the stored object must carry ("" for none, "*" for "must
// exist"), absent says it must not exist yet. An If-Match naming the empty
// etag fails here: no object carries it, and the app would read it as no
// condition at all. A specific If-None-Match etag has no meaning on a PUT
// that no client sends, and is refused.
func dav_conditions(match webdav.ConditionalMatch, none webdav.ConditionalMatch) (string, bool, error) {
	required := ""
	if match.IsSet() {
		if match.IsWildcard() {
			required = "*"
		} else {
			etag, err := match.ETag()
			if err != nil {
				return "", false, webdav.NewHTTPError(http.StatusBadRequest, err)
			}
			if etag == "" {
				return "", false, dav_error("conflict")
			}
			required = etag
		}
	}
	absent := false
	if none.IsSet() {
		if !none.IsWildcard() {
			return "", false, webdav.NewHTTPError(http.StatusBadRequest, errors.New("If-None-Match must be *"))
		}
		absent = true
	}
	return required, absent, nil
}

// put writes one object and returns its new etag and time.
func (b *dav_backend) put(args Map) (string, time.Time, error) {
	result, err := b.invoke("dav/put", args)
	if err != nil {
		return "", time.Time{}, err
	}
	m, _ := result.(map[string]any)
	updated := time.Time{}
	if stamp := dav_int64(m["updated"]); stamp > 0 {
		updated = time.Unix(stamp, 0)
	}
	return dav_string(m["etag"]), updated, nil
}

// === Shared backend ===

func (b *dav_backend) CurrentUserPrincipal(ctx context.Context) (string, error) {
	return b.principal_path(), nil
}

func (b *dav_backend) create_collection(p string, name string, description string) error {
	kind, slug, _, err := b.parse(p)
	if err != nil {
		return err
	}
	if kind != dav_kind_collection {
		return webdav.NewHTTPError(http.StatusForbidden, errors.New("collections live under the home set"))
	}
	_, err = b.invoke("dav/collections/create", Map{"collection": slug, "name": name, "description": description})
	return err
}

func (b *dav_backend) delete_collection(p string) error {
	kind, slug, _, err := b.parse(p)
	if err != nil {
		return err
	}
	if kind != dav_kind_collection {
		return dav_not_found
	}
	_, err = b.invoke("dav/collections/delete", Map{"collection": slug})
	return err
}

// delete_object removes one object, honouring If-Match: a device holding a
// stale copy must not delete what another device has just changed, and for a
// friend's card the deletion also ends the friendship.
func (b *dav_backend) delete_object(p string) error {
	kind, collection, name, err := b.parse(p)
	if err != nil {
		return err
	}
	if kind != dav_kind_object {
		return dav_not_found
	}
	c, err := b.collection(collection)
	if err != nil {
		return err
	}
	if c.readonly {
		return dav_error("readonly")
	}
	match, absent, err := dav_conditions(b.match, b.none)
	if err != nil {
		return err
	}
	_, err = b.invoke("dav/delete", Map{"collection": collection, "name": name, "match": match, "absent": absent})
	return err
}

// object finds one object as the answer carries it. The names a report's
// hrefs give for its collection are fetched dav_page per call, in the order
// named, starting with this one, and each is read and charged as it arrives
// and kept only until the library asks for it, so a report stops asking the
// app for more once its answer is full; any other lookup asks for the one.
func (b *dav_backend) object(collection string, name string) (*dav_object, error) {
	if answer, found := b.answers[collection][name]; found {
		delete(b.answers[collection], name)
		return answer.object, answer.err
	}
	if b.missing[collection] {
		return nil, dav_not_found
	}
	if b.retained > dav_retained_maximum {
		return nil, dav_full
	}
	names := []string{name}
	if queue := b.wanted[collection]; len(queue) > 0 {
		queue = slices.DeleteFunc(queue, func(n string) bool { return n == name })
		taken := min(len(queue), dav_page-1)
		names = append(names, queue[:taken]...)
		b.wanted[collection] = queue[taken:]
	}
	list, err := b.objects(collection, names, nil, true)
	if err != nil {
		if errors.Is(err, dav_not_found) {
			if b.missing == nil {
				b.missing = map[string]bool{}
			}
			b.missing[collection] = true
		}
		return nil, err
	}
	found := make(map[string]*dav_object, len(list))
	for i := range list {
		found[list[i].name] = &list[i]
	}
	var answer dav_answer
	for i, n := range names {
		a := dav_answer{object: found[n]}
		if a.object == nil {
			a = dav_answer{err: dav_not_found}
		} else if b.retained > dav_retained_maximum {
			a = dav_answer{err: dav_full}
		} else if err := b.prepare(collection, a.object); err != nil {
			a = dav_answer{err: err}
		}
		if i == 0 {
			answer = a
			continue
		}
		if b.answers == nil {
			b.answers = map[string]map[string]dav_answer{}
		}
		if b.answers[collection] == nil {
			b.answers[collection] = map[string]dav_answer{}
		}
		b.answers[collection][n] = a
	}
	return answer.object, answer.err
}

// each visits a collection's objects with their content, until visit says to
// stop. The names come first, in one call, so an object changed or removed
// while the rest are read is visited as it then is or not at all, never
// skipped as a page's boundary moves; the content then comes dav_page names
// per call. extra narrows the names, to a query's time range on a paged route.
// The pages are not counted against dav_calls_maximum: they are as many as
// the names call listed, a page each, and read the one collection it named.
func (b *dav_backend) each(collection string, extra Map, visit func(o *dav_object) (bool, error)) error {
	list, err := b.objects(collection, nil, extra, false)
	if err != nil {
		return err
	}
	for start := 0; start < len(list); start += dav_page {
		names := make([]string, 0, dav_page)
		for _, o := range list[start:min(start+dav_page, len(list))] {
			names = append(names, o.name)
		}
		page, err := b.read(collection, names, nil, true, false)
		if err != nil {
			return err
		}
		found := make(map[string]int, len(page))
		for i := range page {
			found[page[i].name] = i
		}
		for _, name := range names {
			i, ok := found[name]
			if !ok {
				continue
			}
			more, err := visit(&page[i])
			if err != nil || !more {
				return err
			}
		}
	}
	return nil
}

// listing lists a collection's objects for a PROPFIND: names, etags and times
// alone in one call, or, for an answer carrying content, each object read by
// each and charged as it arrives, stopping once the answer is full.
func (b *dav_backend) listing(collection string) ([]dav_object, error) {
	if !b.data {
		return b.objects(collection, nil, nil, false)
	}
	out := []dav_object{}
	err := b.each(collection, nil, func(o *dav_object) (bool, error) {
		if err := b.prepare(collection, o); err != nil {
			return false, err
		}
		out = append(out, *o)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// prepare reads an object for an answer: the text it carries, charged to the
// request, in place of the stored form, which is dropped, as is the decoded
// form between them, so no object is held decoded past its turn. An answer
// carrying no content keeps neither. A stored object that cannot be read is
// an error; one that cannot be written keeps no text, and the library answers
// its content as unavailable, as it did when it wrote the object itself.
func (b *dav_backend) prepare(collection string, o *dav_object) error {
	if !b.data {
		o.card, o.ics = nil, ""
		return nil
	}
	if b.feature == "carddav" {
		card, err := b.read_card(collection, o)
		if err != nil {
			return err
		}
		return b.keep(o, dav_card_encode(card))
	}
	cal, err := b.read_calendar(collection, o)
	if err != nil {
		return err
	}
	return b.keep(o, dav_calendar_encode(cal))
}

// keep gives an object the text its answer carries, dropping its stored form,
// and charges the text to the request.
func (b *dav_backend) keep(o *dav_object, text []byte) error {
	o.card, o.ics, o.text = nil, "", text
	return b.retain(len(text))
}

// read_card decodes an object's stored property list; nil for an object
// fetched without one.
func (b *dav_backend) read_card(collection string, o *dav_object) (vcard.Card, error) {
	if o.card == nil {
		return nil, nil
	}
	card, err := dav_card_from_properties(o.card)
	if err != nil {
		info("DAV %s/%s: stored card unreadable: %v", collection, o.name, err)
		return nil, dav_error("")
	}
	return card, nil
}

// read_calendar decodes an object's stored iCalendar text; nil for an object
// fetched without it. A description stored as HTML, as a Google calendar
// writes it, is given as its text with the HTML beside it, since clients read
// DESCRIPTION as the plain text the format defines.
func (b *dav_backend) read_calendar(collection string, o *dav_object) (*ical.Calendar, error) {
	if o.ics == "" {
		return nil, nil
	}
	cal, err := ical_decode(o.ics)
	if err != nil {
		info("DAV %s/%s: stored calendar object unreadable: %v", collection, o.name, err)
		return nil, dav_error("")
	}
	return ical_plain(cal), nil
}

// dav_card_encode is a card as vCard text; nil for none, or for one the
// encoder refuses. The text is copied out of the encoder's buffer, which can
// be twice its size.
func dav_card_encode(card vcard.Card) []byte {
	if card == nil {
		return nil
	}
	var buf bytes.Buffer
	if vcard.NewEncoder(&buf).Encode(card) != nil {
		return nil
	}
	return bytes.Clone(buf.Bytes())
}

// dav_calendar_encode is a calendar as iCalendar text; nil for none, or for
// one the encoder refuses. The text is copied out of the encoder's buffer, as
// for a card.
func dav_calendar_encode(cal *ical.Calendar) []byte {
	if cal == nil {
		return nil
	}
	var buf bytes.Buffer
	if ical.NewEncoder(&buf).Encode(cal) != nil {
		return nil
	}
	return bytes.Clone(buf.Bytes())
}

// === CardDAV ===

func (b *dav_backend) AddressBookHomeSetPath(ctx context.Context) (string, error) {
	return b.home_path(), nil
}

func (b *dav_backend) address_book(c *dav_collection) carddav.AddressBook {
	return carddav.AddressBook{
		Path:            b.collection_path(c.slug),
		Name:            c.name,
		Description:     c.description,
		MaxResourceSize: dav_body_maximum,
		SupportedAddressData: []carddav.AddressDataType{
			{ContentType: vcard.MIMEType, Version: "3.0"},
			{ContentType: vcard.MIMEType, Version: "4.0"},
		},
		// Answered as the privilege set, so a client knows before its
		// first write, which the engine would refuse anyway.
		ReadOnly: c.readonly,
		// Answered as CS:getctag and the collection's getetag, which a client
		// compares before it lists the objects.
		Tag: c.version,
	}
}

func (b *dav_backend) ListAddressBooks(ctx context.Context) ([]carddav.AddressBook, error) {
	list, err := b.collections("")
	if err != nil {
		return nil, err
	}
	out := make([]carddav.AddressBook, 0, len(list))
	for i := range list {
		out = append(out, b.address_book(&list[i]))
	}
	return out, nil
}

func (b *dav_backend) GetAddressBook(ctx context.Context, p string) (*carddav.AddressBook, error) {
	kind, slug, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	c, err := b.collection(slug)
	if err != nil {
		return nil, err
	}
	ab := b.address_book(c)
	return &ab, nil
}

func (b *dav_backend) CreateAddressBook(ctx context.Context, ab *carddav.AddressBook) error {
	return b.create_collection(ab.Path, ab.Name, ab.Description)
}

func (b *dav_backend) DeleteAddressBook(ctx context.Context, p string) error {
	return b.delete_collection(p)
}

// address_object is an object for the library: its card as the text it is
// served as, which the library sends in place of encoding one. A listing that
// carries no content has none, and the library needs none: it reads the card
// only to answer address-data, which such a request did not name.
func (b *dav_backend) address_object(collection string, o *dav_object) carddav.AddressObject {
	return carddav.AddressObject{
		Path:    b.object_path(collection, o.name),
		ModTime: o.updated,
		ETag:    o.etag,
		Text:    o.text,
	}
}

func (b *dav_backend) GetAddressObject(ctx context.Context, p string, req *carddav.AddressDataRequest) (*carddav.AddressObject, error) {
	kind, collection, name, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_object {
		return nil, dav_not_found
	}
	o, err := b.object(collection, name)
	if err != nil {
		return nil, err
	}
	ao := b.address_object(collection, o)
	return &ao, nil
}

func (b *dav_backend) ListAddressObjects(ctx context.Context, p string, req *carddav.AddressDataRequest) ([]carddav.AddressObject, error) {
	kind, collection, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	list, err := b.listing(collection)
	if err != nil {
		return nil, err
	}
	out := make([]carddav.AddressObject, 0, len(list))
	for i := range list {
		out = append(out, b.address_object(collection, &list[i]))
	}
	return out, nil
}

// dav_card_filters counts the filters of an addressbook-query, each tested
// against every property of every card: its property filters, their text
// matches, and their parameter filters with theirs.
func dav_card_filters(query *carddav.AddressBookQuery) int {
	count := 0
	for _, filter := range query.PropFilters {
		count += 1 + len(filter.TextMatches)
		for _, param := range filter.Params {
			count++
			if param.TextMatch != nil {
				count++
			}
		}
	}
	return count
}

// QueryAddressObjects answers an addressbook-query by reading the collection
// a page at a time and keeping the matches: the library's matcher knows the
// vCard property semantics and the app holds nothing it could search faster.
// The match is case-insensitive, the collation the protocol defaults to, which
// the library's own comparison is not: it runs over lowered copies and the
// originals are what is served. Only the matches are charged, and only when
// the answer carries their cards.
func (b *dav_backend) QueryAddressObjects(ctx context.Context, p string, query *carddav.AddressBookQuery) ([]carddav.AddressObject, error) {
	kind, collection, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	if dav_card_filters(query) > dav_query_filters_maximum {
		return nil, webdav.NewHTTPError(http.StatusForbidden, errors.New("too many filters"))
	}
	lowered := *query
	lowered.PropFilters = make([]carddav.PropFilter, len(query.PropFilters))
	for i, pf := range query.PropFilters {
		lowered.PropFilters[i] = pf
		lowered.PropFilters[i].TextMatches = make([]carddav.TextMatch, len(pf.TextMatches))
		for j, tm := range pf.TextMatches {
			tm.Text = strings.ToLower(tm.Text)
			lowered.PropFilters[i].TextMatches[j] = tm
		}
	}
	lowered.Limit = 0
	limit := dav_matches_maximum
	if query.Limit > 0 && query.Limit < limit {
		limit = query.Limit
	}
	out := []carddav.AddressObject{}
	err = b.each(collection, nil, func(o *dav_object) (bool, error) {
		card, err := b.read_card(collection, o)
		if err != nil {
			return false, err
		}
		matched, err := carddav.Match(&lowered, &carddav.AddressObject{Path: b.object_path(collection, o.name), Card: dav_card_lowered(card)})
		if err != nil {
			return false, webdav.NewHTTPError(http.StatusBadRequest, err)
		}
		if !matched {
			return true, nil
		}
		if b.data {
			if err := b.keep(o, dav_card_encode(card)); err != nil {
				return false, err
			}
		}
		out = append(out, b.address_object(collection, o))
		return len(out) < limit, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// dav_card_lowered copies a card with every value lowercased, for matching.
func dav_card_lowered(card vcard.Card) vcard.Card {
	out := vcard.Card{}
	for k, fields := range card {
		for _, f := range fields {
			if f == nil {
				continue
			}
			out[k] = append(out[k], &vcard.Field{Value: strings.ToLower(f.Value), Params: f.Params, Group: f.Group})
		}
	}
	return out
}

func (b *dav_backend) PutAddressObject(ctx context.Context, p string, card vcard.Card, opts *carddav.PutAddressObjectOptions) (*carddav.AddressObject, error) {
	kind, collection, name, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_object {
		return nil, webdav.NewHTTPError(http.StatusForbidden, errors.New("objects live in a collection"))
	}
	c, err := b.collection(collection)
	if err != nil {
		return nil, err
	}
	if c.readonly {
		return nil, dav_error("readonly")
	}
	match, absent, err := dav_conditions(opts.IfMatch, opts.IfNoneMatch)
	if err != nil {
		return nil, err
	}
	etag, updated, err := b.put(Map{
		"collection": collection,
		"name":       name,
		"card":       dav_properties_from_card(card),
		"match":      match,
		"absent":     absent,
	})
	if err != nil {
		return nil, err
	}
	return &carddav.AddressObject{Path: b.object_path(collection, name), ETag: etag, ModTime: updated, Card: card}, nil
}

func (b *dav_backend) DeleteAddressObject(ctx context.Context, p string) error {
	return b.delete_object(p)
}

// === CalDAV ===

func (b *dav_backend) CalendarHomeSetPath(ctx context.Context) (string, error) {
	return b.home_path(), nil
}

func (b *dav_backend) calendar(c *dav_collection) caldav.Calendar {
	return caldav.Calendar{
		Path:                  b.collection_path(c.slug),
		Name:                  c.name,
		Description:           c.description,
		MaxResourceSize:       dav_body_maximum,
		SupportedComponentSet: c.components,
		ReadOnly:              c.readonly,
		Tag:                   c.version,
	}
}

func (b *dav_backend) ListCalendars(ctx context.Context) ([]caldav.Calendar, error) {
	list, err := b.collections("")
	if err != nil {
		return nil, err
	}
	out := make([]caldav.Calendar, 0, len(list))
	for i := range list {
		out = append(out, b.calendar(&list[i]))
	}
	return out, nil
}

func (b *dav_backend) GetCalendar(ctx context.Context, p string) (*caldav.Calendar, error) {
	kind, slug, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	c, err := b.collection(slug)
	if err != nil {
		return nil, err
	}
	cal := b.calendar(c)
	return &cal, nil
}

func (b *dav_backend) CreateCalendar(ctx context.Context, cal *caldav.Calendar) error {
	return b.create_collection(cal.Path, cal.Name, cal.Description)
}

// calendar_object is an object for the library: its calendar as the text it
// is served as (see read_calendar), which the library sends in place of
// encoding one; none without content, as for cards.
func (b *dav_backend) calendar_object(collection string, o *dav_object) caldav.CalendarObject {
	return caldav.CalendarObject{
		Path:    b.object_path(collection, o.name),
		ModTime: o.updated,
		ETag:    o.etag,
		Text:    o.text,
	}
}

func (b *dav_backend) GetCalendarObject(ctx context.Context, p string, req *caldav.CalendarCompRequest) (*caldav.CalendarObject, error) {
	kind, collection, name, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_object {
		return nil, dav_not_found
	}
	o, err := b.object(collection, name)
	if err != nil {
		return nil, err
	}
	co := b.calendar_object(collection, o)
	return &co, nil
}

func (b *dav_backend) ListCalendarObjects(ctx context.Context, p string, req *caldav.CalendarCompRequest) ([]caldav.CalendarObject, error) {
	kind, collection, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	list, err := b.listing(collection)
	if err != nil {
		return nil, err
	}
	out := make([]caldav.CalendarObject, 0, len(list))
	for i := range list {
		out = append(out, b.calendar_object(collection, &list[i]))
	}
	return out, nil
}

// dav_query_range finds the time range the app may prefilter a calendar-query
// by, from the columns ical_summary gives it: a range only an object holding
// an occurrence in it can match. That is a range on an event or journal
// entry filter directly beneath the VCALENDAR at the top, which every match
// must pass, and which tests what the columns hold: the span of every
// occurrence the object holds. A to-do's range reads its due time, which the
// columns do not hold; an alarm's, its triggers, hours or days from the
// event; a property's, the property; and a range on a filter beneath another,
// or asking for what is not there, need not hold at all. With none of the
// first kind ok is false, and the app is asked for every object.
func dav_query_range(filter *caldav.CompFilter) (start time.Time, finish time.Time, ok bool) {
	for _, c := range filter.Comps {
		if c.IsNotDefined || (c.Name != ical.CompEvent && c.Name != "VJOURNAL") {
			continue
		}
		if !c.Start.IsZero() || !c.End.IsZero() {
			return c.Start, c.End, true
		}
	}
	return time.Time{}, time.Time{}, false
}

// dav_query_filters_maximum bounds the filters of one calendar-query or
// addressbook-query, each tested against every component and property of
// every object: clients send a handful, and a body of a megabyte can hold ten
// thousand.
const dav_query_filters_maximum = 100

// dav_query_filters counts the filters of a calendar-query, its component,
// property and parameter filters at every level.
func dav_query_filters(filter *caldav.CompFilter) int {
	count := 1
	for i := range filter.Comps {
		count += dav_query_filters(&filter.Comps[i])
	}
	for _, p := range filter.Props {
		count += 1 + len(p.ParamFilter)
	}
	return count
}

// QueryCalendarObjects asks the app for the candidates in the query's time
// range, a superset it answers from its shadow columns, or without a range
// reads the calendar a page at a time, then applies the query here, which is
// where recurrences expand; only the matches are charged, and only when the
// answer carries their calendars. On a paged route the range's candidates
// are listed by name and read a page at a time as the calendar is, so a query
// stops asking the app for more once its answer is full; on any other the app
// answers every candidate's content in one call.
// Time ranges are tested by ical_query, not the library: it applies the rule
// RFC 4791 9.9 gives each component, reads comma-separated and period dates
// and a range open at either end, leaves out an occurrence an override
// replaces, reads floating times and dates in the owner's zone, and walks each
// rule within a budget, an object's share and the query's in all. The columns
// read floating times in UTC, so for an owner in any other zone the range the
// app is asked for is a day wider each way, more than any zone's offset, and
// for one in UTC a second wider each way. An object it cannot read is left out
// of the answer rather than failing the query; one whose tests the budget runs
// out on is in it, since the client then fetches and reads it, where one left
// out would be taken as gone.
func (b *dav_backend) QueryCalendarObjects(ctx context.Context, p string, query *caldav.CalendarQuery) ([]caldav.CalendarObject, error) {
	kind, collection, _, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_collection {
		return nil, dav_not_found
	}
	if dav_query_filters(&query.CompFilter) > dav_query_filters_maximum {
		return nil, webdav.NewHTTPError(http.StatusForbidden, errors.New("too many filters"))
	}
	loc := time.UTC
	if b.zone != nil {
		loc = b.zone()
	}
	extra := Map{}
	start, finish, ranged := dav_query_range(&query.CompFilter)
	if ranged {
		// A second at least: the calendars app shipped as 2.8 keeps an
		// object only when it finishes after the start it is given, so one
		// with no length at the range's start, which matches, never reached
		// the query.
		widen := time.Second
		if loc != time.UTC {
			widen = ical_margin
		}
		if !start.IsZero() {
			extra["start"] = start.Add(-widen).Unix()
		}
		if !finish.IsZero() {
			extra["finish"] = finish.Add(widen).Unix()
		}
	}
	budget := ical_budget_query
	out := []caldav.CalendarObject{}
	// A client that has gone is asked for nothing more: no object past the
	// one being read is read or its rules walked, nor another page fetched,
	// and the walk under way stops as it spends its steps.
	visit := func(o *dav_object) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		cal, err := b.read_calendar(collection, o)
		if err != nil {
			return true, nil
		}
		co := caldav.CalendarObject{Path: b.object_path(collection, o.name), ModTime: o.updated, ETag: o.etag, Data: cal}
		matched := dav_query_matches(ctx, query, &co, &budget, loc)
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !matched {
			return true, nil
		}
		if b.data {
			if err := b.keep(o, dav_calendar_encode(cal)); err != nil {
				return false, err
			}
		}
		out = append(out, b.calendar_object(collection, o))
		return true, nil
	}
	if !ranged || b.paged {
		if err := b.each(collection, extra, visit); err != nil {
			return nil, err
		}
		return out, nil
	}
	// An app that has not declared its route paged may list every name of
	// the calendar for a range, so its candidates are asked for whole, in
	// one call.
	list, err := b.objects(collection, nil, extra, true)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if _, err := visit(&list[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// dav_query_matches applies a calendar-query to one object, spending its
// time-range tests from budget, floating times and dates read in loc. They
// read a copy whose unknown zone names are resolved, since a time in a zone
// that cannot be loaded cannot be read.
func dav_query_matches(ctx context.Context, query *caldav.CalendarQuery, co *caldav.CalendarObject, budget *int, loc *time.Location) bool {
	allowance := min(ical_budget_object, *budget)
	given := allowance
	resolved := *co
	resolved.Data = ical_resolve(co.Data)
	tests := ical_query_for(ctx, resolved.Data, &allowance, loc)
	ranged := func(start, end time.Time, comp *ical.Component, prop *ical.Prop) bool {
		return tests.matches(comp, prop, start, end)
	}
	found, err := caldav.FilterRange(query, []caldav.CalendarObject{resolved}, ranged)
	*budget -= given - allowance
	return err == nil && len(found) == 1
}

// DecodeCalendar reads a PUT body for the library through ical_decode, which
// bounds its nesting and turns the decoder's panics into errors, so a body
// that does not parse is refused as the client's error.
func (b *dav_backend) DecodeCalendar(r io.Reader) (*ical.Calendar, error) {
	text, err := io.ReadAll(io.LimitReader(r, ical_text_maximum+1))
	if err != nil {
		return nil, err
	}
	return ical_decode(string(text))
}

func (b *dav_backend) PutCalendarObject(ctx context.Context, p string, cal *ical.Calendar, opts *caldav.PutCalendarObjectOptions) (*caldav.CalendarObject, error) {
	kind, collection, name, err := b.parse(p)
	if err != nil {
		return nil, err
	}
	if kind != dav_kind_object {
		return nil, webdav.NewHTTPError(http.StatusForbidden, errors.New("objects live in a collection"))
	}
	c, err := b.collection(collection)
	if err != nil {
		return nil, err
	}
	if c.readonly {
		return nil, dav_error("readonly")
	}
	match, absent, err := dav_conditions(opts.IfMatch, opts.IfNoneMatch)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := ical.NewEncoder(&buf).Encode(cal); err != nil {
		return nil, webdav.NewHTTPError(http.StatusBadRequest, err)
	}
	args := Map{
		"collection": collection,
		"name":       name,
		"ics":        buf.String(),
		"match":      match,
		"absent":     absent,
	}
	summary := ical_summary(cal)
	if summary == nil {
		return nil, webdav.NewHTTPError(http.StatusBadRequest, errors.New("the object's start cannot be read"))
	}
	for k, v := range summary {
		args[k] = v
	}
	etag, updated, err := b.put(args)
	if err != nil {
		return nil, err
	}
	return &caldav.CalendarObject{Path: b.object_path(collection, name), ETag: etag, ModTime: updated, Data: cal}, nil
}

// DeleteCalendarObject also removes a calendar: the library routes every
// DELETE here, where the address book side has its own DeleteAddressBook.
func (b *dav_backend) DeleteCalendarObject(ctx context.Context, p string) error {
	if kind, _, _, err := b.parse(p); err == nil && kind == dav_kind_collection {
		return b.delete_collection(p)
	}
	return b.delete_object(p)
}

// === Cards ===

// dav_properties_from_card turns a parsed card into the property list apps
// store: [{name, params, value, group?}, ...] in property-name order, every
// parameter a list of strings. Lists, not tuples, so Starlark sees the shape
// the JSON in its column has.
func dav_properties_from_card(card vcard.Card) []any {
	keys := make([]string, 0, len(card))
	for k := range card {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]any, 0, len(keys))
	for _, k := range keys {
		for _, f := range card[k] {
			if f == nil {
				continue
			}
			params := map[string]any{}
			for pk, pv := range f.Params {
				values := make([]any, len(pv))
				for i, v := range pv {
					values[i] = v
				}
				params[pk] = values
			}
			p := map[string]any{"name": k, "params": params, "value": f.Value}
			if f.Group != "" {
				p["group"] = f.Group
			}
			out = append(out, p)
		}
	}
	return out
}

// dav_card_from_properties is the inverse: a property list to the card the
// library encodes. A card without VERSION is served as 3.0, and a 3.0 card
// without N gets an empty one, since that version requires it and a card
// built from a friend's name alone has none.
func dav_card_from_properties(list any) (vcard.Card, error) {
	items, ok := list.([]any)
	if !ok {
		return nil, errors.New("card is not a list")
	}
	card := vcard.Card{}
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name := strings.ToUpper(strings.TrimSpace(dav_string(m["name"])))
		if name == "" {
			continue
		}
		f := &vcard.Field{Value: dav_string(m["value"]), Params: vcard.Params{}, Group: dav_string(m["group"])}
		if params, ok := m["params"].(map[string]any); ok {
			for k, v := range params {
				key := strings.ToUpper(k)
				switch x := v.(type) {
				case []any:
					for _, e := range x {
						f.Params[key] = append(f.Params[key], dav_string(e))
					}
				case string:
					f.Params[key] = append(f.Params[key], x)
				}
			}
		}
		card[name] = append(card[name], f)
	}
	if card.Get(vcard.FieldVersion) == nil {
		card.SetValue(vcard.FieldVersion, "3.0")
	}
	if card.Value(vcard.FieldVersion) == "3.0" && card.Get(vcard.FieldName) == nil {
		card.SetValue(vcard.FieldName, ";;;;")
	}
	return card, nil
}

// dav_card_text encodes a property list as vCard text, for mochi.vcard.format.
func dav_card_text(list any) (string, error) {
	card, err := dav_card_from_properties(list)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := vcard.NewEncoder(&buf).Encode(card); err != nil {
		return "", fmt.Errorf("vcard: %v", err)
	}
	return buf.String(), nil
}
