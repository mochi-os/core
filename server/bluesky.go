// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Bluesky client
//
// A linked Bluesky account on the AT Protocol. The account's identity is
// resolved from its handle to its DID and from the DID document to the server
// that hosts it. Asked over HTTPS by a domain the server serves, the account
// links by OAuth: Mochi publishes a client document and its keys at /oauth/ on
// each such domain, which the remote server fetches, pushes the authorisation
// request (PAR) signed as a confidential client, and holds the tokens bound to
// a key made for the session (DPoP), proving possession on every request and
// taking up the nonce the server demands. Asked anywhere else the account
// links by app password, with the session the server issues. Records go in
// and out through the repository interface (XRPC), and a session's tokens are
// renewed when the server says they have expired.

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

// bluesky_plc is the did:plc directory identities are read from. A variable
// so tests can point it at a server of their own.
var bluesky_plc = "https://plc.directory"

// bluesky_scope is what Mochi asks of an account: the whole of the account,
// as the protocol's transitional scope allows.
const bluesky_scope = "atproto transition:generic"

// bluesky_handle_re is the shape of a handle: labels with dots between.
var bluesky_handle_re = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+(:[0-9]+)?$`)

// bluesky_lookup reads the DNS TXT records of a name, for a handle's DID. A
// variable so tests need no DNS.
var bluesky_lookup = func(ctx context.Context, name string) ([]string, error) {
	return net.DefaultResolver.LookupTXT(ctx, name)
}

// A bluesky_identity is what the network says an account is: its DID, its
// handle and the server that hosts it.
type bluesky_identity struct {
	DID    string
	Handle string
	PDS    string
}

// bluesky_fetch reads a document for a user under the host policy, up to the
// profile document cap.
func bluesky_fetch(ctx context.Context, user *User, address string, accept string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Accept", accept)
	response, err := network_request(ctx, user, "", request, 5)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, err := read_limited(response.Body, resolve_document_maximum)
	return response.StatusCode, body, err
}

// bluesky_resolve finds an account from a handle or a DID.
func bluesky_resolve(ctx context.Context, user *User, identifier string) (*bluesky_identity, error) {
	identifier = strings.TrimPrefix(strings.TrimSpace(identifier), "@")
	did, known := identifier, ""
	// A DID stands as written: a did:web's path is case-sensitive and its port
	// an escaped colon in capitals (%3A). Only a handle is folded.
	if !strings.HasPrefix(identifier, "did:") {
		identifier = strings.ToLower(identifier)
		if !bluesky_handle_re.MatchString(identifier) {
			return nil, fmt.Errorf("invalid handle")
		}
		host := identifier
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if err := host_allowed(user, "", host); err != nil {
			return nil, err
		}
		var err error
		if did, err = resolve_handle(ctx, identifier); err != nil {
			return nil, err
		}
		known = identifier
	}
	if !resolve_did_re.MatchString(did) {
		return nil, fmt.Errorf("invalid identifier")
	}
	return bluesky_document(ctx, user, did, known)
}

// bluesky_document reads a DID document and takes the handle and the server
// from it. The handle is the document's where the claim stands
// (resolve_alias), known being one already resolved to the identity, and
// otherwise the identifier itself, which the account is then shown as.
func bluesky_document(ctx context.Context, user *User, did string, known string) (*bluesky_identity, error) {
	address := bluesky_plc + "/" + did
	if rest, ok := strings.CutPrefix(did, "did:web:"); ok {
		host := strings.ReplaceAll(strings.SplitN(rest, ":", 2)[0], "%3A", ":")
		address = network_scheme + host + "/.well-known/did.json"
	}
	status, body, err := bluesky_fetch(ctx, user, address, "application/did+ld+json, application/json")
	if err != nil {
		return nil, err
	}
	if status != 200 {
		return nil, fmt.Errorf("the identity %s could not be read: status %d", did, status)
	}
	var document struct {
		ID          string   `json:"id"`
		AlsoKnownAs []string `json:"alsoKnownAs"`
		Service     []struct {
			ID       string `json:"id"`
			Type     string `json:"type"`
			Endpoint string `json:"serviceEndpoint"`
		} `json:"service"`
	}
	if err := json.Unmarshal(body, &document); err != nil || document.ID != did {
		return nil, fmt.Errorf("the identity %s has no document", did)
	}
	identity := &bluesky_identity{DID: did, Handle: did}
	if handle := resolve_alias(ctx, did, document.AlsoKnownAs, known); handle != "" {
		identity.Handle = handle
	}
	for _, service := range document.Service {
		if service.ID == "#atproto_pds" && service.Type == "AtprotoPersonalDataServer" {
			identity.PDS = strings.TrimSuffix(service.Endpoint, "/")
		}
	}
	if u, err := url.Parse(identity.PDS); err != nil || identity.PDS == "" || u.Hostname() == "" {
		return nil, fmt.Errorf("the identity %s names no server", did)
	}
	return identity, nil
}

// bluesky_profile is what an account looks like, from its own server.
func bluesky_profile(ctx context.Context, l *linked) *linked_profile {
	did, handle := l.get("did"), l.get("handle")
	profile := &linked_profile{ID: did, Address: handle, Name: handle, URL: "https://bsky.app/profile/" + did, Server: l.get("server")}
	var record struct {
		Value struct {
			Name   string `json:"displayName"`
			Avatar struct {
				Ref struct {
					Link string `json:"$link"`
				} `json:"ref"`
			} `json:"avatar"`
		} `json:"value"`
	}
	status, _, err := bluesky_xrpc(ctx, l, "GET", "com.atproto.repo.getRecord", map[string]string{"repo": did, "collection": "app.bsky.actor.profile", "rkey": "self"}, nil, "", &record)
	if err == nil && status == 200 {
		if record.Value.Name != "" {
			profile.Name = record.Value.Name
		}
		if cid := record.Value.Avatar.Ref.Link; cid != "" {
			profile.Avatar = l.get("pds") + "/xrpc/com.atproto.sync.getBlob?did=" + url.QueryEscape(did) + "&cid=" + url.QueryEscape(cid)
		}
	}
	return profile
}

// === App password ===

// bluesky_link_password links an account by handle and app password: the
// session the server issues is kept with the password, so a session that has
// run out is made again without the user.
func bluesky_link_password(ctx context.Context, user *User, fields map[string]string) (*linked_profile, map[string]any, error) {
	identity, err := bluesky_resolve(ctx, user, fields["handle"])
	if err != nil {
		return nil, nil, err
	}
	l := bluesky_linked(user, identity)
	l.data["password"] = fields["password"]
	if err := bluesky_session(ctx, l); err != nil {
		return nil, nil, err
	}
	return bluesky_profile(ctx, l), l.data, nil
}

// bluesky_linked starts an account's data from its identity.
func bluesky_linked(user *User, identity *bluesky_identity) *linked {
	u, _ := url.Parse(identity.PDS)
	return &linked{user: user, kind: "bluesky", data: map[string]any{
		"did":    identity.DID,
		"handle": identity.Handle,
		"pds":    identity.PDS,
		"server": u.Hostname(),
	}}
}

// bluesky_refused is a sign-in the server did not accept: the app password
// wrong or revoked, or a session for another account.
var bluesky_refused = errors.New("the server did not accept the sign-in")

// bluesky_session signs in with the app password. The sign-in goes as a copy
// holding no session, so it goes without the account's token, is never
// renewed itself, and leaves the account's token as it was when it fails. A
// refusal answers bluesky_refused; any other failure may pass.
func bluesky_session(ctx context.Context, l *linked) error {
	var session struct {
		Access  string `json:"accessJwt"`
		Refresh string `json:"refreshJwt"`
		DID     string `json:"did"`
		Handle  string `json:"handle"`
	}
	plain := &linked{user: l.user, id: l.id, kind: l.kind, data: map[string]any{"pds": l.get("pds")}}
	status, body, err := bluesky_xrpc(ctx, plain, "POST", "com.atproto.server.createSession", nil, map[string]any{"identifier": l.get("did"), "password": l.get("password")}, "", &session)
	if err != nil {
		return err
	}
	if status == 400 || status == 401 {
		return fmt.Errorf("%w: %v", bluesky_refused, linked_failure(status, body))
	}
	if status < 200 || status > 299 || session.Access == "" || session.DID == "" {
		return fmt.Errorf("the sign-in failed: %v", linked_failure(status, body))
	}
	if session.DID != l.get("did") {
		return fmt.Errorf("%w: the session is for another account", bluesky_refused)
	}
	l.set("token", session.Access)
	l.set("refresh", session.Refresh)
	// A handle the server names afresh is taken as the identity's document
	// has it, where that claim stands, never as the server writes it.
	if session.Handle != "" && !strings.EqualFold(session.Handle, l.get("handle")) {
		if identity, err := bluesky_document(ctx, l.user, l.get("did"), ""); err == nil {
			l.set("handle", identity.Handle)
		}
	}
	return nil
}

// bluesky_refresh_session renews an app-password session, or signs in again
// when the server refuses the refresh or answers a session for another
// account. The account is signed out only by a
// refusal: a failure that may pass, of the refresh or the sign-in, is the
// request's own, and the next request renews again. What either brings is
// kept as bluesky_keep keeps it.
func bluesky_refresh_session(ctx context.Context, l *linked) error {
	var session struct {
		Access  string `json:"accessJwt"`
		Refresh string `json:"refreshJwt"`
		DID     string `json:"did"`
	}
	refresh := l.get("refresh")
	if refresh != "" {
		request, err := http.NewRequestWithContext(ctx, "POST", l.get("pds")+"/xrpc/com.atproto.server.refreshSession", nil)
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+refresh)
		request.Header.Set("Accept", "application/json")
		response, err := network_send(ctx, l.user, "", l.get("server")+"|"+l.id, request, 0)
		if err != nil {
			return err
		}
		body, _ := read_limited(response.Body, linked_body_maximum)
		response.Body.Close()
		renewed := response.StatusCode == 200 && json.Unmarshal(body, &session) == nil && session.Access != ""
		// A session for another account is not this one's: it is ended, and
		// the account signs in again as for a refusal, with the sign-in's own
		// check of the account it is for.
		if renewed && session.DID != "" && session.DID != l.get("did") {
			bluesky_discard(l, map[string]any{"token": session.Access, "refresh": session.Refresh})
		} else if renewed {
			return bluesky_keep(l, refresh, map[string]any{"token": session.Access, "refresh": session.Refresh, "error": nil})
		} else if status := response.StatusCode; status < 400 || status > 499 || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests {
			// A refresh the server refuses, by any answer of the 400s but a
			// timeout or a limit, goes on to the password, whose sign-in
			// judges the account more narrowly; any other failure may pass.
			return fmt.Errorf("the session refresh failed: %v", linked_failure(status, body))
		}
	}
	if l.get("password") == "" {
		return linked_signed_out
	}
	if err := bluesky_session(ctx, l); errors.Is(err, bluesky_refused) {
		return linked_signed_out
	} else if err != nil {
		return err
	}
	return bluesky_keep(l, refresh, map[string]any{"token": l.get("token"), "refresh": l.get("refresh"), "handle": l.get("handle"), "error": nil})
}

// bluesky_session_delete ends an app-password session on its hosting server,
// best effort (com.atproto.server.deleteSession), which takes the session's
// refresh token as its credential and no longer renews with it. The app
// password stays the user's to remove on the server. A session not deleted is
// noted for the operator.
func bluesky_session_delete(ctx context.Context, l *linked) {
	refresh := l.get("refresh")
	if refresh == "" {
		return
	}
	err := func() error {
		request, err := http.NewRequestWithContext(ctx, "POST", l.get("pds")+"/xrpc/com.atproto.server.deleteSession", nil)
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+refresh)
		request.Header.Set("Accept", "application/json")
		response, err := network_send(ctx, l.user, "", l.get("server")+"|"+l.id, request, 0)
		if err != nil {
			return err
		}
		body, _ := read_limited(response.Body, linked_body_maximum)
		response.Body.Close()
		if response.StatusCode < 200 || response.StatusCode > 299 {
			return linked_failure(response.StatusCode, body)
		}
		return nil
	}()
	if err != nil {
		info("Bluesky session for user %s on %s not deleted: %v", l.user.UID, l.get("pds"), err)
	}
}

// === OAuth ===

// bluesky_client_base is where the client document a request's ceremony names
// is published, which the remote server fetches: the public URL the owner set
// for OAuth where the request came by its host (server_public_setting), else
// https on the domain the request came by, where it came over HTTPS by a
// domain the server serves by a row of its own (domain_hosted). Empty for any
// other request - one by a name a wildcard row matches included, each of
// which would otherwise have a client key made and kept for it
// (bluesky_client_key) - and, with no request, the public URL the owner set
// or nothing, where an account is linked by app password instead. No domain
// is the server's own: each serves the document naming itself.
func bluesky_client_base(c *gin.Context) string {
	if c == nil || c.Request == nil {
		return server_public_setting("")
	}
	host := c.Request.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = domain_normalise(host)
	if base := server_public_setting(host); base != "" {
		return base
	}
	if host != "" && c.Request.TLS != nil && domain_hosted(host) {
		return "https://" + host
	}
	return ""
}

// bluesky_offered says whether linking and signing in with a Bluesky account
// is by OAuth for a request (bluesky_client_base); with no request, whether it
// is anywhere: on the public URL the owner set, or on a domain the server
// serves while it serves HTTPS.
func bluesky_offered(c *gin.Context) bool {
	if c != nil {
		return bluesky_client_base(c) != ""
	}
	if bluesky_client_base(nil) != "" {
		return true
	}
	if !web_https {
		return false
	}
	for _, d := range domain_list() {
		if d.Verified == 1 && !strings.HasPrefix(d.Domain, "*.") {
			return true
		}
	}
	return false
}

// bluesky_client_id is the client's id on a base: the URL of its document.
func bluesky_client_id(base string) string {
	return base + "/oauth/client-metadata.json"
}

// bluesky_client_redirect is where the remote server sends the browser back,
// on a base.
func bluesky_client_redirect(base string) string {
	return base + "/_/auth/oauth/bluesky/callback"
}

// bluesky_client_of is the client id an OAuth session was granted to, which
// its renewal and its end must name: the one kept with it, else, for a session
// from before each kept its own, the one on the public URL the owner set.
func bluesky_client_of(l *linked) string {
	if client := l.get("client"); client != "" {
		return client
	}
	if base := bluesky_client_base(nil); base != "" {
		return bluesky_client_id(base)
	}
	return ""
}

// bluesky_client_key is the server's P-256 key as a confidential client on
// the host of client, a client id or the base it is on, made once for each
// host and kept in networks.db: each domain publishes its own
// (/oauth/jwks.json), so no two domains' keys show they share a server. A
// session is renewed and ended with the key of the host its client id names.
func bluesky_client_key(client string) (*ecdsa.PrivateKey, error) {
	address, err := url.Parse(client)
	if err != nil || address.Hostname() == "" {
		return nil, fmt.Errorf("no client host")
	}
	private := networks_key("bluesky-client "+strings.ToLower(address.Hostname()), key_p256)
	if private == "" {
		return nil, fmt.Errorf("no client key")
	}
	return key_p256_private(private)
}

// bluesky_jwk writes a P-256 public key as a JWK.
func bluesky_jwk(public *ecdsa.PublicKey) map[string]any {
	x := public.X.FillBytes(make([]byte, 32))
	y := public.Y.FillBytes(make([]byte, 32))
	return map[string]any{
		"kty": "EC",
		"crv": "P-256",
		"x":   base64.RawURLEncoding.EncodeToString(x),
		"y":   base64.RawURLEncoding.EncodeToString(y),
	}
}

// bluesky_kid names a key by a hash of its public point.
func bluesky_kid(public *ecdsa.PublicKey) string {
	sum := sha256.Sum256(append(public.X.FillBytes(make([]byte, 32)), public.Y.FillBytes(make([]byte, 32))...))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// bluesky_client_engine serves the client document and the keys the remote
// server fetches: at /oauth/client-metadata.json and /oauth/jwks.json, on each
// domain the server serves over HTTPS, naming that domain
// (bluesky_client_base).
func bluesky_client_engine() *engine {
	return &engine{
		name:     "bluesky-client",
		prefixes: []string{"/oauth/client-metadata.json", "/oauth/jwks.json"},
		handler: func(c *gin.Context) bool {
			base := bluesky_client_base(c)
			if base == "" {
				respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
				return true
			}
			key, err := bluesky_client_key(base)
			if err != nil {
				respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
				return true
			}
			jwk := bluesky_jwk(&key.PublicKey)
			jwk["kid"] = bluesky_kid(&key.PublicKey)
			jwk["use"] = "sig"
			jwk["alg"] = "ES256"
			if strings.HasSuffix(c.Request.URL.Path, "/jwks.json") {
				c.JSON(http.StatusOK, map[string]any{"keys": []any{jwk}})
				return true
			}
			c.JSON(http.StatusOK, map[string]any{
				"client_id":                       bluesky_client_id(base),
				"client_name":                     "Mochi",
				"client_uri":                      base,
				"redirect_uris":                   []string{bluesky_client_redirect(base)},
				"grant_types":                     []string{"authorization_code", "refresh_token"},
				"response_types":                  []string{"code"},
				"scope":                           bluesky_scope,
				"application_type":                "web",
				"token_endpoint_auth_method":      "private_key_jwt",
				"token_endpoint_auth_signing_alg": "ES256",
				"dpop_bound_access_tokens":        true,
				"jwks_uri":                        base + "/oauth/jwks.json",
			})
			return true
		},
	}
}

// A bluesky_server is an authorization server's metadata, cached by issuer.
type bluesky_server struct {
	Issuer  string `json:"issuer"`
	Push    string `json:"pushed_authorization_request_endpoint"`
	Consent string `json:"authorization_endpoint"`
	Token   string `json:"token_endpoint"`
	Revoke  string `json:"revocation_endpoint"`
	expires time.Time
}

// The authorization servers' documents by issuer, kept an hour, and the DPoP
// nonce each host last demanded, kept bluesky_nonce_time: both are filled from
// addresses a handle's owner chooses, and a sign-in needs no account here, so
// each is bounded by count as the resolve cache is, and each entry in size
// (bluesky_endpoint, bluesky_nonce_maximum). The entries past their time go
// on every insert, and if the map is still full the whole map does, which
// costs a fetch or a demanded nonce again and nothing else.
const bluesky_nonce_time = 10 * time.Minute

// bluesky_nonce_maximum bounds a DPoP nonce kept: servers send tens of
// characters, and the header could otherwise be as long as the transport
// takes one.
const bluesky_nonce_maximum = 512

type bluesky_nonce_entry struct {
	nonce   string
	expires time.Time
}

var bluesky_servers = map[string]*bluesky_server{}
var bluesky_nonces = map[string]bluesky_nonce_entry{}
var bluesky_lock sync.Mutex

// bluesky_authorization finds the authorization server of a hosting server:
// the protected resource document names it, and its own document names its
// endpoints. Cached for an hour.
func bluesky_authorization(ctx context.Context, user *User, pds string) (*bluesky_server, error) {
	var resource struct {
		Servers []string `json:"authorization_servers"`
	}
	status, body, err := bluesky_fetch(ctx, user, pds+"/.well-known/oauth-protected-resource", "application/json")
	if err != nil {
		return nil, err
	}
	if status != 200 || json.Unmarshal(body, &resource) != nil || len(resource.Servers) == 0 {
		return nil, fmt.Errorf("%s names no authorization server", pds)
	}
	issuer := strings.TrimSuffix(resource.Servers[0], "/")
	if !bluesky_endpoint(issuer) {
		return nil, fmt.Errorf("%s names no usable authorization server", pds)
	}
	bluesky_lock.Lock()
	cached := bluesky_servers[issuer]
	bluesky_lock.Unlock()
	if cached != nil && time.Now().Before(cached.expires) {
		return cached, nil
	}
	status, body, err = bluesky_fetch(ctx, user, issuer+"/.well-known/oauth-authorization-server", "application/json")
	if err != nil {
		return nil, err
	}
	var server bluesky_server
	if status != 200 || json.Unmarshal(body, &server) != nil || strings.TrimSuffix(server.Issuer, "/") != issuer || !bluesky_endpoint(server.Push) || !bluesky_endpoint(server.Consent) || !bluesky_endpoint(server.Token) || (server.Revoke != "" && !bluesky_endpoint(server.Revoke)) {
		return nil, fmt.Errorf("%s has no usable authorization server document", issuer)
	}
	server.Issuer = issuer
	server.expires = time.Now().Add(time.Hour)
	bluesky_lock.Lock()
	now := time.Now()
	for key, held := range bluesky_servers {
		if !now.Before(held.expires) {
			delete(bluesky_servers, key)
		}
	}
	if _, held := bluesky_servers[issuer]; !held && len(bluesky_servers) >= resolve_cache_maximum {
		bluesky_servers = map[string]*bluesky_server{}
	}
	bluesky_servers[issuer] = &server
	bluesky_lock.Unlock()
	return &server, nil
}

// bluesky_endpoint_maximum bounds an address an authorization server's
// document names, which is kept with it for an hour.
const bluesky_endpoint_maximum = 2048

// bluesky_endpoint says whether an address an authorization server's
// documents name may be kept: an https URL (or http where private addresses
// are allowed, as in development) of at most bluesky_endpoint_maximum bytes.
func bluesky_endpoint(address string) bool {
	if address == "" || len(address) > bluesky_endpoint_maximum {
		return false
	}
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		return false
	}
	return u.Scheme == "https" || (url_allow_private && u.Scheme == "http")
}

// bluesky_nonce_set keeps the nonce a server demanded for its DPoP proofs.
// One longer than bluesky_nonce_maximum is not kept, so a proof goes without
// it and the server, demanding it still, fails the request. The entries past
// their time go on every insert, so a host that never asks again holds none.
func bluesky_nonce_set(host string, nonce string) {
	if len(nonce) > bluesky_nonce_maximum {
		return
	}
	bluesky_lock.Lock()
	defer bluesky_lock.Unlock()
	now := time.Now()
	for key, entry := range bluesky_nonces {
		if !now.Before(entry.expires) {
			delete(bluesky_nonces, key)
		}
	}
	if _, held := bluesky_nonces[host]; !held && len(bluesky_nonces) >= resolve_cache_maximum {
		bluesky_nonces = map[string]bluesky_nonce_entry{}
	}
	bluesky_nonces[host] = bluesky_nonce_entry{nonce: nonce, expires: now.Add(bluesky_nonce_time)}
}

// bluesky_nonce reads the nonce a server last demanded, within
// bluesky_nonce_time.
func bluesky_nonce(host string) string {
	bluesky_lock.Lock()
	defer bluesky_lock.Unlock()
	entry, held := bluesky_nonces[host]
	if !held {
		return ""
	}
	if !time.Now().Before(entry.expires) {
		delete(bluesky_nonces, host)
		return ""
	}
	return entry.nonce
}

// bluesky_wants_nonce reports whether an answer asks for a fresh DPoP nonce,
// which the header beside it carries.
func bluesky_wants_nonce(response *http.Response, body []byte) bool {
	if response.StatusCode != 400 && response.StatusCode != 401 {
		return false
	}
	if strings.Contains(response.Header.Get("WWW-Authenticate"), "use_dpop_nonce") {
		return true
	}
	var answer struct {
		Error string `json:"error"`
	}
	return json.Unmarshal(body, &answer) == nil && answer.Error == "use_dpop_nonce"
}

// bluesky_proof makes a DPoP proof for a request: a JWT signed with the
// session's key, naming the method and the URL, the server's nonce where one
// is known, and the hash of the access token when one is sent.
func bluesky_proof(key *ecdsa.PrivateKey, method string, address string, token string) (string, error) {
	u, err := url.Parse(address)
	if err != nil {
		return "", err
	}
	u.RawQuery, u.Fragment = "", ""
	claims := jwt.MapClaims{
		"jti": random_alphanumeric(24),
		"htm": method,
		"htu": u.String(),
		"iat": time.Now().Unix(),
	}
	if nonce := bluesky_nonce(u.Host); nonce != "" {
		claims["nonce"] = nonce
	}
	if token != "" {
		sum := sha256.Sum256([]byte(token))
		claims["ath"] = base64.RawURLEncoding.EncodeToString(sum[:])
	}
	proof := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
	proof.Header["typ"] = "dpop+jwt"
	proof.Header["jwk"] = bluesky_jwk(&key.PublicKey)
	return proof.SignedString(key)
}

// bluesky_assertion makes the client assertion a confidential client sends
// to the authorization server, as the client id given: a JWT signed with the
// client key of the id's host.
func bluesky_assertion(issuer string, client string) (string, error) {
	key, err := bluesky_client_key(client)
	if err != nil {
		return "", err
	}
	assertion := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": client,
		"sub": client,
		"aud": issuer,
		"jti": random_alphanumeric(24),
		"iat": time.Now().Unix(),
		"exp": time.Now().Add(5 * time.Minute).Unix(),
	})
	assertion.Header["kid"] = bluesky_kid(&key.PublicKey)
	return assertion.SignedString(key)
}

// bluesky_session_key reads a session's DPoP key from its PEM.
func bluesky_session_key(text string) (*ecdsa.PrivateKey, error) {
	if text == "" {
		return nil, fmt.Errorf("the session has no key")
	}
	return key_p256_private(text)
}

// bluesky_post_signed sends a form to the authorization server as the client
// id given, with the client assertion and a DPoP proof, taking up a demanded
// nonce once, and decodes the answer.
func bluesky_post_signed(ctx context.Context, user *User, limiter string, server *bluesky_server, endpoint string, client string, key *ecdsa.PrivateKey, values url.Values, into any) (int, []byte, error) {
	if client == "" {
		return 0, nil, fmt.Errorf("no client id for the session")
	}
	for attempt := 0; attempt < 2; attempt++ {
		assertion, err := bluesky_assertion(server.Issuer, client)
		if err != nil {
			return 0, nil, err
		}
		values.Set("client_id", client)
		values.Set("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
		values.Set("client_assertion", assertion)
		proof, err := bluesky_proof(key, "POST", endpoint, "")
		if err != nil {
			return 0, nil, err
		}
		request, err := http.NewRequestWithContext(ctx, "POST", endpoint, strings.NewReader(values.Encode()))
		if err != nil {
			return 0, nil, err
		}
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.Header.Set("Accept", "application/json")
		request.Header.Set("DPoP", proof)
		response, err := network_send(ctx, user, "", limiter, request, 0)
		if err != nil {
			return 0, nil, err
		}
		body, err := read_limited(response.Body, linked_body_maximum)
		response.Body.Close()
		if err != nil {
			return 0, nil, err
		}
		if nonce := response.Header.Get("DPoP-Nonce"); nonce != "" {
			bluesky_nonce_set(request.URL.Host, nonce)
			if attempt == 0 && bluesky_wants_nonce(response, body) {
				continue
			}
		}
		if into != nil && response.StatusCode >= 200 && response.StatusCode <= 299 {
			if err := json.Unmarshal(body, into); err != nil {
				return response.StatusCode, body, fmt.Errorf("the server's answer is not JSON")
			}
		}
		return response.StatusCode, body, nil
	}
	return 0, nil, fmt.Errorf("the server kept demanding a nonce")
}

// bluesky_prepare readies a link ceremony by OAuth, as the client whose
// document is on base (bluesky_client_base), which the ceremony keeps for its
// callback: the account is resolved, its authorization server found, a key
// made for the session, and the authorisation request pushed; the consent URL
// names what was pushed.
func bluesky_prepare(ctx context.Context, user *User, st *oauth_state, handle string, base string) error {
	if base == "" {
		return fmt.Errorf("linking by OAuth needs a domain the server serves over HTTPS")
	}
	st.Client = bluesky_client_id(base)
	identity, err := bluesky_resolve(ctx, user, handle)
	if err != nil {
		return err
	}
	server, err := bluesky_authorization(ctx, user, identity.PDS)
	if err != nil {
		return err
	}
	_, private, err := key_generate(key_p256)
	if err != nil {
		return &linked_fault{err}
	}
	key, err := key_p256_private(private)
	if err != nil {
		return &linked_fault{err}
	}
	st.Redirect = bluesky_client_redirect(base)
	var pushed struct {
		Request string `json:"request_uri"`
	}
	status, body, err := bluesky_post_signed(ctx, user, strings.ToLower(identifier_host(server.Push))+"|link", server, server.Push, st.Client, key, url.Values{
		"response_type":         {"code"},
		"redirect_uri":          {st.Redirect},
		"scope":                 {bluesky_scope},
		"state":                 {st.State},
		"code_challenge":        {oauth_challenge(st.Verifier)},
		"code_challenge_method": {"S256"},
		"login_hint":            {identity.Handle},
	}, &pushed)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 || pushed.Request == "" {
		return fmt.Errorf("the authorization server refused the request: %v", linked_failure(status, body))
	}
	st.Server = identity.PDS
	st.Identifier = identity.DID
	st.Issuer = server.Issuer
	st.Key = private
	st.Consent = server.Consent + "?" + url.Values{"client_id": {st.Client}, "request_uri": {pushed.Request}}.Encode()
	return nil
}

// bluesky_callback completes a link by OAuth: the issuer must be the one the
// request went to, the code is exchanged with the session's key, and the
// tokens must be for the account resolved.
func bluesky_callback(ctx context.Context, user *User, st *oauth_state, code string, issuer string) (*linked_profile, map[string]any, error) {
	if strings.TrimSuffix(issuer, "/") != st.Issuer {
		return nil, nil, fmt.Errorf("the callback names another issuer")
	}
	server, err := bluesky_authorization(ctx, user, st.Server)
	if err != nil {
		return nil, nil, err
	}
	key, err := bluesky_session_key(st.Key)
	if err != nil {
		return nil, nil, err
	}
	var token struct {
		Access  string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Type    string `json:"token_type"`
		Subject string `json:"sub"`
		Expires int64  `json:"expires_in"`
		Scope   string `json:"scope"`
	}
	status, body, err := bluesky_post_signed(ctx, user, strings.ToLower(identifier_host(server.Token))+"|link", server, server.Token, st.Client, key, url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {st.Redirect},
		"code_verifier": {st.Verifier},
	}, &token)
	if err != nil {
		return nil, nil, err
	}
	if status < 200 || status > 299 || token.Access == "" {
		return nil, nil, fmt.Errorf("the token exchange failed: %v", linked_failure(status, body))
	}
	if token.Subject != st.Identifier || !strings.EqualFold(token.Type, "DPoP") {
		return nil, nil, fmt.Errorf("the tokens are not for the account resolved")
	}
	identity, err := bluesky_document(ctx, user, st.Identifier, "")
	if err != nil {
		return nil, nil, err
	}
	l := bluesky_linked(user, identity)
	l.data["oauth"] = true
	l.data["issuer"] = server.Issuer
	l.data["client"] = st.Client
	l.data["key"] = st.Key
	l.data["token"] = token.Access
	l.data["refresh"] = token.Refresh
	l.data["expires"] = now() + token.Expires
	l.data["scopes"] = strings.Fields(token.Scope)
	return bluesky_profile(ctx, l), l.data, nil
}

// bluesky_renew_oauth renews the tokens with the refresh token. A session
// whose client id is not known - one from before each kept its own, on a
// server with no public URL set for OAuth (bluesky_client_of) - cannot be
// renewed, and asks its user to link the account again. The server refuses
// the refresh token only with invalid_grant; any other failure may pass. Its
// answer is judged as a password sign-in's is (bluesky_session): tokens for
// another account are a refusal, which signs the account out, and an answer
// that names no account, or holds no token, may pass. What it brings is kept
// as bluesky_keep keeps it.
func bluesky_renew_oauth(ctx context.Context, l *linked) error {
	refresh := l.get("refresh")
	if refresh == "" || bluesky_client_of(l) == "" {
		return linked_signed_out
	}
	server, err := bluesky_authorization(ctx, l.user, l.get("pds"))
	if err != nil {
		return err
	}
	// The refresh token goes only to the server that granted it: the data
	// server's metadata may name another one now.
	if issuer := l.get("issuer"); issuer == "" || server.Issuer != issuer {
		return fmt.Errorf("%w: its data server now names %q, not the authorization server %q that granted it", linked_signed_out, server.Issuer, issuer)
	}
	key, err := bluesky_session_key(l.get("key"))
	if err != nil {
		return linked_signed_out
	}
	var token struct {
		Access  string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Subject string `json:"sub"`
		Expires int64  `json:"expires_in"`
	}
	status, body, err := bluesky_post_signed(ctx, l.user, l.get("server")+"|"+l.id, server, server.Token, bluesky_client_of(l), key, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refresh},
	}, &token)
	if err != nil {
		return err
	}
	// Only invalid_grant refuses the refresh token (RFC 6749 5.2). A proof,
	// client assertion or request the server will not take is this server's
	// to put right, as its clock or its client's keys, and linking again
	// would meet it too: it may pass.
	var refusal struct {
		Error string `json:"error"`
	}
	if (status == 400 || status == 401) && json.Unmarshal(body, &refusal) == nil && refusal.Error == "invalid_grant" {
		return fmt.Errorf("%w: %v", linked_signed_out, linked_failure(status, body))
	}
	if status < 200 || status > 299 {
		return fmt.Errorf("the token refresh failed: %v", linked_failure(status, body))
	}
	// An answer that is not kept has the tokens it brought ended, which
	// nothing would use, either alone where it brought one, but never a token
	// the account holds, which a server answering the same one again would
	// leave it. Where it replaced the refresh token, the one held is spent
	// and the account cannot renew again: a refusal. Otherwise the next
	// renewal may be answered better.
	reject := func(why string, refused bool) error {
		brought := map[string]any{"token": "", "refresh": ""}
		if token.Access != "" && token.Access != l.get("token") {
			brought["token"] = token.Access
		}
		replaced := token.Refresh != "" && token.Refresh != refresh
		if replaced {
			brought["refresh"] = token.Refresh
		}
		if brought["token"] != "" || replaced {
			bluesky_discard(l, brought)
		}
		if refused || replaced {
			return fmt.Errorf("%w: %s", linked_signed_out, why)
		}
		return errors.New(why)
	}
	if token.Access == "" {
		return reject("the token refresh answered no token", false)
	}
	if token.Subject == "" {
		return reject("the token refresh named no account", false)
	}
	if token.Subject != l.get("did") {
		return reject("the token refresh answered tokens for another account", true)
	}
	return bluesky_keep(l, refresh, map[string]any{"token": token.Access, "refresh": token.Refresh, "expires": now() + token.Expires, "error": nil})
}

// bluesky_forget ends the account's session on its server when the account is
// unlinked, or linked again with another (linked_supersede), best effort: an
// OAuth session is revoked at its authorization server, where that names a
// way to, and an app-password session is deleted on its hosting server. An
// OAuth session's refresh token is revoked first, then its access token,
// either alone where only one is held:
// every server revokes a refresh token it is given (RFC 7009 2.1), which ends
// the session's renewal, while one given only the access token may leave the
// refresh token standing. A session not ended is noted for the operator.
func bluesky_forget(ctx context.Context, l *linked) {
	if l.data["oauth"] != true {
		bluesky_session_delete(ctx, l)
		return
	}
	if l.get("token") == "" && l.get("refresh") == "" {
		return
	}
	failed := func(err error) {
		info("Bluesky session for user %s on %s not revoked: %v", l.user.UID, l.get("pds"), err)
	}
	if bluesky_client_of(l) == "" {
		failed(fmt.Errorf("no client id is held to revoke it as"))
		return
	}
	server, err := bluesky_authorization(ctx, l.user, l.get("pds"))
	if err != nil {
		failed(err)
		return
	}
	// The tokens go only to the server that granted them: the data server's
	// metadata may name another one now.
	if issuer := l.get("issuer"); issuer == "" || server.Issuer != issuer {
		failed(fmt.Errorf("its data server now names %q, not the authorization server %q that granted it", server.Issuer, issuer))
		return
	}
	if server.Revoke == "" {
		failed(fmt.Errorf("its authorization server names no revocation endpoint"))
		return
	}
	key, err := bluesky_session_key(l.get("key"))
	if err != nil {
		failed(err)
		return
	}
	revoke := func(values url.Values) {
		status, body, err := bluesky_post_signed(ctx, l.user, l.get("server")+"|"+l.id, server, server.Revoke, bluesky_client_of(l), key, values, nil)
		if err == nil && (status < 200 || status > 299) {
			err = linked_failure(status, body)
		}
		if err != nil {
			failed(err)
		}
	}
	if refresh := l.get("refresh"); refresh != "" {
		revoke(url.Values{"token": {refresh}, "token_type_hint": {"refresh_token"}})
	}
	if token := l.get("token"); token != "" {
		revoke(url.Values{"token": {token}})
	}
}

// === Requests ===

// bluesky_home reports whether an address is on the account's data server,
// its port included, where every request of the account goes (bluesky_xrpc).
func bluesky_home(l *linked, address *url.URL) bool {
	pds, err := url.Parse(l.get("pds"))
	return err == nil && pds.Host != "" && strings.EqualFold(address.Host, pds.Host)
}

// bluesky_authorize adds the session's credential to a request to the
// account's data server: the DPoP token with its proof for an OAuth session,
// the bearer for an app-password one.
func bluesky_authorize(l *linked, request *http.Request, body []byte) error {
	// No token yet, as at the sign-in, or a request to anywhere but the
	// account's data server: the request goes plain. A copy that took up the
	// session of a link made since may be sending again a request its old
	// server was asked, and that server learns nothing of the new session.
	token := l.get("token")
	if token == "" || !bluesky_home(l, request.URL) {
		return nil
	}
	if l.data["oauth"] != true {
		request.Header.Set("Authorization", "Bearer "+token)
		return nil
	}
	key, err := bluesky_session_key(l.get("key"))
	if err != nil {
		return linked_signed_out
	}
	proof, err := bluesky_proof(key, request.Method, request.URL.String(), token)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "DPoP "+token)
	request.Header.Set("DPoP", proof)
	return nil
}

// bluesky_expired reports whether an answer says the session's token is no
// longer good, as a data server says it: an app-password session's by a 400
// ExpiredToken, or InvalidToken for one it cannot verify; an OAuth session's
// by a 401 invalid_token, which covers both. Its other 401s - no token, a
// proof it will not take, the account deactivated or taken down - no renewal
// mends.
func bluesky_expired(status int, body []byte) bool {
	var answer struct {
		Error string `json:"error"`
	}
	if (status != 400 && status != 401) || json.Unmarshal(body, &answer) != nil {
		return false
	}
	switch answer.Error {
	case "ExpiredToken":
		return true
	case "InvalidToken":
		return status == 400
	case "invalid_token":
		return status == 401
	}
	return false
}

// === Renewal ===
//
// An account's copies in memory, each app call's and each read of its row,
// renew its session one at a time (linked_hold), each reading the row first.
// A copy whose refused token the row no longer holds, another copy having
// renewed it or the account linked again, takes up the session the row holds
// instead of renewing its own. A refresh token is spent once: on a server
// that keeps no grace for one used twice, a second refresh would be refused
// and spend a password sign-in against the server's limit, writing its
// session over the one just renewed, which would be left standing. What a
// renewal brings is written only where the row still holds the refresh token
// spent (bluesky_keep). A copy lives for one call, with no session held
// (linked_held), so a session it takes up was renewed or linked since it read
// the row, and has not run out: a request renews once, where a Matrix
// account's long-lived copies renew twice (request).

// bluesky_renew renews whichever session the account has, or takes up the
// one its row holds where that is not the session of the access token the
// refused request went with (sent). A session taken up is taken whole, with
// the server it goes to and the authorization server that granted it: a
// link since may name others, and the old ones are given nothing of it
// (bluesky_authorize). A refusal is kept on the account before the slot is
// let go, so a copy waiting behind the renewal refused reads it rather than
// spending a refresh token and a sign-in the server has just refused; a
// refusal kept before the copy read the row is tried again, as the server
// may take the session now.
func bluesky_renew(ctx context.Context, l *linked, sent string) error {
	release, err := linked_hold(ctx, l)
	if err != nil {
		return err
	}
	defer release()
	// From here the renewal runs to its end whatever becomes of the request
	// that asked for it: a refresh the server has answered has spent the
	// token held, and a deadline that cut it short would leave the account
	// holding that spent token and the new one nowhere.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), linked_timeout)
	defer cancel()
	stored, err := linked_stored(l)
	if err != nil {
		return err
	}
	held, _ := stored["token"].(string)
	if held != "" && held != sent {
		bluesky_takeup(l, stored)
		return nil
	}
	if marked, _ := stored["error"].(string); marked != "" && marked != l.get("error") {
		l.take(map[string]any{"error": marked})
		return bluesky_marked(marked)
	}
	spent, _ := stored["refresh"].(string)
	bluesky_adopt(l, stored)
	if l.value("oauth") == true {
		err = bluesky_renew_oauth(ctx, l)
	} else {
		err = bluesky_refresh_session(ctx, l)
	}
	if !errors.Is(err, linked_signed_out) {
		return err
	}
	// A link made while the renewal was under way, which may have ended the
	// session the server then refused, holds another session: that is taken
	// up instead, and the account is not marked.
	if again, failure := linked_stored(l); failure == nil {
		if token, _ := again["token"].(string); token != "" && token != held {
			bluesky_takeup(l, again)
			return nil
		}
	}
	l.refused(held, spent, err)
	return err
}

// bluesky_marked is the refusal kept on an account, as an error that is
// linked_signed_out, saying what the server refused.
func bluesky_marked(marked string) error {
	reason := strings.TrimPrefix(strings.TrimPrefix(marked, linked_signed_out.Error()), ": ")
	if reason == "" {
		return linked_signed_out
	}
	return fmt.Errorf("%w: %s", linked_signed_out, reason)
}

// bluesky_takeup takes the account's row into the copy whole, the session
// with the servers it goes to, but for the row's generation: a copy read
// before the account was linked again keeps its own, so it still writes
// nothing over the new link (save).
func bluesky_takeup(l *linked, stored map[string]any) {
	data := maps.Clone(stored)
	if generation := l.get("generation"); generation != "" {
		data["generation"] = generation
	} else {
		delete(data, "generation")
	}
	l.replace(data)
}

// bluesky_adopt takes into the copy the session the account's row holds: its
// tokens and when the access token runs out, whether it is an OAuth session
// and the key its tokens are bound to, and whether the server refused it.
func bluesky_adopt(l *linked, stored map[string]any) {
	l.take(map[string]any{"token": stored["token"], "refresh": stored["refresh"], "expires": stored["expires"], "oauth": stored["oauth"], "key": stored["key"], "error": stored["error"]})
}

// bluesky_keep writes to the account's row what a renewal brought, only
// where the row still holds the refresh token spent, and takes it into the
// copy. A row holding another by now, the account linked again meanwhile,
// keeps it, and the copy takes up the row whole instead, the session the
// renewal brought being ended (bluesky_discard). Where the write fails, the
// copy holds what the renewal brought for the rest of its call, though not
// as changed: a later save writes without the refresh token's check, and
// would write it over a session another copy renewed since. The row keeps
// the token spent. A refresh token the server's answer left out is the one
// spent, still good, and stays.
func bluesky_keep(l *linked, spent string, changes map[string]any) error {
	if changes["refresh"] == "" {
		delete(changes, "refresh")
	}
	kept, err := db_user_brief(l.user, "user").account_data_swap(l.id, "refresh", spent, changes)
	if err != nil {
		warn("Linked bluesky account %s: keeping its renewed session failed: %v", l.id, err)
		l.take(changes)
		return nil
	}
	if !kept {
		bluesky_discard(l, changes)
		stored, err := linked_stored(l)
		if err != nil {
			return err
		}
		bluesky_takeup(l, stored)
		return nil
	}
	l.take(changes)
	return nil
}

// bluesky_discard ends on its server the session a renewal brought that the
// account's row did not keep, linked again or removed meanwhile: nothing
// else holds it, so it would stand unused until it ran out. It is ended as a
// session a link replaces is (linked_supersede), from a copy holding it
// under no account id, on a goroutine of its own, within ten seconds.
func bluesky_discard(l *linked, changes map[string]any) {
	l.lock.Lock()
	data := maps.Clone(l.data)
	l.lock.Unlock()
	if data == nil {
		data = map[string]any{}
	}
	for key, value := range changes {
		if value == nil || value == "" {
			delete(data, key)
		} else {
			data[key] = value
		}
	}
	ended := &linked{user: l.user, kind: l.kind, data: data}
	linked_endings.Add(1)
	go guard("bluesky discard", nil, func() {
		defer linked_endings.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		bluesky_forget(ctx, ended)
	})
}

// bluesky_xrpc sends one XRPC request to the account's server: a query by
// GET with its parameters, a procedure by POST with a JSON body, or raw bytes
// of the content type given.
func bluesky_xrpc(ctx context.Context, l *linked, method string, nsid string, query map[string]string, body any, content string, into any) (int, []byte, error) {
	address := l.get("pds") + "/xrpc/" + nsid
	if len(query) > 0 {
		values := url.Values{}
		for key, value := range query {
			values.Set(key, value)
		}
		address += "?" + values.Encode()
	}
	headers := map[string]string{}
	var encoded []byte
	switch value := body.(type) {
	case nil:
	case []byte:
		encoded = value
		headers["Content-Type"] = content
	default:
		encoded = []byte(json_encode(body))
		headers["Content-Type"] = "application/json"
	}
	status, data, _, err := l.request(ctx, method, address, headers, encoded)
	if err != nil {
		return status, data, err
	}
	if into != nil && status >= 200 && status <= 299 && len(data) > 0 {
		if err := json.Unmarshal(data, into); err != nil {
			return status, data, fmt.Errorf("the server's answer is not JSON")
		}
	}
	return status, data, nil
}

// bluesky_verify checks the session with the server.
func bluesky_verify(ctx context.Context, l *linked) error {
	var session struct {
		DID string `json:"did"`
	}
	status, body, err := bluesky_xrpc(ctx, l, "GET", "com.atproto.server.getSession", nil, nil, "", &session)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 || session.DID != l.get("did") {
		return linked_failure(status, body)
	}
	return nil
}

// bluesky_uri reads an at:// record URI into its parts.
func bluesky_uri(id string) (string, string, string, error) {
	rest, ok := strings.CutPrefix(id, "at://")
	parts := strings.Split(rest, "/")
	if !ok || len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("invalid record uri %q", id)
	}
	return parts[0], parts[1], parts[2], nil
}

// bluesky_result shapes a record's answer for an app: the URI as its id, the
// page on Bluesky for a post, and the answer.
func bluesky_result(answer map[string]any, did string) map[string]any {
	uri, _ := answer["uri"].(string)
	page := ""
	if _, collection, rkey, err := bluesky_uri(uri); err == nil && collection == "app.bsky.feed.post" {
		page = "https://bsky.app/profile/" + did + "/post/" + rkey
	}
	return map[string]any{"id": uri, "url": page, "data": answer}
}

// bluesky_create writes a record: the object is the record, with $type naming
// its collection (app.bsky.feed.post when absent) and createdAt filled in.
func bluesky_create(ctx context.Context, l *linked, object map[string]any) (map[string]any, error) {
	collection, _ := object["$type"].(string)
	if collection == "" {
		collection = "app.bsky.feed.post"
		object["$type"] = collection
	}
	if _, set := object["createdAt"]; !set {
		object["createdAt"] = time.Now().UTC().Format(time.RFC3339Nano)
	}
	var answer map[string]any
	status, body, err := bluesky_xrpc(ctx, l, "POST", "com.atproto.repo.createRecord", nil, map[string]any{"repo": l.get("did"), "collection": collection, "record": object}, "", &answer)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	return bluesky_result(answer, l.get("did")), nil
}

// bluesky_update writes a new version of a record the account holds.
func bluesky_update(ctx context.Context, l *linked, id string, object map[string]any) (map[string]any, error) {
	repo, collection, rkey, err := bluesky_uri(id)
	if err != nil {
		return nil, err
	}
	if repo != l.get("did") {
		return nil, fmt.Errorf("the record is not the account's")
	}
	if _, set := object["$type"]; !set {
		object["$type"] = collection
	}
	if _, set := object["createdAt"]; !set {
		var current struct {
			Value map[string]any `json:"value"`
		}
		bluesky_xrpc(ctx, l, "GET", "com.atproto.repo.getRecord", map[string]string{"repo": repo, "collection": collection, "rkey": rkey}, nil, "", &current)
		object["createdAt"] = atproto_created(current.Value)
	}
	var answer map[string]any
	status, body, err := bluesky_xrpc(ctx, l, "POST", "com.atproto.repo.putRecord", nil, map[string]any{"repo": repo, "collection": collection, "rkey": rkey, "record": object}, "", &answer)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	return bluesky_result(answer, repo), nil
}

// bluesky_delete deletes a record the account holds.
func bluesky_delete(ctx context.Context, l *linked, id string) error {
	repo, collection, rkey, err := bluesky_uri(id)
	if err != nil {
		return err
	}
	if repo != l.get("did") {
		return fmt.Errorf("the record is not the account's")
	}
	status, body, err := bluesky_xrpc(ctx, l, "POST", "com.atproto.repo.deleteRecord", nil, map[string]any{"repo": repo, "collection": collection, "rkey": rkey}, "", nil)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return linked_failure(status, body)
	}
	return nil
}

// bluesky_page reads one page of a feed query: the items under field and the
// cursor.
func bluesky_page(ctx context.Context, l *linked, nsid string, query map[string]string, field string, cursor string, limit int) (*linked_page, error) {
	if limit > 100 {
		limit = 100
	}
	query["limit"] = strconv.Itoa(limit)
	if cursor != "" {
		query["cursor"] = cursor
	}
	var answer map[string]any
	status, body, err := bluesky_xrpc(ctx, l, "GET", nsid, query, nil, "", &answer)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, linked_failure(status, body)
	}
	items, _ := answer[field].([]any)
	page := &linked_page{Items: items}
	if len(items) > 0 {
		page.Cursor, _ = answer["cursor"].(string)
	}
	return page, nil
}

// bluesky_timeline reads the home timeline.
func bluesky_timeline(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	return bluesky_page(ctx, l, "app.bsky.feed.getTimeline", map[string]string{}, "feed", cursor, limit)
}

// bluesky_posts reads the account's own posts and replies.
func bluesky_posts(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	return bluesky_page(ctx, l, "app.bsky.feed.getAuthorFeed", map[string]string{"actor": l.get("did"), "filter": "posts_with_replies"}, "feed", cursor, limit)
}

// bluesky_notifications reads the account's notifications.
func bluesky_notifications(ctx context.Context, l *linked, cursor string, limit int) (*linked_page, error) {
	return bluesky_page(ctx, l, "app.bsky.notification.listNotifications", map[string]string{}, "notifications", cursor, limit)
}

// bluesky_upload uploads a blob, which a record embeds by the reference
// answered.
func bluesky_upload(ctx context.Context, l *linked, content []byte, kind string) (map[string]any, error) {
	var answer struct {
		Blob map[string]any `json:"blob"`
	}
	status, body, err := bluesky_xrpc(ctx, l, "POST", "com.atproto.repo.uploadBlob", nil, content, kind, &answer)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 || answer.Blob == nil {
		return nil, linked_failure(status, body)
	}
	id := ""
	if ref, ok := answer.Blob["ref"].(map[string]any); ok {
		id, _ = ref["$link"].(string)
	}
	return map[string]any{"id": id, "url": bluesky_blob(l.get("pds"), l.get("did"), id), "data": answer.Blob}, nil
}

// bluesky_request sends an app's own XRPC request: the path is the method's
// name.
func bluesky_request(ctx context.Context, l *linked, method string, nsid string, query map[string]string, body any) (int, []byte, error) {
	if strings.Contains(nsid, "/") {
		return 0, nil, fmt.Errorf("the path is an XRPC method name")
	}
	return bluesky_xrpc(ctx, l, method, nsid, query, body, "", nil)
}
