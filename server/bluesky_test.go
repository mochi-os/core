// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	sl "go.starlark.net/starlark"
)

// A bluesky_fake is one server playing the handle's host, the DID document's
// host, the hosting server and the authorization server.
type bluesky_fake struct {
	server     *httptest.Server
	lock       sync.Mutex
	did        string
	handle     string
	pushed     map[string]string // the DPoP key each pushed request (by its code challenge) is bound to
	thumbprint string            // the key of the session that signed in
	pushes     int
	expired    bool
	refused    bool           // a refresh is refused, so the app password is used again
	once       bool           // an app-password refresh token renews once, the server keeping no grace for one used twice
	stall      chan struct{}  // when set, each app-password refresh, once counted, waits for it to close before answering
	grant      map[string]any // what an OAuth refresh answers, when set, in place of at2 and rt2 for the fake's own account
	failing    map[string]int // what fails for a while ("refresh", "signin"), by the status it answers, or 0 to drop the connection
	fault      string         // the error a failing OAuth refresh answers, UpstreamFailure where unset
	stranger   string         // the account an app-password refresh answers its session for, when not the fake's own
	signins    int            // the password sign-ins asked for
	revokes    int
	refreshes  int // the refreshes asked for, by OAuth grant or app-password session
	records    []map[string]any
	put        map[string]any       // the record the last putRecord wrote
	issue      bluesky_fake_session // what the next sign-in issues, when it names a token, in place of at1 and rt1 by OAuth or a1 and r1 by app password
	keys       []string             // the key of each OAuth session signed in
	revoked    []string             // the token of each revocation, its type's hint where one was given, and the key its proof was signed with
	deleted    []string             // the credential each session was deleted with
	presented  []string             // the Authorization header of each request to the data server, empty where it had none
}

// bluesky_fake_fail answers as a server failing for a while: with the status
// given, or by dropping the connection for 0.
func bluesky_fake_fail(w http.ResponseWriter, status int) {
	if status != 0 {
		answer(w, status, map[string]any{"error": "UpstreamFailure"})
		return
	}
	if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
		connection.Close()
	}
}

// A bluesky_fake_session is the tokens a bluesky_fake signs a session in with.
type bluesky_fake_session struct {
	access    string
	refresh   string
	did       string // the account an app-password session is for, when not the fake's own
	anonymous bool   // an app-password session that names no account
}

// dpop_check verifies a DPoP proof against the request and returns its claims
// and the key's thumbprint, or why it is wrong.
func dpop_check(r *http.Request, base string, token string, nonce string) (jwt.MapClaims, string, string) {
	proof := r.Header.Get("DPoP")
	if proof == "" {
		return nil, "", "no proof"
	}
	var jwk map[string]any
	parsed, err := jwt.Parse(proof, func(t *jwt.Token) (any, error) {
		jwk, _ = t.Header["jwk"].(map[string]any)
		if t.Header["typ"] != "dpop+jwt" || jwk == nil {
			return nil, fmt.Errorf("bad header")
		}
		return jwk_public(jwk)
	}, jwt.WithValidMethods([]string{"ES256"}))
	if err != nil || !parsed.Valid {
		return nil, "", "invalid proof: " + fmt.Sprint(err)
	}
	claims := parsed.Claims.(jwt.MapClaims)
	if claims["htm"] != r.Method || claims["htu"] != base+r.URL.Path || claims["jti"] == "" {
		return nil, "", "proof names another request"
	}
	if nonce != "" && claims["nonce"] != nonce {
		return claims, "", "use_dpop_nonce"
	}
	if token != "" {
		sum := sha256.Sum256([]byte(token))
		if claims["ath"] != base64.RawURLEncoding.EncodeToString(sum[:]) {
			return nil, "", "ath mismatch"
		}
	}
	return claims, fmt.Sprint(jwk["x"], jwk["y"]), ""
}

func create_bluesky_fake(t *testing.T) *bluesky_fake {
	t.Helper()
	f := &bluesky_fake{pushed: map[string]string{}}
	mux := http.NewServeMux()
	base := func() string { return f.server.URL }
	mux.HandleFunc("GET /.well-known/atproto-did", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(f.did + "\n"))
	})
	mux.HandleFunc("GET /.well-known/did.json", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"id": f.did, "alsoKnownAs": []string{"at://" + f.handle}, "service": []any{map[string]any{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": base()}}})
	})
	mux.HandleFunc("GET /.well-known/oauth-protected-resource", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"resource": base(), "authorization_servers": []string{base()}})
	})
	mux.HandleFunc("GET /.well-known/oauth-authorization-server", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"issuer": base(), "pushed_authorization_request_endpoint": base() + "/par", "authorization_endpoint": base() + "/authorize", "token_endpoint": base() + "/token", "revocation_endpoint": base() + "/revoke", "dpop_signing_alg_values_supported": []string{"ES256"}})
	})
	assertion := func(r *http.Request) string {
		if r.Form.Get("client_assertion_type") != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" || r.Form.Get("client_id") != "https://example.com/oauth/client-metadata.json" {
			return "no client assertion"
		}
		// Signed with the key example.com publishes, its own.
		key, _ := bluesky_client_key("https://example.com")
		parsed, err := jwt.Parse(r.Form.Get("client_assertion"), func(t *jwt.Token) (any, error) { return &key.PublicKey, nil }, jwt.WithValidMethods([]string{"ES256"}), jwt.WithAudience(base()), jwt.WithIssuer("https://example.com/oauth/client-metadata.json"))
		if err != nil || !parsed.Valid || parsed.Header["kid"] != bluesky_kid(&key.PublicKey) {
			return "invalid client assertion: " + fmt.Sprint(err)
		}
		return ""
	}
	mux.HandleFunc("POST /par", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		f.lock.Lock()
		defer f.lock.Unlock()
		f.pushes++
		w.Header().Set("DPoP-Nonce", "n1")
		_, thumbprint, fault := dpop_check(r, base(), "", "n1")
		if fault == "use_dpop_nonce" {
			answer(w, 400, map[string]any{"error": "use_dpop_nonce"})
			return
		}
		if fault != "" {
			answer(w, 400, map[string]any{"error": "invalid_dpop_proof", "error_description": fault})
			return
		}
		if fault := assertion(r); fault != "" {
			answer(w, 401, map[string]any{"error": "invalid_client", "error_description": fault})
			return
		}
		if r.Form.Get("redirect_uri") != "https://example.com/_/auth/oauth/bluesky/callback" || r.Form.Get("scope") != bluesky_scope || r.Form.Get("response_type") != "code" || r.Form.Get("code_challenge_method") != "S256" || r.Form.Get("login_hint") != f.handle || r.Form.Get("state") == "" {
			answer(w, 400, map[string]any{"error": "invalid_request", "error_description": r.Form.Encode()})
			return
		}
		f.pushed[r.Form.Get("code_challenge")] = thumbprint
		answer(w, 201, map[string]any{"request_uri": "urn:ietf:params:oauth:request_uri:req1", "expires_in": 60})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		f.lock.Lock()
		defer f.lock.Unlock()
		w.Header().Set("DPoP-Nonce", "n1")
		_, thumbprint, fault := dpop_check(r, base(), "", "n1")
		if fault == "use_dpop_nonce" {
			answer(w, 400, map[string]any{"error": "use_dpop_nonce"})
			return
		}
		if fault != "" {
			answer(w, 400, map[string]any{"error": "invalid_dpop_proof", "error_description": fault})
			return
		}
		if fault := assertion(r); fault != "" {
			answer(w, 401, map[string]any{"error": "invalid_client", "error_description": fault})
			return
		}
		switch r.Form.Get("grant_type") {
		case "authorization_code":
			// The token is bound to the key that pushed the request.
			challenge := oauth_challenge(r.Form.Get("code_verifier"))
			if r.Form.Get("code") != "code-1" || f.pushed[challenge] == "" || f.pushed[challenge] != thumbprint || r.Form.Get("redirect_uri") != "https://example.com/_/auth/oauth/bluesky/callback" {
				answer(w, 400, map[string]any{"error": "invalid_grant", "error_description": "the code, the verifier or the key is wrong"})
				return
			}
			f.thumbprint = thumbprint
			f.keys = append(f.keys, thumbprint)
			session := bluesky_fake_session{access: "at1", refresh: "rt1"}
			if f.issue.access != "" {
				session = f.issue
			}
			answer(w, 200, map[string]any{"access_token": session.access, "refresh_token": session.refresh, "token_type": "DPoP", "sub": f.did, "scope": bluesky_scope, "expires_in": 3600})
		case "refresh_token":
			f.refreshes++
			if status, failing := f.failing["refresh"]; failing {
				if f.fault != "" && status != 0 {
					answer(w, status, map[string]any{"error": f.fault})
					return
				}
				bluesky_fake_fail(w, status)
				return
			}
			if r.Form.Get("refresh_token") != "rt1" || thumbprint != f.thumbprint {
				answer(w, 400, map[string]any{"error": "invalid_grant"})
				return
			}
			if f.grant != nil {
				answer(w, 200, f.grant)
				return
			}
			answer(w, 200, map[string]any{"access_token": "at2", "refresh_token": "rt2", "token_type": "DPoP", "sub": f.did, "scope": bluesky_scope, "expires_in": 3600})
		default:
			answer(w, 400, map[string]any{"error": "unsupported_grant_type"})
		}
	})
	mux.HandleFunc("POST /revoke", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		_, thumbprint, fault := dpop_check(r, base(), "", "")
		if fault == "" {
			fault = assertion(r)
		}
		token := r.Form.Get("token")
		if hint := r.Form.Get("token_type_hint"); hint != "" {
			token += " " + hint
		}
		f.lock.Lock()
		f.revokes++
		f.revoked = append(f.revoked, strings.TrimSpace(token+" "+thumbprint+" "+fault))
		f.lock.Unlock()
		w.WriteHeader(200)
	})
	// The hosting server: the session's credential is checked first, OAuth
	// with its proof or the app-password session as a bearer.
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		header := r.Header.Get("Authorization")
		f.presented = append(f.presented, header)
		switch {
		case strings.HasPrefix(header, "DPoP "):
			token := strings.TrimPrefix(header, "DPoP ")
			w.Header().Set("DPoP-Nonce", "p1")
			_, thumbprint, fault := dpop_check(r, base(), token, "p1")
			if fault == "use_dpop_nonce" {
				w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
				answer(w, 401, map[string]any{"error": "use_dpop_nonce"})
				return false
			}
			if fault != "" || thumbprint != f.thumbprint {
				answer(w, 401, map[string]any{"error": "invalid_dpop_proof", "error_description": fault})
				return false
			}
			if (token == "at1" && f.expired) || (token != "at1" && token != "at2" && (token == "" || token != f.issue.access)) {
				w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token"`)
				answer(w, 401, map[string]any{"error": "invalid_token"})
				return false
			}
			return true
		case strings.HasPrefix(header, "Bearer "):
			token := strings.TrimPrefix(header, "Bearer ")
			if token == "a1" && f.expired {
				answer(w, 400, map[string]any{"error": "ExpiredToken", "message": "Token has expired"})
				return false
			}
			// A token the server does not take, as a data server answers one
			// it cannot verify.
			if token != "a1" && token != "a2" && (token == "" || token != f.issue.access) {
				answer(w, 400, map[string]any{"error": "InvalidToken", "message": "Token could not be verified"})
				return false
			}
			return true
		}
		answer(w, 401, map[string]any{"error": "AuthMissing"})
		return false
	}
	mux.HandleFunc("POST /xrpc/com.atproto.server.createSession", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.signins++
		status, failing := f.failing["signin"]
		f.lock.Unlock()
		if failing {
			bluesky_fake_fail(w, status)
			return
		}
		body := json_body(r)
		if body["identifier"] != f.did || body["password"] != "app-pass" {
			answer(w, 401, map[string]any{"error": "AuthenticationRequired", "message": "Invalid identifier or password"})
			return
		}
		session := bluesky_fake_session{access: "a1", refresh: "r1"}
		f.lock.Lock()
		f.expired = false
		if f.issue.access != "" {
			session = f.issue
		}
		did := f.did
		if session.did != "" {
			did = session.did
		}
		if session.anonymous {
			did = ""
		}
		f.lock.Unlock()
		answer(w, 200, map[string]any{"accessJwt": session.access, "refreshJwt": session.refresh, "did": did, "handle": f.handle})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.server.deleteSession", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.deleted = append(f.deleted, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		f.lock.Unlock()
		answer(w, 200, map[string]any{})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.server.refreshSession", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.refreshes++
		stall := f.stall
		f.lock.Unlock()
		if stall != nil {
			<-stall
		}
		f.lock.Lock()
		status, failing := f.failing["refresh"]
		f.lock.Unlock()
		if failing {
			bluesky_fake_fail(w, status)
			return
		}
		f.lock.Lock()
		renewed := r.Header.Get("Authorization") == "Bearer r1" && !f.refused
		if renewed {
			f.expired = false
			f.refused = f.once
		}
		did := f.did
		if f.stranger != "" {
			did = f.stranger
		}
		f.lock.Unlock()
		if !renewed {
			answer(w, 400, map[string]any{"error": "ExpiredToken"})
			return
		}
		answer(w, 200, map[string]any{"accessJwt": "a2", "refreshJwt": "r2", "did": did, "handle": f.handle})
	})
	mux.HandleFunc("GET /xrpc/com.atproto.server.getSession", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"did": f.did, "handle": f.handle})
	})
	mux.HandleFunc("GET /xrpc/com.atproto.repo.getRecord", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("collection") == "app.bsky.feed.post" && r.URL.Query().Get("rkey") == "3k" {
			f.lock.Lock()
			defer f.lock.Unlock()
			if len(f.records) == 0 {
				answer(w, 400, map[string]any{"error": "RecordNotFound"})
				return
			}
			answer(w, 200, map[string]any{"uri": "at://" + f.did + "/app.bsky.feed.post/3k", "value": f.records[0]})
			return
		}
		if r.URL.Query().Get("collection") != "app.bsky.actor.profile" || r.URL.Query().Get("repo") != f.did {
			answer(w, 400, map[string]any{"error": "InvalidRequest"})
			return
		}
		answer(w, 200, map[string]any{"uri": "at://" + f.did + "/app.bsky.actor.profile/self", "value": map[string]any{"displayName": "Alice", "avatar": map[string]any{"ref": map[string]any{"$link": "bafyavatar"}}}})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.repo.createRecord", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		body := json_body(r)
		record, _ := body["record"].(map[string]any)
		if body["repo"] != f.did || body["collection"] != "app.bsky.feed.post" || record["$type"] != "app.bsky.feed.post" || record["createdAt"] == nil {
			answer(w, 400, map[string]any{"error": "InvalidRequest", "message": fmt.Sprint(body)})
			return
		}
		f.lock.Lock()
		f.records = append(f.records, record)
		f.lock.Unlock()
		answer(w, 200, map[string]any{"uri": "at://" + f.did + "/app.bsky.feed.post/3k", "cid": "bafy1"})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.repo.putRecord", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		body := json_body(r)
		record, _ := body["record"].(map[string]any)
		if body["repo"] != f.did || body["collection"] != "app.bsky.feed.post" || body["rkey"] != "3k" || record["createdAt"] == nil {
			answer(w, 400, map[string]any{"error": "InvalidRequest"})
			return
		}
		f.lock.Lock()
		f.put = record
		f.lock.Unlock()
		answer(w, 200, map[string]any{"uri": "at://" + f.did + "/app.bsky.feed.post/3k", "cid": "bafy2"})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.repo.deleteRecord", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{})
	})
	mux.HandleFunc("GET /xrpc/app.bsky.feed.getTimeline", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("cursor") == "" {
			answer(w, 200, map[string]any{"feed": []any{map[string]any{"post": map[string]any{"uri": "at://x/app.bsky.feed.post/1"}}}, "cursor": "c1"})
			return
		}
		answer(w, 200, map[string]any{"feed": []any{}})
	})
	mux.HandleFunc("GET /xrpc/app.bsky.feed.getAuthorFeed", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("actor") != f.did {
			answer(w, 400, map[string]any{"error": "InvalidRequest"})
			return
		}
		answer(w, 200, map[string]any{"feed": []any{map[string]any{"post": map[string]any{"uri": "at://" + f.did + "/app.bsky.feed.post/3k"}}}})
	})
	mux.HandleFunc("GET /xrpc/app.bsky.notification.listNotifications", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"notifications": []any{map[string]any{"reason": "like"}}, "cursor": "n1"})
	})
	mux.HandleFunc("POST /xrpc/com.atproto.repo.uploadBlob", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		content, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Type") != "image/png" || string(content) != "PNG" {
			answer(w, 400, map[string]any{"error": "InvalidRequest"})
			return
		}
		answer(w, 200, map[string]any{"blob": map[string]any{"$type": "blob", "ref": map[string]any{"$link": "bafyblob"}, "mimeType": "image/png", "size": 3}})
	})
	mux.HandleFunc("GET /xrpc/app.bsky.graph.getFollows", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"follows": []any{map[string]any{"did": "did:plc:bob"}}})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	f.handle = fake_host(f.server)
	f.did = "did:web:" + strings.ReplaceAll(f.handle, ":", "%3A")
	return f
}

// bluesky_test_setup makes the fake, turns DNS off and points identities at it.
func bluesky_test_setup(t *testing.T) (*User, *bluesky_fake) {
	t.Helper()
	alice := create_linked_test_env(t)
	fake := create_bluesky_fake(t)
	saved := bluesky_lookup
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return nil, fmt.Errorf("no DNS in tests") }
	t.Cleanup(func() { bluesky_lookup = saved })
	return alice, fake
}

// TestBlueskyIdentity: a handle resolves through its well-known document or a
// DNS record to a DID whose document names the hosting server; a document for
// another identity, or without a server, is refused.
func TestBlueskyIdentity(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	identity, err := bluesky_resolve(context.Background(), alice, "@"+strings.ToUpper(fake.handle))
	if err != nil || identity.DID != fake.did || identity.PDS != fake.server.URL || identity.Handle != fake.handle {
		t.Fatalf("resolved %+v, %v", identity, err)
	}
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) {
		if name != "_atproto."+fake.handle {
			return nil, fmt.Errorf("unknown name")
		}
		return []string{"did=" + fake.did}, nil
	}
	if identity, err := bluesky_resolve(context.Background(), alice, fake.handle); err != nil || identity.DID != fake.did {
		t.Errorf("resolved through DNS: %+v, %v", identity, err)
	}
	if _, err := bluesky_resolve(context.Background(), alice, "did:web:127.0.0.1%3A1"); err == nil {
		t.Error("an identity nothing serves resolved")
	}
	if _, err := bluesky_resolve(context.Background(), alice, "not a handle"); err == nil {
		t.Error("a malformed handle resolved")
	}
	fake.lock.Lock()
	fake.did = "did:web:other.example"
	fake.lock.Unlock()
	if _, err := bluesky_resolve(context.Background(), alice, "did:web:"+strings.ReplaceAll(fake.handle, ":", "%3A")); err == nil {
		t.Error("a document for another identity was accepted")
	}
	block_add(db_user(alice, "user"), "127.0.0.1")
	if _, err := bluesky_resolve(context.Background(), alice, fake.handle); err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Errorf("blocked host: %v", err)
	}
}

// TestBlueskyPassword: asked where no client document is published (over
// plain HTTP) a Bluesky account links by app password; the session is kept
// with the password, a post goes out as a record with its page named, the
// feeds and notifications read, a blob uploads, and an expired session is
// refreshed, or made again with the password when the refresh is refused.
func TestBlueskyPassword(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)

	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "wrong")); !refused(err, "errors.link_failed", "did not accept") {
		t.Errorf("wrong password: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle)); err == nil || !strings.Contains(err.Error(), "password") {
		t.Errorf("no password without a domain: %v", err)
	}
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
	id := account["id"].(string)
	if account["identifier"] != fake.handle || account["label"] != "Alice" || account["hosted"] != false || account["url"] != "https://bsky.app/profile/"+fake.did || account["avatar"] != fake.server.URL+"/xrpc/com.atproto.sync.getBlob?did="+url.QueryEscape(fake.did)+"&cid=bafyavatar" {
		t.Fatalf("linked account = %v", account)
	}
	l := linked_get(alice, id)
	if l.get("token") != "a1" || l.get("refresh") != "r1" || l.get("password") != "app-pass" || l.get("did") != fake.did || l.get("pds") != fake.server.URL || l.data["oauth"] != nil {
		t.Fatalf("stored data = %v", l.data)
	}

	created := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("text", "Hello")}, linked_kwargs("key", "p1")))
	if created["id"] != "at://"+fake.did+"/app.bsky.feed.post/3k" || created["url"] != "https://bsky.app/profile/"+fake.did+"/post/3k" || created["data"].(map[string]any)["cid"] != "bafy1" {
		t.Errorf("create = %v", created)
	}
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("text", "Hello")}, linked_kwargs("key", "p1")))
	fake.lock.Lock()
	records := len(fake.records)
	fake.lock.Unlock()
	if records != 1 {
		t.Errorf("%d records for one key, want 1", records)
	}
	updated := decoded(t)(api_account_object_update(thread, fn, sl.Tuple{sl.String(id), sl.String(created["id"].(string)), object_dict("text", "Edited")}, nil))
	if updated["data"].(map[string]any)["cid"] != "bafy2" {
		t.Errorf("update = %v", updated)
	}
	fake.lock.Lock()
	if fake.put["text"] != "Edited" || fake.put["createdAt"] != fake.records[0]["createdAt"] {
		t.Errorf("the edit wrote %v, want its creation time kept from %v", fake.put, fake.records[0])
	}
	fake.lock.Unlock()
	if value, err := api_account_object_update(thread, fn, sl.Tuple{sl.String(id), sl.String("at://did:plc:other/app.bsky.feed.post/1"), object_dict("text", "x")}, nil); err != nil || value != sl.None {
		t.Errorf("another account's record was updated: %v, %v", value, err)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String(created["id"].(string))}, nil); err != nil {
		t.Errorf("delete: %v", err)
	}
	// Asked again under its key once deleted, the record is made anew.
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("text", "Hello")}, linked_kwargs("key", "p1")))
	fake.lock.Lock()
	records = len(fake.records)
	fake.lock.Unlock()
	if records != 2 {
		t.Errorf("%d records once the key was asked again after its record was deleted, want 2", records)
	}
	timeline := decoded(t)(api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if len(timeline["items"].([]any)) != 1 || timeline["cursor"] != "c1" {
		t.Errorf("timeline = %v", timeline)
	}
	if posts := decoded(t)(api_account_posts(thread, fn, sl.Tuple{sl.String(id)}, nil)); len(posts["items"].([]any)) != 1 || posts["cursor"] != "" {
		t.Errorf("posts = %v", posts)
	}
	if notifications := decoded(t)(api_account_notifications(thread, fn, sl.Tuple{sl.String(id)}, nil)); len(notifications["items"].([]any)) != 1 || notifications["cursor"] != "n1" {
		t.Errorf("notifications = %v", notifications)
	}
	upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String(id), sl.Bytes("PNG"), sl.String("image/png")}, nil))
	if upload["id"] != "bafyblob" || upload["data"].(map[string]any)["mimeType"] != "image/png" {
		t.Errorf("upload = %v", upload)
	}
	requested := decoded(t)(api_account_request(thread, fn, sl.Tuple{sl.String(id), sl.String("GET"), sl.String("app.bsky.graph.getFollows")}, nil))
	if data, _ := requested["data"].(map[string]any); data == nil || len(data["follows"].([]any)) != 1 {
		t.Errorf("request = %v", requested)
	}
	if _, err := api_account_request(thread, fn, sl.Tuple{sl.String(id), sl.String("GET"), sl.String("xrpc/app.bsky.graph.getFollows")}, nil); err == nil {
		t.Error("a path with a slash was accepted as a method name")
	}

	// The session expires: a refresh renews it and the request goes through.
	fake.lock.Lock()
	fake.expired = true
	fake.lock.Unlock()
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test across an expiry = %v", tested)
	}
	if l := linked_get(alice, id); l.get("token") != "a2" || l.get("refresh") != "r2" {
		t.Errorf("renewed data = %v", l.data)
	}
	// It expires again and the refresh is refused: the password signs in again.
	fake.lock.Lock()
	fake.expired = true
	fake.refused = true
	fake.lock.Unlock()
	db_user(alice, "user").account_set(id, map[string]any{"data": json_encode(map[string]any{"did": fake.did, "handle": fake.handle, "pds": fake.server.URL, "server": fake.handle, "token": "a1", "refresh": "r2", "password": "app-pass"})})
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test across a refused refresh = %v", tested)
	}
	if l := linked_get(alice, id); l.get("token") != "a1" || l.get("refresh") != "r1" {
		t.Errorf("re-signed data = %v", l.data)
	}
}

// TestBlueskyUnlinkEndsTheSignin: unlinking a Bluesky account takes away the
// sign-in the user holds with it, unless that sign-in is the user's last way
// in, which stays. The link itself gives none (review #539): the sign-in is
// the one signing in with the account makes (linked_signin).
func TestBlueskyUnlinkEndsTheSignin(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	users := db_open("db/users.db")
	signin := func() int {
		return users.integer("select count(*) from oauth where user=? and provider='bluesky' and subject=?", alice.UID, fake.did)
	}
	link := func() string {
		t.Helper()
		account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
		if signin() != 0 {
			t.Fatalf("THE POINT: an app-password link gave %d sign-ins", signin())
		}
		linked_signin(alice, "bluesky", &linked_profile{ID: fake.did, Name: "Alice"})
		if signin() != 1 {
			t.Fatalf("signing in with the account gave %d sign-ins", signin())
		}
		return account["id"].(string)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(link())}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	if signin() != 0 {
		t.Error("THE POINT: the unlinked account can still sign in as the user")
	}

	// With OAuth the one method the user must sign in with, the sign-in is
	// the last way in, and stays when the account is unlinked.
	id := link()
	alice.Methods = "oauth"
	users.exec("update users set methods='oauth' where uid=?", alice.UID)
	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	if signin() != 1 {
		t.Error("THE POINT: unlinking took away the user's last way in")
	}
	if linked_get(alice, id) != nil {
		t.Error("the account stayed linked")
	}
}

// TestBlueskyClaimedHandle: a linked account's address is the handle its
// identity's document claims only where that resolves back to it; one claiming
// another's handle is shown by its identifier, and a handle the server names
// in its session stands only as the document has it.
func TestBlueskyClaimedHandle(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	// Another's handle, which resolves to their own identity.
	someone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("did:web:someone.example"))
	}))
	t.Cleanup(someone.Close)
	typed := fake.handle
	fake.lock.Lock()
	fake.handle = fake_host(someone)
	fake.lock.Unlock()
	identity, err := bluesky_resolve(context.Background(), alice, typed)
	if err != nil {
		t.Fatal(err)
	}
	if identity.Handle != fake.did {
		t.Errorf("THE POINT: an identity claiming another's handle links as %q, want its identifier", identity.Handle)
	}

	fake.lock.Lock()
	fake.handle = typed
	fake.lock.Unlock()
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", typed, "password", "app-pass")))
	l := linked_get(alice, account["id"].(string))
	l.set("handle", "")
	l.save()
	fake.lock.Lock()
	fake.handle = fake_host(someone)
	fake.lock.Unlock()
	if err := bluesky_session(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if l.get("handle") != fake.did {
		t.Errorf("THE POINT: a handle the server names but the identity's claim does not stand for is kept: %q", l.get("handle"))
	}
}

// TestBlueskyCachesBounded: the authorization servers' documents and the
// nonces hosts demand are bounded by count - entries past their time go
// first, then the whole map - and a nonce is forgotten once it is old.
func TestBlueskyCachesBounded(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	past := time.Now().Add(-time.Second)
	for i := range resolve_cache_maximum {
		bluesky_nonces[fmt.Sprintf("old%d.example", i)] = bluesky_nonce_entry{nonce: "n", expires: past}
	}
	bluesky_nonce_set("new.example", "fresh")
	if len(bluesky_nonces) != 1 || bluesky_nonce("new.example") != "fresh" {
		t.Errorf("THE POINT: a full map of old nonces holds %d after one more", len(bluesky_nonces))
	}
	for i := range resolve_cache_maximum {
		bluesky_nonces[fmt.Sprintf("host%d.example", i)] = bluesky_nonce_entry{nonce: "n", expires: time.Now().Add(time.Hour)}
	}
	bluesky_nonce_set("another.example", "fresh")
	if len(bluesky_nonces) > resolve_cache_maximum {
		t.Errorf("THE POINT: the nonces grew past their bound to %d", len(bluesky_nonces))
	}
	bluesky_nonce_set("aged.example", "stale")
	bluesky_lock.Lock()
	entry := bluesky_nonces["aged.example"]
	entry.expires = past
	bluesky_nonces["aged.example"] = entry
	bluesky_lock.Unlock()
	if bluesky_nonce("aged.example") != "" {
		t.Error("THE POINT: a nonce past its time is still sent")
	}

	for i := range resolve_cache_maximum {
		bluesky_servers[fmt.Sprintf("https://issuer%d.example", i)] = &bluesky_server{expires: time.Now().Add(time.Hour)}
	}
	if _, err := bluesky_authorization(context.Background(), alice, fake.server.URL); err != nil {
		t.Fatal(err)
	}
	if len(bluesky_servers) > resolve_cache_maximum || bluesky_servers[fake.server.URL] == nil {
		t.Errorf("THE POINT: the authorization servers grew past their bound to %d", len(bluesky_servers))
	}

	// An authorization server's document past its time goes at the next one
	// kept, however few are held.
	bluesky_lock.Lock()
	bluesky_servers = map[string]*bluesky_server{"https://aged.example": {expires: past}}
	bluesky_lock.Unlock()
	if _, err := bluesky_authorization(context.Background(), alice, fake.server.URL); err != nil {
		t.Fatal(err)
	}
	bluesky_lock.Lock()
	_, aged := bluesky_servers["https://aged.example"]
	bluesky_lock.Unlock()
	if aged {
		t.Error("THE POINT: an authorization server's document past its time was kept below the bound")
	}

	// A document whose issuer or endpoints are longer than an address need
	// be is refused, and not kept.
	padding := "/" + strings.Repeat("x", bluesky_endpoint_maximum)
	var padded *httptest.Server
	issuer, endpoint := "", ""
	padded = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/oauth-protected-resource":
			w.Write([]byte(json_encode(map[string]any{"resource": padded.URL, "authorization_servers": []string{padded.URL + issuer}})))
		default:
			w.Write([]byte(json_encode(map[string]any{"issuer": padded.URL + issuer, "pushed_authorization_request_endpoint": padded.URL + "/par", "authorization_endpoint": padded.URL + "/authorize", "token_endpoint": padded.URL + endpoint, "revocation_endpoint": padded.URL + "/revoke"})))
		}
	}))
	t.Cleanup(padded.Close)
	for _, c := range []struct {
		name     string
		issuer   string
		endpoint string
		kept     bool
	}{
		{"an ordinary document", "", "/token", true},
		{"an issuer past the bound", padding, "/token", false},
		{"an endpoint past the bound", "", padding, false},
	} {
		bluesky_lock.Lock()
		bluesky_servers = map[string]*bluesky_server{}
		bluesky_lock.Unlock()
		issuer, endpoint = c.issuer, c.endpoint
		_, err := bluesky_authorization(context.Background(), alice, padded.URL)
		bluesky_lock.Lock()
		held := len(bluesky_servers)
		bluesky_lock.Unlock()
		if (err == nil) != c.kept || (held == 1) != c.kept {
			t.Errorf("THE POINT: %s: %v, %d kept", c.name, err, held)
		}
	}
}

// TestBlueskyNonceBoundedInLengthAndTime: a nonce of any length a server's
// header held was kept, and one past its time stayed until the map was full,
// so each anonymous sign-in through a new host pinned what that host sent.
func TestBlueskyNonceBoundedInLengthAndTime(t *testing.T) {
	saved := bluesky_nonces
	bluesky_nonces = map[string]bluesky_nonce_entry{}
	t.Cleanup(func() { bluesky_nonces = saved })

	bluesky_nonce_set("long.example", strings.Repeat("n", bluesky_nonce_maximum+1))
	if bluesky_nonce("long.example") != "" {
		t.Error("THE POINT: a nonce past its maximum was kept")
	}
	bluesky_nonce_set("short.example", strings.Repeat("n", bluesky_nonce_maximum))
	if bluesky_nonce("short.example") == "" {
		t.Error("CONTROL: a nonce at its maximum was not kept")
	}

	bluesky_lock.Lock()
	bluesky_nonces["aged.example"] = bluesky_nonce_entry{nonce: "n", expires: time.Now().Add(-time.Second)}
	bluesky_lock.Unlock()
	bluesky_nonce_set("other.example", "fresh")
	bluesky_lock.Lock()
	_, aged := bluesky_nonces["aged.example"]
	_, short := bluesky_nonces["short.example"]
	bluesky_lock.Unlock()
	if aged {
		t.Error("THE POINT: a nonce past its time stayed in a map far from full")
	}
	if !short {
		t.Error("CONTROL: a nonce within its time went")
	}
}

// TestBlueskyOAuth: with a configured domain a Bluesky account links by the
// protocol's OAuth - the request pushed with the client assertion and a DPoP
// proof, taking up the nonce the server demands, the consent at the
// authorization server, the tokens bound to the session's key and checked
// against the account resolved - and every request proves possession of the
// key with the token's hash, renews an expired token with the refresh token,
// and the session is revoked when the account is unlinked: its refresh token
// first, which every server must end (RFC 7009), then its access token.
func TestBlueskyOAuth(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	session := login_create(alice.UID, "", "", "")

	begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "target", "/settings/networks")))
	fake.lock.Lock()
	pushes := fake.pushes
	fake.lock.Unlock()
	if pushes != 2 {
		t.Errorf("%d pushes, want 2: one refused for the nonce, one taken", pushes)
	}
	consent := oauth_hop(t, "bluesky", begun["url"].(string), session)
	if consent.Path != "/authorize" || consent.Query().Get("client_id") != "https://example.com/oauth/client-metadata.json" || consent.Query().Get("request_uri") != "urn:ietf:params:oauth:request_uri:req1" {
		t.Fatalf("consent = %v", consent)
	}
	_, st := oauth_only_ceremony(t)
	if st.Server != fake.server.URL || st.Identifier != fake.did || st.Issuer != fake.server.URL || st.Key == "" || st.Redirect != "https://example.com/_/auth/oauth/bluesky/callback" {
		t.Fatalf("ceremony = %+v", st)
	}
	state := consent.Query().Get("state")
	if state == "" {
		state, _ = oauth_only_ceremony(t)
	}

	// The callback must come from the issuer the request went to.
	wrong := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "target", "/settings/networks")))
	wrong_state := oauth_hop(t, "bluesky", wrong["url"].(string), session).Query().Get("state")
	if wrong_state == "" {
		rows, _ := db_open("db/sessions.db").rows("select id from ceremonies where type='oauth' and id<>?", state)
		wrong_state = row_string(rows[0], "id")
	}
	if _, location := link_return("bluesky", "state="+wrong_state+"&code=code-1&iss=https://evil.example", session); !strings.Contains(location, "link_error=provider_error") {
		t.Errorf("callback from another issuer: %q", location)
	}

	code, location := link_return("bluesky", "state="+state+"&code=code-1&iss="+url.QueryEscape(fake.server.URL), session)
	if code != http.StatusFound || !strings.HasPrefix(location, "/settings/networks?linked=") {
		t.Fatalf("callback: %d %q", code, location)
	}
	id := strings.TrimPrefix(location, "/settings/networks?linked=")
	l := linked_get(alice, id)
	if l == nil || l.data["oauth"] != true || l.get("token") != "at1" || l.get("refresh") != "rt1" || l.get("key") == "" || l.get("issuer") != fake.server.URL || l.get("password") != "" || l.label != "Alice" {
		t.Fatalf("linked account = %v", l)
	}

	// A request proves possession, takes up the resource server's nonce, and
	// an expired token is renewed.
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test = %v", tested)
	}
	created := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("text", "Hello")}, nil))
	if created["url"] != "https://bsky.app/profile/"+fake.did+"/post/3k" {
		t.Errorf("create = %v", created)
	}
	fake.lock.Lock()
	fake.expired = true
	fake.lock.Unlock()
	if tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil)); tested["success"] != true {
		t.Errorf("test across an expiry = %v", tested)
	}
	if l := linked_get(alice, id); l.get("token") != "at2" || l.get("refresh") != "rt2" {
		t.Errorf("renewed data = %v", l.data)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	fake.lock.Lock()
	revoked, thumbprint := strings.Join(fake.revoked, ", "), fake.thumbprint
	fake.lock.Unlock()
	if want := "rt2 refresh_token " + thumbprint + ", at2 " + thumbprint; revoked != want {
		t.Errorf("THE POINT: revoked %q, want the refresh token then the access token, each proved with the session's key: %q", revoked, want)
	}
}

// TestBlueskyRelinkRevokesTheReplacedSession: linking a Bluesky account again
// by OAuth replaced its session in the account's data and left the old one
// standing at its authorization server, with nothing kept to end it. The
// session a second link replaces is revoked there with its own key, as an
// unlink revokes one; a link that brings the session the account already has,
// its tokens renewed since, revokes nothing.
func TestBlueskyRelinkRevokesTheReplacedSession(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	session := login_create(alice.UID, "", "", "")
	link := func(issue bluesky_fake_session) string {
		t.Helper()
		fake.lock.Lock()
		fake.issue = issue
		fake.lock.Unlock()
		begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "target", "/settings/networks")))
		oauth_hop(t, "bluesky", begun["url"].(string), session)
		state, _ := oauth_only_ceremony(t)
		code, location := link_return("bluesky", "state="+state+"&code=code-1&iss="+url.QueryEscape(fake.server.URL), session)
		if code != http.StatusFound || !strings.HasPrefix(location, "/settings/networks?linked=") {
			t.Fatalf("CONTROL: the link's callback answered %d %q", code, location)
		}
		return strings.TrimPrefix(location, "/settings/networks?linked=")
	}
	revoked := func() string {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return strings.Join(fake.revoked, ", ")
	}

	id := link(bluesky_fake_session{})
	first := linked_get(alice, id)
	if first == nil || first.get("token") != "at1" || first.get("key") == "" || revoked() != "" {
		t.Fatalf("CONTROL: the first link stored %+v and revoked %q", first, revoked())
	}

	// Linked again: the authorization server grants another session, bound
	// to another key.
	if again := link(bluesky_fake_session{access: "at3", refresh: "rt3"}); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	fake.lock.Lock()
	keys := append([]string(nil), fake.keys...)
	fake.lock.Unlock()
	if len(keys) != 2 || keys[0] == keys[1] {
		t.Fatalf("CONTROL: the two links signed in with keys %q", keys)
	}
	// The replaced session is ended on a goroutine of its own.
	linked_endings.Wait()
	ended := "rt1 refresh_token " + keys[0] + ", at1 " + keys[0]
	if r := revoked(); r != ended {
		t.Errorf("THE POINT (replaced): revoked %q, want the replaced session's refresh token, then its access token, each once and proved with that session's key", r)
	}
	second := linked_get(alice, id)
	if second == nil || second.get("token") != "at3" || second.get("refresh") != "rt3" || second.get("key") == first.get("key") {
		t.Fatalf("CONTROL: the second link stored %+v", second)
	}

	// The session the account has is brought again, its tokens renewed
	// since: ending the old tokens would end the session.
	renewed := maps.Clone(second.data)
	renewed["token"], renewed["refresh"] = "at4", "rt4"
	profile := &linked_profile{ID: second.get("id"), Address: second.identifier, Name: second.label, URL: second.get("url"), Avatar: second.get("avatar"), Server: second.get("server")}
	if row := linked_store(alice, "bluesky", profile, renewed); row_string(row, "id") != id {
		t.Fatalf("CONTROL: the renewed session was stored in account %q, want %q", row_string(row, "id"), id)
	}
	linked_endings.Wait()
	if r := revoked(); r != ended {
		t.Errorf("THE POINT (same session): revoked %q, want nothing more: the link brought the session the account already had", r)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	if r := revoked(); r != ended+", rt4 refresh_token "+keys[1]+", at4 "+keys[1] {
		t.Errorf("CONTROL: revoked %q, want the unlinked account's session revoked too, with its own key", r)
	}
}

// TestBlueskyPasswordSessionEnded: an app-password session was left standing
// on its hosting server when its account was unlinked or linked again, its
// refresh token good for months. The session is deleted there with that
// token, the one a second link replaces and an unlinked account's alike; a
// link that brings the session the account already has deletes nothing.
func TestBlueskyPasswordSessionEnded(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	link := func(issue bluesky_fake_session) string {
		t.Helper()
		fake.lock.Lock()
		fake.issue = issue
		fake.lock.Unlock()
		account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
		id, _ := account["id"].(string)
		// A replaced session is deleted on a goroutine of its own.
		linked_endings.Wait()
		return id
	}
	deleted := func() string {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return strings.Join(fake.deleted, ", ")
	}

	id := link(bluesky_fake_session{})
	if l := linked_get(alice, id); l == nil || l.get("token") != "a1" || l.get("refresh") != "r1" || deleted() != "" {
		t.Fatalf("CONTROL: the first link stored %+v and deleted %q", l, deleted())
	}

	// The server answers the second sign-in with the session it already
	// gave, under a new access token.
	if again := link(bluesky_fake_session{access: "a9", refresh: "r1"}); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	if d := deleted(); d != "" {
		t.Errorf("THE POINT (same session): deleted %q, want nothing: the link brought the session the account already had", d)
	}

	// Linked again with another session.
	if again := link(bluesky_fake_session{access: "a3", refresh: "r3"}); again != id {
		t.Fatalf("CONTROL: linking a third time made account %q, want %q", again, id)
	}
	if d := deleted(); d != "r1" {
		t.Errorf("THE POINT (replaced): deleted %q, want the replaced session once, by its refresh token", d)
	}
	if l := linked_get(alice, id); l == nil || l.get("token") != "a3" || l.get("refresh") != "r3" {
		t.Fatalf("CONTROL: the third link stored %+v", l)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	if d := deleted(); d != "r1, r3" {
		t.Errorf("THE POINT (unlinked): deleted %q, want the unlinked account's session deleted too", d)
	}
}

// TestBlueskyStaleRenewalSavesNothing: a copy of an account read before the
// account was linked again with another session, renewing the session it
// held, wrote the renewed tokens over the new link's, so the account went on
// with the old session and the new one was left standing with nothing to end
// it. A copy of a link the account no longer holds saves nothing to its row;
// a copy of the new link saves, and so does a copy read before a link that
// brought the session the account already had.
func TestBlueskyStaleRenewalSavesNothing(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	link := func(issue bluesky_fake_session) string {
		t.Helper()
		fake.lock.Lock()
		fake.issue = issue
		fake.lock.Unlock()
		account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
		linked_endings.Wait()
		id, _ := account["id"].(string)
		return id
	}
	held := func(id string) *linked {
		t.Helper()
		l := linked_get(alice, id)
		if l == nil {
			t.Fatalf("CONTROL: account %q is gone", id)
		}
		return l
	}

	id := link(bluesky_fake_session{})
	stale := held(id)
	if stale.get("token") != "a1" || stale.get("refresh") != "r1" {
		t.Fatalf("CONTROL: the first link stored %+v", stale.data)
	}

	// Linked again with another session, then the copy read before finds
	// its token expired, and takes up the new link's session rather than
	// renewing its own.
	if again := link(bluesky_fake_session{access: "a3", refresh: "r3"}); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	fake.lock.Lock()
	fake.expired = true
	refreshes := fake.refreshes
	fake.lock.Unlock()
	if _, _, err := bluesky_xrpc(context.Background(), stale, "GET", "com.atproto.server.getSession", nil, nil, "", nil); err != nil {
		t.Fatalf("CONTROL: the stale copy's request: %v", err)
	}
	fake.lock.Lock()
	refreshed := fake.refreshes - refreshes
	fake.lock.Unlock()
	if stale.get("token") != "a3" || stale.get("refresh") != "r3" || refreshed != 0 {
		t.Fatalf("CONTROL: the stale copy went on with %q and %q after %d refreshes, want the new link's a3 and r3 and none", stale.get("token"), stale.get("refresh"), refreshed)
	}
	if l := held(id); l.get("token") != "a3" || l.get("refresh") != "r3" {
		t.Errorf("THE POINT (renewal): the stale copy's renewal left the account holding %q and %q, want the new link's a3 and r3", l.get("token"), l.get("refresh"))
	}
	if err := stale.store("position", "stale"); err == nil || held(id).get("position") != "" {
		t.Errorf("THE POINT (any write): the stale copy's write answered %v and left the position %q, want it refused", err, held(id).get("position"))
	}

	// A copy of the new link saves.
	if err := held(id).store("position", "p1"); err != nil || held(id).get("position") != "p1" {
		t.Fatalf("CONTROL: a copy of the new link saved %v and left the position %q", err, held(id).get("position"))
	}

	// Linked again, the server answering with the session the account has
	// under a new access token: a copy read before the link still saves.
	before := held(id)
	if again := link(bluesky_fake_session{access: "a9", refresh: "r3"}); again != id {
		t.Fatalf("CONTROL: linking a third time made account %q, want %q", again, id)
	}
	if l := held(id); l.get("token") != "a9" || l.get("refresh") != "r3" {
		t.Fatalf("CONTROL: the third link stored %+v", l.data)
	}
	if err := before.store("position", "p2"); err != nil || held(id).get("position") != "p2" {
		t.Errorf("THE POINT (same session): a copy read before a link that brought the session the account had saved %v and left the position %q, want p2", err, held(id).get("position"))
	}
}

// TestBlueskyStaleCopyMarksNothing: a copy of an account loaded before the
// account was linked again took the server's refusal of the session it held,
// which the link had since ended, for the account being signed out, and
// marked the account, holding its new session by then, for linking again. The
// account is marked only while it still holds the credential refused, and a
// copy whose session the account no longer holds takes up the one it does.
func TestBlueskyStaleCopyMarksNothing(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	db := db_user(alice, "user")
	held := map[string]any{"id": fake.did, "did": fake.did, "handle": fake.handle, "pds": fake.server.URL, "server": fake.handle, "token": "a1", "refresh": "r1"}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('relinked', 'bluesky', 'Alice', ?, ?, 1, 1, 1)", fake.handle, json_encode(held))
	ask := func(l *linked) error {
		_, _, err := bluesky_xrpc(context.Background(), l, "GET", "com.atproto.server.getSession", nil, nil, "", nil)
		return err
	}

	// A copy from before the account was linked again: the server knows
	// neither its token nor its refresh token any more, and the copy takes
	// up the session the account holds.
	stale := linked_get(alice, "relinked")
	if stale == nil {
		t.Fatal("CONTROL: the account is linked")
	}
	stale.data["token"], stale.data["refresh"] = "a0", "r0"
	if err := ask(stale); err != nil || stale.get("token") != "a1" {
		t.Fatalf("CONTROL: the stale copy's request answered %v, holding %q, want the account's session a1 taken up", err, stale.get("token"))
	}
	if l := linked_get(alice, "relinked"); l == nil || l.get("error") != "" || l.get("token") != "a1" || l.get("refresh") != "r1" {
		t.Errorf("THE POINT: a stale copy's refusal left the account %+v, want the session it holds and no failure marked", l)
	}
	if err := ask(linked_get(alice, "relinked")); err != nil {
		t.Errorf("CONTROL: the account's own session answered %v", err)
	}

	// The account's own session refused marks it.
	if err := db.account_data_set("relinked", map[string]any{"token": "a0", "refresh": "r0"}); err != nil {
		t.Fatal(err)
	}
	if err := ask(linked_get(alice, "relinked")); err != linked_signed_out {
		t.Fatalf("CONTROL: the account's own request answered %v, want its session refused", err)
	}
	if l := linked_get(alice, "relinked"); l == nil || l.get("error") == "" {
		t.Error("CONTROL: the account's own session refused left it unmarked")
	}
}

// TestLinkedRefusedMarksOnlyItsCredential: a copy whose renewal was refused
// read the row, found the credential it tried, and then wrote the mark; a
// copy that renewed in between had its working credential marked signed out.
// The mark is one write that holds only while the row still has the
// credential refused: the refresh token, or with none the access token.
func TestLinkedRefusedMarksOnlyItsCredential(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	db := db_user(alice, "user")
	held := map[string]any{"id": fake.did, "did": fake.did, "handle": fake.handle, "pds": fake.server.URL, "server": fake.handle, "token": "a2", "refresh": "r2"}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('renewed', 'bluesky', 'Alice', ?, ?, 1, 1, 1)", fake.handle, json_encode(held))
	mark := func() string {
		l := linked_get(alice, "renewed")
		if l == nil {
			t.Fatal("CONTROL: the account is linked")
		}
		return l.get("error")
	}

	// A copy that tried r1 while another copy renewed to r2.
	stale := linked_get(alice, "renewed")
	if stale == nil {
		t.Fatal("CONTROL: the account is linked")
	}
	if kept, err := stale.refused("a1", "r1", linked_signed_out); kept || err != nil {
		t.Errorf("THE POINT: the refusal of r1 was kept on an account holding r2: kept %v, %v", kept, err)
	}
	if marked := mark(); marked != "" {
		t.Errorf("THE POINT: the account holding r2 is marked %q", marked)
	}
	if stale.get("error") != "" {
		t.Errorf("THE POINT: the copy took a mark the row does not hold: %q", stale.get("error"))
	}

	// The refusal of the credential the row holds is kept, in the row and
	// in the copy.
	if kept, err := stale.refused("a2", "r2", linked_signed_out); !kept || err != nil {
		t.Errorf("CONTROL: the refusal of r2 was not kept: kept %v, %v", kept, err)
	}
	if mark() == "" || stale.get("error") == "" {
		t.Errorf("CONTROL: the refusal of the row's own credential left it unmarked: row %q, copy %q", mark(), stale.get("error"))
	}

	// With no refresh token, the access token tells the sign-in.
	if err := db.account_data_set("renewed", map[string]any{"error": nil, "refresh": nil, "token": "a3"}); err != nil {
		t.Fatal(err)
	}
	if kept, _ := stale.refused("a2", "", linked_signed_out); kept || mark() != "" {
		t.Errorf("THE POINT: the refusal of access token a2 was kept on an account holding a3: kept %v, %q", kept, mark())
	}
	if kept, _ := stale.refused("a3", "", linked_signed_out); !kept || mark() == "" {
		t.Errorf("CONTROL: the refusal of the row's own access token was not kept: kept %v", kept)
	}
}

// TestBlueskySignInFailureKeepsTheAccount: an app-password account is signed
// out only by a refusal. A refresh or a sign-in that fails for a reason that
// may pass fails the request alone: the account is not marked, its session is
// kept, no password sign-in follows a refresh that failed, and the next
// request once the server answers again renews it.
func TestBlueskySignInFailureKeepsTheAccount(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
	id := account["id"].(string)
	test := func() bool {
		return decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil))["success"] == true
	}
	signins := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.signins
	}
	kept := func(when string) {
		t.Helper()
		l := linked_get(alice, id)
		if l.get("error") != "" {
			t.Errorf("THE POINT: %s marked the account signed out: %q", when, l.get("error"))
		}
		if l.get("token") != "a1" || l.get("refresh") != "r1" {
			t.Errorf("THE POINT: %s left the session %q / %q, want a1 / r1 kept", when, l.get("token"), l.get("refresh"))
		}
	}

	// The session expires and the refresh fails, its connection dropped or
	// answered with a server error, a timeout, a limit or an answer with no
	// session in it: nothing more is asked, nothing changes, and the request
	// fails with the refresh's own failure.
	for _, status := range []int{0, 502, 408, 429, 200} {
		fake.lock.Lock()
		fake.expired = true
		fake.failing = map[string]int{"refresh": status}
		fake.lock.Unlock()
		before := signins()
		went := test()
		if signins() != before {
			t.Fatalf("THE POINT: a refresh that failed (%d) was followed by %d password sign-ins", status, signins()-before)
		}
		if went {
			t.Fatalf("CONTROL: the request went through with its session expired and the refresh failing (%d)", status)
		}
		kept(fmt.Sprintf("a refresh that failed (%d)", status))
		if err := bluesky_verify(context.Background(), linked_get(alice, id)); err == nil || strings.Contains(err.Error(), "Token has expired") {
			t.Errorf("THE POINT: a request whose refresh failed (%d) answered %v, not the refresh's failure", status, err)
		}
	}

	// A refresh refused by any other answer of the 400s goes on to the
	// password, which signs in again.
	for _, status := range []int{401, 403, 404} {
		if err := db_user(alice, "user").account_data_set(id, map[string]any{"token": "a1", "refresh": "r1"}); err != nil {
			t.Fatal(err)
		}
		fake.lock.Lock()
		fake.expired = true
		fake.failing = map[string]int{"refresh": status}
		fake.issue = bluesky_fake_session{access: "a6", refresh: "r6"}
		fake.lock.Unlock()
		before := signins()
		if !test() {
			t.Fatalf("THE POINT: a refresh refused (%d) did not go on to the password", status)
		}
		if signins() != before+1 {
			t.Fatalf("CONTROL: %d sign-ins after a refresh refused (%d), want 1", signins()-before, status)
		}
		if l := linked_get(alice, id); l.get("error") != "" || l.get("token") != "a6" || l.get("refresh") != "r6" {
			t.Errorf("THE POINT: the sign-in after a refresh refused (%d) left %v", status, l.data)
		}
	}
	fake.lock.Lock()
	fake.issue = bluesky_fake_session{}
	fake.lock.Unlock()
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"token": "a1", "refresh": "r1"}); err != nil {
		t.Fatal(err)
	}

	// The refresh is refused and the sign-in with the password fails.
	fake.lock.Lock()
	fake.expired = true
	fake.refused = true
	fake.failing = map[string]int{"signin": 503}
	fake.lock.Unlock()
	before := signins()
	if test() {
		t.Fatal("CONTROL: the request went through with the sign-in failing")
	}
	if signins() != before+1 {
		t.Fatalf("CONTROL: %d sign-ins after a refused refresh, want 1", signins()-before)
	}
	kept("a sign-in that failed")
	// The copy the renewal failed on keeps its session too, for its next
	// request or any later save of it.
	held := linked_get(alice, id)
	if err := bluesky_renew(context.Background(), held, "a1"); err == nil || errors.Is(err, linked_signed_out) {
		t.Fatalf("CONTROL: the renewal with the sign-in failing answered %v", err)
	}
	if held.get("token") != "a1" {
		t.Errorf("THE POINT: the failed sign-in left the copy's token %q, want a1", held.get("token"))
	}

	// The server answers again: the next request signs in and goes through.
	fake.lock.Lock()
	fake.failing = nil
	fake.issue = bluesky_fake_session{access: "a3", refresh: "r3"}
	fake.lock.Unlock()
	if !test() {
		t.Fatal("THE POINT: the account did not renew once the server answered again")
	}
	if l := linked_get(alice, id); l.get("error") != "" || l.get("token") != "a3" || l.get("refresh") != "r3" {
		t.Errorf("THE POINT: the renewal once the server answered again left %v", l.data)
	}

	// A sign-in answered with a session for another account signs the
	// account out, and keeps none of that session.
	fake.lock.Lock()
	fake.refused = true
	fake.issue = bluesky_fake_session{access: "a4", refresh: "r4", did: "did:plc:someoneelse"}
	fake.lock.Unlock()
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"token": "a0"}); err != nil {
		t.Fatal(err)
	}
	if test() {
		t.Fatal("CONTROL: the request went through with a session for another account")
	}
	if l := linked_get(alice, id); l.get("error") == "" || l.get("token") == "a4" || l.get("refresh") == "r4" {
		t.Errorf("THE POINT: a session for another account left the account %v", l.data)
	}
	fake.lock.Lock()
	fake.issue = bluesky_fake_session{}
	fake.lock.Unlock()
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"error": nil}); err != nil {
		t.Fatal(err)
	}

	// A sign-in answered with a session that names no account is a failure
	// that may pass: the account is kept, and none of that session.
	fake.lock.Lock()
	fake.issue = bluesky_fake_session{access: "a5", refresh: "r5", anonymous: true}
	fake.lock.Unlock()
	if test() {
		t.Fatal("CONTROL: the request went through with a session that names no account")
	}
	if l := linked_get(alice, id); l.get("error") != "" || l.get("token") == "a5" || l.get("refresh") == "r5" {
		t.Errorf("THE POINT: a session that names no account left the account %v", l.data)
	}
	fake.lock.Lock()
	fake.issue = bluesky_fake_session{}
	fake.lock.Unlock()

	// A sign-in the server refuses still signs the account out.
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"token": "a0", "password": "wrong"}); err != nil {
		t.Fatal(err)
	}
	if test() {
		t.Fatal("CONTROL: the request went through with its session and the password refused")
	}
	if l := linked_get(alice, id); l.get("error") == "" {
		t.Error("THE POINT: a refused sign-in left the account unmarked")
	}
}

// TestBlueskyRenewalsOneAtATime: an account's copies renewed its session at
// once, each with the refresh token it held. On a server that keeps no grace
// for a refresh token used twice, the second refresh was refused and spent a
// password sign-in, whose session was written over the one just renewed,
// leaving that standing. The copies renew one at a time, and one whose
// refused token the account no longer holds takes up the session it does. A
// renewal is kept only where the account still holds the refresh token it
// spent: an account linked again meanwhile keeps the new link's session,
// which the copy takes up.
func TestBlueskyRenewalsOneAtATime(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	link := func(issue bluesky_fake_session) string {
		t.Helper()
		fake.lock.Lock()
		fake.issue = issue
		fake.lock.Unlock()
		account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
		linked_endings.Wait()
		id, _ := account["id"].(string)
		return id
	}
	id := link(bluesky_fake_session{})
	stored := func() *linked {
		t.Helper()
		l := linked_get(alice, id)
		if l == nil {
			t.Fatal("CONTROL: the account is gone")
		}
		return l
	}
	counts := func() (int, int) {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.refreshes, fake.signins
	}
	// renewing counts the account's renewals under way or waiting their turn.
	renewing := func() int {
		linked_renewals.Lock()
		defer linked_renewals.Unlock()
		if slot := linked_renewals.slots[alice.UID+"\x00"+id]; slot != nil {
			return slot.count
		}
		return 0
	}
	ask := func(l *linked) chan error {
		done := make(chan error, 1)
		go func() {
			_, _, err := bluesky_xrpc(context.Background(), l, "GET", "com.atproto.server.getSession", nil, nil, "", nil)
			done <- err
		}()
		return done
	}
	// stall holds each refresh until the function it answers is called.
	stall := func() func() {
		channel := make(chan struct{})
		fake.lock.Lock()
		fake.stall = channel
		fake.lock.Unlock()
		var once sync.Once
		release := func() { once.Do(func() { close(channel) }) }
		t.Cleanup(release)
		return release
	}

	// Two copies read before their session expires, on a server whose
	// refresh token renews once, the account still marked by an earlier
	// refusal. The first renews, and while its refresh is under way the
	// second meets the expiry too and waits its turn; without one, its
	// refresh would be the server's second, and it is let go after a while.
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"error": "refused before"}); err != nil {
		t.Fatal(err)
	}
	first, second := stored(), stored()
	fake.lock.Lock()
	fake.expired, fake.once = true, true
	fake.lock.Unlock()
	refreshes, signins := counts()
	release := stall()
	one := ask(first)
	wait(t, "CONTROL: the first copy's refresh", func() bool { r, _ := counts(); return r == refreshes+1 })
	two := ask(second)
	for deadline := time.Now().Add(2 * time.Second); renewing() < 2 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	release()
	if err := <-one; err != nil {
		t.Errorf("THE POINT: the first copy's request answered %v", err)
	}
	if err := <-two; err != nil {
		t.Errorf("THE POINT: the second copy's request answered %v", err)
	}
	if r, s := counts(); r-refreshes != 1 || s != signins {
		t.Errorf("THE POINT: the two copies' renewals asked for %d refreshes and %d sign-ins, want one refresh and no sign-in", r-refreshes, s-signins)
	}
	if l := stored(); l.get("token") != "a2" || l.get("refresh") != "r2" || l.get("error") != "" {
		t.Errorf("THE POINT: the account holds %q / %q, marked %q, want the session renewed, a2 / r2, and no mark", l.get("token"), l.get("refresh"), l.get("error"))
	}
	if second.get("token") != "a2" || second.get("refresh") != "r2" || second.get("error") != "" {
		t.Errorf("THE POINT: the second copy holds %q / %q, marked %q, want the session the first renewed", second.get("token"), second.get("refresh"), second.get("error"))
	}

	// A copy renewing while the account is linked again with another
	// session, its refresh answered after the link.
	if err := db_user(alice, "user").account_data_set(id, map[string]any{"token": "a1", "refresh": "r1"}); err != nil {
		t.Fatal(err)
	}
	third := stored()
	fake.lock.Lock()
	fake.expired, fake.refused = true, false
	fake.lock.Unlock()
	refreshes, _ = counts()
	release = stall()
	done := ask(third)
	wait(t, "CONTROL: the third copy's refresh", func() bool { r, _ := counts(); return r == refreshes+1 })
	if again := link(bluesky_fake_session{access: "a3", refresh: "r3"}); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	release()
	if err := <-done; err != nil {
		t.Errorf("THE POINT: the request of the copy renewing across the link answered %v", err)
	}
	if l := stored(); l.get("token") != "a3" || l.get("refresh") != "r3" {
		t.Errorf("THE POINT: the renewal under way left the account %q / %q, want the new link's a3 / r3", l.get("token"), l.get("refresh"))
	}
	if third.get("token") != "a3" || third.get("refresh") != "r3" {
		t.Errorf("THE POINT: the copy renewing across the link went on with %q / %q, want the new link's a3 / r3", third.get("token"), third.get("refresh"))
	}
	// The session the renewal brought, which no row holds, is ended on the
	// server, as the link ended the one it replaced.
	linked_endings.Wait()
	fake.lock.Lock()
	deleted := strings.Join(fake.deleted, ", ")
	fake.lock.Unlock()
	if !strings.Contains(deleted, "r1") || !strings.Contains(deleted, "r2") {
		t.Errorf("THE POINT: the sessions deleted were %q, want the one the link replaced, r1, and the one the renewal brought, r2", deleted)
	}
	if strings.Contains(deleted, "r3") {
		t.Errorf("THE POINT: the sessions deleted were %q, which ends the new link's own, r3", deleted)
	}
}

// TestBlueskyRenewalOutlivesItsRequest: a renewal ran on its request's
// context, so a request given up while its refresh was under way, by its
// caller or its deadline, cut the refresh short after the server had answered
// it, and the account kept the refresh token it had spent. The renewal runs
// to its end and keeps what it brought.
func TestBlueskyRenewalOutlivesItsRequest(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	account := decoded(t)(api_account_link(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
	linked_endings.Wait()
	id, _ := account["id"].(string)
	l := linked_get(alice, id)
	if l == nil || l.get("refresh") != "r1" {
		t.Fatalf("CONTROL: the link holds %v", l)
	}
	stall := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(stall) }) }
	t.Cleanup(release)
	fake.lock.Lock()
	fake.expired, fake.stall = true, stall
	refreshes := fake.refreshes
	fake.lock.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := bluesky_xrpc(ctx, l, "GET", "com.atproto.server.getSession", nil, nil, "", nil)
		done <- err
	}()
	wait(t, "CONTROL: the request's refresh", func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.refreshes == refreshes+1
	})
	cancel()
	release()
	<-done
	if stored := linked_get(alice, id); stored.get("token") != "a2" || stored.get("refresh") != "r2" || stored.get("error") != "" {
		t.Errorf("THE POINT: the request given up during its refresh left the account %q / %q, marked %q, want the renewal's a2 / r2", stored.get("token"), stored.get("refresh"), stored.get("error"))
	}
}

// TestBlueskyRefreshForAnotherAccount: an app-password refresh answered with a
// session for another account was kept as the account's own, where a sign-in
// so answered is refused. That session is ended, and the account signs in
// again with its password.
func TestBlueskyRefreshForAnotherAccount(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	account := decoded(t)(api_account_link(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
	linked_endings.Wait()
	id, _ := account["id"].(string)
	fake.lock.Lock()
	fake.expired, fake.stranger, fake.deleted = true, "did:plc:someoneelse", nil
	fake.issue = bluesky_fake_session{access: "a5", refresh: "r5"}
	signins := fake.signins
	fake.lock.Unlock()
	if _, _, err := bluesky_xrpc(context.Background(), linked_get(alice, id), "GET", "com.atproto.server.getSession", nil, nil, "", nil); err != nil {
		t.Fatalf("CONTROL: the request answered %v, want it made after signing in again", err)
	}
	linked_endings.Wait()
	if l := linked_get(alice, id); l.get("token") != "a5" || l.get("refresh") != "r5" || l.get("error") != "" {
		t.Errorf("THE POINT: the account holds %q / %q, marked %q, want the sign-in's a5 / r5, not the other account's a2 / r2", l.get("token"), l.get("refresh"), l.get("error"))
	}
	fake.lock.Lock()
	deleted, signed := strings.Join(fake.deleted, ", "), fake.signins-signins
	fake.lock.Unlock()
	if !strings.Contains(deleted, "r2") {
		t.Errorf("THE POINT: the sessions deleted were %q, want the other account's, r2, ended", deleted)
	}
	if signed != 1 {
		t.Errorf("CONTROL: the account signed in %d times, want once", signed)
	}
}

// TestBlueskyExpired: every 401 was taken for a session run out, so a request
// answered that its account was deactivated, or that it went with no token
// or a proof the server would not take, spent a renewal; and a token the
// server could not verify was not renewed. A renewal follows only the
// answers a data server gives a token it no longer takes.
func TestBlueskyExpired(t *testing.T) {
	for _, c := range []struct {
		status  int
		error   string
		expired bool
	}{
		{400, "ExpiredToken", true},
		{400, "InvalidToken", true},
		{401, "invalid_token", true},
		{401, "ExpiredToken", true},
		{401, "AuthMissing", false},
		{401, "AuthenticationRequired", false},
		{401, "invalid_dpop_proof", false},
		{401, "AccountDeactivated", false},
		{401, "AccountTakedown", false},
		{401, "InvalidToken", false},
		{400, "invalid_token", false},
		{400, "InvalidRequest", false},
		{403, "ExpiredToken", false},
		{500, "InternalServerError", false},
	} {
		if got := bluesky_expired(c.status, []byte(json_encode(map[string]any{"error": c.error}))); got != c.expired {
			t.Errorf("THE POINT: a %d %s is taken for a token no longer good: %v, want %v", c.status, c.error, got, c.expired)
		}
	}
	if bluesky_expired(401, []byte("<html>Unauthorized</html>")) {
		t.Error("THE POINT: a 401 page of a proxy's own is taken for a token no longer good")
	}
}

// TestBlueskyRenewalTakesUpTheRow: a copy taking up the session of an
// account linked again took only its tokens, so it went on sending them, and
// later its refresh token, to the data server the account had left; a
// refusal of a copy's session that a link made meanwhile had ended reported
// the account signed out; and copies waiting behind a refused renewal each
// spent a refresh and a sign-in again. A copy takes up the row whole, the old
// server given nothing of the new session; a refusal across a link takes up
// the link's session; and a refusal kept while a copy waited is not tried
// again.
func TestBlueskyRenewalTakesUpTheRow(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	thread := linked_thread_plain(alice)
	fn := sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	link := func(issue bluesky_fake_session) string {
		t.Helper()
		fake.lock.Lock()
		fake.issue = issue
		fake.lock.Unlock()
		account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("bluesky")}, linked_kwargs("handle", fake.handle, "password", "app-pass")))
		linked_endings.Wait()
		id, _ := account["id"].(string)
		return id
	}
	id := link(bluesky_fake_session{})
	stored := func() *linked {
		t.Helper()
		l := linked_get(alice, id)
		if l == nil {
			t.Fatal("CONTROL: the account is gone")
		}
		return l
	}
	server := stored().get("server")
	counts := func() (int, int) {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.refreshes, fake.signins
	}
	renewing := func() int {
		linked_renewals.Lock()
		defer linked_renewals.Unlock()
		if slot := linked_renewals.slots[alice.UID+"\x00"+id]; slot != nil {
			return slot.count
		}
		return 0
	}
	ask := func(l *linked) chan error {
		done := make(chan error, 1)
		go func() {
			_, _, err := bluesky_xrpc(context.Background(), l, "GET", "com.atproto.server.getSession", nil, nil, "", nil)
			done <- err
		}()
		return done
	}
	stall := func() func() {
		channel := make(chan struct{})
		fake.lock.Lock()
		fake.stall = channel
		fake.lock.Unlock()
		var once sync.Once
		release := func() { once.Do(func() { close(channel) }) }
		t.Cleanup(release)
		return release
	}
	reset := func(values map[string]any) {
		t.Helper()
		row := map[string]any{"token": "a1", "refresh": "r1", "pds": fake.server.URL, "server": server, "password": "app-pass", "error": nil}
		maps.Copy(row, values)
		if err := db.account_data_set(id, row); err != nil {
			t.Fatal(err)
		}
	}

	// The account linked again on another data server while a copy's request
	// is under way at the old one, which answers it expired.
	old := stored()
	reset(map[string]any{"token": "a9", "refresh": "r9", "pds": "https://elsewhere.invalid", "server": "elsewhere.invalid"})
	fake.lock.Lock()
	fake.expired, fake.presented = true, nil
	fake.lock.Unlock()
	refreshes, _ := counts()
	<-ask(old)
	fake.lock.Lock()
	presented := strings.Join(fake.presented, ", ")
	fake.lock.Unlock()
	if strings.Contains(presented, "a9") {
		t.Errorf("THE POINT: the data server the account left was given %q, which holds the new link's token", presented)
	}
	if r, _ := counts(); r != refreshes {
		t.Errorf("THE POINT: the copy refreshed %d times at the data server the account left, want none", r-refreshes)
	}
	if old.get("pds") != "https://elsewhere.invalid" || old.get("token") != "a9" || old.get("refresh") != "r9" {
		t.Errorf("THE POINT: the copy went on with %q at %q, want the new link's a9 / r9 at its own data server", old.get("token"), old.get("pds"))
	}

	// A copy whose refresh is under way while the account is linked again,
	// the link ending the session the server then refuses, with the password.
	reset(nil)
	third := stored()
	fake.lock.Lock()
	fake.expired, fake.refused, fake.failing = true, true, nil
	fake.lock.Unlock()
	refreshes, _ = counts()
	release := stall()
	done := ask(third)
	wait(t, "CONTROL: the copy's refresh", func() bool { r, _ := counts(); return r == refreshes+1 })
	if again := link(bluesky_fake_session{access: "a3", refresh: "r3"}); again != id {
		t.Fatalf("CONTROL: linking again made account %q, want %q", again, id)
	}
	fake.lock.Lock()
	fake.failing = map[string]int{"signin": 401}
	fake.lock.Unlock()
	release()
	if err := <-done; err != nil {
		t.Errorf("THE POINT: the copy refused across the link answered %v, want its request made with the link's session", err)
	}
	if l := stored(); l.get("token") != "a3" || l.get("refresh") != "r3" || l.get("error") != "" {
		t.Errorf("THE POINT: the account holds %q / %q, marked %q, want the new link's a3 / r3 unmarked", l.get("token"), l.get("refresh"), l.get("error"))
	}
	if third.get("token") != "a3" {
		t.Errorf("THE POINT: the copy went on with %q, want the new link's a3", third.get("token"))
	}

	// Two copies on an account the server no longer takes, with no password
	// to sign in again: the second waits behind the first's renewal, which
	// is refused.
	reset(map[string]any{"password": nil})
	first, second := stored(), stored()
	fake.lock.Lock()
	fake.expired, fake.refused, fake.failing = true, true, nil
	fake.lock.Unlock()
	refreshes, signins := counts()
	release = stall()
	one := ask(first)
	wait(t, "CONTROL: the first copy's refresh", func() bool { r, _ := counts(); return r == refreshes+1 })
	two := ask(second)
	wait(t, "CONTROL: the second copy waiting its turn", func() bool { return renewing() == 2 })
	release()
	if err := <-one; !errors.Is(err, linked_signed_out) {
		t.Errorf("CONTROL: the first copy's request answered %v, want the account signed out", err)
	}
	if err := <-two; !errors.Is(err, linked_signed_out) {
		t.Errorf("THE POINT: the second copy's request answered %v, want the account signed out", err)
	}
	if r, s := counts(); r-refreshes != 1 || s != signins {
		t.Errorf("THE POINT: the copies asked for %d refreshes and %d sign-ins, want the first copy's one refresh alone", r-refreshes, s-signins)
	}
	if l := stored(); l.get("error") == "" {
		t.Error("CONTROL: the refused account is not marked")
	}
}

// TestBlueskyOAuthRenewalAnswers: an OAuth refresh answered with tokens for
// another account failed as one that may pass, renewed again by every
// request, where a password sign-in for another account signs the account
// out; and an answer with no token, tokens for another account or a failure
// of the server all failed as "the token refresh failed with status N",
// hiding what was wrong. Tokens for another account are a refusal, which
// marks the account; an answer that names no account, holds no token or
// fails at the server may pass, each saying so, with what the server said,
// unless it replaced the refresh token, which leaves the account none to
// renew with; a session an answer brought that is not kept is ended; a
// renewal that goes through ends any mark of the account refused, and keeps
// the refresh token held where the answer gives none.
func TestBlueskyOAuthRenewalAnswers(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	_, private, err := key_generate(key_p256)
	if err != nil {
		t.Fatal(err)
	}
	key, err := bluesky_session_key(private)
	if err != nil {
		t.Fatal(err)
	}
	jwk := bluesky_jwk(&key.PublicKey)
	fake.lock.Lock()
	fake.thumbprint = fmt.Sprint(jwk["x"], jwk["y"])
	fake.lock.Unlock()
	db := db_user(alice, "user")
	held := map[string]any{"id": fake.did, "did": fake.did, "handle": fake.handle, "pds": fake.server.URL, "server": fake.handle, "oauth": true, "token": "at1", "refresh": "rt1", "key": private, "client": "https://example.com/oauth/client-metadata.json", "issuer": fake.server.URL}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('oauth', 'bluesky', 'Alice', ?, ?, 1, 1, 1)", fake.handle, json_encode(held))
	grant := func(changes map[string]any) map[string]any {
		answer := map[string]any{"access_token": "at2", "refresh_token": "rt2", "token_type": "DPoP", "sub": fake.did, "scope": bluesky_scope, "expires_in": 3600}
		for key, value := range changes {
			if value == nil {
				delete(answer, key)
			} else {
				answer[key] = value
			}
		}
		return answer
	}
	// renew asks with the account's expired token, the server answering its
	// refresh as given, and answers the account as its row holds it after.
	renew := func(failing map[string]int, fault string, answer map[string]any) (*linked, error) {
		t.Helper()
		fake.lock.Lock()
		fake.expired, fake.failing, fake.fault, fake.grant = true, failing, fault, answer
		fake.lock.Unlock()
		l := linked_get(alice, "oauth")
		if l == nil {
			t.Fatal("CONTROL: the account is linked")
		}
		err := bluesky_verify(context.Background(), l)
		return linked_get(alice, "oauth"), err
	}

	// Only invalid_grant refuses the refresh token: a proof, client assertion
	// or request the server will not take may pass. An answer that is not
	// kept has the tokens it brought ended, but never one the account holds;
	// where it replaced the refresh token the account cannot renew again.
	for _, c := range []struct {
		name    string
		failing map[string]int
		fault   string
		answer  map[string]any
		refused bool
		cause   string
		ended   string
	}{
		{"a server error", map[string]int{"refresh": 502}, "", nil, false, "UpstreamFailure", ""},
		{"a 400 of the server's own", map[string]int{"refresh": 400}, "", nil, false, "UpstreamFailure", ""},
		{"a proof the server will not take", map[string]int{"refresh": 400}, "invalid_dpop_proof", nil, false, "invalid_dpop_proof", ""},
		{"a client assertion the server will not take", map[string]int{"refresh": 401}, "invalid_client", nil, false, "invalid_client", ""},
		{"a refusal", map[string]int{"refresh": 400}, "invalid_grant", nil, true, "invalid_grant", ""},
		{"no token", nil, "", grant(map[string]any{"access_token": nil, "refresh_token": nil}), false, "answered no token", ""},
		{"no token, the refresh token replaced", nil, "", grant(map[string]any{"access_token": nil}), true, "answered no token", "rt2"},
		{"no account", nil, "", grant(map[string]any{"sub": nil, "refresh_token": nil}), false, "named no account", "at2"},
		{"no account, the refresh token answered again", nil, "", grant(map[string]any{"sub": nil, "refresh_token": "rt1"}), false, "named no account", "at2"},
		{"no account, the refresh token replaced", nil, "", grant(map[string]any{"sub": nil}), true, "named no account", "rt2, at2"},
		{"another account", nil, "", grant(map[string]any{"sub": "did:plc:someoneelse"}), true, "another account", "rt2, at2"},
	} {
		if err := db.account_data_set("oauth", map[string]any{"token": "at1", "refresh": "rt1", "error": nil}); err != nil {
			t.Fatal(err)
		}
		fake.lock.Lock()
		fake.revoked = nil
		fake.lock.Unlock()
		l, err := renew(c.failing, c.fault, c.answer)
		linked_endings.Wait()
		fake.lock.Lock()
		var ended []string
		for _, revoked := range fake.revoked {
			ended = append(ended, strings.Fields(revoked)[0])
		}
		fake.lock.Unlock()
		if strings.Join(ended, ", ") != c.ended {
			t.Errorf("THE POINT (%s): the tokens revoked were %q, want %q", c.name, strings.Join(ended, ", "), c.ended)
		}
		if err == nil {
			t.Errorf("CONTROL (%s): the renewal went through", c.name)
			continue
		}
		if errors.Is(err, linked_signed_out) != c.refused || (l.get("error") != "") != c.refused {
			t.Errorf("THE POINT (%s): answered %v and marked %q, want refused %v", c.name, err, l.get("error"), c.refused)
		}
		if !strings.Contains(err.Error(), c.cause) {
			t.Errorf("THE POINT (%s): answered %q, which does not say %q", c.name, err, c.cause)
		}
		if l.get("token") != "at1" || l.get("refresh") != "rt1" {
			t.Errorf("THE POINT (%s): the account went on with %q / %q, want at1 / rt1 kept", c.name, l.get("token"), l.get("refresh"))
		}
	}

	// The account marked by the last refusal, a renewal that goes through
	// ends the mark. The fake's resource and authorization servers share its
	// host, each with a nonce of its own, as a self-hosted data server may:
	// the request renewed after the refresh, whose answer left the
	// authorization server's nonce, is asked for the resource server's again,
	// and THE POINT: it may give it.
	l, err := renew(nil, "", nil)
	if err != nil || l.get("token") != "at2" || l.get("refresh") != "rt2" {
		t.Fatalf("THE POINT: the renewed request answered %v and left %q / %q, want it made, with at2 / rt2", err, l.get("token"), l.get("refresh"))
	}
	if l.get("error") != "" {
		t.Errorf("THE POINT: a renewal that went through left the account marked %q", l.get("error"))
	}

	// An answer that leaves the refresh token out keeps the one held, which
	// the server did not replace.
	if err := db.account_data_set("oauth", map[string]any{"token": "at1", "refresh": "rt1"}); err != nil {
		t.Fatal(err)
	}
	l, err = renew(nil, "", grant(map[string]any{"refresh_token": nil}))
	if err != nil || l.get("token") != "at2" {
		t.Fatalf("CONTROL: the renewal answered %v and left the token %q, want at2", err, l.get("token"))
	}
	if l.get("refresh") != "rt1" {
		t.Errorf("THE POINT: an answer with no refresh token left the account's %q, want rt1 kept", l.get("refresh"))
	}
}

// TestBlueskyClientDocument: the client document and the keys are served over
// HTTPS on each domain the server serves, naming that domain and the redirect
// the ceremony uses there; over plain HTTP or on a host the server does not
// serve they are not found.
func TestBlueskyClientDocument(t *testing.T) {
	create_linked_test_env(t)
	e := bluesky_client_engine()
	host := "https://example.com"
	fetch := func(path string) (int, map[string]any) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", host+path, nil)
		e.handler(c)
		var body map[string]any
		json_decode(w.Body.Bytes(), &body)
		return w.Code, body
	}
	status, document := fetch("/oauth/client-metadata.json")
	if status != 200 || document["client_id"] != "https://example.com/oauth/client-metadata.json" || document["token_endpoint_auth_method"] != "private_key_jwt" || document["dpop_bound_access_tokens"] != true || document["jwks_uri"] != "https://example.com/oauth/jwks.json" {
		t.Errorf("client document = %d %v", status, document)
	}
	if redirects, _ := document["redirect_uris"].([]any); len(redirects) != 1 || redirects[0] != "https://example.com/_/auth/oauth/bluesky/callback" {
		t.Errorf("redirects = %v", document["redirect_uris"])
	}
	status, keys := fetch("/oauth/jwks.json")
	list, _ := keys["keys"].([]any)
	if status != 200 || len(list) != 1 {
		t.Fatalf("jwks = %d %v", status, keys)
	}
	key := list[0].(map[string]any)
	client, _ := bluesky_client_key("https://example.com")
	if key["kty"] != "EC" || key["crv"] != "P-256" || key["kid"] != bluesky_kid(&client.PublicKey) || key["alg"] != "ES256" {
		t.Errorf("key = %v", key)
	}
	if again, _ := bluesky_client_key("https://EXAMPLE.com/oauth/client-metadata.json"); again.D.Cmp(client.D) != 0 {
		t.Error("the client key changed between reads, or the client id's host has another")
	}
	// Another domain the server serves publishes its own document and its
	// own key: the two key sets do not show the domains share a server.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	host = "https://other.example"
	if status, document := fetch("/oauth/client-metadata.json"); status != 200 || document["client_id"] != "https://other.example/oauth/client-metadata.json" {
		t.Errorf("THE POINT: the client document on another served domain = %d %v", status, document)
	}
	status, keys = fetch("/oauth/jwks.json")
	list, _ = keys["keys"].([]any)
	other, _ := bluesky_client_key("https://other.example/oauth/client-metadata.json")
	if status != 200 || len(list) != 1 || other == nil || list[0].(map[string]any)["kid"] != bluesky_kid(&other.PublicKey) {
		t.Fatalf("jwks on another served domain = %d %v", status, keys)
	}
	if list[0].(map[string]any)["kid"] == key["kid"] || other.D.Cmp(client.D) == 0 {
		t.Error("THE POINT: two served domains publish the same client key")
	}
	if _, err := bluesky_client_key(""); err == nil {
		t.Error("a client key for no host")
	}
	// A name a wildcard row matches, and a domain registered but not
	// verified, are answered as a host the server does not serve, and no key
	// is made for them: any name under a wildcard would otherwise mint one.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.wild.example', 1, 1, 1), ('unverified.example', 0, 1, 1)")
	for _, host = range []string{"https://x.wild.example", "https://unverified.example"} {
		for _, path := range []string{"/oauth/jwks.json", "/oauth/client-metadata.json"} {
			if status, _ := fetch(path); status != 404 {
				t.Errorf("THE POINT: %s at %s = %d, want none", path, host, status)
			}
		}
	}
	if minted, _ := networks_database().exists("select 1 from keys where name in ('bluesky-client x.wild.example', 'bluesky-client unverified.example')"); minted {
		t.Error("THE POINT: a client key was made for a host the server does not serve by a row of its own")
	}
	for _, host = range []string{"http://example.com", "https://elsewhere.example"} {
		if status, _ := fetch("/oauth/client-metadata.json"); status != 404 {
			t.Errorf("THE POINT: at %s: %d, want none", host, status)
		}
	}
}

// TestBlueskyClientPublicURL: the public URL the owner set names the client
// on its own host alone - reached through a proxy there, so over plain HTTP -
// and with no request at hand, as for a session from before each kept its
// client id; another domain the server serves publishes the document naming
// itself, so no client id shows the two share a server.
func TestBlueskyClientPublicURL(t *testing.T) {
	create_linked_test_env(t)
	setting_set("oauth_public_url", "https://a.example:8443/")
	t.Cleanup(func() { setting_set("oauth_public_url", "") })
	e := bluesky_client_engine()
	fetch := func(address string) (int, map[string]any) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", address, nil)
		e.handler(c)
		var body map[string]any
		json_decode(w.Body.Bytes(), &body)
		return w.Code, body
	}
	if status, document := fetch("https://example.com/oauth/client-metadata.json"); status != 200 || document["client_id"] != "https://example.com/oauth/client-metadata.json" {
		t.Errorf("THE POINT: the client document on another served domain = %d %v, want it naming that domain", status, document)
	}
	if status, document := fetch("http://a.example/oauth/client-metadata.json"); status != 200 || document["client_id"] != "https://a.example:8443/oauth/client-metadata.json" {
		t.Errorf("THE POINT: the client document on the public URL's host = %d %v, want it naming the public URL", status, document)
	}
	if base := bluesky_client_base(nil); base != "https://a.example:8443" {
		t.Errorf("with no request at hand = %q, want the public URL", base)
	}
	if client := bluesky_client_of(&linked{data: map[string]any{}}); client != "https://a.example:8443/oauth/client-metadata.json" {
		t.Errorf("a session that kept no client id = %q, want the public URL's", client)
	}
}

// TestBlueskySessionWithoutClient: an OAuth session from before each kept
// its client id, on a server with no public URL set for OAuth, has no client
// to renew or end it as: its renewal asks the user to link the account again
// (linked_signed_out) rather than failing with an error that says nothing,
// and no revocation is sent; with its client id it is revoked, its refresh
// token and its access token, at the authorization server that granted them
// alone, and renewed there alone.
func TestBlueskySessionWithoutClient(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	_, private, err := key_generate(key_p256)
	if err != nil {
		t.Fatal(err)
	}
	l := &linked{user: alice, id: "old", kind: "bluesky", data: map[string]any{"oauth": true, "token": "at1", "refresh": "rt1", "key": private, "pds": fake.server.URL, "server": fake.server.URL}}
	if err := bluesky_renew_oauth(context.Background(), l); err != linked_signed_out {
		t.Errorf("THE POINT: renewing a session with no client id = %v, want linked_signed_out", err)
	}
	revoked := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.revokes
	}
	bluesky_forget(context.Background(), l)
	if n := revoked(); n != 0 {
		t.Errorf("THE POINT: a session with no client id was revoked as some client: %d", n)
	}
	l.data["client"] = "https://example.com/oauth/client-metadata.json"
	l.data["issuer"] = "https://elsewhere.example"
	bluesky_forget(context.Background(), l)
	if n := revoked(); n != 0 {
		t.Errorf("THE POINT: a session's tokens went to an authorization server other than the one that granted them: %d revocations", n)
	}
	l.data["issuer"] = fake.server.URL
	bluesky_forget(context.Background(), l)
	if n := revoked(); n != 2 {
		t.Errorf("CONTROL: a session with its client id was revoked %d times, want 2: its refresh token and its access token", n)
	}

	// Its refresh token is renewed only at the server that granted it.
	refreshes := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.refreshes
	}
	l.data["issuer"] = "https://elsewhere.example"
	if err := bluesky_renew_oauth(context.Background(), l); !errors.Is(err, linked_signed_out) || !strings.Contains(fmt.Sprint(err), "elsewhere.example") || refreshes() != 0 {
		t.Errorf("THE POINT: renewing a session granted elsewhere = %v with %d refreshes sent, want linked_signed_out naming the server it was granted at, and none", err, refreshes())
	}
	l.data["issuer"] = fake.server.URL
	bluesky_renew_oauth(context.Background(), l)
	if n := refreshes(); n != 1 {
		t.Errorf("CONTROL: renewing at the server that granted the session sent %d refreshes, want 1", n)
	}
}

// TestNetworkStepUpBluesky: a Bluesky account linked as a way to sign in
// confirms its user's identity from its DID: the consent is its own
// authorization server's, the callback must come from that issuer, the
// factor accrues in the session that began the step-up and only when the
// consent is finished in that session's browser, and the session the
// exchange minted is revoked, since the step-up keeps nothing.
func TestNetworkStepUpBluesky(t *testing.T) {
	alice, fake := bluesky_test_setup(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists verifications (oauth integer not null, user text not null, last integer not null, primary key (oauth, user))")
	sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'bluesky', ?, ?, 1, 'Alice', ?)", alice.UID, fake.did, alice.Username, now())
	browser := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "", "")}
	stranger := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "", "")}
	began := session_hash(browser.Value)

	begin := func(challenge string) {
		t.Helper()
		thread := &sl.Thread{}
		thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
		thread.SetLocal("user", alice)
		thread.SetLocal("session", began)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "https://example.com/settings/-/user/account/oauth/verify/begin", nil)
		thread.SetLocal("action", &Action{web: c})
		fn := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
		v, err := api_user_oauth_verify_begin(thread, fn, sl.Tuple{sl.String("bluesky"), sl.String(challenge)}, nil)
		if err != nil {
			t.Fatalf("THE POINT: the step-up through the linked Bluesky account did not begin: %v", err)
		}
		answer, _, _ := v.(*sl.Dict).Get(sl.String("url"))
		consent, err := url.Parse(string(answer.(sl.String)))
		if err != nil || consent.Path != "/authorize" || consent.Query().Get("request_uri") == "" {
			t.Fatalf("consent = %v", answer)
		}
	}
	proved := func(challenge string) bool {
		found, _ := sessions.exists("select 1 from ceremonies where challenge=? and type='reauthentication_oauth' and user=?", []byte(challenge), alice.UID)
		return found
	}
	revoked := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.revokes
	}

	// From another issuer, nothing is proved and no session was minted.
	wrong := oauth_challenge(random_alphanumeric(64))
	begin(wrong)
	state, _ := oauth_only_ceremony(t)
	network_login_callback("bluesky", "state="+state+"&code=code-1&iss=https://evil.example", browser)
	if proved(wrong) || revoked() != 0 {
		t.Errorf("a callback from another issuer: proved %v, revocations %d", proved(wrong), revoked())
	}

	first := oauth_challenge(random_alphanumeric(64))
	begin(first)
	state, st := oauth_only_ceremony(t)
	if st.Mode != "reauthentication" || st.Identifier != fake.did {
		t.Fatalf("ceremony = %+v", st)
	}
	r := network_login_callback("bluesky", "state="+state+"&code=code-1&iss="+url.QueryEscape(fake.server.URL), browser)
	if r.Code != http.StatusOK || !strings.Contains(r.Body.String(), "mochi-oauth-done") {
		t.Fatalf("callback: %d %q", r.Code, r.Body.String())
	}
	if !proved(first) {
		t.Error("THE POINT: the linked Bluesky account's consent stored no proof")
	}
	if accrued, _ := sessions.exists("select 1 from reauthentication where user=? and session=? and methods like '%oauth%'", alice.UID, began); !accrued {
		t.Error("the factor did not accrue in the session that began the step-up")
	}
	if revoked() != 2 {
		t.Errorf("THE POINT: %d revocations after a step-up, want 2: the session's refresh token and its access token", revoked())
	}

	// The consent finished in a browser holding another of the user's
	// sessions proves nothing to the session that began the step-up.
	elsewhere := oauth_challenge(random_alphanumeric(64))
	begin(elsewhere)
	state, _ = oauth_only_ceremony(t)
	network_login_callback("bluesky", "state="+state+"&code=code-1&iss="+url.QueryEscape(fake.server.URL), stranger)
	if revoked() != 4 {
		t.Fatalf("the consent finished elsewhere was not exchanged: %d revocations, want 4", revoked())
	}
	if proved(elsewhere) {
		t.Error("THE POINT: a consent finished in another session's browser proved the beginning session")
	}
}
