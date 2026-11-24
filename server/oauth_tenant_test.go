// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"golang.org/x/oauth2"
)

// tenant_server stands in for a Microsoft multi-tenant endpoint: its discovery
// document, fetched at <url>/common/v2.0, names an issuer that is not that URL,
// and it signs ID tokens with the key it publishes.
func tenant_server(t *testing.T) (*httptest.Server, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/common/v2.0/.well-known/openid-configuration":
			json.NewEncoder(w).Encode(map[string]any{
				"issuer":                                "https://login.microsoftonline.com/{tenantid}/v2.0",
				"authorization_endpoint":                server.URL + "/authorize",
				"token_endpoint":                        server.URL + "/token",
				"jwks_uri":                              server.URL + "/keys",
				"id_token_signing_alg_values_supported": []string{"RS256"},
			})
		case "/keys":
			json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
				"kty": "RSA", "kid": "k1", "alg": "RS256", "use": "sig",
				"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server, key
}

// tenant_token is an oauth2 token carrying an ID token with these claims.
func tenant_token(t *testing.T, key *rsa.PrivateKey, claims jwt.MapClaims) *oauth2.Token {
	t.Helper()
	signed := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	signed.Header["kid"] = "k1"
	raw, err := signed.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return (&oauth2.Token{AccessToken: "access"}).WithExtra(map[string]any{"id_token": raw})
}

// TestOauthMicrosoftMultiTenantDiscovery: discovery of a multi-tenant endpoint,
// whose issuer differs from its URL, succeeds, and each ID token is then held
// to the issuer its own tenant claim names.
func TestOauthMicrosoftMultiTenantDiscovery(t *testing.T) {
	server, key := tenant_server(t)
	issuer := server.URL + "/common/v2.0"
	t.Cleanup(func() {
		oidc_providers_mu.Lock()
		delete(oidc_providers, issuer)
		oidc_providers_mu.Unlock()
	})

	if _, err := oauth_oidc_provider(issuer, false); err == nil {
		t.Fatal("CONTROL: a pinned discovery accepted an issuer that is not its URL")
	}
	provider, err := oauth_oidc_provider(issuer, true)
	if err != nil {
		t.Fatalf("THE POINT: discovery of a multi-tenant endpoint failed: %v", err)
	}

	tenant := "72f988bf-86f1-41af-91ab-2d7cd011db47"
	claims := func(issued string, tid string) jwt.MapClaims {
		c := jwt.MapClaims{
			"iss": issued, "aud": "client", "sub": "subject", "nonce": "nonce",
			"email": "person@example.com", "name": "Person",
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
		}
		if tid != "" {
			c["tid"] = tid
		}
		return c
	}
	ctx := context.Background()

	profile, err := oauth_oidc_profile(ctx, provider, "client", tenant_token(t, key, claims(oauth_microsoft_issuer(tenant), tenant)), "nonce", true)
	if err != nil || profile.Subject != "subject" {
		t.Fatalf("THE POINT: a token from its own tenant was refused: %v", err)
	}
	for _, c := range []struct {
		name   string
		issued string
		tid    string
	}{
		{"an issuer naming another tenant", oauth_microsoft_issuer("9188040d-6c67-4c5b-b112-36a304b66dad"), tenant},
		{"an issuer elsewhere", "https://evil.example/" + tenant + "/v2.0", tenant},
		{"no tenant claim", oauth_microsoft_issuer(tenant), ""},
	} {
		if _, err := oauth_oidc_profile(ctx, provider, "client", tenant_token(t, key, claims(c.issued, c.tid)), "nonce", true); err == nil {
			t.Errorf("THE POINT: %s was accepted", c.name)
		}
	}

	// Only Microsoft's multi-tenant endpoints are tenanted; Google keeps the
	// library's issuer check whatever the Microsoft tenant is.
	test_data_directory(t)
	db_create()
	setting_set("oauth_microsoft_tenant", "common")
	if !oauth_issuer_tenanted("microsoft") || oauth_issuer_tenanted("google") {
		t.Errorf("tenanted: microsoft %v, google %v; want true, false", oauth_issuer_tenanted("microsoft"), oauth_issuer_tenanted("google"))
	}
	setting_set("oauth_microsoft_tenant", tenant)
	if oauth_issuer_tenanted("microsoft") {
		t.Error("a deployment pinned to one tenant skipped the library's issuer check")
	}
}
