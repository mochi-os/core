// Mochi server: Tests for the keys of hosted accounts
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
)

// TestKeyGenerateAndSign: each algorithm's key signs and verifies, a signature
// by another key does not, and a P-256 signature is 64 bytes with a low s and
// its public key round-trips through did:key.
func TestKeyGenerateAndSign(t *testing.T) {
	data := []byte("the quick brown fox")

	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(public, "-----BEGIN PUBLIC KEY-----") || !strings.HasPrefix(private, "-----BEGIN RSA PRIVATE KEY-----") {
		t.Errorf("RSA keys are not PEM: %q / %q", public[:30], private[:30])
	}
	signature, err := key_sign_rsa(private, data)
	if err != nil {
		t.Fatal(err)
	}
	if err := key_verify_rsa(public, data, signature); err != nil {
		t.Errorf("RSA signature should verify: %v", err)
	}
	if err := key_verify_rsa(public, []byte("other data"), signature); err == nil {
		t.Error("RSA signature over other data should not verify")
	}
	other_public, _, _ := key_generate(key_rsa)
	if err := key_verify_rsa(other_public, data, signature); err == nil {
		t.Error("RSA signature should not verify with another key")
	}

	did, ec_private, err := key_generate(key_p256)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(did, "did:key:zDn") {
		t.Errorf("a P-256 did:key begins did:key:zDn, got %q", did)
	}
	// Verified as production verifies a did:key: atcrypto's strict check,
	// which refuses a high s as the AT Protocol does.
	parsed, err := atcrypto.ParsePublicDIDKey(did)
	if err != nil {
		t.Fatalf("did:key does not parse: %v", err)
	}
	if parsed.DIDKey() != did {
		t.Error("did:key does not round-trip")
	}
	signature, err = key_sign_p256(ec_private, data)
	if err != nil {
		t.Fatal(err)
	}
	if len(signature) != 64 {
		t.Errorf("P-256 signature is %d bytes, want 64", len(signature))
	}
	if err := parsed.HashAndVerify(data, signature); err != nil {
		t.Errorf("P-256 signature should verify: %v", err)
	}
	if err := parsed.HashAndVerify([]byte("other"), signature); err == nil {
		t.Error("P-256 signature over other data should not verify")
	}
	// Half of all signatures come out with a high s before it is lowered, so
	// a run of them shows the lowering.
	order := elliptic.P256().Params().N
	for range 32 {
		signed, err := key_sign_p256(ec_private, data)
		if err != nil {
			t.Fatal(err)
		}
		if s := new(big.Int).SetBytes(signed[32:]); s.Cmp(new(big.Int).Rsh(order, 1)) > 0 {
			t.Fatal("THE POINT: key_sign_p256 wrote a high s")
		}
		if err := parsed.HashAndVerify(data, signed); err != nil {
			t.Fatalf("THE POINT: the strict verifier refused key_sign_p256's signature: %v", err)
		}
	}
	// The verifier refuses s flipped to its high form, so the check above
	// is the one a relay makes.
	high := append([]byte{}, signature...)
	s := new(big.Int).SetBytes(high[32:])
	s.Sub(order, s)
	s.FillBytes(high[32:])
	if err := parsed.HashAndVerify(data, high); err == nil {
		t.Error("a high-s signature should be refused")
	}
	if _, _, err := key_generate("dsa"); err == nil {
		t.Error("an unknown algorithm should be refused")
	}
}

// TestAccountKeys: a hosted account is created with its network's keys;
// replacing changes the signing key alone; a recovery key is stored
// public-only and returned once; deleting the account's keys clears them.
func TestAccountKeys(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f1', 'fediverse', '', '@alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")

	if err := keypairs_create(alice, "f1", "fediverse"); err != nil {
		t.Fatal(err)
	}
	if err := keypairs_create(alice, "b1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	fediverse := keypairs(alice, "f1")
	if len(fediverse) != 1 || fediverse[0].Kind != key_signing || fediverse[0].Algorithm != key_rsa {
		t.Errorf("a fediverse account has one RSA signing key: %+v", fediverse)
	}
	bluesky := keypairs(alice, "b1")
	if len(bluesky) != 2 || bluesky[0].Kind != key_rotation || bluesky[1].Kind != key_signing || bluesky[0].Algorithm != key_p256 {
		t.Errorf("a Bluesky account has P-256 rotation and signing keys: %+v", bluesky)
	}
	if keypairs_create(alice, "f1", "fediverse") != nil || len(keypairs(alice, "f1")) != 1 {
		t.Error("creating again keeps the existing key")
	}

	before := keypair_get(alice, "b1", key_signing).Public
	rotation := keypair_get(alice, "b1", key_rotation).Public
	if err := keypairs_replace(alice, "b1"); err != nil {
		t.Fatal(err)
	}
	if keypair_get(alice, "b1", key_signing).Public == before {
		t.Error("replacing should change the signing key")
	}
	if keypair_get(alice, "b1", key_rotation).Public != rotation {
		t.Error("replacing should keep the rotation key")
	}
	if err := keypairs_replace(alice, "nothing"); !refused(err, "errors.account_no_keys", "") {
		t.Errorf("an account without keys cannot be replaced: %v", err)
	}

	public, private, err := keypair_recovery()
	if err != nil {
		t.Fatal(err)
	}
	if keypair_get(alice, "b1", key_recovery) != nil {
		t.Error("a recovery key is kept before the identity lists it")
	}
	keypair_recovery_keep(alice, "b1", public)
	if !strings.HasPrefix(public, "did:key:z") || len(private) != 64 {
		t.Errorf("recovery key: public %q, private %d hex characters", public, len(private))
	}
	recovery := keypair_get(alice, "b1", key_recovery)
	if recovery == nil || recovery.Private != "" || recovery.Public != public {
		t.Errorf("the recovery key is kept public-only: %+v", recovery)
	}
	public2, _, _ := keypair_recovery()
	keypair_recovery_keep(alice, "b1", public2)
	if keypair_get(alice, "b1", key_recovery).Public != public2 || len(keypairs(alice, "b1")) != 3 {
		t.Error("a new recovery key replaces the last")
	}

	keypairs_delete(db, "b1")
	if len(keypairs(alice, "b1")) != 0 || len(keypairs(alice, "f1")) != 1 {
		t.Error("deleting an account's keys clears its keys alone")
	}
	accounts_hosted_remove(alice, "example.com", "alice")
	if len(keypairs(alice, "f1")) != 0 {
		t.Error("removing hosted accounts removes their keys")
	}
}

// TestKeyWritesAnswerTheirError: a write of an account's keys that fails is
// answered as its error, never a panic, which on a goroutine with no guard of
// its own would end the server.
func TestKeyWritesAnswerTheirError(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db := db_user(alice, "user")
	defer db.close()
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(alice, "b1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	key, err := keypair_next(alice, "b1")
	if err != nil {
		t.Fatal(err)
	}
	public, _, _ := keypair_recovery()
	db.exec("alter table keys rename to keys_away")
	defer db.exec("alter table keys_away rename to keys")
	for name, write := range map[string]func() error{
		"keypair_keep":               func() error { return keypair_keep(alice, key) },
		"keypair_pending_keep":       func() error { return keypair_pending_keep(alice, key) },
		"keypair_pending_forget":     func() error { return keypair_pending_forget(alice, "b1") },
		"keypair_recovery_keep":      func() error { return keypair_recovery_keep(alice, "b1", public) },
		"keypair_unconfirmed_keep":   func() error { return keypair_unconfirmed_keep(alice, "b1", public) },
		"keypair_unconfirmed_forget": func() error { return keypair_unconfirmed_forget(alice, "b1") },
	} {
		func() {
			defer func() {
				if fault := recover(); fault != nil {
					t.Errorf("THE POINT: %s panicked on a write that failed: %v", name, fault)
				}
			}()
			if err := write(); err == nil {
				t.Errorf("THE POINT: %s answered no error for a write that failed", name)
			}
		}()
	}
}

// TestKeysExportRestore: private keys leave the staged user.db for the secrets
// and come back on restore.
func TestKeysExportRestore(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f1', 'fediverse', '', '@alice@example.com', '{\"hosted\":true}', 1, 1)")
	if err := keypairs_create(alice, "f1", "fediverse"); err != nil {
		t.Fatal(err)
	}
	private := keypair_get(alice, "f1", key_signing).Private

	extracted, err := export_keys_extract(db)
	if err != nil {
		t.Fatal(err)
	}
	if len(extracted) != 1 || extracted[0].Account != "f1" || extracted[0].Kind != key_signing || extracted[0].Private != private {
		t.Fatalf("extracted = %+v", extracted)
	}
	if keypair_get(alice, "f1", key_signing).Private != "" {
		t.Error("the staged copy should carry no private key")
	}
	for _, k := range extracted {
		db.exec("update keys set private=? where account=? and kind=?", k.Private, k.Account, k.Kind)
	}
	if keypair_get(alice, "f1", key_signing).Private != private {
		t.Error("the private key should be back after restore")
	}
}

// TestSignatureSignVerify: a request signed as an account verifies against the
// key its keyId names; a tampered body, a stale date, a wrong key, an
// unsigned header set and a missing signature are refused.
func TestSignatureSignVerify(t *testing.T) {
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	key_id := "https://example.com/~abc#main-key"
	fetch := func(ctx context.Context, id string, fresh bool) (string, error) {
		if id == key_id {
			return public, nil
		}
		return "", fmt.Errorf("unknown key")
	}
	body := []byte(`{"type":"Follow"}`)
	sign := func(body []byte) *http.Request {
		r := httptest.NewRequest("POST", "https://remote.example/inbox", bytes.NewReader(body))
		r.Host = "remote.example"
		if err := signature_sign(r, key_id, private, body); err != nil {
			t.Fatal(err)
		}
		return r
	}

	r := sign(body)
	if got, err := signature_verify(context.Background(), r, body, fetch); err != nil || got != key_id {
		t.Errorf("a signed request should verify: %q, %v", got, err)
	}
	if !strings.Contains(r.Header.Get("Signature"), `headers="(request-target) host date digest"`) {
		t.Errorf("signed headers: %s", r.Header.Get("Signature"))
	}

	if _, err := signature_verify(context.Background(), sign(body), []byte(`{"type":"Delete"}`), fetch); err == nil {
		t.Error("a body that does not match the digest should be refused")
	}

	// Signed correctly, but thirteen hours ago: the date is part of what is
	// signed, so the stale request is re-signed with it rather than edited.
	stale := httptest.NewRequest("POST", "https://remote.example/inbox", bytes.NewReader(body))
	stale.Host = "remote.example"
	stale.Header.Set("Host", "remote.example")
	stale.Header.Set("Date", time.Now().Add(-13*time.Hour).UTC().Format(http.TimeFormat))
	stale_digest := sha256.Sum256(body)
	stale.Header.Set("Digest", "SHA-256="+base64.StdEncoding.EncodeToString(stale_digest[:]))
	stale_names := []string{"(request-target)", "host", "date", "digest"}
	stale_signature, _ := key_sign_rsa(private, []byte(signature_string(stale, stale_names)))
	stale.Header.Set("Signature", fmt.Sprintf(`keyId="%s",algorithm="rsa-sha256",headers="%s",signature="%s"`, key_id, strings.Join(stale_names, " "), base64.StdEncoding.EncodeToString(stale_signature)))
	if _, err := signature_verify(context.Background(), stale, body, fetch); err == nil {
		t.Error("a date outside the window should be refused")
	}

	wrong := sign(body)
	wrong.Header.Set("Signature", strings.Replace(wrong.Header.Get("Signature"), key_id, "https://example.com/~other#main-key", 1))
	if _, err := signature_verify(context.Background(), wrong, body, fetch); err == nil {
		t.Error("an unknown key should be refused")
	}

	other_public, _, _ := key_generate(key_rsa)
	if _, err := signature_verify(context.Background(), sign(body), body, func(context.Context, string, bool) (string, error) { return other_public, nil }); err == nil {
		t.Error("a signature by another key should be refused")
	}

	partial := httptest.NewRequest("GET", "https://remote.example/~abc", nil)
	partial.Host = "remote.example"
	partial.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	signature, _ := key_sign_rsa(private, []byte(signature_string(partial, []string{"date"})))
	partial.Header.Set("Signature", fmt.Sprintf(`keyId="%s",algorithm="rsa-sha256",headers="date",signature="%s"`, key_id, base64.StdEncoding.EncodeToString(signature)))
	if _, err := signature_verify(context.Background(), partial, nil, fetch); err == nil {
		t.Error("a signature that does not cover the request target and host should be refused")
	}

	none := httptest.NewRequest("GET", "https://remote.example/~abc", nil)
	if _, err := signature_verify(context.Background(), none, nil, fetch); err == nil {
		t.Error("a request with no signature should be refused")
	}
}

// TestSignatureHostIsTheRequestAuthority: on HTTP/2 a client sends a host
// field apart from :authority, Go leaves it in the headers, and both forms
// read the signed host from it before Request.Host, so a GET another server
// signed for a host of the attacker's verified on a request routed here.
func TestSignatureHostIsTheRequestAuthority(t *testing.T) {
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	key_id := "https://third.example/users/bob#main-key"
	fetch := func(ctx context.Context, id string, fresh bool) (string, error) {
		if id == key_id {
			return public, nil
		}
		return "", fmt.Errorf("unknown key")
	}
	ctx := context.Background()
	// arrived is a GET routed here, at mochi.example, carrying the host field
	// given beside its authority.
	arrived := func(host string) *http.Request {
		r := httptest.NewRequest("GET", "https://mochi.example/~abc/featured", nil)
		r.Host = "mochi.example"
		if host != "" {
			r.Header["Host"] = []string{host}
		}
		r.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		return r
	}
	cavage := func(r *http.Request, signed string) *http.Request {
		text := "(request-target): get /~abc/featured\nhost: " + signed + "\ndate: " + r.Header.Get("Date")
		signature, err := key_sign_rsa(private, []byte(text))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Signature", fmt.Sprintf(`keyId="%s",algorithm="rsa-sha256",headers="(request-target) host date",signature="%s"`, key_id, base64.StdEncoding.EncodeToString(signature)))
		return r
	}
	message := func(r *http.Request, signed string) *http.Request {
		signature_message_test_sign(r, "sig1", [][2]string{{"@method", "GET"}, {"host", signed}, {"@path", "/~abc/featured"}}, fmt.Sprintf(`;created=%d;keyid="%s"`, time.Now().Unix(), key_id), func(base []byte) []byte {
			signature, err := key_sign_rsa(private, base)
			if err != nil {
				t.Fatal(err)
			}
			return signature
		})
		return r
	}

	for name, sign := range map[string]func(*http.Request, string) *http.Request{"draft-cavage": cavage, "RFC 9421": message} {
		if _, err := signature_verify(ctx, sign(arrived("evil.example"), "evil.example"), nil, fetch); err == nil || !strings.Contains(err.Error(), "differs from the request's authority") {
			t.Errorf("THE POINT: %s: a signature for another host, its Host header beside this authority, was not refused for the header: %v", name, err)
		}
		if _, err := signature_verify(ctx, sign(arrived(""), "mochi.example"), nil, fetch); err != nil {
			t.Errorf("CONTROL: %s: a signature for this authority with no Host header: %v", name, err)
		}
		if _, err := signature_verify(ctx, sign(arrived("mochi.example"), "mochi.example"), nil, fetch); err != nil {
			t.Errorf("CONTROL: %s: a signature for this authority with its Host header: %v", name, err)
		}
	}

	// The signed host itself is the authority, whatever the header says.
	if got := signature_string(arrived("evil.example"), []string{"host"}); got != "host: mochi.example" {
		t.Errorf("THE POINT: draft-cavage signs the host as %q", got)
	}
	if got, err := signature_component(arrived("evil.example"), "host"); err != nil || got != "mochi.example" {
		t.Errorf("THE POINT: RFC 9421's host component is %q, %v", got, err)
	}
}

// signature_message_test_request is a POST of a body to
// https://remote.example/inbox, with its Content-Digest.
func signature_message_test_request(body []byte) *http.Request {
	r := httptest.NewRequest("POST", "https://remote.example/inbox", bytes.NewReader(body))
	r.Host = "remote.example"
	digest := sha256.Sum256(body)
	r.Header.Set("Content-Digest", "sha-256=:"+base64.StdEncoding.EncodeToString(digest[:])+":")
	return r
}

// signature_message_test_sign signs a request in the RFC 9421 form under a
// label, covering the components given, with the values given, in order, and
// the parameters given. The base is written out here as RFC 9421 section 2.5
// lays it out, not built by signature_base. The signature is added to any the
// request already carries.
func signature_message_test_sign(r *http.Request, label string, components [][2]string, parameters string, sign func([]byte) []byte) {
	names := make([]string, 0, len(components))
	lines := make([]string, 0, len(components)+1)
	for _, component := range components {
		names = append(names, `"`+component[0]+`"`)
		lines = append(lines, `"`+component[0]+`": `+component[1])
	}
	input := "(" + strings.Join(names, " ") + ")" + parameters
	lines = append(lines, `"@signature-params": `+input)
	r.Header.Add("Signature-Input", label+"="+input)
	r.Header.Add("Signature", label+"=:"+base64.StdEncoding.EncodeToString(sign([]byte(strings.Join(lines, "\n"))))+":")
}

// TestSignatureMessageVerify: a request signed in the RFC 9421 form, as
// WordPress and NodeBB sign, verifies against the key its keyid names by
// rsa-v1_5-sha256, by the key's type when no alg is given, by rsa-pss-sha512
// and by ed25519, its time from created or a covered Date, its digest SHA-256
// or SHA-512. A tampered signature, a tampered body, an expired signature, one
// created outside the window, one with no time, one not covering the body or
// the method and target, a repeated component, an alg the key does not suit
// and an unsupported alg (refused before any fetch) are refused; of several
// signatures, one that verifies admits the request.
func TestSignatureMessageVerify(t *testing.T) {
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	curve_public, curve_private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := x509.MarshalPKIXPublicKey(curve_public)
	curve_pem := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: encoded}))
	key_id := "https://remote.example/users/bob#main-key"
	curve_id := "https://remote.example/users/bob#ed25519-key"
	fetches := 0
	fetch := func(ctx context.Context, id string, fresh bool) (string, error) {
		fetches++
		switch id {
		case key_id:
			return public, nil
		case curve_id:
			return curve_pem, nil
		}
		return "", fmt.Errorf("unknown key")
	}
	ctx := context.Background()
	body := []byte(`{"type":"Follow"}`)
	now := time.Now().Unix()
	fresh := fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, now, key_id)
	pkcs := func(base []byte) []byte {
		signature, err := key_sign_rsa(private, base)
		if err != nil {
			t.Fatal(err)
		}
		return signature
	}
	standard := func(r *http.Request) [][2]string {
		return [][2]string{{"@method", "POST"}, {"@target-uri", "https://remote.example/inbox"}, {"content-digest", r.Header.Get("Content-Digest")}}
	}
	signed := func(components func(*http.Request) [][2]string, parameters string, sign func([]byte) []byte) *http.Request {
		r := signature_message_test_request(body)
		signature_message_test_sign(r, "sig1", components(r), parameters, sign)
		return r
	}
	refused := func(r *http.Request, body []byte, reason string, message string) {
		t.Helper()
		if _, err := signature_verify(ctx, r, body, fetch); err == nil || !strings.Contains(err.Error(), reason) {
			t.Errorf("%s: %v", message, err)
		}
	}

	r := signed(standard, fresh, pkcs)
	if got, err := signature_verify(ctx, r, body, fetch); err != nil || got != key_id {
		t.Errorf("an rsa-v1_5-sha256 signature over @method, @target-uri and content-digest should verify: %q, %v", got, err)
	}

	refused(signed(standard, fresh, func(base []byte) []byte {
		signature := pkcs(base)
		signature[0] ^= 1
		return signature
	}), body, "signature does not verify", "a tampered signature should be refused")

	refused(signed(standard, fresh, pkcs), []byte(`{"type":"Delete"}`), "content digest does not match the body", "a body that does not match the content digest should be refused")

	refused(signed(standard, fmt.Sprintf(`;created=%d;expires=%d;keyid="%s";alg="rsa-v1_5-sha256"`, now-60, now-30, key_id), pkcs), body, "signature expired", "an expired signature should be refused")

	refused(signed(standard, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, now-13*3600, key_id), pkcs), body, "created outside the signature window", "a signature created thirteen hours ago should be refused")

	refused(signed(standard, fmt.Sprintf(`;keyid="%s";alg="rsa-v1_5-sha256"`, key_id), pkcs), body, "signature has no time", "a signature with no created time and no Date should be refused")

	dated := signature_message_test_request(body)
	dated.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	signature_message_test_sign(dated, "sig1", append(standard(dated), [2]string{"date", dated.Header.Get("Date")}), fmt.Sprintf(`;keyid="%s";alg="rsa-v1_5-sha256"`, key_id), pkcs)
	if _, err := signature_verify(ctx, dated, body, fetch); err != nil {
		t.Errorf("a signature with no created time but a covered Date should verify: %v", err)
	}

	refused(signed(func(r *http.Request) [][2]string { return standard(r)[:2] }, fresh, pkcs), body, "signature does not cover the body", "a signature not covering the body's digest should be refused")

	refused(signed(func(r *http.Request) [][2]string { return standard(r)[2:] }, fresh, pkcs), body, "signature does not cover the method and target", "a signature not covering the method and target should be refused")

	refused(signed(func(r *http.Request) [][2]string { return append(standard(r), [2]string{"@method", "POST"}) }, fresh, pkcs), body, "component @method covered twice", "a component covered twice should be refused")

	if _, err := signature_verify(ctx, signed(standard, fmt.Sprintf(`;created=%d;keyid="%s"`, now, key_id), pkcs), body, fetch); err != nil {
		t.Errorf("a signature with no alg should verify by the RSA key's rsa-v1_5-sha256: %v", err)
	}

	refused(signed(standard, fmt.Sprintf(`;created=%d;keyid="%s";alg="ed25519"`, now, key_id), pkcs), body, "signature does not verify", "an alg the key does not suit should be refused")

	before := fetches
	refused(signed(standard, fmt.Sprintf(`;created=%d;keyid="%s";alg="hmac-sha256"`, now, key_id), pkcs), body, "unsupported signature algorithm", "an unsupported alg should be refused")
	if fetches != before {
		t.Errorf("an unsupported alg should be refused before the key is fetched: %d fetches", fetches-before)
	}

	pss := func(base []byte) []byte {
		key, err := key_rsa_private(private)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha512.Sum512(base)
		signature, err := rsa.SignPSS(rand.Reader, key, crypto.SHA512, digest[:], &rsa.PSSOptions{SaltLength: 64})
		if err != nil {
			t.Fatal(err)
		}
		return signature
	}
	if _, err := signature_verify(ctx, signed(standard, fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-pss-sha512"`, now, key_id), pss), body, fetch); err != nil {
		t.Errorf("an rsa-pss-sha512 signature should verify: %v", err)
	}

	curve := func(base []byte) []byte { return ed25519.Sign(curve_private, base) }
	if got, err := signature_verify(ctx, signed(standard, fmt.Sprintf(`;created=%d;keyid="%s";alg="ed25519"`, now, curve_id), curve), body, fetch); err != nil || got != curve_id {
		t.Errorf("an ed25519 signature should verify: %q, %v", got, err)
	}

	long := signature_message_test_request(body)
	digest := sha512.Sum512(body)
	long.Header.Set("Content-Digest", "sha-512=:"+base64.StdEncoding.EncodeToString(digest[:])+":")
	signature_message_test_sign(long, "sig1", standard(long), fresh, pkcs)
	if _, err := signature_verify(ctx, long, body, fetch); err != nil {
		t.Errorf("a SHA-512 content digest should be checked and verify: %v", err)
	}

	several := signature_message_test_request(body)
	signature_message_test_sign(several, "sig0", standard(several), fmt.Sprintf(`;created=%d;keyid="https://remote.example/users/nobody#main-key"`, now), pkcs)
	signature_message_test_sign(several, "sig1", standard(several), fresh, pkcs)
	if got, err := signature_verify(ctx, several, body, fetch); err != nil || got != key_id {
		t.Errorf("of several signatures, one that verifies should admit the request: %q, %v", got, err)
	}
}

// TestSignatureMessageBase: the signature base and the derived components are
// as RFC 9421 gives them (sections 2.1, 2.2 and 2.5), and the RFC's own
// ed25519 example (appendix B.2.6) verifies against its published key.
func TestSignatureMessageBase(t *testing.T) {
	r := httptest.NewRequest("POST", "https://example.com/foo?param=Value&Pet=dog", strings.NewReader(`{"hello": "world"}`))
	r.Host = "example.com"
	r.Header.Set("Date", "Tue, 20 Apr 2021 02:07:55 GMT")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Content-Digest", "sha-512=:WZDPaVn/7XgHaAy8pmojAkGWoRx2UFChF41A2svX+TaPm+AbwAgBWnrIiYllu7BNNyealdVLvRwEmTHWXvJwew==:")
	r.Header.Set("Content-Length", "18")
	base := func(input string) string {
		t.Helper()
		members, err := structured_dictionary(input)
		if err != nil || len(members) != 1 {
			t.Fatalf("signature input %q: %v", input, err)
		}
		text, err := signature_base(r, members[0])
		if err != nil {
			t.Fatalf("signature base: %v", err)
		}
		return text
	}

	want := `"@method": POST
"@authority": example.com
"@path": /foo
"content-digest": sha-512=:WZDPaVn/7XgHaAy8pmojAkGWoRx2UFChF41A2svX+TaPm+AbwAgBWnrIiYllu7BNNyealdVLvRwEmTHWXvJwew==:
"content-length": 18
"content-type": application/json
"@signature-params": ("@method" "@authority" "@path" "content-digest" "content-length" "content-type");created=1618884473;keyid="test-key-rsa-pss"`
	if got := base(`sig1=("@method" "@authority" "@path" "content-digest" "content-length" "content-type");created=1618884473;keyid="test-key-rsa-pss"`); got != want {
		t.Errorf("signature base:\n%s\nwant:\n%s", got, want)
	}
	if err := signature_digest(r, []byte(`{"hello": "world"}`)); err != nil {
		t.Errorf("the RFC's SHA-512 content digest should match its body: %v", err)
	}

	curve := `sig-b26=("date" "@method" "@path" "@authority" "content-type" "content-length");created=1618884473;keyid="test-key-ed25519"`
	signature, _ := base64.StdEncoding.DecodeString("wqcAqbmYJ2ji2glfAMaRy4gruYYnx2nEFN2HN6jrnDnQCK1u02Gb04v9EDgwUPiu4A0w6vuQv5lIp5WPpBKRCw==")
	published := "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAJrQLj5P/89iXES9+vFgrIy29clF9CC/oPPsw3c5D0bs=\n-----END PUBLIC KEY-----\n"
	if err := signature_check(published, "", []byte(base(curve)), signature); err != nil {
		t.Errorf("the RFC's ed25519 example should verify: %v", err)
	}

	derived := httptest.NewRequest("POST", "https://www.example.com/path?param=value", nil)
	derived.Host = "www.example.com"
	for name, want := range map[string]string{
		"@method":         "POST",
		"@target-uri":     "https://www.example.com/path?param=value",
		"@authority":      "www.example.com",
		"@scheme":         "https",
		"@request-target": "/path?param=value",
		"@path":           "/path",
		"@query":          "?param=value",
	} {
		if got, err := signature_component(derived, name); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", name, got, err, want)
		}
	}
	bare := httptest.NewRequest("GET", "https://Example.COM:443/", nil)
	bare.Host = "Example.COM:443"
	if got, _ := signature_component(bare, "@authority"); got != "example.com" {
		t.Errorf("@authority should be lowercased without the default port: %q", got)
	}
	if got, _ := signature_component(bare, "@query"); got != "?" {
		t.Errorf("@query with no query should be ?: %q", got)
	}
	bare.Header.Add("Cache-Control", "max-age=60")
	bare.Header.Add("Cache-Control", "   must-revalidate ")
	if got, _ := signature_component(bare, "cache-control"); got != "max-age=60, must-revalidate" {
		t.Errorf("a header's values should be trimmed and joined: %q", got)
	}
	if _, err := signature_component(bare, "@status"); err == nil || !strings.Contains(err.Error(), "unsupported component @status") {
		t.Errorf("an unsupported derived component should be refused: %v", err)
	}
	if _, err := signature_component(bare, "content-digest"); err == nil {
		t.Error("a header the request does not carry should be refused")
	}
}

// TestStructuredDictionary: a dictionary's members are read with their inner
// lists, parameters and serialised text, a comma or escaped quote inside a
// string does not end a member, a repeated name takes its last value, a byte
// sequence may leave off its padding, and a malformed field is refused.
func TestStructuredDictionary(t *testing.T) {
	members, err := structured_dictionary(`sig1=("@method" "@target-uri");created=1618884473;keyid="https://remote.example/a,b\"c";alg=token, sig2=:AAEC:, sig2=:AAECAw==:,flag`)
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 3 || members[0].name != "sig1" || members[1].name != "sig2" || members[2].name != "flag" {
		t.Fatalf("members: %+v", members)
	}
	input := members[0]
	if !input.inner || len(input.list) != 2 || input.list[0].value != "@method" || input.list[1].value != "@target-uri" {
		t.Errorf("inner list: %+v", input.list)
	}
	if input.item.parameters["created"] != int64(1618884473) || input.item.parameters["keyid"] != `https://remote.example/a,b"c` || input.item.parameters["alg"] != structured_token("token") {
		t.Errorf("parameters: %+v", input.item.parameters)
	}
	if input.text != `("@method" "@target-uri");created=1618884473;keyid="https://remote.example/a,b\"c";alg=token` {
		t.Errorf("text: %q", input.text)
	}
	if value, _ := members[1].item.value.([]byte); !bytes.Equal(value, []byte{0, 1, 2, 3}) {
		t.Errorf("a repeated name should take its last value: %v", members[1].item.value)
	}
	if members, err := structured_dictionary(`a=:AAECAw:`); err != nil || !bytes.Equal(members[0].item.value.([]byte), []byte{0, 1, 2, 3}) {
		t.Errorf("a byte sequence without its padding should be read: %v", err)
	}
	if members[2].item.value != true {
		t.Errorf("a name with no value is true: %v", members[2].item.value)
	}
	for _, field := range []string{`a=1,`, `a="unterminated`, `A=1`, `=1`, `a=(1 2`, `a=1 b=2`, `a=:not base64!:`} {
		if _, err := structured_dictionary(field); err == nil {
			t.Errorf("%q should be refused", field)
		}
	}
}

// TestSignatureMessageRefresh: an RFC 9421 signature that fails against the
// remembered key is tried against the key the actor publishes now, as a
// draft-cavage one is.
func TestSignatureMessageRefresh(t *testing.T) {
	actor := "https://remote.example/users/bob"
	key_id := actor + "#main-key"
	document := func(public string) string {
		encoded, _ := json.Marshal(map[string]any{
			"id":        actor,
			"publicKey": map[string]any{"id": key_id, "owner": actor, "publicKeyPem": public},
		})
		return string(encoded)
	}
	old_public, _, _ := key_generate(key_rsa)
	new_public, new_private, _ := key_generate(key_rsa)
	d := resolve_test_install(t, map[string]string{actor: document(old_public)})
	signature_keys_test_reset(t)
	ctx := context.Background()
	body := []byte(`{"type":"Follow"}`)

	if public, err := signature_key_fetch(ctx, key_id, false); err != nil || public != old_public {
		t.Fatalf("the key is not remembered: %v", err)
	}
	d.documents[actor] = document(new_public)

	r := signature_message_test_request(body)
	signature_message_test_sign(r, "sig1", [][2]string{{"@method", "POST"}, {"@target-uri", "https://remote.example/inbox"}, {"content-digest", r.Header.Get("Content-Digest")}},
		fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, time.Now().Unix(), key_id), func(base []byte) []byte {
			signature, _ := key_sign_rsa(new_private, base)
			return signature
		})
	if _, err := signature_verify(ctx, r, body, signature_key_fetch); err != nil || d.fetches != 2 {
		t.Errorf("a request signed with the actor's new key should verify after one fetch: %v, fetches = %d", err, d.fetches)
	}
}

// TestSignatureKeyFetch: the key is read from the actor document the keyId
// names, by key id or as the document's only key, and cached.
func TestSignatureKeyFetch(t *testing.T) {
	public, _, _ := key_generate(key_rsa)
	encoded, _ := json.Marshal(map[string]any{
		"id":        "https://remote.example/users/bob",
		"publicKey": map[string]any{"id": "https://remote.example/users/bob#main-key", "owner": "https://remote.example/users/bob", "publicKeyPem": public},
	})
	d := resolve_test_install(t, map[string]string{"https://remote.example/users/bob": string(encoded)})
	signature_keys_lock.Lock()
	signature_keys = map[string]signature_key_entry{}
	signature_keys_lock.Unlock()

	got, err := signature_key_fetch(context.Background(), "https://remote.example/users/bob#main-key", false)
	if err != nil || got != public {
		t.Fatalf("fetched key: %v", err)
	}
	if _, err := signature_key_fetch(context.Background(), "https://remote.example/users/bob#main-key", false); err != nil || d.fetches != 1 {
		t.Errorf("a second fetch should come from the cache: fetches = %d", d.fetches)
	}
	if _, err := signature_key_fetch(context.Background(), "https://remote.example/users/nobody#main-key", false); err == nil {
		t.Error("an actor that does not exist has no key")
	}
	if _, err := signature_key_fetch(context.Background(), "http://remote.example/users/bob#main-key", false); err == nil {
		t.Error("a keyId that is not https is refused")
	}
}

// TestSignatureKeyFetchedOnceWithItsOwnDeadline: activities from one actor
// arriving together while its key server never answers wait for one fetch,
// which gives up at its own deadline rather than the client's 30 s; the
// failure is kept, so the next activity asks nobody; a signed fetch does not
// take an unsigned one's answer; and a caller that stops waiting returns at
// once, the fetch going on without it.
func TestSignatureKeyFetchedOnceWithItsOwnDeadline(t *testing.T) {
	signature_keys_test_reset(t)
	saved_fetch, saved_timeout := resolve_fetch, signature_key_timeout
	t.Cleanup(func() { resolve_fetch, signature_key_timeout = saved_fetch, saved_timeout })
	signature_key_timeout = 300 * time.Millisecond
	var unsigned, signed atomic.Int64
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if resolve_signed_by(ctx) != nil {
			signed.Add(1)
		} else {
			unsigned.Add(1)
		}
		// A server that takes the connection and never answers: the
		// client's own timeout, shortened, ends it where nothing else does.
		select {
		case <-ctx.Done():
			return nil, &url.Error{Op: "Get", URL: address, Err: ctx.Err()}
		case <-time.After(5 * time.Second):
			return nil, &url.Error{Op: "Get", URL: address, Err: fmt.Errorf("client timeout")}
		}
	}
	key := "https://silent.example/users/eve#main-key"
	background := context.Background()
	signing := resolve_signing(background, func(r *http.Request) {})

	start := time.Now()
	var group sync.WaitGroup
	failures := make([]error, 12)
	for i := range failures {
		group.Add(1)
		go func() {
			defer group.Done()
			ctx := background
			if i%4 == 3 {
				ctx = signing
			}
			_, failures[i] = signature_key_fetch(ctx, key, false)
		}()
	}
	group.Wait()
	elapsed := time.Since(start)
	for i, err := range failures {
		if err == nil {
			t.Fatalf("CONTROL: activity %d took a key from a server that never answered", i)
		}
	}
	if unsigned.Load() != 1 {
		t.Errorf("THE POINT: nine unsigned activities arriving together fetched the key %d times, want once", unsigned.Load())
	}
	if signed.Load() != 1 {
		t.Errorf("THE POINT: three signed activities fetched the key %d times, want once and apart from the unsigned fetch", signed.Load())
	}
	if elapsed > 2*time.Second {
		t.Errorf("THE POINT: the activities were held %v, past the fetch's own deadline", elapsed)
	}
	if _, err := signature_key_fetch(background, key, false); err == nil || unsigned.Load() != 1 {
		t.Errorf("THE POINT: the next activity fetched again (%d fetches): the failure was not kept", unsigned.Load())
	}

	// A caller that stops waiting returns at once; the fetch it started goes
	// on for the others waiting on it, and is kept.
	public, _, _ := key_generate(key_rsa)
	slow := "https://slow.example/users/mallory"
	document, _ := json.Marshal(map[string]any{"id": slow, "publicKey": map[string]any{"id": slow + "#main-key", "owner": slow, "publicKeyPem": public}})
	var asked atomic.Int64
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		asked.Add(1)
		select {
		case <-ctx.Done():
			return nil, &url.Error{Op: "Get", URL: address, Err: ctx.Err()}
		case <-time.After(150 * time.Millisecond):
			return document, nil
		}
	}
	impatient, cancel := context.WithTimeout(background, 50*time.Millisecond)
	defer cancel()
	waited := make(chan error, 1)
	start = time.Now()
	go func() {
		time.Sleep(10 * time.Millisecond)
		got, err := signature_key_fetch(background, slow+"#main-key", false)
		if err == nil && got != public {
			err = fmt.Errorf("another key")
		}
		waited <- err
	}()
	if _, err := signature_key_fetch(impatient, slow+"#main-key", false); err == nil || time.Since(start) > 120*time.Millisecond {
		t.Errorf("THE POINT: a caller that stopped waiting was held %v (%v)", time.Since(start), err)
	}
	if err := <-waited; err != nil {
		t.Errorf("THE POINT: the caller still waiting lost the fetch the first one abandoned: %v", err)
	}
	if got, err := signature_key_fetch(background, slow+"#main-key", false); err != nil || got != public || asked.Load() != 1 {
		t.Errorf("THE POINT: the key was not kept: %v, %d fetches", err, asked.Load())
	}

	// A fetch that panics, off any request's goroutine: its caller is told
	// it failed, and the server goes on.
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		panic("a broken document")
	}
	if _, err := signature_key_fetch(background, "https://broken.example/users/x#main-key", false); err == nil {
		t.Error("THE POINT: a fetch that panicked answered a key")
	}
	signature_keys_lock.Lock()
	left := len(signature_key_calls)
	signature_keys_lock.Unlock()
	if left != 0 {
		t.Errorf("THE POINT: %d fetches left in flight after they ended", left)
	}
}

// TestSignatureKeyFetchApart: a lookup of a key joining one that a stranger
// at another address provoked never takes its refusal by the stranger's share
// of the host's budget: the host's own server asking while a stranger's
// lookup waits on its share is answered by a fetch of its own once the
// stranger's is refused.
func TestSignatureKeyFetchApart(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved, saved_unverified, saved_wait := resolve_fetch, network_unverified, network_share_wait
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	network_share_wait = 3 * time.Second
	t.Cleanup(func() { network_unverified, network_share_wait = saved_unverified, saved_wait })
	public, _, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + id + `","type":"Person","publicKey":{"id":"` + id + `#main-key","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}}`))
	}))
	t.Cleanup(server.Close)
	id = server.URL + "/u/apart"
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	host := "127.0.0.1"
	stranger := "198.51.100.40"

	// A stranger's share held by a request of theirs under way, their lookup
	// of the key waits for it.
	blocking := network_sender(context.Background(), stranger)
	if err := network_admit(blocking, host, host, 0); err != nil {
		t.Fatal(err)
	}
	leader := network_sender(context.Background(), stranger)
	waited := make(chan error, 1)
	go func() {
		_, err := signature_key_fetch(leader, id+"#main-key", false)
		waited <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		network_pending.lock.Lock()
		n := network_pending.waiting[host+"|"+stranger]
		network_pending.lock.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the stranger's lookup never waited on their share")
		}
	}

	own := network_sender(context.Background(), "198.51.100.41")
	started := time.Now()
	got, err := signature_key_fetch(own, id+"#main-key", false)
	if err != nil || got != public {
		t.Errorf("THE POINT: the host's own server's lookup, joining a stranger's that waited on their share: %v, want the key", err)
	}
	if took := time.Since(started); took >= network_share_wait/3 {
		t.Errorf("THE POINT: the host's own server's lookup was held %v by a stranger's share", took)
	}
	network_settled(own)
	network_settled(blocking)
	var limited *RateLimitError
	if err := <-waited; !errors.As(err, &limited) {
		t.Errorf("CONTROL: the stranger's lookup, their share held: %v, want refused", err)
	}
	network_settled(leader)
}

// TestSignatureKeyFetchPastDeadline: a lookup of a key joining one a stranger
// provoked, whose fetch then passes its own deadline, fetches under its own
// rather than taking the stranger's failure.
func TestSignatureKeyFetchPastDeadline(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved, saved_timeout := resolve_fetch, signature_key_timeout
	signature_key_timeout = 300 * time.Millisecond
	t.Cleanup(func() { signature_key_timeout = saved_timeout })
	public, _, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1) == 1 {
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + id + `","type":"Person","publicKey":{"id":"` + id + `#main-key","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}}`))
	}))
	t.Cleanup(server.Close)
	id = server.URL + "/u/late"
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	stranger := network_sender(context.Background(), "198.51.100.45")
	defer network_settled(stranger)
	failed := make(chan error, 1)
	go func() {
		_, err := signature_key_fetch(stranger, id+"#main-key", false)
		failed <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); asked.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the stranger's lookup never reached the host")
		}
	}
	own := network_sender(context.Background(), "198.51.100.46")
	defer network_settled(own)
	if got, err := signature_key_fetch(own, id+"#main-key", false); err != nil || got != public {
		t.Errorf("THE POINT: the host's own server's lookup, joining a stranger's that passed its deadline: %v, want the key", err)
	}
	if err := <-failed; err == nil {
		t.Error("CONTROL: the stranger's lookup that passed its deadline answered a key")
	}
}

// signature_keys_test_server serves a person's document, with its key, at
// every /u/ path, answering instead with what answer says where it gives a
// status, from the requests it is asked.
func signature_keys_test_server(t *testing.T, real func(context.Context, string, string) ([]byte, error), answer func(r *http.Request) int) (string, string) {
	t.Helper()
	saved := resolve_fetch
	public, _, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var base string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status := answer(r); status != 0 {
			w.WriteHeader(status)
			return
		}
		id := base + r.URL.Path
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + id + `","type":"Person","publicKey":{"id":"` + id + `#main-key","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}}`))
	}))
	t.Cleanup(server.Close)
	base = server.URL
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })
	return base, public
}

// TestSignatureKeyFetchStalledDeadline: a fetch that waited for its
// provoker's share, and was let through too late to be answered within its
// deadline, learnt nothing of the key: no failure is kept for it, nor is its
// host held back from the address, so the next lookup reads the key.
func TestSignatureKeyFetchStalledDeadline(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved_unverified, saved_wait, saved_timeout := network_unverified, network_share_wait, signature_key_timeout
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	network_share_wait, signature_key_timeout = 3*time.Second, 600*time.Millisecond
	t.Cleanup(func() {
		network_unverified, network_share_wait, signature_key_timeout = saved_unverified, saved_wait, saved_timeout
	})
	var slow atomic.Bool
	base, public := signature_keys_test_server(t, real, func(r *http.Request) int {
		if slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
			return http.StatusServiceUnavailable
		}
		return 0
	})
	key_id := base + "/u/stalled#main-key"
	host, address := "127.0.0.1", "198.51.100.47"

	blocking := network_sender(context.Background(), address)
	if err := network_admit(blocking, host, host, 0); err != nil {
		t.Fatal(err)
	}
	leader := network_sender(context.Background(), address)
	failed := make(chan error, 1)
	go func() {
		_, err := signature_key_fetch(leader, key_id, false)
		failed <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		network_pending.lock.Lock()
		n := network_pending.waiting[host+"|"+address]
		network_pending.lock.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the lookup never waited on its share")
		}
	}
	slow.Store(true)
	network_verified(blocking, host)
	if err := <-failed; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CONTROL: a lookup let through late to a host slow to answer: %v, want its deadline passed", err)
	}
	slow.Store(false)
	network_settled(blocking)
	network_settled(leader)

	signature_keys_lock.Lock()
	entry, kept := signature_keys[key_id]
	_, quiet := signature_hosts[host+"|"+address]
	signature_keys_lock.Unlock()
	if kept && entry.failure != nil {
		t.Errorf("THE POINT: a lookup out of time after waiting for its share kept the failure %v for the key", entry.failure)
	}
	if quiet {
		t.Error("THE POINT: a lookup out of time after waiting for its share held its host back from the address")
	}
	// A new minute's share: the late lookup's unit stays spent.
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	next := network_sender(context.Background(), address)
	defer network_settled(next)
	if got, err := signature_key_fetch(next, key_id, false); err != nil || got != public {
		t.Errorf("THE POINT: the next lookup from the address: %v, want the key", err)
	}
}

// TestSignatureKeyFailureKeepsNewer: a fetch that fails after another has
// found the key, as an unsigned one refused after a signed one answered,
// leaves the key found in its place.
func TestSignatureKeyFailureKeepsNewer(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	release := make(chan struct{})
	var unsigned atomic.Int32
	base, public := signature_keys_test_server(t, real, func(r *http.Request) int {
		if r.Header.Get("Signature") == "" {
			unsigned.Add(1)
			<-release
			return http.StatusServiceUnavailable
		}
		return 0
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	key_id := base + "/u/newer#main-key"
	failed := make(chan error, 1)
	go func() {
		_, err := signature_key_fetch(context.Background(), key_id, false)
		failed <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); unsigned.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the unsigned lookup never reached the host")
		}
	}
	signing := resolve_signing_as(context.Background(), "https://example.com/~f1#main-key", func(r *http.Request) {
		r.Header.Set("Signature", `keyId="https://example.com/~f1#main-key"`)
	})
	if got, err := signature_key_fetch(signing, key_id, false); err != nil || got != public {
		t.Fatalf("CONTROL: a signed lookup: %v, want the key", err)
	}
	close(release)
	if err := <-failed; err == nil {
		t.Fatal("CONTROL: the unsigned lookup the host refused answered a key")
	}
	if got, err := signature_key_fetch(context.Background(), key_id, false); err != nil || got != public {
		t.Errorf("THE POINT: a lookup after an unsigned one failed behind a signed one that found the key: %v, want the key", err)
	}
}

// TestSignatureKeyFetchSignatory: a fetch signed as one account here, which
// the key's server refuses, binds no fetch signed as another: one under way
// is not waited for, and the refusal kept binds that account alone. A key
// that is not there binds every account.
func TestSignatureKeyFetchSignatory(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	release := make(chan struct{})
	var held, refused, gone atomic.Int32
	base, public := signature_keys_test_server(t, real, func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/gone") {
			gone.Add(1)
			return http.StatusNotFound
		}
		if strings.Contains(r.Header.Get("Signature"), "refused") {
			refused.Add(1)
			if strings.HasSuffix(r.URL.Path, "/held") {
				held.Add(1)
				<-release
			}
			return http.StatusUnauthorized
		}
		return 0
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	as := func(signatory string) context.Context {
		return resolve_signing_as(context.Background(), signatory, func(r *http.Request) {
			r.Header.Set("Signature", `keyId="`+signatory+`"`)
		})
	}
	refusing, other := as("https://example.com/~refused#main-key"), as("https://example.com/~f1#main-key")

	// Under way: the refused account's fetch is held at the host.
	failed := make(chan error, 1)
	go func() {
		_, err := signature_key_fetch(refusing, base+"/u/held#main-key", false)
		failed <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); held.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the refused account's lookup never reached the host")
		}
	}
	impatient, cancel := context.WithTimeout(other, time.Second)
	defer cancel()
	if got, err := signature_key_fetch(impatient, base+"/u/held#main-key", false); err != nil || got != public {
		t.Errorf("THE POINT: a lookup signed as another account while the refused one's was under way: %v, want the key", err)
	}
	close(release)
	<-failed

	// Kept: the refusal binds the refused account, not another.
	key_id := base + "/u/kept#main-key"
	if _, err := signature_key_fetch(refusing, key_id, false); err == nil {
		t.Fatal("CONTROL: the host's refusal of an account answered a key")
	}
	before := refused.Load()
	if _, err := signature_key_fetch(refusing, key_id, false); err == nil || refused.Load() != before {
		t.Errorf("CONTROL: the refused account's next lookup: %v, %d more asked, want the refusal kept", err, refused.Load()-before)
	}
	if got, err := signature_key_fetch(other, key_id, false); err != nil || got != public {
		t.Errorf("THE POINT: a lookup signed as another account after the host refused one: %v, want the key", err)
	}

	// A key that is not there is the key's failure, whoever asked: it binds
	// another account's lookup too.
	if _, err := signature_key_fetch(refusing, base+"/u/gone#main-key", false); err == nil {
		t.Fatal("CONTROL: a key that is not there was found")
	}
	if _, err := signature_key_fetch(other, base+"/u/gone#main-key", false); err == nil || gone.Load() != 1 {
		t.Errorf("THE POINT: another account's lookup of a key not there: %v, %d asked, want the failure kept", err, gone.Load())
	}
}

// TestSignatureKeyFetchShared: a new key that a server delivering from
// several addresses names at once is fetched once, whichever address asks.
func TestSignatureKeyFetchShared(t *testing.T) {
	real := resolve_fetch
	create_activitypub_test_env(t)
	saved := resolve_fetch
	public, _, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	var asked atomic.Int32
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		<-release
		w.Header().Set("Content-Type", activitypub_type)
		w.Write([]byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + id + `","type":"Person","publicKey":{"id":"` + id + `#main-key","owner":"` + id + `","publicKeyPem":` + json_encode(public) + `}}`))
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	id = server.URL + "/u/shared"
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.HasPrefix(address, server.URL+"/") {
			return real(ctx, address, accept)
		}
		return saved(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = saved })

	answers := make(chan string, 3)
	for i, address := range []string{"198.51.100.42", "198.51.100.43", "198.51.100.44"} {
		go func() {
			ctx := network_sender(context.Background(), address)
			defer network_settled(ctx)
			got, _ := signature_key_fetch(ctx, id+"#main-key", false)
			answers <- got
		}()
		if i == 0 {
			for deadline := time.Now().Add(2 * time.Second); asked.Load() == 0; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("CONTROL: the first lookup never reached the host")
				}
			}
		}
	}
	for deadline := time.Now().Add(300 * time.Millisecond); asked.Load() < 3 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
	}
	close(release)
	for range 3 {
		if got := <-answers; got != public {
			t.Errorf("CONTROL: a lookup answered %q, want the key", got)
		}
	}
	if got := asked.Load(); got != 1 {
		t.Errorf("THE POINT: a new key three addresses of one server named at once was fetched %d times, want once", got)
	}
}

// signature_keys_test_reset empties the fetched-key cache for a test and again
// after it.
func signature_keys_test_reset(t *testing.T) {
	reset := func() {
		signature_keys_lock.Lock()
		signature_keys = map[string]signature_key_entry{}
		signature_hosts = map[string]signature_host_entry{}
		signature_keys_lock.Unlock()
	}
	reset()
	t.Cleanup(reset)
}

// TestSignatureHostQuiet: a stranger's lookup that failed for now - the host
// failing - or a forced re-read that finds the key already held is
// remembered for the host and their address, so their next lookups of the
// host wait the memory out unfetched, answered as this server's own limit
// with the time left and never as the key remembered, while another address,
// and the same one once it has passed, still reach the host. A key that is
// not there holds nothing back, as the host's own server names one for each
// account it deletes; nor is a stranger of no known address remembered.
func TestSignatureHostQuiet(t *testing.T) {
	actor := "https://remote.example/users/bob"
	public, _, _ := key_generate(key_rsa)
	encoded, _ := json.Marshal(map[string]any{"id": actor, "publicKey": map[string]any{"id": actor + "#main-key", "owner": actor, "publicKeyPem": public}})
	resolve_test_install(t, map[string]string{actor: string(encoded)})
	signature_keys_test_reset(t)
	failing := false
	fetches := 0
	installed := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		fetches++
		if failing {
			return nil, &resolve_refusal{Status: http.StatusServiceUnavailable}
		}
		return installed(ctx, address, accept)
	}
	one := network_stranger(context.Background(), "198.51.100.1")
	two := network_stranger(context.Background(), "198.51.100.2")
	fetch := func(ctx context.Context, key_id string, fresh bool, fetched int) (string, error) {
		t.Helper()
		before := fetches
		public, err := signature_key_fetch(ctx, key_id, fresh)
		if fetches-before != fetched {
			t.Errorf("THE POINT: looking up %s fetched %d times, want %d", key_id, fetches-before, fetched)
		}
		return public, err
	}
	held := func(err error) {
		t.Helper()
		var limited *RateLimitError
		if !errors.As(err, &limited) || limited.Retry < 1 || limited.Retry > 60 {
			t.Errorf("THE POINT: a lookup held back answered %v, want this server's own limit with the memory's time left", err)
		}
	}

	// Keys that are not there, one after another from one address.
	for _, ghost := range []string{"ghost1", "ghost2"} {
		if _, err := fetch(one, "https://remote.example/users/"+ghost+"#main-key", false, 1); err == nil {
			t.Fatal("a key that is not there was found")
		}
	}

	// The host failing: the next lookup from that address waits.
	failing = true
	if _, err := fetch(one, "https://remote.example/users/ghost3#main-key", false, 1); err == nil {
		t.Fatal("a failing host answered a key")
	}
	_, err := fetch(one, "https://remote.example/users/ghost4#main-key", false, 0)
	held(err)
	failing = false
	if got, err := fetch(two, actor+"#main-key", false, 1); err != nil || got != public {
		t.Errorf("another address's lookup: %v", err)
	}

	// A forced re-read that finds the key already held.
	if got, err := fetch(two, actor+"#main-key", true, 1); err != nil || got != public {
		t.Fatalf("a re-read: %v", err)
	}
	_, err = fetch(two, "https://remote.example/users/ghost5#main-key", false, 0)
	held(err)

	signature_keys_lock.Lock()
	for key, entry := range signature_hosts {
		entry.until = time.Now().Add(-time.Second)
		signature_hosts[key] = entry
	}
	signature_keys_lock.Unlock()
	if _, err := fetch(one, "https://remote.example/users/ghost6#main-key", false, 1); err == nil {
		t.Error("a key that is not there was found")
	}

	failing = true
	unknown := network_provoking(context.Background())
	for i, key_id := range []string{"https://remote.example/users/ghost7#main-key", "https://remote.example/users/ghost8#main-key"} {
		if _, err := fetch(unknown, key_id, false, 1); err == nil {
			t.Errorf("lookup %d: a failing host answered a key", i)
		}
	}
}

// TestSignatureKeyRefresh: a signature that fails against the remembered key
// is tried against the key the actor publishes now, so an actor that replaced
// its key is heard at once; forged signatures cost its server one fetch a
// minute, and a re-read that fails keeps the key the actor had.
func TestSignatureKeyRefresh(t *testing.T) {
	actor := "https://remote.example/users/bob"
	key_id := actor + "#main-key"
	document := func(public string) string {
		encoded, _ := json.Marshal(map[string]any{
			"id":        actor,
			"publicKey": map[string]any{"id": key_id, "owner": actor, "publicKeyPem": public},
		})
		return string(encoded)
	}
	old_public, _, _ := key_generate(key_rsa)
	new_public, new_private, _ := key_generate(key_rsa)
	_, forged_private, _ := key_generate(key_rsa)
	d := resolve_test_install(t, map[string]string{actor: document(old_public)})
	signature_keys_test_reset(t)
	ctx := context.Background()
	body := []byte(`{"type":"Follow"}`)
	sign := func(private string) *http.Request {
		r := httptest.NewRequest("POST", "https://here.example/inbox", bytes.NewReader(body))
		r.Host = "here.example"
		if err := signature_sign(r, key_id, private, body); err != nil {
			t.Fatal(err)
		}
		return r
	}
	// age makes the last fresh read of the key a refresh interval old.
	age := func() {
		signature_keys_lock.Lock()
		entry := signature_keys[key_id]
		entry.refreshed = time.Now().Add(-signature_key_refresh)
		signature_keys[key_id] = entry
		signature_keys_lock.Unlock()
	}

	if public, err := signature_key_fetch(ctx, key_id, false); err != nil || public != old_public {
		t.Fatalf("the key is not remembered: %v", err)
	}
	d.documents[actor] = document(new_public)

	if _, err := signature_verify(ctx, sign(new_private), body, signature_key_fetch); err != nil || d.fetches != 2 {
		t.Fatalf("a request signed with the actor's new key should verify after one fetch: %v, fetches = %d", err, d.fetches)
	}
	if _, err := signature_verify(ctx, sign(new_private), body, signature_key_fetch); err != nil || d.fetches != 2 {
		t.Errorf("the new key should be remembered: %v, fetches = %d", err, d.fetches)
	}

	if _, err := signature_verify(ctx, sign(forged_private), body, signature_key_fetch); err == nil || d.fetches != 2 {
		t.Errorf("a forged signature within a minute of the last re-read should be refused with no fetch: %v, fetches = %d", err, d.fetches)
	}
	age()
	if _, err := signature_verify(ctx, sign(forged_private), body, signature_key_fetch); err == nil || d.fetches != 3 {
		t.Errorf("a forged signature should be refused after one re-read: %v, fetches = %d", err, d.fetches)
	}

	age()
	delete(d.documents, actor)
	if _, err := signature_verify(ctx, sign(forged_private), body, signature_key_fetch); err == nil || d.fetches != 4 {
		t.Errorf("a forged signature should be refused, the actor's document gone: %v, fetches = %d", err, d.fetches)
	}
	if _, err := signature_verify(ctx, sign(new_private), body, signature_key_fetch); err != nil || d.fetches != 4 {
		t.Errorf("a re-read that failed should keep the key the actor had: %v, fetches = %d", err, d.fetches)
	}
}

// TestSignatureKeyFailures: a refusal by our own limiter is not remembered, and
// a failure remembered from an unsigned fetch does not bind a signed one, while
// a signed one's failure does.
func TestSignatureKeyFailures(t *testing.T) {
	public, _, _ := key_generate(key_rsa)
	encoded, _ := json.Marshal(map[string]any{
		"id":        "https://remote.example/users/bob",
		"publicKey": map[string]any{"id": "https://remote.example/users/bob#main-key", "owner": "https://remote.example/users/bob", "publicKeyPem": public},
	})
	d := resolve_test_install(t, map[string]string{"https://remote.example/users/bob": string(encoded)})
	signature_keys_test_reset(t)
	limited := true
	secure := map[string]bool{}
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if limited {
			limited = false
			return nil, &RateLimitError{Retry: 60}
		}
		if secure[address] && resolve_signed_by(ctx) == nil {
			d.fetches++
			return nil, &resolve_refusal{Status: 401}
		}
		return d.fetch(ctx, address, accept)
	}
	ctx := context.Background()
	key_id := "https://remote.example/users/bob#main-key"

	if _, err := signature_key_fetch(ctx, key_id, false); err == nil {
		t.Fatal("the limiter's refusal should fail the fetch")
	}
	if got, err := signature_key_fetch(ctx, key_id, false); err != nil || got != public {
		t.Errorf("a refusal by our own limiter should not be remembered: %v", err)
	}

	secured := "https://secure.example/users/carol"
	secure[secured] = true
	d.documents[secured] = strings.Replace(string(encoded), "https://remote.example/users/bob", secured, -1)
	if _, err := signature_key_fetch(ctx, secured+"#main-key", false); err == nil {
		t.Fatal("a server in secure mode should refuse an unsigned fetch")
	}
	signing := resolve_signing(ctx, func(r *http.Request) {})
	if got, err := signature_key_fetch(signing, secured+"#main-key", false); err != nil || got != public {
		t.Errorf("an unsigned fetch's failure should not bind a signed one: %v", err)
	}

	before := d.fetches
	if _, err := signature_key_fetch(signing, "https://remote.example/users/nobody#main-key", false); err == nil {
		t.Fatal("an actor that does not exist has no key")
	}
	if _, err := signature_key_fetch(signing, "https://remote.example/users/nobody#main-key", false); err == nil || d.fetches != before+1 {
		t.Errorf("a signed fetch's failure should be remembered: %v, fetches = %d", err, d.fetches-before)
	}
}

// TestSignatureVerifiesTheTargetAsSent: a received request's signature covers
// the target as its sender wrote it, the text the routes split. A path holding
// a | beside an encoded slash verifies when signed over that text and is
// refused when signed over Go's re-escaping of it, in both signature forms; a
// request this server sends is signed over the target Go's transport writes.
func TestSignatureVerifiesTheTargetAsSent(t *testing.T) {
	public, private, err := key_generate(key_rsa)
	if err != nil {
		t.Fatal(err)
	}
	key_id := "https://remote.example/users/bob#main-key"
	fetch := func(ctx context.Context, id string, fresh bool) (string, error) {
		if id == key_id {
			return public, nil
		}
		return "", fmt.Errorf("unknown key")
	}
	ctx := context.Background()
	body := []byte(`{"type":"Follow"}`)
	digest := sha256.Sum256(body)
	raw := "/inbox/a|b%2Fc"
	escaped := "/inbox/a%7Cb/c"
	received := func() *http.Request {
		r := httptest.NewRequest("POST", "https://remote.example"+raw+"?page=1", bytes.NewReader(body))
		r.Host = "remote.example"
		return r
	}

	// Draft-cavage: (request-target) is the target as sent.
	names := []string{"(request-target)", "host", "date", "digest"}
	cavage := func(target string) *http.Request {
		r := received()
		r.Header.Set("Host", "remote.example")
		r.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		r.Header.Set("Digest", "SHA-256="+base64.StdEncoding.EncodeToString(digest[:]))
		text := "(request-target): post " + target + "\nhost: remote.example\ndate: " + r.Header.Get("Date") + "\ndigest: " + r.Header.Get("Digest")
		signature, err := key_sign_rsa(private, []byte(text))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Signature", fmt.Sprintf(`keyId="%s",algorithm="rsa-sha256",headers="%s",signature="%s"`, key_id, strings.Join(names, " "), base64.StdEncoding.EncodeToString(signature)))
		return r
	}
	if got := signature_string(cavage(raw+"?page=1"), names); !strings.HasPrefix(got, "(request-target): post "+raw+"?page=1\n") {
		t.Errorf("the signing string should name the target as sent: %q", got)
	}
	if _, err := signature_verify(ctx, cavage(raw+"?page=1"), body, fetch); err != nil {
		t.Errorf("a signature over the target as sent should verify: %v", err)
	}
	if _, err := signature_verify(ctx, cavage(escaped+"?page=1"), body, fetch); err == nil {
		t.Error("a signature over Go's re-escaping of the target should be refused")
	}

	// A request this server sends goes out as Go's transport writes its
	// target, and is signed over that.
	out, err := http.NewRequest("POST", "https://remote.example"+raw+"?page=1", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := signature_sign(out, key_id, private, body); err != nil {
		t.Fatal(err)
	}
	if out.URL.RequestURI() != escaped+"?page=1" {
		t.Fatalf("Go's transport writes %q", out.URL.RequestURI())
	}
	arrived := httptest.NewRequest("POST", out.URL.RequestURI(), bytes.NewReader(body))
	arrived.Host = "remote.example"
	for name, values := range out.Header {
		arrived.Header[name] = values
	}
	if _, err := signature_verify(ctx, arrived, body, fetch); err != nil {
		t.Errorf("a request this server signs should verify as it arrives: %v", err)
	}

	// RFC 9421: @target-uri, @request-target and @path are the target as sent.
	fresh := fmt.Sprintf(`;created=%d;keyid="%s";alg="rsa-v1_5-sha256"`, time.Now().Unix(), key_id)
	pkcs := func(base []byte) []byte {
		signature, err := key_sign_rsa(private, base)
		if err != nil {
			t.Fatal(err)
		}
		return signature
	}
	content := "sha-256=:" + base64.StdEncoding.EncodeToString(digest[:]) + ":"
	message := func(component string, value string) *http.Request {
		r := received()
		r.Header.Set("Content-Digest", content)
		components := [][2]string{{"@method", "POST"}}
		if component != "@target-uri" {
			components = append(components, [2]string{"@authority", "remote.example"})
		}
		components = append(components, [2]string{component, value}, [2]string{"content-digest", content})
		signature_message_test_sign(r, "sig1", components, fresh, pkcs)
		return r
	}
	for _, c := range []struct{ component, sent, reescaped string }{
		{"@target-uri", "https://remote.example" + raw + "?page=1", "https://remote.example" + escaped + "?page=1"},
		{"@request-target", raw + "?page=1", escaped + "?page=1"},
		{"@path", raw, escaped},
	} {
		if _, err := signature_verify(ctx, message(c.component, c.sent), body, fetch); err != nil {
			t.Errorf("%s as sent should verify: %v", c.component, err)
		}
		if _, err := signature_verify(ctx, message(c.component, c.reescaped), body, fetch); err == nil || !strings.Contains(err.Error(), "signature does not verify") {
			t.Errorf("%s re-escaped should be refused: %v", c.component, err)
		}
	}
}
