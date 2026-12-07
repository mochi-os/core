// Mochi server: who may complete a passkey ceremony. The page's own web origin
// and the Mochi Android client's, which signs only for the site of the server
// it is talking to, and which assetlinks.json names so that Credential Manager
// lets it use the site's passkeys; no other app's. A
// refused registration is a refusal, not a server error, and so is a ceremony
// left open past its five minutes or answered with what does not parse; a
// ceremony the server cannot read back is its own fault, and stays an error.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/go-webauthn/webauthn/protocol/webauthncbor"
	"github.com/go-webauthn/webauthn/protocol/webauthncose"
	sl "go.starlark.net/starlark"
)

// passkey_test_site is the address the tests' passkeys are made for.
const passkey_test_site = "https://mochi.example"

// passkey_test_android is the origin the Mochi Android client's release
// build signs a ceremony for: android:apk-key-hash: and the SHA-256 of its
// signing certificate in unpadded base64url.
const passkey_test_android = "android:apk-key-hash:Ft9qS5UikjzKOwbODf_bN3pZ04qeqMtQ1gxRyluJ3Is"

// passkey_test_thread is a signed-in user's call from settings at the site.
func passkey_test_thread(t *testing.T) *sl.Thread {
	t.Helper()
	user := guessing_env(t, "u-passkey", "passkey@example.com")
	thread := create_test_thread(user, create_internal_app("settings"))
	thread.SetLocal("origin", passkey_test_site)
	passkey_host_registered(t, "mochi.example", true)
	return thread
}

// passkey_test_passkey is a passkey the tests' authenticator made: its key,
// its credential id, and the signature count it last sent.
type passkey_test_passkey struct {
	key        *ecdsa.PrivateKey
	identifier []byte
	count      byte
}

// passkey_test_registration begins a registration and answers its ceremony
// with the credential an authenticator makes for it, its client data naming
// origin.
func passkey_test_registration(t *testing.T, thread *sl.Thread, origin string) (string, string) {
	t.Helper()
	ceremony, credential, _ := passkey_test_made(t, thread, origin, "mochi.example")
	return ceremony, credential
}

// passkey_test_made is passkey_test_registration with the site the
// authenticator data names, and the passkey made, so a test can sign with it.
func passkey_test_made(t *testing.T, thread *sl.Thread, origin string, site string) (string, string, *passkey_test_passkey) {
	t.Helper()
	begun, err := api_user_passkey_register_begin(thread, sl.NewBuiltin("mochi.user.passkey.register.begin", api_user_passkey_register_begin), nil, nil)
	if err != nil {
		t.Fatalf("register.begin: %v", err)
	}
	value, _, _ := begun.(*sl.Dict).Get(sl.String("ceremony"))
	ceremony, _ := sl.AsString(value)
	row, _ := db_open("db/sessions.db").row("select challenge from ceremonies where id=?", ceremony)
	if row == nil {
		t.Fatal("register.begin stored no ceremony")
	}
	challenge := row["challenge"].(string)

	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	public, err := webauthncbor.Marshal(webauthncose.EC2PublicKeyData{
		PublicKeyData: webauthncose.PublicKeyData{KeyType: 2, Algorithm: -7},
		Curve:         1,
		XCoord:        key.X.FillBytes(make([]byte, 32)),
		YCoord:        key.Y.FillBytes(make([]byte, 32)),
	})
	if err != nil {
		t.Fatal(err)
	}
	identifier := make([]byte, 16)
	rand.Read(identifier)
	party := sha256.Sum256([]byte(site))
	data := append(party[:], 0x45, 0, 0, 0, 0) // present, verified, attested; count 0
	data = append(data, make([]byte, 16)...)   // no authenticator model
	data = append(data, byte(len(identifier)>>8), byte(len(identifier)))
	data = append(data, identifier...)
	data = append(data, public...)
	attestation, err := webauthncbor.Marshal(map[string]any{"fmt": "none", "attStmt": map[string]any{}, "authData": data})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := json.Marshal(map[string]any{"type": "webauthn.create", "challenge": challenge, "origin": origin})
	encode := base64.RawURLEncoding.EncodeToString
	credential, _ := json.Marshal(map[string]any{
		"id": encode(identifier), "rawId": encode(identifier), "type": "public-key",
		"response": map[string]any{"clientDataJSON": encode(client), "attestationObject": encode(attestation)},
	})
	return ceremony, string(credential), &passkey_test_passkey{key: key, identifier: identifier}
}

// passkey_test_assertion is the authenticator's answer to a sign-in or
// step-up challenge with passkey: client data naming origin, authenticator
// data naming site, signed with the passkey's key, for the user named. Each
// answer counts one more signature, as a device-bound passkey does.
func passkey_test_assertion(t *testing.T, passkey *passkey_test_passkey, challenge string, origin string, site string, user string) map[string]any {
	t.Helper()
	passkey.count++
	party := sha256.Sum256([]byte(site))
	data := append(party[:], 0x05, 0, 0, 0, passkey.count) // present, verified
	client, _ := json.Marshal(map[string]any{"type": "webauthn.get", "challenge": challenge, "origin": origin})
	hash := sha256.Sum256(client)
	digest := sha256.Sum256(append(append([]byte{}, data...), hash[:]...))
	signature, err := ecdsa.SignASN1(rand.Reader, passkey.key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	return map[string]any{
		"id": encode(passkey.identifier), "rawId": encode(passkey.identifier), "type": "public-key",
		"response": map[string]any{
			"clientDataJSON": encode(client), "authenticatorData": encode(data),
			"signature": encode(signature), "userHandle": encode([]byte(user)),
		},
	}
}

// passkey_test_challenge is the challenge a ceremony was begun with.
func passkey_test_challenge(t *testing.T, ceremony string) string {
	t.Helper()
	row, _ := db_open("db/sessions.db").row("select challenge from ceremonies where id=?", ceremony)
	if row == nil {
		t.Fatalf("no ceremony %q", ceremony)
	}
	return row["challenge"].(string)
}

// passkey_test_signin begins a sign-in at the site and answers it with an
// assertion of passkey whose client data names origin and authenticator data
// site, answering what sign-in finishes with.
func passkey_test_signin(t *testing.T, passkey *passkey_test_passkey, origin string, site string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/begin", nil)
	web_passkey_login_begin(c)
	var begun struct {
		Ceremony string `json:"ceremony"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &begun); err != nil || begun.Ceremony == "" {
		t.Fatalf("sign-in did not begin: %d %s", recorder.Code, recorder.Body.String())
	}
	assertion := passkey_test_assertion(t, passkey, passkey_test_challenge(t, begun.Ceremony), origin, site, "u-passkey")
	assertion["ceremony"] = begun.Ceremony
	body, _ := json.Marshal(assertion)

	recorder = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/finish", strings.NewReader(string(body)))
	web_passkey_login_finish(c)
	return recorder
}

// passkey_test_kept registers a passkey from the site's own page, as a
// browser does, and keeps it to sign with.
func passkey_test_kept(t *testing.T, thread *sl.Thread) *passkey_test_passkey {
	t.Helper()
	ceremony, credential, passkey := passkey_test_made(t, thread, passkey_test_site, "mochi.example")
	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("CONTROL: registering the passkey from the site's page failed: %v %v", result, err)
	}
	return passkey
}

// passkey_test_finish answers the ceremony through register.finish.
func passkey_test_finish(thread *sl.Thread, ceremony string, credential string) (sl.Value, error) {
	return api_user_passkey_register_finish(thread, sl.NewBuiltin("mochi.user.passkey.register.finish", api_user_passkey_register_finish),
		sl.Tuple{sl.String(ceremony), sl.String(credential), sl.String("Phone")}, nil)
}

func passkey_test_stored(t *testing.T) int64 {
	t.Helper()
	row, _ := db_open("db/users.db").row("select count(*) as n from credentials where user='u-passkey'")
	return row_int(row, "n")
}

func TestWebOriginRegistersAPasskey(t *testing.T) {
	thread := passkey_test_thread(t)
	ceremony, credential := passkey_test_registration(t, thread, passkey_test_site)

	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("CONTROL: a passkey made on the site's own page was refused: %v %v", result, err)
	}
	if passkey_test_stored(t) != 1 {
		t.Error("the passkey was not stored")
	}
}

func TestAndroidClientRegistersAPasskey(t *testing.T) {
	thread := passkey_test_thread(t)
	ceremony, credential := passkey_test_registration(t, thread, passkey_test_android)

	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("THE POINT: a passkey the Mochi Android client made for the site was refused: %v %v", result, err)
	}
	if passkey_test_stored(t) != 1 {
		t.Error("the passkey was not stored")
	}
}

// A passkey registered from the site's page signs in through the Android
// client, and confirms it is the user. The fixture's user also has an
// authenticator, so the passkey is the first of two factors: the sign-in
// answers a partial session waiting for the second.
func TestAndroidClientSignsInAndStepsUpWithAPasskey(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey := passkey_test_kept(t, thread)

	answer := passkey_test_signin(t, passkey, passkey_test_android, "mochi.example")
	var signed struct {
		Factor  bool   `json:"mfa"`
		Partial string `json:"partial"`
	}
	json.Unmarshal(answer.Body.Bytes(), &signed)
	if answer.Code != http.StatusOK || !signed.Factor || signed.Partial == "" {
		t.Errorf("THE POINT: a sign-in from the Android client answered %d %s, want the passkey factor accepted", answer.Code, answer.Body.String())
	}

	step := passkey_test_begin(t, thread)
	assertion, _ := json.Marshal(passkey_test_assertion(t, passkey, passkey_test_challenge(t, step), passkey_test_android, "mochi.example", "u-passkey"))
	if result, err := passkey_test_verify(thread, step, string(assertion)); err != nil || result == sl.None {
		t.Errorf("THE POINT: a step-up from the Android client was refused: %v %v", result, err)
	}
}

// The Android client's origin is not tied to a site, so the authenticator
// data's site is what ties its ceremony to this server: a ceremony for
// another site is refused whoever's origin it names.
func TestAndroidCeremonyForAnotherSiteIsRefused(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	ceremony, credential, _ := passkey_test_made(t, thread, passkey_test_android, "elsewhere.example")
	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result != sl.None {
		t.Errorf("THE POINT: a registration for another site was not refused: %v %v", result, err)
	}
	if passkey_test_stored(t) != 0 {
		t.Error("a passkey for another site was stored")
	}

	passkey := passkey_test_kept(t, thread)
	if answer := passkey_test_signin(t, passkey, passkey_test_android, "elsewhere.example"); answer.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: a sign-in for another site answered %d, want 401", answer.Code)
	}
	step := passkey_test_begin(t, thread)
	assertion, _ := json.Marshal(passkey_test_assertion(t, passkey, passkey_test_challenge(t, step), passkey_test_android, "elsewhere.example", "u-passkey"))
	if result, err := passkey_test_verify(thread, step, string(assertion)); err != nil || result != sl.None {
		t.Errorf("THE POINT: a step-up for another site was not refused: %v %v", result, err)
	}
}

func TestRefusedPasskeyRegistrationIsARefusal(t *testing.T) {
	other := sha256.Sum256([]byte("another app's certificate"))
	for _, origin := range []string{
		"https://elsewhere.example",
		// THE POINT: only the Mochi client's certificate, not any app's.
		"android:apk-key-hash:" + base64.RawURLEncoding.EncodeToString(other[:]),
	} {
		thread := passkey_test_thread(t)
		ceremony, credential := passkey_test_registration(t, thread, origin)

		result, err := passkey_test_finish(thread, ceremony, credential)
		// A credential that does not verify answers None, as a step-up's
		// does, rather than failing the action as a server error that emails
		// the administrator.
		if err != nil {
			t.Errorf("%s: a refused registration failed as an error: %v", origin, err)
		}
		if result != sl.None {
			t.Errorf("%s: a passkey for another origin was accepted: %v", origin, result)
		}
		if passkey_test_stored(t) != 0 {
			t.Errorf("%s: a refused passkey was stored", origin)
		}
	}
}

// passkey_test_fingerprint is the Android client's release certificate as
// assetlinks.json writes it, copied from clients/android/Makefile's
// certificate, the one its sign step checks every release for.
const passkey_test_fingerprint = "16:DF:6A:4B:95:22:92:3C:CA:3B:06:CE:0D:FF:DB:37:7A:59:D3:8A:9E:A8:CB:50:D6:0C:51:CA:5B:89:DC:8B"

// TestAssetLinksNameTheAndroidClient: the engines core ships answer
// /.well-known/assetlinks.json on any address, naming the Android client's
// package and release certificate for passkeys and nothing more, so
// Credential Manager lets the client use the site's passkeys and the site's
// links still open in the browser.
func TestAssetLinksNameTheAndroidClient(t *testing.T) {
	engines_test_reset(t)
	gin.SetMode(gin.TestMode)
	engines_start()

	for _, host := range []string{"mochi.example", "other.example:8443"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "https://"+host+"/.well-known/assetlinks.json", nil)
		if !engine_route(c) {
			t.Fatalf("THE POINT: no engine answers /.well-known/assetlinks.json at %s", host)
		}
		if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("%s: answered %d %q, want 200 JSON", host, w.Code, w.Header().Get("Content-Type"))
		}
		var links []struct {
			Relation []string `json:"relation"`
			Target   struct {
				Namespace    string   `json:"namespace"`
				Package      string   `json:"package_name"`
				Fingerprints []string `json:"sha256_cert_fingerprints"`
			} `json:"target"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &links); err != nil || len(links) != 1 {
			t.Fatalf("%s: not one statement: %v %s", host, err, w.Body.String())
		}
		link := links[0]
		if len(link.Relation) != 1 || link.Relation[0] != "delegate_permission/common.get_login_creds" {
			t.Errorf("%s: relations %v, want passkeys alone", host, link.Relation)
		}
		if link.Target.Namespace != "android_app" || link.Target.Package != "org.mochios.mochi" {
			t.Errorf("%s: names %s %s, not the Mochi Android client", host, link.Target.Namespace, link.Target.Package)
		}
		if len(link.Target.Fingerprints) != 1 || link.Target.Fingerprints[0] != passkey_test_fingerprint {
			t.Errorf("%s: certificates %v, want the release certificate alone", host, link.Target.Fingerprints)
		}
	}

	// Only a GET or HEAD of the path itself is answered; anything else is not
	// found, rather than handed on to the home page.
	load_core_labels()
	for _, probe := range []struct {
		method, path string
		status       int
	}{
		{"HEAD", "/.well-known/assetlinks.json", http.StatusOK},
		{"POST", "/.well-known/assetlinks.json", http.StatusNotFound},
		{"PUT", "/.well-known/assetlinks.json", http.StatusNotFound},
		{"GET", "/.well-known/assetlinks.json/other", http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(probe.method, "https://mochi.example"+probe.path, nil)
		if !engine_route(c) || w.Code != probe.status {
			t.Errorf("%s %s answered %d, want %d from the engine", probe.method, probe.path, w.Code, probe.status)
		}
	}

	// The certificate assetlinks.json names is the one whose origin
	// ceremonies are accepted from.
	digest, _ := hex.DecodeString(strings.ReplaceAll(passkey_test_fingerprint, ":", ""))
	if "android:apk-key-hash:"+base64.RawURLEncoding.EncodeToString(digest) != passkey_test_android {
		t.Error("assetlinks.json and the accepted origin name different certificates")
	}
}

// passkey_test_refused checks that err is a 400 refusal under key: answered in
// the reader's language and logged at info, where a plain error is a server
// fault that mails the administrator.
func passkey_test_refused(t *testing.T, what string, err error, key string) {
	t.Helper()
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: %s failed as a server error: %v", what, err)
		return
	}
	if refusal.Status != http.StatusBadRequest || refusal.Key != key {
		t.Errorf("%s was refused %d %s, want 400 %s", what, refusal.Status, refusal.Key, key)
	}
	if english := refusal.Error(); english == key || english == "" {
		t.Errorf("%s: %s has no English label", what, key)
	}
}

// passkey_test_expire ends a ceremony's five minutes.
func passkey_test_expire(ceremony string) {
	db_open("db/sessions.db").exec("update ceremonies set expires=? where id=?", now()-1, ceremony)
}

func TestPasskeyRegistrationPastItsCeremonyIsARefusal(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	ceremony, credential := passkey_test_registration(t, thread, passkey_test_site)
	passkey_test_expire(ceremony)

	_, err := passkey_test_finish(thread, ceremony, credential)
	passkey_test_refused(t, "a registration past its ceremony", err, "errors.passkey_expired")
	if passkey_test_stored(t) != 0 {
		t.Error("a passkey was stored for an expired ceremony")
	}
}

func TestPasskeyRegistrationThatDoesNotParseIsARefusal(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	ceremony, _ := passkey_test_registration(t, thread, passkey_test_site)

	_, err := passkey_test_finish(thread, ceremony, "{}")
	passkey_test_refused(t, "a registration that does not parse", err, "errors.invalid_credential")
	if passkey_test_stored(t) != 0 {
		t.Error("a passkey was stored for a credential that does not parse")
	}
}

// passkey_test_stepup registers a passkey and begins a step-up with it.
func passkey_test_stepup(t *testing.T) (*sl.Thread, string) {
	t.Helper()
	thread := passkey_test_thread(t)
	ceremony, credential := passkey_test_registration(t, thread, passkey_test_site)
	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("CONTROL: registering the passkey to step up with failed: %v %v", result, err)
	}
	return thread, passkey_test_begin(t, thread)
}

// passkey_test_begin begins a step-up, answering its ceremony.
func passkey_test_begin(t *testing.T, thread *sl.Thread) string {
	t.Helper()
	begun, err := api_user_passkey_verify_begin(thread, sl.NewBuiltin("mochi.user.passkey.verify.begin", api_user_passkey_verify_begin), nil, nil)
	if err != nil {
		t.Fatalf("verify.begin: %v", err)
	}
	value, _, _ := begun.(*sl.Dict).Get(sl.String("ceremony"))
	ceremony, _ := sl.AsString(value)
	return ceremony
}

// passkey_test_verify answers a step-up ceremony through verify.finish.
func passkey_test_verify(thread *sl.Thread, ceremony string, assertion string) (sl.Value, error) {
	return api_user_passkey_verify_finish(thread, sl.NewBuiltin("mochi.user.passkey.verify.finish", api_user_passkey_verify_finish),
		sl.Tuple{sl.String(ceremony), sl.String(assertion)}, nil)
}

func TestPasskeyStepUpPastItsCeremonyIsARefusal(t *testing.T) {
	load_core_labels()
	thread, ceremony := passkey_test_stepup(t)
	passkey_test_expire(ceremony)

	_, err := passkey_test_verify(thread, ceremony, "{}")
	passkey_test_refused(t, "a step-up past its ceremony", err, "errors.reauthentication_required")
}

func TestPasskeyStepUpThatDoesNotParseIsARefusal(t *testing.T) {
	load_core_labels()
	thread, ceremony := passkey_test_stepup(t)

	_, err := passkey_test_verify(thread, ceremony, "{}")
	passkey_test_refused(t, "a step-up that does not parse", err, "errors.invalid_credential")
}

// passkey_test_fault checks that err is a server fault, which mails the
// administrator, and not a refusal, which tells the user to try again.
func passkey_test_fault(t *testing.T, what string, err error) {
	t.Helper()
	var refusal *Refusal
	if err == nil {
		t.Errorf("THE POINT: %s answered no error", what)
	} else if errors.As(err, &refusal) {
		t.Errorf("THE POINT: %s was refused as the user's doing (%s), hiding the fault from the administrator", what, refusal.Key)
	}
}

// passkey_test_unreadable makes reading a ceremony fail while call runs. The
// statement prepares and fails as it is stepped, as it does on a busy or
// damaged database; a missing table would fail before that.
func passkey_test_unreadable(call func() error) error {
	sessions := db_open("db/sessions.db")
	sessions.exec("alter table ceremonies rename to ceremonies_away")
	sessions.exec("create view ceremonies as select id, type, user, challenge, abs(-9223372036854775807 - id_overflow) as data, expires from (select *, 1 as id_overflow from ceremonies_away)")
	defer sessions.exec("alter table ceremonies_away rename to ceremonies")
	defer sessions.exec("drop view ceremonies")
	return call()
}

// passkey_test_undecodable spoils a ceremony's stored data.
func passkey_test_undecodable(ceremony string) {
	db_open("db/sessions.db").exec("update ceremonies set data='{' where id=?", ceremony)
}

func TestPasskeyRegistrationWhoseCeremonyFailsIsAFault(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	ceremony, credential := passkey_test_registration(t, thread, passkey_test_site)
	err := passkey_test_unreadable(func() error {
		_, err := passkey_test_finish(thread, ceremony, credential)
		return err
	})
	passkey_test_fault(t, "a registration whose ceremony could not be read", err)

	ceremony, credential = passkey_test_registration(t, thread, passkey_test_site)
	passkey_test_undecodable(ceremony)
	_, err = passkey_test_finish(thread, ceremony, credential)
	passkey_test_fault(t, "a registration whose ceremony could not be decoded", err)

	if passkey_test_stored(t) != 0 {
		t.Error("a passkey was stored for a ceremony that failed")
	}
}

func TestPasskeyStepUpWhoseCeremonyFailsIsAFault(t *testing.T) {
	load_core_labels()
	thread, ceremony := passkey_test_stepup(t)
	err := passkey_test_unreadable(func() error {
		_, err := passkey_test_verify(thread, ceremony, "{}")
		return err
	})
	passkey_test_fault(t, "a step-up whose ceremony could not be read", err)

	ceremony = passkey_test_begin(t, thread)
	passkey_test_undecodable(ceremony)
	_, err = passkey_test_verify(thread, ceremony, "{}")
	passkey_test_fault(t, "a step-up whose ceremony could not be decoded", err)
}

// passkey_test_login answers the status of finishing a sign-in ceremony.
func passkey_test_login(ceremony string) int {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/finish", strings.NewReader(`{"ceremony": "`+ceremony+`"}`))
	web_passkey_login_finish(c)
	return recorder.Code
}

func TestPasskeyLoginWhoseCeremonyFailsIsAFault(t *testing.T) {
	load_core_labels()
	passkey_test_thread(t)
	begin := func() {
		db_open("db/sessions.db").exec("replace into ceremonies (id, type, user, challenge, data, expires) values ('signin', 'login', '', '', '{}', ?)", now()+300)
	}

	if status := passkey_test_login("signin"); status != http.StatusBadRequest {
		t.Errorf("CONTROL: a sign-in with no ceremony answered %d, want 400", status)
	}

	begin()
	passkey_test_unreadable(func() error {
		if status := passkey_test_login("signin"); status != http.StatusInternalServerError {
			t.Errorf("THE POINT: a sign-in whose ceremony could not be read answered %d, want 500", status)
		}
		return nil
	})

	begin()
	passkey_test_undecodable("signin")
	if status := passkey_test_login("signin"); status != http.StatusInternalServerError {
		t.Errorf("THE POINT: a sign-in whose ceremony could not be decoded answered %d, want 500", status)
	}
}

// db.row tells no row from a read that failed: a statement that prepares and
// fails as it is stepped is an error, not an absent row.
func TestRowReportsAReadThatFails(t *testing.T) {
	passkey_test_thread(t)
	sessions := db_open("db/sessions.db")
	if row, err := sessions.row("select id from ceremonies where id='none'"); row != nil || err != nil {
		t.Errorf("CONTROL: no row answered %v %v", row, err)
	}
	if row, err := sessions.row("select abs(-9223372036854775807 - n) as value from (select 1 as n)"); row != nil || err == nil {
		t.Errorf("THE POINT: a read that failed answered %v %v", row, err)
	}
}
