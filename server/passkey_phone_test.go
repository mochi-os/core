// Mochi server: who may complete a passkey ceremony. Only the page's own web
// origin: the Mochi Android client signs for its certificate, which every
// Mochi server would have to accept, so a server could hand on another's
// ceremony until the client checks the site it is asked to sign for. A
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
	return thread
}

// passkey_test_registration begins a registration and answers its ceremony
// with the credential an authenticator makes for it, its client data naming
// origin.
func passkey_test_registration(t *testing.T, thread *sl.Thread, origin string) (string, string) {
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
	party := sha256.Sum256([]byte("mochi.example"))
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
	return ceremony, string(credential)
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

func TestRefusedPasskeyRegistrationIsARefusal(t *testing.T) {
	other := sha256.Sum256([]byte("another app's certificate"))
	for _, origin := range []string{
		"https://elsewhere.example",
		"android:apk-key-hash:" + base64.RawURLEncoding.EncodeToString(other[:]),
		// THE POINT: the Mochi app's own signature, which every Mochi server
		// would accept alike, so one could relay another's ceremony.
		passkey_test_android,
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
