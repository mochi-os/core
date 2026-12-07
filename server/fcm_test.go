// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ecdh"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	sl "go.starlark.net/starlark"
)

// Real FCM v1 response body for a dead token, as received in production
// (2026-07-07): 404 whose details carry errorCode UNREGISTERED.
const fcm_body_unregistered = `{
  "error": {
    "code": 404,
    "message": "Requested entity was not found.",
    "status": "NOT_FOUND",
    "details": [
      {
        "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
        "errorCode": "UNREGISTERED"
      }
    ]
  }
}`

// 404 without the UNREGISTERED detail — the shape a wrong project ID in
// fcm.service_account produces. Must NOT retire: the token is fine, the
// request path is wrong, and retiring would delete live registrations.
const fcm_body_project_missing = `{
  "error": {
    "code": 404,
    "message": "The requested URL was not found on this server.",
    "status": "NOT_FOUND"
  }
}`

// 400 INVALID_ARGUMENT blaming the token itself — malformed token, retire.
const fcm_body_token_invalid = `{
  "error": {
    "code": 400,
    "message": "The registration token is not a valid FCM registration token",
    "status": "INVALID_ARGUMENT"
  }
}`

// 400 INVALID_ARGUMENT blaming a payload field — a server-side envelope
// bug, not a dead token. Must NOT retire.
const fcm_body_payload_invalid = `{
  "error": {
    "code": 400,
    "message": "Invalid value at 'message.data[0].value' (TYPE_STRING)",
    "status": "INVALID_ARGUMENT"
  }
}`

func TestFcmRetire(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		retire bool
	}{
		{"404 UNREGISTERED retires", 404, fcm_body_unregistered, true},
		{"404 without UNREGISTERED does not retire", 404, fcm_body_project_missing, false},
		{"404 unparseable body does not retire", 404, "not found", false},
		{"400 INVALID_ARGUMENT on token retires", 400, fcm_body_token_invalid, true},
		{"400 INVALID_ARGUMENT on payload does not retire", 400, fcm_body_payload_invalid, false},
		{"500 does not retire", 500, `{"error":{"status":"INTERNAL"}}`, false},
		{"401 does not retire", 401, `{"error":{"status":"UNAUTHENTICATED"}}`, false},
		// A token of another Firebase project, as every token becomes when its
		// account is restored onto another server: it can never work here.
		{"403 SENDER_ID_MISMATCH retires", 403, `{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"SENDER_ID_MISMATCH"}]}}`, true},
		{"403 without SENDER_ID_MISMATCH does not retire", 403, `{"error":{"code":403,"status":"PERMISSION_DENIED"}}`, false},
	}
	for _, c := range cases {
		if got := fcm_retire(c.status, []byte(c.body)); got != c.retire {
			t.Errorf("%s: fcm_retire(%d, ...) = %v, want %v", c.name, c.status, got, c.retire)
		}
	}
	if !fcm_too_big(400, []byte(`{"error":{"code":400,"message":"Message is too big","status":"INVALID_ARGUMENT"}}`)) {
		t.Error("a message FCM refuses as too big is not recognised, so it is retried every time")
	}
	if fcm_too_big(400, []byte(fcm_body_payload_invalid)) {
		t.Error("an envelope fault was read as a message too big")
	}
}

// TestFcmMintsOutsideTheLock: the cache's lock was held across the token
// mint, a request with a 15-second timeout, and a failure was not remembered,
// so during an outage every FCM push waited its turn and then its own timeout,
// each holding a place every other push is sent from. Callers now share one
// mint in flight, and a failure fails the pushes behind it at once until the
// backoff ends.
func TestFcmMintsOutsideTheLock(t *testing.T) {
	previous := fcm_mint
	var mints int32
	release := make(chan struct{})
	failing := false
	fcm_mint = func(*fcm_service_account) (string, time.Time, error) {
		atomic.AddInt32(&mints, 1)
		<-release
		if failing {
			return "", time.Time{}, errors.New("token endpoint down")
		}
		return "minted", time.Now().Add(time.Hour), nil
	}
	fcm_access_token_mu.Lock()
	saved := []any{fcm_access_token_cache, fcm_access_token_cache_key, fcm_access_token_failure, fcm_access_token_failed, fcm_access_token_failkey}
	fcm_access_token_mu.Unlock()
	t.Cleanup(func() {
		fcm_mint = previous
		fcm_access_token_mu.Lock()
		fcm_access_token_cache = saved[0].(fcm_access_token_record)
		fcm_access_token_cache_key = saved[1].(string)
		fcm_access_token_failure, _ = saved[2].(error)
		fcm_access_token_failed = saved[3].(time.Time)
		fcm_access_token_failkey = saved[4].(string)
		fcm_access_token_mu.Unlock()
	})

	sa := &fcm_service_account{PrivateKey: "key-" + uid(), ClientEmail: "single@example.com"}
	results := make(chan string, 5)
	for i := 0; i < 5; i++ {
		go func() {
			token, _ := fcm_access_token(sa)
			results <- token
		}()
	}
	// While the mint is in flight, the lock is free.
	locked := make(chan struct{})
	go func() {
		fcm_access_token_mu.Lock()
		fcm_access_token_mu.Unlock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("THE POINT: the cache's lock is held while a token is minted")
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	for i := 0; i < 5; i++ {
		if token := <-results; token != "minted" {
			t.Errorf("a caller got %q, want the shared token", token)
		}
	}
	if n := atomic.LoadInt32(&mints); n != 1 {
		t.Errorf("THE POINT: %d mints for five callers at once, want one shared", n)
	}

	// A failure is remembered: the next caller fails at once, minting nothing.
	failing = true
	release = make(chan struct{})
	close(release)
	down := &fcm_service_account{PrivateKey: "key-" + uid(), ClientEmail: "down@example.com"}
	if _, err := fcm_access_token(down); err == nil {
		t.Fatal("CONTROL: the failing mint answered a token")
	}
	before := atomic.LoadInt32(&mints)
	if _, err := fcm_access_token(down); !errors.Is(err, fcm_mint_failed) {
		t.Errorf("a caller inside the backoff was answered %v, want the remembered failure", err)
	}
	if atomic.LoadInt32(&mints) != before {
		t.Error("THE POINT: a caller inside the backoff minted again, spending the endpoint's timeout")
	}
}

// TestFcmTransient: the split that decides whether a failed send emails the
// operator. A 5xx is Google's and the push queue clears it; a 4xx we do not
// retire on is ours, and no retry will fix it.
func TestFcmTransient(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		transient bool
	}{
		{"500 internal is transient", 500, true},
		{"502 bad gateway is transient", 502, true},
		{"503 unavailable is transient", 503, true},
		{"401 rejected credentials is not", 401, false},
		{"403 forbidden is not", 403, false},
		{"400 malformed envelope is not", 400, false},
		{"429 exhausted quota is not", 429, false},
		{"404 is not", 404, false},
	}
	for _, c := range cases {
		if got := fcm_transient(c.status); got != c.transient {
			t.Errorf("%s: fcm_transient(%d) = %v, want %v", c.name, c.status, got, c.transient)
		}
	}
}

func TestFcmErrorCode(t *testing.T) {
	cases := []struct {
		name string
		body string
		code string
	}{
		{"details errorCode preferred", fcm_body_unregistered, "UNREGISTERED"},
		{"falls back to status", fcm_body_project_missing, "NOT_FOUND"},
		{"unparseable is empty", "not json", ""},
	}
	for _, c := range cases {
		if got := fcm_error_code([]byte(c.body)); got != c.code {
			t.Errorf("%s: fcm_error_code(...) = %q, want %q", c.name, got, c.code)
		}
	}
}

func TestFcmSummariseError(t *testing.T) {
	if got := fcm_summarise_error(404, []byte(fcm_body_unregistered)); got != "FCM 404 UNREGISTERED" {
		t.Errorf("fcm_summarise_error = %q, want %q", got, "FCM 404 UNREGISTERED")
	}
	if got := fcm_summarise_error(502, []byte("bad gateway")); got != "FCM 502" {
		t.Errorf("fcm_summarise_error = %q, want %q", got, "FCM 502")
	}
}

// fcm_test_keyed is an account's data holding the RFC 8291 example's receiving
// keys, so what is sealed to it opens with webpush_test_receiver.
func fcm_test_keyed(token string) map[string]any {
	return map[string]any{"token": token, "auth": webpush_example_auth, "p256dh": webpush_example_p256dh}
}

// fcm_test_open opens a sealed message's one field as the device does.
func fcm_test_open(t *testing.T, message map[string]string) map[string]string {
	t.Helper()
	if len(message) != 1 || message["encrypted"] == "" {
		t.Fatalf("message fields %v, want one, encrypted", message)
	}
	sealed := webpush_test_decode(t, message["encrypted"])
	plain := webpush_open(t, sealed, webpush_test_receiver(t), webpush_test_decode(t, webpush_example_auth))
	var fields map[string]string
	if err := json.Unmarshal(plain, &fields); err != nil {
		t.Fatalf("sealed message is not JSON: %v", err)
	}
	return fields
}

func TestFcmMessageSealsToTheAccountKeys(t *testing.T) {
	fields := map[string]string{"title": "Ann", "body": "Meet at <noon> & bring cake", "link": "/chat/c1", "tag": "chat-message-c1", "app": "chat", "id": "n1"}
	message, err := fcm_message(fcm_test_keyed("t1"), fields)
	if err != nil {
		t.Fatalf("fcm_message: %v", err)
	}
	if got := fcm_test_open(t, message); !maps.Equal(got, fields) {
		t.Errorf("opened %v, want %v", got, fields)
	}
}

// fcm_android_vector is a notification sealed as fcm_message seals one, with
// the RFC 8291 example's salt, sender and receiver keys. The Android client's
// PushDeliveryTest opens this same value and posts it, so the two sides agree
// on the encryption and the fields.
const fcm_android_vector = "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_e3dpFEvCgNBCO4btNu21Z2ja9mapHA9O99CArl-2yB7bdUTw6QjSYewT32l_OlBsXAOoWo0nxg683r4mWK2ug-muw0c0ACeqTbKIiQnNLr655hGsbtfhNucZNPEU4Q9x1qEuDWDgG_nNJPKk8OPhgG5goiOw4EECe9lpi"

func TestFcmSealIsWhatTheAndroidClientOpens(t *testing.T) {
	sender, err := ecdh.P256().NewPrivateKey(webpush_test_decode(t, webpush_example_sender))
	if err != nil {
		t.Fatalf("sender key: %v", err)
	}
	fields := map[string]string{"title": "Ann", "body": "Meet at noon", "link": "/chat/c1", "tag": "t1", "app": "12254aHfG39LqrizXg8Wv7", "id": "n1"}
	sealed, err := webpush_seal(fcm_plaintext(fields),
		webpush_test_decode(t, webpush_example_auth),
		webpush_test_decode(t, webpush_example_p256dh),
		webpush_test_decode(t, webpush_example_salt), sender)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if got := base64.RawURLEncoding.EncodeToString(sealed); got != fcm_android_vector {
		t.Errorf("sealed\n got %s\nwant %s", got, fcm_android_vector)
	}
}

// TestFcmMessageIsPlainWithoutKeys: an account an app registered without keys
// is sent the fields as they are, which is all such an app reads.
func TestFcmMessageIsPlainWithoutKeys(t *testing.T) {
	fields := map[string]string{"title": "Ann", "body": "Hello"}
	message, err := fcm_message(map[string]any{"token": "t1"}, fields)
	if err != nil {
		t.Fatalf("fcm_message: %v", err)
	}
	if !maps.Equal(message, fields) {
		t.Errorf("message %v, want the plain fields %v", message, fields)
	}
}

// TestFcmMessageNeverFallsBackToPlain: half a key pair is an error, not the
// fields in clear.
func TestFcmMessageNeverFallsBackToPlain(t *testing.T) {
	for _, data := range []map[string]any{
		{"token": "t1", "auth": webpush_example_auth},
		{"token": "t1", "p256dh": webpush_example_p256dh},
	} {
		if message, err := fcm_message(data, map[string]string{"body": "secret"}); err == nil {
			t.Errorf("data %v gave message %v, want an error", data, message)
		}
	}
}

// TestFcmMessageStaysInsideTheDataLimit: a notification at every field's cap
// still fits FCM's 4096 bytes of data once sealed and encoded, its body cut on
// a character with an ellipsis; one whose other fields alone overrun the limit
// loses its link too. A message that fits is sent whole.
func TestFcmMessageStaysInsideTheDataLimit(t *testing.T) {
	// The notifications app's caps: title 256, body 2048, link 2048 bytes; the
	// tag carries a 128 byte topic and a 256 byte object, the id up to 310.
	tag := "chat-" + strings.Repeat("t", 128) + "-" + strings.Repeat("o", 256)
	id := strings.Repeat("i", 310)
	link := "/chat/" + strings.Repeat("l", 2042)
	cases := []struct {
		name   string
		fields map[string]string
		link   string
	}{
		{"long body", map[string]string{"title": strings.Repeat("T", 256), "body": strings.Repeat("é\"", 682), "link": "/chat/c1", "tag": tag, "app": "chat", "id": id}, "/chat/c1"},
		{"long link", map[string]string{"title": strings.Repeat("T", 256), "body": strings.Repeat("b", 2048), "link": link, "tag": tag, "app": "chat", "id": id}, ""},
	}
	for _, c := range cases {
		message, err := fcm_message(fcm_test_keyed("t1"), c.fields)
		if err != nil {
			t.Fatalf("%s: fcm_message: %v", c.name, err)
		}
		if size := len("encrypted") + len(message["encrypted"]); size > 4096 {
			t.Errorf("%s: data is %d bytes, over FCM's 4096", c.name, size)
		}
		opened := fcm_test_open(t, message)
		body := opened["body"]
		if !utf8.ValidString(body) {
			t.Errorf("%s: body cut inside a character", c.name)
		}
		if c.link != "" && (!strings.HasSuffix(body, "…") || !strings.HasPrefix(c.fields["body"], strings.TrimSuffix(body, "…"))) {
			t.Errorf("%s: the %d byte body is not the original shortened with an ellipsis", c.name, len(body))
		}
		if opened["link"] != c.link {
			t.Errorf("%s: link %q, want %q", c.name, opened["link"], c.link)
		}
		if opened["title"] != c.fields["title"] || opened["tag"] != tag || opened["id"] != id {
			t.Errorf("%s: a field other than the body and link was cut", c.name)
		}
	}

	whole := map[string]string{"title": "Ann", "body": strings.Repeat("b", 2000)}
	message, err := fcm_message(fcm_test_keyed("t1"), whole)
	if err != nil {
		t.Fatalf("fcm_message: %v", err)
	}
	if got := fcm_test_open(t, message); !maps.Equal(got, whole) {
		t.Error("a message inside the limit was cut")
	}
}

// fcm_test_transport answers every request 200 and keeps its body: the
// envelope FCM would have been sent.
type fcm_test_transport struct {
	lock   sync.Mutex
	bodies [][]byte
}

func (f *fcm_test_transport) RoundTrip(request *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(request.Body)
	f.lock.Lock()
	f.bodies = append(f.bodies, body)
	f.lock.Unlock()
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}")), Request: request}, nil
}

// data is the data of each envelope sent, in order.
func (f *fcm_test_transport) data(t *testing.T) []map[string]string {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	out := []map[string]string{}
	for _, body := range f.bodies {
		var envelope struct {
			Message struct {
				Token string            `json:"token"`
				Data  map[string]string `json:"data"`
			} `json:"message"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			t.Fatalf("envelope is not JSON: %v", err)
		}
		out = append(out, envelope.Message.Data)
	}
	return out
}

// fcm_test_capture configures a service account whose access token is already
// cached, and puts every send through a transport that records it, so fcm_send
// runs whole without reaching Google.
func fcm_test_capture(t *testing.T) (*User, *fcm_test_transport) {
	t.Helper()
	user := create_test_user(t)
	db_create()
	// The settings database comes with users.db, which a user's own files
	// then need a row in.
	db_open("db/users.db").exec("insert into users (uid, username) values (?, ?)", user.UID, user.Username)
	db_user(user, "user")
	const key, email = "test-key", "test@example.com"
	setting_set("fcm.service_account", `{"type":"service_account","project_id":"test","private_key":"`+key+`","client_email":"`+email+`"}`)
	hash := sha256.Sum256([]byte(key + "|" + email))
	fcm_access_token_mu.Lock()
	cache, cache_key := fcm_access_token_cache, fcm_access_token_cache_key
	fcm_access_token_cache = fcm_access_token_record{token: "access", expires: time.Now().Add(time.Hour)}
	fcm_access_token_cache_key = base64.RawURLEncoding.EncodeToString(hash[:])
	fcm_access_token_mu.Unlock()
	transport := &fcm_test_transport{}
	previous := http.DefaultTransport
	http.DefaultTransport = transport
	t.Cleanup(func() {
		http.DefaultTransport = previous
		fcm_access_token_mu.Lock()
		fcm_access_token_cache, fcm_access_token_cache_key = cache, cache_key
		fcm_access_token_mu.Unlock()
	})
	return user, transport
}

// TestFcmSendSealsNotificationsAndSyncSignals: what reaches Google for an
// account holding keys is one sealed field, for a notification and for a sync
// signal alike, and the notification's text appears nowhere in the envelope;
// an account without keys is sent today's plain fields on both paths.
func TestFcmSendSealsNotificationsAndSyncSignals(t *testing.T) {
	user, transport := fcm_test_capture(t)

	if success, _, _, detail := account_deliver_fcm(fcm_test_keyed("t1"), "Ann", "Meet at noon", "/chat/c1", "chat-message-c1", "chat", "n1"); !success {
		t.Fatalf("sealed delivery failed: %s", detail)
	}
	if success, _, _, detail := account_deliver_fcm(map[string]any{"token": "t2"}, "Bob", "Hello", "/chat/c2", "chat-message-c2", "chat", "n2"); !success {
		t.Fatalf("plain delivery failed: %s", detail)
	}
	db := db_user(user, "user")
	keyed, _ := json.Marshal(fcm_test_keyed("t3"))
	db.exec("insert into accounts (id, type, identifier, data, created, verified) values ('keyed', 'fcm', 'i3', ?, 1, 1)", string(keyed))
	account_sync_send(user, "contacts")
	db.exec("delete from accounts where id='keyed'")
	db.exec(`insert into accounts (id, type, identifier, data, created, verified) values ('plain', 'fcm', 'i4', '{"token":"t4"}', 1, 1)`)
	account_sync_send(user, "contacts")

	sent := transport.data(t)
	if len(sent) != 4 {
		t.Fatalf("%d messages sent, want 4", len(sent))
	}
	// Spaces never occur in base64, so the body cannot appear in ciphertext
	// by chance.
	if body := string(transport.bodies[0]); strings.Contains(body, "Meet at noon") {
		t.Errorf("the sealed notification's text reached Google: %s", body)
	}
	want := map[string]string{"title": "Ann", "body": "Meet at noon", "link": "/chat/c1", "tag": "chat-message-c1", "app": "chat", "id": "n1"}
	if got := fcm_test_open(t, sent[0]); !maps.Equal(got, want) {
		t.Errorf("sealed notification opened to %v, want %v", got, want)
	}
	plain := map[string]string{"title": "Bob", "body": "Hello", "link": "/chat/c2", "tag": "chat-message-c2", "app": "chat", "id": "n2"}
	if !maps.Equal(sent[1], plain) {
		t.Errorf("keyless notification sent %v, want the plain fields %v", sent[1], plain)
	}
	if got := fcm_test_open(t, sent[2]); !maps.Equal(got, map[string]string{"sync": "contacts"}) {
		t.Errorf("sealed sync signal opened to %v", got)
	}
	if !maps.Equal(sent[3], map[string]string{"sync": "contacts"}) {
		t.Errorf("keyless sync signal sent %v, want the plain field", sent[3])
	}
}

// fcm_test_stored is the data an fcm account row holds.
func fcm_test_stored(t *testing.T, user *User, install string) map[string]any {
	t.Helper()
	row, _ := db_user(user, "user").row("select data from accounts where type='fcm' and identifier=?", install)
	if row == nil {
		t.Fatalf("no fcm account for %q", install)
	}
	var data map[string]any
	json.Unmarshal([]byte(row_string(row, "data")), &data)
	return data
}

// TestFcmAccountStoresTheDeviceKeys: a registration's keys are kept beside its
// token, a re-registration without them drops them, so a downgraded app is
// sent what it can read, and keys nothing can be sealed to are refused.
func TestFcmAccountStoresTheDeviceKeys(t *testing.T) {
	thread, user := device_test_thread(t)
	add := func(pairs ...string) error {
		_, err := api_account_add(thread, sl.NewBuiltin("mochi.account.add", api_account_add), sl.Tuple{sl.String("fcm")}, device_kwargs(pairs...))
		return err
	}

	if err := add("token", "t1", "install_id", "i1", "auth", webpush_example_auth, "p256dh", webpush_example_p256dh); err != nil {
		t.Fatalf("add with keys: %v", err)
	}
	data := fcm_test_stored(t, user, "i1")
	if data["token"] != "t1" || data["auth"] != webpush_example_auth || data["p256dh"] != webpush_example_p256dh {
		t.Errorf("stored %v, want the token and both keys", data)
	}

	if err := add("token", "t2", "install_id", "i1"); err != nil {
		t.Fatalf("re-register without keys: %v", err)
	}
	data = fcm_test_stored(t, user, "i1")
	if _, found := data["auth"]; found || data["token"] != "t2" {
		t.Errorf("after a keyless re-registration stored %v, want the new token alone", data)
	}

	if err := add("token", "t3", "install_id", "i1", "auth", webpush_example_auth, "p256dh", webpush_example_p256dh); err != nil {
		t.Fatalf("re-register with keys: %v", err)
	}
	if data = fcm_test_stored(t, user, "i1"); data["p256dh"] != webpush_example_p256dh || data["token"] != "t3" {
		t.Errorf("after re-registering with keys stored %v", data)
	}

	if err := add("token", "t4", "install_id", "i2"); err != nil {
		t.Fatalf("add without keys: %v", err)
	}
	if data = fcm_test_stored(t, user, "i2"); len(data) != 1 || data["token"] != "t4" {
		t.Errorf("a keyless registration stored %v, want the token alone", data)
	}

	for _, pairs := range [][]string{
		{"token", "t5", "install_id", "i5", "auth", webpush_example_auth},
		{"token", "t5", "install_id", "i5", "p256dh", webpush_example_p256dh},
		{"token", "t5", "install_id", "i5", "auth", "short", "p256dh", webpush_example_p256dh},
		{"token", "t5", "install_id", "i5", "auth", webpush_example_auth, "p256dh", webpush_example_auth},
	} {
		if err := add(pairs...); err == nil {
			t.Errorf("registration %v was accepted", pairs)
		}
	}
	if n := db_user(user, "user").integer("select count(*) from accounts where identifier='i5'"); n != 0 {
		t.Errorf("%d refused registrations stored", n)
	}
	// The same keys on an existing row are refused as well, and leave it be.
	if err := add("token", "t6", "install_id", "i1", "auth", "short", "p256dh", webpush_example_p256dh); err == nil {
		t.Error("an update with keys nothing can be sealed to was accepted")
	}
	if data = fcm_test_stored(t, user, "i1"); data["token"] != "t3" {
		t.Errorf("a refused update changed the row to %v", data)
	}
}
