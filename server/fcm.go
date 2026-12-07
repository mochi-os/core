// Mochi server: Firebase Cloud Messaging (FCM) delivery
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// FCM HTTP v1. The "fcm.service_account" setting holds a Firebase service
// account JSON; an RS256-signed JWT is exchanged for a cached OAuth2 Bearer
// token and the envelope is POSTed to
// https://fcm.googleapis.com/v1/projects/<project_id>/messages:send. Each
// server has its own Firebase project; device tokens are per-user accounts with
// type="fcm". A message to an account holding the device's Web Push keys is
// sealed to them (RFC 8291), so Google relays ciphertext.

package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	fcm_send_url_format     = "https://fcm.googleapis.com/v1/projects/%s/messages:send"
	fcm_oauth_token_url     = "https://oauth2.googleapis.com/token"
	fcm_oauth_scope         = "https://www.googleapis.com/auth/firebase.messaging"
	fcm_access_token_margin = 5 * time.Minute
	// fcm_send_attempts counts total tries, not retries: one send, then at
	// most one more.
	fcm_send_attempts = 2
	fcm_send_timeout  = 15 * time.Second
	// fcm_sealed_maximum bounds the JSON a sealed message carries. FCM refuses
	// a message whose data passes 4096 bytes; sealing adds 103 (the RFC 8291
	// header, delimiter and tag) and base64 a third, so 2800 leaves room for
	// the field's name with a margin.
	fcm_sealed_maximum = 2800
)

// fcm_retry_backoff is the pause between the two attempts. A var so tests can
// exercise the retry without spending it.
var fcm_retry_backoff = 2 * time.Second

// fcm_request_error marks a failure to build the request rather than to send
// it. The two are reported differently on the connected-accounts Test button,
// and only the send is worth retrying.
var fcm_request_error = errors.New("request build failed")

// fcm_transport_error marks a failure to reach Google at all, as opposed to a
// service account Google rejects. The first is a blip the push queue rides
// out, the second is the operator's to fix, and only the second is emailed.
var fcm_transport_error = errors.New("transport failed")

// fcm_service_account is the parsed shape of the service-account JSON. Only
// the fields we need; the JSON file has more.
type fcm_service_account struct {
	Type           string `json:"type"`
	ProjectID      string `json:"project_id"`
	PrivateKeyID   string `json:"private_key_id"`
	PrivateKey     string `json:"private_key"`
	ClientEmail    string `json:"client_email"`
	TokenURI       string `json:"token_uri"`
	UniverseDomain string `json:"universe_domain"`
}

// fcm_access_token_cache memoises the OAuth2 Bearer token to avoid minting
// a new one for every push. The token Google returns is valid for ~1h; we
// renew when within fcm_access_token_margin of expiry.
type fcm_access_token_record struct {
	token   string
	expires time.Time
}

var (
	fcm_access_token_mu    sync.Mutex
	fcm_access_token_cache fcm_access_token_record
	// fcm_access_token_cache_key is the SHA-256 of the service account
	// JSON; on credentials rotation it changes and the cache is dropped.
	fcm_access_token_cache_key string
)

// account_deliver_fcm sends a notification to one user's FCM token, which lives
// in the account row's data blob (`{"token": "...", "auth": "...", "p256dh":
// "..."}`). retire=true means the token is permanently dead and the caller
// should delete the row; refused=true that this message can never be sent.
func account_deliver_fcm(data map[string]any, title, body, link, tag, app, id string) (success, retire, refused bool, detail string) {
	token, _ := data["token"].(string)
	if token == "" {
		return false, true, false, "Account has no token"
	}
	return fcm_send(data, map[string]string{
		"title": title,
		"body":  body,
		"link":  link,
		"tag":   tag,
		"app":   app,
		"id":    id,
	})
}

// fcm_message is the data an FCM message carries to an account's device. An
// account whose app registered Web Push keys gets the fields sealed to them in
// one "encrypted" field, base64url, so Google relays ciphertext; one registered
// by an app that sent none gets the fields themselves, all that app can read.
// Keys that will not take a message are an error, never a plain message.
func fcm_message(data map[string]any, fields map[string]string) (map[string]string, error) {
	auth, _ := data["auth"].(string)
	p256dh, _ := data["p256dh"].(string)
	if auth == "" && p256dh == "" {
		return fields, nil
	}
	sealed, err := webpush_encrypt(fcm_plaintext(fields), auth, p256dh)
	if err != nil {
		return nil, err
	}
	return map[string]string{"encrypted": base64.RawURLEncoding.EncodeToString(sealed)}, nil
}

// fcm_plaintext is the JSON a sealed message carries, inside
// fcm_sealed_maximum: an overlong body is shortened, ending in an ellipsis, and
// a link that alone overruns the limit is dropped, so a tap opens the app.
func fcm_plaintext(fields map[string]string) []byte {
	const ellipsis = "…"
	shortened := maps.Clone(fields)
	for {
		var buffer bytes.Buffer
		encoder := json.NewEncoder(&buffer)
		// The device parses JSON, not HTML: escaping <, > and & would only
		// spend the limit.
		encoder.SetEscapeHTML(false)
		encoder.Encode(shortened)
		encoded := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
		excess := len(encoded) - fcm_sealed_maximum
		if excess <= 0 {
			return encoded
		}
		// A byte cut from the body takes at least one from the JSON, so one
		// cut makes room; when the whole body cannot, the link goes next.
		switch body := shortened["body"]; {
		case body != "":
			keep := len(body) - excess - len(ellipsis)
			if keep > 0 {
				shortened["body"] = text_cut(body, keep) + ellipsis
			} else {
				shortened["body"] = ""
			}
		case shortened["link"] != "":
			shortened["link"] = ""
		default:
			return encoded
		}
	}
}

// fcm_send posts one data-only message to an account's device: a
// notification's fields, or a sync signal, sealed to the device's keys when
// the account holds them (fcm_message). retire=true means the token is
// permanently dead; refused=true that this message can never be sent, being
// larger than FCM takes, so it is dropped and the token kept.
func fcm_send(data map[string]any, fields map[string]string) (success, retire, refused bool, detail string) {
	token, _ := data["token"].(string)
	message, err := fcm_message(data, fields)
	if err != nil {
		// The keys were sealed to when they were stored (api_account_add),
		// so this is a row no registration made.
		warn("FCM: seal message: %v", err)
		return false, false, false, fmt.Sprintf("Encryption failed: %v", err)
	}

	sa_raw := setting_effective("fcm.service_account")
	if sa_raw == "" {
		debug("FCM: fcm_send called but fcm.service_account is empty")
		return false, false, false, "FCM service account not configured"
	}
	sa, err := fcm_parse_service_account(sa_raw)
	if err != nil {
		warn("FCM: parse service account: %v", err)
		return false, false, false, fmt.Sprintf("Service account JSON invalid: %v", err)
	}

	access_token, err := fcm_access_token(sa)
	if err != nil {
		if errors.Is(err, fcm_transport_error) || errors.Is(err, fcm_mint_failed) {
			debug("FCM: mint access token: %v", err)
		} else {
			warn("FCM: mint access token: %v", err)
		}
		return false, false, false, fmt.Sprintf("OAuth2 token mint failed: %v", err)
	}

	envelope := map[string]any{
		"message": map[string]any{
			"token": token,
			// Data-only: no "notification" field, so Android does not post a
			// default-styled notification and the app keeps channel routing and
			// pending-intent shape.
			"data": message,
		},
	}

	payload, err := json.Marshal(envelope)
	if err != nil {
		warn("FCM: marshal envelope: %v", err)
		return false, false, false, fmt.Sprintf("Envelope marshal failed: %v", err)
	}

	url := fmt.Sprintf(fcm_send_url_format, sa.ProjectID)
	client := &http.Client{Timeout: fcm_send_timeout}
	resp, err := fcm_post(client, url, access_token, payload)
	if err != nil {
		if errors.Is(err, fcm_request_error) {
			warn("FCM: build request: %v", err)
			return false, false, false, fmt.Sprintf("Request build failed: %v", err)
		}
		debug("FCM: send: %v", err)
		return false, false, false, fmt.Sprintf("Network error: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == 200 {
		return true, false, false, ""
	}
	body_bytes, _ := io.ReadAll(resp.Body)
	retire = fcm_retire(resp.StatusCode, body_bytes)
	refused = !retire && fcm_too_big(resp.StatusCode, body_bytes)
	switch {
	case retire:
		// Expected end-of-life for a device token: the retire plus the
		// phone's next register is the renewal cycle, so no warn email.
		debug("FCM: send returned %d %s, retiring token", resp.StatusCode, fcm_error_code(body_bytes))
	case refused:
		// The message, not the token or the credentials: no retry sends it,
		// and nothing for the operator to fix.
		debug("FCM: send returned %d, message too big: dropped", resp.StatusCode)
	case fcm_transient(resp.StatusCode):
		// Google's own fault, and the class fcm_post has already retried
		// once. The push queue retries it again over the next quarter hour,
		// so a blip that heals itself is nothing for the operator to think
		// about; push_settle warns if delivery is genuinely lost.
		debug("FCM: send returned %d: %s", resp.StatusCode, string(body_bytes))
	default:
		// A 4xx we do not retire on is ours to fix: rejected credentials, a
		// malformed envelope, an exhausted quota. Retrying will not help.
		warn("FCM: send returned %d: %s", resp.StatusCode, string(body_bytes))
	}
	return false, retire, refused, fcm_summarise_error(resp.StatusCode, body_bytes)
}

// fcm_too_big reports whether a non-200 response refuses the message for its
// size: a 400 INVALID_ARGUMENT whose message says the payload is too big
// (FCM's data limit is 4096 bytes). From FCM's documentation; the wording has
// not been observed here.
func fcm_too_big(status int, body []byte) bool {
	text := strings.ToLower(string(body))
	return status == 400 && fcm_error_code(body) == "INVALID_ARGUMENT" &&
		(strings.Contains(text, "too big") || strings.Contains(text, "too large"))
}

// fcm_post sends one prepared envelope, retrying once on a 5xx or a transport
// error - both transient, and a push has no queue behind it. Two attempts,
// never more; the returned response is the caller's to close.
func fcm_post(client *http.Client, url, access_token string, payload []byte) (*http.Response, error) {
	var resp *http.Response
	for attempt := 1; ; attempt++ {
		req, err := http.NewRequest("POST", url, bytes.NewReader(payload))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", fcm_request_error, err)
		}
		req.Header.Set("Authorization", "Bearer "+access_token)
		req.Header.Set("Content-Type", "application/json")
		resp, err = client.Do(req)
		if err != nil {
			if attempt >= fcm_send_attempts {
				return nil, err
			}
			debug("FCM: send failed (%v), retrying once", err)
			time.Sleep(fcm_retry_backoff)
			continue
		}
		if resp.StatusCode < 500 || attempt >= fcm_send_attempts {
			return resp, nil
		}
		resp.Body.Close()
		debug("FCM: send returned %d, retrying once", resp.StatusCode)
		time.Sleep(fcm_retry_backoff)
	}
}

// fcm_transient reports whether a non-200 response is Google's problem rather
// than ours, and so one the push queue's own retries will clear. It draws the
// same line fcm_post retries on: a 4xx names a fault at this end - rejected
// credentials, a malformed envelope, an exhausted quota - that no amount of
// retrying clears, and that the operator therefore has to hear about.
func fcm_transient(status int) bool {
	return status >= 500
}

// fcm_retire reports whether a non-200 response names the token itself as dead:
// 404 UNREGISTERED, 400 INVALID_ARGUMENT blaming the registration token, or 403
// SENDER_ID_MISMATCH, a token issued under another Firebase project - which
// every token becomes when its account is restored onto another server or the
// operator changes the server's project, and which can never work here; the
// phone's next registration makes a fresh row under this project. Retiring on
// a bare 404, 403 or INVALID_ARGUMENT would delete live registrations.
func fcm_retire(status int, body []byte) bool {
	code := fcm_error_code(body)
	return (status == 404 && code == "UNREGISTERED") ||
		(status == 403 && code == "SENDER_ID_MISMATCH") ||
		(status == 400 && code == "INVALID_ARGUMENT" &&
			bytes.Contains(body, []byte("registration token")))
}

// fcm_error_code returns the FCM v1 error identifier from a non-200
// response body: the details' errorCode (e.g. UNREGISTERED) when present,
// else the top-level error status (e.g. NOT_FOUND). Empty when the body
// doesn't parse.
func fcm_error_code(body []byte) string {
	var parsed struct {
		Error struct {
			Status  string `json:"status"`
			Details []struct {
				ErrorCode string `json:"errorCode"`
			} `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &parsed) == nil {
		for _, d := range parsed.Error.Details {
			if d.ErrorCode != "" {
				return d.ErrorCode
			}
		}
		return parsed.Error.Status
	}
	return ""
}

// fcm_summarise_error extracts the most useful identifier from an FCM v1
// error response so the connected-accounts "Test" surface shows
// "UNREGISTERED" rather than the generic "Push notification failed".
// Falls back to the HTTP status when the body doesn't parse.
func fcm_summarise_error(status int, body []byte) string {
	if code := fcm_error_code(body); code != "" {
		return fmt.Sprintf("FCM %d %s", status, code)
	}
	return fmt.Sprintf("FCM %d", status)
}

func fcm_parse_service_account(raw string) (*fcm_service_account, error) {
	var sa fcm_service_account
	if err := json.Unmarshal([]byte(raw), &sa); err != nil {
		return nil, err
	}
	if sa.Type != "service_account" {
		return nil, errors.New("not a service_account JSON")
	}
	if sa.ProjectID == "" || sa.ClientEmail == "" || sa.PrivateKey == "" {
		return nil, errors.New("service account JSON missing project_id / client_email / private_key")
	}
	if sa.TokenURI == "" {
		sa.TokenURI = fcm_oauth_token_url
	}
	return &sa, nil
}

// fcm_mint_backoff is how long a failed mint is remembered: pushes in the
// meantime fail at once, to be retried from the push queue, rather than each
// spending the token endpoint's timeout.
const fcm_mint_backoff = 30 * time.Second

// fcm_mint_failed marks a mint not tried because one failed within
// fcm_mint_backoff; the failure itself was reported when it happened.
var fcm_mint_failed = errors.New("a recent token mint failed")

// fcm_minting is one mint in flight, which callers arriving meanwhile with the
// same credentials wait on and share.
type fcm_minting struct {
	key     string
	done    chan struct{}
	token   string
	expires time.Time
	err     error
}

var (
	fcm_access_token_flight  *fcm_minting
	fcm_access_token_failure error
	fcm_access_token_failed  time.Time
	fcm_access_token_failkey string
)

// fcm_mint makes a token; a var so a test can stand in for Google.
var fcm_mint = fcm_mint_access_token

// fcm_access_token returns a cached or freshly-minted OAuth2 Bearer token
// authorising sends against sa.ProjectID. Mints by signing a JWT with the
// service account's private key (RS256) and exchanging it at the OAuth2
// token endpoint. The mint runs outside the cache's lock, one at a time per
// credential: holding the lock across a request with a 15-second timeout made
// every FCM push queue behind a slow token endpoint, each holding one of the
// places every other kind of push is sent from.
func fcm_access_token(sa *fcm_service_account) (string, error) {
	hash := sha256.Sum256([]byte(sa.PrivateKey + "|" + sa.ClientEmail))
	cache_key := base64.RawURLEncoding.EncodeToString(hash[:])

	fcm_access_token_mu.Lock()
	if fcm_access_token_cache_key == cache_key &&
		time.Now().Add(fcm_access_token_margin).Before(fcm_access_token_cache.expires) {
		token := fcm_access_token_cache.token
		fcm_access_token_mu.Unlock()
		return token, nil
	}
	if fcm_access_token_failkey == cache_key && time.Now().Before(fcm_access_token_failed.Add(fcm_mint_backoff)) {
		failure := fcm_access_token_failure
		fcm_access_token_mu.Unlock()
		return "", fmt.Errorf("%w: %v", fcm_mint_failed, failure)
	}
	flight := fcm_access_token_flight
	minting := flight == nil || flight.key != cache_key
	if minting {
		flight = &fcm_minting{key: cache_key, done: make(chan struct{})}
		fcm_access_token_flight = flight
	}
	fcm_access_token_mu.Unlock()

	if minting {
		// Settled however the mint ends, a panic included, so no waiter is
		// left on a flight that never lands.
		func() {
			flight.err = errors.New("token mint did not finish")
			defer func() {
				fcm_access_token_mu.Lock()
				if flight.err == nil {
					fcm_access_token_cache = fcm_access_token_record{token: flight.token, expires: flight.expires}
					fcm_access_token_cache_key = cache_key
				} else {
					fcm_access_token_failure, fcm_access_token_failed, fcm_access_token_failkey = flight.err, time.Now(), cache_key
				}
				if fcm_access_token_flight == flight {
					fcm_access_token_flight = nil
				}
				fcm_access_token_mu.Unlock()
				close(flight.done)
			}()
			flight.token, flight.expires, flight.err = fcm_mint(sa)
		}()
		if flight.err != nil {
			return "", flight.err
		}
		return flight.token, nil
	}
	<-flight.done
	if flight.err != nil {
		// Reported by the caller that minted.
		return "", fmt.Errorf("%w: %v", fcm_mint_failed, flight.err)
	}
	return flight.token, nil
}

func fcm_mint_access_token(sa *fcm_service_account) (string, time.Time, error) {
	private_key, err := fcm_parse_private_key(sa.PrivateKey)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("parse private key: %w", err)
	}

	now := time.Now()
	header := map[string]string{"alg": "RS256", "typ": "JWT", "kid": sa.PrivateKeyID}
	claims := map[string]any{
		"iss":   sa.ClientEmail,
		"scope": fcm_oauth_scope,
		"aud":   sa.TokenURI,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	}

	header_json, _ := json.Marshal(header)
	claims_json, _ := json.Marshal(claims)
	signing_input := base64.RawURLEncoding.EncodeToString(header_json) + "." +
		base64.RawURLEncoding.EncodeToString(claims_json)

	digest := sha256.Sum256([]byte(signing_input))
	signature, err := rsa.SignPKCS1v15(rand.Reader, private_key, crypto.SHA256, digest[:])
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign jwt: %w", err)
	}
	assertion := signing_input + "." + base64.RawURLEncoding.EncodeToString(signature)

	form := strings.NewReader(
		"grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer" +
			"&assertion=" + assertion,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", sa.TokenURI, form)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("%w: %v", fcm_transport_error, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("%w: %v", fcm_transport_error, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", time.Time{}, fmt.Errorf("oauth2 token endpoint returned %d: %s",
			resp.StatusCode, string(body))
	}
	var token_response struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &token_response); err != nil {
		return "", time.Time{}, fmt.Errorf("parse oauth2 response: %w", err)
	}
	if token_response.AccessToken == "" {
		return "", time.Time{}, errors.New("oauth2 response missing access_token")
	}
	expires := time.Now().Add(time.Duration(token_response.ExpiresIn) * time.Second)
	return token_response.AccessToken, expires, nil
}

func fcm_parse_private_key(pem_text string) (*rsa.PrivateKey, error) {
	// Service-account JSON encodes the PEM with literal "\n"; the Unmarshal
	// step already restored them to real newlines, so block decode is direct.
	block, _ := pem.Decode([]byte(pem_text))
	if block == nil {
		return nil, errors.New("no PEM block")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	rsa_key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("private key is not RSA")
	}
	return rsa_key, nil
}
