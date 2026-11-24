// Mochi server: Web Push message encryption (RFC 8291) and the service worker.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"strings"
	"testing"
)

// The example of RFC 8291 section 5, with its intermediate values in appendix
// A: the keys, salt and secret a message was sealed with, and what it became.
const (
	webpush_example_plaintext  = "When I grow up, I want to be a watermelon"
	webpush_example_sender     = "yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw"
	webpush_example_public     = "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8"
	webpush_example_receiver   = "q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94"
	webpush_example_p256dh     = "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4"
	webpush_example_salt       = "DGv6ra1nlYgDCS1FRnbzlw"
	webpush_example_auth       = "BTBZMqHH6r4Tts7J_aSIgg"
	webpush_example_header     = "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8"
	webpush_example_ciphertext = "8pfeW0KbunFT06SuDKoJH9Ql87S1QUrdirN6GcG7sFz1y1sqLgVi1VhjVkHsUoEsbI_0LpXMuGvnzQ"
)

func webpush_test_decode(t *testing.T, value string) []byte {
	t.Helper()
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		t.Fatalf("decode %q: %v", value, err)
	}
	return decoded
}

// webpush_test_receiver is the RFC example's receiving key pair, which a test
// stores as an account's keys and opens what was sealed to them with.
func webpush_test_receiver(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	receiver, err := ecdh.P256().NewPrivateKey(webpush_test_decode(t, webpush_example_receiver))
	if err != nil {
		t.Fatalf("receiver key: %v", err)
	}
	if !bytes.Equal(receiver.PublicKey().Bytes(), webpush_test_decode(t, webpush_example_p256dh)) {
		t.Fatal("the example's receiver keys do not pair")
	}
	return receiver
}

// webpush_open decrypts a sealed message as its receiver does, independently
// of webpush_seal: it reads the sender's key and salt from the header.
func webpush_open(t *testing.T, sealed []byte, receiver *ecdh.PrivateKey, auth []byte) []byte {
	t.Helper()
	if len(sealed) < 86+17 {
		t.Fatalf("message is %d bytes, shorter than a header and a tag", len(sealed))
	}
	salt := sealed[:16]
	size := binary.BigEndian.Uint32(sealed[16:20])
	if length := int(sealed[20]); length != 65 {
		t.Fatalf("header names a %d byte sender key, want 65", length)
	}
	public := sealed[21:86]
	body := sealed[86:]
	if len(body) > int(size) {
		t.Fatalf("record is %d bytes, more than the record size %d", len(body), size)
	}
	sender, err := ecdh.P256().NewPublicKey(public)
	if err != nil {
		t.Fatalf("sender key: %v", err)
	}
	shared, err := receiver.ECDH(sender)
	if err != nil {
		t.Fatalf("ecdh: %v", err)
	}
	information := "WebPush: info\x00" + string(receiver.PublicKey().Bytes()) + string(public)
	material, _ := hkdf.Key(sha256.New, shared, auth, information, 32)
	key, _ := hkdf.Key(sha256.New, material, salt, "Content-Encoding: aes128gcm\x00", 16)
	nonce, _ := hkdf.Key(sha256.New, material, salt, "Content-Encoding: nonce\x00", 12)
	block, _ := aes.NewCipher(key)
	gcm, _ := cipher.NewGCM(block)
	record, err := gcm.Open(nil, nonce, body, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	end := len(record) - 1
	for end >= 0 && record[end] == 0 {
		end--
	}
	if end < 0 || record[end] != 2 {
		t.Fatal("the record does not end in the last record's delimiter")
	}
	return record[:end]
}

// TestWebpushSealMatchesTheRfcExample: given the example's salt and sender key,
// the message is byte for byte the one RFC 8291 prints, header and ciphertext.
func TestWebpushSealMatchesTheRfcExample(t *testing.T) {
	sender, err := ecdh.P256().NewPrivateKey(webpush_test_decode(t, webpush_example_sender))
	if err != nil {
		t.Fatalf("sender key: %v", err)
	}
	if !bytes.Equal(sender.PublicKey().Bytes(), webpush_test_decode(t, webpush_example_public)) {
		t.Fatal("the example's sender keys do not pair")
	}
	sealed, err := webpush_seal([]byte(webpush_example_plaintext),
		webpush_test_decode(t, webpush_example_auth),
		webpush_test_decode(t, webpush_example_p256dh),
		webpush_test_decode(t, webpush_example_salt), sender)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	header := webpush_test_decode(t, webpush_example_header)
	ciphertext := webpush_test_decode(t, webpush_example_ciphertext)
	if !bytes.Equal(sealed[:len(header)], header) {
		t.Errorf("header\n got %s\nwant %s", base64.RawURLEncoding.EncodeToString(sealed[:len(header)]), webpush_example_header)
	}
	if !bytes.Equal(sealed[len(header):], ciphertext) {
		t.Errorf("ciphertext\n got %s\nwant %s", base64.RawURLEncoding.EncodeToString(sealed[len(header):]), webpush_example_ciphertext)
	}
}

// TestWebpushEncryptOpensWithTheReceiverKey: a message sealed to stored keys,
// padded base64 or not, opens with the private key, and no two seals of one
// message are alike: each has its own salt and sender key.
func TestWebpushEncryptOpensWithTheReceiverKey(t *testing.T) {
	receiver := webpush_test_receiver(t)
	auth := webpush_test_decode(t, webpush_example_auth)
	message := []byte(`{"title":"Ann","body":"Hello"}`)

	first, err := webpush_encrypt(message, webpush_example_auth, webpush_example_p256dh)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if got := webpush_open(t, first, receiver, auth); !bytes.Equal(got, message) {
		t.Errorf("opened %q, want %q", got, message)
	}
	padded := base64.URLEncoding.EncodeToString(auth)
	second, err := webpush_encrypt(message, padded, webpush_example_p256dh)
	if err != nil {
		t.Fatalf("encrypt with a padded secret: %v", err)
	}
	if bytes.Equal(first[:86], second[:86]) {
		t.Error("two messages share a salt and sender key")
	}
	if got := webpush_open(t, second, receiver, auth); !bytes.Equal(got, message) {
		t.Errorf("opened %q, want %q", got, message)
	}
}

// TestWebpushEncryptRefusesKeysItCannotSealTo: what a registration stores is
// sealed to first, so each malformed half is refused.
func TestWebpushEncryptRefusesKeysItCannotSealTo(t *testing.T) {
	short := base64.RawURLEncoding.EncodeToString(make([]byte, 8))
	off := base64.RawURLEncoding.EncodeToString(append([]byte{4}, make([]byte, 64)...))
	for _, c := range []struct{ name, auth, p256dh string }{
		{"no secret", "", webpush_example_p256dh},
		{"no public key", webpush_example_auth, ""},
		{"short secret", short, webpush_example_p256dh},
		{"secret not base64", "!!!!", webpush_example_p256dh},
		{"point off the curve", webpush_example_auth, off},
	} {
		if _, err := webpush_encrypt(nil, c.auth, c.p256dh); err == nil {
			t.Errorf("%s: sealed", c.name)
		}
	}
}

// TestServiceWorkerTakesIconsFromTheAppPath: the worker shows the sending app's
// favicon and its monochrome icon as the badge, from the path the payload
// names, and no longer asks for /icon-192.png, which nothing serves.
func TestServiceWorkerTakesIconsFromTheAppPath(t *testing.T) {
	for _, want := range []string{
		"typeof data.path === 'string' && data.path",
		"'/' + encodeURIComponent(data.path) + '/images/'",
		"options.icon = images + 'favicon.svg'",
		"options.badge = images + 'icon.svg'",
	} {
		if !strings.Contains(service_worker, want) {
			t.Errorf("the service worker lacks %q", want)
		}
	}
	if strings.Contains(service_worker, "icon-192.png") {
		t.Error("the service worker still asks for /icon-192.png")
	}
}
