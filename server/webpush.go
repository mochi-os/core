// Mochi server: Web Push notifications
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	webpush "github.com/SherClockHolmes/webpush-go"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Allowed push service base URLs (whitelist)
var webpush_allowed = []string{
	"https://fcm.googleapis.com/",
	"https://updates.push.services.mozilla.com/",
	"https://web.push.apple.com/",
}

// webpush_endpoint_redact reduces a push endpoint to a non-secret identifier
// for logging: the path carries a per-subscription bearer token, so the log
// keeps only the push-service host plus a short stable hash.
func webpush_endpoint_redact(endpoint string) string {
	host := endpoint
	if i := strings.Index(host, "://"); i >= 0 {
		host = host[i+3:]
	}
	if i := strings.IndexByte(host, '/'); i >= 0 {
		host = host[:i]
	}
	sum := sha256.Sum256([]byte(endpoint))
	return host + "#" + hex.EncodeToString(sum[:])[:8]
}

// webpush_record_size is the record size a sealed message's header names. A
// message is one record, so this bounds it: 4096, as RFC 8291's example and
// the push services use, and the most the Android connector's decrypt takes.
const webpush_record_size = 4096

// webpush_encrypt seals plaintext to a subscription's keys, as their
// base64 strings are stored (webpush_key), with a fresh salt and sender key.
// webpush-go seals inside its send and exports no way to seal alone, so FCM's
// messages, which go through Google's API rather than a push endpoint, are
// sealed here.
func webpush_encrypt(plaintext []byte, auth, p256dh string) ([]byte, error) {
	secret, ok := webpush_key(auth)
	if !ok {
		return nil, errors.New("authentication secret is not base64")
	}
	point, ok := webpush_key(p256dh)
	if !ok {
		return nil, errors.New("public key is not base64")
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	sender, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	return webpush_seal(plaintext, secret, point, salt, sender)
}

// webpush_seal encrypts plaintext to a receiver's authentication secret and
// P-256 public key as RFC 8291 prescribes: one aes128gcm record (RFC 8188)
// behind a header of salt, record size and the sender's public key. salt and
// sender are fresh for every message (webpush_encrypt); a test passes the
// RFC's own to check its example.
func webpush_seal(plaintext, auth, p256dh, salt []byte, sender *ecdh.PrivateKey) ([]byte, error) {
	if len(auth) != 16 {
		return nil, fmt.Errorf("authentication secret is %d bytes, not 16", len(auth))
	}
	if len(salt) != 16 {
		return nil, fmt.Errorf("salt is %d bytes, not 16", len(salt))
	}
	receiver, err := ecdh.P256().NewPublicKey(p256dh)
	if err != nil {
		return nil, fmt.Errorf("public key: %w", err)
	}
	shared, err := sender.ECDH(receiver)
	if err != nil {
		return nil, err
	}
	public := sender.PublicKey().Bytes()

	// The input keying material binds the secret to both public keys and the
	// receiver's authentication secret; the record's key and nonce come from
	// it and the salt.
	information := "WebPush: info\x00" + string(p256dh) + string(public)
	material, err := hkdf.Key(sha256.New, shared, auth, information, 32)
	if err != nil {
		return nil, err
	}
	key, err := hkdf.Key(sha256.New, material, salt, "Content-Encoding: aes128gcm\x00", 16)
	if err != nil {
		return nil, err
	}
	nonce, err := hkdf.Key(sha256.New, material, salt, "Content-Encoding: nonce\x00", 12)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	// The last record ends in the delimiter 2, with no padding after it.
	record := append(append([]byte{}, plaintext...), 2)
	if len(record)+gcm.Overhead() > webpush_record_size {
		return nil, fmt.Errorf("message is %d bytes, more than one record holds", len(plaintext))
	}
	header := append([]byte{}, salt...)
	header = binary.BigEndian.AppendUint32(header, webpush_record_size)
	header = append(header, byte(len(public)))
	header = append(header, public...)
	return gcm.Seal(header, nonce, record, nil), nil
}

// VAPID keys (auto-generated and stored in settings)
var webpush_public string
var webpush_private string
var webpush_once sync.Once

// webpush_ensure initializes VAPID keys on first use
func webpush_ensure() {
	webpush_once.Do(func() {
		webpush_public = setting_get("webpush_public", "")
		webpush_private = setting_get("webpush_private", "")

		if webpush_public == "" || webpush_private == "" {
			var err error
			webpush_private, webpush_public, err = webpush.GenerateVAPIDKeys()
			if err != nil {
				warn("webpush: failed to generate VAPID keys: %v", err)
				return
			}
			setting_set("webpush_public", webpush_public)
			setting_set("webpush_private", webpush_private)
			info("webpush: generated new VAPID keys")
		}
	})
}

// Starlark API
var api_webpush = sls.FromStringDict(sl.String("mochi.webpush"), sl.StringDict{
	"key":  sl.NewBuiltin("mochi.webpush.key", api_webpush_key),
	"send": sl.NewBuiltin("mochi.webpush.send", api_webpush_send),
})

// mochi.webpush.key() -> string: Get VAPID public key for browser subscription
func api_webpush_key(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	webpush_ensure()
	return sl.String(webpush_public), nil
}

// mochi.webpush.send(endpoint, auth, p256dh, payload, event_id="...") -> bool: Send push notification.
//
// `event_id` dedups against a per-user webpush_delivered(endpoint, event_id)
// row, so a notification emitted more than once produces one delivery per
// subscription. A small concurrent-emit race is accepted; the cost is a
// duplicate push.
func api_webpush_send(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check webpush/send permission
	if err := require_permission(t, fn, "webpush/send"); err != nil {
		return sl_error(fn, "%v", err)
	}

	var endpoint, auth, p256dh, payload, event_id string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs,
		"endpoint", &endpoint,
		"auth", &auth,
		"p256dh", &p256dh,
		"payload", &payload,
		"event_id?", &event_id,
	); err != nil {
		return nil, err
	}

	webpush_ensure()

	// Check VAPID keys are available
	if webpush_public == "" || webpush_private == "" {
		return sl.Bool(false), nil
	}

	// Validate endpoint is a known push service (whitelist)
	valid := false
	for _, base := range webpush_allowed {
		if strings.HasPrefix(endpoint, base) {
			valid = true
			break
		}
	}
	if !valid {
		return sl.Bool(false), nil
	}

	// Dedup gate. We only consult the table when event_id is supplied
	// and a user is on the thread; otherwise behave as before.
	user := principal_caller(t)
	if event_id != "" && user != nil {
		if webpush_already_delivered(user, endpoint, event_id) {
			debug("webpush dedup: event_id=%q endpoint=%q already delivered", event_id, webpush_endpoint_redact(endpoint))
			return sl.Bool(true), nil
		}
	}

	sub := webpush.Subscription{
		Endpoint: endpoint,
		Keys: webpush.Keys{
			Auth:   auth,
			P256dh: p256dh,
		},
	}

	resp, err := webpush.SendNotification([]byte(payload), &sub, &webpush.Options{
		Subscriber:      "mailto:webpush@localhost",
		VAPIDPublicKey:  webpush_public,
		VAPIDPrivateKey: webpush_private,
		TTL:             86400,
	})

	if err != nil {
		return sl.Bool(false), nil
	}
	resp.Body.Close()

	ok := resp.StatusCode == 201
	if ok && event_id != "" && user != nil {
		webpush_mark_delivered(user, endpoint, event_id)
	}

	// 201 = success, 404/410 = subscription expired
	return sl.Bool(ok), nil
}

// webpush_already_delivered consults the per-user webpush_delivered
// table. Returns true when an earlier call already recorded a delivery
// for this (endpoint, event_id) in the TTL window.
func webpush_already_delivered(u *User, endpoint, event_id string) bool {
	db := webpush_dedup_db(u)
	defer db.close()
	exists, _ := db.exists("select 1 from webpush_delivered where endpoint=? and event_id=? and ts > ?", endpoint, event_id, now()-webpush_dedup_ttl)
	return exists
}

// webpush_mark_delivered records (endpoint, event_id) as delivered now and
// opportunistically prunes stale rows.
func webpush_mark_delivered(u *User, endpoint, event_id string) {
	ts := now()
	db := webpush_dedup_db(u)
	defer db.close()
	db.exec("insert or ignore into webpush_delivered (endpoint, event_id, ts) values (?, ?, ?)", endpoint, event_id, ts)
	db.exec("delete from webpush_delivered where ts < ?", ts-webpush_dedup_ttl)
}

// webpush_dedup_db opens the per-user notifications DB, which holds the
// webpush_delivered table its versioned steps lay (notifications_upgrade_1).
func webpush_dedup_db(u *User) *DB {
	return db_user(u, "notifications") // handle-ok: returned to the caller, which closes it
}

// Dedup TTL — long enough that a retry or a restart still sees the previous
// delivery, short enough that a stale subscription reusing an event_id a day
// later is not blocked.
const webpush_dedup_ttl int64 = 24 * 3600

// webpush_service_worker serves the push notification service worker
func webpush_service_worker(c *gin.Context) {
	c.Writer.Header().Set("Content-Type", "application/javascript")
	c.Writer.Header().Set("Service-Worker-Allowed", "/")
	c.String(200, service_worker)
}

const service_worker = `// Mochi Push Notification Service Worker

// Whether an open tab is already showing what a notification is about. The
// shell's socket delivers the same event to that tab and its bell updates in
// place, so a tray notification would only repeat what the reader is looking
// at. Matched on the path, segment by segment, so a feed covers its posts.
//
// Only a visible tab covers anything: dropping the notification promises the
// content arrives another way, and nothing arrives to a tab nobody is reading.
// The tab must also name an entity, not just an app, so sitting on a list
// screen goes on notifying.
function coveredByOpenTab(link) {
  if (!link || link === '/') return Promise.resolve(false);
  return clients.matchAll({ type: 'window', includeUncontrolled: true })
    .then(function(clientList) {
      return clientList.some(function(client) {
        if (client.visibilityState !== 'visible') return false;
        let shown;
        try {
          shown = new URL(client.url).pathname;
        } catch (error) {
          return false;
        }
        return covers(shown, link);
      });
    })
    .catch(function() {
      return false;
    });
}

// Whether the path a tab shows contains what the link names.
function covers(shown, link) {
  const showing = shown.split('/').filter(Boolean);
  const target = link.split('/').filter(Boolean);
  if (showing.length < 2) return false;
  if (target.length < showing.length) return false;
  return showing.every(function(segment, index) {
    return segment === target[index];
  });
}

self.addEventListener('push', function(event) {
  if (!event.data) return;

  const data = event.data.json();
  const options = {
    body: data.body,
    tag: data.tag || 'mochi',
    data: { link: data.link }
  };
  // The path of the app the notification comes from locates its icons: its
  // favicon beside the text, its monochrome icon in the status bar. A push
  // naming none shows the browser's own.
  if (typeof data.path === 'string' && data.path) {
    const images = '/' + encodeURIComponent(data.path) + '/images/';
    options.icon = images + 'favicon.svg';
    options.badge = images + 'icon.svg';
  }

  event.waitUntil(
    coveredByOpenTab(data.link).then(function(covered) {
      if (covered) return undefined;
      return self.registration.showNotification(data.title || 'Mochi', options);
    })
  );
});

self.addEventListener('notificationclick', function(event) {
  event.notification.close();
  const link = event.notification.data?.link || '/';

  event.waitUntil(
    clients.matchAll({ type: 'window', includeUncontrolled: true }).then(function(clientList) {
      for (const client of clientList) {
        if (client.url.includes(self.location.origin) && 'focus' in client) {
          client.focus();
          if (link !== '/') client.navigate(link);
          return;
        }
      }
      return clients.openWindow(link);
    })
  );
});
`
