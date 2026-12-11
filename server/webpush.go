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
	"net/http"
	"strings"
	"sync"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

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

// webpush_subject is the contact a push service reaches this server's operator
// at: the administrator's address ([email] admin), or "" for none. A push is
// signed with the subject webpush_signer gives.
var webpush_subject string

// webpush_contact builds webpush_subject from the configuration.
func webpush_contact() string {
	if admin := strings.TrimSpace(ini_string("email", "admin", "")); admin != "" && email_valid(admin) {
		return admin
	}
	return ""
}

// webpush_signer is the VAPID "sub" claim (RFC 8292 section 2.1) a push to a
// subscription made on host is signed with: the administrator's address
// (webpush_subject), else https on host where the server serves it, else
// the placeholder webpush@localhost. A push service may refuse an
// unreachable subject, and a 403 retires a subscription, so the placeholder
// is left only to a subscription tied to no domain the server serves.
// webpush-go writes "mailto:" before anything that is not an https address,
// so an address is given bare: the literal "mailto:webpush@localhost" every
// send used went out as "mailto:mailto:webpush@localhost".
func webpush_signer(host string) string {
	if webpush_subject != "" {
		return webpush_subject
	}
	if host = domain_normalise(host); host != "" && !strings.HasPrefix(host, "*.") && domain_served(host) {
		return "https://" + host
	}
	return "webpush@localhost"
}

// webpush_ensure initializes VAPID keys and the contact on first use
func webpush_ensure() {
	webpush_once.Do(func() {
		webpush_subject = webpush_contact()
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

// webpush_send posts one payload to a subscription, sealed to its keys and
// signed with this server's VAPID key and the contact for host, the domain
// the subscription was made on (webpush_signer), and answers the push
// service's status; 0 with the error when the payload could not be sealed or
// no answer came. Every Web Push this server sends - a browser's, a
// UnifiedPush distributor's, and the tests of both - goes through here, so
// they cannot drift apart again.
func webpush_send(endpoint, auth, p256dh, host string, payload []byte, ttl int) (int, error) {
	webpush_ensure()
	if webpush_public == "" || webpush_private == "" {
		return 0, errors.New("no VAPID keys")
	}
	sub := webpush.Subscription{Endpoint: endpoint, Keys: webpush.Keys{Auth: auth, P256dh: p256dh}}
	resp, err := webpush.SendNotification(payload, &sub, &webpush.Options{
		// Without an explicit client, webpush-go falls back to a bare
		// http.Client with no timeout; a hanging push endpoint then blocks the
		// notifications commit hook until the Starlark execution cap kills it.
		HTTPClient:      account_client(15 * time.Second),
		Subscriber:      webpush_signer(host),
		VAPIDPublicKey:  webpush_public,
		VAPIDPrivateKey: webpush_private,
		TTL:             ttl,
	})
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// webpush_outcome is webpush_send's answer in delivery's terms. success is a
// 201. retire is a subscription that can never deliver: one the push service
// says is gone (404, 410), or one it refuses the credentials this server signs
// with for (403, RFC 8292) - most often made against another key, as when the
// keys were made again or the account came from another server, which no retry
// changes; the device subscribes afresh when push is next turned on. refused is
// this payload never fitting (one record holds no more, or the service answers
// 413): dropped, not retried, the subscription kept.
func webpush_outcome(status int, err error) (success, retire, refused bool) {
	if errors.Is(err, webpush.ErrMaxPadExceeded) {
		return false, false, true
	}
	if err != nil {
		return false, false, false
	}
	if status == http.StatusRequestEntityTooLarge {
		return false, false, true
	}
	return status == http.StatusCreated, webpush_gone(status) || status == http.StatusForbidden, false
}

// Starlark API
var api_webpush = sls.FromStringDict(sl.String("mochi.webpush"), sl.StringDict{
	"key": sl.NewBuiltin("mochi.webpush.key", api_webpush_key),
})

// mochi.webpush.key() -> string: Get VAPID public key for browser subscription
func api_webpush_key(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	webpush_ensure()
	return sl.String(webpush_public), nil
}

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
