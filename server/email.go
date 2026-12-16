// Mochi server: Email
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"html"
	"net"
	"net/mail"
	"strings"

	gm "github.com/wneessen/go-mail"
)

// email_tls_policy returns the go-mail TLS policy implied by the [email] tls
// config flag and the relay's host. A relay across a network must take
// STARTTLS, verified: sign-in codes are credentials for an hour, and a relay
// that does not offer it, or a path that strips the offer, would otherwise
// carry them in the clear with no error. A relay on the loopback interface is
// asked for STARTTLS where it offers it. `tls = false` is the explicit opt-out
// to plain SMTP, for a relay whose certificate is in no public CA chain.
func email_tls_policy() gm.TLSPolicy {
	if !email_tls {
		return gm.NoTLS
	}
	if email_loopback(email_host) {
		return gm.TLSOpportunistic
	}
	return gm.TLSMandatory
}

// email_loopback reports whether a relay host is this machine's loopback
// interface: localhost, or a loopback address.
func email_loopback(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// email_identifier returns a Message-ID value built from the sender's domain.
// The library would derive it from the machine's hostname, often not fully
// qualified, and receiving filters penalise a non-FQDN right-hand side.
func email_identifier(from string) string {
	domain := "localhost"
	if address, err := mail.ParseAddress(from); err == nil {
		if at := strings.LastIndex(address.Address, "@"); at >= 0 {
			domain = address.Address[at+1:]
		}
	}
	return uid() + "@" + domain
}

// email_send_dedup is email_send with a per-user (address, event_id) dedup
// gate: a notification emitted more than once produces one email per recipient
// address within the TTL window. The concurrent-emit race costs a duplicate
// email. A send that failed is not recorded, so a retry is not passed over.
func email_send_dedup(u *User, event_id, to, subject, body string) error {
	if event_id != "" && u != nil && email_already_delivered(u, to, event_id) {
		debug("email dedup: address=%q event_id=%q already delivered", to, event_id)
		return nil
	}
	if err := email_send(to, subject, body); err != nil {
		return err
	}
	if event_id != "" && u != nil {
		email_mark_delivered(u, to, event_id)
	}
	return nil
}

// email_dedup_db opens the per-user notifications DB, whose versioned steps
// lay the email_delivered table. The caller closes it.
func email_dedup_db(u *User) *DB {
	return db_user(u, "notifications") // handle-ok: returned to the caller, which closes it
}

// email_already_delivered consults the per-user dedup table. Returns
// true when an earlier call already recorded a delivery to this
// (address, event_id) inside the TTL window.
func email_already_delivered(u *User, address, event_id string) bool {
	db := email_dedup_db(u)
	defer db.close()
	exists, _ := db.exists("select 1 from email_delivered where address=? and event_id=? and ts > ?", address, event_id, now()-email_dedup_ttl)
	return exists
}

// email_mark_delivered records (address, event_id) and opportunistically
// prunes stale rows.
func email_mark_delivered(u *User, address, event_id string) {
	ts := now()
	db := email_dedup_db(u)
	defer db.close()
	db.exec("insert or ignore into email_delivered (address, event_id, ts) values (?, ?, ?)", address, event_id, ts)
	db.exec("delete from email_delivered where ts < ?", ts-email_dedup_ttl)
}

// Dedup TTL — long enough that a retry or a restart still sees the previous
// delivery, short enough that an address reusing an event_id a day later is
// not blocked.
const email_dedup_ttl int64 = 24 * 3600

// email_deliverable reports whether an address could ever receive mail. It
// returns false for the RFC 2606 / RFC 6761 reserved domains — mail to them is
// guaranteed to bounce, so attempting it only spams the admin with failures.
func email_deliverable(address string) bool {
	at := strings.LastIndex(address, "@")
	if at < 0 {
		return false
	}
	domain := strings.ToLower(strings.TrimSpace(address[at+1:]))
	if domain == "" {
		return false
	}
	for _, d := range []string{"example.com", "example.net", "example.org"} {
		if domain == d || strings.HasSuffix(domain, "."+d) {
			return false
		}
	}
	for _, tld := range []string{".test", ".example", ".invalid", ".localhost"} {
		if strings.HasSuffix(domain, tld) {
			return false
		}
	}
	return true
}

// email_message builds a message to one recipient. It answers no message and
// no error for a reserved or undeliverable address, which is not sent to and
// is no failure, and an error for an envelope the server cannot set. body adds
// the content once the envelope is in place.
func email_message(to string, subject string, body func(*gm.Msg)) (*gm.Msg, error) {
	// Never attempt delivery to a reserved domain (RFC 2606 / 6761): example.com
	// and the .test/.example/.invalid/.localhost TLDs can never receive mail, so a
	// send only produces a bounce to the admin. Test harnesses sign up such users.
	if !email_deliverable(to) {
		debug("Email suppressed to reserved/undeliverable address %q", to)
		return nil, nil
	}
	m := gm.NewMsg()

	from := setting_effective("email_from")
	if err := m.From(from); err != nil {
		info("Email failed to set from address %q: %v", from, err)
		return nil, fmt.Errorf("from address %q: %w", from, err)
	}
	m.SetMessageIDWithValue(email_identifier(from))
	if err := m.To(to); err != nil {
		info("Email failed to set to address %q: %v", to, err)
		return nil, fmt.Errorf("to address %q: %w", to, err)
	}
	m.Subject(subject)
	body(m)
	return m, nil
}

// email_deliver builds and sends one message, answering why it could not be
// sent. A failure to reach or be accepted by the mail server is a warning, so
// the operator hears of mail that is not leaving. An address suppressed as
// undeliverable is sent nothing and is not a failure.
func email_deliver(to string, subject string, body func(*gm.Msg)) error {
	m, err := email_message(to, subject, body)
	if m == nil {
		return err
	}
	c, err := gm.NewClient(email_host, gm.WithPort(email_port), gm.WithTLSPolicy(email_tls_policy()))
	if err != nil {
		warn("Email failed to create mail client: %v", err)
		return err
	}
	if err := c.DialAndSend(m); err != nil {
		warn("Email failed to send message: %v", err)
		return err
	}
	return nil
}

// email_body_plain, email_body_html and email_body_multipart are the three
// shapes a message takes; each returns the body function email_deliver
// applies once the envelope is built.
func email_body_plain(body string) func(*gm.Msg) {
	return func(m *gm.Msg) { m.SetBodyString(gm.TypeTextPlain, body) }
}

func email_body_html(html string) func(*gm.Msg) {
	return func(m *gm.Msg) { m.SetBodyString(gm.TypeTextHTML, html) }
}

func email_body_multipart(text string, html string) func(*gm.Msg) {
	return func(m *gm.Msg) {
		m.SetBodyString(gm.TypeTextPlain, text)
		m.AddAlternativeString(gm.TypeTextHTML, html)
	}
}

// email_send sends a plain text email.
func email_send(to string, subject string, body string) error {
	return email_deliver(to, subject, email_body_plain(body))
}

// email_send_html sends an HTML email.
func email_send_html(to string, subject string, html string) error {
	return email_deliver(to, subject, email_body_html(html))
}

// email_login_code sends a styled HTML login code, localised via the core label
// fallback chain, answering why it could not be sent. With a non-nil user it
// dedups per (address, code); codes are distinct, so a later legitimate code
// is never blocked.
func email_login_code(user *User, to string, code string, language string) error {
	if user != nil && email_already_delivered(user, to, "login:"+code) {
		debug("email_login_code dedup: address=%q already delivered", to)
		return nil
	}

	subject := resolve_core_label(language, "email.login_code.subject", nil)
	heading := resolve_core_label(language, "email.login_code.heading", nil)
	tagline := resolve_core_label(language, "email.login_code.tagline", nil)
	expiry := resolve_core_label(language, "email.login_code.expiry", nil)
	ignore := resolve_core_label(language, "email.login_code.ignore", nil)

	// Plain-text part: the same instruction, code, and notice as the HTML, with
	// the code on its own line. Reuses the tagline/expiry/ignore labels (also
	// used by the HTML body) so there's a single translated source for each.
	text := tagline + ":\n\n" + code + "\n\n" + expiry + ". " + ignore + "\n"
	html_body := `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin: 0; padding: 0; background-color: #f4f4f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="min-height: 100vh;">
    <tr>
      <td align="center" style="padding: 40px 20px;">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width: 440px; background-color: #ffffff; border-radius: 12px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);">
          <tr>
            <td style="padding: 40px 40px 32px 40px; text-align: center;">
              <h1 style="margin: 0 0 8px 0; font-size: 24px; font-weight: 600; color: #18181b;">` + html.EscapeString(heading) + `</h1>
              <p style="margin: 0; font-size: 15px; color: #71717a;">` + html.EscapeString(tagline) + `</p>
            </td>
          </tr>
          <tr>
            <td style="padding: 0 40px;">
              <div style="background-color: #f4f4f5; border-radius: 8px; padding: 24px; text-align: center;">
                <span style="font-family: 'SF Mono', Monaco, 'Cascadia Code', monospace; font-size: 32px; font-weight: 600; letter-spacing: 4px; color: #18181b;">` + html.EscapeString(code) + `</span>
              </div>
            </td>
          </tr>
          <tr>
            <td style="padding: 32px 40px 40px 40px; text-align: center;">
              <p style="margin: 0; font-size: 14px; color: #a1a1aa;">` + html.EscapeString(expiry+". "+ignore) + `</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`
	if err := email_send_multipart(to, subject, text, html_body); err != nil {
		return err
	}
	if user != nil {
		email_mark_delivered(user, to, "login:"+code)
	}
	return nil
}

// email_send_multipart sends an email with both plain text and HTML parts.
func email_send_multipart(to string, subject string, text string, html string) error {
	return email_deliver(to, subject, email_body_multipart(text, html))
}

// email_notice tells an account's owner something that happened to their
// sign-in, in their language, once per event. Like the closure notice it
// carries no link or button: a notice asking its reader to act through a link
// is a phishing template, so it tells them what happened and nothing to click.
func email_notice(user *User, to string, event string, subject_key string, body_key string, args map[string]any) {
	if user == nil || to == "" || email_already_delivered(user, to, event) {
		return
	}
	language := user_language(user)
	subject := resolve_core_label(language, subject_key, nil)
	body := resolve_core_label(language, body_key, args)
	markup := `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin: 0; padding: 0; background-color: #f4f4f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="min-height: 100vh;">
    <tr>
      <td align="center" style="padding: 40px 20px;">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width: 440px; background-color: #ffffff; border-radius: 12px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);">
          <tr>
            <td style="padding: 40px; text-align: center;">
              <h1 style="margin: 0 0 16px 0; font-size: 24px; font-weight: 600; color: #18181b;">` + html.EscapeString(subject) + `</h1>
              <p style="margin: 0; font-size: 15px; color: #52525b; line-height: 1.5;">` + html.EscapeString(body) + `</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`
	// Recorded only once sent, so a notice the mail server refused is not
	// taken for one delivered.
	if err := email_send_multipart(to, subject, body+"\n", markup); err != nil {
		return
	}
	email_mark_delivered(user, to, event)
}

func email_valid(address string) bool {
	_, err := mail.ParseAddress(address)
	if err != nil {
		return false
	}
	return true
}

// email_address reduces a header value to the bare lowercase mailbox, so "Alice
// <a@b.com>", " a@b.com " and "A@B.com" are one key; empty when it does not
// parse. Anything keyed on an address - a rate limiter above all - must key on
// this.
func email_address(value string) string {
	parsed, err := mail.ParseAddress(value)
	if err != nil {
		return ""
	}
	return strings.ToLower(parsed.Address)
}
