// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: self-service account closure.
//
// mochi.user.close() soft-deletes: status flips to "closing", a purge timestamp
// is set `account_closing_days` ahead, and every session is revoked. During the
// grace window the user re-authenticates and /_/auth/close/cancel restores the
// account; after it, closure_manager hard-deletes via user_delete, which
// broadcasts the network tombstone.
//
// Administrators cannot close their own account - a self-closed sole admin
// would strand the server.
package main

import (
	"fmt"
	"html"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// account_closing_days is the grace period, in days, between a self-service
// closure and the hard purge. Operator-tunable via [account] closing in the
// config; defaults to 30 (the de-facto deactivation window users expect).
// Floored at 1 so a misconfiguration can't purge instantly.
func account_closing_days() int {
	days := ini_int("account", "closing", 30)
	if days < 1 {
		days = 1
	}
	return days
}

// api_user_close is mochi.user.close(): the caller marks their OWN account for
// deletion after the grace period, returning the purge timestamp. Step-up
// re-authentication is enforced by the calling app before this runs.
func api_user_close(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/close"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if user.administrator() {
		return sl_error(fn, "administrators cannot close their own account")
	}

	ip, language := "", ""
	if action, ok := t.Local("action").(*Action); ok && action.web != nil {
		ip = rate_limit_client_ip(action.web)
		language = request_language(action.web, user)
	}

	purge, err := user_close(user, language)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	audit_account_closed(user.Username, ip)
	return sl.MakeInt64(purge), nil
}

// user_close performs the soft delete for an active account: flip status to
// "closing", set the purge timestamp, revoke all sessions, and email the
// user a cancellation notice. Returns the purge timestamp. Errors if the
// account is not currently active (re-closing is a no-op error).
func user_close(user *User, language string) (int64, error) {
	purge, err := func() (int64, error) {
		unlock := closure_holding(user.UID)
		defer unlock()
		db := db_open("db/users.db")

		row, _ := db.row("select status from users where uid=?", user.UID)
		if row == nil {
			return 0, fmt.Errorf("user not found")
		}
		status, _ := row["status"].(string)
		if status != "active" {
			return 0, fmt.Errorf("account is not active")
		}

		purge := now() + int64(account_closing_days())*86400
		db.exec("update users set status='closing', purge=? where uid=? and status='active'", purge, user.UID)

		// Drop every active session so the account looks gone immediately; the
		// user re-authenticates to reach the reactivation interstitial.
		sessions_revoke_all(user.UID)
		// Other networks see them offline from now, as nothing of a closing
		// user is published (user_quiet), their XMPP clients still connected
		// among them.
		presence_notify(user.UID)
		xmpp_quiet(user.UID)
		// Their linked accounts' sessions end, as for a suspended user, since
		// nothing of a closing user is taken in; cancelling the closure starts
		// them again (web_auth_close_cancel).
		linked_stop_user(user.UID)
		return purge, nil
	}()
	if err != nil {
		return 0, err
	}

	email_account_closing(user, user.Username, purge, language)
	return purge, nil
}

// closure_holding holds apart what makes a user quiet and what lifts it - a
// closing, its cancelling, a suspension, an activation - and the purge's
// claim of a closing account due (closure_claim), so that one landing as
// another runs takes effect once that is done with: a cancel part way
// through a closing would leave the user active with their linked sessions
// ended and their clients quiet. Answers the release.
func closure_holding(uid string) func() {
	l := lock("closure " + uid)
	l.Lock()
	return l.Unlock
}

// web_auth_close_cancel handles POST /_/auth/close/cancel: a user who has
// re-authenticated during the grace window reactivates their account. Closure
// revoked every session, so only a fresh login can reach this.
func web_auth_close_cancel(c *gin.Context) {
	u := web_auth(c)
	if u == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}
	if u.Status != "closing" {
		respond_error(c, http.StatusBadRequest, "account_not_closing", "errors.account_not_closing", nil)
		return
	}

	if refusal := closure_cancel(u.UID); refusal != nil {
		respond_error(c, refusal.Status, strings.TrimPrefix(refusal.Key, "errors."), refusal.Key, nil)
		return
	}

	audit_account_reactivated(u.Username, rate_limit_client_ip(c))
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// closure_cancel reactivates a closing account, with its closure held
// (closure_holding), and answers why it did not where it did not: the
// account is no longer closing, or its purge has come or has claimed it
// (closure_claim), and it is being deleted. That one is answered as gone,
// not as a conflict, which the web client toasts on its own beside the
// page's message.
func closure_cancel(uid string) *Refusal {
	unlock := closure_holding(uid)
	defer unlock()
	db := db_open("db/users.db")
	t := now()
	if closing, _ := db.exists("select 1 from users where uid=? and status='closing'", uid); !closing {
		return refuse(http.StatusBadRequest, "errors.account_not_closing", nil)
	}
	if due, _ := db.exists("select 1 from users where uid=? and purge>?", uid, t); !due {
		return refuse(http.StatusGone, "errors.account_deleting", nil)
	}
	// Mochi's own sessions return to their rooms once the user is shown,
	// marked before the account is active, so a telling in between does not
	// find it active and not returning.
	xmpp_mochi_return(uid)
	db.exec("update users set status='active', purge=0 where uid=? and status='closing' and purge>?", uid, t)
	// Other networks see them again, unless a suspension keeps them quiet.
	user_unquiet(uid)
	// Their linked accounts' sessions start as they do for an active user at
	// startup, which passed over them while closing (linked_resume); one still
	// running from before the closing runs on (linked_start). Each holds the
	// user as read now, active, since what it hears is dropped for a quiet one
	// (linked_inbound).
	if user := user_by_uid(uid); user != nil && user.Status == "active" {
		linked_resume_user(user)
	}
	return nil
}

// user_purge returns the purge timestamp for a user (0 if not closing), its
// due time still where the purge has claimed the account (closure_claim).
// Used by /_/identity so the reactivation interstitial can show the deletion
// date.
func user_purge(uid string) int64 {
	db := db_open("db/users.db")
	row, _ := db.row("select purge from users where uid=?", uid)
	if row == nil {
		return 0
	}
	purge, _ := row["purge"].(int64)
	return max(purge, -purge)
}

// closure_manager hard-deletes accounts whose grace period has elapsed. Runs
// shortly after startup so a purge due while the server was down does not wait
// an hour, but late enough for P2P to carry the farewell messages, then hourly.
// Each pass is guarded: an account whose purge panics would otherwise end the
// server a minute after every start, as it is still due.
func closure_manager() {
	time.Sleep(time.Minute)
	guard("account closure", nil, func() { closure_run_due(now()) })
	for range time.Tick(time.Hour) {
		guard("account closure", nil, func() { closure_run_due(now()) })
	}
}

// closure_due is the condition on users of a closing account the purge is to
// delete: due by a time, or claimed by an earlier pass whose purge failed or
// was cut short (closure_claim).
const closure_due = "status='closing' and (purge<0 or (purge>0 and purge<=?))"

// closure_run_due purges every account whose purge timestamp has passed,
// whether or not an administrator has it suspended. An account whose purge
// fails, or panics, is logged and passed over until the next pass: each is
// guarded on its own, as one that panics stays claimed, listed again by every
// pass, and would otherwise keep those after it from being purged. The one
// cross-host effect is each entity's directory tombstone, idempotent on
// receivers.
func closure_run_due(t int64) {
	db := db_open("db/users.db")
	rows, err := db.rows("select uid from users where "+closure_due, t)
	if err != nil {
		info("Account closure could not list the accounts due: %v", err)
		return
	}
	for _, row := range rows {
		uid, _ := row["uid"].(string)
		if uid == "" {
			continue
		}
		guard("account closure of "+uid, nil, func() {
			closure_listed(uid)
			if !closure_claim(uid, t) {
				return
			}
			// user_delete broadcasts each entity's directory tombstone before
			// removing the account: the tombstone is signed by the entity,
			// whose key the delete is about to destroy, so the order matters.
			target, err := user_delete(uid)
			if err != nil {
				warn("Account closure purge failed for %q: %v", uid, err)
				return
			}
			audit_user_deleted("closure", target)
		})
	}
}

// closure_listed runs for each account a purge pass has listed due, before
// the pass claims it. It does nothing; a test cancels the closure there, as a
// cancel landing between the listing and the claim would.
var closure_listed = func(uid string) {}

// closure_claim takes a listed account for the purge with its closure held
// (closure_holding), and reports whether it is still due, so a cancel landing
// since the listing has either reactivated it, leaving nothing to delete, or
// finds it claimed and is refused (closure_cancel). The claim keeps the purge
// time, negated, which a purge that fails or is cut short leaves for the next
// pass to take again. The deletion runs after the hold is released, as it is
// long.
func closure_claim(uid string, t int64) bool {
	unlock := closure_holding(uid)
	defer unlock()
	result, err := db_open("db/users.db").internal.Exec("update users set purge=-abs(purge) where uid=? and "+closure_due, uid, t)
	if err != nil {
		info("Account closure could not claim %q: %v", uid, err)
		return false
	}
	changed, _ := result.RowsAffected()
	return changed == 1
}

// email_account_closing tells the user their account is scheduled for deletion,
// deduped per (address, purge). The body deliberately carries no link or action
// button - a "click here to cancel" deletion notice is a phishing template, so
// it tells the user to sign in themselves.
func email_account_closing(user *User, to string, purge int64, language string) {
	event_id := fmt.Sprintf("closing:%d", purge)
	if user != nil && email_already_delivered(user, to, event_id) {
		return
	}

	date := time.Unix(purge, 0).UTC().Format("2006-01-02")
	args := map[string]any{"date": date}

	subject := resolve_core_label(language, "email.account_closing.subject", nil)
	heading := resolve_core_label(language, "email.account_closing.heading", nil)
	body := resolve_core_label(language, "email.account_closing.body", args)

	text := body + "\n"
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
            <td style="padding: 40px; text-align: center;">
              <h1 style="margin: 0 0 16px 0; font-size: 24px; font-weight: 600; color: #18181b;">` + html.EscapeString(heading) + `</h1>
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
	if err := email_send_multipart(to, subject, text, html_body); err != nil {
		return
	}
	if user != nil {
		email_mark_delivered(user, to, event_id)
	}
}
