// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// matrix_renew_account links a Matrix account on a fake server that spends
// each refresh token once, ends its session so only the test's copies make
// requests, and expires its first access token. It answers the user, the
// fake and the account's id.
func matrix_renew_account(t *testing.T) (*User, *matrix_fake, string) {
	t.Helper()
	alice := create_linked_test_env(t)
	fake := create_matrix_fake(t)
	log := &inbound_log{}
	log.install(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "alice", "server", fake_host(fake.server), "password", "secret")))
	id := account["id"].(string)
	wait(t, "the sync loop to connect", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	linked_stop_user(alice.UID)
	fake.lock.Lock()
	fake.rotate, fake.expired = true, true
	fake.lock.Unlock()
	return alice, fake, id
}

// matrix_whoami sends a request as one copy of the account.
func matrix_whoami(l *linked) (int, error) {
	status, _, err := l.json(context.Background(), "GET", matrix_api(l, "client/v3/account/whoami", nil), nil, nil)
	return status, err
}

// matrix_stored checks the account's row holds the token pair and no error.
func matrix_stored(t *testing.T, user *User, id string, token string, refresh string) {
	t.Helper()
	stored := linked_get(user, id)
	if stored.get("token") != token || stored.get("refresh") != refresh || stored.get("error") != "" {
		t.Errorf("stored token %q, refresh %q, error %q; want %q, %q and none", stored.get("token"), stored.get("refresh"), stored.get("error"), token, refresh)
	}
}

// TestMatrixRenewSpentRefresh: of two copies of an account read before its
// token expired, as its session and its encryption device hold, the first
// renews and the second takes up that renewal rather than spending the
// refresh token again, which the server would refuse.
func TestMatrixRenewSpentRefresh(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	device, session := linked_get(alice, id), linked_get(alice, id)

	if status, err := matrix_whoami(device); status != 200 || err != nil {
		t.Fatalf("first copy = %d, %v", status, err)
	}
	if status, err := matrix_whoami(session); status != 200 || err != nil {
		t.Fatalf("second copy = %d, %v", status, err)
	}
	if session.get("token") != "mt2" || session.get("refresh") != "mr2" {
		t.Errorf("second copy holds %q, %q", session.get("token"), session.get("refresh"))
	}
	fake.lock.Lock()
	refreshs := fake.refreshs
	fake.lock.Unlock()
	if refreshs != 1 {
		t.Errorf("%d refreshes, want 1", refreshs)
	}
	matrix_stored(t, alice, id, "mt2", "mr2")
}

// TestMatrixRenewConcurrent: copies of an account whose token expired, and
// requests sharing one copy as a session's do, all at once, renew it once
// between them and all go on.
func TestMatrixRenewConcurrent(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	fake.lock.Lock()
	fake.pause = 50 * time.Millisecond
	fake.lock.Unlock()

	var group sync.WaitGroup
	failures := make(chan string, 8)
	shared := linked_get(alice, id)
	for n := range 8 {
		l := shared
		if n%2 == 0 {
			l = linked_get(alice, id)
		}
		group.Go(func() {
			if status, err := matrix_whoami(l); status != 200 || err != nil {
				failures <- l.get("token")
			}
		})
	}
	group.Wait()
	close(failures)
	for token := range failures {
		t.Errorf("a copy failed, holding token %q", token)
	}
	fake.lock.Lock()
	refreshs := fake.refreshs
	fake.lock.Unlock()
	if refreshs != 1 {
		t.Errorf("%d refreshes, want 1", refreshs)
	}
	matrix_stored(t, alice, id, "mt2", "mr2")
}

// TestMatrixRenewRefused: a refresh the server refuses signs the account out
// for its user to link again, but leaves the credentials stored as they were
// rather than removing the access token.
func TestMatrixRenewRefused(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	fake.lock.Lock()
	fake.refusing = true
	fake.lock.Unlock()

	l := linked_get(alice, id)
	if status, err := matrix_whoami(l); status != 401 || !errors.Is(err, linked_signed_out) {
		t.Fatalf("refused renewal = %d, %v", status, err)
	}
	stored := linked_get(alice, id)
	if stored.get("token") != "mt1" || stored.get("refresh") != "mr1" || stored.get("error") != linked_signed_out.Error() {
		t.Errorf("stored token %q, refresh %q, error %q", stored.get("token"), stored.get("refresh"), stored.get("error"))
	}
	if l.get("token") != "mt1" {
		t.Errorf("the copy's token became %q", l.get("token"))
	}
}

// TestMatrixRenewEmptyToken: an account left with its refresh token but no
// access token, as a renewal used to leave one, renews at its next request
// instead of failing without a token for good; one with neither is not
// renewed.
func TestMatrixRenewEmptyToken(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	if err := db_user_brief(alice, "user").account_data_set(id, map[string]any{"token": nil}); err != nil {
		t.Fatal(err)
	}

	l := linked_get(alice, id)
	if status, err := matrix_whoami(l); status != 200 || err != nil {
		t.Fatalf("request with no token = %d, %v", status, err)
	}
	matrix_stored(t, alice, id, "mt2", "mr2")

	if err := db_user_brief(alice, "user").account_data_set(id, map[string]any{"token": nil, "refresh": nil}); err != nil {
		t.Fatal(err)
	}
	if status, err := matrix_whoami(linked_get(alice, id)); status != 401 || err != nil {
		t.Errorf("request with neither = %d, %v", status, err)
	}
	fake.lock.Lock()
	refreshs := fake.refreshs
	fake.lock.Unlock()
	if refreshs != 1 {
		t.Errorf("%d refreshes, want 1", refreshs)
	}
}

// matrix_renew_session says whether the account has a session, up or waiting.
func matrix_renew_session(user *User, id string) bool {
	linked_lock.Lock()
	defer linked_lock.Unlock()
	return linked_sessions[linked_session_key(user.UID, id)] != nil
}

// TestMatrixRenewPassing: a refresh that fails for a reason that may pass is
// the request's error, not a sign-in refused: nothing is kept on the account,
// and the next request renews.
func TestMatrixRenewPassing(t *testing.T) {
	for _, failing := range []int{502, 429, 0} {
		t.Run(fmt.Sprintf("status %d", failing), func(t *testing.T) {
			alice, fake, id := matrix_renew_account(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fake.lock.Lock()
			fake.failing = failing
			if failing == 0 {
				// No answer in time.
				fake.pause = time.Second
				ctx, cancel = context.WithTimeout(ctx, 300*time.Millisecond)
				defer cancel()
			}
			fake.lock.Unlock()

			l := linked_get(alice, id)
			_, _, err := l.json(ctx, "GET", matrix_api(l, "client/v3/account/whoami", nil), nil, nil)
			if err == nil || errors.Is(err, linked_signed_out) {
				t.Errorf("THE POINT: a renewal that failed in passing answered %v", err)
			}
			var refusal *linked_answer
			if failing != 0 && (!errors.As(err, &refusal) || refusal.status != failing) {
				t.Errorf("error = %v, want the status %d", err, failing)
			}
			if failing == 0 {
				// The refresh given up on is still answered by the fake: its
				// tokens are lost, so the account's own are not tried again.
				stored := linked_get(alice, id)
				if stored.get("token") != "mt1" || stored.get("error") != "" {
					t.Errorf("stored token %q, error %q", stored.get("token"), stored.get("error"))
				}
				return
			}
			matrix_stored(t, alice, id, "mt1", "mr1")

			fake.lock.Lock()
			fake.failing = 0
			fake.lock.Unlock()
			if status, err := matrix_whoami(l); status != 200 || err != nil {
				t.Errorf("the next request = %d, %v", status, err)
			}
			matrix_stored(t, alice, id, "mt2", "mr2")
		})
	}
}

// TestMatrixRenewPassingSession: the account's session waits out a refresh
// that fails in passing and goes on, rather than ending until the account is
// linked again.
func TestMatrixRenewPassingSession(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	linked_test_set(t, &linked_retry, 200*time.Millisecond)
	fake.lock.Lock()
	fake.failing = 502
	fake.lock.Unlock()
	linked_refresh(alice, id)

	wait(t, "the session to fail or end", func() bool {
		_, outage := linked_connected(alice.UID, id)
		return outage != nil || !matrix_renew_session(alice, id)
	})
	if !matrix_renew_session(alice, id) {
		t.Fatal("THE POINT: one failed refresh ended the session")
	}
	if _, outage := linked_connected(alice.UID, id); outage == nil || outage.reason != "status" || outage.status != 502 {
		t.Errorf("outage = %+v", outage)
	}
	matrix_stored(t, alice, id, "mt1", "mr1")

	fake.lock.Lock()
	fake.failing = 0
	fake.lock.Unlock()
	wait(t, "the session to renew and go on", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	matrix_stored(t, alice, id, "mt2", "mr2")
}

// TestMatrixRenewClearsError: an account that works again no longer says to
// link it again: its error goes as a copy renews, and as one takes up another
// copy's renewal. One whose new token is refused as well keeps it.
func TestMatrixRenewClearsError(t *testing.T) {
	failed := func(t *testing.T, alice *User, id string, changes map[string]any) {
		t.Helper()
		changes["error"] = linked_signed_out.Error()
		if err := db_user_brief(alice, "user").account_data_set(id, changes); err != nil {
			t.Fatal(err)
		}
	}
	shown := func(alice *User, id string) any {
		row, _ := db_user_brief(alice, "user").row("select * from accounts where id=?", id)
		return account_present(alice, row)["failure"]
	}

	t.Run("renewed", func(t *testing.T) {
		alice, _, id := matrix_renew_account(t)
		failed(t, alice, id, map[string]any{"token": nil})
		if status, err := matrix_whoami(linked_get(alice, id)); status != 200 || err != nil {
			t.Fatalf("request = %d, %v", status, err)
		}
		matrix_stored(t, alice, id, "mt2", "mr2")
		if failure := shown(alice, id); failure != nil {
			t.Errorf("THE POINT: still shown as %v", failure)
		}
	})
	t.Run("taken up", func(t *testing.T) {
		alice, _, id := matrix_renew_account(t)
		late := linked_get(alice, id)
		if status, err := matrix_whoami(linked_get(alice, id)); status != 200 || err != nil {
			t.Fatalf("first copy = %d, %v", status, err)
		}
		failed(t, alice, id, map[string]any{})
		if status, err := matrix_whoami(late); status != 200 || err != nil {
			t.Fatalf("second copy = %d, %v", status, err)
		}
		matrix_stored(t, alice, id, "mt2", "mr2")
		if failure := shown(alice, id); failure != nil {
			t.Errorf("THE POINT: still shown as %v", failure)
		}
	})
	t.Run("taken up and refused", func(t *testing.T) {
		alice, fake, id := matrix_renew_account(t)
		late := linked_get(alice, id)
		failed(t, alice, id, map[string]any{"token": "mt9", "refresh": "mr9"})
		if status, err := matrix_whoami(late); status != 401 || !errors.Is(err, linked_signed_out) {
			t.Errorf("request = %d, %v", status, err)
		}
		if linked_get(alice, id).get("error") == "" {
			t.Error("THE POINT: the error of a token still refused went")
		}
		fake.lock.Lock()
		defer fake.lock.Unlock()
		if fake.refreshs != 0 {
			t.Errorf("%d refreshes", fake.refreshs)
		}
	})
}

// TestMatrixRenewRelinked: an account linked again while a renewal waits on
// the server keeps its new tokens, whether the old refresh token is then
// renewed or refused, and has no error; linking does not wait for the
// renewal, and the request that was renewing goes on with the new tokens.
func TestMatrixRenewRelinked(t *testing.T) {
	for _, refusing := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %v", refusing), func(t *testing.T) {
			alice, fake, id := matrix_renew_account(t)
			fake.lock.Lock()
			fake.pause, fake.refusing, fake.relinked = time.Second, refusing, "new"
			fake.lock.Unlock()

			l := linked_get(alice, id)
			data := map[string]any{"token": "new", "refresh": "newer", "device": "DEV2", "base": l.get("base")}
			profile := &linked_profile{ID: l.get("id"), Address: l.identifier, Name: "Alice", Server: l.get("server")}
			answered := make(chan error, 1)
			go func() {
				status, err := matrix_whoami(l)
				if err == nil && status != 200 {
					err = fmt.Errorf("status %d", status)
				}
				answered <- err
			}()
			time.Sleep(300 * time.Millisecond)

			started := time.Now()
			row := linked_store(alice, "matrix", profile, data)
			if row_string(row, "id") != id {
				t.Fatalf("linked again as %v", row["id"])
			}
			if took := time.Since(started); took > 500*time.Millisecond {
				t.Errorf("linking again waited %v for the renewal", took)
			}
			if err := <-answered; err != nil {
				t.Errorf("the request renewing meanwhile: %v", err)
			}
			matrix_stored(t, alice, id, "new", "newer")
			if l.get("token") != "new" || l.get("refresh") != "newer" {
				t.Errorf("the copy holds %q, %q", l.get("token"), l.get("refresh"))
			}
			// What the copy saves next leaves them be.
			l.store("since", "s9")
			matrix_stored(t, alice, id, "new", "newer")
		})
	}
}

// TestMatrixRefusedRelinked: a session that ends with its sign-in refused
// keeps the error on the account it ran as, not on the account linked again
// since.
func TestMatrixRefusedRelinked(t *testing.T) {
	alice, _, id := matrix_renew_account(t)
	old := linked_get(alice, id)
	if err := db_user_brief(alice, "user").account_data_set(id, map[string]any{"token": "new", "refresh": "newer"}); err != nil {
		t.Fatal(err)
	}
	if linked_refused(old, linked_signed_out) {
		t.Error("the account linked again was taken as refused")
	}
	matrix_stored(t, alice, id, "new", "newer")
	if !linked_refused(linked_get(alice, id), linked_signed_out) || linked_get(alice, id).get("error") == "" {
		t.Error("the account's own refusal was not kept")
	}
}

// TestMatrixRenewSaveRetry keeps a failed renewal write for the same sign-in
// and drops it where the row holds a later sign-in.
func TestMatrixRenewSaveRetry(t *testing.T) {
	for _, relinked := range []bool{false, true} {
		t.Run(fmt.Sprintf("relinked %v", relinked), func(t *testing.T) {
			alice, _, id := matrix_renew_account(t)
			db := db_user_brief(alice, "user")
			db.exec("create trigger renewal_refused before update of data on accounts when json_extract(new.data, '$.token')='mt2' begin select raise(abort, 'refused for the test'); end")
			l := linked_get(alice, id)
			if status, err := matrix_whoami(l); status != 200 || err != nil {
				t.Fatalf("request with the renewed token = %d, %v", status, err)
			}
			matrix_stored(t, alice, id, "mt1", "mr1")
			db.exec("drop trigger renewal_refused")

			token, refresh := "mt2", "mr2"
			if relinked {
				token, refresh = "new", "newer"
				if err := db.account_data_set(id, map[string]any{"token": token, "refresh": refresh}); err != nil {
					t.Fatal(err)
				}
			}
			if err := l.store("since", "s9"); err != nil {
				t.Fatal(err)
			}
			matrix_stored(t, alice, id, token, refresh)
			if since := linked_get(alice, id).get("since"); since != "s9" {
				t.Errorf("stored since = %q, want s9", since)
			}
		})
	}
}

// TestMatrixRenewConfirmsToken keeps a sign-in warning through renewal
// until its server accepts a request with the replacement token.
func TestMatrixRenewConfirmsToken(t *testing.T) {
	alice, fake, id := matrix_renew_account(t)
	if err := db_user_brief(alice, "user").account_data_set(id, map[string]any{"error": linked_signed_out.Error()}); err != nil {
		t.Fatal(err)
	}
	fake.lock.Lock()
	fake.whoami_status = 502
	fake.lock.Unlock()

	l := linked_get(alice, id)
	if status, err := matrix_whoami(l); status != 502 || err != nil {
		t.Fatalf("first request with the renewed token = %d, %v", status, err)
	}
	if stored := linked_get(alice, id); stored.get("token") != "mt2" || stored.get("error") != linked_signed_out.Error() {
		t.Error("the warning went before the new token worked")
	}
	if status, _, err := l.json(t.Context(), "GET", matrix_api(l, "client/v3/profile/alice", nil), nil, nil); status != 200 || err != nil {
		t.Fatalf("public request = %d, %v", status, err)
	}
	if linked_get(alice, id).get("error") != linked_signed_out.Error() {
		t.Error("a public request cleared the sign-in warning")
	}

	fake.lock.Lock()
	fake.whoami_status = 0
	fake.lock.Unlock()
	if status, err := matrix_whoami(l); status != 200 || err != nil {
		t.Fatalf("next request with the renewed token = %d, %v", status, err)
	}
	matrix_stored(t, alice, id, "mt2", "mr2")
}
