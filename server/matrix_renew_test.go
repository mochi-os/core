// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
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
