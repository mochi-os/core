// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"reflect"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// TestObjectCreateOnceByKey: a hosted fediverse account's publish under a key
// a live object of the account holds answers that object as the first
// publish did and sends nothing more; another key, or none, makes another;
// once the object is deleted, the key makes it anew.
func TestObjectCreateOnceByKey(t *testing.T) {
	alice := create_delivery_test_env(t)
	box := create_inbox(t, alice)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, '', 1)", box.server.URL+"/u/bob/inbox")
	create := func(key string) sl.Value {
		t.Helper()
		var kwargs []sl.Tuple
		if key != "" {
			kwargs = []sl.Tuple{{sl.String("key"), sl.String(key)}}
		}
		value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "<p>Hello</p>")}, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	objects := func() int { return db.integer("select count(*) from objects where account='f1'") }

	first := create("feeds|p1")
	if objects() != 1 || len(delivery_rows(t)) != 1 {
		t.Fatalf("CONTROL: the first publish made %d objects and %d deliveries", objects(), len(delivery_rows(t)))
	}
	again := create("feeds|p1")
	if result_id(again) != result_id(first) {
		t.Errorf("THE POINT: a publish asked for again under its key made %s beside %s", result_id(again), result_id(first))
	}
	if !reflect.DeepEqual(sl_decode(again), sl_decode(first)) {
		t.Errorf("THE POINT: the publish asked for again answered\n%v\nnot as the first did\n%v", sl_decode(again), sl_decode(first))
	}
	if objects() != 1 || len(delivery_rows(t)) != 1 {
		t.Errorf("THE POINT: a publish asked for again under its key left %d objects and %d deliveries", objects(), len(delivery_rows(t)))
	}

	if other := create("feeds|p2"); result_id(other) == result_id(first) {
		t.Error("another key answered the first key's object")
	}
	if result_id(create("")) == result_id(create("")) {
		t.Error("two publishes with no key made one object")
	}

	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("f1"), sl.String(result_id(first))}, nil); err != nil {
		t.Fatal(err)
	}
	if anew := create("feeds|p1"); result_id(anew) == result_id(first) {
		t.Error("THE POINT: a key whose object was deleted answered the deleted object")
	}
}

// TestObjectKeyHeldOnce: user.db lets one live object of an account hold a
// key, whatever another account or a deleted object holds.
func TestObjectKeyHeldOnce(t *testing.T) {
	alice := create_delivery_test_env(t)
	db := db_user(alice, "user")
	insert := func(id string, account string, key string, deleted int64) error {
		return db.exec_e("insert into objects (id, account, type, created, deleted, key) values (?, ?, 'Note', 1, ?, ?)", id, account, deleted, key)
	}
	if err := insert("o1", "f1", "k", 0); err != nil {
		t.Fatal(err)
	}
	if err := insert("o2", "f1", "k", 0); err == nil {
		t.Error("THE POINT: two live objects of an account hold one key")
	}
	for _, row := range []struct {
		id, account, key string
		deleted          int64
	}{{"o3", "f2", "k", 0}, {"o4", "f1", "k", 5}, {"o5", "f1", "", 0}, {"o6", "f1", "", 0}} {
		if err := insert(row.id, row.account, row.key, row.deleted); err != nil {
			t.Errorf("THE POINT: %s was refused: %v", row.id, err)
		}
	}
}

// TestActivityRefusalNamesEveryKind: the refusal of an activity of a kind
// mochi.account.activity does not send names every kind it does, in order.
func TestActivityRefusalNamesEveryKind(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	_, err := api_account_activity(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("f1"), object_dict("type", "Create", "object", "https://remote.example/n/1")}, nil)
	if err == nil {
		t.Fatal("CONTROL: a Create was sent as an activity")
	}
	if want := "activity type must be one of Add, Block, Delete, Dislike, Flag, Like, Lock, Remove or Undo"; !strings.Contains(err.Error(), want) {
		t.Errorf("THE POINT: the refusal reads %q", err)
	}
}
