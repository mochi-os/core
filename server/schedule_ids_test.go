// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// A scheduled job's id is never handed out again: an app keeps one to check or
// cancel its job later, and the newest job leaves the table when it fires.

package main

import "testing"

// schedule_ids_old lays schedule.db's schedule table as db_create laid it
// before schema 45, with no AUTOINCREMENT.
func schedule_ids_old() *DB {
	schedule := db_open("db/schedule.db")
	schedule.exec("create table schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")
	schedule.exec("create index schedule_due on schedule(due)")
	schedule.exec("create index schedule_app_event on schedule(app, event)")
	return schedule
}

// schedule_ids_next schedules a job, deletes it as firing does, and schedules
// another: the two ids, which must differ.
func schedule_ids_next(t *testing.T) (int64, int64) {
	t.Helper()
	first, err := schedule_create("u", "app", now()+60, "tick", "{}", 0)
	if err != nil {
		t.Fatalf("schedule_create: %v", err)
	}
	schedule_delete(first)
	second, err := schedule_create("u", "app", now()+60, "tick", "{}", 0)
	if err != nil {
		t.Fatalf("schedule_create: %v", err)
	}
	return first, second
}

// TestScheduleNeverHandsAnIdOutAgain: on a fresh install, the id of a job that
// has gone is not the next job's.
func TestScheduleNeverHandsAnIdOutAgain(t *testing.T) {
	test_bare_directory(t)
	db_create("schedule")
	if first, second := schedule_ids_next(t); second == first {
		t.Errorf("THE POINT: job %d fired and the next job was handed its id", first)
	}
}

// TestSchema45KeepsJobsAndNeverReusesAnId: schema 45 rebuilds the table with
// every job and its id, after which a gone job's id is not handed out again;
// run again, it changes nothing.
func TestSchema45KeepsJobsAndNeverReusesAnId(t *testing.T) {
	test_bare_directory(t)
	schedule := schedule_ids_old()
	schedule.exec("insert into schedule (id, user, app, due, event, data, interval, created) values (7, 'u', 'calendars', 100, 'schedule_reminder', '{\"event\":\"e\"}', 0, 1), (9, 'v', 'feeds', 200, 'schedule_sources_poll', '{}', 86400, 2)")

	// The table before the step reuses an id: the step is what changes it.
	if first, second := schedule_ids_next(t); second != first {
		t.Fatalf("the table before schema 45 handed out %d after %d: the control does not show the reuse", second, first)
	}

	db_upgrade_45()
	db_upgrade_45()

	rows, err := schedule.rows("select id, user, app, due, event, data, interval, created from schedule where id in (7, 9) order by id")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || row_string(rows[0], "event") != "schedule_reminder" || row_string(rows[0], "data") != `{"event":"e"}` || rows[1]["interval"] != int64(86400) || rows[1]["due"] != int64(200) {
		t.Errorf("THE POINT: the jobs did not keep their ids and fields through the rebuild: %v", rows)
	}
	for _, index := range []string{"schedule_due", "schedule_app_event"} {
		if found, _ := schedule.exists("select 1 from sqlite_master where type='index' and name=?", index); !found {
			t.Errorf("the rebuild dropped index %s", index)
		}
	}
	if first, second := schedule_ids_next(t); second == first {
		t.Errorf("THE POINT: after schema 45 job %d fired and the next job was handed its id", first)
	}
}

// TestSchema45StartsPastEveryIdHandedOut: an id the old table handed out to a
// job since gone, above every surviving one or in a table now empty, is not
// handed out again after the rebuild.
func TestSchema45StartsPastEveryIdHandedOut(t *testing.T) {
	for name, surviving := range map[string]bool{"above the surviving jobs": true, "in an emptied table": false} {
		t.Run(name, func(t *testing.T) {
			test_bare_directory(t)
			schedule := schedule_ids_old()
			if surviving {
				schedule.exec("insert into schedule (id, user, app, due, event, data, interval, created) values (7, 'u', 'calendars', 100, 'schedule_reminder', '{}', 0, 1)")
			}
			// Job 12 was scheduled, its id kept by an app, and it fired.
			schedule.exec("insert into schedule (id, user, app, due, event, data, interval, created) values (12, 'u', 'calendars', 100, 'schedule_reminder', '{}', 0, 1)")
			schedule_delete(12)

			db_upgrade_45()

			for range 6 {
				id, err := schedule_create("u", "calendars", now()+60, "schedule_reminder", "{}", 0)
				if err != nil {
					t.Fatalf("schedule_create: %v", err)
				}
				if id <= 12 {
					t.Fatalf("THE POINT: after schema 45 a new job was handed id %d, at or below job 12's, which an app may still hold", id)
				}
			}
		})
	}
}
