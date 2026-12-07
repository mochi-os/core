index schedule_app_event: CREATE INDEX schedule_app_event on schedule(app, event)
index schedule_due: CREATE INDEX schedule_due on schedule(due)
table schedule: CREATE TABLE "schedule" (id integer primary key autoincrement, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null, started int not null default 0)
