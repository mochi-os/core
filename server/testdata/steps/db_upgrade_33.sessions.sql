index sessions_code: CREATE UNIQUE INDEX sessions_code on sessions(code)
table reauthentication: CREATE TABLE reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)
table sessions: CREATE TABLE sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', primary key (user, code))
