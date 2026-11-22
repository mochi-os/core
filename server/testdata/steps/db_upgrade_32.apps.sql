table entities: CREATE TABLE entities (app text not null primary key)
table published: CREATE TABLE published (app text not null primary key, track text not null default '', version text not null default '')
