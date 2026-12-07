index tombstones_time: CREATE INDEX tombstones_time on tombstones( time )
table entries: CREATE TABLE entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', first integer not null default 0, primary key ( entity, peer ) )
table tombstones: CREATE TABLE tombstones ( entity text not null, peer text not null, time integer not null, attestation text not null, primary key ( entity, peer ) )
table withdrawals: CREATE TABLE withdrawals ( entity text not null primary key, time integer not null )
