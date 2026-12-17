index entries_received: CREATE INDEX entries_received on entries( received, entity, peer )
index tombstones_peer: CREATE INDEX tombstones_peer on tombstones( peer )
index tombstones_received: CREATE INDEX tombstones_received on tombstones( received, entity, peer )
index tombstones_time: CREATE INDEX tombstones_time on tombstones( time )
index tombstones_unlisted: CREATE INDEX tombstones_unlisted on tombstones( received ) where listed=0
table cursors: CREATE TABLE cursors ( peer text not null primary key, entries integer not null default 0, tombstones integer not null default 0 )
table entries: CREATE TABLE entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', first integer not null default 0, received integer not null default 0, primary key ( entity, peer ) )
table tombstones: CREATE TABLE tombstones ( entity text not null, peer text not null, time integer not null, attestation text not null, received integer not null default 0, listed integer not null default 0, primary key ( entity, peer ) )
table withdrawals: CREATE TABLE withdrawals ( entity text not null primary key, time integer not null )
