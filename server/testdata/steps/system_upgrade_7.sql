index access_resource: CREATE INDEX access_resource on access( resource, operation )
index access_subject: CREATE INDEX access_subject on access( subject )
index commits_fired: CREATE INDEX commits_fired on commits(fired, ts)
index held_positions: CREATE INDEX held_positions on held(positions, sender)
index log_created: CREATE INDEX log_created on log(created)
index received_key: CREATE INDEX received_key on received(key, entity)
index received_seen: CREATE INDEX received_seen on received(sender, kept, seen)
table access: CREATE TABLE access ( subject text not null, resource text not null, operation text not null, grant integer not null, granter text not null, created integer not null, primary key ( subject, resource, operation ) )
table acknowledged: CREATE TABLE acknowledged (key text not null, peer text not null, subscriber text not null, last integer not null default 0, primary key (key, peer, subscriber))
table buffered: CREATE TABLE buffered (peer text not null primary key, bytes integer not null default 0)
table commits: CREATE TABLE commits (seq integer primary key autoincrement, name text not null, kind text not null, row_uid text not null default '', ts integer not null, fired integer not null default 0, attempts integer not null default 0)
table held: CREATE TABLE held (sender text not null primary key, positions integer not null default 0)
table idempotency: CREATE TABLE idempotency (key text primary key, status integer not null, headers blob, body blob, ts integer not null)
table log: CREATE TABLE log (key text not null, peer text not null, sequence integer not null, event text not null, data text not null, created integer not null, primary key (key, peer, sequence))
table pending: CREATE TABLE "pending" (peer text not null, source text not null, key text not null, sequence integer not null, target text not null, service text not null, event text not null, message text not null default '', sender_app text not null default '', sender_services text not null default '', content blob not null, received integer not null, primary key (peer, source, key, sequence))
table received: CREATE TABLE "received" (sender text not null, entity text not null, key text not null, last integer not null default 0, seen integer not null default 0, kept integer not null default 0, primary key (sender, entity, key))
table sequence: CREATE TABLE sequence (key text not null, peer text not null, last integer not null default 0, primary key (key, peer))
table subscribed: CREATE TABLE subscribed (key text not null, peer text not null, subscriber text not null, updated integer not null default 0, since integer not null default 0, primary key (key, peer, subscriber))
trigger pending_buffered_delete: CREATE TRIGGER pending_buffered_delete after delete on pending begin update buffered set bytes = bytes - length(old.content) where peer = old.peer; delete from buffered where peer = old.peer and bytes <= 0; end
trigger pending_buffered_insert: CREATE TRIGGER pending_buffered_insert after insert on pending begin insert into buffered (peer, bytes) values (new.peer, length(new.content)) on conflict(peer) do update set bytes = buffered.bytes + excluded.bytes; end
trigger received_held_delete: CREATE TRIGGER received_held_delete after delete on received when old.sender<>'' and old.kept=0 begin update held set positions = positions - 1 where sender in (old.sender, ''); delete from held where sender in (old.sender, '') and positions <= 0; end
trigger received_held_insert: CREATE TRIGGER received_held_insert after insert on received when new.sender<>'' and new.kept=0 begin insert into held (sender, positions) values (new.sender, 1), ('', 1) on conflict(sender) do update set positions = held.positions + 1; end
trigger received_held_kept: CREATE TRIGGER received_held_kept after update of kept on received when new.sender<>'' and old.kept=0 and new.kept<>0 begin update held set positions = positions - 1 where sender in (new.sender, ''); delete from held where sender in (new.sender, '') and positions <= 0; end
trigger received_held_released: CREATE TRIGGER received_held_released after update of kept on received when new.sender<>'' and old.kept<>0 and new.kept=0 begin insert into held (sender, positions) values (new.sender, 1), ('', 1) on conflict(sender) do update set positions = held.positions + 1; end
