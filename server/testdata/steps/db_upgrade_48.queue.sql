index delivered_created: CREATE INDEX delivered_created on delivered ( created )
index queue_created: CREATE INDEX queue_created on queue (created)
index queue_holders: CREATE INDEX queue_holders on queue (from_entity, to_entity, service, priority, target, sequence) where type='direct' and status in ('pending', 'sending') and attempts<7
index queue_status_priority_retry: CREATE INDEX queue_status_priority_retry on queue (status, priority, next_retry)
index queue_status_target_priority_retry: CREATE INDEX queue_status_target_priority_retry on queue (status, target, priority desc, next_retry)
index queue_target: CREATE INDEX queue_target on queue (target)
index queue_unrouted: CREATE INDEX queue_unrouted on queue (to_entity, status, next_retry) where target=''
table delivered: CREATE TABLE delivered ( stem text not null, peer text not null, created integer not null, primary key ( stem, peer ) )
table queue: CREATE TABLE queue ( id text primary key, type text not null default 'direct', target text not null, from_entity text not null, to_entity text not null, service text not null, event text not null, from_app text not null default '', from_services text not null default '', content blob not null default '', data blob not null default '', file text not null default '', expires integer not null default 0, status text not null default 'pending', attempts integer not null default 0, next_retry integer not null, last_error text not null default '', created integer not null, priority integer not null default 20, claimed integer not null default 0 , sequence integer not null default 0)
