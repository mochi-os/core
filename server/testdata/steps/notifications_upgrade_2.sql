index email_delivered_ts: CREATE INDEX email_delivered_ts on email_delivered(ts)
table email_delivered: CREATE TABLE email_delivered (address text not null, event_id text not null, ts integer not null, primary key (address, event_id))
