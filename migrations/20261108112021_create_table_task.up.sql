-- Add up migration script here

CREATE TABLE tasks(
    id varchar primary key default uuidv7(),
    payload jsonb,
    status varchar default 'QUEUE',
    updated_at timestamptz,
    created_at timestamptz default now(),
    registry_name varchar not null,
    webhook_url varchar,
    retry_count int default 0
);

