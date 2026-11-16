-- Schema of tech.md §22.6. schema_migrations is created by the runner.

create table users (
    id bigint generated always as identity primary key,
    login text not null unique,
    password_hash text not null,
    is_admin boolean not null default false,
    disabled boolean not null default false,
    created_at timestamptz not null default now()
);

create table sessions (
    token_hash bytea primary key,
    user_id bigint not null references users on delete cascade,
    created_at timestamptz not null,
    expires_at timestamptz not null
);

create table pages (
    id bigint generated always as identity primary key,
    title text not null,
    epoch bigint not null,
    seq bigint not null default 0,
    floor bigint not null default 1,
    state bytea not null,
    created_at timestamptz not null default now()
);

create table page_log (
    page_id bigint not null references pages on delete cascade,
    seq bigint not null,
    origin bigint not null,
    at_ms bigint not null,
    delta bytea not null,
    primary key (page_id, seq)
);

create table grants (
    page_id bigint not null references pages on delete cascade,
    user_id bigint not null references users on delete cascade,
    access text not null check (access in ('read', 'edit')),
    primary key (page_id, user_id)
);

-- A replica ID is a ReplicaID (uint32, tech.md §5.1) and is never issued
-- twice: an identity never reuses values and does not cycle.
create table devices (
    replica bigint generated always as identity (start 1 maxvalue 4294967295 no cycle) primary key,
    user_id bigint not null references users on delete cascade,
    created_at timestamptz not null,
    last_seen_at timestamptz not null
);
