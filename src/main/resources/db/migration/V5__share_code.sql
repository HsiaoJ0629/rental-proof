-- A share code lets an employer hand one renter a one-time key to release income proof.
-- Only the SHA-256 hash is stored. Passwords need slow bcrypt because people pick guessable ones.
-- These codes are 128 random bits, so there is nothing to guess and a fast hash is enough.
-- If this table kept plain-text codes, anyone who got a copy of the database could redeem every
-- unused code. With hashes they get nothing they can use, because a hash can't be turned back.
create table share_code (
    id          bigint generated always as identity primary key,
    code_hash   bytea       not null unique,
    employer_id bigint      not null references employer (id),
    employee_ref text       not null,
    created_at  timestamptz not null default now(),
    expires_at  timestamptz not null,
    used_at     timestamptz,
    check (expires_at > created_at)
);
