-- Who can log in.
--
-- Flyway runs each V<number>__<name>.sql file once, in order, and remembers which ones it has run.
-- Never edit a file after it has run on a database you care about: Flyway compares checksums and
-- the app refuses to start. Add a new file instead.

create table employer (
    -- PostgreSQL's version of MySQL's AUTO_INCREMENT. "always" stops code from choosing its own ID.
    id   bigint generated always as identity primary key,
    name text not null unique
);

create table app_user (
    username      text primary key,
    password_hash text not null,
    role          text not null check (role in ('EMPLOYER', 'AGENT')),
    employer_id   bigint references employer (id),

    -- An EMPLOYER login must have an employer, and an AGENT login must not. With the rule in the
    -- database, no bug in the Java code can save a login that belongs to nobody.
    check ((role = 'EMPLOYER') = (employer_id is not null))
);
