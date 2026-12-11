-- Tables for the payroll import. Milestone 2 fills them.

-- One row per uploaded file. The caller gets this ID straight away and uses it to check progress.
create table import_job (
    -- A random ID, because it appears in URLs. With 1, 2, 3... people could guess other jobs and
    -- count how many exist. This only makes guessing harder; the code must still check the owner.
    id          uuid primary key default gen_random_uuid(),
    employer_id bigint not null references employer (id),
    file_name   text not null,
    status      text not null default 'PENDING'
                check (status in ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    -- timestamptz stores an exact moment. Plain "timestamp" has no time zone, so its meaning would
    -- depend on where the server is.
    created_at  timestamptz not null default now(),
    finished_at timestamptz
);

-- One row per employee per date, taken from the file.
create table payroll_record (
    id                bigint generated always as identity primary key,
    employer_id       bigint not null references employer (id),
    import_job_id     uuid not null references import_job (id),
    employee_ref      text not null,
    full_name         text not null,
    -- numeric is exact. float and double can't store 0.10 exactly, so never use them for money.
    annual_income     numeric(12, 2) not null check (annual_income >= 0),
    employment_status text not null check (employment_status in ('FULL_TIME', 'PART_TIME', 'CASUAL')),
    as_of_date        date not null,

    -- The most important line in this file. If the import crashes and runs again, the database itself
    -- refuses to store the same row twice. Being safe to repeat like this is called "idempotent".
    -- employer_id is included because two employers may both have an employee called E1.
    unique (employer_id, employee_ref, as_of_date)
);

-- Rows we couldn't import, so one bad row doesn't stop the other 999,999.
create table import_error (
    import_job_id uuid not null references import_job (id),
    line_number   bigint not null,
    -- Say what was wrong but don't copy the row itself: it holds a name and salary, and error tables
    -- often get less protection than the real data.
    reason        text not null,
    -- Also stops a restarted import from reporting the same line twice.
    primary key (import_job_id, line_number)
);
