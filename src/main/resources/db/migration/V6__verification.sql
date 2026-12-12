-- One row per redeemed share code: the agent's question and, once decided, the answer.
-- No employer_id, employee_ref or income here. The answer is only yes/no, so nothing private is
-- stored twice; the decision joins share_code to find the employee.
create table verification (
    id                    uuid primary key default gen_random_uuid(),
    -- unique: the database itself guarantees one verification per code, even if the Java code has
    -- a bug that lets two requests through. Without it, a bug would silently use one code twice.
    share_code_id         bigint not null unique references share_code (id),
    agent_username        text not null references app_user (username),
    minimum_annual_income numeric(12, 2) not null check (minimum_annual_income >= 0),
    status                text not null default 'PENDING' check (status in ('PENDING', 'DONE')),
    result                text check (result in ('MEETS', 'DOES_NOT_MEET', 'NO_DATA')),
    as_of_date            date,
    created_at            timestamptz not null default now(),
    decided_at            timestamptz,
    -- These two checks keep status and the answer in step. Without them a bug could leave a row
    -- DONE with no result (the agent waits for ever) or PENDING with a result (the answer is
    -- readable but nothing says it is final).
    check ((status = 'DONE') = (result is not null)),
    check ((status = 'DONE') = (decided_at is not null))
);
