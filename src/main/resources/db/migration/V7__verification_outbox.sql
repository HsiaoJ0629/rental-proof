-- Transactional outbox: a verification and its "please send this to Kafka" note are committed
-- together, so a crash can never leave one without the other.
-- The primary key means at most one outbox row per verification, so the relay can never queue the
-- same verification twice.
-- on delete cascade: deleting a verification also removes its pending note. Without it the delete
-- would fail, or leave a note pointing at nothing.
create table verification_outbox (
  verification_id uuid primary key references verification(id) on delete cascade,
  created_at timestamptz not null default now()
);
