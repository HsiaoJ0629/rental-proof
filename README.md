# Rental Proof

Renters prove their income to a rental agent without handing over payslips. The employer uploads
payroll. The renter gets a one-time code from the employer. The agent redeems the code with a minimum
income and gets back only **MEETS**, **DOES_NOT_MEET** or **NO_DATA**. The agent never sees the income itself.

All data is made up.

## What it shows

| Area | What's in the code |
|---|---|
| **Spring Batch** | Imports large payroll files in chunks of 1,000 rows. Each chunk is saved with its row errors and counters in one transaction. Bad rows are kept with a reason instead of failing the file. |
| **Crash recovery** | After a stop or a hard kill, cut-off imports carry on from their last saved chunk when the app starts again. No row is counted twice. |
| **Kafka** | Verifications are decided in the background. The request writes the verification and an outbox row in one transaction (the agent gets 202). A relay reads the outbox with `FOR UPDATE SKIP LOCKED`, sends to Kafka and deletes the row once Kafka acknowledges. Delivery is at-least-once and the consumer is idempotent. Most failed messages are retried with growing waits; those that still fail, and poison messages, go to a dead-letter topic. |
| **PostgreSQL** | Flyway migrations and unique constraints. Every insert that can be retried uses `ON CONFLICT DO NOTHING`. Share codes are stored only as hashes. |
| **Security** | Employers and agents have separate roles. The employer is always taken from the login, never from the request. A request for another employer's data looks the same as a request for data that doesn't exist. |

Stack: Java 21, Spring Boot 4.2, Spring Batch, Spring Kafka, PostgreSQL 18, Kafka 4.3, Testcontainers.

## How it was built: AI-assisted, with checks

Claude Code wrote most of the code. I chose the direction, reviewed every change and must be able to explain it.
The work runs as a loop of separate AI agents ([.claude/agents/](.claude/agents/)), so the AI that writes
the code never checks its own work:

1. **planner** splits a milestone into small steps, each with a pass/fail check.
2. **critic** reviews the step's plan before any code is written.
3. **executor** writes only that step, tests first.
4. **critic** reviews the result, including deliberate bugs in a throwaway copy to show the tests can fail.
5. **distiller** writes the lessons into [docs/workflow-memory.md](docs/workflow-memory.md) so the same mistake isn't made twice.

After a milestone, **milestone-breaker** ([.claude/agents/milestone-breaker.md](.claude/agents/milestone-breaker.md))
tries to break it and may only report problems it proved by running something.
[scripts/prove.ps1](scripts/prove.ps1) must pass before every commit. It builds from scratch, starts the
real app, runs the main flows (including a check that a poison message reaches the dead-letter topic), then kills the app in the middle of a 200,000-row import and checks that the
import finishes correctly after a restart.

**What the checks caught.** [docs/ai-workflow.md](docs/ai-workflow.md) lists the recorded mistakes
and what found them. Some highlights:
- In Milestone 2, all the normal tests passed while five real bugs were still there:
  - a deadlock between two uploads
  - names and incomes written to the log
  - salary files left on disk
  - damaged names from files that weren't UTF-8
  - a failure when two uploads came at the same moment

  `milestone-breaker` found all five, and each got its own test before the fix.
- In Milestone 3, the critic stopped eight problems. Most were found by reviewing the plan, before any code existed.
- In Milestone 4, ten mistakes are recorded, most found by the critic. One plan would have waited for imports after the database
  pool had already closed. The critic found it by closing the real app and reading its log.
- In Milestone 5, the critic ran the plan's SQL and tests before any code was written and found handoff bugs
  (for example `count(*) ... for update` is a PostgreSQL error), and a mutation showed a shutdown test
  could not tell which of two waits made it pass. [docs/milestone-5.md](docs/milestone-5.md) lists what is still weak.
- In Milestone 6, a replay planned for the docs piped the id from PowerShell. With a UTF-8 console that adds an
  invisible byte-order mark, so a valid id became a poison message. The critic proved it on the real app.

## Run it

Needs Java 21 and Docker.

```powershell
docker compose up -d --wait
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

The full check:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/prove.ps1
```

Each milestone has a walkthrough with requests to try and exercises that break the code on purpose:
[1 Skeleton](docs/milestone-1.md) · [2 Import](docs/milestone-2.md) · [3 Verification](docs/milestone-3.md) · [4 Crash recovery](docs/milestone-4.md) · [5 Outbox](docs/milestone-5.md) · [6 Dead letters](docs/milestone-6.md).

## Known limits

These are written down as `shortcut:` comments in the code:
- **Uploaded files are on one machine's disk.** A second server couldn't see them; shared storage such as S3 would fix this.
- **Only one app instance may run recovery.** Otherwise two servers could restart the same import.
