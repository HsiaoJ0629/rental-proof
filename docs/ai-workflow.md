# Working with AI on this project

Claude Code writes most of the code. I choose the direction, review the changes, try to break the
result and must be able to explain it. This file records what went wrong and what caught it.

| Milestone | What the AI got wrong | What caught it | Fix |
|---|---|---|---|
| 1 | A test's date pattern accepted the impossible date `2026-13-45` as a good row | The test failed: it found fewer bad rows than the generator reported | Pattern now checks month and day ranges |
| 1 | An exercise said to delete a SQL line but not the comma above it | I did the exercise and all 5 database tests failed, not just one | Exercise now mentions the comma |
| 2 | The `prove` script reused half-finished classes that my code editor had written to `target` | The script's own build failed with "Unresolved compilation problems" | It now builds from scratch with `clean` |
| 2 | Two uploads at the same moment: one often failed | The `milestone-breaker` agent | Batch creates jobs with a less strict isolation level |
| 2 | Names and incomes were written to the log when a save failed | The `milestone-breaker` agent | The PostgreSQL driver leaves row data out of its errors |
| 2 | Two files with the same people in a different order could deadlock | The `milestone-breaker` agent | Every chunk is saved in the same order |
| 2 | A failed import left its file of salaries on disk | The `milestone-breaker` agent | The file is deleted after any result is saved |
| 2 | A file that wasn't UTF-8 was accepted and its names were damaged | The `milestone-breaker` agent | Rows with unreadable characters are rejected with a reason |

All the normal tests passed while the last five problems were there. `milestone-breaker`
(`.claude/agents/milestone-breaker.md`) is a separate AI agent that didn't write the code. It tries to
break a finished milestone and may only report what it proved by running something. Each problem was
rerun to confirm it, then got its own test before the fix.

| Milestone | What the AI got wrong | What caught it | Fix |
|---|---|---|---|
| 3 | The script that checks the app would have sent JSON to the server without its quotes (Windows PowerShell strips them when it calls `curl.exe`) | The `critic` agent, reviewing the plan before any code was written | The JSON is sent from a file |
| 3 | The plan checked requests with `@Valid` and `@Size`, but the project has no validation library, so it wouldn't compile | The `critic` agent, reviewing the plan before any code was written | The controllers check input themselves and return 400 with `ResponseStatusException` |
| 3 | Checks that said "prints nothing" used `rg`, which isn't installed, so they would pass even when the text was there | The `critic` agent, reviewing the plan before any code was written | They use `git grep` |
| 3 | The prove script would have thrown away the response body when it needed the verification ID, and a second request would have used up the share code | The `critic` agent, reviewing the plan before any code was written | The status and body are saved in the same call |
| 3 | Some tests couldn't fail for the bug they were meant to catch: a decision test passed when it read the oldest row or ignored the employer, and a log check could be tripped by random digits | The `critic` agent, reviewing the plan, then running deliberate bugs | The test data has another employer's newer, larger row and distinctive amounts like 70123.45, and the tests were run against deliberate bugs in a throwaway copy |
| 3 | One test required every message on the shared topic to be an id, but another test deliberately sends `not-a-uuid` | The `critic` agent, reviewing the plan before any code was written | Each test checks only its own message |
| 3 | A send that timed out with a 503 could still be delivered later, so a verification the agent was told wasn't queued could become DONE | The `critic` agent | `delivery.timeout.ms` is 8 seconds, below the 10 second wait, with a test |
| 3 | A Kafka message with no value made the listener throw, so it retried and logged errors | The `critic` agent | The message is skipped with a warning, with a test |

Milestone 3's mistakes were caught by another separate AI agent, the `critic`. It checks each step's plan before any code is written and the finished result afterwards.

| Milestone | What the AI got wrong | What caught it | Fix |
|---|---|---|---|
| 4 | The plan said start-up recovery could use the time of the `ApplicationReadyEvent` as its cut-off because that is "earlier than any request". The web server already takes uploads before that event, so recovery could have restarted an import that was still running | The `critic` agent, reviewing the finished step | The cut-off is a field set when `ImportService` is created, before the web server starts |
| 4 | A teaching comment said recovery uses `recover` and not `abandon` because Batch skips abandoned steps and the rest of the file would never be read. In Batch 6.1.0 `abandon` is refused for a STARTED execution, and an abandoned instance counts as finished, so a restart is refused | The `critic` agent, reviewing the plan and reading the Batch 6.1.0 bytecode | The comment says what Batch really does |
| 4 | The plan treated only STARTED and STOPPING as "still running". A kill between launching a job and the job starting leaves STARTING, so that import would have stayed RUNNING with its file for ever | The `critic` agent, reviewing the plan before any code was written | The code uses `BatchStatus.isRunning()`, and the test covers STARTING too |
| 4 | A `prove.ps1` check, "every row accounted for", could never fail: the app works out the duplicates from the other counters, so the sum is always the row count | The `critic` agent, reviewing the plan before any code was written | It was replaced with a check that no row was rejected |
| 4 | Tests compared the computer's clock with `created_at`, which comes from PostgreSQL's clock, with no margin. One of them failed once during `prove.ps1` | The `executor` agent saw the failure; the `critic` agent found the zero-margin comparison and required the fix | The tests ask PostgreSQL for the time, as the app does |
| 4 | Nothing tested the `order by created_at` in recovery: deleting it left every test passing | The `critic` agent, deleting it in a throwaway copy | A test checks the order of two log lines. It still relies on PostgreSQL's row order |
| 4 | The plan stopped imports at shutdown with `spring.task.execution.shutdown.await-termination`. Spring closes the database pool before it destroys the task executor, so that wait would have come after the pool was gone | The `critic` agent, closing the built app and reading its log | A `ContextClosedEvent` listener stops the imports and waits while the database is still open |
| 4 | The plan, the first version and the `critic`'s own review all counted on `jobOperator.stop` ("sets STOPPING and returns"). In Batch 6.1.0 it marks the execution STOPPED at once and resets the reader's count to 0, so a restart read 8,000 rows of a 5,000-row file | The `executor` agent's test showed the 8,000; the `critic` agent then read the Batch bytecode and found both causes | The imports are asked to stop with one SQL update, not `jobOperator.stop` |
| 4 | The replacement read the execution, set STOPPING and saved it back. It came with a note "cause not traced" and a claim that a stale version would make the save fail safely. Batch copies the database version first, so it could overwrite an import that had just completed and leave it STOPPING with no end time | The `critic` agent, tracing the Batch code | One conditional `UPDATE` that changes only an execution that is still STARTING or STARTED |
| 4 | A comment said the shutdown wait was needed because the database pool closes under a running chunk. In Spring 7.1 the task executor already waits up to 30 seconds first, so with the default timeout the shutdown test passed even with the wait removed | The `critic` agent, running the shutdown test with the wait removed | The comment says what Spring does, and a comment in the shutdown test explains why it sets a 1 second timeout: without it the test could not fail |

Four of Milestone 4's mistakes were found by the `critic` while it reviewed a plan, before any code was written (the `abandon` comment, STARTING, the check that could not fail, and `await-termination`). Two needed more than reading: the `await-termination` plan only showed its problem when the `critic` closed the built app and read the log, and the `jobOperator.stop` problem showed up as 8,000 rows in a test. The `critic`'s own claim about `jobOperator.stop` was wrong too, so claims about a library are checked against the pinned version, not memory. The `distiller` agent wrote these lessons into `docs/workflow-memory.md`.
