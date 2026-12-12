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
