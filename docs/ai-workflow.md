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
