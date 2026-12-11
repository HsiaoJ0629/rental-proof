# Working with AI on this project

Claude Code writes most of the code. I choose the direction, review the changes, try to break the
result and must be able to explain it. This file records what went wrong and what caught it.

| Milestone | What the AI got wrong | What caught it | Fix |
|---|---|---|---|
| 1 | A test's date pattern accepted the impossible date `2026-13-45` as a good row | The test failed: it found fewer bad rows than the generator reported | Pattern now checks month and day ranges |
| 1 | An exercise said to delete a SQL line but not the comma above it | I did the exercise and all 5 database tests failed, not just one | Exercise now mentions the comma |
| 2 | The `prove` script reused half-finished classes that my code editor had written to `target` | The script's own build failed with "Unresolved compilation problems" | It now builds from scratch with `clean` |
