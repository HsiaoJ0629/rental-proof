# Working with AI on this project

Claude Code writes most of the code. I choose the direction, review the changes, try to break the
result and must be able to explain it. This file records what went wrong and what caught it.

| Milestone | What the AI got wrong | What caught it | Fix |
|---|---|---|---|
| 1 | A test's date pattern accepted the impossible date `2026-13-45` as a good row | The test failed: it found fewer bad rows than the generator reported | Pattern now checks month and day ranges |
