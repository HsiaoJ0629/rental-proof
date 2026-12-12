# Workflow Memory

Current State: Milestone 3 Step 1 (share codes) passed critic. Next: distil, then ask owner before Step 2. Open question for owner: isBlank() misses U+00A0 and the control-char check misses U+200B/U+202E (same as payroll parser), not fixed.

## Fast Rules
- (none promoted yet)

## Log
[2026-12-12] [M3 S1, scripts/prove.ps1] → prove.ps1 runs in Windows PowerShell 5.1, which strips inner double quotes passed to native programs (curl.exe). Send JSON from a file: `-d '@data/x.json'` (/data/ is gitignored). (seen: 1×)
[2026-12-12] [M3 S1, acceptance criteria] → Write criteria as a concrete pass/fail command or query (e.g. information_schema.columns), never "no column contains X". (seen: 1×)
[2026-12-12] [M3 S1, Docker] → Run `docker version` before handing work to the executor. If Docker tests did not run, do not count them as passed. (Docker Desktop VMM engine broke after a hard shutdown; WSL 2 engine fixed it.) (seen: 1×)
