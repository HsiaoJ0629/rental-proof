# Milestone 4: recovering imports

A payroll import can be cut off in two ways: the app is stopped (Ctrl+C), or it is killed (a crash, a power
cut). In both cases the import carries on from its last saved chunk the next time the app starts. No row is
counted twice, and the uploaded file is deleted when the import is done.

## How recovery works

```
Start-up
  -> ImportService is created      startedAt = PostgreSQL's now()
                                   (this is before the web server takes any request)
  -> ApplicationReadyEvent         resumeAtStartup calls resumeUnfinished(startedAt)
       for each import_job that is PENDING or RUNNING and was created before startedAt, oldest first:
         the file is gone                          mark it FAILED
         Batch has no execution for it             start it (the waiting list was in memory)
         last execution FAILED or STOPPED          restart it
         last execution STARTING, STARTED          a kill left it like this: recover it
           or STOPPING                             (Batch marks it FAILED), then restart it
         last execution COMPLETED                  the rows are saved, only our result is missing:
                                                   save the result (afterJob)
       a restart is the same JobInstance with a new JobExecution; the reader carries on
       after the last chunk that was committed

Ctrl+C (a normal shutdown)
  -> ContextClosedEvent            stopAtShutdown sets shuttingDown = true, so no import starts
       stopRunningImports          one conditional UPDATE: STARTING or STARTED -> STOPPING
                                   then wait up to 30 s while the database is still open
       each running import         finishes the chunk it is writing (commit), sees STOPPING,
                                   and the step ends
       Batch                       saves the execution as STOPPED
  -> ImportStatusListener.afterJob STOPPED: leave import_job RUNNING and keep the file
  -> the database pool closes      the next start restarts it (the FAILED or STOPPED branch above)

A kill gives the app no chance to do any of this. Batch is left with an execution that says STARTED and
has no end time. The start-up code above is what turns that back into a finished import.
```

## Try it

You need the stack from `docker compose up -d --wait`, the jar, and a million-row file. Log in as `globex`:
it has no payroll yet in a fresh database, so every good row is new, like the Milestone 2 measurement.
If you run this twice, run `docker compose down -v` and `docker compose up -d --wait` in between (it deletes
all local data, made-up data only), or the second run sees the same rows as duplicates.

```powershell
.\mvnw.cmd -q -DskipTests package
java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000000 data/payroll-1m.csv 1000
```

The generator prints `good=999000 bad=1000`.

### (a) Stop the app with Ctrl+C

Start the app in its own console. Pick one:

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
java -jar target\rental-proof-0.0.1-SNAPSHOT.jar --spring.profiles.active=local
```

The Maven plugin starts your app as a separate process. If that process has not exited 5 seconds after
Ctrl+C, the plugin kills it (`RunProcess` in `spring-boot-loader-tools`: I saw the 5000 ms and 500 ms
constants in its bytecode). So under `mvnw` a graceful stop is only guaranteed if the close finishes in
5 seconds. For a stop with no such limit, run the jar directly, the second line.

In another console, upload the file and watch `rowsRead`:

```powershell
curl.exe -u globex:demo-only -F "file=@data/payroll-1m.csv" http://127.0.0.1:8080/imports
curl.exe -u globex:demo-only http://127.0.0.1:8080/imports/PUT-THE-IMPORT-ID-HERE
```

Run the second line again until `rowsRead` is a few hundred thousand, then press Ctrl+C in the app's
console. Before you start the app again, run the queries in "What unfinished looks like" below. Then start
the app again and run the second `curl.exe` line until the status is `COMPLETED`.

What I saw (the jar, not `mvnw`). I could not press keys in a console from my shell, so my script started
the jar in a hidden console and sent it a real Ctrl+C: a small helper attached to that console and called
`GenerateConsoleCtrlEvent` with `CTRL_C_EVENT`, the same event the keyboard sends.

The app log: `Encountered interruption executing job: Job interrupted by step execution`, then the Batch line
ending `status: [STOPPED]`, then Hikari's `Shutdown completed.` The import stopped on a chunk boundary, with
a saved position of 169,000.

After the restart (log: `Continuing import ...`, then `Resuming job execution`), the import finished:

```
{"status":"COMPLETED","rowsRead":1000000,"rowsImported":999000,"rowsRejected":800,"rowsDuplicate":200, ...}
```

On another run, with the same app, the import was saved as STOPPED at once, but the app took about 18 more
seconds to exit: the log shows a gap of nearly 18 s between the Batch `status: [STOPPED]` line and the
Kafka listener's `Consumer stopped` line. In that run the Kafka consumer had not yet joined its group (there
is no `partitions assigned` line), probably because the app before it had been killed. Under `mvnw` the
5 second limit would have killed the app in that second case. That is not a disaster: the execution was
already STOPPING or STOPPED, and a killed app is recovered at the next start anyway (see (b)).

### (b) Kill the app

This uploads the same file again. To get the counts below, first stop the app and run
`docker compose down -v` and `docker compose up -d --wait` (this deletes all local data; it is all made up).
If you skip that, the import still finishes, but every good row is already there: 0 imported, 800 rejected,
999,200 duplicates. (Between my runs I deleted globex's rows with SQL instead.)

Kill the app process itself, not Maven. This finds whichever process listens on port 8080:

```powershell
Stop-Process -Id (Get-NetTCPConnection -LocalPort 8080 -State Listen).OwningProcess -Force
Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue
```

`-Force` gives the app no chance to tidy up, the same as a crash. The second line should print nothing. If
it prints something, the old app is still there and a new one cannot start. After the kill, run the queries
in "What unfinished looks like", start the app again and run the progress `curl.exe` line until `COMPLETED`.

What I saw (jar, started with `Start-Process`, killed this way). The app log after the restart:

```
Started RentalProofApplication in 4.784 seconds
Import 4da096e8-... is STARTED in Batch but its app is gone, continuing it
Recovering job execution: JobExecution: id=49, ... endTime=null ...
Resuming job execution: JobExecution: id=49, ... endTime=2026-12-14T11:50:41.273460400 ...
Step: [importRows] executed in 14s916ms
Job: [SimpleJob: [name=payrollImport]] completed ... status: [COMPLETED] in 14s960ms
```

Final progress: `COMPLETED`, `rowsRead` 1,000,000, 999,000 imported, 800 rejected, 200 duplicates, and the file
was gone.

## Read the files in this order

1. `ImportService.java`, `resumeUnfinished`: the six cases, and the comments on why `recover` and not `abandon`
2. `ImportStatusListener.java`: what `afterJob` does when the status is STOPPED
3. `ImportService.java`, `stopAtShutdown` and `stopRunningImports`: why one conditional update, and why not `jobOperator.stop`
4. `PayrollImportTest.java`: `anInterruptedImportContinuesFromItsLastSavedChunk`, `aKilledImportContinuesFromItsLastSavedChunk`, `aStoppedImportKeepsItsFileAndContinuesLater`, and `dbNow`
5. `PayrollShutdownTest.java`: closes a real application while an import runs
6. the end of `scripts/prove.ps1`: the real kill and restart

## What unfinished looks like

Batch keeps its own tables (V4). The reader saves its position in `batch_step_execution_context`. This query
shows, for one import, each attempt (execution), how it ended, and the saved position. The position is stored
as a Java-serialised blob in base64 text, so the query cuts the number out of the bytes. Don't try to learn
that part. Just read the last column.

```powershell
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "select e.job_execution_id as execution, e.status, e.end_time is null as no_end_time, s.status as step_status, ('x' || encode(substring(d.b from position('\x0200007870'::bytea in d.b) + 5 for 4), 'hex'))::bit(32)::int as saved_read_count from batch_job_execution e join batch_job_execution_params p on p.job_execution_id = e.job_execution_id and p.parameter_name = 'importId' left join batch_step_execution s on s.job_execution_id = e.job_execution_id left join batch_step_execution_context c on c.step_execution_id = s.step_execution_id left join lateral (select decode(c.short_context, 'base64') as b) d on true where p.parameter_value = 'PUT-THE-IMPORT-ID-HERE' order by e.job_execution_id"
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "select status, finished_at is null as unfinished, rows_read from import_job where id = 'PUT-THE-IMPORT-ID-HERE'"
```

After a Ctrl+C (the jar, 1,000,000-row file):

```
 execution | status  | no_end_time | step_status | saved_read_count
-----------+---------+-------------+-------------+------------------
        47 | STOPPED | f           | STOPPED     |           169000

 status  | unfinished | rows_read
---------+------------+-----------
 RUNNING | t          |    169000
```

After a kill (the same file, killed with `Stop-Process`):

```
 execution | status  | no_end_time | step_status | saved_read_count
-----------+---------+-------------+-------------+------------------
        49 | STARTED | t           | STARTED     |           427000

 status  | unfinished | rows_read
---------+------------+-----------
 RUNNING | t          |    427000
```

Both leave `import_job` RUNNING with the file kept, and `rows_read` equal to the saved position, because
the chunk's counters and the reader's position are saved in the same transaction. What tells the two cases
apart is the last execution:

- **STOPPED with an `end_time`** (`no_end_time` is `f`): a graceful stop. Batch finished the execution itself.
- **STARTED with no `end_time`** (`no_end_time` is `t`): killed. Nobody ever finished the execution, and Batch
  cannot tell that from one that is still running (see the interview questions).

After the restart, the same import has two executions that add up to the whole file. This query is simpler
(it shows the step's own read count):

```powershell
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "select e.job_execution_id as execution, e.status, e.end_time is null as no_end_time, s.read_count from batch_job_execution e join batch_job_execution_params p on p.job_execution_id = e.job_execution_id and p.parameter_name = 'importId' left join batch_step_execution s on s.job_execution_id = e.job_execution_id where p.parameter_value = 'PUT-THE-IMPORT-ID-HERE' order by 1"
```

```
Ctrl+C run                                kill run
 execution |  status   | read_count        execution |  status   | read_count
-----------+-----------+------------      -----------+-----------+------------
        47 | STOPPED   |     169000               49 | FAILED    |     427000
        48 | COMPLETED |     831000               50 | COMPLETED |     573000
```

`recover` is what changed execution 49 from STARTED to FAILED, so Batch would let us restart it.

## Measurements

One run on one Windows PC, PostgreSQL in Docker, the 1,000,000-row file with 1,000 bad rows from the
Milestone 2 measurement (that run used `-Xmx512m` and I did not, so the figures are not an exact match).
The app was killed with `Stop-Process -Force` while the import was running, then started again:

| | Result |
|---|---|
| Rows saved before the kill | 427,000 (the saved position and `rows_read` agreed) |
| Rows read by the second execution | 573,000 (427,000 + 573,000 = 1,000,000) |
| Time from starting the app to `COMPLETED` | about 20 s: 4.8 s for Spring to start, 14.9 s for Batch to read the rest |
| Rows per second in the restarted part | about 38,000 (573,000 in 14.9 s) |
| Final counts | 999,000 imported, 800 rejected, 200 duplicates, `rowsRead` 1,000,000 |

Next to Milestone 2, which imported the same file in 25 s (about 40,000 rows per second) with every row
accounted for as 999,000 imported, 800 rejected and 200 duplicates. An uninterrupted import of this file in
my session took 25.6 s (`createdAt` to `finishedAt`). So the restart read only what was left, and the
counts came out the same as an uninterrupted import. These are quick measurements, not a benchmark.

## Your turn

**Write it.** An import that crashes the app every time is restarted on every start, for ever. Add a retry
limit: if an import already has 3 executions in Batch, `resumeUnfinished` marks it FAILED, deletes its file
and logs its id instead of restarting it. Write the tests first:
1. An import that already has 3 executions is marked FAILED, its file is deleted and it is not restarted.
2. An import with 1 execution still continues and finishes `COMPLETED`.

Hint: the number of executions is the same count that `prove.ps1` checks with `batch_job_execution_params`.
Why count them in Batch's table and not in a new column? Then think: is a limit of 3 right for an import that
was stopped on purpose three times by Ctrl+C?

**Break it.** Do these in a copy of the project (`git worktree add ../rental-proof-break HEAD`) so your own
files stay clean. Guess the result before each one, and undo it afterwards (`git checkout -- .` in the
copy). `cd` into the copy before you run anything. Each one needs Docker. I ran each in a copy and quote
what I saw. When you're done, `cd` back to your own folder, make sure no app or test from the copy is still
running, then run `git worktree remove ../rental-proof-break`.

1. In `ImportService.stopRunningImports`, replace the whole `db.sql("update batch_job_execution ...")` statement
   (the four lines from `db.sql(` to `.update();`) with `jobOperator.stop(execution);`, and change the catch
   below it to
   `catch (org.springframework.batch.core.launch.JobExecutionNotRunningException | RuntimeException ex)`.
   Run
   `.\mvnw.cmd -q test "-Dtest=PayrollImportTest#aStoppedImportKeepsItsFileAndContinuesLater,PayrollShutdownTest"`.

   Result: both fail. The first fails in `assertProgress` with `expected: 5000 but was: 8000`: after the restart
   the import had read 8,000 rows for a 5,000-row file, so part of the file was read twice. The second fails
   with `CannotGetJdbcConnectionException`. This is the choice the comments on `stopRunningImports` explain:
   `jobOperator.stop` resets the reader's saved count, and it marks the execution STOPPED at once, so the
   wait ends at once and the pool closes under the running chunk.
2. In `ImportStatusListener.afterJob`, delete the whole `if (execution.getStatus() == BatchStatus.STOPPED) { ... }`
   block, with its comment and the `return;`. Run the same command as in 1.

   Result: both fail with `expected: "RUNNING true" but was: "FAILED false"`. Without the block, a stopped
   import is treated as a failure: `import_job` becomes FAILED and the file is deleted, so it can never
   continue.

3. In `stopRunningImports`, delete the `var deadline = ...` line and the whole `while (...) { ... }` loop below
   it. Run `.\mvnw.cmd -q test "-Dtest=PayrollShutdownTest"`.

   Result: it fails, and the log has `SQLSTATE(08006)` (a closed connection), `Connection is closed` and
   `HikariDataSource ... has been closed`. The app closed its database pool while an import was writing.

   Now also delete `"--spring.lifecycle.timeout-per-shutdown-phase=1s", ` from `PayrollShutdownTest` and run it
   again. Result: it passes. Spring 7.1's `applicationTaskExecutor` already waits for running tasks, up to
   `spring.lifecycle.timeout-per-shutdown-phase` (30 s by default), before the pool closes. The test uses a
   1 s timeout on purpose, so that it can fail. Why does the app still need its own wait? (Answer under
   "Interview questions".)
4. In `resumeUnfinished`, in the branch for a running execution, replace `JobExecution recovered = jobOperator.recover(last);`
   and the line after it with `background.execute(() -> restart(item.id(), last));`. Run
   `.\mvnw.cmd -q test "-Dtest=PayrollImportTest#aKilledImportContinuesFromItsLastSavedChunk"`.

   Result: all three cases (STARTING, STARTED, STOPPING) fail with `ConditionTimeoutException`, and the log
   says `Import ... could not be restarted` with `job execution already running`. It takes about 4 minutes,
   because each case waits 30 s twice. Batch won't restart an execution it thinks is still running, so
   `recover` has to mark it FAILED first.

## Interview questions

**What is the difference between a JobInstance and a JobExecution?**
A JobInstance is one logical run: the job plus its identifying parameters. Ours are `importId` and
`employerId`, so one upload is one instance. A JobExecution is one attempt at it. A restart is the same
instance with a new execution. The queries above show it: one import, two executions (47 and 48).

**Why does a restart carry on after the last committed chunk, and why is reading a chunk twice safe?**
After each chunk, in the same transaction, Batch saves the reader's position in the step execution context.
The restart loads it and carries on after the last chunk that was committed. A chunk that was not committed
left nothing behind (its counters are in the same transaction), so it is simply read again. If some of its
rows were saved, `ON CONFLICT DO NOTHING` makes inserting them again do nothing.

**Why can't Batch tell a dead run from a live one?**
It stores only a status and an end time. A dead run is STARTED with no end time, which is the same as a
live one. Nothing says "the process died". Only we know, because the execution was created before this app
started. So we call `recover`, which marks it FAILED. We don't use `abandon`: Batch refuses to abandon a
STARTED execution, and an abandoned instance counts as finished, so a restart would throw
`JobInstanceAlreadyCompleteException`.

**Why does the cut-off use the database's clock?**
`created_at` comes from PostgreSQL's `now()`. If the cut-off came from the app's clock, a difference between
the two clocks could hide the import that was just killed, or let recovery take a live one. Docker's VM clock
can differ from the computer's. The tests use the database's time too: one test that used the computer's
clock failed once.

**Why not `spring.task.execution.shutdown.await-termination`?**
Spring closes the database pool before it destroys the task executor, so that setting waits after the pool is
gone. It would also run imports still in the queue against a closed pool. We found this by closing a real
app and reading its log, not by reading the setting's name.

**Why not `jobOperator.stop`?**
Two problems in Batch 6.1.0. It saves the execution as STOPPED with an end time at once, while the chunk is
still running, so waiting for "not running" returns at once and the pool closes under the chunk. And it
closes the running step's scope on the stopping thread, which resets our reader's count to 0, so the next
chunk saves `read.count` 0 and the restart reads the whole file again (Break it 1).

**Why one conditional update and not read-then-write?**
`update ... set status = 'STOPPING' ... where status in ('STARTING', 'STARTED')` is one statement. If we read
the execution and saved it back, an import that finished in between would be set back to STOPPING with no
end time, and every later shutdown would wait the full 30 seconds for it.

**Why does the app need its own wait if Spring's executor already waits?**
The stop request is what matters: it makes the import end at a chunk boundary. The wait makes sure of the
order. Spring's executor does wait, but only up to a setting someone can change, and it has not been told to
stop the imports. Our wait does not depend on that setting. In the default setup Break it 3 shows it is not
strictly needed.

## What's still weak

Shortcuts, written as `shortcut:` comments in the code:
- **Only one app instance may run recovery.** A second server would restart imports that are still running on the first.
- **No retry limit.** An import that crashes the app every time is restarted on every start (the Write it task).
- **A start race at shutdown.** An import that passes the `shuttingDown` check just before shutdown and starts
  after `stopRunningImports` looked is not stopped. It relies on Spring's executor wait.

Risks I accepted:
- **A microsecond race when stopping.** Between Batch reading an execution's version and writing it, our
  update can slip in. The import can then stay STOPPING: that shutdown waits 30 s, and the next start recovers
  it. No data is lost. Batch's own stop has the same exposure.
- **We write Batch's own table.** `stopRunningImports` updates `batch_job_execution` directly. If a table
  prefix were ever set, it would update nothing and say nothing.
- **The STARTING-at-shutdown path was checked from bytecode only,** not run.
- **The files are on one computer's disk.** Shared storage would be needed for a second server.
- **The 5 second `mvnw` limit** on Ctrl+C described above.
- **`prove.ps1` tests only the kill path.** The graceful path is tested only by `PayrollShutdownTest`.
- **The `order by created_at` test relies on PostgreSQL's physical row order.** Without an `order by` rows can
  come back in any order, and the test only notices when they come back in a particular one.
