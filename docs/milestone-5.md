# Milestone 5: the outbox

A verification used to be saved, and then the app sent its id to Kafka. If the app died between the two, or
Kafka was down, the verification stayed PENDING for ever (and a failed send gave the agent a 503 after the
share code was already used up). Now the request saves the verification and a note "send this id" in the
same database transaction, and a separate job sends the notes to Kafka. The agent gets 202 even while Kafka
is down, and the decision comes when Kafka is back.

## How it works

```
POST /verifications
  -> VerificationService.request    ONE transaction:
                                      use up the share code
                                      insert the verification (PENDING)
                                      insert a verification_outbox row (same id)
                                    commit, reply 202. Kafka is not touched here.

OutboxRelay.relay (a @Scheduled job, runs again 500 ms after the last round ended)
  -> ONE transaction per round:
       select verification_id from verification_outbox
         order by created_at limit 100 for update skip locked
       for each id: send it to the topic verification-requests, wait for Kafka's acknowledgement
       first failure: stop the round, log a warning, keep the rest for the next round
       delete the rows that were acknowledged
     commit (the locks end here)

Kafka topic verification-requests
  -> VerificationListener          decide(id): update ... where status = 'PENDING'
       row becomes DONE            a second delivery of the same id changes nothing

GET /verifications/{id}            PENDING while the message is waiting, DONE with the result after
```

Two things make this safe. A crash before the commit leaves neither row, and a crash after it leaves both,
so the message cannot be lost. A crash after Kafka acknowledged but before the delete commits sends the
message again, which is harmless because `decide` only changes PENDING rows (at-least-once, with an
idempotent consumer).

## Try it

Warning: `docker compose down -v` deletes all local data. Only made-up data is in there.

Needs payroll for `E0000001`, otherwise the answer is `NO_DATA` and not `MEETS`. If you keep your data (leave out `docker compose down -v`) and already did Milestone 3's import, you can skip
the import lines.

In one terminal:

```powershell
docker compose down -v
docker compose up -d --wait
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

In another (Windows PowerShell 5.1: `curl` there is an alias for `Invoke-WebRequest`, so every line says
`curl.exe`, and the JSON goes through a file because 5.1 strips its double quotes):

```powershell
java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000 data/payroll.csv 100
curl.exe -u acme:demo-only -F "file=@data/payroll.csv" http://127.0.0.1:8080/imports
curl.exe -u acme:demo-only http://127.0.0.1:8080/imports/PUT-THE-IMPORT-ID-HERE
```

Run the last line again until the status is `COMPLETED`. Now stop Kafka and ask for a verification:

```powershell
docker compose stop kafka
Set-Content -Encoding ascii data/share-code.json '{"employeeRef":"E0000001"}'
curl.exe -u acme:demo-only -H "Content-Type: application/json" -d "@data/share-code.json" http://127.0.0.1:8080/share-codes
Set-Content -Encoding ascii data/verify.json '{"shareCode":"PUT-THE-CODE-HERE","minimumAnnualIncome":30000}'
curl.exe -s -w "\n%{http_code}\n" -u agent:demo-only -H "Content-Type: application/json" -d "@data/verify.json" http://127.0.0.1:8080/verifications
```

You get an id and then `202`. The old code answered 503 here. Look at the outbox, then ask for the answer:

```powershell
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "select v.status, (select count(*) from verification_outbox o where o.verification_id = v.id) as outbox_rows from verification v where v.id = 'PUT-THE-ID-HERE'"
curl.exe -u agent:demo-only http://127.0.0.1:8080/verifications/PUT-THE-ID-HERE
```

The verification is `PENDING` and has 1 outbox row. Now kill the app process itself, as in Milestone 4. This
finds whichever process listens on port 8080 and gives it no chance to tidy up, like a crash:

```powershell
Stop-Process -Id (Get-NetTCPConnection -LocalPort 8080 -State Listen).OwningProcess -Force
Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue
```

The second line should print nothing. Run the `psql` line again: the outbox row is still there, because it
was committed with the verification. Bring Kafka back and start the app again in the first terminal:

```powershell
docker compose up -d --wait
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

Run the last `curl.exe` line (the GET) every few seconds. It should end as `"status":"DONE","result":"MEETS"`.
Three warnings:
- **DONE takes up to about a minute after the restart.** A killed consumer stays a member of its Kafka group
  until `session.timeout.ms` runs out, so the new app gets its partitions only after that.
- **WARN lines appear while Kafka is down.** The Kafka clients complain about the missing broker. That is
  expected here.
- **Do not use `docker compose down` to stop Kafka.** Kafka has no volume, so its messages are gone after
  `down`. `docker compose stop kafka` keeps them.

What I saw, in Windows PowerShell 5.1 (transcript: the file `s4-tryit.txt` in the session scratchpad, driven
by a script that ran these lines in this order and filled in the ids; after the kill it ran an outbox-only psql
query rather than the same psql line again, with the same result). While Kafka was stopped:

```
{"id":"afb56b40-3349-4cff-984a-035319c5316e"}
202
 status  | outbox_rows
---------+-------------
 PENDING |           1
```

After the kill the outbox still had 1 row. After Kafka and the app came back, polling every 5 seconds:

```
12:13:50  {"id":"afb56b40-3349-4cff-984a-035319c5316e","status":"PENDING","result":null,"asOfDate":null}
12:13:55  {"id":"afb56b40-3349-4cff-984a-035319c5316e","status":"DONE","result":"MEETS","asOfDate":"2026-12-01"}
```

The outbox row was gone afterwards (`outbox_rows` 0). In `s4-app-2.log` the app logged `Started` at
12:13:23.873 and `partitions assigned` at 12:13:53.022: the wait for the old consumer to time out.

## Read the files in this order

1. `V7__verification_outbox.sql`: the table, its primary key (one row per verification) and `on delete cascade`
2. `VerificationService.java`, method `request`: the outbox insert in the same transaction as the verification
3. `OutboxRelay.java`: the round, the lock clause, the order of "send, wait, delete", the long comment on the transaction
4. The `kafka: producer:` part of `application.yaml`: why the producer must give up before the relay does
5. `VerificationListener.java`: why a second delivery is harmless
6. `OutboxRelayTest.java`: the lock tests (a skipped row, a row that stays locked during the send)
7. `VerificationKafkaTest.java`, `VerificationPublishFailureTest.java`: a verification committed but never sent is still decided, and a request is kept while Kafka is down
8. `OutboxShutdownTest.java`: closing the app while a round is stuck in `send()`, and while a round is stuck waiting on a table lock in PostgreSQL
9. `scripts/prove.ps1`, the part that stops Kafka: the same story as "Try it", with a hard kill

## Your turn

**Write it.** Nothing tells you the relay is stuck. Add the age of the oldest outbox row (in seconds, or none
when the table is empty) to `GET /actuator/health` or a log line every minute. Write the
tests first:
1. With Kafka down and one unsent outbox row, the age is greater than zero and grows.
2. With an empty outbox there is no age.

Hint: `created_at` comes from PostgreSQL's clock, so ask PostgreSQL for "now" (see Milestone 4) and don't
compare it with `Instant.now()`.

**Break it.** Do these in a copy of the project (`git worktree add ../rental-proof-break HEAD`) so your own
files stay clean. Guess the result before each one, and undo it afterwards (`git checkout -- .` in the copy).
On Windows, `cd` out of the copy and stop anything started from it before `git worktree remove --force
../rental-proof-break`. Run the tests with `.\mvnw.cmd test "-Dtest=OutboxRelayTest"` for the first three and
`.\mvnw.cmd test "-Dtest=OutboxRelayTest,OutboxShutdownTest,VerificationKafkaTest,VerificationTest,VerificationPublishFailureTest"`
for the rest.

1. In `OutboxRelay.relay`, change `for update skip locked` to `for update`. Result (`crit/m1.txt` in the
   scratchpad): `aRowLockedByAnotherInstanceIsSkippedNotWaitedFor` fails with "execution timed out after
   15000 ms", the other test passes. Without `skip locked` the second instance waits at the select for the
   first one to finish instead of taking other rows.
2. Delete the whole line `for update skip locked`. Result (`crit/m2.txt`): both tests in `OutboxRelayTest`
   fail. Do the whole clause: removing only `skip locked` and leaving `for update` is mutation 1, and
   removing only `for update` leaves `skip locked` on its own, which is a syntax error and fails for the
   wrong reason.
3. Run the round without its transaction: replace `transaction.executeWithoutResult(status -> {` with
   `((java.util.function.Consumer<Object>) status -> {` and the closing `});` of that call with
   `}).accept(null);`. Result (`crit/m3.txt`): `theRowStaysLockedWhileTheMessageIsBeingSent` fails. Without
   a transaction every statement commits on its own, so the lock from the select is gone before the send.
4. Delete the selected rows whether or not the send worked: in `relay`, change `if (!acked.isEmpty()) {` to
   `if (!ids.isEmpty()) {` and `.param("ids", acked)` to `.param("ids", ids)`. Result
   (`s4-break-1.txt`): 20 tests run, 2 fail. `OutboxShutdownTest.closingTheApplicationWaitsForARoundStuckInSend`
   fails at its row count (the row it expects to survive is gone), and
   `VerificationPublishFailureTest.aRequestIsKeptWhileKafkaIsDown` times out. A message that was never
   acknowledged is lost.
5. Remove the outbox insert: delete the line
   `db.sql("insert into verification_outbox (verification_id) values (?)").param(id).update();` in
   `VerificationService.request`. Result (`s4-break-2.txt`): 20 tests run, 8 fail, all with a timeout waiting
   for DONE or for the outbox row (`VerificationTest`: 3, `VerificationKafkaTest`: 4,
   `VerificationPublishFailureTest.aRequestIsKeptWhileKafkaIsDown`). Nothing is ever sent.
6. Move the outbox insert outside the verification's transaction. In `request`, change
   `return transaction.execute(status -> {` to `UUID newId = transaction.execute(status -> {`, delete the
   outbox insert line inside it, and after the closing `});` add
   `db.sql("insert into verification_outbox (verification_id) values (?)").param(newId).update();`
   and `return newId;`. Result (`s4-break-3.txt`): 20 tests run, 0 fail. I then ran the whole suite on this
   change (`s4-break-3-full.txt`): `./mvnw test` ran 80 tests and all passed. This mutation survived
   Milestone 5: it is the bug the outbox exists to prevent (the verification commits, the app dies before
   the outbox insert, and the verification is PENDING for ever) and no test noticed. A follow-up added
   `VerificationPublishFailureTest.aFailedOutboxInsertLeavesNoVerificationAndKeepsTheCode`, which makes the
   outbox insert fail with a PostgreSQL trigger. With this change it now fails with `expected: 0L`: a
   verification row was left behind.
7. Remove `@Scheduled` and its `initialDelayString` line from `relay`. Result (`s4-break-4.txt`): 20 tests
   run, 10 fail (1 failure and 9 errors). Without the schedule nothing ever runs the relay.

## Interview questions

**Why not send to Kafka after the commit, as before?**
The database and Kafka cannot commit together (the dual-write problem). After the commit the app can die
before the send, and then nothing knows the message is missing: the row stays PENDING for ever. The outbox
turns the second write into a database row that commits with the first, so the "to do" survives the crash.

**At-least-once or exactly-once?**
At-least-once. The relay deletes a row only after Kafka acknowledged it, and a crash between the
acknowledgement and the commit of the delete sends the message again. Exactly-once would need the consumer
and the database to commit together as well. We don't need it, because `decide` changes only PENDING rows,
so a second delivery changes nothing. At-least-once plus an idempotent consumer gives the same visible result.

**`FOR UPDATE SKIP LOCKED`, plain `FOR UPDATE`, or no lock?**
No lock: two instances select the same rows and both send them. Plain `FOR UPDATE`: the second instance
waits at the select until the first finishes, so they take turns and one idles while the other is stuck on
a slow broker. `SKIP LOCKED`: the second instance skips what the first has locked and takes other rows, or
none, and nobody waits. Break it 1 to 3 show each part failing.

**Why delete only after the acknowledgement?**
Deleting first would lose the message if the send then failed. Deleting after means the worst case is a
duplicate, never a loss.

**Why did the answer change from 503 to 202?**
The send is no longer part of the request, so a down broker cannot fail it. Before, the app sent after the
commit and gave 503 when the send failed, but the share code was already used up and the row stayed PENDING.
The new `prove.ps1` check, run against the old code from main, fails: `verification accepted while Kafka is down
(expected '202', got '503')` (`run3-mutation-b.txt` in the scratchpad). That is a contract change for any
client that retried on 503, and it is what lets the agent's request succeed while Kafka is down.

## What's still weak

- **A round holds a database connection while it talks to Kafka.** On a dead broker one failed send costs up
  to `max.block.ms` 5000 plus `delivery.timeout.ms` 8000 (`application.yaml` lines 49 and 54), and the round
  stops at the first failure. A broker that is slow but answering can make a round longer: up to 100 rows
  (`OutboxRelay.java` line 68), each waiting up to `SEND_WAIT` (line 25).
- **Ordering is only by `created_at`.** Several instances, retries and partitions can still deliver ids out
  of order. That is fine for `decide`, but it is not an ordered queue.
- **No outbox-age metric.** Nothing tells you that the relay is stuck (the Write it task above).
- **Log noise while Kafka is down.** `s4-app-1.log` has 17 WARN lines from the Kafka clients in the short
  time Kafka was stopped.
- **After a hard kill, decisions wait for the old consumer to time out.** In `run1-app-3.log` the app
  logged `Started` at 10:03:22.662 and `partitions assigned` at 10:03:59.317. `prove.ps1` explains why (a
  killed consumer stays in its group until `session.timeout.ms`, 45 s by default) and waits for it.
- **The eight-table check couldn't catch a missing migration on a reused volume.** `prove.ps1` counted the
  tables, and they are already there on a volume that was created by older code. Flyway doesn't object
  either: a jar without `V7` still starts and only logs a warning that the schema is newer. A later change
  replaced the count with a comparison of migration versions in the source folder, the jar and
  `flyway_schema_history`. A jar with `V7` taken out now fails both checks.
- **The first shutdown test pins the combined effect of two waits.** `closingTheApplicationWaitsForARoundStuckInSend`
  passes because the scheduler waits for the round and `KafkaProducer.close` also waits for the stuck send.
  Shortening the shutdown-phase timeout to 1 second still passed. A later test,
  `closingTheApplicationWaitsForARoundStuckInTheDatabase`, holds the round on a table lock before it reaches
  Kafka, so only the scheduler's wait can hold `close()`. With the timeout at 1 second it fails.
