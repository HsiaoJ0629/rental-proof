# Milestone 3: proving income

> This describes the code as of the PR #2 merge commit (`dc4624d`). Milestone 5 replaced the
> send-after-commit and the 503 with a transactional outbox: see [milestone-5.md](milestone-5.md).
> Milestone 6 added retries with growing waits and a dead-letter topic: see [milestone-6.md](milestone-6.md).

An employer gives a renter a one-time code. The renter gives it to an agent. The agent sends the code and a
minimum income and gets back only MEETS, DOES_NOT_MEET or NO_DATA, never the income itself. The decision
happens in the background through Kafka.

## How a verification flows

```
POST /share-codes
  -> ShareCodeController    employer only
  -> ShareCodeService       make a random code, store only its hash, reply 201 with the code

POST /verifications
  -> VerificationController is the code there, is the income a sane number? if not, 400
  -> VerificationService    one transaction: use up the code + add a PENDING row
                            after the commit, send the id to the topic verification-requests, reply 202
                            (if the send fails: 503)
  -> VerificationListener   gets the id from Kafka and calls decide
       decide               newest payroll row, compared in SQL, row becomes DONE

GET /verifications/{id}     status and result, only for the agent who asked
```

## Try it

Warning: `docker compose down -v` deletes all local data: imports, payroll, share codes, verifications
and Kafka messages. That is why this walkthrough starts with it. Only made-up data is in there.

In one terminal:

```powershell
docker compose down -v
docker compose up -d --wait
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

In another, import some payroll, then use the code and the IDs you get back. Windows PowerShell 5.1 strips
the double quotes inside JSON when it calls `curl.exe`, so the JSON goes through a file (`-d "@data/x.json"`).

```powershell
java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000 data/payroll.csv 100
curl.exe -u acme:demo-only -F "file=@data/payroll.csv" http://127.0.0.1:8080/imports
curl.exe -u acme:demo-only http://127.0.0.1:8080/imports/PUT-THE-IMPORT-ID-HERE
```

Run the last line again until the status is `COMPLETED`. Then:

```powershell
Set-Content -Encoding ascii data/share-code.json '{"employeeRef":"E0000001"}'
curl.exe -u acme:demo-only -H "Content-Type: application/json" -d "@data/share-code.json" http://127.0.0.1:8080/share-codes
Set-Content -Encoding ascii data/verify.json '{"shareCode":"PUT-THE-CODE-HERE","minimumAnnualIncome":30000}'
curl.exe -u agent:demo-only -H "Content-Type: application/json" -d "@data/verify.json" http://127.0.0.1:8080/verifications
curl.exe -u agent:demo-only http://127.0.0.1:8080/verifications/PUT-THE-ID-HERE
```

The last one should say `"status":"DONE","result":"MEETS"`. Employee `E0000001` is always a good row, and
every good row earns at least 30,000. Now try three things that must not work:

```powershell
curl.exe -u agent:demo-only -H "Content-Type: application/json" -d "@data/verify.json" http://127.0.0.1:8080/verifications
curl.exe -s -o NUL -w "%{http_code}\n" -u agent2:demo-only http://127.0.0.1:8080/verifications/PUT-THE-ID-HERE
```

The first is the same request again: the code is used up, so you get 400. The second is another agent
asking about your verification: 404. Last, look at what went through Kafka:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic verification-requests --from-beginning --formatter-property print.key=true --timeout-ms 10000
```

You see the ID twice on one line (key, then value) and nothing private. A rebalance notice first and a
timeout error at the end are normal.

## Read the files in this order

1. `V5__share_code.sql`, `V6__verification.sql`: the two tables, and what the unique keys protect
2. `ShareCodeService.java`: hashing, and the one-statement redeem that makes a code work only once
3. `VerificationService.java`: the most important one. See the order (commit, then send) and the `shortcut:` comment
4. `VerificationTopic.java`, `VerificationListener.java`, and the `kafka:` part of `application.yaml`: the Kafka side
5. `ShareCodeController.java`, `VerificationController.java`: who may call what, and the checks on input
6. `ShareCodeTest.java`, `VerificationTest.java`, `VerificationKafkaTest.java`, `VerificationPublishFailureTest.java`: proof that it works

## Your turn

**Write it.** A 503 leaves a verification PENDING for ever. Add a scheduled job that sends again the ID of
every verification that has been PENDING for more than a minute. Write the tests first:
1. A row left PENDING by a failed send becomes DONE.
2. A row that is already DONE isn't changed.

Hint: why is it safe to send the same ID twice? Then think: what does this share with a transactional
outbox, and what is still missing?

**Break it.** Do these in a copy of the project (`git worktree add ../rental-proof-break dc4624d`) so your own
files stay clean. Guess the result before each one, and undo it afterwards (`git checkout -- .` in the copy).
`cd` into the copy, then run the tests each time with
`.\mvnw.cmd -q test "-Dtest=VerificationTest,VerificationKafkaTest,VerificationPublishFailureTest"`.
1. In `VerificationService.decide`, remove `and v.status = 'PENDING'`. Which test fails? What would a
   repeated message do to an answer?

   Result: only `aRepeatedMessageDoesNotChangeTheAnswer` fails (it waits for the "skipped" log line, which
   never comes). The other 15 pass. Without the guard a repeated message decides the row again, so an answer
   that was already given could change if newer payroll arrived in between.
2. In `application.yaml`, remove the `auto-offset-reset: earliest` line together with the two comment lines
   above it. Run the tests. Then stop your own app (port 8080), start the app from the copy
   (`.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"`) and do one round trip from Try it. Run
   the `Set-Content` and `curl.exe` lines from the repo root, because `data/` is gitignored and the copy has
   none. What happens to the first verification after start-up?

   Result: `theMessageIsJustTheId` fails (timeout) both times we ran it, because its test reader is a
   brand-new group. The app still gave DONE and MEETS within 30 seconds, because the group `rental-proof`
   already had a saved position. The case that breaks: messages sent before a brand-new group first joins
   are skipped (the default is `latest`), and those verifications stay PENDING. When you are done, stop the copy's app and start your own again.
3. Publish before the commit. In `VerificationService.request`, inside the lambda's existing `try`, change
   `return db.sql(...)...single();` to `UUID newId = db.sql(...)...single();`. Add the
   `try { kafka.send(VerificationTopic.NAME, newId.toString(), newId.toString()).get(10, TimeUnit.SECONDS); } catch ...`
   block with both catches (the same two as in the old send block), then `return newId;`. Delete the old send
   block after `execute`. Run the tests.

   Result: 15 pass, and only `aFailedPublishGives503` fails. It fails because it expects a PENDING row and
   there is none: the failed send now rolls the transaction back. So the one test that notices notices the
   rollback, not the order. This is the gap: no test catches the race when the send succeeds.

   Now add `Thread.sleep(1000);` inside that same `try`, straight after `.get(...)`, and run again.
   Result: 7 tests fail, `aFailedPublishGives503` and six that wait for a DONE answer (three in
   `VerificationKafkaTest`, three in `VerificationTest`). Look in the output for
   `Verification <id> skipped: unknown or already decided`. The listener got the message before the commit
   and skipped it. Kafka does not send it again, so the row stays PENDING for ever (see "Why send after the
   commit").

   When you are done, stop the copy's app, `cd` back to your own project, then run `git worktree remove --force ../rental-proof-break`.

## Interview questions

**How does the agent check income without seeing it?**
The agent sends a minimum. The database compares it with the newest payroll row and stores only MEETS,
DOES_NOT_MEET or NO_DATA. For the check, the income is never read into Java and never leaves PostgreSQL.

**Why a one-time code, and why store only its hash and not bcrypt?**
A code that works once and expires after 7 days limits the harm if it leaks. We store only its SHA-256
hash, so a copy of the database holds no usable codes. bcrypt is slow on purpose to protect weak,
human-chosen passwords. Our code is 16 random bytes, which can't be guessed, so a fast hash is enough
and we can look it up by its hash.

**How do you stop one code being used twice at the same moment?**
One statement does it: `update ... set used_at = now() where code_hash = ? and used_at is null ... returning id`.
Under READ COMMITTED the first request locks the row. The second waits, sees `used_at` is set, matches no
row and gets 400. Reading first and updating second would let both pass.

**What does at-least-once delivery mean, and how does this app cope?**
Kafka may deliver a message more than once, for example if the app crashes after deciding but before it
saves its position. The `status = 'PENDING'` guard makes the decision idempotent: the second time changes
nothing.

**Why does the message hold only an id?**
Kafka keeps messages on disk for days and anyone who can read the topic can read them. An id tells them
nothing. The listener reads the rest from PostgreSQL.

**Why send after the commit and not before?**
If the listener gets the id before the commit, it finds no row, skips the message and the row stays PENDING
for ever. After the commit the row is always there when the message arrives.

**What is the dual-write problem?**
We write to two systems, PostgreSQL and Kafka, and they can't share one transaction. One can succeed while
the other fails. A transactional outbox fixes it: write the message to a table in the same transaction,
and let a separate job send it to Kafka.

**Why use Kafka here at all?**
Honestly, today a background thread would do. Kafka lets the decision run in another program, keeps the
message if the app restarts once it is sent, and lets several instances share the work.

**What's still weak in your design?**
- If the send fails, the agent gets 503, the code is already used up and the row stays PENDING for ever.
  The renter must ask the employer for a new code. An outbox would fix it.
- No test catches the race when the send succeeds. Only the order of the code and its comment keep the
  send after the commit. Break it 3 shows why.
- One broker with one replica: losing it loses messages.
- If `decide` throws (for example the database is down), Spring Kafka retries about 10 times and then skips
  the message. The row stays PENDING. There is no dead-letter topic yet.
