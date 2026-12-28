# Milestone 6: retries and the dead-letter topic

Before, the listener logged a malformed message and dropped it. Other failures got the library default,
9 retries with no configured wait (about 0.5 s apart when measured), and were then only logged. Now a
message the app cannot process is kept in a second Kafka topic, the dead-letter topic (DLT), where you can
read it and send it again.

## How it works

```
verification-requests -> VerificationListener
  not a UUID, or no value (poison)  -> 1 attempt                   -> verification-requests.DLT
  most other failures               -> 4 attempts, 1, 2, 4 s waits -> verification-requests.DLT
  unknown or already decided id     -> logged and skipped, not dead-lettered
```

A few exception types, such as `ClassCastException`, are never retried: they go to the DLT after 1 attempt.

The retries are blocking: the consumer thread sleeps. Messages behind the failed one on its partition wait
for all the attempts, and messages on this instance's other partitions wait for each sleep and each attempt.

## Try it

In one terminal:

```powershell
docker compose up -d --wait
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

Every other command goes in a second terminal (Windows PowerShell 5.1). First send a poison message and
read the DLT:

```powershell
docker compose exec -T kafka sh -c "echo not-a-verification-id | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic verification-requests"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic verification-requests.DLT --from-beginning --formatter-property print.headers=true --formatter-property "headers.separator=`n" --timeout-ms 5000 | Select-String "cause-fqcn|consumer-group"
```

The message is typed by `echo` inside the container on purpose: never pipe an id or poison text from
PowerShell, because with a UTF-8 console it can add an invisible byte-order mark (BOM) that turns a valid id
into a poison message.

Each dead letter gives two lines: why it failed, then (after a tab) the value. Look at `cause-fqcn`, which
holds our exception; `exception-fqcn` only names Spring's wrapper. Old dead letters are listed too, grouped
by partition and not by time, so your list will be longer or in another order. The `TimeoutException`,
`Processed a total of N messages` and a KIP-848 notice are expected: the reader stops after 5 quiet seconds.
The lines for the message you just sent:

```
kafka_dlt-exception-cause-fqcn:dev.rentalproof.verification.NotAVerificationIdException
kafka_dlt-original-consumer-group:rental-proof    not-a-verification-id
```

The app's window shows:

```
2026-12-28T10:45:20.698+10:00  WARN 57056 --- [rental-proof] [ntainer#0-0-C-1] d.r.verification.VerificationListener    : Message on verification-requests is not a verification id; sending it to the dead-letter topic
```

### Outage and replay

You need payroll for `E0000001`, otherwise the answer is `NO_DATA` and not `MEETS`. Skip the first three
lines if you already imported it. Run the third line again until the status is `COMPLETED`.

```powershell
java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000 data/payroll.csv 100
curl.exe -u acme:demo-only -F "file=@data/payroll.csv" http://127.0.0.1:8080/imports
curl.exe -u acme:demo-only http://127.0.0.1:8080/imports/PUT-THE-IMPORT-ID-HERE
```

Ask for a verification, then look it up until it says `DONE`:

```powershell
Set-Content -Encoding ascii data/share-code.json '{"employeeRef":"E0000001"}'
curl.exe -u acme:demo-only -H "Content-Type: application/json" -d "@data/share-code.json" http://127.0.0.1:8080/share-codes
Set-Content -Encoding ascii data/verify.json '{"shareCode":"PUT-THE-CODE-HERE","minimumAnnualIncome":30000}'
curl.exe -u agent:demo-only -H "Content-Type: application/json" -d "@data/verify.json" http://127.0.0.1:8080/verifications
curl.exe -u agent:demo-only http://127.0.0.1:8080/verifications/PUT-THE-ID-HERE
```

Now stage a verification that is still waiting. This edit by hand is only for the demo: a running app usually
decides within a second or two, too fast for you to stop PostgreSQL first. Then stop PostgreSQL, send the id,
wait, and start it again:

```powershell
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "update verification set status = 'PENDING', result = null, decided_at = null, as_of_date = null where id = 'PUT-THE-ID-HERE'"
docker compose stop postgres
docker compose exec -T kafka sh -c "echo PUT-THE-ID-HERE | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic verification-requests"
Start-Sleep 150
docker compose up -d --wait
```

Read the DLT again, then find the stuck rows: `PENDING` with nothing left in the outbox to send. (A row
that is only waiting to be decided can show up briefly. Sending it again is harmless.)

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic verification-requests.DLT --from-beginning --formatter-property print.headers=true --formatter-property "headers.separator=`n" --timeout-ms 5000 | Select-String "cause-fqcn|consumer-group"
docker compose exec -T postgres psql -U rentalproof -d rentalproof -c "select id, created_at from verification v where status = 'PENDING' and not exists (select 1 from verification_outbox o where o.verification_id = v.id)"
```

```
kafka_dlt-exception-cause-fqcn:org.springframework.jdbc.CannotGetJdbcConnectionException
kafka_dlt-original-consumer-group:rental-proof    6f1ae516-62ce-4158-afc1-00bf7c697d29

                  id                  |          created_at           
--------------------------------------+-------------------------------
 6f1ae516-62ce-4158-afc1-00bf7c697d29 | 2026-12-28 00:45:37.364745+00
(1 row)
```

PostgreSQL is back, so send the id again (this is the replay) and look it up:

```powershell
docker compose exec -T kafka sh -c "echo PUT-THE-ID-HERE | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic verification-requests"
curl.exe -u agent:demo-only http://127.0.0.1:8080/verifications/PUT-THE-ID-HERE
```

```
{"id":"6f1ae516-62ce-4158-afc1-00bf7c697d29","status":"DONE","result":"MEETS","asOfDate":"2026-12-01"}
```

Replaying is safe because `decide` only changes `PENDING` rows. There is no replay code in the app, on
purpose.

## Read the files in this order

1. `VerificationTopic.java`: the two topics, and the error handler that decides between retry and DLT
2. `VerificationListener.java`: what counts as poison, and why the payload is not logged
3. `NotAVerificationIdException.java`: fixed text and no cause
4. `VerificationKafkaTest.java`: poison goes to the DLT once, and nothing leaks into the log or headers
5. `VerificationRetryTest.java`: a temporary failure recovers, a lasting one gets 4 attempts
6. `scripts/prove.ps1`, the dead-letter part: the same poison check against the real app

## Your turn

**Write it** (tests first): when a valid id is dead-lettered, log the id and the exception class. Never log
the text of a poison message. Hint: `RetryListener.recovered`.

**Break it.** Make one change, run the tests (they need Docker), then undo it. Unchanged code runs 12 tests
with 0 failures.

```powershell
.\mvnw.cmd test "-Dtest=VerificationKafkaTest,VerificationRetryTest"
```

1. In `VerificationTopic`, delete `handler.addNotRetryableExceptions(NotAVerificationIdException.class);`.
   3 tests fail: poison is now retried (expected 1 attempt, was 4) and two tests time out.
2. In `VerificationListener`, change `throw new NotAVerificationIdException();` to
   `throw (NotAVerificationIdException) new NotAVerificationIdException().initCause(e);`.
   1 test fails: the payload reaches the stack trace header.
3. In `VerificationTopic`, delete `handler.setResetStateOnExceptionChange(false);`.
   1 test fails: expected 4 attempts, was 5.
4. In `VerificationTopic`, change `new DefaultErrorHandler(recoverer, backOff)` to
   `new DefaultErrorHandler(recoverer)`. 1 test fails: expected 4 attempts, was 10.

## Interview questions

**Why not retry poison messages?**
The same bytes fail the same way every time. Retries only make other messages wait.

**Why blocking retries and not `@RetryableTopic`?**
`@RetryableTopic` moves a failed message to separate retry topics, so the partition carries on, but later
messages can overtake it. Blocking retries keep the order while they last and need no retry topics, but a
dead-lettered message still loses its place. The price is waiting.

**Why is the payload kept out of the log and the headers?**
It could be anything, including personal data. A log is often read by people who have no access to the topic,
so a copy there is a leak. The headers sit beside the value in the DLT, so keeping it out of them hides
nothing from someone who can read the DLT; it only avoids a second copy. So the exception has fixed text and
no cause, and the producer listener logs no key or value.

**Why `setResetStateOnExceptionChange(false)`?**
By default a different exception type can restart the retry count. A failure that keeps changing type might
then never reach the DLT.

**Who watches the DLT?**
Nobody yet. A real system alerts when a message arrives there and has someone whose job is to look.

## What's still weak

- **A dead letter that cannot be published blocks its partition.** Spring then retries it without limit. It
  takes a value just under 1 MB, and the app only sends ids.
- **A database outage of a few minutes can dead-letter valid ids that are already in Kafka.** With PostgreSQL
  unreachable each attempt takes about 30 s, so an id reaches the DLT after a little over 2 minutes (127 s
  measured). Its verification stays `PENDING` until the id is sent again.
- **No app log line names a dead-lettered valid id**, and nothing alerts on the DLT. During an outage the log
  does have Hikari WARNs and outbox relay ERRORs.
- **The DLT holds the full message.** The value is unchanged, so anyone who can read the DLT can read it.
  Only the app log and the headers are kept clean.
- **`prove.ps1` has a blind spot.** If the code later asked for 1 partition, or stopped creating the DLT, the
  script would not notice while the old 3-partition topic exists.
