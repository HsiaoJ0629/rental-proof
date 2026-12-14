# Milestone 2: the import

An employer uploads a payroll file. The app replies straight away, imports it in the background, skips
bad rows and reports what happened.

## How an import flows

```
POST /imports
  -> ImportController       is the first line right? if not, 400
  -> ImportService          save the file, add an import_job row, reply 202 with an ID
       (the request is finished; the rest runs on another thread)
  -> PayrollImportJob       repeat until the file ends:
       payrollReader        read 1,000 lines
       PayrollLineParser    each line becomes a good row or a reason
       PayrollChunkWriter   one transaction: rows + errors + counters
  -> ImportStatusListener   mark it COMPLETED or FAILED, delete the uploaded file

GET /imports/{id}           progress, only for the employer who uploaded it
```

## Try it

Start the app in one terminal:

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```

In another, make a file, upload it, then use the ID you get back:

```powershell
java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 1000000 data/payroll.csv 1000
curl.exe -u acme:demo-only -F "file=@data/payroll.csv" http://127.0.0.1:8080/imports
curl.exe -u acme:demo-only http://127.0.0.1:8080/imports/PUT-THE-ID-HERE
```

## Read the files in this order

1. `PayrollImportJob.java`: the overall shape
2. `PayrollLineParser.java`, then `PayrollLineParserTest.java`: what counts as a bad row
3. `PayrollChunkWriter.java`: the most important one, because of the transaction
4. `ImportService.java`: accepting the file and starting the work
5. `ImportStatusListener.java`, `ImportController.java`, then `V3` and `V4`
6. `PayrollImportTest.java`: proof that it works

## Measurements

1,000,000 rows (49 MB) with 1,000 bad ones, app limited to `-Xmx512m`, everything on one Windows PC
with PostgreSQL in Docker:

| Batched inserts (`reWriteBatchedInserts`) | Time | Rows per second | Peak memory of the whole process |
|---|---|---|---|
| On (2 runs) | 25 s | about 40,000 | 478 MB |
| Off (1 run) | 43 s | about 23,000 | 444 MB |

Every row was accounted for: 999,000 imported, 800 rejected, 200 duplicates. These are quick
measurements, not a proper benchmark. Milestone 4 looks closer.

## Your turn

**Write it.** The app saves why each row was rejected, but nobody can see it yet. Add
`GET /imports/{id}/errors`, which returns the line number and reason for each bad row, in line order.
Write the tests first:
1. An employer sees the errors for their own import.
2. Another employer gets a 404. Think about what stops `globex` from reading `acme`'s errors, because
   `import_error` has no `employer_id` column.

Then think about size: what happens if all 1,000,000 rows are bad? Pick a limit and say why.

**Break it.** Guess the result before each one, and undo it afterwards:
1. Remove the `on conflict` line for `payroll_record` in `PayrollChunkWriter`. Which tests fail? What
   status does the second import get?
2. Set `CHUNK_SIZE` to 10, then 10,000, and time a 100,000-row file. Which is slowest, and why?
3. Upload the million-row file and stop the app with `Ctrl+C` after a few seconds. Start it again and
   check the progress. What's wrong? Don't fix it; that's Milestone 4.

   Answer: nothing continues the import, so it stays RUNNING for ever,
   and its uploaded file stays on disk. Milestone 4 fixes this; see
   [milestone-4.md](milestone-4.md) for what Ctrl+C does now.

## Interview questions

**How do you import a very large file?**
Save the file, return a job ID, and process it in the background. Stream it line by line, check each row,
and save in chunks with one transaction per chunk. Bad rows go to an error table. A unique key makes
retries safe.

**Why chunks and not one big transaction?**
One failure would undo everything, and a very long transaction makes it harder for PostgreSQL to clean
up old rows. With chunks you lose at most one chunk and can continue from the last saved one.

**How do you know it loads the file bit by bit and not all at once?**
Test it with a memory limit. Ours imports 1,000,000 rows with the Java heap capped at 512 MB.

**Why is batching faster?**
Most of the time for single inserts goes on waiting for the database to reply. Batching sends many rows
per message. Here it cut 43 seconds to 25.

**Why is a bad row not an exception?**
Bad rows are normal in real files. An exception would undo the whole chunk. Returning a result keeps the
good rows and records the reason.

**What's still weak in your design?**
The waiting list is in memory and the files are on one computer's disk. A restart leaves imports
unfinished, and a second server couldn't see the files. Milestone 4 fixes the first; shared storage such
as S3 would fix the second.
