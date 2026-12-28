# Proves the real app works: real database, real Kafka, real HTTP requests.
# Automated tests can pass while the app itself fails to start, so run this before every commit.
#
#   powershell -ExecutionPolicy Bypass -File scripts/prove.ps1
#
# It grows with each milestone. Now it checks startup, logins, roles, a real import, share codes and verifications through Kafka,
# that a message the app cannot process lands in the dead-letter topic without its text leaking,
# that an import cut off by a hard kill finishes after the app starts again, and that a verification
# accepted while Kafka is down survives a hard kill (it waits in the outbox) and is decided after a restart.

$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$script:failed = 0

function Test-Result($name, $expected, $actual) {
    if ("$expected" -eq "$actual") { Write-Host "PASS  $name" -ForegroundColor Green; return }
    Write-Host "FAIL  $name (expected '$expected', got '$actual')" -ForegroundColor Red
    $script:failed++
}

# Returns only the HTTP status code. Pass a username to log in as that demo user.
function Get-Status($path, $user) {
    $login = @()
    if ($user) { $login = '-u', "${user}:demo-only" }
    curl.exe -s -o NUL -w '%{http_code}' @login "http://127.0.0.1:8080$path"
}

function Assert-LastCommand($what) {
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Docker is not installed or not on PATH.' }
if (Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue) {
    throw 'Port 8080 is already in use. Stop that program first, or we would be testing the wrong app.'
}

Write-Host 'Starting PostgreSQL and Kafka...'
docker compose up -d --wait
Assert-LastCommand 'docker compose'

Write-Host 'Running all tests and building the app...'
# "clean" matters: code editors compile into the same target folder, and Maven can pick up their
# half-finished classes.
.\mvnw.cmd -q -B clean package
Assert-LastCommand 'Build'

$jar = (Get-ChildItem target/rental-proof-*.jar | Select-Object -First 1).FullName

# Starts the jar and waits until it answers /actuator/health. Returns the process.
function Start-App($logFile, $errorFile) {
    Write-Host "Starting the app (log: $logFile)..."
    $process = Start-Process java -ArgumentList '-jar', "`"$jar`"", '--spring.profiles.active=local' `
        -RedirectStandardOutput $logFile -RedirectStandardError $errorFile -NoNewWindow -PassThru
    # Set before waiting, so the caller's finally can stop it even if the wait throws.
    $script:started += $process
    $deadline = (Get-Date).AddSeconds(60)
    while ((Get-Status '/actuator/health') -ne '200') {
        if ($process.HasExited) { throw "The app stopped while starting. See $logFile." }
        if ((Get-Date) -gt $deadline) { throw "The app was not healthy after 60 seconds. See $logFile." }
        Start-Sleep -Milliseconds 500
    }
    $process
}

$script:started = @()
try {
    $app = Start-App 'target/app.log' 'target/app-error.log'

    Test-Result 'no login is rejected' 401 (Get-Status '/me')
    Test-Result 'employer can log in' 200 (Get-Status '/me' 'acme')
    Test-Result 'agent can log in' 200 (Get-Status '/me' 'agent')
    Test-Result 'agent cannot reach imports' 403 (Get-Status '/imports' 'agent')
    Test-Result 'employer cannot reach verifications' 403 (Get-Status '/verifications' 'acme')
    # MockMvc can't catch this one: if the error page is blocked, a 404 turns into a 403 (Milestone 1).
    Test-Result 'unknown import gives 404, not 403' 404 (Get-Status "/imports/$([guid]::NewGuid())" 'acme')

    # Flyway records every migration it applied in flyway_schema_history. Counting tables is not enough:
    # on a database kept from an earlier run the tables are already there, even if this jar lost a
    # migration. Flyway would not complain either: by default it ignores applied versions it has no file
    # for ("future" migrations, from a newer app). So compare the versions in the source folder, in the
    # jar, and in the database. A fresh deploy of a jar that lost a file would fail; this fails first.
    $sourceVersions = (Get-ChildItem src/main/resources/db/migration/V*__*.sql |
        ForEach-Object { [int]($_.Name -replace '^V(\d+)__.*$', '$1') } | Sort-Object) -join ','
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($jar)
    try {
        $jarVersions = ($zip.Entries | Where-Object FullName -match '^BOOT-INF/classes/db/migration/V(\d+)__.*\.sql$' |
            ForEach-Object { [int]($_.Name -replace '^V(\d+)__.*$', '$1') } | Sort-Object) -join ','
    }
    finally { $zip.Dispose() }
    $appliedVersions = docker compose exec -T postgres psql -U rentalproof -d rentalproof -tAc `
        "select string_agg(version, ',' order by version::int) from flyway_schema_history where success and version is not null"
    Test-Result 'jar has every migration file' $sourceVersions $jarVersions
    Test-Result 'database applied exactly the jar''s migrations' $jarVersions $appliedVersions

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Out-Null
    Test-Result 'Kafka answers' 0 $LASTEXITCODE

    $counts = java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 10000 data/prove.csv 100
    Test-Result 'generator makes a 10,000-row file' 'good=9900 bad=100' $counts

    $import = curl.exe -s -u acme:demo-only -F 'file=@data/prove.csv' http://127.0.0.1:8080/imports | ConvertFrom-Json
    $deadline = (Get-Date).AddSeconds(60)
    do {
        Start-Sleep -Milliseconds 300
        $progress = curl.exe -s -u acme:demo-only "http://127.0.0.1:8080/imports/$($import.id)" | ConvertFrom-Json
    } until ($progress.finishedAt -or (Get-Date) -gt $deadline)
    Test-Result 'import completes' 'COMPLETED' $progress.status
    # 100 bad rows: 80 are rejected, and 20 repeat an employee, so they count as duplicates.
    Test-Result 'import rejects 80 rows' 80 $progress.rowsRejected
    # On the first run the good rows are imported. On later runs they're all duplicates. Either way,
    # every one must be accounted for.
    Test-Result 'every other row is accounted for' 9920 ($progress.rowsImported + $progress.rowsDuplicate)
    Test-Result 'another employer cannot see the import' 404 (Get-Status "/imports/$($import.id)" 'globex')

    Set-Content -Encoding ascii data/share-code.json '{"employeeRef":"E1"}'
    $shareCode = { param($user) curl.exe -s -o NUL -w '%{http_code}' -u "${user}:demo-only" -X POST -H 'Content-Type: application/json' -d '@data/share-code.json' http://127.0.0.1:8080/share-codes }
    Test-Result 'employer can create a share code' 201 (& $shareCode 'acme')
    Test-Result 'agent cannot create a share code' 403 (& $shareCode 'agent')

    # Generated row E0000001 is always a good row, so a code for it always has data to find.
    Set-Content -Encoding ascii data/share-code-e1.json '{"employeeRef":"E0000001"}'
    curl.exe -s -o data/share-code-e1-response.json -u acme:demo-only -X POST -H 'Content-Type: application/json' -d '@data/share-code-e1.json' http://127.0.0.1:8080/share-codes
    $code = (Get-Content data/share-code-e1-response.json -Raw | ConvertFrom-Json).code
    Set-Content -Encoding ascii data/verify.json ('{"shareCode":"' + $code + '","minimumAnnualIncome":0}')
    # POST once and keep the body: a second POST would use up the code.
    $status = curl.exe -s -o data/verification.json -w '%{http_code}' -u agent:demo-only -X POST -H 'Content-Type: application/json' -d '@data/verify.json' http://127.0.0.1:8080/verifications
    Test-Result 'agent can request a verification' 202 $status
    $id = (Get-Content data/verification.json -Raw | ConvertFrom-Json).id
    $deadline = (Get-Date).AddSeconds(30)
    do {
        Start-Sleep -Milliseconds 300
        $answer = curl.exe -s -u agent:demo-only "http://127.0.0.1:8080/verifications/$id" | ConvertFrom-Json
    } until ($answer.status -eq 'DONE' -or (Get-Date) -gt $deadline)
    Test-Result 'verification says MEETS' 'MEETS' $answer.result
    Test-Result 'another agent cannot see the verification' 404 (Get-Status "/verifications/$id" 'agent2')
    Test-Result 'a share code works only once' 400 (curl.exe -s -o NUL -w '%{http_code}' -u agent:demo-only -X POST -H 'Content-Type: application/json' -d '@data/verify.json' http://127.0.0.1:8080/verifications)

    # Kafka itself, not just the app's word for it. Nothing here uses Assert-LastCommand: the console
    # consumer stops by timeout, which may print an ERROR or exit non-zero. That is expected.
    $out = docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic verification-requests
    Test-Result 'topic has 3 partitions' $true ([bool]($out | Select-String -SimpleMatch 'PartitionCount: 3'))
    $out = docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic verification-requests --from-beginning --formatter-property print.key=true --timeout-ms 10000
    $line = ($out | Select-String -SimpleMatch $id | Select-Object -First 1).Line
    Test-Result 'the message is only the id' "$id`t$id" $line
    $out = docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group rental-proof
    Test-Result 'the app reads the topic as group rental-proof' $true ([bool]($out | Select-String -SimpleMatch 'verification-requests'))

    # The dead-letter topic. Expect 3 partitions, not just that it exists: the broker creates a missing
    # topic on first use too, but with 1. Kafka keeps its topics between runs, so once the topic has 3,
    # this check cannot notice that the app stopped creating it.
    $out = docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic verification-requests.DLT
    Test-Result 'dead-letter topic has 3 partitions' $true ([bool]($out | Select-String -SimpleMatch 'PartitionCount: 3'))

    # A poison message: not a verification id. Its text could be anything, a name or an income, so it
    # must not reach the log or the dead letter's headers. VerificationKafkaTest checks this too, but
    # not on the packaged app: without these checks, a problem only the real jar has would be missed.
    # Keep it at most 36 characters: UUID.fromString's error quotes no more than that, so a longer text
    # would hide a leak. It is new on every run because old dead letters stay in the topic.
    $poison = 'poison-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
    $poison | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic verification-requests
    $deadline = (Get-Date).AddSeconds(30)
    do {
        # Stack trace headers contain newlines, so one record is many lines: split on our own separator.
        $out = docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic verification-requests.DLT --from-beginning --formatter-property print.headers=true --formatter-property 'line.separator=<<END>>' --timeout-ms 5000
        # The outer "$( )" turns "nothing found" into an empty string, so the checks FAIL instead of throwing.
        $record = "$(($out -join "`n") -split '<<END>>' | Where-Object { $_.Contains($poison) } | Select-Object -First 1)"
    } until ($record -or (Get-Date) -gt $deadline)
    Test-Result 'poison message reaches the dead-letter topic' $true ([bool]$record)
    # The "cause" header is our exception; kafka_dlt-exception-fqcn only names Spring's wrapper around it.
    Test-Result 'dead letter says why' $true ($record.Contains('kafka_dlt-exception-cause-fqcn:dev.rentalproof.verification.NotAVerificationIdException,'))
    Test-Result 'dead letter has the text only as its value' 1 ([regex]::Matches($record, $poison).Count)
    # The first check only shows we are reading the right log, so that "not found" below means something.
    Test-Result 'app log shows the rejection' $true ([bool](Get-Content target/app.log | Select-String -SimpleMatch 'is not a verification id'))
    Test-Result 'poison text is not in the app logs' 0 @(Get-Content target/app.log, target/app-error.log | Select-String -SimpleMatch $poison).Count

    # A hard kill partway through a big import. Stop-Process -Force gives the app no chance to tidy up,
    # the same as a crash or power cut.
    $psql = { param($sql) docker compose exec -T postgres psql -U rentalproof -d rentalproof -tAc $sql }
    java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 200000 data/prove-kill.csv 0 | Out-Null
    $status = curl.exe -s -o data/prove-kill.json -w '%{http_code}' -u acme:demo-only -F 'file=@data/prove-kill.csv' http://127.0.0.1:8080/imports
    Test-Result 'big import is accepted' 202 $status
    $killId = (Get-Content data/prove-kill.json -Raw | ConvertFrom-Json).id
    $deadline = (Get-Date).AddSeconds(60)
    do {
        Start-Sleep -Milliseconds 200
        $progress = curl.exe -s -u acme:demo-only "http://127.0.0.1:8080/imports/$killId" | ConvertFrom-Json
    } until ($progress.rowsRead -ge 10000 -or (Get-Date) -gt $deadline)
    Stop-Process -Id $app.Id -Force
    $app.WaitForExit()
    Test-Result 'killed mid-import' 'RUNNING true' (& $psql "select status || ' ' || (finished_at is null) from import_job where id = '$killId'")
    Test-Result 'a kill leaves Batch STARTED' 'STARTED' (& $psql "select e.status from batch_job_execution e join batch_job_execution_params p on p.job_execution_id = e.job_execution_id where p.parameter_name = 'importId' and p.parameter_value = '$killId'")

    $app = Start-App 'target/app-2.log' 'target/app-2-error.log'
    $deadline = (Get-Date).AddSeconds(120)
    do {
        Start-Sleep -Milliseconds 500
        $progress = curl.exe -s -u acme:demo-only "http://127.0.0.1:8080/imports/$killId" | ConvertFrom-Json
    } until ($progress.finishedAt -or (Get-Date) -gt $deadline)
    Test-Result 'killed import completes after restart' 'COMPLETED' $progress.status
    Test-Result 'no row counted twice' 200000 $progress.rowsRead
    Test-Result 'rows rejected' 0 $progress.rowsRejected
    Test-Result 'file deleted' False (Test-Path "data/uploads/$killId.csv")
    Test-Result 'one instance, two executions' 2 (& $psql "select count(*) from batch_job_execution_params where parameter_name = 'importId' and parameter_value = '$killId'")

    # Kafka down, then the app killed. The verification must wait in the outbox table (in PostgreSQL),
    # so the kill loses nothing, and be decided once Kafka and a new app instance are back.
    docker compose stop kafka
    Assert-LastCommand 'docker compose stop kafka'
    Set-Content -Encoding ascii data/share-code-e1-outbox.json '{"employeeRef":"E0000001"}'
    curl.exe -s -o data/share-code-e1-outbox-response.json -u acme:demo-only -X POST -H 'Content-Type: application/json' -d '@data/share-code-e1-outbox.json' http://127.0.0.1:8080/share-codes
    $outboxCode = (Get-Content data/share-code-e1-outbox-response.json -Raw | ConvertFrom-Json).code
    # E0000001 always earns at least 30000, so this verification must say MEETS.
    Set-Content -Encoding ascii data/verify-outbox.json ('{"shareCode":"' + $outboxCode + '","minimumAnnualIncome":30000}')
    $status = curl.exe -s -o data/verification-outbox.json -w '%{http_code}' -u agent:demo-only -X POST -H 'Content-Type: application/json' -d '@data/verify-outbox.json' http://127.0.0.1:8080/verifications
    Test-Result 'verification accepted while Kafka is down' 202 $status
    $queuedId = (Get-Content data/verification-outbox.json -Raw | ConvertFrom-Json).id
    $queued = curl.exe -s -u agent:demo-only "http://127.0.0.1:8080/verifications/$queuedId" | ConvertFrom-Json
    Test-Result 'queued verification is PENDING' 'PENDING' $queued.status
    Test-Result 'queued in the outbox' 1 (& $psql "select count(*) from verification_outbox where verification_id = '$queuedId'")
    Stop-Process -Id $app.Id -Force
    $app.WaitForExit()
    # Checked before Kafka returns, so the row can only be there because the kill did not lose it.
    Test-Result 'outbox row survives the kill' 1 (& $psql "select count(*) from verification_outbox where verification_id = '$queuedId'")
    docker compose up -d --wait
    Assert-LastCommand 'docker compose up'
    $app = Start-App 'target/app-3.log' 'target/app-3-error.log'
    # A hard-killed consumer stays a member of its group until session.timeout.ms (45 s by default with
    # the classic protocol) runs out, so the new instance gets its partitions only after that. After a
    # broker restart the group coordinator restarts every member's timer, so the 45 s runs from Kafka
    # coming back, not from the kill. Without a long deadline this check would fail even though nothing
    # is wrong.
    $deadline = (Get-Date).AddSeconds(120)
    do {
        Start-Sleep -Milliseconds 500
        $answer = curl.exe -s -u agent:demo-only "http://127.0.0.1:8080/verifications/$queuedId" | ConvertFrom-Json
    } until ($answer.status -eq 'DONE' -or (Get-Date) -gt $deadline)
    Test-Result 'queued verification decided after restart' 'MEETS' $answer.result
    # The listener can mark DONE a moment before the relay's delete commits, so poll briefly.
    $deadline = (Get-Date).AddSeconds(10)
    do {
        $left = & $psql "select count(*) from verification_outbox where verification_id = '$queuedId'"
        if ("$left" -eq '0') { break }
        Start-Sleep -Milliseconds 500
    } until ((Get-Date) -gt $deadline)
    Test-Result 'outbox empty after restart' 0 $left
}
finally {
    # Runs even when a check fails, so no app is left running in the background.
    foreach ($process in $script:started) {
        if (-not $process.HasExited) { Stop-Process -Id $process.Id -Force }
    }
    # If a check threw while Kafka was stopped, bring it back so the next run starts clean.
    docker compose up -d kafka
}

if ($script:failed -gt 0) { Write-Host "$($script:failed) check(s) failed." -ForegroundColor Red; exit 1 }
Write-Host 'Everything works.' -ForegroundColor Green
