# Proves the real app works: real database, real Kafka, real HTTP requests.
# Automated tests can pass while the app itself fails to start, so run this before every commit.
#
#   powershell -ExecutionPolicy Bypass -File scripts/prove.ps1
#
# It grows with each milestone. Now it checks startup, logins, roles and the file generator.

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
.\mvnw.cmd -q -B package
Assert-LastCommand 'Build'

Write-Host 'Starting the app (log: target/app.log)...'
$jar = (Get-ChildItem target/rental-proof-*.jar | Select-Object -First 1).FullName
$app = Start-Process java -ArgumentList '-jar', "`"$jar`"", '--spring.profiles.active=local' `
    -RedirectStandardOutput target/app.log -RedirectStandardError target/app-error.log -NoNewWindow -PassThru
try {
    $deadline = (Get-Date).AddSeconds(60)
    while ((Get-Status '/actuator/health') -ne '200') {
        if ($app.HasExited) { throw 'The app stopped while starting. See target/app.log.' }
        if ((Get-Date) -gt $deadline) { throw 'The app was not healthy after 60 seconds. See target/app.log.' }
        Start-Sleep -Milliseconds 500
    }

    Test-Result 'no login is rejected' 401 (Get-Status '/me')
    Test-Result 'employer can log in' 200 (Get-Status '/me' 'acme')
    Test-Result 'agent can log in' 200 (Get-Status '/me' 'agent')
    Test-Result 'agent cannot reach imports' 403 (Get-Status '/imports' 'agent')
    Test-Result 'employer cannot reach verifications' 403 (Get-Status '/verifications' 'acme')

    $tables = docker compose exec -T postgres psql -U rentalproof -d rentalproof -tAc `
        "select count(*) from pg_tables where tablename in ('employer','app_user','import_job','payroll_record','import_error')"
    Test-Result 'all five tables exist' 5 $tables

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | Out-Null
    Test-Result 'Kafka answers' 0 $LASTEXITCODE

    $counts = java src/test/java/dev/rentalproof/payroll/PayrollFileGenerator.java 10000 data/prove.csv 100
    Test-Result 'generator makes a 10,000-row file' 'good=9900 bad=100' $counts
}
finally {
    # Runs even when a check fails, so the app isn't left running in the background.
    if (-not $app.HasExited) { Stop-Process -Id $app.Id -Force }
}

if ($script:failed -gt 0) { Write-Host "$($script:failed) check(s) failed." -ForegroundColor Red; exit 1 }
Write-Host 'Everything works.' -ForegroundColor Green
