# Linux only. Use a new isolated Compose project and no published host ports.
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$run = 'shipbench-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$logName = if ($env:BENCH_LOG) { $env:BENCH_LOG } else { 'tmp/realbench-group-v1.log' }
$log = Join-Path $root $logName
$compose = @('compose','-p',$run,'-f','deploy/docker-compose.yml','-f','deploy/docker-compose.test.yml','-f','deploy/docker-compose.bench.yml')
function Invoke-ShipBenchDocker {
    $ErrorActionPreference = 'Continue'
    & docker @compose @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append
    if ($LASTEXITCODE -ne 0) { throw "Compose command failed with status $LASTEXITCODE" }
}
Push-Location $root
$oldOS = $env:GOOS
$oldArch = $env:GOARCH
$oldCGO = $env:CGO_ENABLED
$started = $false
try {
    New-Item -ItemType Directory -Force -Path tmp/realbench-bin | Out-Null
    if (Test-Path -LiteralPath $log) { Move-Item -LiteralPath $log -Destination "$log.$run" }
    "Starting $run" | Tee-Object -FilePath $log
    $env:GOOS='linux'
    $env:GOARCH='amd64'
    $env:CGO_ENABLED='0'
    & go build -o ./tmp/realbench-bin/ ./cmd/state ./cmd/gateway ./cmd/worker
    if ($LASTEXITCODE -ne 0) { throw "server build failed" }
    & go build -tags realbench -o ./tmp/realbench-bin/load ./deploy/bench
    if ($LASTEXITCODE -ne 0) { throw "load client build failed" }
    Invoke-ShipBenchDocker config --services
    $started=$true
    Invoke-ShipBenchDocker up -d --wait --wait-timeout 150 redis etcd kafka mongodb mysql
    Invoke-ShipBenchDocker run --rm -T --no-deps bench
} catch {
    "$_" | Tee-Object -FilePath $log -Append
    if ($started) { Invoke-ShipBenchDocker logs --tail 6 }
    throw
} finally {
    $env:GOOS=$oldOS
    $env:GOARCH=$oldArch
    $env:CGO_ENABLED=$oldCGO
    try {
        if ($started) { Invoke-ShipBenchDocker down --volumes --timeout 10 }
    } finally { Pop-Location }
}
