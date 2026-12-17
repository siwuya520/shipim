[CmdletBinding()]
param(
    [ValidateRange(1, 8)]
    [int]$PullAttempts = 4
)

$composeArgs = @(
    'compose', '-p', 'shipim-linux-test',
    '-f', (Join-Path $PSScriptRoot 'docker-compose.yml'),
    '-f', (Join-Path $PSScriptRoot 'docker-compose.test.yml'),
    '--profile', 'test'
)

$PSNativeCommandUseErrorActionPreference = $false

& docker version --format '{{.Server.Version}}'
if ($LASTEXITCODE -ne 0) {
    Write-Error 'Cannot reach Docker Engine from this PowerShell session.'
    exit 1
}

foreach ($service in @('etcd', 'redis', 'kafka', 'mongodb', 'mysql', 'linux-tests')) {
    for ($attempt = 1; $attempt -le $PullAttempts; $attempt++) {
        Write-Host "Preparing $service image (attempt $attempt/$PullAttempts)"
        & docker @composeArgs pull --policy missing $service
        if ($LASTEXITCODE -eq 0) {
            break
        }
        if ($attempt -eq $PullAttempts) {
            Write-Error "Image pull failed for $service. Check the Docker Desktop proxy and registry/CDN connectivity."
            exit 1
        }
        Start-Sleep -Seconds (2 * $attempt)
    }
}

& docker @composeArgs run --rm --pull never linux-tests
exit $LASTEXITCODE
