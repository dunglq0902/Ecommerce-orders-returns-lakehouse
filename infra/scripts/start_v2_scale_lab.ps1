param(
    [Parameter(Mandatory = $true)] [string] $Source,
    [Parameter(Mandatory = $true)] [string] $Python,
    [ValidateSet('development', 'pilot', 'standard')] [string] $Profile = 'standard',
    [ValidatePattern('^v2_r7_[a-z0-9][a-z0-9_]*$')] [string] $Scope = 'v2_r7_standard',
    [ValidateSet('snapshot', 'cdc', 'verify')] [string] $Through = 'verify',
    [string] $AfterLoadStatus,
    [int] $AfterLoadPid = 0
)

$ErrorActionPreference = 'Stop'
$checkout = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
$spool = (Resolve-Path -LiteralPath $Source).Path
$pythonExe = (Resolve-Path -LiteralPath $Python).Path
$project = 'shoplake-r7-standard'

function Invoke-Checked([string] $Command, [string[]] $Arguments) {
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command failed (exit $LASTEXITCODE)" }
}

if (($AfterLoadPid -gt 0) -xor [bool] $AfterLoadStatus) {
    throw 'Provide both the load dispatcher PID and its status path, or omit both.'
}

if ($AfterLoadPid -gt 0) {
    Write-Output 'Waiting for the timed load dispatcher to exit.'
    Wait-Process -Id $AfterLoadPid -ErrorAction SilentlyContinue
    if (-not (Test-Path -LiteralPath $AfterLoadStatus -PathType Leaf)) {
        throw 'The timed load dispatcher exited without a terminal status log.'
    }
    $completed = @(Get-Content -LiteralPath $AfterLoadStatus | Where-Object { $_.Trim() } | ForEach-Object { $_ | ConvertFrom-Json })
    if (-not ($completed | Where-Object mode -eq 'peak')) {
        throw 'The timed load dispatcher exited before the peak mode recorded its status.'
    }
}

$running = @(Invoke-Checked 'docker' @('ps', '--format', '{{.Names}}', '--filter', 'name=shoplake-load-'))
if ($running) { throw 'Timed load containers are still running. The Standard stack was not started.' }
$active = @(Invoke-Checked 'docker' @('ps', '--filter', "label=com.docker.compose.project=$project", '--format', '{{.Names}}'))
if ($active | Where-Object { $_ -like "$project-runner-*" -or $_ -like "$project-v2-worker-*" }) {
    throw 'An earlier Standard runner is still active in the isolated project.'
}

Push-Location -LiteralPath $checkout
try {
    $revision = (Invoke-Checked 'git' @('rev-parse', '--short=12', 'HEAD')).Trim()
    $compose = @('compose', '-p', $project, '--env-file', 'infra/.runtime/compose.env',
        '-f', 'infra/compose.yaml', '-f', 'infra/compose.standard.yaml')
    $env:SHOPLAKE_R7_WORKER_IMAGE = "shoplake-v2-worker:r7-standard-$revision"
    Invoke-Checked $pythonExe @('infra/scripts/bootstrap.py', 'prepare')
    Invoke-Checked 'docker' ($compose + @('config', '--quiet'))
    Invoke-Checked 'docker' ($compose + @('up', '-d', '--wait', 'postgres', 'seaweedfs', 'lakekeeper'))
    Invoke-Checked $pythonExe @('infra/scripts/bootstrap.py', 'initialize',
        '--catalog-url', 'http://127.0.0.1:18181', '--s3-url', 'http://127.0.0.1:18333')
    Invoke-Checked 'docker' ($compose + @('up', '-d', '--wait', 'trino'))
    Invoke-Checked 'docker' ($compose + @('build', 'v2-worker'))

    $runner = "$project-runner-$([guid]::NewGuid().ToString('N').Substring(0, 12))"
    $argsForRunner = @('run', '--detach', '--no-deps', '--name', $runner,
        '-e', "SCHEMA_PREFIX=$Scope", '-e', 'PYTHONPATH=/acceptance/src:/acceptance',
        '-v', "${checkout}:/acceptance:ro", '-v', "${spool}:/source:ro", '--entrypoint', 'python',
        'v2-worker', '-m', 'benchmarks.v2_scale_acceptance', '--source', '/source',
        '--scratch', '/app/data', '--profile', $Profile, '--through', $Through,
        '--landing-prefix', "s3://raw/v2/r7/$Profile/")
    $containerId = (Invoke-Checked 'docker' ($compose + $argsForRunner)).Trim()
    $imageId = (Invoke-Checked 'docker' @('image', 'inspect', '--format', '{{.Id}}', $env:SHOPLAKE_R7_WORKER_IMAGE)).Trim()
    Write-Output ([ordered] @{
        runner = $runner; id = $containerId; profile = $Profile; scope = $Scope; through = $Through
        revision = $revision; image = $env:SHOPLAKE_R7_WORKER_IMAGE; image_id = $imageId
    } | ConvertTo-Json -Compress)
} finally {
    Pop-Location
}
