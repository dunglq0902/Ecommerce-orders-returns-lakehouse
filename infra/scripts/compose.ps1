param(
    [ValidateSet("prepare", "up", "bootstrap", "down", "status", "logs", "build")]
    [string]$Action = "status"
)
$ErrorActionPreference = "Stop"
$projectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
$pythonPath = Join-Path $projectRoot ".venv/Scripts/python.exe"
$bootstrapPath = Join-Path $PSScriptRoot "bootstrap.py"
$composeArgs = @("compose", "--env-file", (Join-Path $projectRoot "infra/.runtime/compose.env"),
    "-f", (Join-Path $projectRoot "infra/compose.yaml"))
function Invoke-Checked([string]$Executable, [string[]]$Arguments) {
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Executable failed with exit code $LASTEXITCODE" }
}
switch ($Action) {
    "prepare" { Invoke-Checked $pythonPath @($bootstrapPath, "prepare") }
    "up" {
        Invoke-Checked $pythonPath @($bootstrapPath, "prepare")
        Invoke-Checked "docker" ($composeArgs + @("up", "-d", "--wait", "postgres", "seaweedfs", "lakekeeper"))
        Invoke-Checked $pythonPath @($bootstrapPath, "initialize")
        Invoke-Checked "docker" ($composeArgs + @("up", "-d", "--wait", "trino"))
    }
    "bootstrap" {
        Invoke-Checked $pythonPath @($bootstrapPath, "initialize")
        Invoke-Checked "docker" ($composeArgs + @("up", "-d", "--force-recreate", "--wait", "trino"))
    }
    "down" { Invoke-Checked "docker" ($composeArgs + @("down")) }
    "status" { Invoke-Checked "docker" ($composeArgs + @("ps", "-a")) }
    "logs" { Invoke-Checked "docker" ($composeArgs + @("logs", "--tail", "100")) }
    "build" { Invoke-Checked "docker" ($composeArgs + @("--profile", "tools", "--profile", "dashboard", "build")) }
}
