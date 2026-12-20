#Requires -Version 7.3
<#
Run install after platform bootstrap and image import. Run bootstrap with
only the H0 snapshot landed. Run incremental after landing the CDC files.
The demo uses the scheduled DAG and pauses it again after a single run.
#>
param(
    [Parameter(Mandatory, Position=0)]
    [ValidateSet("install", "bootstrap", "incremental")]
    [string]$Action,
    [switch]$Rehearsal,
    [string]$SnapshotId = "H0",
    [ValidateRange(0, [long]::MaxValue)][long]$HighWatermark = 0,
    [ValidateRange(1, [long]::MaxValue)][long]$SnapshotRows = 23
)
$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $true
$PSNativeCommandArgumentPassing = "Standard"
$cluster = if ($Rehearsal) { "shoplake-rehearsal" } else { "shoplake-demo" }
$context = "k3d-$cluster"
$KubeConfig = Join-Path $PSScriptRoot "../.runtime/$cluster/kubeconfig.yaml"
$infra = Split-Path $PSScriptRoot -Parent
$kubeArgs = @("--kubeconfig", $KubeConfig, "--context", $context, "-n", "shoplake")
# Docker Desktop can briefly time out during image imports. Retry only reads.
function Read-DemoCluster {
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            $result = kubectl @kubeArgs @args
            return $result
        } catch {
            if ($attempt -eq 3) { throw }
            Start-Sleep -Seconds 3
        }
    }
}

$node = Read-DemoCluster get nodes -o 'jsonpath={.items[*].metadata.name}'
if ($node -ne "$context-server-0") { throw "Expected the single-node $context cluster." }

function Invoke-AirflowCli {
    kubectl @kubeArgs exec statefulset/airflow-scheduler -c scheduler -- airflow @args
}

function Read-AirflowMetadata([string]$Query) {
    Read-DemoCluster exec deployment/postgres '--' psql -X -U shoplake_airflow -d airflow2 -At -v ON_ERROR_STOP=1 -c $Query
}

if ($Action -eq "install") {
    $archive = Join-Path $infra ".runtime/airflow-1.22.0.tgz"
    $chartArgs = @($archive)
    if (-not (Test-Path -LiteralPath $archive)) {
        $chartArgs = @("airflow", "--repo", "https://airflow.apache.org")
    }
    helm upgrade --install airflow @chartArgs --version 1.22.0 `
        --kubeconfig $KubeConfig --kube-context $context -n shoplake `
        -f (Join-Path $infra "airflow/values.yaml") -f (Join-Path $infra "airflow/values-demo.yaml") `
        --set-string "nodeSelector.kubernetes\.io/hostname=$node" --wait --timeout 10m --hide-notes
    Invoke-AirflowCli pools set shoplake 1 "One ShopLake worker"
    $deadline = (Get-Date).AddMinutes(3)
    do {
        $count = Read-AirflowMetadata @'
SELECT count(*) FROM dag WHERE is_active AND NOT has_import_errors
AND dag_id IN ('shoplake_bootstrap','shoplake_incremental','shoplake_maintenance','shoplake_replay')
'@
        if ($count -eq "4") {
            Write-Host "All four ShopLake DAGs loaded."
            return
        }
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    throw "DAGs did not load. Inspect the airflow-dag-processor logs."
}

$dag = "shoplake_$($Action.ToLowerInvariant())"
if ($Action -eq "incremental") {
    # Leave at least three minutes before the next interval. Unpausing near a
    # boundary can cause a second scheduled run before the CLI pauses the DAG.
    Write-Host "Waiting for the start of a five-minute interval."
    $deadline = (Get-Date).AddMinutes(6)
    do {
        $ready = Read-AirflowMetadata @'
SELECT next_dagrun_create_after BETWEEN now() - interval '2 minutes' AND now()
FROM dag WHERE dag_id='shoplake_incremental' AND is_active AND is_paused
'@
        if ($ready -eq "t") { break }
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    if ($ready -ne "t") { throw "No available interval. Check the incremental DAG schedule and pause state." }
}
$active = Read-AirflowMetadata "SELECT count(*) FROM dag_run WHERE state IN ('queued','running')"
if ($active -ne "0") { throw "Another run is active. Check the Airflow UI before retrying." }
$previous = Read-AirflowMetadata "SELECT coalesce(max(id),0) FROM dag_run WHERE dag_id='$dag'"
if ($Action -eq "bootstrap") {
    $conf = @{
        snapshot_id = $SnapshotId
        high_watermark = $HighWatermark
        snapshot_rows = $SnapshotRows
    } | ConvertTo-Json -Compress
    Invoke-AirflowCli dags trigger $dag --conf $conf
}

# The incremental DAG uses catchup=False and a five-minute timetable.
# Unpausing lets Airflow schedule the latest interval, avoiding a duplicate manual run.
try {
    Invoke-AirflowCli dags unpause $dag
    $deadline = (Get-Date).AddMinutes(25)
    $lastStatus = ""
    do {
        $status = Read-AirflowMetadata @"
SELECT run_id, state FROM dag_run
WHERE dag_id='$dag' AND id > $previous ORDER BY id LIMIT 1
"@
        if ($status -and $status -ne $lastStatus) {
            Write-Host "$dag $status"
            $lastStatus = $status
        }
        if ($status -match '\|(success|failed)$') {
            Read-AirflowMetadata @"
SELECT task_id, state, round(extract(epoch FROM (end_date-start_date))) AS seconds
FROM task_instance WHERE dag_id='$dag'
AND run_id=(SELECT run_id FROM dag_run WHERE dag_id='$dag' AND id > $previous ORDER BY id LIMIT 1)
ORDER BY start_date
"@
            if ($status -match '\|failed$') { throw "$dag failed. Inspect the task logs in Airflow." }
            return
        }
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    throw "Timed out waiting for $dag. Check for running worker pods before retrying."
} finally {
    Invoke-AirflowCli dags pause $dag
}
