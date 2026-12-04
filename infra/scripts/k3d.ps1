param(
    [ValidateSet("configure", "images", "platform", "airflow", "status")]
    [string]$Action = "status"
)
$ErrorActionPreference = "Stop"
$projectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
$pythonPath = Join-Path $projectRoot ".venv/Scripts/python.exe"
$context = "k3d-shoplake"
$kubeArgs = @("--context", $context, "-n", "shoplake")

function Invoke-Checked([string]$Executable, [string[]]$Arguments) {
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Executable failed with exit code $LASTEXITCODE" }
}
switch ($Action) {
    "configure" {
        Invoke-Checked $pythonPath @((Join-Path $PSScriptRoot "render_k8s.py"))
        # Apply namespaced configuration before starting the platform.
        Invoke-Checked "kubectl" ($kubeArgs + @("apply", "-f", (Join-Path $projectRoot "infra/k8s/namespace.yaml")))
        Invoke-Checked "kubectl" ($kubeArgs + @("apply", "-f", (Join-Path $projectRoot "infra/.runtime/k8s-config.json")))
    }
    "images" {
        $nodes = Invoke-Checked "kubectl" @("--context", $context, "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}")
        if (-not $nodes) { throw "No nodes found in $context" }
        foreach ($component in @("v2-worker", "dashboard", "v2-airflow")) {
            $tag = switch ($component) { "v2-airflow" { "2.11.2" } "v2-worker" { "0.1.0" } "dashboard" { "2.0.0" } }
            $imageName = "shoplake-${component}:$tag"
            Invoke-Checked "docker" @("build", "-f", (Join-Path $projectRoot "infra/docker/$component.Dockerfile"), "-t", $imageName, $projectRoot)
            $archive = Join-Path $env:TEMP ("shoplake-" + [guid]::NewGuid() + ".tar")
            try {
                Invoke-Checked "docker" @("save", "--platform", "linux/amd64", "-o", $archive, $imageName)
                foreach ($node in ($nodes -split '\s+')) {
                    $remote = "/tmp/" + [IO.Path]::GetFileName($archive)
                    try {
                        Invoke-Checked "docker" @("cp", $archive, "${node}:$remote")
                        Invoke-Checked "docker" @("exec", $node, "ctr", "-a", "/run/k3s/containerd/containerd.sock", "-n", "k8s.io", "images", "import", "--platform", "linux/amd64", $remote)
                    } finally { & docker exec $node rm -f $remote }
                }
            } finally { if (Test-Path -LiteralPath $archive) { Remove-Item -LiteralPath $archive } }
        }
    }
    "platform" {
        Invoke-Checked "kubectl" ($kubeArgs + @("apply", "-f", (Join-Path $projectRoot "infra/k8s/platform.yaml")))
        # Bootstrap the warehouse before waiting for Trino on a new cluster.
        foreach ($deployment in @("postgres", "seaweedfs", "lakekeeper")) {
            Invoke-Checked "kubectl" ($kubeArgs + @("rollout", "status", "deployment/$deployment", "--timeout=900s"))
        }
    }
    "airflow" {
        $prepareMetadata = @'
SELECT 'CREATE DATABASE airflow2 OWNER shoplake_airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow2') \gexec
REVOKE CONNECT ON DATABASE airflow2 FROM PUBLIC;
'@
        $prepareMetadata | kubectl @kubeArgs exec -i deployment/postgres -- psql -X -U postgres -d postgres -v ON_ERROR_STOP=1
        if ($LASTEXITCODE -ne 0) { throw "Could not prepare Airflow 2 metadata database" }
        $chart = Join-Path $projectRoot "infra/.runtime/airflow-1.22.0.tgz"
        if (-not (Test-Path -LiteralPath $chart)) {
            Invoke-Checked "helm" @("repo", "add", "apache-airflow", "https://airflow.apache.org")
            Invoke-Checked "helm" @("repo", "update", "apache-airflow")
            $chart = "apache-airflow/airflow"
        }
        Invoke-Checked "helm" @("upgrade", "--install", "airflow", $chart,
            "--version", "1.22.0", "--kube-context", $context, "-n", "shoplake",
            "-f", (Join-Path $projectRoot "infra/airflow/values.yaml"),
            "-f", (Join-Path $projectRoot "infra/airflow/v2/values.yaml"), "--wait", "--timeout", "10m")
        Invoke-Checked "kubectl" ($kubeArgs + @("exec", "statefulset/airflow-scheduler", "-c", "scheduler", "--",
            "airflow", "pools", "set", "shoplake-v2", "1", "One ShopLake V2 worker"))
    }
    "status" {
        Invoke-Checked "kubectl" ($kubeArgs + @("get", "pods,pvc,svc"))
    }
}
