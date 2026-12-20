#Requires -Version 7.4
param(
    [Parameter(Position=0)]
    [ValidateSet('all','create','images','platform','snapshot','history','dashboard','verify')]
    [string]$Action='all',
    [switch]$Rehearsal
)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
$root=(Resolve-Path "$PSScriptRoot/../..").Path
$cluster=if($Rehearsal){'shoplake-rehearsal'}else{'shoplake-demo'}
$dir="$root/infra/.runtime/$cluster"
$base="$dir/infra"
$py="$root/.venv/Scripts/python.exe"
$node="k3d-$cluster-server-0"
$old=$env:KUBECONFIG
$env:KUBECONFIG="$dir/kubeconfig.yaml"
Push-Location $root
try {
    if($Action -eq 'all'){
        foreach($phase in 'create','images','platform','install','snapshot','bootstrap','dashboard','history','incremental','verify'){
            if($phase -in 'install','bootstrap','incremental'){ & "$PSScriptRoot/demo_airflow.ps1" $phase -Rehearsal:$Rehearsal }
            else { & $PSCommandPath $phase -Rehearsal:$Rehearsal }
        }
        return
    }
    if($Action -eq 'create'){
        if(Test-Path $dir){throw "Runtime already exists. Preserve it before creating another cluster."}
        if((k3d cluster list -o json | ConvertFrom-Json).name -contains $cluster){throw 'Cluster already exists'}
        New-Item -ItemType Directory $dir | Out-Null
        $sid=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value
        icacls $dir /inheritance:r /grant:r "*${sid}:(OI)(CI)F" '*S-1-5-18:(OI)(CI)F' | Out-Null
        $api=if($Rehearsal){'127.0.0.1:16444'}else{'127.0.0.1:16443'}
        k3d cluster create $cluster -i rancher/k3s:v1.35.8-k3s1 --api-port $api --servers 1 --agents 0 --no-lb --kubeconfig-update-default=false --kubeconfig-switch-context=false --k3s-arg '--disable=traefik,servicelb@server:0' --wait
        k3d kubeconfig get $cluster | ForEach-Object { $_.Replace('host.docker.internal','127.0.0.1') } | Set-Content $env:KUBECONFIG
    }
    if(!(Test-Path $env:KUBECONFIG) -or (kubectl config current-context) -ne "k3d-$cluster"){throw 'Wrong Kubernetes context'}
    if((kubectl get nodes -o 'jsonpath={.items[*].metadata.name}') -ne $node){throw 'Unexpected node'}
    if($Action -eq 'images'){
        docker build -f infra/docker/worker.Dockerfile -t shoplake-worker:0.1.0 .
        docker build -f infra/docker/dashboard.Dockerfile -t shoplake-dashboard:2.0.0 .
        docker build -f infra/docker/airflow.Dockerfile -t shoplake-airflow:2.11.2 .
        foreach($image in 'shoplake-worker:0.1.0','shoplake-dashboard:2.0.0','shoplake-airflow:2.11.2'){
            $archive=Join-Path $dir "image-$([guid]::NewGuid()).tar"
            $remote='/tmp/'+[IO.Path]::GetFileName($archive)
            try {
                docker save --platform linux/amd64 -o $archive $image
                docker cp $archive "${node}:$remote"
                docker exec $node ctr -n k8s.io images import --local --platform linux/amd64 $remote
                if($LASTEXITCODE){throw "Failed to import $image"}
            } finally {
                docker exec $node rm -f $remote
                if(Test-Path -LiteralPath $archive){Remove-Item -LiteralPath $archive}
            }
        }
    }
    if($Action -eq 'platform'){
        New-Item -ItemType Directory -Force "$base\scripts" | Out-Null
        Copy-Item infra/scripts/bootstrap.py,infra/scripts/render_k8s.py "$base\scripts"
        foreach($part in 'trino','postgres','seaweedfs'){Copy-Item "infra/$part" "$base" -Recurse -Force}
        & $py "$base\scripts\render_k8s.py"
        kubectl apply -f infra/k8s/namespace.yaml
        kubectl apply -f "$base\.runtime\k8s-config.json"
        kubectl apply -f infra/k8s/worker-config.yaml
        # Avoid starting the catalog migration before PostgreSQL accepts connections.
        $manifests=(Get-Content infra/k8s/platform.yaml -Raw) -split '(?m)^---\s*$'
        $early=$manifests | Where-Object {$_ -notmatch '(?m)^kind: Deployment' -or $_ -match '(?m)^  name: (postgres|seaweedfs)\s*$'}
        ($early -join "`n---`n") | kubectl apply -f -
        kubectl -n shoplake rollout status deployment/postgres --timeout=900s
        kubectl apply -f infra/k8s/platform.yaml
        foreach($app in 'postgres','seaweedfs','lakekeeper'){
            kubectl -n shoplake rollout status deployment/$app --timeout=900s
        }
        $forwards=@()
        try {
            foreach($spec in 'seaweedfs:18333:8333','lakekeeper:18181:8181'){
                $name,$port,$remote=$spec.Split(':')
                for($attempt=1;$attempt -le 3;$attempt++){
                    $log="$dir/$name-$attempt.log"
                    $proc=Start-Process kubectl -ArgumentList '-n','shoplake','port-forward',"svc/$name","${port}:$remote" -WindowStyle Hidden -PassThru -RedirectStandardOutput $log -RedirectStandardError "$log.err"
                    $forwards+=$proc
                    for($i=0;$i -lt 60 -and !$proc.HasExited;$i++){
                        if(Select-String "127.0.0.1:$port" $log -Quiet){break}
                        Start-Sleep 1
                    }
                    if(!$proc.HasExited -and $i -lt 60){break}
                    if(!$proc.HasExited){$proc.Kill()}
                    if($attempt -eq 3){throw "Port-forward failed for $name. See $log.err"}
                    Start-Sleep 3
                }
            }
            & $py "$base/scripts/bootstrap.py" initialize --s3-url http://127.0.0.1:18333 --catalog-url http://127.0.0.1:18181
        } finally {foreach($proc in $forwards){if(!$proc.HasExited){$proc.Kill()}}}
        & $py "$base/scripts/render_k8s.py"
        kubectl apply -f "$base/.runtime/k8s-config.json"
        kubectl apply -f infra/k8s/source-spool.yaml
        kubectl -n shoplake rollout status deployment/trino --timeout=600s
    }

    if($Action -in 'snapshot','history'){
        $extra=@()
        if($Action -eq 'history'){$extra=@('--events','10')}
        $job=& $py infra/scripts/render_source.py $Action --name "demo-$Action" --dataset demo-tiny @extra | ConvertFrom-Json
        $pod=$job.spec.template.spec
        $pod | Add-Member initContainers @($pod.containers[0].PSObject.Copy())
        $pod.initContainers[0].name='generate'
        $pod.containers[0].args=@('produce','--spool','/spool/demo-tiny','--landing-uri','s3://raw/landing/demo-tiny/')
        $job | ConvertTo-Json -Depth 30 | kubectl create -f -
        kubectl -n shoplake wait --for=condition=complete "job/demo-$Action" --timeout=180s
        kubectl -n shoplake logs "job/demo-$Action" -c source
    }
    if($Action -eq 'dashboard'){
        $file="$dir/reader.env"
        if(!(Test-Path $file)){
            $password=[Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
            "SHOPLAKE_READ_DSN=postgresql://demo_reader:$password@postgres:5432/ops" | Set-Content -NoNewline $file
        }
        $password=([uri]((Get-Content $file -Raw).Split('=',2)[1])).UserInfo.Split(':')[1]
        if($password -notmatch '^[A-F0-9]{48}$'){throw 'Unexpected reader key format'}
        @"
SELECT 'CREATE ROLE demo_reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='demo_reader') \gexec
ALTER ROLE demo_reader PASSWORD '$password';
GRANT CONNECT ON DATABASE ops TO demo_reader;
GRANT USAGE ON SCHEMA shoplake TO demo_reader;
GRANT SELECT ON shoplake.latest_publications TO demo_reader;
"@ | kubectl -n shoplake exec -i deployment/postgres -- psql -X -U postgres -d ops -v ON_ERROR_STOP=1
        kubectl -n shoplake create secret generic shoplake-dashboard-reader --from-env-file=$file --dry-run=client -o json | kubectl apply -f -
        # The dashboard secret contains S3 credentials and the reader DSN as OPS_POSTGRES_DSN.
        $settings=Get-Content "$base/.runtime/container.env" | Where-Object {$_ -match '^(S3_ACCESS_KEY_ID|S3_SECRET_ACCESS_KEY)='}
        ($settings + (Get-Content $file).Replace('SHOPLAKE_READ_DSN','OPS_POSTGRES_DSN')) | Set-Content "$dir/dash.env"
        kubectl -n shoplake create secret generic demo-dash --from-env-file="$dir/dash.env" --dry-run=client -o json | kubectl apply -f -
        (Get-Content infra/k8s/dashboard.yaml -Raw).Replace('shoplake-tiny','demo-tiny').Replace('shoplake-secrets','demo-dash').Replace('memory: 1Gi','memory: 512Mi') | kubectl apply -f -
        kubectl -n shoplake rollout status deployment/dashboard --timeout=180s
    }
    if($Action -eq 'verify'){
        kubectl -n shoplake get pods,pvc
        $dagCount=kubectl -n shoplake exec deployment/postgres -- psql -U postgres -d airflow2 -Atc "SELECT count(distinct dag_id) FROM dag_run WHERE state='success' AND dag_id IN ('shoplake_bootstrap','shoplake_incremental')"
        if($dagCount -ne '2'){throw 'Missing successful DAG runs'}
        $checkpoint=kubectl -n shoplake exec deployment/postgres -- psql -U postgres -d ops -Atc "SELECT source_checkpoint FROM shoplake.latest_publications WHERE dataset_id='demo-tiny' AND schema_prefix='lab'"
        if([long]$checkpoint -lt 10){throw 'Missing published CDC'}
        $runs=kubectl -n shoplake exec deployment/postgres -- psql -U postgres -d ops -Atc "SELECT count(DISTINCT source_checkpoint) FROM shoplake.publications WHERE dataset_id='demo-tiny' AND source_checkpoint IN (0,10)"
        if($runs -ne '2'){throw 'Expected both initial and incremental publications'}
        Get-Content oracle/reports.py -Raw | kubectl -n shoplake exec -i deployment/dashboard -- python -c (Get-Content infra/scripts/check_demo.py -Raw)
        Write-Host "Both Airflow DAGs succeeded. Published checkpoint $checkpoint."
    }
} finally {Pop-Location; $env:KUBECONFIG=$old}
