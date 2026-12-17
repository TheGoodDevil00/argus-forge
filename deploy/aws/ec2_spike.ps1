param(
    [ValidateSet("run", "teardown")]
    [string]$Action = "run",

    [string]$StackName = "argus-go-spike",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [string]$VpcId = $env:ARGUS_AWS_VPC_ID,
    [string]$SubnetId = $env:ARGUS_AWS_SUBNET_ID,
    [string]$DbInstanceType = "m7i-flex.large",
    [string]$BackendInstanceType = "c7i-flex.large",
    [string]$LoadGenInstanceType = "c7i-flex.large",

    [string]$WarmupDuration = "2m",
    [string]$RampUpDuration = "15s",
    [string]$HoldDuration = "2m",
    [string]$RampDownDuration = "1s",
    [string]$RecoveryDuration = "3m",

    [int]$BaselineRps = 0,
    [int]$SpikeRps = 0,
    [double]$EmailRatio = 0.2,
    [int]$FailsafeSeconds = 2400,
    [switch]$KeepStack
)

$ErrorActionPreference = "Stop"

$awsBin = Join-Path $env:LOCALAPPDATA "Programs\Amazon\AWSCLIV2"
if ((Test-Path $awsBin) -and ($env:Path -notlike "*$awsBin*")) {
    $env:Path = "$awsBin;$env:Path"
}

function Invoke-NativeQuiet {
    param([scriptblock]$Block)
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Block 2>$null
    } finally {
        $ErrorActionPreference = $prev
    }
}

function Get-StackOutputs {
    $raw = aws cloudformation describe-stacks `
        --stack-name $StackName `
        --region $Region `
        --profile $Profile `
        --query "Stacks[0].Outputs" `
        --output json
    if ($LASTEXITCODE -ne 0) {
        throw "Could not describe CloudFormation stack '$StackName' in '$Region'."
    }
    $list = ($raw -join "`n") | ConvertFrom-Json
    $map = @{}
    foreach ($item in $list) {
        $map[$item.OutputKey] = $item.OutputValue
    }
    return $map
}

function Invoke-SsmShell {
    param(
        [string]$InstanceId,
        [string[]]$Commands,
        [int]$TimeoutSeconds = 300
    )
    $tmp = [System.IO.Path]::GetTempFileName()
    try {
        $payload = @{ commands = $Commands } | ConvertTo-Json -Depth 5
        [System.IO.File]::WriteAllText($tmp, $payload, (New-Object System.Text.UTF8Encoding($false)))

        $cmdId = aws ssm send-command `
            --region $Region `
            --profile $Profile `
            --instance-ids $InstanceId `
            --document-name "AWS-RunShellScript" `
            --timeout-seconds $TimeoutSeconds `
            --parameters "file://$tmp" `
            --query "Command.CommandId" `
            --output text
        if ($LASTEXITCODE -ne 0) {
            throw "aws ssm send-command failed for $InstanceId"
        }

        $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
        while ((Get-Date) -lt $deadline) {
            Start-Sleep -Seconds 3
            $invRaw = Invoke-NativeQuiet {
                aws ssm get-command-invocation `
                    --region $Region `
                    --profile $Profile `
                    --command-id $cmdId.Trim() `
                    --instance-id $InstanceId `
                    --output json
            }
            if ($LASTEXITCODE -eq 0 -and $invRaw) {
                $inv = ($invRaw -join "`n") | ConvertFrom-Json
                if ($inv.Status -in @("Success", "Failed", "Cancelled", "TimedOut")) {
                    return $inv
                }
            }
        }
        throw "SSM command $cmdId on $InstanceId timed out."
    } finally {
        Remove-Item $tmp -Force -ErrorAction SilentlyContinue
    }
}

function Remove-SpikeStack {
    Write-Host "`n[TEARDOWN] Cleaning up AWS resources for stack '$StackName'..." -ForegroundColor Yellow
    $bucket = ""
    try {
        $outputs = Get-StackOutputs
        $bucket = $outputs["ArtifactBucketName"]
    } catch {
        Write-Warning "Could not fetch outputs before delete: $_"
    }

    if ($bucket) {
        $versRaw = Invoke-NativeQuiet { aws s3api list-object-versions --bucket $bucket --region $Region --profile $Profile --output json }
        if ($LASTEXITCODE -eq 0 -and $versRaw) {
            $vers = ($versRaw -join "`n") | ConvertFrom-Json
            $objs = @()
            if ($vers.Versions) { foreach ($v in $vers.Versions) { $objs += @{ Key = $v.Key; VersionId = $v.VersionId } } }
            if ($vers.DeleteMarkers) { foreach ($m in $vers.DeleteMarkers) { $objs += @{ Key = $m.Key; VersionId = $m.VersionId } } }
            if ($objs.Count -gt 0) {
                $tmpDel = [System.IO.Path]::GetTempFileName()
                try {
                    $delJson = @{ Objects = $objs; Quiet = $true } | ConvertTo-Json -Depth 4 -Compress
                    [System.IO.File]::WriteAllText($tmpDel, $delJson, (New-Object System.Text.UTF8Encoding($false)))
                    aws s3api delete-objects --bucket $bucket --region $Region --profile $Profile --delete "file://$tmpDel" | Out-Null
                } finally {
                    Remove-Item $tmpDel -Force -ErrorAction SilentlyContinue
                }
            }
        }
    }

    $null = Invoke-NativeQuiet { aws cloudformation delete-stack --stack-name $StackName --region $Region --profile $Profile }
    $null = Invoke-NativeQuiet { aws cloudformation wait stack-delete-complete --stack-name $StackName --region $Region --profile $Profile }

    $remInst = Invoke-NativeQuiet {
        aws ec2 describe-instances --region $Region --profile $Profile `
            --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" `
            --query "Reservations[*].Instances[*].InstanceId" --output text
    }
    $remVol = Invoke-NativeQuiet {
        aws ec2 describe-volumes --region $Region --profile $Profile `
            --query "Volumes[*].VolumeId" --output text
    }
    Write-Host "Post-teardown audit -> NonTerminatedEC2='$($remInst -join ',')' | RemainingEBS='$($remVol -join ',')'" -ForegroundColor Green
}

$null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
if ($LASTEXITCODE -ne 0) {
    throw "AWS credentials missing/expired for profile '$Profile'. Run: aws login --profile $Profile"
}

if ($Action -eq "teardown") {
    Remove-SpikeStack
    exit 0
}

$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$outDir = Join-Path $repoRoot "temp\ec2_spike_logs"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null

$acct = (aws sts get-caller-identity --profile $Profile --query "Account" --output text).Trim()
$bucketName = ""
$existingRaw = Invoke-NativeQuiet {
    aws cloudformation describe-stacks --stack-name $StackName --region $Region --profile $Profile --output json
}
if ($LASTEXITCODE -eq 0 -and $existingRaw) {
    $st = (($existingRaw -join "`n") | ConvertFrom-Json).Stacks[0]
    if ($st.StackStatus -in @("ROLLBACK_COMPLETE", "DELETE_FAILED")) {
        aws cloudformation delete-stack --stack-name $StackName --region $Region --profile $Profile | Out-Null
        aws cloudformation wait stack-delete-complete --stack-name $StackName --region $Region --profile $Profile
    } else {
        foreach ($p in $st.Parameters) {
            if ($p.ParameterKey -eq "ArtifactBucketName") { $bucketName = $p.ParameterValue }
        }
    }
}
if (-not $bucketName) {
    $bucketName = "argus-spike-$acct-$Region-" + (Get-Date -Format "yyyyMMddHHmm")
}

$templatePath = Join-Path $PSScriptRoot "ec2-go-spike.yaml"
$amiPath = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"

$exitCode = 0
try {
    Write-Host "[1/8] Deploying 3-node Free-Tier EC2 stack '$StackName' (DB=$DbInstanceType, Go=$BackendInstanceType, k6=$LoadGenInstanceType)..." -ForegroundColor Cyan
    aws cloudformation deploy `
        --stack-name $StackName `
        --template-file $templatePath `
        --region $Region `
        --profile $Profile `
        --capabilities CAPABILITY_IAM `
        --no-fail-on-empty-changeset `
        --parameter-overrides `
            VpcId=$VpcId `
            SubnetId=$SubnetId `
            DbInstanceType=$DbInstanceType `
            BackendInstanceType=$BackendInstanceType `
            LoadGenInstanceType=$LoadGenInstanceType `
            AmiId=$amiPath `
            ArtifactBucketName=$bucketName
    if ($LASTEXITCODE -ne 0) { throw "CloudFormation deploy failed." }

    $outputs = Get-StackOutputs
    $dbId = $outputs["DbInstanceId"]
    $dbIp = $outputs["DbPrivateIp"]
    $backendId = $outputs["BackendInstanceId"]
    $backendIp = $outputs["BackendPrivateIp"]
    $loadgenId = $outputs["LoadGenInstanceId"]
    $loadgenIp = $outputs["LoadGenPrivateIp"]
    $bucket = $outputs["ArtifactBucketName"]
    Write-Host "Stack ready -> DB=$dbId ($dbIp) | Go=$backendId ($backendIp) | LoadGen=$loadgenId ($loadgenIp) | Bucket=$bucket" -ForegroundColor Green

    Write-Host "[2/8] Uploading prebuilt Go image + k6 script to s3://$bucket/..." -ForegroundColor Cyan
    $tmpGoTar = Join-Path $env:TEMP "argus-go-bench-$StackName.tar"
    $tmpGoGz = "$tmpGoTar.gz"
    Remove-Item $tmpGoTar, $tmpGoGz -Force -ErrorAction SilentlyContinue
    docker save -o $tmpGoTar argus-go-bench:latest
    if ($LASTEXITCODE -ne 0) { throw "docker save argus-go-bench:latest failed" }
    python -c "import gzip, shutil; f_in=open(r'$tmpGoTar','rb'); f_out=gzip.open(r'$tmpGoGz','wb',compresslevel=6); shutil.copyfileobj(f_in,f_out); f_in.close(); f_out.close()"
    if ($LASTEXITCODE -ne 0) { throw "gzip argus-go-bench failed" }
    aws s3 cp $tmpGoGz "s3://$bucket/argus-go-bench.tar.gz" --region $Region --profile $Profile
    if ($LASTEXITCODE -ne 0) { throw "S3 upload of image failed" }
    Remove-Item $tmpGoTar, $tmpGoGz -Force -ErrorAction SilentlyContinue

    aws s3 cp (Join-Path $repoRoot "benchmarks\k6\orders_bench.js") "s3://$bucket/k6/orders_bench.js" --region $Region --profile $Profile
    if ($LASTEXITCODE -ne 0) { throw "S3 upload of orders_bench.js failed" }

    Write-Host "[3/8] Waiting for SSM agents & arming +${FailsafeSeconds}s auto-terminate dead-man switch on all 3 nodes..." -ForegroundColor Cyan
    foreach ($inst in @($dbId, $backendId, $loadgenId)) {
        aws ec2 modify-instance-attribute --instance-id $inst --instance-initiated-shutdown-behavior terminate --region $Region --profile $Profile | Out-Null
        $online = $false
        for ($i = 0; $i -lt 48; $i++) {
            $ping = aws ssm describe-instance-information --region $Region --profile $Profile --filters "Key=InstanceIds,Values=$inst" --query "InstanceInformationList[0].PingStatus" --output text 2>$null
            if ($ping -eq "Online") { $online = $true; break }
            Start-Sleep -Seconds 5
        }
        if (-not $online) { throw "SSM agent on $inst did not come online in time." }

        $armRes = Invoke-SsmShell -InstanceId $inst -Commands @(
            "nohup bash -c 'sleep $FailsafeSeconds && /sbin/shutdown -h now' >/var/log/argus_failsafe.log 2>&1 < /dev/null &"
        ) -TimeoutSeconds 60
        if ($armRes.Status -ne "Success") { throw "Failed to arm dead-man switch on $inst" }
    }

    Write-Host "[4/8] Bootstrapping Postgres + PgBouncer + Mailpit on DB node ($dbId)..." -ForegroundColor Cyan
    $dbInit = @"
set -euo pipefail
for i in `$(seq 1 40); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null || true

docker network create argus-net 2>/dev/null || true
docker rm -f argus-postgres argus-pgbouncer argus-mailpit 2>/dev/null || true

docker run -d --name argus-postgres --network argus-net --memory=4096m --restart unless-stopped \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=argus \
  -e POSTGRES_PASSWORD=argus \
  -e POSTGRES_DB=argus_forge \
  postgres:16-alpine \
  -c shared_buffers=1GB \
  -c effective_cache_size=3GB \
  -c work_mem=8MB \
  -c maintenance_work_mem=256MB \
  -c wal_buffers=16MB \
  -c max_wal_size=4GB \
  -c min_wal_size=1GB \
  -c checkpoint_completion_target=0.9 \
  -c wal_compression=pglz \
  -c synchronous_commit=on \
  -c fsync=on \
  -c commit_delay=500 \
  -c commit_siblings=5 \
  -c max_connections=200 \
  -c random_page_cost=1.1 \
  -c effective_io_concurrency=200 \
  -c autovacuum_vacuum_scale_factor=0.1 \
  -c autovacuum_analyze_scale_factor=0.1 \
  -c autovacuum_analyze_threshold=10000

for i in `$(seq 1 40); do
  if docker exec argus-postgres pg_isready -U argus -d argus_forge >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec argus-postgres psql -U argus -d argus_forge -c "ALTER ROLE argus SET statement_timeout = '15s'; ALTER ROLE argus SET lock_timeout = '5s';"

docker run -d --name argus-pgbouncer --network argus-net --memory=512m --restart unless-stopped \
  -p 0.0.0.0:6432:5432 \
  -e DB_USER=argus \
  -e DB_PASSWORD=argus \
  -e DB_HOST=argus-postgres \
  -e DB_NAME=argus_forge \
  -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 \
  -e MAX_CLIENT_CONN=400 \
  -e DEFAULT_POOL_SIZE=32 \
  -e RESERVE_POOL_SIZE=10 \
  -e RESERVE_POOL_TIMEOUT=2 \
  -e MAX_PREPARED_STATEMENTS=200 \
  -e SERVER_FAST_CLOSE=0 \
  -e ADMIN_USERS=postgres,argus \
  edoburu/pgbouncer:v1.26.1-p0

docker run -d --name argus-mailpit --network argus-net --memory=512m --restart unless-stopped \
  -p 0.0.0.0:1025:1025 -p 127.0.0.1:8025:8025 \
  -e MP_MAX_MESSAGES=5000 \
  axllent/mailpit:latest

lscpu | grep -E 'Model name|CPU\(s\):' || true
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SHOW synchronous_commit;" -c "SHOW fsync;" | tr '\n' ' '
echo ""
"@
    $dbRes = Invoke-SsmShell -InstanceId $dbId -Commands @($dbInit) -TimeoutSeconds 600
    if ($dbRes.Status -ne "Success") { throw "DB bootstrap failed: $($dbRes.StandardErrorContent)`n$($dbRes.StandardOutputContent)" }
    Write-Host $dbRes.StandardOutputContent.Trim()

    Write-Host "[5/8] Bootstrapping optimized Go backend (--network host) on $backendId -> DB $dbIp`:6432..." -ForegroundColor Cyan
    $goInit = @"
set -euo pipefail
for i in `$(seq 1 40); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null || true

aws s3 cp s3://$bucket/argus-go-bench.tar.gz /tmp/argus-go-bench.tar.gz
docker load -i /tmp/argus-go-bench.tar.gz
rm -f /tmp/argus-go-bench.tar.gz

docker rm -f argus-go 2>/dev/null || true
docker run -d --name argus-go --network host --restart unless-stopped \
  -e ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS=1 \
  -e ARGUS_DB_STATEMENT_TIMEOUT_MS=0 \
  -e ARGUS_DB_LOCK_TIMEOUT_MS=0 \
  -e ARGUS_POOL_SIZE=48 \
  -e ARGUS_MAX_OVERFLOW=16 \
  -e ARGUS_LIMITER_CAP=256 \
  -e ARGUS_RATE_PER_SEC=25000 \
  -e ARGUS_RATE_CAP=5000 \
  -e ARGUS_RELAY_CONCURRENCY=20 \
  -e ARGUS_RELAY_BATCH_SIZE=200 \
  -e ARGUS_RELAY_POLL_MS=25 \
  -e ARGUS_SMTP_MAX_CONNS=20 \
  -e ARGUS_BATCH_COALESCE=1 \
  -e ARGUS_BATCH_MAX_SIZE=48 \
  -e ARGUS_BATCH_WINDOW_US=2000 \
  -e ARGUS_BATCH_WORKERS=8 \
  -e ARGUS_REPLAY_CACHE=1 \
  -e ARGUS_PPROF_ADDR=127.0.0.1:6060 \
  -e GOMEMLIMIT=2500MiB \
  -e GOGC=200 \
  argus-go-bench:latest \
  --mode http_e2e_server --host 0.0.0.0 --port 9001 \
  --dsn "postgresql://argus:argus@${dbIp}:6432/argus_forge" \
  --pgbouncer --smtp-host $dbIp --smtp-port 1025

for i in `$(seq 1 30); do
  if curl -fsS http://127.0.0.1:9001/healthz >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -fsS http://127.0.0.1:9001/healthz
echo ""
lscpu | grep -E 'Model name|CPU\(s\):' || true
"@
    $goRes = Invoke-SsmShell -InstanceId $backendId -Commands @($goInit) -TimeoutSeconds 600
    if ($goRes.Status -ne "Success") { throw "Go bootstrap failed: $($goRes.StandardErrorContent)`n$($goRes.StandardOutputContent)" }
    Write-Host $goRes.StandardOutputContent.Trim()

    Write-Host "[6/8] Calibrating EC2 ceiling on LoadGen ($loadgenId) -> Go ($backendIp`:9001)..." -ForegroundColor Cyan
    $calScript = @"
set -euo pipefail
for i in `$(seq 1 40); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker && docker image inspect grafana/k6:2.4.0 >/dev/null 2>&1; then break; fi
  sleep 3
done
if ! docker image inspect grafana/k6:2.4.0 >/dev/null 2>&1; then docker pull grafana/k6:2.4.0; fi
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null || true

mkdir -p /opt/k6/out
chmod 777 /opt/k6/out
aws s3 cp s3://$bucket/k6/orders_bench.js /opt/k6/orders_bench.js

curl -fsS -X POST http://${backendIp}:9001/admin/reset >/dev/null
docker run --rm --network host -v /opt/k6:/scripts:ro -e TARGET_URL=http://${backendIp}:9001 -e SCENARIO_MODE=warmup -e DURATION=5s grafana/k6:2.4.0 run /scripts/orders_bench.js | grep K6_SUMMARY_JSON:

curl -fsS -X POST http://${backendIp}:9001/admin/reset >/dev/null
docker run --rm --network host -v /opt/k6:/scripts:ro -e TARGET_URL=http://${backendIp}:9001 -e SCENARIO_MODE=steady_c64 -e DURATION=15s -e RUN_ID=ec2-cal-c64 grafana/k6:2.4.0 run /scripts/orders_bench.js | grep K6_SUMMARY_JSON:

curl -fsS -X POST http://${backendIp}:9001/admin/reset >/dev/null
docker run --rm --network host -v /opt/k6:/scripts:ro -e TARGET_URL=http://${backendIp}:9001 -e SCENARIO_MODE=steady_c128 -e DURATION=15s -e RUN_ID=ec2-cal-c128 grafana/k6:2.4.0 run /scripts/orders_bench.js | grep K6_SUMMARY_JSON:
"@
    $calRes = Invoke-SsmShell -InstanceId $loadgenId -Commands @($calScript) -TimeoutSeconds 480
    if ($calRes.Status -ne "Success") { throw "Calibration failed: $($calRes.StandardErrorContent)`n$($calRes.StandardOutputContent)" }
    Write-Host $calRes.StandardOutputContent.Trim()

    $calLines = $calRes.StandardOutputContent -split "`n" | Where-Object { $_ -match "K6_SUMMARY_JSON:" }
    $c64Rps = 0.0; $c128Rps = 0.0
    foreach ($ln in $calLines) {
        $json = ($ln -replace "^.*K6_SUMMARY_JSON:", "").Trim() | ConvertFrom-Json
        if ($json.mode -eq "steady_c64") { $c64Rps = [double]$json.rps }
        if ($json.mode -eq "steady_c128") { $c128Rps = [double]$json.rps }
    }
    $measuredCeiling = [Math]::Max($c64Rps, $c128Rps)
    if ($BaselineRps -le 0) {
        $BaselineRps = [Math]::Max(200, [int]([Math]::Round($measuredCeiling * 0.10 / 10.0) * 10))
    }
    if ($SpikeRps -le 0) {
        $target88 = [int]([Math]::Round($measuredCeiling * 0.88 / 50.0) * 50)
        $SpikeRps = [Math]::Max(2600, $target88)
        if ($measuredCeiling -lt 2600) {
            # Still verify >= 2,500 claim OR cap to 90% if ceiling is below 2500; let's test 2550 if within reach, else 90% of ceiling and report honestly
            $SpikeRps = [Math]::Max([int]([Math]::Round($measuredCeiling * 0.90 / 25.0) * 25), 1000)
        } elseif ($SpikeRps -gt [int]([Math]::Round($measuredCeiling * 0.95))) {
            $SpikeRps = [int]([Math]::Round($measuredCeiling * 0.90 / 50.0) * 50)
        }
    }

    Write-Host "`nCalibrated EC2 Ceiling: $([Math]::Round($measuredCeiling, 1)) req/s (c64=$([Math]::Round($c64Rps,1)), c128=$([Math]::Round($c128Rps,1)))" -ForegroundColor Green
    Write-Host "Spiky Test Params     : Baseline=${BaselineRps} req/s (~10%) -> Ramp=${RampUpDuration} -> Hold=${SpikeRps} req/s (${HoldDuration}) -> Drop=${RampDownDuration} -> Recovery=${RecoveryDuration}" -ForegroundColor Cyan

    # Start 5s samplers on BOTH Go backend and DB node
    $goSampler = @"
set -euo pipefail
pkill -f go_spike_sampler.sh || true
cat <<'EOF' > /opt/argus/go_spike_sampler.sh
#!/bin/bash
OUT=/var/log/argus_go_spike_metrics.jsonl
: > "`$OUT"
GO_PID=`$(pgrep -f 'mode http_e2e_server' | head -n1)
for i in `$(seq 1 115); do
  TS=`$(date -u +%FT%TZ)
  EPOCH=`$(date +%s)
  RSS_KB=`$(awk '/VmRSS/ {print `$2}' /proc/`$GO_PID/status 2>/dev/null || echo 0)
  FDS=`$(ls /proc/`$GO_PID/fd 2>/dev/null | wc -l)
  GOROUTINES=`$(curl -fsS "http://127.0.0.1:6060/debug/pprof/goroutine?debug=1" 2>/dev/null | head -n1 | awk '{print `$NF}' || echo 0)
  HEAP_STATS=`$(curl -fsS "http://127.0.0.1:6060/debug/pprof/heap?debug=1" 2>/dev/null | awk '/^# (Alloc|HeapInuse|HeapObjects|NumGC|PauseTotalNs|Sys) =/{printf "%s=%s ", `$2, `$4}' || true)
  CPU_LINE=`$(vmstat 1 2 | tail -n1 | awk '{printf "{\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}", `$13,`$14,`$15,`$16,`$17}')
  SOCKS_9001=`$(ss -tan state established '( dport = :9001 or sport = :9001 )' 2>/dev/null | tail -n +2 | wc -l)
  SOCKS_6432=`$(ss -tan state established '( dport = :6432 or sport = :6432 )' 2>/dev/null | tail -n +2 | wc -l)
  echo "{\"ts\":\"`$TS\",\"epoch\":`$EPOCH,\"rss_kb\":`$RSS_KB,\"fds\":`$FDS,\"goroutines\":`$GOROUTINES,\"heap\":\"`$HEAP_STATS\",\"cpu\":`$CPU_LINE,\"socks_9001\":`$SOCKS_9001,\"socks_6432\":`$SOCKS_6432}" >> "`$OUT"
  sleep 4
done
EOF
chmod +x /opt/argus/go_spike_sampler.sh
curl -fsS -X POST http://127.0.0.1:9001/admin/reset >/dev/null
nohup /opt/argus/go_spike_sampler.sh > /dev/null 2>&1 < /dev/null &
"@

    $dbSampler = @"
set -euo pipefail
pkill -f db_spike_sampler.sh || true
cat <<'EOF' > /opt/argus/db_spike_sampler.sh
#!/bin/bash
OUT=/var/log/argus_db_spike_metrics.jsonl
: > "`$OUT"
for i in `$(seq 1 115); do
  TS=`$(date -u +%FT%TZ)
  EPOCH=`$(date +%s)
  CPU_LINE=`$(vmstat 1 2 | tail -n1 | awk '{printf "{\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}", `$13,`$14,`$15,`$16,`$17}')
  OUTBOX=`$(docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT status || ':' || COUNT(*) FROM argus_outbox_events GROUP BY status ORDER BY status;" | tr '\n' ' ')
  PG_ACT=`$(docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT COALESCE(wait_event_type||':'||wait_event, state) || '=' || COUNT(*) FROM pg_stat_activity WHERE datname='argus_forge' AND pid<>pg_backend_pid() GROUP BY 1;" | tr '\n' ' ')
  PGB_POOLS=`$(docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -t -A -c "SHOW POOLS;" 2>/dev/null | tr '\n' ';' || true)
  echo "{\"ts\":\"`$TS\",\"epoch\":`$EPOCH,\"cpu\":`$CPU_LINE,\"outbox\":\"`$OUTBOX\",\"pg\":\"`$PG_ACT\",\"pgb\":\"`$PGB_POOLS\"}" >> "`$OUT"
  sleep 4
done
EOF
chmod +x /opt/argus/db_spike_sampler.sh
docker exec argus-postgres psql -U argus -d argus_forge -c "CHECKPOINT;" >/dev/null
nohup /opt/argus/db_spike_sampler.sh > /dev/null 2>&1 < /dev/null &
"@

    $gsRes = Invoke-SsmShell -InstanceId $backendId -Commands @($goSampler) -TimeoutSeconds 60
    if ($gsRes.Status -ne "Success") { throw "Failed to start Go sampler: $($gsRes.StandardErrorContent)" }
    $dsRes = Invoke-SsmShell -InstanceId $dbId -Commands @($dbSampler) -TimeoutSeconds 60
    if ($dsRes.Status -ne "Success") { throw "Failed to start DB sampler: $($dsRes.StandardErrorContent)" }

    Write-Host "[7/8] Launching 4-phase k6 spike_profile on LoadGen ($loadgenId)..." -ForegroundColor Cyan
    $k6Start = @"
set -euo pipefail
rm -f /opt/k6/out/spike.csv /opt/k6/out/k6_spike.log /opt/k6/out/spike_analysis.json
nohup docker run --rm --network host \
  -v /opt/k6:/scripts:ro \
  -v /opt/k6/out:/out \
  -e TARGET_URL=http://${backendIp}:9001 \
  -e SCENARIO_MODE=spike_profile \
  -e BASELINE_RPS=$BaselineRps \
  -e SPIKE_RPS=$SpikeRps \
  -e WARMUP_DURATION=$WarmupDuration \
  -e RAMP_UP_DURATION=$RampUpDuration \
  -e HOLD_DURATION=$HoldDuration \
  -e RAMP_DOWN_DURATION=$RampDownDuration \
  -e RECOVERY_DURATION=$RecoveryDuration \
  -e EMAIL_RATIO=$EmailRatio \
  -e PREALLOCATED_VUS=650 \
  -e MAX_VUS=2200 \
  -e RUN_ID=ec2-spike-2500 \
  grafana/k6:2.4.0 run --out csv=/out/spike.csv /scripts/orders_bench.js > /opt/k6/out/k6_spike.log 2>&1 < /dev/null &
sleep 3
docker ps --filter ancestor=grafana/k6:2.4.0 --format '{{.ID}} {{.Status}}'
"@
    $kRes = Invoke-SsmShell -InstanceId $loadgenId -Commands @($k6Start) -TimeoutSeconds 60
    if ($kRes.Status -ne "Success") { throw "Failed to start k6 spike test: $($kRes.StandardErrorContent)" }
    Write-Host "k6 started: $($kRes.StandardOutputContent.Trim())"

    $pollDeadline = (Get-Date).AddMinutes(12)
    $finished = $false
    while ((Get-Date) -lt $pollDeadline) {
        Start-Sleep -Seconds 20
        $chk = Invoke-SsmShell -InstanceId $loadgenId -Commands @(
            "if docker ps --filter ancestor=grafana/k6:2.4.0 --format '{{.ID}}' | grep -q .; then echo 'K6=RUNNING'; else echo 'K6=FINISHED'; fi",
            "ls -lh /opt/k6/out/spike.csv 2>/dev/null | awk '{print `$5}' || true",
            "tail -n 3 /opt/k6/out/k6_spike.log 2>/dev/null || true"
        ) -TimeoutSeconds 60
        $txt = $chk.StandardOutputContent.Trim()
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] $txt"
        if ($txt -match "K6=FINISHED") {
            $finished = $true
            break
        }
    }
    if (-not $finished) { throw "k6 spike test did not finish within 12 minutes." }

    Write-Host "[8/8] Reducing k6 CSV telemetry remotely & auditing DB/Go integrity..." -ForegroundColor Cyan
    $reducePy = @'
cat <<'PYEOF' > /opt/k6/reduce_spike.py
import csv, json, math, sys

def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
    return round(s[idx], 3)

durations_by_sec = {}
errors_by_sec = {}
statuses = {}
t0 = None

with open('/opt/k6/out/spike.csv', 'r', newline='') as f:
    reader = csv.DictReader(f)
    for row in reader:
        m = row.get('metric_name')
        if m not in ('http_req_duration', 'http_req_failed'):
            continue
        ts = int(float(row['timestamp']))
        if t0 is None or ts < t0:
            t0 = ts

if t0 is None:
    raise SystemExit("No http_req_duration rows found in /opt/k6/out/spike.csv")

with open('/opt/k6/out/spike.csv', 'r', newline='') as f:
    reader = csv.DictReader(f)
    for row in reader:
        m = row.get('metric_name')
        if m == 'http_req_duration':
            sec = int(float(row['timestamp'])) - t0
            val = float(row['metric_value'])
            durations_by_sec.setdefault(sec, []).append(val)
            st = row.get('status') or '0'
            statuses[st] = statuses.get(st, 0) + 1
        elif m == 'http_req_failed':
            sec = int(float(row['timestamp'])) - t0
            if float(row['metric_value']) >= 0.5:
                errors_by_sec[sec] = errors_by_sec.get(sec, 0) + 1

def parse_dur(s):
    if s.endswith('ms'):
        return int(float(s[:-2]) / 1000.0)
    if s.endswith('s'):
        return int(s[:-1])
    if s.endswith('m'):
        return int(s[:-1]) * 60
    return int(s)

w_s = parse_dur(sys.argv[1])
ru_s = parse_dur(sys.argv[2])
h_s = parse_dur(sys.argv[3])
rd_s = parse_dur(sys.argv[4])
rec_s = parse_dur(sys.argv[5])

p1 = w_s
p2 = p1 + ru_s
p3 = p2 + h_s
p4 = p3 + rd_s
p5 = p4 + rec_s

phases = {
    'warmup': (0, p1),
    'spike_ramp': (p1, p2),
    'hold_peak': (p2, p3),
    'ramp_down': (p3, p4),
    'recovery_first_30s': (p4, min(p5, p4 + 30)),
    'recovery_steady': (min(p5, p4 + 30), p5),
    'recovery_all': (p4, p5),
}

phase_stats = {}
for name, (lo, hi) in phases.items():
    vals = []
    errs = 0
    for s in range(lo, hi):
        vals.extend(durations_by_sec.get(s, []))
        errs += errors_by_sec.get(s, 0)
    dur_s = max(1, hi - lo)
    phase_stats[name] = {
        'window_s': [lo, hi],
        'duration_s': dur_s,
        'reqs': len(vals),
        'rps': round(len(vals) / dur_s, 1),
        'errors': errs,
        'p50_ms': pct(vals, 0.50),
        'p95_ms': pct(vals, 0.95),
        'p99_ms': pct(vals, 0.99),
        'max_ms': round(max(vals), 3) if vals else 0.0,
    }

timeline_10s = []
max_sec = max(durations_by_sec.keys()) if durations_by_sec else 0
for lo in range(0, max_sec + 1, 10):
    hi = lo + 10
    vals = []
    errs = 0
    for s in range(lo, hi):
        vals.extend(durations_by_sec.get(s, []))
        errs += errors_by_sec.get(s, 0)
    if vals:
        timeline_10s.append({
            't_start_s': lo,
            't_end_s': hi,
            'rps': round(len(vals) / 10.0, 1),
            'errors': errs,
            'p50_ms': pct(vals, 0.50),
            'p95_ms': pct(vals, 0.95),
            'p99_ms': pct(vals, 0.99),
            'max_ms': round(max(vals), 3),
        })

boundary_1s = []
for s in sorted(set(list(range(max(0, p1 - 3), min(max_sec + 1, p2 + 10))) + list(range(max(0, p3 - 3), min(max_sec + 1, p4 + 20))))):
    vals = durations_by_sec.get(s, [])
    boundary_1s.append({
        't_s': s,
        'rps': len(vals),
        'errors': errors_by_sec.get(s, 0),
        'p50_ms': pct(vals, 0.50),
        'p99_ms': pct(vals, 0.99),
        'max_ms': round(max(vals), 3) if vals else 0.0,
    })

out = {
    't0_epoch': t0,
    'max_sec': max_sec,
    'statuses': statuses,
    'phases': phase_stats,
    'timeline_10s': timeline_10s,
    'boundary_1s': boundary_1s,
}
with open('/opt/k6/out/spike_analysis.json', 'w') as wf:
    json.dump(out, wf, indent=2)
print('WROTE spike_analysis.json bytes=', len(json.dumps(out)))
PYEOF
'@ + "`n" + @"
python3 /opt/k6/reduce_spike.py "$WarmupDuration" "$RampUpDuration" "$HoldDuration" "$RampDownDuration" "$RecoveryDuration"
grep K6_SUMMARY_JSON: /opt/k6/out/k6_spike.log || true
aws s3 cp /opt/k6/out/spike_analysis.json s3://$bucket/soak/spike_analysis.json
aws s3 cp /opt/k6/out/k6_spike.log s3://$bucket/soak/k6_spike.log
"@
    $rRes = Invoke-SsmShell -InstanceId $loadgenId -Commands @($reducePy) -TimeoutSeconds 180
    if ($rRes.Status -ne "Success") { throw "Remote reduction failed: $($rRes.StandardErrorContent)" }
    Write-Host $rRes.StandardOutputContent.Trim()

    $goAudit = @"
set -euo pipefail
pkill -f go_spike_sampler.sh || true
echo "=== GO_CONTAINER_STATS ==="
docker stats --no-stream --format "{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}"
curl -fsS http://127.0.0.1:9001/healthz
echo ""
aws s3 cp /var/log/argus_go_spike_metrics.jsonl s3://$bucket/soak/argus_go_spike_metrics.jsonl
"@
    $gaRes = Invoke-SsmShell -InstanceId $backendId -Commands @($goAudit) -TimeoutSeconds 60
    if ($gaRes.Status -ne "Success") { throw "Go audit failed: $($gaRes.StandardErrorContent)" }
    Write-Host $gaRes.StandardOutputContent.Trim()

    $dbAudit = @"
set -euo pipefail
sleep 3
pkill -f db_spike_sampler.sh || true
echo "=== DB_AUDIT ==="
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT 'orders=' || COUNT(*) FROM hetzner_bench_orders;" -c "SELECT 'idem_' || status || '=' || COUNT(*) FROM argus_idempotency_keys GROUP BY status ORDER BY status;" -c "SELECT 'outbox_' || status || '=' || COUNT(*) FROM argus_outbox_events GROUP BY status ORDER BY status;" -c "SELECT 'sync_commit=' || current_setting('synchronous_commit');" -c "SELECT 'fsync=' || current_setting('fsync');"
echo "=== MAILPIT ==="
curl -fsS http://127.0.0.1:8025/api/v1/info | head -c 500
echo ""
echo "=== PGBOUNCER_STATS ==="
docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -t -A -c "SHOW STATS;" -c "SHOW POOLS;" || true
echo "=== PG_BGWRITER ==="
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT checkpoints_timed, checkpoints_req, checkpoint_write_time, buffers_checkpoint, buffers_backend FROM pg_stat_bgwriter;" || true
echo "=== DB_CONTAINER_STATS ==="
docker stats --no-stream --format "{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}"
aws s3 cp /var/log/argus_db_spike_metrics.jsonl s3://$bucket/soak/argus_db_spike_metrics.jsonl
"@
    $daRes = Invoke-SsmShell -InstanceId $dbId -Commands @($dbAudit) -TimeoutSeconds 60
    if ($daRes.Status -ne "Success") { throw "DB audit failed: $($daRes.StandardErrorContent)" }
    Write-Host $daRes.StandardOutputContent.Trim()

    aws s3 cp "s3://$bucket/soak/" $outDir --recursive --region $Region --profile $Profile | Out-Null
    $calOutPath = Join-Path $outDir "calibration.json"
    @{
        db_instance_type = $DbInstanceType
        backend_instance_type = $BackendInstanceType
        loadgen_instance_type = $LoadGenInstanceType
        c64_rps = $c64Rps
        c128_rps = $c128Rps
        measured_ceiling_rps = $measuredCeiling
        baseline_rps = $BaselineRps
        spike_rps = $SpikeRps
        go_audit = $gaRes.StandardOutputContent.Trim()
        db_audit = $daRes.StandardOutputContent.Trim()
    } | ConvertTo-Json -Depth 4 | Set-Content -Path $calOutPath -Encoding UTF8

    Write-Host "`nArtifacts saved cleanly to $outDir" -ForegroundColor Green
} catch {
    $exitCode = 1
    Write-Error "Spike suite failed: $_"
} finally {
    if (-not $KeepStack) {
        Remove-SpikeStack
    } else {
        Write-Host "-KeepStack specified; skipping stack deletion." -ForegroundColor Yellow
    }
}

exit $exitCode
