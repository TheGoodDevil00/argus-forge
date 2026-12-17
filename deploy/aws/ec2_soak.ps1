param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("start", "watch", "teardown")]
    [string]$Action,

    [string]$StackName = "argus-go-ec2-bench",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [int]$Rate = 350,
    [int]$DurationSeconds = 3600
)

$ErrorActionPreference = "Stop"

# Ensure AWS CLI v2 is on PATH even when launched from Explorer.
$awsBin = Join-Path $env:LOCALAPPDATA "Programs\Amazon\AWSCLIV2"
if ((Test-Path $awsBin) -and ($env:Path -notlike "*$awsBin*")) {
    $env:Path = "$awsBin;$env:Path"
}

if (-not (Get-Command aws -ErrorAction SilentlyContinue)) {
    throw "AWS CLI ('aws') not found on PATH or in $awsBin."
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

function Ensure-AwsAuth {
    $null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
    if ($LASTEXITCODE -ne 0) {
        Write-Host "AWS session expired or missing for profile '$Profile'. Launching aws login..." -ForegroundColor Yellow
        aws login --region $Region --profile $Profile
        if ($LASTEXITCODE -ne 0) {
            throw "aws login failed."
        }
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
    $list = $raw | ConvertFrom-Json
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
        [int]$TimeoutSeconds = 120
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
            Start-Sleep -Seconds 2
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

Ensure-AwsAuth
$outputs = Get-StackOutputs
$backendId = $outputs["BackendInstanceId"]
$backendIp = $outputs["BackendPrivateIp"]
$loadgenId = $outputs["LoadGenInstanceId"]
$bucket = $outputs["ArtifactBucketName"]

switch ($Action) {
    "start" {
        $samples = [Math]::Max(1, [Math]::Ceiling($DurationSeconds / 15.0))
        Write-Host "Target Stack : $StackName ($Region)" -ForegroundColor Cyan
        Write-Host "Backend      : $backendId ($backendIp)"
        Write-Host "LoadGen      : $loadgenId"
        Write-Host "Soak Config  : RATE=$Rate req/s, DURATION=${DurationSeconds}s, SAMPLES=$samples (every 15s)"
        Write-Host ""

        $samplerScript = @"
cat <<'EOF' > /opt/argus/soak_sampler.sh
#!/bin/bash
OUT=/var/log/argus_soak_metrics.log
echo "=== SOAK SAMPLER START `$(date -u +%FT%TZ) ===" > "`$OUT"
GO_PID=`$(pgrep -f argus-go-bench | head -n1)
for i in `$(seq 1 $samples); do
  TS=`$(date -u +%FT%TZ)
  RSS_KB=`$(awk '/VmRSS/ {print `$2}' /proc/`$GO_PID/status 2>/dev/null || echo 0)
  FDS=`$(ls /proc/`$GO_PID/fd 2>/dev/null | wc -l)
  CPU_LINE=`$(vmstat 1 2 | tail -n1 | awk '{print "us="`$13,"sy="`$14,"id="`$15,"wa="`$16,"st="`$17}')
  OUTBOX=`$(docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT status || ':' || COUNT(*) FROM argus_outbox_events GROUP BY status ORDER BY status;" | tr '\n' ' ')
  PG_ACT=`$(docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT COALESCE(wait_event_type||':'||wait_event, state) || '=' || COUNT(*) FROM pg_stat_activity WHERE datname='argus_forge' AND pid<>pg_backend_pid() GROUP BY 1;" | tr '\n' ' ')
  PGB_POOLS=`$(docker exec argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -t -A -c "SHOW POOLS;" 2>/dev/null | tr '\n' ';' || docker exec argus-postgres psql -h 127.0.0.1 -p 6432 -U argus -d pgbouncer -t -A -c "SHOW POOLS;" 2>/dev/null | tr '\n' ';' || true)
  DOCK=`$(docker stats --no-stream --format "{{.Name}}={{.CPUPerc}}/{{.MemUsage}}" | tr '\n' ' ')
  echo "`$TS rss_kb=`$RSS_KB fds=`$FDS `$CPU_LINE outbox=[`$OUTBOX] pg=[`$PG_ACT] pgbouncer=[`$PGB_POOLS] docker=[`$DOCK]" >> "`$OUT"
  sleep 14
done
echo "=== SOAK SAMPLER DONE `$(date -u +%FT%TZ) ===" >> "`$OUT"
EOF
chmod +x /opt/argus/soak_sampler.sh
pkill -f soak_sampler.sh || true
nohup /opt/argus/soak_sampler.sh > /dev/null 2>&1 < /dev/null &
sleep 2
pgrep -af soak_sampler.sh
"@
        Write-Host "[1/2] Starting telemetry sampler on backend $backendId..."
        $bRes = Invoke-SsmShell -InstanceId $backendId -Commands @($samplerScript)
        if ($bRes.Status -ne "Success") {
            throw "Backend sampler failed: $($bRes.StandardErrorContent)"
        }
        Write-Host $bRes.StandardOutputContent.Trim()

        $k6Script = @"
set -euo pipefail
mkdir -p /opt/k6/out
chmod 777 /opt/k6/out
rm -f /opt/k6/out/soak.csv /opt/k6/out/k6_soak.log
curl -fsS -X POST http://${backendIp}:9001/admin/reset
echo ""
nohup docker run --rm --network host -v /opt/k6:/scripts:ro -v /opt/k6/out:/out -e TARGET_URL=http://${backendIp}:9001 -e SCENARIO_MODE=open_loop_150rps -e RATE=$Rate -e DURATION=${DurationSeconds}s -e RUN_ID=ec2-soak-1h grafana/k6:2.4.0 run --out csv=/out/soak.csv /scripts/orders_bench.js > /opt/k6/out/k6_soak.log 2>&1 < /dev/null &
sleep 3
docker ps --filter ancestor=grafana/k6:2.4.0 --format 'container={{.ID}} status={{.Status}}'
"@
        Write-Host "[2/2] Resetting DB and starting ${DurationSeconds}s k6 soak on loadgen $loadgenId..."
        $lRes = Invoke-SsmShell -InstanceId $loadgenId -Commands @($k6Script)
        if ($lRes.Status -ne "Success") {
            throw "LoadGen k6 start failed: $($lRes.StandardErrorContent)"
        }
        Write-Host $lRes.StandardOutputContent.Trim()
        Write-Host "`nSoak test is running in background! Run '.\deploy\aws\ec2_soak.ps1 -Action watch' to monitor." -ForegroundColor Green
    }

    "watch" {
        Write-Host "Monitoring stack '$StackName' every 15s (Ctrl+C to stop watching)..." -ForegroundColor Cyan
        while ($true) {
            $bCmd = @(
                "echo '--- Backend Metrics (last 6) ---'",
                "tail -n 6 /var/log/argus_soak_metrics.log 2>/dev/null || echo 'no sampler log yet'",
                "echo '--- Postgres Counts ---'",
                "echo -n 'orders='; docker exec argus-postgres psql -U argus -d argus_forge -t -A -c 'SELECT COUNT(*) FROM hetzner_bench_orders;'",
                "docker exec argus-postgres psql -U argus -d argus_forge -t -A -c 'SELECT status, COUNT(*) FROM argus_idempotency_keys GROUP BY status ORDER BY status;'",
                "docker exec argus-postgres psql -U argus -d argus_forge -t -A -c 'SELECT status, COUNT(*) FROM argus_outbox_events GROUP BY status ORDER BY status;'"
            )
            $lCmd = @(
                "echo '--- LoadGen k6 Status ---'",
                "K6_STATUS=`$(docker ps --filter ancestor=grafana/k6:2.4.0 --format '{{.Status}}')",
                "if [ -n `"`$K6_STATUS`" ]; then echo `"k6=RUNNING (`$K6_STATUS)`"; else echo 'k6=FINISHED'; fi",
                "df -h / | tail -n 1",
                "ls -lh /opt/k6/out/soak.csv 2>/dev/null || true",
                "echo '--- k6 Output (last 12 lines) ---'",
                "tail -n 12 /opt/k6/out/k6_soak.log 2>/dev/null || echo 'no k6 log yet'"
            )

            $bRes = Invoke-SsmShell -InstanceId $backendId -Commands $bCmd
            $lRes = Invoke-SsmShell -InstanceId $loadgenId -Commands $lCmd

            if (-not [Console]::IsOutputRedirected) { Clear-Host }
            Write-Host "=== EC2 SOAK MONITOR ($(Get-Date -Format 'HH:mm:ss')) | Stack: $StackName ===" -ForegroundColor Cyan
            Write-Host $bRes.StandardOutputContent
            Write-Host $lRes.StandardOutputContent

            if ($lRes.StandardOutputContent -match "k6=FINISHED") {
                Write-Host "k6 soak run has FINISHED! Review the summary above, then run '.\deploy\aws\ec2_soak.ps1 -Action teardown' when ready." -ForegroundColor Green
                break
            }
            Start-Sleep -Seconds 15
        }
    }

    "teardown" {
        Write-Host "About to archive logs (if reachable), empty S3 bucket '$bucket', and DELETE stack '$StackName'." -ForegroundColor Yellow
        $confirm = Read-Host "Type YES to confirm teardown"
        if ($confirm -ne "YES") {
            Write-Host "Teardown cancelled." -ForegroundColor Yellow
            exit 0
        }

        $repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
        $logDir = Join-Path $repoRoot "temp\ec2_soak_logs"
        New-Item -ItemType Directory -Force -Path $logDir | Out-Null

        Write-Host "[1/3] Archiving soak logs from EC2 to S3 and local temp\ec2_soak_logs\..."
        try {
            $null = Invoke-SsmShell -InstanceId $backendId -Commands @(
                "if [ -f /var/log/argus_soak_metrics.log ]; then aws s3 cp /var/log/argus_soak_metrics.log s3://$bucket/soak/argus_soak_metrics.log; fi"
            ) -TimeoutSeconds 60
            $null = Invoke-SsmShell -InstanceId $loadgenId -Commands @(
                "if [ -f /opt/k6/out/k6_soak.log ]; then aws s3 cp /opt/k6/out/k6_soak.log s3://$bucket/soak/k6_soak.log; fi"
            ) -TimeoutSeconds 60
            $null = Invoke-NativeQuiet { aws s3 cp "s3://$bucket/soak/" $logDir --recursive --region $Region --profile $Profile }
        } catch {
            Write-Host "Skipping log archive (instances unreachable or no logs): $_" -ForegroundColor DarkYellow
        }

        Write-Host "[2/3] Emptying versioned S3 bucket '$bucket'..."
        $versRaw = Invoke-NativeQuiet { aws s3api list-object-versions --bucket $bucket --region $Region --profile $Profile --output json }
        if ($LASTEXITCODE -eq 0 -and $versRaw) {
            $vers = ($versRaw -join "`n") | ConvertFrom-Json
            $objs = @()
            if ($vers.Versions) {
                foreach ($v in $vers.Versions) { $objs += @{ Key = $v.Key; VersionId = $v.VersionId } }
            }
            if ($vers.DeleteMarkers) {
                foreach ($m in $vers.DeleteMarkers) { $objs += @{ Key = $m.Key; VersionId = $m.VersionId } }
            }
            if ($objs.Count -gt 0) {
                $tmpDel = [System.IO.Path]::GetTempFileName()
                try {
                    $delJson = @{ Objects = $objs; Quiet = $true } | ConvertTo-Json -Depth 4 -Compress
                    [System.IO.File]::WriteAllText($tmpDel, $delJson, (New-Object System.Text.UTF8Encoding($false)))
                    aws s3api delete-objects --bucket $bucket --region $Region --profile $Profile --delete "file://$tmpDel"
                    if ($LASTEXITCODE -ne 0) { throw "Failed to empty bucket $bucket" }
                } finally {
                    Remove-Item $tmpDel -Force -ErrorAction SilentlyContinue
                }
            }
        }

        Write-Host "[3/3] Deleting CloudFormation stack '$StackName' (waiting for completion)..."
        aws cloudformation delete-stack --stack-name $StackName --region $Region --profile $Profile
        if ($LASTEXITCODE -ne 0) { throw "delete-stack failed" }
        aws cloudformation wait stack-delete-complete --stack-name $StackName --region $Region --profile $Profile
        if ($LASTEXITCODE -ne 0) { throw "wait stack-delete-complete failed" }
        Write-Host "Stack '$StackName' deleted cleanly. Ongoing AWS charges stopped." -ForegroundColor Green
    }
}
