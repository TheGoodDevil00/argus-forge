param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("setup", "correctness", "start", "watch", "summary")]
    [string]$Action,

    [string]$StackName = "argus-edge-backend",
    [string]$Region = "ap-south-1",
    [string]$Profile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { "default" }),
    [string]$EdgeUrl = "",
    [int]$Iterations = 24,
    [int]$DurationSeconds = 5400,
    [double]$Rate = 50.0,
    [int]$Concurrency = 16,
    [int]$Items = 1500,
    [double]$ZipfExponent = 1.15,
    [string]$PurgeToken = $env:ARGUS_PURGE_TOKEN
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

function Ensure-AwsAuth {
    $null = Invoke-NativeQuiet { aws sts get-caller-identity --profile $Profile }
    if ($LASTEXITCODE -ne 0) {
        throw "AWS credentials missing or expired for profile '$Profile'. Run: aws login --profile $Profile"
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

function Resolve-EdgeUrl {
    param([string]$Provided, [string]$SummaryDir)
    if ($Provided -and $Provided.Trim() -ne "") {
        return $Provided.Trim().TrimEnd("/")
    }
    $stateFile = Join-Path $SummaryDir "edge_worker_url.txt"
    if (Test-Path $stateFile) {
        $val = (Get-Content $stateFile -Raw).Trim().TrimEnd("/")
        if ($val) { return $val }
    }
    throw "EdgeUrl not supplied and '$stateFile' not found. Run with -Action setup first."
}

Ensure-AwsAuth
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$localSummaryDir = Join-Path $repoRoot "temp\cache_bench_summary"
New-Item -ItemType Directory -Force -Path $localSummaryDir | Out-Null

$outputs = Get-StackOutputs
$instanceId = $outputs["BackendInstanceId"]
$pubIp = $outputs["BackendPublicIp"]
$bucket = $outputs["ArtifactBucketName"]
$hostDomain = ($pubIp -replace '\.', '-') + ".sslip.io"
$originHttps = "https://$hostDomain"

switch ($Action) {
    "setup" {
        $workerDir = Join-Path $repoRoot "deploy\cloudflare\edge-cache-worker"
        $originScript = Join-Path $repoRoot "deploy\aws\catalog_origin.py"
        $runnerScript = Join-Path $repoRoot "benchmarks\cache_soak_runner.py"

        Write-Host "[1/3] Updating Worker origin URL & deploying Cloudflare Edge Cache Worker (argus-edge-cache)..." -ForegroundColor Cyan
        $workerIndex = Join-Path $workerDir "src\index.js"
        $srcText = Get-Content $workerIndex -Raw
        $srcUpdated = [regex]::Replace($srcText, 'const DEFAULT_ORIGIN_BASE_URL = "[^"]+";', "const DEFAULT_ORIGIN_BASE_URL = `"$originHttps`";")
        [System.IO.File]::WriteAllText($workerIndex, $srcUpdated, (New-Object System.Text.UTF8Encoding($false)))

        Push-Location $workerDir
        try {
            npm run check
            if ($LASTEXITCODE -ne 0) { throw "edge-cache-worker check failed" }
            npm run build
            if ($LASTEXITCODE -ne 0) { throw "edge-cache-worker build failed" }
            $cfOut = (cf deploy --prebuilt --message "Deploy Argus Forge Edge Cache Probe ($originHttps)" 2>&1 | Out-String)
            if ($LASTEXITCODE -ne 0) {
                Write-Host $cfOut
                throw "cf deploy failed"
            }
            Write-Host $cfOut
            if ($cfOut -match '(https://argus-edge-cache\.[a-zA-Z0-9.-]+\.workers\.dev)') {
                $deployedEdge = $Matches[1].TrimEnd("/")
                [System.IO.File]::WriteAllText((Join-Path $localSummaryDir "edge_worker_url.txt"), $deployedEdge, (New-Object System.Text.UTF8Encoding($false)))
                Write-Host "Edge Cache URL cached: $deployedEdge" -ForegroundColor Green
            } else {
                throw "Could not parse *.workers.dev URL from cf deploy output"
            }
        } finally {
            Pop-Location
        }

        Write-Host "[2/3] Uploading catalog_origin.py and cache_soak_runner.py -> s3://$bucket/cache_bench_bundle.tar.gz..." -ForegroundColor Cyan
        $tmpTar = Join-Path $env:TEMP "argus-cache-bench.tar.gz"
        Remove-Item $tmpTar -Force -ErrorAction SilentlyContinue
        Push-Location $repoRoot
        try {
            tar -czf $tmpTar deploy/aws/catalog_origin.py benchmarks/cache_soak_runner.py
            if ($LASTEXITCODE -ne 0) { throw "tar packaging failed" }
        } finally {
            Pop-Location
        }
        aws s3 cp $tmpTar "s3://$bucket/cache_bench_bundle.tar.gz" --region $Region --profile $Profile
        Remove-Item $tmpTar -Force -ErrorAction SilentlyContinue

        Write-Host "[3/3] Starting argus-catalog-origin on EC2 ($instanceId) & exposing /catalog/* in Caddy..." -ForegroundColor Cyan
        $setupCmd = @"
set -euo pipefail
mkdir -p /opt/argus/cache_bench /opt/argus/cache_origin_logs
aws s3 cp s3://$bucket/cache_bench_bundle.tar.gz /tmp/argus-cache-bench.tar.gz
tar -xzf /tmp/argus-cache-bench.tar.gz -C /opt/argus/src
rm -f /tmp/argus-cache-bench.tar.gz

docker rm -f argus-catalog-origin 2>/dev/null || true
docker run -d --name argus-catalog-origin --network argus-net --restart unless-stopped \
  -p 127.0.0.1:9005:9005 \
  -v /opt/argus/src:/app:ro \
  -v /opt/argus/cache_origin_logs:/logs \
  -e ARGUS_CATALOG_LOG=/logs/origin_access.tsv \
  python:3.12-slim \
  python3 /app/deploy/aws/catalog_origin.py --host 0.0.0.0 --port 9005 --items $Items

if ! grep -q "handle /catalog/\*" /opt/argus/Caddyfile; then
  python3 -c '
p = "/opt/argus/Caddyfile"
txt = open(p).read()
snippet = "  handle /catalog/* {\n    reverse_proxy 127.0.0.1:9005\n  }\n"
txt = txt.replace("  handle_path /go/* {", snippet + "  handle_path /go/* {", 1)
open(p, "w").write(txt)
'
  docker exec argus-caddy caddy reload --config /etc/caddy/Caddyfile
fi

sleep 2
curl -fsS http://127.0.0.1:9005/catalog/healthz
echo ""
"@
        $res = Invoke-SsmShell -InstanceId $instanceId -Commands @($setupCmd) -TimeoutSeconds 180
        if ($res.Status -ne "Success") {
            Write-Host $res.StandardOutputContent
            throw "Remote catalog origin setup failed: $($res.StandardErrorContent)"
        }
        Write-Host $res.StandardOutputContent.Trim()
        Write-Host "Setup complete!" -ForegroundColor Green
    }

    "correctness" {
        $resolvedEdge = Resolve-EdgeUrl -Provided $EdgeUrl -SummaryDir $localSummaryDir
        Write-Host "Running $Iterations correctness iterations (purge + TTL expiry) against $resolvedEdge via $instanceId..." -ForegroundColor Cyan
        $cmd = @"
set -euo pipefail
mkdir -p /opt/argus/cache_bench
python3 /opt/argus/src/benchmarks/cache_soak_runner.py correctness \
  --edge-url "$resolvedEdge" \
  --origin-url "http://127.0.0.1:9005" \
  --purge-token "$PurgeToken" \
  --iterations $Iterations \
  --output-dir /opt/argus/cache_bench
aws s3 cp /opt/argus/cache_bench/correctness_summary.json "s3://$bucket/cache_bench/correctness_summary.json" --only-show-errors
aws s3 cp /opt/argus/cache_bench/correctness_summary.md "s3://$bucket/cache_bench/correctness_summary.md" --only-show-errors
"@
        $res = Invoke-SsmShell -InstanceId $instanceId -Commands @($cmd) -TimeoutSeconds 360
        Write-Host $res.StandardOutputContent
        if ($res.Status -ne "Success") {
            throw "Correctness run failed: $($res.StandardErrorContent)"
        }
        aws s3 cp "s3://$bucket/cache_bench/correctness_summary.json" (Join-Path $localSummaryDir "correctness_summary.json") --region $Region --profile $Profile --only-show-errors
        aws s3 cp "s3://$bucket/cache_bench/correctness_summary.md" (Join-Path $localSummaryDir "correctness_summary.md") --region $Region --profile $Profile --only-show-errors
        Write-Host "Downloaded correctness summary to $localSummaryDir" -ForegroundColor Green
    }

    "start" {
        $resolvedEdge = Resolve-EdgeUrl -Provided $EdgeUrl -SummaryDir $localSummaryDir
        Write-Host "Starting remote Zipfian hit-ratio & egress soak (${DurationSeconds}s, ${Rate} req/s, skew s=$ZipfExponent) on $instanceId..." -ForegroundColor Cyan
        $startCmd = @"
set -euo pipefail
mkdir -p /opt/argus/cache_bench
rm -f /opt/argus/cache_bench/raw_requests.ndjson /opt/argus/cache_bench/timeline.ndjson /opt/argus/cache_bench/cache_soak_summary.json /opt/argus/cache_bench/cache_soak_summary.md
pkill -f "cache_soak_runner.py soak" || true
nohup python3 /opt/argus/src/benchmarks/cache_soak_runner.py soak \
  --edge-url "$resolvedEdge" \
  --origin-url "http://127.0.0.1:9005" \
  --purge-token "$PurgeToken" \
  --duration $DurationSeconds \
  --rps $Rate \
  --concurrency $Concurrency \
  --items $Items \
  --zipf-s $ZipfExponent \
  --output-dir /opt/argus/cache_bench \
  > /opt/argus/cache_bench/soak_runner.log 2>&1 < /dev/null &
sleep 3
pgrep -af "cache_soak_runner.py soak"
"@
        $res = Invoke-SsmShell -InstanceId $instanceId -Commands @($startCmd) -TimeoutSeconds 60
        if ($res.Status -ne "Success") {
            throw "Failed to start remote cache soak: $($res.StandardErrorContent)"
        }
        Write-Host $res.StandardOutputContent.Trim()
        Write-Host "Soak started remotely! Large NDJSON logs stay on EC2. Monitor with -Action watch, or fetch compact summary with -Action summary." -ForegroundColor Green
    }

    "watch" {
        Write-Host "Watching remote cache soak on $instanceId every 15s (Ctrl+C to exit watch; test keeps running)..." -ForegroundColor Cyan
        while ($true) {
            $wCmd = @(
                "if pgrep -af 'cache_soak_runner.py soak' >/dev/null; then echo 'STATUS=RUNNING'; else echo 'STATUS=FINISHED'; fi",
                "ls -lh /opt/argus/cache_bench/raw_requests.ndjson /opt/argus/cache_bench/timeline.ndjson 2>/dev/null || true",
                "echo '--- Recent 1-min Windows ---'",
                "tail -n 6 /opt/argus/cache_bench/timeline.ndjson 2>/dev/null || echo 'no timeline windows yet'"
            )
            $res = Invoke-SsmShell -InstanceId $instanceId -Commands $wCmd -TimeoutSeconds 60
            Write-Host "=== CACHE SOAK MONITOR ($(Get-Date -Format 'HH:mm:ss')) ===" -ForegroundColor Cyan
            Write-Host $res.StandardOutputContent.Trim()
            if ($res.StandardOutputContent -match "STATUS=FINISHED") {
                Write-Host "Remote soak finished! Downloading compact summary via -Action summary..." -ForegroundColor Green
                & $PSCommandPath -Action summary -StackName $StackName -Region $Region -Profile $Profile
                break
            }
            Start-Sleep -Seconds 15
        }
    }

    "summary" {
        Write-Host "Processing raw logs remotely on $instanceId and downloading ONLY compact summary..." -ForegroundColor Cyan
        $sumCmd = @"
set -euo pipefail
python3 /opt/argus/src/benchmarks/cache_soak_runner.py summarize --output-dir /opt/argus/cache_bench
aws s3 cp /opt/argus/cache_bench/cache_soak_summary.json "s3://$bucket/cache_bench/cache_soak_summary.json" --only-show-errors
aws s3 cp /opt/argus/cache_bench/cache_soak_summary.md "s3://$bucket/cache_bench/cache_soak_summary.md" --only-show-errors
ls -lh /opt/argus/cache_bench/
"@
        $res = Invoke-SsmShell -InstanceId $instanceId -Commands @($sumCmd) -TimeoutSeconds 180
        Write-Host $res.StandardOutputContent
        if ($res.Status -ne "Success") {
            throw "Remote summary failed: $($res.StandardErrorContent)"
        }
        aws s3 cp "s3://$bucket/cache_bench/cache_soak_summary.json" (Join-Path $localSummaryDir "cache_soak_summary.json") --region $Region --profile $Profile --only-show-errors
        aws s3 cp "s3://$bucket/cache_bench/cache_soak_summary.md" (Join-Path $localSummaryDir "cache_soak_summary.md") --region $Region --profile $Profile --only-show-errors
        Write-Host "`nDownloaded compact summary ONLY (raw logs remained remote) -> $localSummaryDir" -ForegroundColor Green
        Get-Content (Join-Path $localSummaryDir "cache_soak_summary.md")
    }
}
